import { Cause, Context, Effect, Exit, Fiber, Queue, Schema, Scope, Tracer } from 'effect';

import { createCodecCache } from '../contract/codec.ts';
import { standardCodecAdapter } from '../contract/index.ts';
import type {
	ActionErr,
	AnyActionSpec,
	AnyCollectionContract,
	AnyFeed,
	AnyValueContract,
	CodecAdapter,
	CommitResult,
	Contract,
	EventPayloadOf,
	EventsFeedKeys,
	FeedParams,
	HasOutcome,
	LensContract,
	OutcomeVal,
	RuntimeCodec,
	SnapshotContext,
	SnapshotResult,
	StateFeedKeys,
	Val,
	ValueSnapshotResult,
	Wire
} from '../contract/index.ts';
import type { SyncLogConfig, TxLogStorageAdapter } from '../core/log.ts';
import * as Kernel from '../core/server-kernel.ts';
import type { KernelLimits, PrincipalContext, ResolvedSub } from '../core/server-kernel.ts';
import { createEffectJsonCodecCache, unwrapSchemaExit } from '../shared/effect-codec.ts';
import { isSyncError, syncError } from '../shared/index.ts';
import type {
	ActionReqFrame,
	HelloFrame,
	JobStatusReqFrame,
	JsonValue,
	ResErrFrame,
	ResFrame,
	SnapshotReqFrame,
	SubAddSpec,
	SubFrame,
	SyncError,
	WelcomeFrame
} from '../shared/index.ts';
import {
	cancelledRequest,
	createServerLifecycle,
	httpControls,
	httpRequest,
	offerHttpCut,
	openWebSse,
	orderedSubscriptions,
	queryFields,
	readBody,
	readLimit,
	requestId,
	responseJson,
	routeMatcher,
	websocketDriver
} from './http.ts';
import type { DriverLimits, RequestFrame, WebSocketLike } from './http.ts';
import type {
	CommitContext,
	JobStatus,
	JobStatusContext,
	LensSnapshot,
	CommitTarget,
	FeedEmitter,
	ResetScopeTarget,
	WebSocketSession,
	WebSocketSessionOptions
} from './index.ts';

export { readHello, readUpgradeHello } from './http.ts';
import type { NodeSseResponseLike } from './node-sse.ts';
import {
	actionRejectedResponse,
	checkNamespace,
	checkSubScope,
	collectEmission,
	contractLookup,
	encodeMutation,
	finishFailedMutation,
	jobStatusRequestPlan,
	MAX_ASYNC_ENCODE_CONCURRENCY,
	pendingWriteLimiter,
	persistCommit,
	prepareCommit,
	prepareReply,
	requestError,
	resetScopePlan,
	resolvedSub,
	rollbackSentinel,
	type MutationExecution,
	type SnapshotCut,
	snapshotRequestPlan,
	subscriptionPlan,
	transactionRunner,
	validateMutation,
	wireJson
} from './shared.ts';
import type { ActionHandlers, EmissionPlan, EncodePlan, RuntimeEmit, RuntimeSnapshot } from './shared.ts';

function codecError(cause: unknown): SyncError {
	return isSyncError(cause)
		? cause
		: syncError('Validation', cause instanceof Error ? cause.message : 'Schema validation failed', { cause });
}

const effectJsonCodec = createEffectJsonCodecCache(codecError);
const adapterCodecs = new WeakMap<CodecAdapter, ReturnType<typeof createCodecCache>>();

function cachedCodec(adapter: CodecAdapter): ReturnType<typeof createCodecCache> {
	let resolve = adapterCodecs.get(adapter);
	if (!resolve) {
		resolve = createCodecCache(adapter);
		adapterCodecs.set(adapter, resolve);
	}
	return resolve;
}

function runCodec<A>(operation: () => A | Promise<A>): Effect.Effect<A, SyncError> {
	return Effect.flatMap(Effect.try({ try: operation, catch: codecError }), (result) =>
		result instanceof Promise ? Effect.tryPromise({ try: () => result, catch: codecError }) : Effect.succeed(result)
	);
}

export const effectCodecAdapter: CodecAdapter = {
	compile<S>(schema: S): RuntimeCodec<Wire<S>, Val<S>> {
		if (!Schema.isSchema(schema)) {
			return standardCodecAdapter.compile(schema);
		}
		// SAFETY: effectJsonCodec(schema).runtime decodes to Val<S> and encodes to JSON Wire<S>.
		return effectJsonCodec(schema).runtime as RuntimeCodec<Wire<S>, Val<S>>;
	}
};

function decodeSchema(
	adapter: CodecAdapter,
	resolve: ReturnType<typeof createCodecCache>,
	schema: AnyActionSpec['input'],
	wire: JsonValue
): Effect.Effect<unknown, SyncError> {
	return adapter === effectCodecAdapter && Schema.isSchema(schema)
		? Effect.mapError(effectJsonCodec(schema).decode(wire), codecError)
		: runCodec(() => resolve(schema).decode(wire));
}

export function decodeWithEffect<S>(
	schema: S,
	wire: JsonValue,
	adapter: CodecAdapter = effectCodecAdapter
): Effect.Effect<Val<S>, SyncError> {
	return Effect.suspend(() => {
		const decoded = decodeSchema(
			adapter,
			cachedCodec(adapter),
			// SAFETY: Contract schemas and custom adapters pass object-backed schemas to cachedCodec.
			schema as AnyActionSpec['input'],
			wire
		);
		// SAFETY: Decoded using schema S's codec, so the result has type Val<S>.
		return Effect.map(decoded, (value) => value as Val<S>);
	});
}

function encodeSchema<T>(
	adapter: CodecAdapter,
	resolve: ReturnType<typeof createCodecCache>,
	schema: AnyActionSpec['input'],
	value: T
): Effect.Effect<JsonValue, SyncError> {
	return adapter === effectCodecAdapter && Schema.isSchema(schema)
		? Effect.mapError(effectJsonCodec(schema).encode(value), codecError)
		: Effect.flatMap(
				runCodec(() => resolve(schema).encode(value)),
				(wire) => Effect.try({ try: () => wireJson(wire), catch: codecError })
			);
}

export function encodeWithEffect<S>(
	schema: S,
	value: Val<S>,
	adapter: CodecAdapter = effectCodecAdapter
): Effect.Effect<JsonValue, SyncError> {
	return Effect.suspend(() =>
		encodeSchema(
			adapter,
			cachedCodec(adapter),
			// SAFETY: Contract schemas and custom adapters pass object-backed schemas to cachedCodec.
			schema as AnyActionSpec['input'],
			value
		)
	);
}

interface CheckContext<P> {
	readonly params: P;
	readonly principal: PrincipalContext;
}

interface ActionContext<P, I> extends CheckContext<P> {
	readonly input: I;
}

type ActionImpl<P, A extends AnyActionSpec, Emit, R> = {
	readonly check?: (ctx: ActionContext<P, Val<A['input']>>) => Effect.Effect<void, SyncError | ActionErr<A>, R>;
	readonly commit: (
		ctx: CommitContext<P, Val<A['input']>, Emit>
	) => Effect.Effect<CommitResult<A>, SyncError | ActionErr<A>, R>;
} & (HasOutcome<A> extends true
	? { readonly status: (ctx: JobStatusContext<P>) => Effect.Effect<JobStatus<OutcomeVal<A>>, SyncError, R> }
	: { readonly status?: never });

type FeedActions<
	F extends Extract<AnyFeed, { readonly _kind: 'collection' | 'value' }>,
	Feeds extends Record<string, AnyFeed>,
	R
> = ActionHandlers<{
	readonly [A in keyof F['actions']]: ActionImpl<FeedParams<F>, F['actions'][A], FeedEmitter<F, Feeds>, R>;
}>;

type FeedImpl<F extends AnyFeed, Feeds extends Record<string, AnyFeed>, R> = {
	readonly check: (ctx: CheckContext<FeedParams<F>>) => Effect.Effect<void, SyncError, R>;
} & (F extends AnyCollectionContract
	? {
			readonly speculativeRead?: boolean;
			readonly snapshot: (
				ctx: SnapshotContext<F['params'], F['query']> & CheckContext<FeedParams<F>>
			) => Effect.Effect<SnapshotResult<F['item'], F['meta'], NonNullable<F['attached']>>, SyncError, R>;
		} & FeedActions<F, Feeds, R>
	: F extends AnyValueContract
		? {
				readonly speculativeRead?: boolean;
				readonly snapshot: (
					ctx: CheckContext<FeedParams<F>> & { readonly at: number }
				) => Effect.Effect<ValueSnapshotResult<F['item']>, SyncError, R>;
			} & FeedActions<F, Feeds, R>
		: F extends LensContract<string, AnyCollectionContract, infer P, infer I>
			? {
					readonly scopes: (ctx: CheckContext<Val<P>>) => Effect.Effect<readonly string[], SyncError, R>;
					readonly snapshot?: (
						ctx: SnapshotContext<P, undefined> & CheckContext<Val<P>>
					) => Effect.Effect<LensSnapshot<I>, SyncError, R>;
				}
			: {
					readonly scopes?: (
						ctx: CheckContext<FeedParams<F>>
					) => Effect.Effect<readonly string[], SyncError, R>;
				});

export type ServerImplEffect<Feeds extends Record<string, AnyFeed>, R = never> = {
	readonly [K in keyof Feeds]: FeedImpl<Feeds[K], Feeds, R>;
};

export type EffectReq<Impl> =
	Impl extends Effect.Effect<infer _A, infer _E, infer R>
		? R
		: Impl extends (...args: never[]) => infer Returned
			? EffectReq<Returned>
			: Impl extends object
				? { [K in keyof Impl]-?: EffectReq<Impl[K]> }[keyof Impl]
				: never;

export interface ServeEffectOptions<Feeds extends Record<string, AnyFeed>, RAuth = never> {
	readonly log: SyncLogConfig<Feeds>;
	readonly codecs?: CodecAdapter;
	readonly authenticate: (request: Request) => Effect.Effect<PrincipalContext, SyncError, RAuth>;
	readonly prefix?: string;
	readonly limits?: KernelLimits & DriverLimits;
}

export interface EffectSyncServer<Feeds extends Record<string, AnyFeed>> {
	readonly contract: Contract<Feeds>;
	readonly kernel: Kernel.ServerKernel<Feeds>;
	readonly handleRequestEffect: (request: Request) => Effect.Effect<Response>;
	readonly fetch: (request: Request) => Promise<Response>;
	readonly handleNodeSse: (
		res: NodeSseResponseLike,
		principal: PrincipalContext,
		hello: HelloFrame
	) => { readonly connId: string; readonly welcome: WelcomeFrame };
	readonly attachWebSocket: (
		ws: WebSocketLike,
		principal: PrincipalContext,
		options?: WebSocketSessionOptions
	) => WebSocketSession;
	readonly commit: <K extends StateFeedKeys<Feeds>>(
		feed: K,
		target: CommitTarget<FeedParams<Feeds[K]>>,
		write: (emit: FeedEmitter<Feeds[K], Feeds>) => void
	) => Effect.Effect<number | undefined, SyncError>;
	readonly resetScope: <K extends keyof Feeds>(
		feed: K,
		target: ResetScopeTarget<FeedParams<Feeds[K]>>
	) => Effect.Effect<void, SyncError>;
	readonly publish: <EK extends EventsFeedKeys<Feeds>>(
		feed: EK,
		scope: string,
		payload: EventPayloadOf<Feeds[EK]>
	) => Effect.Effect<void, SyncError>;
	readonly publishActor: (tenantId: string, actorId: string, payload: JsonValue) => Effect.Effect<void>;
	readonly revokeScope: (principalId: string, scopeKey: string, reason?: string) => Effect.Effect<void>;
	readonly startHeartbeat: () => Effect.Effect<void>;
	readonly stopHeartbeat: () => Effect.Effect<void>;
	readonly stats: () => Effect.Effect<ReturnType<Kernel.ServerKernel['stats']>>;
	readonly dispose: () => Effect.Effect<void>;
}

interface ReadContext<D> extends CheckContext<D> {
	readonly query?: D;
	readonly limit: number;
	readonly after?: string;
}

interface RuntimeAction<D, R> {
	readonly check?: (ctx: ActionContext<D, D>) => Effect.Effect<void, D, R>;
	readonly commit: (ctx: CommitContext<D, D, RuntimeEmit>) => Effect.Effect<D, D, R>;
	readonly status?: (ctx: JobStatusContext<D>) => Effect.Effect<JobStatus<D>, SyncError, R>;
}

interface RuntimeFeed<D, R> {
	readonly check: (ctx: CheckContext<D>) => Effect.Effect<void, SyncError, R>;
	readonly scopes?: (ctx: CheckContext<D>) => Effect.Effect<readonly string[], SyncError, R>;
	readonly snapshot?: (ctx: ReadContext<D> & { readonly at: number }) => Effect.Effect<RuntimeSnapshot, SyncError, R>;
	readonly speculativeRead?: boolean;
	readonly actions?: Readonly<Record<string, RuntimeAction<D, R>>>;
}

function unavailable(cause: unknown): SyncError {
	return isSyncError(cause) ? cause : syncError('Unavailable', 'Synchronization failed', { cause });
}

function syncStep<A>(operation: () => A): Effect.Effect<A, SyncError> {
	return Effect.try({ try: operation, catch: unavailable });
}

function catchDefects<A, E, R, B, E2, R2>(
	effect: Effect.Effect<A, E, R>,
	recover: (cause: Cause.Cause<E>) => Effect.Effect<B, E2, R2>
): Effect.Effect<A | B, E2, R | R2> {
	return Effect.catchCause(effect, (cause) => (Cause.hasInterruptsOnly(cause) ? Effect.interrupt : recover(cause)));
}

type TransactionTurn<A> =
	| { readonly tx: TxLogStorageAdapter; readonly finish: (exit: Exit.Exit<A, SyncError>) => void }
	| { readonly result: Exit.Exit<A, SyncError> };

function runTransaction<A, R>(
	withTransaction: NonNullable<TxLogStorageAdapter['withTransaction']>,
	work: (tx: TxLogStorageAdapter) => Effect.Effect<A, SyncError, R>
): Effect.Effect<A, SyncError, R> {
	return Effect.gen(function* () {
		// EDGE_CASE: Each adapter attempt runs in the caller fiber; only the adapter can confirm the commit.
		const turns = yield* Queue.unbounded<TransactionTurn<A>>();
		Promise.resolve()
			.then(() =>
				withTransaction(
					(tx) =>
						new Promise<A>((resolve, reject) => {
							Queue.offerUnsafe(turns, {
								tx,
								finish(exit) {
									if (Exit.isSuccess(exit)) {
										resolve(exit.value);
									} else {
										reject(Cause.squash(exit.cause));
									}
								}
							});
						})
				)
			)
			.then(
				(value) => Queue.offerUnsafe(turns, { result: Exit.succeed(value) }),
				(cause: unknown) => Queue.offerUnsafe(turns, { result: Exit.fail(unavailable(cause)) })
			);
		while (true) {
			const turn = yield* Queue.take(turns);
			if ('result' in turn) {
				return yield* turn.result;
			}
			turn.finish(yield* Effect.exit(Effect.suspend(() => work(turn.tx))));
		}
	});
}

function createEffectServer<Feeds extends Record<string, AnyFeed>, R>(
	contract: Contract<Feeds>,
	implementations: Readonly<Record<string, RuntimeFeed<unknown, R>>>,
	options: ServeEffectOptions<NoInfer<Feeds>, R>,
	context: Context.Context<Exclude<R, Scope.Scope | Tracer.ParentSpan>>
): EffectSyncServer<Feeds> {
	const adapter = options.codecs ?? effectCodecAdapter;
	const codec = cachedCodec(adapter);
	const kernel = new Kernel.ServerKernel(contract, options.log, options.limits, Kernel.createLensProjector(codec));
	const { router, log, limits } = kernel;
	const withTransaction = transactionRunner(log);
	const writeLimiter = pendingWriteLimiter(limits.maxPendingWritesPerPrincipal);
	const lifecycle = createServerLifecycle(kernel);
	const subscriptions = orderedSubscriptions(kernel);
	const match = routeMatcher(options.prefix, limits.maxFrameBytes);
	const { lookup, actionFor, eventFeed, publishFeed } = contractLookup<
		RuntimeAction<unknown, R>,
		RuntimeFeed<unknown, R>
	>(contract, implementations);

	function withServices<A, E>(operation: Effect.Effect<A, E, R>): Effect.Effect<A, E> {
		const provide = Effect.contextWith((current: Context.Context<never>) => {
			// SAFETY: Startup services and the current request context supply R.
			return Effect.provideContext(operation, Context.merge(context, current) as Context.Context<R>);
		});
		return Effect.contextWith((current: Context.Context<never>) =>
			Context.getOption(current, Scope.Scope)._tag === 'Some' ? provide : Effect.scoped(provide)
		);
	}

	const decode = (schema: AnyActionSpec['input'], value: JsonValue) => decodeSchema(adapter, codec, schema, value);
	const encode = <T>(schema: AnyActionSpec['input'], value: T) => encodeSchema(adapter, codec, schema, value);

	const encodePlan = Effect.fnUntraced(function* <T>(plan: EncodePlan<T>) {
		const advance = (wire?: JsonValue) => syncStep(() => (wire === undefined ? plan.next() : plan.next(wire)));
		let step = yield* advance();
		while (!step.done) {
			step = yield* advance(yield* encode(step.value.schema, step.value.value));
		}
		return step.value;
	});

	function encodeBatch<T>({ steps, finish }: EmissionPlan<T>): Effect.Effect<T, SyncError> {
		return Effect.suspend(() => {
			const encoded = new Array<JsonValue>(steps.length);
			for (let i = 0; i < steps.length; i++) {
				const { schema, value } = steps[i]!;
				let firstAsync: Effect.Effect<JsonValue, SyncError> | undefined;
				try {
					if (adapter === effectCodecAdapter && Schema.isSchema(schema)) {
						const fiber = Effect.runFork(effectJsonCodec(schema).encode(value));
						const polled = fiber.pollUnsafe();
						if (polled) {
							encoded[i] = unwrapSchemaExit(polled, codecError);
						} else {
							firstAsync = Effect.onInterrupt(Effect.mapError(Fiber.join(fiber), codecError), () =>
								Fiber.interrupt(fiber)
							);
						}
					} else {
						const wire = codec(schema).encode(value);
						if (wire instanceof Promise) {
							const settled = wire.then(wireJson);
							settled.catch(() => undefined);
							firstAsync = Effect.tryPromise({ try: () => settled, catch: codecError });
						} else {
							encoded[i] = wireJson(wire);
						}
					}
				} catch (cause) {
					return Effect.fail(codecError(cause));
				}
				if (firstAsync) {
					const remaining = [firstAsync];
					for (let j = i + 1; j < steps.length; j++) {
						remaining.push(encode(steps[j]!.schema, steps[j]!.value));
					}
					return Effect.flatMap(
						Effect.all(remaining, { concurrency: MAX_ASYNC_ENCODE_CONCURRENCY }),
						(tail) => {
							for (let k = 0; k < tail.length; k++) {
								encoded[i + k] = tail[k]!;
							}
							return syncStep(() => finish(encoded));
						}
					);
				}
			}
			return syncStep(() => finish(encoded));
		});
	}

	function resolution(
		principal: PrincipalContext,
		spec: SubAddSpec,
		revoked: readonly string[]
	): Effect.Effect<ResolvedSub, never, R> {
		return catchDefects(
			Effect.gen(function* () {
				const actor = checkSubScope(spec, revoked);
				if (actor) {
					return actor;
				}
				readLimit(spec, options.limits);
				const { feed, handler } = lookup(spec.feed);
				const ctx = { principal, params: yield* decode(feed.params, spec.params) };
				yield* handler.check(ctx);
				if (feed._kind === 'collection' && feed.query !== undefined) {
					yield* decode(feed.query, spec.query ?? null);
				}
				const scopes =
					(feed._kind === 'lens' || feed._kind === 'events') && handler.scopes
						? yield* handler.scopes(ctx)
						: undefined;
				return resolvedSub(principal, spec, revoked, scopes);
			}),
			(cause) =>
				Effect.succeed({
					subId: spec.subId,
					gen: spec.gen,
					denied: requestError('', Cause.squash(cause)).error
				})
		);
	}

	const applySub = Effect.fnUntraced(function* (
		connId: string,
		principal: PrincipalContext,
		frame: SubFrame,
		revoked: readonly string[] = []
	) {
		const plan = subscriptionPlan(kernel, lifecycle.ensureOpen, subscriptions, connId, frame);
		const resolved = yield* Effect.forEach(plan.add, (sub) => resolution(principal, sub, revoked), {
			concurrency: plan.add.length <= 1 ? 1 : 16
		});
		return plan.apply(resolved);
	});

	const snapshot = Effect.fnUntraced(function* (
		frame: SnapshotReqFrame,
		principal: PrincipalContext,
		namespace?: string
	) {
		const { feed, handler } = lookup(frame.feed);
		const plan = yield* syncStep(() => snapshotRequestPlan(kernel, feed, handler, frame, principal, namespace));
		const read = plan.read;
		const limit = readLimit(frame, options.limits);
		const ctx = {
			principal,
			limit,
			after: frame.after,
			params: yield* decode(feed.params, frame.params),
			query: plan.querySchema !== undefined ? yield* decode(plan.querySchema, frame.query ?? null) : undefined
		};
		const checked = Effect.suspend(() => handler.check(ctx));
		let cut: SnapshotCut;
		let sourceScopes: readonly string[] | undefined;
		let data: RuntimeSnapshot;
		if (plan.speculative) {
			cut = plan.cut();
			[, data] = yield* Effect.all([checked, Effect.suspend(() => read({ ...ctx, at: cut.at }))], {
				concurrency: 'unbounded'
			});
		} else {
			yield* checked;
			if (plan.lens && handler.scopes) {
				sourceScopes = yield* handler.scopes(ctx);
			}
			cut = plan.cut();
			data = yield* read({ ...ctx, at: cut.at });
		}
		const wire = yield* encodePlan(plan.encode(data, cut.at));
		const replay = plan.reply(wire, sourceScopes, ctx.query, cut);
		let step = replay.next();
		while (!step.done) {
			step = replay.next(yield* decode(step.value.schema, step.value.wire));
		}
		return step.value;
	});

	function actionFailure(
		reqId: string,
		spec: AnyActionSpec,
		cause: unknown,
		committing = false
	): Effect.Effect<ResErrFrame> {
		if (isSyncError(cause) || spec.error === undefined) {
			return Effect.succeed(actionRejectedResponse(reqId, committing, cause));
		}
		return Effect.match(encode(spec.error, cause), {
			onFailure: () => actionRejectedResponse(reqId, committing, cause),
			onSuccess: (actionError) => actionRejectedResponse(reqId, committing, cause, actionError)
		});
	}

	const status = Effect.fnUntraced(function* (frame: JobStatusReqFrame, principal: PrincipalContext) {
		const { feed, spec, action, handler } = actionFor(frame.feed, frame.action);
		const plan = yield* syncStep(() => jobStatusRequestPlan(log, principal.tenantId, frame, action, spec));
		const ctx = { principal, params: yield* decode(feed.params, frame.params) };
		yield* handler.check(ctx);
		plan.verify();
		const result = yield* action.status!({ ...ctx, jobId: frame.jobId });
		return yield* encodePlan(plan.reply(result));
	});

	const mutate = Effect.fnUntraced(function* (frame: ActionReqFrame, principal: PrincipalContext) {
		const { feed, spec, action, handler } = actionFor(frame.feed, frame.action);
		const { reqId, mutationId, attempt, clientNamespace } = frame;
		const sourceScope = yield* syncStep(() => validateMutation(principal, frame, feed.name));
		const ctx = {
			principal,
			params: yield* decode(feed.params, frame.params),
			input: yield* decode(spec.input, frame.input)
		};
		const checked = yield* Effect.matchEffect(
			Effect.suspend(() => (action.check ? action.check(ctx) : handler.check(ctx))),
			{
				onFailure: (error) => actionFailure(reqId, spec, error),
				onSuccess: () => Effect.succeed(undefined)
			}
		);
		if (checked) {
			return checked;
		}
		let rollback: ResErrFrame | undefined;
		const execute = Effect.fnUntraced(function* (
			mutations: Kernel.MutationSession,
			transaction?: TxLogStorageAdapter
		): Effect.fn.Return<MutationExecution, SyncError, R> {
			rollback = undefined;
			const prep = mutations.prepareMutation(principal, frame, spec);
			if (prep.kind !== 'execute') {
				return { response: prepareReply(reqId, prep) };
			}
			const { key } = prep;
			const changes = collectEmission(feed, principal.tenantId, sourceScope, eventFeed);
			const result = yield* Effect.catchCause(
				Effect.gen(function* () {
					const committed = yield* Effect.matchEffect(
						Effect.suspend(() =>
							action.commit({
								...ctx,
								emit: changes.emit,
								mutationId,
								attempt,
								clientNamespace,
								transaction
							})
						),
						{
							onFailure: (error) => actionFailure(reqId, spec, error, true),
							onSuccess: (value) => Effect.succeed({ value })
						}
					);
					changes.close();
					if ('error' in committed) {
						return { response: committed };
					}
					const { output, jobId, ops, events } = yield* encodeBatch(
						encodeMutation(changes, spec, committed.value)
					);
					return persistCommit(mutations, key, frame, principal, sourceScope, ops, events, output, jobId);
				}),
				(cause) =>
					Effect.sync(() => {
						changes.close();
						return {
							response: requestError(
								reqId,
								syncError('OutcomeUnknown', 'Mutation outcome could not be recorded', { cause })
							)
						};
					})
			);
			if (!result.response.ok) {
				if (transaction) {
					rollback = result.response;
					return yield* Effect.fail(rollbackSentinel);
				}
				finishFailedMutation(mutations, key, result.response);
			}
			return result;
		});

		const committed = yield* Effect.uninterruptible(
			Effect.gen(function* () {
				const writeKey = withTransaction ? writeLimiter.acquire(principal) : undefined;
				if (withTransaction && writeKey === undefined) {
					return {
						response: requestError(reqId, syncError('RateLimited', 'Too many pending mutations'))
					};
				}
				try {
					const result = withTransaction
						? yield* runTransaction(withTransaction, (tx) => execute(kernel.mutationSession(tx), tx)).pipe(
								Effect.catch((cause) =>
									Effect.succeed({ response: rollback ?? requestError(reqId, cause) })
								)
							)
						: yield* execute(kernel);
					if ('entry' in result) {
						const { entry, events } = result;
						// EDGE_CASE: Schedule publication before restoring interruption, but do not run it in the commit fiber.
						const publication = yield* Effect.forkDetach(
							Effect.sync(() => kernel.broadcastCommit(entry, events))
						);
						return { response: result.response, publication };
					}
					return { response: result.response };
				} finally {
					if (writeKey !== undefined) {
						writeLimiter.release(writeKey);
					}
				}
			})
		);
		if (committed.publication) {
			yield* Fiber.join(committed.publication);
		}
		return committed.response;
	});

	function request(
		principal: PrincipalContext,
		frame: RequestFrame,
		namespace?: string
	): Effect.Effect<ResFrame, never, R> {
		return catchDefects(
			Effect.suspend(() => {
				lifecycle.ensureOpen();
				switch (frame.op) {
					case 'snapshot':
					case 'extend':
						return snapshot(frame, principal, checkNamespace(principal, namespace));
					case 'action':
						return mutate(frame, principal);
					case 'jobStatus':
						return status(frame, principal);
				}
			}),
			(cause) => Effect.succeed(requestError(frame.reqId, Cause.squash(cause)))
		);
	}

	const routeRequest = Effect.fnUntraced(function* (incoming: Request) {
		let reqId = '';
		return yield* catchDefects(
			Effect.gen(function* () {
				const route = match(incoming);
				lifecycle.ensureOpen();
				const principal = yield* options.authenticate(incoming);
				if (route.route === 'stream') {
					return openWebSse(kernel, incoming, route.url, principal);
				}
				const read = Effect.tryPromise({
					try: (signal) => readBody(incoming, limits.maxFrameBytes, signal),
					catch: unavailable
				});
				if (route.route === 'control') {
					const control = httpControls(kernel, incoming, route.url, principal, yield* read);
					for (const frame of control.frames) {
						switch (frame.t) {
							case 'sub':
								subscriptions.reply(
									control.session,
									yield* applySub(control.session, control.principal, frame)
								);
								break;
							case 'ack':
								subscriptions.confirm(control.session, frame);
								break;
							case 'credit':
								subscriptions.credit(control.session, frame);
								break;
						}
					}
					return Response.json({ ok: true, frames: [] });
				}
				const body = route.post ? yield* read : queryFields(route.url.searchParams);
				reqId = requestId(body);
				const { frame, namespace } = httpRequest(route, incoming, body, reqId);
				const result = yield* request(principal, frame, namespace);
				return responseJson(offerHttpCut(kernel, subscriptions, principal, frame, result, namespace));
			}),
			(cause) => Effect.succeed(responseJson(requestError(reqId, Cause.squash(cause))))
		);
	});

	function handleRequestEffect(incoming: Request): Effect.Effect<Response> {
		return Effect.withFiber((fiber) => {
			const { signal } = incoming;
			if (signal.aborted) {
				return Effect.succeed(responseJson(requestError('', cancelledRequest())));
			}
			const abort = () => fiber.interruptUnsafe();
			signal.addEventListener('abort', abort, { once: true });
			return Effect.ensuring(
				withServices(routeRequest(incoming)),
				Effect.sync(() => signal.removeEventListener('abort', abort))
			);
		});
	}

	const run = <A>(effect: Effect.Effect<A, never, R>, signal?: AbortSignal) =>
		Effect.runPromise(withServices(effect), { signal });
	const attachWebSocket = websocketDriver(
		kernel,
		lifecycle,
		subscriptions,
		(principal, frame, namespace, signal) => run(request(principal, frame, namespace), signal),
		(connId, principal, frame, revoked, signal) => run(applySub(connId, principal, frame, revoked), signal),
		options.limits
	);
	return {
		contract,
		kernel,
		handleRequestEffect,
		attachWebSocket,
		fetch: (incoming) =>
			Effect.runPromise(handleRequestEffect(incoming)).catch((cause: unknown) => {
				if (!incoming.signal.aborted) {
					throw cause;
				}
				return responseJson(requestError('', cancelledRequest()));
			}),
		handleNodeSse: lifecycle.handleNodeSse,
		commit: (key, target, write) =>
			Effect.gen(function* () {
				const plan = yield* syncStep(() => prepareCommit(kernel, lifecycle.ensureOpen, key, target, write));
				const params = yield* encode(plan.params.schema, plan.params.value);
				const emission = yield* syncStep(() => plan.collect(params));
				return yield* encodeBatch(emission);
			}),
		resetScope: (key, target) =>
			Effect.suspend(() => encodePlan(resetScopePlan(kernel, lifecycle.ensureOpen, String(key), target))),
		publish: (key, scope, payload) =>
			Effect.gen(function* () {
				const feed = yield* syncStep(() => {
					lifecycle.ensureOpen();
					return publishFeed(String(key), scope);
				});
				const value = yield* encode(feed.event, payload);
				router.broadcastEvent(scope, crypto.randomUUID(), value);
			}),
		publishActor: (tenantId, actorId, payload) =>
			Effect.sync(() => {
				kernel.publishActorEvent(tenantId, actorId, payload);
			}),
		revokeScope: (principalId, scopeKey, reason) =>
			Effect.sync(() => kernel.revokeScope(principalId, scopeKey, reason)),
		startHeartbeat: () => Effect.sync(lifecycle.startHeartbeat),
		stopHeartbeat: () => Effect.sync(lifecycle.stopHeartbeat),
		stats: () => Effect.sync(() => kernel.stats()),
		dispose: () => Effect.sync(lifecycle.dispose)
	};
}

export function serveEffect<
	Feeds extends Record<string, AnyFeed>,
	Impl extends ServerImplEffect<NoInfer<Feeds>, unknown>,
	RAuth
>(
	contract: Contract<Feeds>,
	impl: Impl,
	options: ServeEffectOptions<NoInfer<Feeds>, RAuth>
): Effect.Effect<EffectSyncServer<Feeds>, never, RAuth | EffectReq<Impl>> {
	type Requirements = RAuth | EffectReq<Impl>;
	return Effect.map(Effect.context<Requirements>(), (context) => {
		// SAFETY: Lookup keeps each handler paired with the schemas from its own contract entry.
		const handlers = impl as Readonly<Record<string, RuntimeFeed<unknown, Requirements>>>;
		return createEffectServer(contract, handlers, options, Context.omit(Scope.Scope, Tracer.ParentSpan)(context));
	});
}

export function serveEffectScoped<
	Feeds extends Record<string, AnyFeed>,
	Impl extends ServerImplEffect<NoInfer<Feeds>, unknown>,
	RAuth
>(
	contract: Contract<Feeds>,
	impl: Impl,
	options: ServeEffectOptions<NoInfer<Feeds>, RAuth>
): Effect.Effect<EffectSyncServer<Feeds>, never, Scope.Scope | RAuth | EffectReq<Impl>> {
	return Effect.acquireRelease(
		Effect.tap(serveEffect(contract, impl, options), (server) => server.startHeartbeat()),
		(server) => server.dispose()
	);
}
