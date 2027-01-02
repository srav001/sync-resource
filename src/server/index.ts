import { createCodecCache } from '../contract/codec.ts';
import { standardCodecAdapter } from '../contract/index.ts';
import type {
	AnyActionSpec,
	AnyFeed,
	CodecAdapter,
	CollectionContract,
	CommitResult,
	Contract,
	EventPayloadOf,
	EventsFeedKeys,
	FeedItem,
	FeedParams,
	HasOutcome,
	OutcomeVal,
	SnapshotContext,
	SnapshotResult,
	StateFeedKeys,
	Val,
	ValueSnapshotResult
} from '../contract/index.ts';
import type { SyncLogConfig, TxLogStorageAdapter } from '../core/log.ts';
import * as Kernel from '../core/server-kernel.ts';
import type {
	KernelLimits,
	PositionedSnapshot,
	PrincipalContext,
	ResolvedSub,
	SnapshotRow
} from '../core/server-kernel.ts';
import { isSyncError, syncError } from '../shared/index.ts';
import type {
	ActionReqFrame,
	ClientWireFrame,
	HelloFrame,
	JsonValue,
	ResFrame,
	ResetReason,
	SnapshotReqFrame,
	SubAddSpec,
	SubFrame,
	SyncError,
	SyncWireError,
	WelcomeFrame
} from '../shared/index.ts';
import {
	cancelledRequest,
	createServerLifecycle,
	createSyncHttpHandler,
	offerHttpCut,
	orderedSubscriptions,
	readLimit,
	websocketDriver
} from './http.ts';
import type { DriverLimits, SyncHttpDriver, SyncHttpOptions, WebSocketLike } from './http.ts';
import type { NodeRawSocketLike, NodeSseResponseLike } from './node-sse.ts';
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
import type { ActionHandlers, EmissionPlan, EncodePlan, EncodeStep, RuntimeEmit, RuntimeSnapshot } from './shared.ts';

type ServerKernel<Feeds extends Record<string, AnyFeed> = Record<string, AnyFeed>> = Kernel.ServerKernel<Feeds>;

export { createMemoryTxLogAdapter, memoryLog, txLog } from '../core/log.ts';
export type {
	AppendLogInput,
	BeginReceiptResult,
	DurableJobRecord,
	LogEntry,
	MemoryLog,
	MemoryLogOptions,
	MutationReceiptKey,
	MutationReceiptMeta,
	MutationReceiptRecord,
	MutationReceiptResult,
	ReplayResult,
	SyncLog,
	SyncLogConfig,
	TxLog,
	TxLogStorageAdapter
} from '../core/log.ts';
export { ConnectionRouter } from '../core/router.ts';
export type { BroadcastDeltaInput, ConnectionSink, ConnectionSlot, RouterOptions, SubSlot } from '../core/router.ts';
export { makeScopeKey, makeSourceScope, ServerKernel } from '../core/server-kernel.ts';
export type {
	CatchUp,
	CommitEvent,
	FinalizedSnapshot,
	KernelLimits,
	LensProjection,
	MutationPreparation,
	PositionedSnapshot,
	PrincipalContext,
	PublishCommitInput,
	ResolvedSub,
	SnapshotGrantScope,
	SnapshotReplayOptions,
	SnapshotRow,
	SubApplication
} from '../core/server-kernel.ts';
export {
	createSyncHttpHandler,
	createWsSink,
	handleNodeSseRequest,
	readHello,
	readUpgradeHello,
	sendChunkedSnapshot
} from './http.ts';
export type { SnapshotChunkOptions, SyncHttpDriver, SyncHttpOptions, WebSocketLike } from './http.ts';
export { MAX_SAFE_LOG_SEQ, REVISION_STRIDE } from '../core/log.ts';
export { createNodeSseSink, createRawSseSink, createWebSseSink } from './node-sse.ts';
export type { NodeRawSocketLike, NodeSseResponseLike } from './node-sse.ts';

type Awaitable<T> = T | Promise<T>;

export interface ReadContext<Params> {
	readonly params: Params;
	readonly principal: PrincipalContext;
	readonly signal?: AbortSignal;
}

export interface ActionContext<Params, Input> extends ReadContext<Params> {
	readonly input: Input;
}

export interface AppendChange<Item> {
	readonly key: string;
	readonly field: Extract<keyof Item, string>;
	readonly textGen: number;
	readonly baseOffset: number;
	readonly chunk: string;
	readonly rev?: number;
}

export interface MutationEmitter<Item, Attached, Feeds extends Record<string, AnyFeed>> {
	upsert(row: Item, rev?: number): void;
	remove(key: string, rev?: number): void;
	append(change: AppendChange<Item>): void;
	attachUpsert<K extends Extract<keyof Attached, string>>(kind: K, row: FeedItem<Attached[K]>, rev?: number): void;
	attachRemove<K extends Extract<keyof Attached, string>>(kind: K, key: string, rev?: number): void;
	event(payload: JsonValue): void;
	event<K extends Extract<EventsFeedKeys<Feeds>, string>>(
		feed: K,
		scope: string,
		payload: EventPayloadOf<Feeds[K]>
	): void;
}

export type FeedEmitter<F extends AnyFeed, Feeds extends Record<string, AnyFeed>> = F extends {
	readonly _kind: 'collection';
	readonly attached?: infer Attached;
}
	? MutationEmitter<FeedItem<F>, NonNullable<Attached>, Feeds>
	: F extends { readonly _kind: 'value' }
		? Omit<MutationEmitter<FeedItem<F>, never, Feeds>, 'attachUpsert' | 'attachRemove'> & {
				readonly set: (item: FeedItem<F>, rev?: number) => void;
			}
		: never;

export interface CommitTarget<P> {
	readonly tenantId?: string;
	readonly tenants?: Iterable<string>;
	readonly broadcastConnected?: boolean;
	readonly params: P;
}

export interface ResetScopeTarget<P> {
	readonly tenantId?: string;
	readonly tenants?: Iterable<string>;
	readonly params: P;
	readonly actorId?: string;
	readonly reason?: ResetReason;
}

export interface CommitContext<Params, Input, Emit> extends ActionContext<Params, Input> {
	readonly emit: Emit;
	readonly mutationId: string;
	readonly attempt: number;
	readonly clientNamespace: string;
	readonly transaction?: TxLogStorageAdapter;
}

export interface JobStatusContext<Params> extends ReadContext<Params> {
	readonly jobId: string;
}

export type JobStatus<Outcome> =
	| { readonly status: 'pending' }
	| { readonly status: 'done'; readonly outcome: Outcome }
	| { readonly status: 'failed'; readonly error: SyncError | SyncWireError };

type ActionImpl<F extends AnyFeed, A extends AnyActionSpec, Feeds extends Record<string, AnyFeed>> = {
	readonly check?: (ctx: ActionContext<FeedParams<F>, Val<A['input']>>) => Awaitable<void>;
	readonly commit: (
		ctx: CommitContext<FeedParams<F>, Val<A['input']>, FeedEmitter<F, Feeds>>
	) => Awaitable<CommitResult<A>>;
} & (HasOutcome<A> extends true
	? { readonly status: (ctx: JobStatusContext<FeedParams<F>>) => Awaitable<JobStatus<OutcomeVal<A>>> }
	: { readonly status?: never });

interface FeedAccess<F extends AnyFeed> {
	readonly check: (ctx: ReadContext<FeedParams<F>>) => Awaitable<void>;
}

interface FeedScopes<F extends AnyFeed> {
	readonly scopes: (ctx: ReadContext<FeedParams<F>>) => Awaitable<readonly string[]>;
}

export type ServerImpl<Feeds extends Record<string, AnyFeed>> = {
	readonly [K in keyof Feeds]: FeedAccess<Feeds[K]> &
		(Feeds[K] extends CollectionContract<string, infer P, infer I, infer Q, infer M, infer Attached, infer Actions>
			? {
					readonly speculativeRead?: boolean;
					readonly snapshot: (
						ctx: SnapshotContext<P, Q> & ReadContext<FeedParams<Feeds[K]>>
					) => Awaitable<SnapshotResult<I, M, Attached>>;
				} & ActionHandlers<{
					readonly [A in keyof Actions]: ActionImpl<Feeds[K], Actions[A], Feeds>;
				}>
			: Feeds[K] extends {
						readonly _kind: 'value';
						readonly item: infer I;
						readonly actions: infer Actions extends Record<string, AnyActionSpec>;
				  }
				? {
						readonly speculativeRead?: boolean;
						readonly snapshot: (
							ctx: ReadContext<FeedParams<Feeds[K]>> & { readonly at: number }
						) => Awaitable<ValueSnapshotResult<I>>;
					} & ActionHandlers<{
						readonly [A in keyof Actions]: ActionImpl<Feeds[K], Actions[A], Feeds>;
					}>
				: Feeds[K] extends { readonly _kind: 'lens' }
					? FeedScopes<Feeds[K]> & {
							readonly snapshot?: (
								ctx: ReadContext<FeedParams<Feeds[K]>> & {
									readonly at: number;
									readonly limit: number;
									readonly after?: string;
								}
							) => Awaitable<LensSnapshot<FeedItem<Feeds[K]>>>;
						}
					: Partial<FeedScopes<Feeds[K]>>);
};

export interface LensSnapshot<Item> extends Omit<PositionedSnapshot, 'items'> {
	readonly items: readonly (Omit<SnapshotRow, 'row'> & { readonly row: Item })[];
}

export interface ServeOptions<Feeds extends Record<string, AnyFeed>> extends SyncHttpOptions {
	readonly log: SyncLogConfig<Feeds>;
	readonly codecs?: CodecAdapter;
	readonly limits?: KernelLimits & DriverLimits;
	readonly autoHeartbeat?: boolean;
}

export interface WebSocketSessionOptions {
	readonly connId?: string;
	readonly hello?: HelloFrame;
	readonly beforeControlReply?: (frame: SubFrame | Extract<ClientWireFrame, { readonly t: 'ack' }>) => Promise<void>;
}

export interface WebSocketSession {
	readonly connId: string;
	readonly onMessage: (raw: string) => Promise<void>;
	readonly onClose: () => void;
	readonly restore: (
		hello: HelloFrame,
		subs: readonly SubAddSpec[],
		revokedScopes?: readonly string[]
	) => Promise<void>;
}

export interface SyncServer<Feeds extends Record<string, AnyFeed>> {
	readonly contract: Contract<Feeds>;
	readonly kernel: ServerKernel<Feeds>;
	readonly fetch: (request: Request) => Promise<Response>;
	readonly handleNodeSse: (
		res: NodeSseResponseLike,
		principal: PrincipalContext,
		hello: HelloFrame
	) => { readonly connId: string; readonly welcome: WelcomeFrame };
	// EDGE_CASE: Pass an exclusively owned HTTP/1.1 socket after the host authenticates the request.
	readonly handleRawSse: (
		socket: NodeRawSocketLike,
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
	) => Promise<number | undefined>;
	readonly resetScope: <K extends keyof Feeds>(
		feed: K,
		target: ResetScopeTarget<FeedParams<Feeds[K]>>
	) => Promise<void>;
	readonly publish: <K extends EventsFeedKeys<Feeds>>(
		feed: K,
		scope: string,
		payload: EventPayloadOf<Feeds[K]>
	) => Promise<void>;
	readonly publishActor: (tenantId: string, actorId: string, payload: JsonValue) => void;
	readonly revokeScope: (principalId: string, scopeKey: string, reason?: string) => void;
	readonly startHeartbeat: () => void;
	readonly stopHeartbeat: () => void;
	readonly stats: () => ReturnType<ServerKernel['stats']>;
	readonly dispose: () => void;
	readonly [Symbol.dispose]: () => void;
}

interface RuntimeReadContext extends ReadContext<unknown> {
	readonly limit: number;
	readonly after?: string;
	readonly query?: unknown;
}

interface RuntimeAction {
	readonly check?: (ctx: ActionContext<unknown, unknown>) => Awaitable<void>;
	readonly commit: (ctx: CommitContext<unknown, unknown, RuntimeEmit>) => Awaitable<unknown>;
	readonly status?: (ctx: JobStatusContext<unknown>) => Awaitable<JobStatus<unknown>>;
}

interface RuntimeFeed {
	readonly check: (ctx: ReadContext<unknown>) => Awaitable<void>;
	readonly scopes?: (ctx: ReadContext<unknown>) => Awaitable<readonly string[]>;
	readonly snapshot?: (ctx: RuntimeReadContext & { readonly at: number }) => Awaitable<RuntimeSnapshot>;
	readonly speculativeRead?: boolean;
	readonly actions?: Readonly<Record<string, RuntimeAction>>;
}

export function serve<Feeds extends Record<string, AnyFeed>>(
	contract: Contract<Feeds>,
	impl: ServerImpl<NoInfer<Feeds>>,
	options: ServeOptions<NoInfer<Feeds>>
): SyncServer<Feeds> {
	const codec = createCodecCache(options.codecs ?? standardCodecAdapter);
	const kernel = new Kernel.ServerKernel(contract, options.log, options.limits, Kernel.createLensProjector(codec));
	const { router, log } = kernel;
	const withTransaction = transactionRunner(log);
	const lifecycle = createServerLifecycle(kernel);
	const subscriptions = orderedSubscriptions(kernel);
	const writeLimiter = pendingWriteLimiter(kernel.limits.maxPendingWritesPerPrincipal);
	// SAFETY: Runtime lookups pair each erased handler with the codecs from its own contract position.
	const { lookup, actionFor, eventFeed, publishFeed } = contractLookup<RuntimeAction, RuntimeFeed>(
		contract,
		impl as Readonly<Record<string, RuntimeFeed>>
	);

	function decodeError(cause: unknown): never {
		throw isSyncError(cause) ? cause : syncError('Validation', 'Invalid input', { cause });
	}

	function encodeError(cause: unknown): never {
		throw isSyncError(cause) ? cause : syncError('Validation', 'Invalid output', { cause });
	}

	function decode(schema: AnyActionSpec['input'], value: JsonValue): Awaitable<unknown> {
		try {
			const result = codec(schema).decode(value);
			return result instanceof Promise ? result.catch(decodeError) : result;
		} catch (cause) {
			decodeError(cause);
		}
	}

	function encode<T>(schema: AnyActionSpec['input'], value: T): Awaitable<JsonValue> {
		try {
			const result = codec(schema).encode(value);
			return result instanceof Promise ? result.then(wireJson, encodeError) : wireJson(result);
		} catch (cause) {
			encodeError(cause);
		}
	}

	async function finishEncodePlan<T>(plan: EncodePlan<T>, pending: Promise<JsonValue>): Promise<T> {
		let step = plan.next(await pending);
		while (!step.done) {
			const wire = encode(step.value.schema, step.value.value);
			step = plan.next(wire instanceof Promise ? await wire : wire);
		}
		return step.value;
	}

	function encodePlan<T>(plan: EncodePlan<T>): Awaitable<T> {
		let step = plan.next();
		while (!step.done) {
			const wire = encode(step.value.schema, step.value.value);
			if (wire instanceof Promise) {
				return finishEncodePlan(plan, wire);
			}
			step = plan.next(wire);
		}
		return step.value;
	}

	async function finishEncodeBatch<T>(
		steps: readonly EncodeStep[],
		encoded: JsonValue[],
		startIndex: number,
		firstWire: Promise<JsonValue>,
		finish: (encoded: readonly JsonValue[]) => T
	): Promise<T> {
		let nextIndex = startIndex + 1;
		let failed = false;
		let firstError: unknown;
		const recordError = (cause: unknown) => {
			if (!failed) {
				failed = true;
				firstError = cause;
			}
		};
		async function runWorker(initial?: Promise<JsonValue>): Promise<void> {
			if (initial !== undefined) {
				try {
					encoded[startIndex] = await initial;
				} catch (cause) {
					recordError(cause);
					return;
				}
			}
			while (!failed && nextIndex < steps.length) {
				const index = nextIndex++;
				const step = steps[index]!;
				try {
					const wire = encode(step.schema, step.value);
					encoded[index] = wire instanceof Promise ? await wire : wire;
				} catch (cause) {
					recordError(cause);
					return;
				}
			}
		}
		const workerCount = Math.min(MAX_ASYNC_ENCODE_CONCURRENCY, steps.length - startIndex);
		const workers: Promise<void>[] = [runWorker(firstWire)];
		for (let w = 1; w < workerCount && !failed && nextIndex < steps.length; w++) {
			workers.push(runWorker());
		}
		await Promise.all(workers);
		if (failed) {
			throw firstError;
		}
		return finish(encoded);
	}

	function encodeBatch<T>({ steps, finish }: EmissionPlan<T>): Awaitable<T> {
		const encoded = new Array<JsonValue>(steps.length);
		for (let i = 0; i < steps.length; i++) {
			const step = steps[i]!;
			const wire = encode(step.schema, step.value);
			if (wire instanceof Promise) {
				return finishEncodeBatch(steps, encoded, i, wire, finish);
			}
			encoded[i] = wire;
		}
		return finish(encoded);
	}

	async function resolveSub(
		principal: PrincipalContext,
		spec: SubAddSpec,
		revoked: readonly string[],
		signal?: AbortSignal
	): Promise<ResolvedSub> {
		try {
			const actor = checkSubScope(spec, revoked);
			if (actor) {
				return actor;
			}
			readLimit(spec, options.limits);
			const { feed, handler } = lookup(spec.feed);
			const ctx = { principal, params: await decode(feed.params, spec.params), signal };
			signal?.throwIfAborted();
			await handler.check(ctx);
			if (feed._kind === 'collection' && feed.query !== undefined) {
				await decode(feed.query, spec.query ?? null);
			}
			return resolvedSub(
				principal,
				spec,
				revoked,
				feed._kind === 'lens' || feed._kind === 'events' ? await handler.scopes?.(ctx) : undefined
			);
		} catch (cause) {
			return { subId: spec.subId, gen: spec.gen, denied: requestError('', cause).error };
		}
	}

	async function applySub(
		connId: string,
		principal: PrincipalContext,
		frame: SubFrame,
		revoked: readonly string[],
		signal?: AbortSignal
	) {
		const plan = subscriptionPlan(kernel, lifecycle.ensureOpen, subscriptions, connId, frame);
		const resolved = await Promise.all(plan.add.map((spec) => resolveSub(principal, spec, revoked, signal)));
		signal?.throwIfAborted();
		return plan.apply(resolved);
	}

	async function snapshot(
		frame: SnapshotReqFrame,
		principal: PrincipalContext,
		namespace?: string,
		signal?: AbortSignal
	): Promise<ResFrame> {
		const { feed, handler } = lookup(frame.feed);
		const plan = snapshotRequestPlan(kernel, feed, handler, frame, principal, namespace);
		const read = plan.read;
		const limit = readLimit(frame, options.limits);
		const params = await decode(feed.params, frame.params);
		const query = plan.querySchema !== undefined ? await decode(plan.querySchema, frame.query ?? null) : undefined;
		const ctx = { principal, params, query, limit, after: frame.after, signal };
		signal?.throwIfAborted();
		let cut: SnapshotCut;
		let data: RuntimeSnapshot;
		let sourceScopes: readonly string[] | undefined;
		if (plan.speculative) {
			cut = plan.cut();
			[data] = await Promise.all([
				Promise.resolve().then(() => read({ ...ctx, at: cut.at })),
				Promise.resolve().then(() => handler.check(ctx))
			]);
		} else {
			await handler.check(ctx);
			signal?.throwIfAborted();
			if (plan.lens) {
				sourceScopes = await handler.scopes?.(ctx);
			}
			signal?.throwIfAborted();
			cut = plan.cut();
			data = await read({ ...ctx, at: cut.at });
		}
		signal?.throwIfAborted();
		const encodedPage = encodePlan(plan.encode(data, cut.at));
		const page = encodedPage instanceof Promise ? await encodedPage : encodedPage;
		signal?.throwIfAborted();
		const replay = plan.reply(page, sourceScopes, query, cut);
		let step = replay.next();
		while (!step.done) {
			signal?.throwIfAborted();
			const decoded = decode(step.value.schema, step.value.wire);
			const value = decoded instanceof Promise ? await decoded : decoded;
			signal?.throwIfAborted();
			step = replay.next(value);
		}
		return step.value;
	}

	async function mutate(frame: ActionReqFrame, principal: PrincipalContext, signal?: AbortSignal): Promise<ResFrame> {
		const { feed, spec, action, handler } = actionFor(frame.feed, frame.action);
		const { reqId, mutationId, attempt, clientNamespace } = frame;
		const sourceScope = validateMutation(principal, frame, feed.name);
		const ctx = {
			principal,
			params: await decode(feed.params, frame.params),
			input: await decode(spec.input, frame.input)
		};
		const encodeActionError = async (cause: unknown): Promise<JsonValue | undefined> => {
			if (spec.error === undefined || isSyncError(cause)) {
				return undefined;
			}
			try {
				return await encode(spec.error, cause);
			} catch {
				return undefined;
			}
		};
		signal?.throwIfAborted();
		try {
			const checkContext = { ...ctx, signal };
			await (action.check ? action.check(checkContext) : handler.check(checkContext));
		} catch (cause) {
			return actionRejectedResponse(reqId, false, cause, await encodeActionError(cause));
		}
		signal?.throwIfAborted();
		let rollback: ResFrame | undefined;
		async function execute(
			mutations: Kernel.MutationSession,
			transaction?: TxLogStorageAdapter
		): Promise<MutationExecution> {
			signal?.throwIfAborted();
			rollback = undefined;
			const prep = mutations.prepareMutation(principal, frame, spec);
			if (prep.kind !== 'execute') {
				return { response: prepareReply(reqId, prep) };
			}
			const changes = collectEmission(feed, principal.tenantId, sourceScope, eventFeed);
			let committed = false;
			try {
				const value = await action.commit({
					...ctx,
					emit: changes.emit,
					mutationId,
					attempt,
					clientNamespace,
					transaction
				});
				committed = true;
				changes.close();
				const planned = encodeBatch(encodeMutation(changes, spec, value));
				const { output, jobId, ops, events } = planned instanceof Promise ? await planned : planned;
				return persistCommit(mutations, prep.key, frame, principal, sourceScope, ops, events, output, jobId);
			} catch (cause) {
				changes.close();
				const response = committed
					? requestError(
							reqId,
							syncError('OutcomeUnknown', 'Mutation outcome could not be recorded', { cause })
						)
					: actionRejectedResponse(reqId, true, cause, await encodeActionError(cause));
				if (transaction) {
					// EDGE_CASE: A failed action must roll back domain writes as well as the journal reservation.
					rollback = response;
					throw rollbackSentinel;
				}
				finishFailedMutation(mutations, prep.key, response);
				return { response };
			}
		}
		const writeKey = withTransaction ? writeLimiter.acquire(principal) : undefined;
		if (withTransaction && writeKey === undefined) {
			return requestError(reqId, syncError('RateLimited', 'Too many pending mutations'));
		}
		try {
			const result = withTransaction
				? await withTransaction((tx) => execute(kernel.mutationSession(tx), tx)).catch(
						(cause: unknown): MutationExecution => ({ response: rollback ?? requestError(reqId, cause) })
					)
				: await execute(kernel);
			if ('entry' in result) {
				kernel.broadcastCommit(result.entry, result.events);
			}
			return result.response;
		} finally {
			if (writeKey !== undefined) {
				writeLimiter.release(writeKey);
			}
		}
	}

	const request: SyncHttpDriver['request'] = async (principal, frame, namespace, signal) => {
		try {
			lifecycle.ensureOpen();
			signal?.throwIfAborted();
			switch (frame.op) {
				case 'snapshot':
				case 'extend':
					return await snapshot(frame, principal, checkNamespace(principal, namespace), signal);
				case 'action':
					return await mutate(frame, principal, signal);
				case 'jobStatus': {
					const { feed, spec, action, handler } = actionFor(frame.feed, frame.action);
					const plan = jobStatusRequestPlan(log, principal.tenantId, frame, action, spec);
					const ctx = { params: await decode(feed.params, frame.params), principal, signal };
					signal?.throwIfAborted();
					await handler.check(ctx);
					plan.verify();
					signal?.throwIfAborted();
					return await encodePlan(plan.reply(await action.status!({ ...ctx, jobId: frame.jobId })));
				}
			}
		} catch (cause) {
			return requestError(frame.reqId, signal?.aborted ? cancelledRequest() : cause);
		}
	};

	const fetch = createSyncHttpHandler(
		{
			kernel,
			async control(connId, principal, frame, signal) {
				lifecycle.ensureOpen();
				switch (frame.t) {
					case 'sub':
						subscriptions.reply(connId, await applySub(connId, principal, frame, [], signal));
						break;
					case 'ack':
						subscriptions.confirm(connId, frame);
						break;
					case 'credit':
						subscriptions.credit(connId, frame);
						break;
				}
				return undefined;
			},
			async request(principal, frame, namespace, signal) {
				const result = await request(principal, frame, namespace, signal);
				return offerHttpCut(kernel, subscriptions, principal, frame, result, namespace);
			}
		},
		{
			...options,
			authenticate(incoming) {
				lifecycle.ensureOpen();
				return options.authenticate(incoming);
			}
		}
	);
	const { startHeartbeat, stopHeartbeat, dispose, handleNodeSse, handleRawSse } = lifecycle;
	if (options.autoHeartbeat) {
		startHeartbeat();
	}
	return {
		contract,
		kernel,
		fetch,
		handleNodeSse,
		handleRawSse,
		startHeartbeat,
		stopHeartbeat,
		dispose,
		attachWebSocket: websocketDriver(kernel, lifecycle, subscriptions, request, applySub, options.limits),
		async commit(key, target, write) {
			const plan = prepareCommit(kernel, lifecycle.ensureOpen, key, target, write);
			const params = encode(plan.params.schema, plan.params.value);
			return encodeBatch(plan.collect(params instanceof Promise ? await params : params));
		},
		resetScope: async (key, target) =>
			encodePlan(resetScopePlan(kernel, lifecycle.ensureOpen, String(key), target)),
		async publish(key, scope, payload) {
			lifecycle.ensureOpen();
			const feed = publishFeed(String(key), scope);
			router.broadcastEvent(scope, crypto.randomUUID(), await encode(feed.event, payload));
		},
		publishActor: (tenantId, actorId, payload) => {
			kernel.publishActorEvent(tenantId, actorId, payload);
		},
		revokeScope: kernel.revokeScope.bind(kernel),
		stats: kernel.stats.bind(kernel),
		[Symbol.dispose]: dispose
	};
}
