import { Cause, Effect, Exit, Fiber, Queue, Schema, SchemaIssue, Stream } from 'effect';
import type { Scope } from 'effect';

import { standardCodecAdapter } from '../contract/index.ts';
import type {
	ActionErr,
	ActionOut,
	AnyActionSpec,
	AnyFeed,
	CodecAdapter,
	Contract,
	FeedParams,
	HasOutcome,
	OutcomeActionKeys,
	OutcomeVal,
	RuntimeCodec,
	Val,
	Wire
} from '../contract/index.ts';
import { normalizeSyncError } from '../shared/index.ts';
import type { SyncError } from '../shared/index.ts';
import { connect, DecodedActionError } from './core.ts';
import type { ClientTree, ConnectOptions, EventsHandle, LensWindowHandle, SyncClientControl } from './core.ts';

export {
	createBroadcastChannelPort,
	createMemoryMultiTabBus,
	createWebLockAdapter,
	httpSseTransport,
	memoryCacheAdapter,
	transactionalCacheAdapter,
	wsTransport
} from './core.ts';
export type {
	CacheAdapter,
	CachedWindowRecord,
	CacheEntry,
	CachePermit,
	CacheStore,
	CacheTransaction,
	CacheTransactionMode,
	CacheWork,
	ClientStats,
	ConnectOptions,
	EventOptions,
	EventsHandle,
	HttpSseOptions,
	LeaderRole,
	LockAdapter,
	MultiTabOptions,
	Port,
	SyncClientControl,
	SyncTransport,
	WindowDataState,
	WindowStatus,
	WsOptions
} from './core.ts';

function runCodec<T>(effect: Effect.Effect<T, Schema.SchemaError>): T | Promise<T> {
	const fiber = Effect.runFork(effect);
	const result = fiber.pollUnsafe();
	if (!result) {
		return Effect.runPromise(Fiber.join(fiber)).catch((cause) => {
			throw normalizeSyncError(cause, 'Validation');
		});
	}
	if (Exit.isSuccess(result)) {
		return result.value;
	}
	throw normalizeSyncError(Cause.squash(result.cause), 'Validation');
}

function syncFirst<In, Out>(
	runExit: (input: In) => Exit.Exit<Out, Schema.SchemaError>,
	runEffect: (input: In) => Effect.Effect<Out, Schema.SchemaError>
): (input: In) => Out | Promise<Out> {
	let asyncOnly = false;
	return (input) => {
		if (asyncOnly) {
			return runCodec(runEffect(input));
		}
		const exit = runExit(input);
		if (Exit.isSuccess(exit)) {
			return exit.value;
		}
		const squashed = Cause.squash(exit.cause);
		if (Cause.isAsyncFiberError(squashed)) {
			asyncOnly = true;
			return Effect.runPromise(Fiber.join(squashed.fiber as Fiber.Fiber<Out, SchemaIssue.Issue>)).catch(
				(cause) => {
					const error = SchemaIssue.isIssue(cause) ? new Schema.SchemaError(cause) : cause;
					throw normalizeSyncError(error, 'Validation');
				}
			);
		}
		throw normalizeSyncError(squashed, 'Validation');
	};
}

export const effectClientCodecAdapter: CodecAdapter = {
	compile<S>(schema: S): RuntimeCodec<Wire<S>, Val<S>> {
		if (!Schema.isSchema(schema)) {
			return standardCodecAdapter.compile(schema);
		}
		const codec = Schema.toCodecJson(schema as Schema.Codec<Val<S>, Wire<S>>);
		const decodeExit = Schema.decodeUnknownExit(codec);
		const encodeExit = Schema.encodeExit(codec);
		let decodeEffect: ReturnType<typeof Schema.decodeUnknownEffect<typeof codec>> | undefined;
		let encodeEffect: ReturnType<typeof Schema.encodeEffect<typeof codec>> | undefined;
		return {
			decode: syncFirst(decodeExit, (wire) => (decodeEffect ??= Schema.decodeUnknownEffect(codec))(wire)),
			encode: syncFirst(encodeExit, (value) => (encodeEffect ??= Schema.encodeEffect(codec))(value))
		} as RuntimeCodec<Wire<S>, Val<S>>;
	}
};

export function scoped<T extends Disposable>(acquire: () => T): Effect.Effect<T, never, Scope.Scope> {
	return Effect.acquireRelease(Effect.sync(acquire), (handle) => Effect.sync(() => handle[Symbol.dispose]()));
}

type FeedsMap = Record<string, AnyFeed>;
type Actions = Readonly<Record<string, AnyActionSpec>>;

export type ActionReturnEffect<A extends AnyActionSpec> = Effect.Effect<
	HasOutcome<A> extends true
		? {
				readonly output: ActionOut<A>;
				readonly jobId: string;
				readonly outcome: Effect.Effect<OutcomeVal<A>, SyncError | ActionErr<A>>;
			}
		: ActionOut<A>,
	SyncError | ActionErr<A>
>;

type EffectReadMethods = 'extend' | 'refresh';
type EffectReadHandle<T> = Omit<T, EffectReadMethods> & {
	readonly [K in Extract<keyof T, EffectReadMethods>]: () => Effect.Effect<void, SyncError>;
};

type EffectBinding<B, F> = {
	readonly [K in keyof B]: K extends 'window' | 'open'
		? B[K] extends (...args: infer Args) => infer H
			? (...args: Args) => EffectReadHandle<H>
			: never
		: F extends { readonly actions: infer A extends Actions }
			? K extends 'act'
				? { readonly [N in keyof A]: (input: Val<A[N]['input']>) => ActionReturnEffect<A[N]> }
				: K extends 'job'
					? {
							readonly [N in OutcomeActionKeys<A>]: (
								jobId: string
							) => Effect.Effect<OutcomeVal<A[N]>, SyncError>;
						}
					: B[K]
			: B[K];
};

export type EffectClientTree<Feeds extends FeedsMap> = {
	readonly [K in keyof Feeds]: (
		params: FeedParams<Feeds[K]>
	) => EffectBinding<ReturnType<ClientTree<Feeds>[K]>, Feeds[K]>;
};

function asEffect<T>(run: (signal: AbortSignal) => Promise<T>): Effect.Effect<T, SyncError> {
	return Effect.tryPromise({ try: run, catch: (cause) => normalizeSyncError(cause) });
}

type RuntimeRead = (signal?: AbortSignal) => Promise<void>;
type RuntimeJob = (jobId: string, signal?: AbortSignal) => Promise<unknown>;

function wrapRead<T extends { readonly refresh: RuntimeRead }>(handle: T) {
	return { ...handle, refresh: () => asEffect((signal) => handle.refresh(signal)) };
}

interface RuntimeBinding {
	readonly act?: Readonly<Record<string, (input: never) => Promise<unknown>>>;
	readonly job?: Readonly<Record<string, RuntimeJob>>;
	readonly open?: () => { readonly refresh: RuntimeRead };
	readonly window?: (...args: never[]) => LensWindowHandle<unknown>;
}

function wrapBinding(binding: RuntimeBinding) {
	const { open, window, act, job } = binding;
	return {
		...binding,
		...(open && { open: () => wrapRead(open()) }),
		...(window && {
			window: (...args: never[]) => {
				const handle = window(...args);
				return { ...wrapRead(handle), extend: () => asEffect((signal) => handle.extend(signal)) };
			}
		}),
		...(act && {
			act: Object.fromEntries(
				Object.entries(act).map(([name, run]) => [
					name,
					(input: never) =>
						Effect.tryPromise({
							try: async () => {
								const result = await run(input);
								const wait = job?.[name];
								if (!wait) {
									return result;
								}
								const { output, jobId } = result as {
									readonly output: unknown;
									readonly jobId: string;
								};
								return { output, jobId, outcome: asEffect((signal) => wait(jobId, signal)) };
							},
							catch: (cause) =>
								cause instanceof DecodedActionError ? cause.value : normalizeSyncError(cause)
						})
				])
			)
		}),
		...(job && {
			job: Object.fromEntries(
				Object.entries(job).map(([name, run]) => [
					name,
					(jobId: string) => asEffect((signal) => run(jobId, signal))
				])
			)
		})
	};
}

export function connectEffect<Feeds extends FeedsMap>(
	contract: Contract<Feeds>,
	options: ConnectOptions
): EffectClientTree<Feeds> & { readonly $client: SyncClientControl } {
	const client = connect(contract, { ...options, codecs: options.codecs ?? effectClientCodecAdapter }, true);
	const feeds: FeedsMap = contract.feeds;
	const tree = Object.fromEntries(
		Object.keys(feeds).map((key) => [key, (params: never) => wrapBinding(client[key]!(params) as RuntimeBinding)])
	);
	return Object.assign(tree as EffectClientTree<Feeds>, { $client: client.$client });
}

type Subscription<T> = (listener: (value: T) => void) => (() => void) | EventsHandle;

function subscriptionStream<T>(
	subscribe: Subscription<T>,
	strategy: 'sliding' | 'dropping',
	bufferSize: number
): Stream.Stream<T> {
	return Stream.callback<T>(
		(queue) =>
			Effect.acquireRelease(
				Effect.sync(() =>
					subscribe((value) => {
						Queue.offerUnsafe(queue, value);
					})
				),
				(subscription) =>
					Effect.sync(() => {
						if ('dispose' in subscription) {
							subscription.dispose();
						} else {
							subscription();
						}
					})
			),
		{ strategy, bufferSize }
	);
}

export function eventsStream<T>(subscribe: Subscription<T>): Stream.Stream<T> {
	return subscriptionStream(subscribe, 'dropping', 256);
}

function readStream<T>(read: () => T, subscribe: (listener: () => void) => () => void): Stream.Stream<T> {
	return subscriptionStream(
		(emit) => {
			const stop = subscribe(() => emit(read()));
			emit(read());
			return stop;
		},
		'sliding',
		1
	);
}

export function windowIdsStream(
	handle: Pick<LensWindowHandle<unknown>, 'ids' | 'subscribeIds'>
): Stream.Stream<readonly string[]> {
	return readStream(
		() => handle.ids(),
		(listener) => handle.subscribeIds(listener)
	);
}

export function rowStream<Item>(
	handle: Pick<LensWindowHandle<Item>, 'row' | 'subscribeRow'>,
	id: string
): Stream.Stream<Item | undefined> {
	return readStream(
		() => handle.row(id),
		(listener) => handle.subscribeRow(id, listener)
	);
}
