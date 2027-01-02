import { Cause, Effect, Exit, Fiber, Queue, Schema, Stream } from 'effect';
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
import { connectClient, DecodedActionError } from './client-connect.ts';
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
	CacheFreshnessTouch,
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

function unwrapExit<A>(exit: Exit.Exit<A, Schema.SchemaError>): A {
	if (Exit.isSuccess(exit)) {
		return exit.value;
	}
	throw normalizeSyncError(Cause.squash(exit.cause), 'Validation');
}

function runSchema<A>(effect: Effect.Effect<A, Schema.SchemaError>): A | Promise<A> {
	const fiber = Effect.runFork(effect);
	const polled = fiber.pollUnsafe();
	if (polled) {
		return unwrapExit(polled);
	}
	return Effect.runPromiseExit(Fiber.join(fiber)).then(unwrapExit);
}

export const effectClientCodecAdapter: CodecAdapter = {
	compile<S>(schema: S): RuntimeCodec<Wire<S>, Val<S>> {
		if (!Schema.isSchema(schema)) {
			return standardCodecAdapter.compile(schema);
		}
		// SAFETY: schema passed Schema.isSchema above, and S is the contract schema whose decoded and encoded types are Val<S> and Wire<S>.
		const codec = Schema.toCodecJson(schema as Schema.Codec<Val<S>, Wire<S>>);
		const decode = Schema.decodeUnknownEffect(codec);
		const encode = Schema.encodeEffect(codec);
		// SAFETY: toCodecJson types the encoded side as Schema.Json; for a JSON contract schema S that value is Wire<S>.
		return {
			decode: (wire) => runSchema(decode(wire)),
			encode: (value) => runSchema(encode(value))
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
type RuntimeValueRead = { readonly refresh: RuntimeRead };

function wrapRead(handle: RuntimeValueRead | LensWindowHandle<unknown>) {
	const refresh = () => asEffect((signal) => handle.refresh(signal));
	return 'extend' in handle
		? { ...handle, refresh, extend: () => asEffect((signal) => handle.extend(signal)) }
		: { ...handle, refresh };
}

interface RuntimeBinding {
	readonly act?: Readonly<Record<string, (input: never) => Promise<unknown>>>;
	readonly job?: Readonly<Record<string, RuntimeJob>>;
	readonly open?: () => RuntimeValueRead;
	readonly window?: (...args: never[]) => LensWindowHandle<unknown>;
}

function wrapBinding(binding: RuntimeBinding) {
	const { open, window, act, job } = binding;
	const wrapped: { open?: unknown; window?: unknown; act?: unknown; job?: unknown } = { ...binding };
	if (open) {
		wrapped.open = () => wrapRead(open());
	}
	if (window) {
		wrapped.window = (...args: never[]) => wrapRead(window(...args));
	}
	if (act) {
		const actions: Record<string, (input: never) => unknown> = {};
		for (const [name, run] of Object.entries(act)) {
			actions[name] = (input: never) =>
				Effect.tryPromise({
					try: async () => {
						const result = await run(input);
						const wait = job?.[name];
						if (!wait) {
							return result;
						}
						// SAFETY: wait exists only for actions with an outcome, and client.act returns { output, jobId } for those.
						const { output, jobId } = result as {
							readonly output: unknown;
							readonly jobId: string;
						};
						return { output, jobId, outcome: asEffect((signal) => wait(jobId, signal)) };
					},
					catch: (cause) => (cause instanceof DecodedActionError ? cause.value : normalizeSyncError(cause))
				});
		}
		wrapped.act = actions;
	}
	if (job) {
		const jobs: Record<string, (jobId: string) => unknown> = {};
		for (const [name, run] of Object.entries(job)) {
			jobs[name] = (jobId: string) => asEffect((signal) => run(jobId, signal));
		}
		wrapped.job = jobs;
	}
	return wrapped;
}

export function connectEffect<Feeds extends FeedsMap>(
	contract: Contract<Feeds>,
	options: ConnectOptions
): EffectClientTree<Feeds> & { readonly $client: SyncClientControl } {
	const client = connectClient(
		contract,
		{ ...options, codecs: options.codecs ?? effectClientCodecAdapter },
		'effect'
	);
	const feeds: FeedsMap = contract.feeds;
	const tree: Record<string, (params: never) => ReturnType<typeof wrapBinding>> = {};
	for (const key of Object.keys(feeds)) {
		// SAFETY: connect returns one RuntimeBinding per contract feed, so client[key] is that feed's binding.
		tree[key] = (params: never) => wrapBinding(client[key]!(params) as RuntimeBinding);
	}
	// SAFETY: tree holds one binding per contract feed, which is the shape EffectClientTree describes.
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
