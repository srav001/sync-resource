import type {
	ActionOut,
	AnyActionSpec,
	AnyCollectionContract,
	AnyFeed,
	CodecAdapter,
	Contract,
	EventPayloadOf,
	FeedItem,
	FeedParams,
	HasOutcome,
	OutcomeActionKeys,
	OutcomeVal,
	Val,
	WindowArgs,
	WindowOptions
} from '../contract/index.ts';
import type { LeaderRole, LockAdapter } from '../core/leader.ts';
import type { WindowDataState, WindowStatus } from '../core/replica.ts';
import type { EventFrame, JsonValue, Port, SyncError } from '../shared/index.ts';
import type { CacheAdapter } from './cache.ts';
import { connectClient, DecodedActionError, setHandleBatch, trustedTransport } from './client-connect.ts';
import { httpSseTransport as createHttpSseTransport, wsTransport as createWsTransport } from './transports.ts';
import type { HttpSseOptions, SyncTransport, WsOptions } from './transports.ts';

export { memoryCacheAdapter, transactionalCacheAdapter } from './cache.ts';
export { DecodedActionError, setHandleBatch };
export { createBroadcastChannelPort, createMemoryMultiTabBus, createWebLockAdapter } from './transports.ts';
export type {
	ClientWebSocketLike,
	HttpSseOptions,
	MemoryMultiTabBus,
	StreamHandlers,
	SyncTransport,
	TransportConnection,
	WsOptions
} from './transports.ts';
export type {
	CacheAdapter,
	CacheEntry,
	CacheFence,
	CacheFreshnessTouch,
	CacheIdentity,
	CachePermit,
	CacheStore,
	CacheTransaction,
	CacheTransactionMode,
	CacheWork
} from './cache.ts';
export type { CachedWindowRecord } from '../core/client-kernel.ts';
export type { LeaderRole, LockAdapter } from '../core/leader.ts';
export type { WindowDataState, WindowStatus } from '../core/replica.ts';
export type { Port } from '../shared/index.ts';

export function httpSseTransport(baseUrl: string, options?: HttpSseOptions): SyncTransport {
	return trustedTransport(createHttpSseTransport(baseUrl, options));
}

export function wsTransport(url: string, options?: WsOptions): SyncTransport {
	return trustedTransport(createWsTransport(url, options));
}

type Listener = () => void;
type FeedsMap = Record<string, AnyFeed>;
type Actions = Readonly<Record<string, AnyActionSpec>>;
type Attached = Readonly<Record<string, AnyCollectionContract>>;

export interface EventsHandle extends Disposable {
	dispose(this: void): void;
}

export interface LensWindowHandle<Item> extends EventsHandle {
	ids(): readonly string[];
	row(id: string): Item | undefined;
	status(): WindowStatus;
	dataState(): WindowDataState;
	error(): SyncError | undefined;
	hasMore(): boolean;
	extend(signal?: AbortSignal): Promise<void>;
	refresh(signal?: AbortSignal): Promise<void>;
	subscribeIds(listener: Listener): () => void;
	subscribeRow(id: string, listener: Listener): () => void;
}

export interface WindowHandle<Item, Meta, Att extends Attached> extends LensWindowHandle<Item> {
	attached<Kind extends keyof Att>(kind: Kind, id: string): Val<Att[Kind]['item']> | undefined;
	meta(this: void): Meta | undefined;
	subscribeAttached(kind: string, id: string, listener: Listener): () => void;
}

export interface ValueHandle<Item> extends EventsHandle {
	value(): Item | undefined;
	status(): WindowStatus;
	dataState(): WindowDataState;
	error(): SyncError | undefined;
	refresh(signal?: AbortSignal): Promise<void>;
	subscribe(listener: Listener): () => void;
}

export interface EventOptions {
	readonly tabs?: 'one' | 'all';
}

export type ActionReturnPromise<A extends AnyActionSpec> = Promise<
	HasOutcome<A> extends true
		? { readonly output: ActionOut<A>; readonly jobId: string; readonly outcome: Promise<OutcomeVal<A>> }
		: ActionOut<A>
>;

type ActionBindings<A extends Actions> = {
	readonly act: { readonly [K in keyof A]: (input: Val<A[K]['input']>) => ActionReturnPromise<A[K]> };
} & (OutcomeActionKeys<A> extends never
	? object
	: {
			readonly job: {
				readonly [K in OutcomeActionKeys<A>]: (
					jobId: string,
					signal?: AbortSignal
				) => Promise<OutcomeVal<A[K]>>;
			};
		});

export type ClientTree<Feeds extends FeedsMap> = {
	readonly [K in keyof Feeds]: (params: FeedParams<Feeds[K]>) => FeedBinding<Feeds[K]>;
};

type FeedBinding<F extends AnyFeed> = F extends AnyCollectionContract
	? ActionBindings<F['actions']> & {
			window(
				...args: WindowArgs<F['query']>
			): WindowHandle<FeedItem<F>, Val<F['meta']>, NonNullable<F['attached']>>;
		}
	: F extends { readonly _kind: 'value'; readonly actions: infer A extends Actions }
		? ActionBindings<A> & {
				open(): ValueHandle<FeedItem<F>>;
			}
		: F extends { readonly _kind: 'lens' }
			? {
					window(options?: WindowOptions): LensWindowHandle<FeedItem<F>>;
				}
			: {
					on(
						listener: (payload: EventPayloadOf<F>, event: EventFrame) => void,
						options?: EventOptions
					): EventsHandle;
				};

export interface MultiTabOptions {
	readonly channelName?: string;
	readonly port?: Port;
	readonly locks?: LockAdapter;
	readonly staleLeaderTimeoutMs?: number;
}

export interface ConnectOptions {
	readonly transport: SyncTransport;
	readonly codecs?: CodecAdapter;
	readonly cache?: CacheAdapter;
	readonly cacheSaveDebounceMs?: number;
	readonly batch?: (run: () => void) => void;
	readonly principalKey?: string;
	readonly clientNamespace?: string;
	readonly tabId?: string;
	readonly multiTab?: boolean | MultiTabOptions;
	readonly reconnectBaseMs?: number;
	readonly reconnectMaxMs?: number;
	readonly jobPollIntervalMs?: number;
}

export interface ClientStats {
	readonly connected: boolean;
	readonly role: LeaderRole;
	readonly term: number;
	readonly windows: number;
	readonly pendingActions: number;
	readonly reconnects: number;
	readonly lastError?: SyncError;
}

export interface SyncClientControl extends EventsHandle {
	isConnected(): boolean;
	role(): LeaderRole;
	term(): number;
	notifyFocus(): void;
	abdicate(): void;
	reconnect(): void;
	stats(): ClientStats;
	actorOn(listener: (payload: JsonValue, event: EventFrame) => void, options?: EventOptions): EventsHandle;
}

export function connect<Feeds extends FeedsMap>(
	contract: Contract<Feeds>,
	options: ConnectOptions
): ClientTree<Feeds> & { readonly $client: SyncClientControl } {
	return connectClient(contract, options, 'promise');
}
