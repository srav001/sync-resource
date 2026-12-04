import type { SyncEnvelope, SyncError, SyncPosition } from '../shared/index.ts';
import type { SyncResult } from '../shared/result.ts';

export interface MethodType<TQuery, TInput, TOutput> {
	readonly query: TQuery;
	readonly input: TInput;
	readonly output: TOutput;
}

export interface ManagerTypeShape {
	readonly key: string;
	readonly params: object;
	readonly methods: Partial<
		Record<'get' | 'list' | 'add' | 'mutate' | 'delete', MethodType<unknown, unknown, unknown>>
	>;
}

export interface PageState {
	readonly cursorIn?: string;
	readonly cursorOut?: string;
	readonly ids: readonly string[];
	readonly complete: boolean;
	readonly stale: boolean;
	readonly source: 'network' | 'realtime';
}

export interface CacheItem<TValue> {
	readonly value: TValue;
	readonly expiry: number;
}

export interface CacheAdapter {
	get<TValue>(key: string): Promise<CacheItem<TValue> | undefined>;
	set<TValue>(key: string, value: CacheItem<TValue>): Promise<void>;
	del(key: string): Promise<void>;
	// Deletes every entry with 0 < expiry < now.
	deleteExpired?(now: number): Promise<void>;
}

export interface SyncCacheConfiguration {
	readonly adapter: CacheAdapter;
	readonly ttlMs?: number;
}

// What identifies a subscription's scope on the transport: its registration endpoint, manager and requested scope.
export interface SubscriptionIdentity {
	readonly connectUrl: string;
	readonly managerKey: string;
	readonly scope: string;
}

export interface RuntimeTransport {
	// connectUrl is the registration endpoint without a cursor. Read getCursor?.() each time you register and send it
	// as the `after` query parameter, so every registration resumes from the subscriber's current position. The
	// subscribers of one scope share one registration. It resumes from the lowest position of the epoch of the first
	// subscriber that holds one; `getPosition` reports it. Without positions it resumes from the first subscriber's
	// cursor. A subscriber that still reports a cursor the server refused (a `retention_gap` reset names it) decides
	// nothing and never fits.
	// A subscriber WITH a cursor fits a registration that has a position only when it reports a position of the same
	// epoch; one without a position fits only a registration that has none either and has the same cursor.
	// A subscriber that does not fit receives a reset envelope through `onEnvelope` (once per confirmed registration):
	// it reads again and joins from the read. `onReconnect` is only for the physical reconnect of the stream.
	// A throwing `onRegistered`, `onHead` or `onReconnect` surfaces as an uncaught error of the host (an asynchronous
	// rethrow) and changes nothing in the transport.
	subscribe(
		options: SubscriptionIdentity & {
			readonly signal: AbortSignal;
			// The cursor and the position name the same checkpoint of the store: the position is that of the envelope
			// the cursor names, and undefined when unknown.
			getCursor?(this: void): string | undefined;
			getPosition?(this: void): SyncPosition | undefined;
			onEnvelope(this: void, envelope: SyncEnvelope): void;
			onReconnect?(this: void): void;
			onRegistered?(this: void): void;
			// The scope's newest position, after a replay and on each server heartbeat.
			onHead?(this: void, head: SyncPosition): void;
		}
	): Promise<SyncResult<() => void, SyncError>>;
	holdRegistrations?(): () => void;
	// Registers the scope again from the cursor its subscribers hold. A request that arrives while a registration of
	// the scope is in flight is never dropped: one more registration follows it.
	requestReplay?(subscription: SubscriptionIdentity): void;
}

export interface SyncRuntime {
	readonly fetch: typeof fetch;
	readonly cache: CacheAdapter;
	readonly transport: RuntimeTransport;
	readonly clientId: string;
	now(this: void): number;
	createId(this: void, prefix: string): string;
	dispose(): void;
}

export interface StoreCacheOptions {
	readonly ttlMs?: number;
}

type ParamsOf<TManager extends ManagerTypeShape> = TManager['params'];
type MethodsOf<TManager extends ManagerTypeShape> = TManager['methods'];
type MethodOf<TManager extends ManagerTypeShape, TKey extends string> = TKey extends keyof MethodsOf<TManager>
	? NonNullable<MethodsOf<TManager>[TKey]>
	: never;
export type QueryOf<TManager extends ManagerTypeShape, TKey extends string> =
	MethodOf<TManager, TKey> extends MethodType<infer TQuery, unknown, unknown> ? TQuery : never;
export type InputOf<TManager extends ManagerTypeShape, TKey extends string> =
	MethodOf<TManager, TKey> extends MethodType<unknown, infer TInput, unknown> ? TInput : never;
export type OutputOf<TManager extends ManagerTypeShape, TKey extends string> =
	MethodOf<TManager, TKey> extends MethodType<unknown, unknown, infer TOutput> ? TOutput : never;

type PageOutputItem<TOutput> = TOutput extends { readonly items: readonly (infer TItem)[] } ? TItem : never;
type PageOutputMeta<TOutput> = TOutput extends { readonly meta?: infer TMeta } ? TMeta : never;
export type CollectionItem<TManager extends ManagerTypeShape> = 'list' extends keyof MethodsOf<TManager>
	? PageOutputItem<OutputOf<TManager, 'list'>>
	: never;
export type CollectionMeta<TManager extends ManagerTypeShape> = 'list' extends keyof MethodsOf<TManager>
	? PageOutputMeta<OutputOf<TManager, 'list'>>
	: never;

export interface ReconcileItemContext<TParams = unknown> {
	readonly params: TParams;
}

export interface ReconcileTargetContext<TParams = unknown, TTargetQuery = unknown, TTargetInput = unknown> {
	readonly params: TParams;
	readonly query: TTargetQuery;
	readonly input: TTargetInput;
}

export interface ReconcileQueryContext<TParams = unknown, TPageQuery = unknown> {
	readonly params: TParams;
	readonly query: TPageQuery | undefined;
}

export interface ReconcileConfig<
	TItem = unknown,
	TParams = unknown,
	TTargetQuery = unknown,
	TTargetInput = unknown,
	TPageQuery = unknown
> {
	itemId?(item: TItem, context: ReconcileItemContext<TParams>): string;
	targetId?(context: ReconcileTargetContext<TParams, TTargetQuery, TTargetInput>): string;
	matchesQuery?(item: TItem, context: ReconcileQueryContext<TParams, TPageQuery>): boolean;
	compare?(this: void, left: TItem, right: TItem): number;
	readonly addPlacement?: 'sorted';
}

export interface ReconcileBuilder<TManager extends ManagerTypeShape> {
	defaults(
		config?: ReconcileConfig<
			CollectionItem<TManager>,
			ParamsOf<TManager>,
			QueryOf<TManager, 'mutate'>,
			InputOf<TManager, 'mutate'> | undefined,
			QueryOf<TManager, 'list'>
		>
	): ReconcileConfig;
}

export type NeedsReconcile<TManager extends ManagerTypeShape> = 'list' extends keyof MethodsOf<TManager>
	? CollectionItem<TManager> extends { readonly id: string }
		? false
		: true
	: false;

interface StoreConfigBase<TManager extends ManagerTypeShape> {
	readonly key: TManager['key'];
	readonly params: ParamsOf<TManager>;
	getUrl(params: ParamsOf<TManager>): string;
	readonly cache?: StoreCacheOptions;
}

export type StoreConfig<TManager extends ManagerTypeShape> = StoreConfigBase<TManager> &
	('list' extends keyof MethodsOf<TManager>
		? [QueryOf<TManager, 'list'>] extends [never]
			? {
					query(): undefined;
				}
			: {
					query(): QueryOf<TManager, 'list'>;
				}
		: {
				query?(): never;
			});
