import { isRecord, type ValueRecord } from '../shared/guards.ts';
import {
	isSyncError,
	isSyncPosition,
	syncError,
	type SyncEnvelope,
	type SyncError,
	type SyncErrorOrigin,
	type SyncHttpOk,
	type SyncPosition
} from '../shared/index.ts';
import { runInOrder } from '../shared/order.ts';
import { err, ok, type SyncResult } from '../shared/result.ts';
import { stableStringify } from '../shared/stableJson.ts';
import {
	ackPendingCommand,
	activeItems,
	activeListMeta,
	activePages,
	applyEnvelope as applyOptimisticEnvelope,
	applyPageOutput,
	captureOptimisticState,
	createOptimisticState,
	createPendingCommand,
	hasQueryFamily,
	hasStaleView,
	itemsForQueryFamily,
	markViewsStale,
	needsRepair,
	metaForQueryFamily,
	pageMetasForQueryFamily,
	pagesForQueryFamily,
	pendingSnapshot,
	queryFamilyKey,
	readFamily,
	reconcileFromConfig,
	refreshData,
	resetViews,
	restoreOptimisticState,
	selectQueryFamily,
	setBaseData,
	staleFamilies,
	windowOf,
	type CachedOptimisticState,
	type EnvelopeOutcome,
	type InternalPendingCommand,
	type PendingCommand,
	type ViewRef
} from './optimistic.ts';
import { createRepairScheduler, type RepairScheduler } from './repair.ts';
import { getSyncCacheOptions, getSyncRuntime, readSyncResponse } from './runtime.ts';
import type {
	CollectionMeta,
	CollectionItem,
	InputOf,
	ManagerTypeShape,
	NeedsReconcile,
	OutputOf,
	PageState,
	QueryOf,
	ReconcileBuilder,
	ReconcileConfig,
	StoreConfig,
	SyncRuntime
} from './types.ts';

type StoreSubscriber<TManager extends ManagerTypeShape> = (snapshot: StoreSnapshot<TManager>) => void;
type StoreEventCallback<TValue> = (value: TValue) => void;
type StoreSignalCallback<TPayload = unknown> = (payload: TPayload) => void;
interface ForcedHydrationState {
	requestedGeneration: number;
	runningGeneration: number;
	readStarted: boolean;
}

interface ForcedHydrationQueue {
	readonly state: ForcedHydrationState;
	readonly task: Promise<SyncResult<void, SyncError>>;
}

type StoreEventKey =
	| 'data'
	| 'items'
	| 'listMeta'
	| 'pages'
	| 'pending'
	| 'hydrating'
	| 'refreshing'
	| 'disposed'
	| 'error';
const CACHE_SAVE_DELAY_MS = 250;
const MAX_HELD_ENVELOPES = 256;
const MAX_RETAINED_ENVELOPES = 1024;
const MAX_READ_RERUNS = 2;
const RESET_EVENTS = ['data', 'items', 'pages', 'pending'] as const;

// How much of the scope's log this store has applied. 'unknown': no position is proven, which a store of a server
// without positions never leaves. 'at': every envelope up to `seq` of the epoch is applied or covered by a read.
type Stream =
	| { readonly tag: 'unknown'; head: SyncPosition | undefined }
	| {
			readonly tag: 'at';
			readonly epoch: string;
			seq: number;
			// The seq this state was established at.
			readonly base: number;
			// The highest seq known to exist.
			known: number;
			// Envelopes beyond seq + 1, waiting for the ones before them.
			readonly held: Map<number, SyncEnvelope>;
			// Replay requests since seq last advanced.
			asks: number;
	  };

// What a read remembers of the store when it starts.
interface ReadStart {
	readonly generation: number;
	readonly wasUnknown: boolean;
	readonly liveStart: number;
}

export interface StoreSnapshot<TManager extends ManagerTypeShape> {
	readonly data: OutputOf<TManager, 'get'> | undefined;
	readonly items: readonly CollectionItem<TManager>[];
	readonly listMeta: CollectionMeta<TManager> | undefined;
	readonly pages: readonly PageState[];
	readonly pending: readonly PendingCommand[];
	readonly hydrating: boolean;
	readonly refreshing: boolean;
	readonly disposed: boolean;
	readonly error: SyncError | null;
}

export interface StoreEventHandlers<TManager extends ManagerTypeShape> {
	data(callback: StoreEventCallback<StoreSnapshot<TManager>['data']>): () => void;
	items(callback: StoreEventCallback<StoreSnapshot<TManager>['items']>): () => void;
	listMeta(callback: StoreEventCallback<StoreSnapshot<TManager>['listMeta']>): () => void;
	pages(callback: StoreEventCallback<StoreSnapshot<TManager>['pages']>): () => void;
	signal<TPayload = unknown>(type: string, callback: StoreSignalCallback<TPayload>): () => void;
	pending(callback: StoreEventCallback<StoreSnapshot<TManager>['pending']>): () => void;
	hydrating(callback: StoreEventCallback<StoreSnapshot<TManager>['hydrating']>): () => void;
	refreshing(callback: StoreEventCallback<StoreSnapshot<TManager>['refreshing']>): () => void;
	disposed(callback: StoreEventCallback<StoreSnapshot<TManager>['disposed']>): () => void;
	error(callback: StoreEventCallback<StoreSnapshot<TManager>['error']>): () => void;
}

export interface StoreListHandle<TManager extends ManagerTypeShape> {
	items(): readonly CollectionItem<TManager>[];
	meta(): CollectionMeta<TManager> | undefined;
	pages(): readonly PageState[];
	refresh(): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>>;
	loadMore(): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>>;
}

export interface StoreBase<TManager extends ManagerTypeShape> {
	readonly on: StoreEventHandlers<TManager>;
	snapshot(): StoreSnapshot<TManager>;
	pending(): readonly PendingCommand[];
	error(): SyncError | null;
	isHydrating(): boolean;
	isRefreshing(): boolean;
	isPending(): boolean;
	restore(): Promise<SyncResult<void, SyncError>>;
	hydrate(): Promise<SyncResult<void, SyncError>>;
	connect(): Promise<SyncResult<void, SyncError>>;
	repair(): Promise<SyncResult<void, SyncError>>;
	subscribe(callback: StoreSubscriber<TManager>): () => void;
	dispose(): void;
}

export type StoreWithGet<TManager extends ManagerTypeShape> = 'get' extends keyof TManager['methods']
	? [QueryOf<TManager, 'get'>] extends [never]
		? {
				data(): OutputOf<TManager, 'get'> | undefined;
				get(): Promise<SyncResult<OutputOf<TManager, 'get'>, SyncError>>;
			}
		: {
				data(): OutputOf<TManager, 'get'> | undefined;
				get(args: {
					readonly query: QueryOf<TManager, 'get'>;
				}): Promise<SyncResult<OutputOf<TManager, 'get'>, SyncError>>;
			}
	: {};

export type StoreWithList<TManager extends ManagerTypeShape> = 'list' extends keyof TManager['methods']
	? [QueryOf<TManager, 'list'>] extends [never]
		? {
				list(): StoreListHandle<TManager>;
				items(): readonly CollectionItem<TManager>[];
				listMeta(): CollectionMeta<TManager> | undefined;
				pages(): readonly PageState[];
				refresh(): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>>;
				loadMore(): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>>;
			}
		: {
				list(query: QueryOf<TManager, 'list'>): StoreListHandle<TManager>;
				items(): readonly CollectionItem<TManager>[];
				listMeta(): CollectionMeta<TManager> | undefined;
				pages(): readonly PageState[];
				refresh(): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>>;
				loadMore(): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>>;
			}
	: {};

export type StoreWithAdd<TManager extends ManagerTypeShape> = 'add' extends keyof TManager['methods']
	? {
			add(
				args: { readonly input: InputOf<TManager, 'add'> },
				options?: StoreWriteOptions
			): Promise<SyncResult<OutputOf<TManager, 'add'>, SyncError>>;
			add(
				args: readonly { readonly input: InputOf<TManager, 'add'> }[],
				options?: StoreWriteOptions
			): Promise<SyncResult<unknown, SyncError>>;
		}
	: {};

type MutateArgs<TManager extends ManagerTypeShape> = [QueryOf<TManager, 'mutate'>] extends [never]
	? { readonly input: InputOf<TManager, 'mutate'> }
	: { readonly query: QueryOf<TManager, 'mutate'>; readonly input: InputOf<TManager, 'mutate'> };

export type StoreWithMutate<TManager extends ManagerTypeShape> = 'mutate' extends keyof TManager['methods']
	? {
			mutate(
				args: MutateArgs<TManager>,
				options?: StoreWriteOptions
			): Promise<SyncResult<OutputOf<TManager, 'mutate'>, SyncError>>;
			mutate(
				args: readonly MutateArgs<TManager>[],
				options?: StoreWriteOptions
			): Promise<SyncResult<unknown, SyncError>>;
		}
	: {};

type DeleteArgs<TManager extends ManagerTypeShape> = [QueryOf<TManager, 'delete'>] extends [never]
	? {}
	: { readonly query: QueryOf<TManager, 'delete'> };

export type StoreWithDelete<TManager extends ManagerTypeShape> = 'delete' extends keyof TManager['methods']
	? [QueryOf<TManager, 'delete'>] extends [never]
		? {
				delete(options?: StoreWriteOptions): Promise<SyncResult<OutputOf<TManager, 'delete'>, SyncError>>;
			}
		: {
				delete(
					args: DeleteArgs<TManager>,
					options?: StoreWriteOptions
				): Promise<SyncResult<OutputOf<TManager, 'delete'>, SyncError>>;
				delete(
					args: readonly DeleteArgs<TManager>[],
					options?: StoreWriteOptions
				): Promise<SyncResult<unknown, SyncError>>;
			}
	: {};

export interface StoreWriteOptions {
	readonly signal?: AbortSignal;
}

export type ClientStore<TManager extends ManagerTypeShape> = StoreBase<TManager> &
	StoreWithGet<TManager> &
	StoreWithList<TManager> &
	StoreWithAdd<TManager> &
	StoreWithMutate<TManager> &
	StoreWithDelete<TManager>;

export interface StoreRuntimeApi<TManager extends ManagerTypeShape> extends StoreBase<TManager> {
	data(): OutputOf<TManager, 'get'> | undefined;
	list<TQuery>(query: TQuery): StoreListHandle<TManager>;
	items(): readonly CollectionItem<TManager>[];
	listMeta(): CollectionMeta<TManager> | undefined;
	pages(): readonly PageState[];
	get<TQuery>(args?: { readonly query?: TQuery }): Promise<SyncResult<OutputOf<TManager, 'get'>, SyncError>>;
	refresh(): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>>;
	loadMore(): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>>;
	add<TArgs>(args: TArgs, options?: StoreWriteOptions): Promise<SyncResult<OutputOf<TManager, 'add'>, SyncError>>;
	mutate<TArgs>(
		args: TArgs,
		options?: StoreWriteOptions
	): Promise<SyncResult<OutputOf<TManager, 'mutate'>, SyncError>>;
	delete<TArgs>(
		argsOrOptions?: TArgs,
		options?: StoreWriteOptions
	): Promise<SyncResult<OutputOf<TManager, 'delete'>, SyncError>>;
}

type StoreActionMethodName =
	| 'restore'
	| 'hydrate'
	| 'connect'
	| 'repair'
	| 'get'
	| 'refresh'
	| 'loadMore'
	| 'add'
	| 'mutate'
	| 'delete';

export type StoreActionMethods<TManager extends ManagerTypeShape> = Pick<
	ClientStore<TManager>,
	Extract<StoreActionMethodName, keyof ClientStore<TManager>>
>;

type StoreBatch = (run: () => void) => void;

function runUnbatched(run: () => void): void {
	run();
}

export function createStoreRuntime<TManager extends ManagerTypeShape>(
	config: StoreConfig<TManager>,
	...reconcile: NeedsReconcile<TManager> extends true
		? [(builder: ReconcileBuilder<TManager>) => ReconcileConfig]
		: [(builder: ReconcileBuilder<TManager>) => ReconcileConfig] | []
): StoreRuntimeApi<TManager> & ClientStore<TManager> {
	return createBatchedStoreRuntime(runUnbatched, config, ...reconcile);
}

export function createBatchedStoreRuntime<TManager extends ManagerTypeShape>(
	batch: StoreBatch,
	config: StoreConfig<TManager>,
	...reconcile: NeedsReconcile<TManager> extends true
		? [(builder: ReconcileBuilder<TManager>) => ReconcileConfig]
		: [(builder: ReconcileBuilder<TManager>) => ReconcileConfig] | []
): StoreRuntimeApi<TManager> & ClientStore<TManager> {
	const reconcileConfig = reconcile[0]?.({
		defaults(configValue) {
			return configValue ?? {};
		}
	});
	return new ClientStoreCore(config, reconcileConfig, batch).api();
}

export function createStore<TManager extends ManagerTypeShape>(
	config: StoreConfig<TManager>,
	...reconcile: NeedsReconcile<TManager> extends true
		? [(builder: ReconcileBuilder<TManager>) => ReconcileConfig]
		: [(builder: ReconcileBuilder<TManager>) => ReconcileConfig] | []
): ClientStore<TManager> {
	return createStoreRuntime(config, ...reconcile);
}

interface RealtimeSubscription {
	readonly controller: AbortController;
	registration?: Promise<SyncResult<void, SyncError>>;
	unsubscribe?: () => void;
}

export class ClientStoreCore<TManager extends ManagerTypeShape> {
	private readonly config: StoreConfig<TManager>;
	private readonly runtime: SyncRuntime;
	private readonly globalCache = getSyncCacheOptions();
	private readonly identity: ReturnType<typeof reconcileFromConfig>;
	private readonly state = createOptimisticState<
		CollectionItem<TManager>,
		OutputOf<TManager, 'get'>,
		unknown,
		CollectionMeta<TManager>
	>();
	private readonly pendingCommands = new Map<string, InternalPendingCommand>();
	private readonly unansweredWrites = new Map<string, Promise<unknown>>();
	private readonly repairScheduler: RepairScheduler = createRepairScheduler(
		() => hasStaleView(this.state),
		() => this.repairPass()
	);
	// Recovery of a stream that has fallen behind does not wait for a view read, which may never answer.
	private readonly streamScheduler: RepairScheduler = createRepairScheduler(
		() => this.stream.tag === 'at' && this.stream.known > this.stream.seq,
		() => this.streamPass()
	);
	private stream: Stream = { tag: 'unknown', head: undefined };
	// Changes when reads in flight must not install: after a reset and when retained history is dropped.
	private generation = 0;
	private readonly subscribers = new Set<StoreSubscriber<TManager>>();
	private readonly eventSubscribers: Record<StoreEventKey, Set<StoreEventCallback<never>>> = {
		data: new Set(),
		items: new Set(),
		listMeta: new Set(),
		pages: new Set(),
		pending: new Set(),
		hydrating: new Set(),
		refreshing: new Set(),
		disposed: new Set(),
		error: new Set()
	};
	private readonly signalSubscribers = new Map<string, Set<StoreSignalCallback>>();
	private readonly abort = new AbortController();
	private readonly inflightReads = new Map<string, Promise<SyncResult<unknown, SyncError>>>();
	// Page reads whose callers act on the store's own view, so the family they install becomes the one shown.
	private readonly activatingReads = new Set<string>();
	private readsInFlight = 0;
	// Every envelope applied while a read is in flight, once: a read's answer predates them.
	private readonly liveDuringReads = new Set<SyncEnvelope>();
	private inflightHydrate: Promise<SyncResult<void, SyncError>> | undefined;
	private queuedForcedHydrate: ForcedHydrationQueue | undefined;
	// The last hydrate succeeded, so a repeat hydrate only resubscribes.
	private hydrated = false;
	// The state holds authoritative data (a read or envelope applied), which is newer than any cache entry.
	private hasData = false;
	private realtime: RealtimeSubscription | undefined;
	private visibleItemsCache: readonly CollectionItem<TManager>[] | undefined;
	private readonly listItemsCache = new Map<string, readonly CollectionItem<TManager>[]>();
	private cacheSaveTimer: ReturnType<typeof setTimeout> | undefined;
	private cacheSaveInFlight = false;
	// The latest state has not been saved yet.
	private cacheDirty = false;
	private readonly scopeCacheKey: string;
	private readonly cacheKey: string;
	private cacheRead: Promise<SyncResult<void, SyncError>> | undefined;
	private activeHydrationCount = 0;
	private hydrating = false;
	private refreshing = false;
	private disposed = false;
	private readonly errors = new Map<SyncErrorOrigin, SyncError>();
	private activeQuery: unknown;
	private dataQuery: unknown;
	private readonly hasDefaultListQuery: boolean;
	private readonly batch: StoreBatch;

	constructor(config: StoreConfig<TManager>, reconcile: ReconcileConfig | undefined, batch: StoreBatch) {
		if (reconcile?.addPlacement === 'sorted' && !reconcile.compare) {
			throw new Error("reconcile.addPlacement 'sorted' requires reconcile.compare.");
		}
		this.config = config;
		this.batch = batch;
		this.runtime = getSyncRuntime();
		this.identity = reconcileFromConfig(reconcile, config.params);
		const defaultQuery = config.query;
		this.hasDefaultListQuery = defaultQuery !== undefined;
		this.activeQuery = defaultQuery?.();
		this.scopeCacheKey = `sync-resource:${config.key}:${stableStringify(config.params)}`;
		// Stores that differ only by default query hold different families, so each keeps its own snapshot.
		this.cacheKey = this.hasDefaultListQuery
			? `${this.scopeCacheKey}:view:v2:${stableStringify(this.activeQuery)}`
			: `${this.scopeCacheKey}:view:v2`;
		// Construction must stay network-free; the cache read gives instant UI.
		void this.restore();
	}

	api(): StoreRuntimeApi<TManager> & ClientStore<TManager> {
		const on: StoreEventHandlers<TManager> = {
			data: (callback) => this.subscribeEvent('data', callback),
			items: (callback) => this.subscribeEvent('items', callback),
			listMeta: (callback) => this.subscribeEvent('listMeta', callback),
			pages: (callback) => this.subscribeEvent('pages', callback),
			signal: (type, callback) => this.subscribeSignal(type, callback),
			pending: (callback) => this.subscribeEvent('pending', callback),
			hydrating: (callback) => this.subscribeEvent('hydrating', callback),
			refreshing: (callback) => this.subscribeEvent('refreshing', callback),
			disposed: (callback) => this.subscribeEvent('disposed', callback),
			error: (callback) => this.subscribeEvent('error', callback)
		};
		const api: ValueRecord = {
			on,
			snapshot: () => this.snapshot(),
			pending: () => this.pendingValue(),
			error: () => this.currentError(),
			isHydrating: () => this.hydrating,
			isRefreshing: () => this.refreshing,
			isPending: () => this.pendingCommands.size > 0,
			restore: () => this.restore(),
			hydrate: () => this.hydrate(),
			connect: () => this.connect(),
			repair: () => this.repairScheduler.now(),
			subscribe: (callback: StoreSubscriber<TManager>) => this.subscribe(callback),
			dispose: () => this.dispose(),
			data: () => this.state.data,
			list: <TQuery>(query: TQuery) => this.list(query),
			items: () => this.visibleItems(),
			listMeta: () => activeListMeta(this.state),
			pages: () => activePages(this.state),
			get: <TQuery>(args?: { readonly query?: TQuery }) => this.get(args?.query),
			refresh: () => this.refresh(),
			loadMore: () => this.loadMore(),
			add: <TArgs>(args: TArgs, options?: StoreWriteOptions) =>
				this.write<OutputOf<TManager, 'add'>, TArgs>('add', args, options),
			mutate: <TArgs>(args: TArgs, options?: StoreWriteOptions) =>
				this.write<OutputOf<TManager, 'mutate'>, TArgs>('mutate', args, options),
			delete: <TArgs>(argsOrOptions?: TArgs, options?: StoreWriteOptions) => {
				if (options === undefined && isStoreWriteOptions(argsOrOptions)) {
					return this.write<OutputOf<TManager, 'delete'>, undefined>('delete', undefined, argsOrOptions);
				}
				return this.write<OutputOf<TManager, 'delete'>, TArgs | undefined>('delete', argsOrOptions, options);
			}
		};

		return api as StoreRuntimeApi<TManager> & ClientStore<TManager>;
	}

	snapshot(): StoreSnapshot<TManager> {
		return {
			data: this.state.data,
			items: this.visibleItems(),
			listMeta: activeListMeta(this.state),
			pages: activePages(this.state),
			pending: this.pendingValue(),
			hydrating: this.hydrating,
			refreshing: this.refreshing,
			disposed: this.disposed,
			error: this.currentError()
		};
	}

	restore(): Promise<SyncResult<void, SyncError>> {
		if (this.hasData) {
			return Promise.resolve(ok(undefined));
		}
		// Every caller shares one cache read; only a failed read is retried.
		return (this.cacheRead ??= this.readCache().then((result) => {
			if (result.isErr()) {
				this.cacheRead = undefined;
			}
			return result;
		}));
	}

	private async readCache(): Promise<SyncResult<void, SyncError>> {
		try {
			const item = await this.globalCache.adapter.get<CachedOptimisticState>(this.cacheKey);
			// Data applied during the read is newer, and its own save may already have replaced this entry.
			// A skipped read is not kept: a pending write that later fails leaves the cache to restore.
			if (this.disposed || this.pendingCommands.size > 0 || this.hasData) {
				this.cacheRead = undefined;
				return ok(undefined);
			}
			if (item && item.expiry > 0 && item.expiry < this.runtime.now()) {
				await this.globalCache.adapter.del(this.cacheKey);
			} else if (item) {
				const view = this.hasDefaultListQuery ? { query: this.activeQuery } : undefined;
				restoreOptimisticState(this.state, item.value, this.identity, view);
				// A get selected while a read runs keeps its query; otherwise the restored view is the selected one, before
				// the join can mark it stale.
				if (this.state.getView === 'clean' && this.readsInFlight === 0) {
					this.dataQuery = this.state.getQuery;
				}
				const position = item.value.position;
				const joined = isSyncPosition(position) ? this.joinStream(this.enterStream(position)) : [];
				this.emit('data', 'items', 'listMeta', 'pages', ...joined);
			}
			this.clearError('cache');
			return ok(undefined);
		} catch (cause) {
			return err(this.recordError('cache', toStoreSyncError(cause)));
		}
	}

	hydrate(): Promise<SyncResult<void, SyncError>> {
		return this.runHydrate(false);
	}

	private runHydrate(force: boolean): Promise<SyncResult<void, SyncError>> {
		if (this.disposed) {
			return Promise.resolve(err('disposed', 'Store is disposed.'));
		}

		if (force) {
			return this.queueForcedHydrate();
		}
		if (this.queuedForcedHydrate) {
			return this.queuedForcedHydrate.task;
		}
		if (this.inflightHydrate) {
			return this.inflightHydrate;
		}
		if (this.hydrated) {
			// Hydrated data stays current through realtime, so a repeat hydrate only resubscribes a failed registration.
			void this.connect();
			return Promise.resolve(ok(undefined));
		}

		return this.startHydrate();
	}

	private queueForcedHydrate(): Promise<SyncResult<void, SyncError>> {
		const queued = this.queuedForcedHydrate;
		if (queued) {
			if (queued.state.readStarted) {
				queued.state.requestedGeneration = queued.state.runningGeneration + 1;
			}
			return queued.task;
		}

		const olderHydrate = this.inflightHydrate;
		const state: ForcedHydrationState = {
			requestedGeneration: 1,
			runningGeneration: 0,
			readStarted: false
		};
		this.beginHydration();
		const task = this.runForcedHydrates(state, olderHydrate).finally(() => {
			if (this.queuedForcedHydrate?.state === state) {
				this.queuedForcedHydrate = undefined;
			}
			this.endHydration();
		});
		this.queuedForcedHydrate = { state, task };
		return task;
	}

	private async runForcedHydrates(
		state: ForcedHydrationState,
		olderHydrate?: Promise<SyncResult<void, SyncError>>
	): Promise<SyncResult<void, SyncError>> {
		if (olderHydrate) {
			await olderHydrate;
		}
		if (this.disposed) {
			return err('disposed', 'Store is disposed.');
		}

		while (true) {
			state.runningGeneration += 1;
			state.readStarted = false;
			const result = await this.startHydrate(() => {
				state.readStarted = true;
			});
			if (this.disposed || state.runningGeneration === state.requestedGeneration) {
				if (this.queuedForcedHydrate?.state === state) {
					this.queuedForcedHydrate = undefined;
				}
				return result;
			}
		}
	}

	private startHydrate(onAuthoritativeReadStart?: () => void): Promise<SyncResult<void, SyncError>> {
		this.hydrated = false;
		const task = this.hydrateOnce(onAuthoritativeReadStart)
			.catch((cause) => err(this.recordError('read', toStoreSyncError(cause))))
			.then((result) => {
				if (this.disposed) {
					return err('disposed', 'Store is disposed.');
				}
				this.hydrated = result.isOk();
				return result;
			})
			.finally(() => {
				if (this.inflightHydrate === task) {
					this.inflightHydrate = undefined;
				}
			});
		this.inflightHydrate = task;
		return task;
	}

	async connect(): Promise<SyncResult<void, SyncError>> {
		// A restored snapshot can hold stale views, which nothing else reports.
		this.repairScheduler.report();
		try {
			return await this.ensureRealtime();
		} catch (cause) {
			return err(this.recordError('registration', toStoreSyncError(cause)));
		}
	}

	subscribe(callback: StoreSubscriber<TManager>): () => void {
		this.subscribers.add(callback);
		callback(this.snapshot());
		return () => {
			this.subscribers.delete(callback);
		};
	}

	dispose(): void {
		if (this.disposed) {
			return;
		}
		this.flushScheduledCachedRuntimeStateSave();
		this.disposed = true;
		this.activeHydrationCount = 0;
		this.hydrating = false;
		this.refreshing = false;
		this.inflightHydrate = undefined;
		this.queuedForcedHydrate = undefined;
		this.hydrated = false;
		this.abort.abort();
		this.endRealtime();
		this.repairScheduler.dispose();
		this.streamScheduler.dispose();
		this.pendingCommands.clear();
		this.emit('disposed', 'pending', 'hydrating', 'refreshing');
		this.subscribers.clear();
		this.clearEventSubscribers();
	}

	// A get the caller asks for becomes the selected one.
	private async get<TQuery>(query?: TQuery): Promise<SyncResult<OutputOf<TManager, 'get'>, SyncError>> {
		this.dataQuery = query;
		return this.readGet(query);
	}

	// The read installs while its query is the selected one, or while the view still holds that query's stale value,
	// which is what a repair reads. It never changes the selection, and an install of another query ends its claim. Only
	// the selected query reports its error.
	private async readGet<TQuery>(query?: TQuery): Promise<SyncResult<OutputOf<TManager, 'get'>, SyncError>> {
		const queryKey = stableStringify(query);
		const isSelected = () => stableStringify(this.dataQuery) === queryKey;
		const isWanted = () =>
			isSelected() || (this.state.getView === 'stale' && stableStringify(this.state.getQuery) === queryKey);
		return this.singleflightRead<OutputOf<TManager, 'get'>>(`get:${queryKey}`, isSelected, async () => {
			return this.runRead(
				() => this.request<OutputOf<TManager, 'get'>>('get', 'GET', undefined, query),
				({ value, envelope }, start) => {
					if (!isWanted()) {
						return ok(value);
					}
					this.hasData = true;
					setBaseData(this.state, value, query, this.identity, this.pendingCommands.values());
					const settled = this.settleRead(start, envelope, false, { view: 'get' });
					this.scheduleCachedRuntimeStateSave();
					this.emit('data', ...settled);
					return ok(value);
				}
			);
		});
	}

	private async refresh<TQuery>(query?: TQuery): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>> {
		const nextQuery = query ?? this.config.query?.();
		this.activeQuery = nextQuery;
		if (hasQueryFamily(this.state, nextQuery)) {
			selectQueryFamily(this.state, nextQuery);
			this.emit('items', 'listMeta', 'pages');
		}
		return this.requestPage(nextQuery, undefined, true);
	}

	// The read installs into the family `viewQuery` addresses, whoever shares it. Every caller that acts on the store's
	// own view records that intent; the family becomes the one the store shows only if it is still the active view as
	// the read lands.
	private async requestPage<TQuery>(
		viewQuery: TQuery,
		from: string | undefined,
		activate: boolean
	): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>> {
		const viewKey = stableStringify(viewQuery);
		// A continuation shares a flight only with one of the same window: a refresh that offers the same cursor again made
		// another window.
		const window = from === undefined ? undefined : windowOf(this.state, viewQuery);
		const key = `page:${viewKey}:${from ?? ''}:${window ?? ''}`;
		const isActiveView = () => stableStringify(this.activeQuery) === viewKey;
		if (activate) {
			this.activatingReads.add(key);
		}
		return this.singleflightRead<OutputOf<TManager, 'list'>>(key, isActiveView, async () => {
			return this.runRead(
				() => this.request<OutputOf<TManager, 'list'>>('list', 'GET', undefined, mergeCursor(viewQuery, from)),
				({ value, envelope }, start) => {
					const activates = this.activatingReads.has(key) && isActiveView();
					const installed = applyPageOutput(
						this.state,
						value,
						viewQuery,
						from,
						this.identity,
						activates,
						window
					);
					if (installed === 'invalid') {
						return err('validation', 'The list response holds no items array.');
					}
					if (installed === 'obsolete') {
						return err('conflict', 'The page continues a window that no longer exists.');
					}
					this.hasData = true;
					const settled = this.settleRead(start, envelope, from !== undefined, {
						view: 'family',
						key: queryFamilyKey(viewQuery)
					});
					this.scheduleCachedRuntimeStateSave();
					this.emit('items', 'listMeta', 'pages', ...settled);
					return ok(value);
				}
			);
		});
	}

	private async loadMore<TQuery>(query?: TQuery): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>> {
		const viewQuery = query ?? this.activeQuery ?? this.config.query?.();
		const activate = query === undefined;
		if (activate) {
			this.activeQuery = viewQuery;
			selectQueryFamily(this.state, viewQuery);
		}
		const pages = pageMetasForQueryFamily(this.state, viewQuery);
		return this.requestPage(viewQuery, pages[pages.length - 1]?.cursorOut, activate);
	}

	private async hydrateOnce(onAuthoritativeReadStart?: () => void): Promise<SyncResult<void, SyncError>> {
		this.beginHydration();
		try {
			// Hydration joins the shared read unless newer data exists, and reads afresh only when that read failed or none is kept.
			const shared = this.hasData ? undefined : this.cacheRead;
			let restoreResult = shared ? await shared : undefined;
			if (!restoreResult?.isOk()) {
				restoreResult = await this.restore();
			}
			if (restoreResult.isErr()) {
				return restoreResult;
			}
			this.repairScheduler.report();
			if (onAuthoritativeReadStart) {
				let olderReads = [...this.inflightReads.values()];
				while (olderReads.length > 0) {
					await Promise.all(olderReads);
					if (this.disposed) {
						return err('disposed', 'Store is disposed.');
					}
					olderReads = [...this.inflightReads.values()];
				}
				onAuthoritativeReadStart();
			}
			// The view the store itself shows: its list when it has a query, else its get value.
			const result =
				this.hasDefaultListQuery || this.activeQuery !== undefined
					? await this.refresh(this.activeQuery)
					: await this.get(this.dataQuery);
			if (result.isErr()) {
				return result;
			}
			// The read's replay cursor covers the registration window, so data readiness does not wait for it; a failed
			// registration surfaces as the store error and the transport retries it.
			void this.connect();
			return ok(undefined);
		} finally {
			this.endHydration();
		}
	}

	// The read error belongs to the current view: reads for another query family, or for a view replaced while they ran,
	// report only to their caller.
	private async singleflightRead<TValue>(
		key: string,
		isCurrentView: () => boolean,
		run: () => Promise<SyncResult<TValue, SyncError>>
	): Promise<SyncResult<TValue, SyncError>> {
		const existing = this.inflightReads.get(key);
		if (existing) {
			// The key includes the operation and serialized arguments, so a shared promise has the same TValue.
			return existing as Promise<SyncResult<TValue, SyncError>>;
		}

		this.readsInFlight += 1;
		const releaseRegistrations = this.runtime.transport.holdRegistrations?.();
		const task = run()
			.catch((cause) => err(toStoreSyncError(cause)))
			.then((result) => {
				if (this.disposed || !isCurrentView()) {
					return result;
				}
				if (result.isOk()) {
					this.clearError('read');
				} else {
					this.recordError('read', result.error);
				}
				return result;
			})
			.finally(() => {
				releaseRegistrations?.();
				this.inflightReads.delete(key);
				this.activatingReads.delete(key);
				// A gap received during the reads did not report, and the reads' replay may have left a view stale.
				if (--this.readsInFlight === 0) {
					this.liveDuringReads.clear();
					this.repairScheduler.report();
				}
			});
		this.inflightReads.set(key, task);
		return task;
	}

	// Each stale view is read by its own read, whichever view is active, and that read clears its marker. A failed view
	// does not stop the others and stays stale for the scheduler's next pass. A family is read at its turn, so one
	// evicted or repaired meanwhile is skipped. The answer is decided after the last listener ran, so a view that went
	// stale meanwhile is the scheduler's debt, which it retries after a delay.
	private async repairPass(): Promise<SyncResult<void, SyncError>> {
		if (!hasStaleView(this.state)) {
			return ok(undefined);
		}
		this.refreshing = true;
		let first: SyncResult<unknown, SyncError> = ok(undefined);
		try {
			this.emit('refreshing');
			if (!this.disposed && this.state.getView === 'stale') {
				first = await this.readGet(this.state.getQuery);
			}
			for (const { key } of staleFamilies(this.state)) {
				if (this.disposed) {
					break;
				}
				const family = this.state.families.get(key);
				if (family && needsRepair(family.pages)) {
					const next = await this.requestPage(family.query, undefined, false);
					if (first.isOk()) {
						first = next;
					}
				}
			}
		} catch (cause) {
			first = err(this.recordError('read', toStoreSyncError(cause)));
		} finally {
			this.refreshing = false;
			this.emit('refreshing');
		}
		if (first.isErr()) {
			return err(first.error);
		}
		return hasStaleView(this.state)
			? err('conflict', 'A view became stale during the repair pass.')
			: ok(undefined);
	}

	private async write<TOutput, TArgs>(
		method: 'add' | 'mutate' | 'delete',
		args: TArgs,
		options?: StoreWriteOptions
	): Promise<SyncResult<TOutput, SyncError>> {
		try {
			if (this.disposed) {
				return err('disposed', 'Store is disposed.');
			}

			const mutationId = this.runtime.createId('mutation');
			const command = createPendingCommand(method, args, mutationId, this.identity);
			this.pendingCommands.set(mutationId, command);
			refreshData(this.state, this.identity, this.pendingCommands.values());
			this.emit(...this.writeOptimisticEvents(method));

			// A write to an item with an earlier unanswered write is sent after that answer, so the server receives them in order.
			const writeAbort = combineAbortSignals(this.abort.signal, options?.signal);
			const result = await runInOrder(
				this.unansweredWrites,
				command.targetIds,
				() => this.request<TOutput>(method, 'POST', args, undefined, mutationId, writeAbort.signal),
				{ signal: writeAbort.signal, aborted: () => err('aborted', 'Sync request was aborted.') }
			).finally(() => writeAbort.dispose());
			if (result.isErr()) {
				this.pendingCommands.delete(mutationId);
				return err(this.failWrite(this.rollback(result.error), 'data', 'items', 'pages', 'pending'));
			}

			const events = this.settleResponse(mutationId, result.value.envelope);
			this.scheduleCachedRuntimeStateSave();
			this.emit(...events, ...(this.updateError('write') ? (['error'] as const) : []));
			return ok(result.value.value);
		} catch (cause) {
			return err(this.failWrite(toStoreSyncError(cause)));
		}
	}

	// The write's settled state and its error publish in one notification. An aborted write was cancelled by its caller
	// or the store's disposal, so it is not a failure.
	private failWrite(errorValue: SyncError, ...events: readonly StoreEventKey[]): SyncError {
		const failure = withOrigin(errorValue, 'write');
		const errorChanged = failure.code !== 'aborted' && this.updateError('write', failure);
		this.emit(...events, ...(errorChanged ? (['error'] as const) : []));
		return failure;
	}

	private async request<TValue, TBody = unknown, TQuery = unknown>(
		method: string,
		httpMethod: 'GET' | 'POST',
		body?: TBody,
		query?: TQuery,
		mutationId?: string,
		signal?: AbortSignal
	): Promise<SyncResult<SyncHttpOk<TValue>, SyncError>> {
		const url = this.methodUrl(this.config.getUrl(this.config.params), method, query);
		const requestAbort = combineAbortSignals(this.abort.signal, signal);
		const headers = new Headers({
			'content-type': 'application/json',
			'x-client-id': this.runtime.clientId
		});
		if (mutationId) {
			headers.set('x-mutation-id', mutationId);
		}
		let result: SyncResult<SyncHttpOk<TValue>, SyncError>;
		try {
			result = await readSyncResponse<TValue>(
				await this.runtime.fetch(url, {
					method: httpMethod,
					body: body === undefined ? undefined : JSON.stringify(body),
					headers,
					signal: requestAbort.signal
				})
			);
		} catch (cause) {
			result = err('internal', cause instanceof Error ? cause.message : String(cause), { cause });
		} finally {
			requestAbort.dispose();
		}
		// A fetch that ignores its abort signal must not apply a late response, such as to a disposed store.
		return requestAbort.signal.aborted ? err('aborted', 'Sync request was aborted.') : result;
	}

	private methodUrl<TQuery>(baseUrl: string, method: string, query?: TQuery): string {
		const isAbsolute = /^https?:\/\//.test(baseUrl);
		const url = new URL(`${baseUrl.replace(/\/$/, '')}/${method}`, 'http://sync.local');
		if (query !== undefined) {
			url.searchParams.set('query', JSON.stringify(query));
		}
		return isAbsolute ? url.href : url.pathname + url.search;
	}

	private async ensureRealtime(): Promise<SyncResult<void, SyncError>> {
		if (this.disposed) {
			return err('disposed', 'Store is disposed.');
		}
		const realtime = (this.realtime ??= { controller: new AbortController() });
		realtime.registration ??= this.connectRealtime(realtime);
		return realtime.registration;
	}

	private async connectRealtime(realtime: RealtimeSubscription): Promise<SyncResult<void, SyncError>> {
		const result = await this.runtime.transport.subscribe({
			connectUrl: this.connectUrl(),
			managerKey: this.config.key,
			scope: this.scopeCacheKey,
			signal: realtime.controller.signal,
			getCursor: () => this.state.cursor,
			getPosition: () => this.position(),
			onReconnect: this.handleReconnect,
			onRegistered: this.handleRegistered,
			onEnvelope: this.handleLiveEnvelope,
			onHead: this.handleHead
		});
		if (result.isOk()) {
			realtime.unsubscribe = result.value;
			if (realtime.controller.signal.aborted) {
				result.value();
			}
		}
		if (this.disposed) {
			return err('disposed', 'Store is disposed.');
		}
		if (result.isOk()) {
			this.clearError('registration');
			return ok(undefined);
		}
		if (result.error.code !== 'aborted') {
			realtime.registration = undefined;
			this.recordError('registration', result.error);
		}
		return result;
	}

	private connectUrl(): string {
		return `${this.config.getUrl(this.config.params).replace(/\/$/, '')}/connect`;
	}

	// The signal also ends a registration the transport is still retrying after a failed connect.
	private endRealtime(): void {
		this.realtime?.controller.abort();
		this.realtime?.unsubscribe?.();
	}

	// Stable identities let the transport keep one subscriber when a failed registration is retried by connect().
	private readonly handleReconnect = (): void => {
		// Reconnect is a correctness event, not just a transport event: every logical subscription must catch up.
		this.runHydrate(true);
	};

	// The transport retries a failed registration in the background; its success clears only that failure.
	private readonly handleRegistered = (): void => {
		this.clearError('registration');
	};

	private readonly handleLiveEnvelope = (envelope: SyncEnvelope): void => {
		if (this.disposed) {
			return;
		}
		// A positioned envelope without changes is still an entry of the log that the position must pass.
		if (envelope.changes.length > 0 || envelope.reset || envelope.pos) {
			this.emit(...this.intake(envelope, 'stream'));
		}
		this.emitSignals(envelope);
	};

	private readonly handleHead = (head: SyncPosition): void => {
		if (this.disposed) {
			return;
		}
		const stream = this.stream;
		if (stream.tag === 'unknown') {
			stream.head = head;
		} else if (stream.epoch === head[0]) {
			stream.known = Math.max(stream.known, head[1]);
			this.streamScheduler.report();
		} else {
			this.emit(...this.reset());
		}
	};

	// Every envelope the store receives, from the stream or as a write's response, enters here. A positioned envelope of
	// a stream the store holds a position in applies strictly in position order; every other envelope takes the legacy
	// path: it applies now and is retained while a read is in flight.
	private intake(envelope: SyncEnvelope, from: 'stream' | 'response'): StoreEventKey[] {
		const stream = this.stream;
		const pos = envelope.pos;
		const events: StoreEventKey[] = [];
		try {
			if (!pos) {
				if (envelope.reset || envelope.changes.some((change) => change.type === 'reset')) {
					events.push(...this.reset());
				} else if (from === 'stream' && stream.tag === 'at') {
					events.push(...this.downgrade());
				}
				events.push(...this.apply(envelope, false));
			} else if (stream.tag === 'unknown') {
				events.push(...this.apply(envelope, false));
			} else if (pos[0] !== stream.epoch) {
				events.push(...this.reset(), ...this.apply(envelope, false));
			} else if (pos[1] <= stream.seq) {
				if (from === 'response' && envelope.sourceMutationId !== undefined) {
					events.push(...this.settleCommand(envelope.sourceMutationId));
				}
			} else {
				// Beyond the position is debt from the moment it is received, so an application that throws leaves it.
				stream.known = Math.max(stream.known, pos[1]);
				if (pos[1] === stream.seq + 1) {
					// The position moves only past an entry that was applied, so one that throws stays the next expected.
					for (let next: SyncEnvelope | undefined = envelope; next; next = stream.held.get(stream.seq + 1)) {
						events.push(...this.apply(next, true));
						stream.seq += 1;
						stream.held.delete(stream.seq);
						stream.asks = 0;
						this.state.cursor = next.cursor;
					}
				} else {
					if (!stream.held.has(pos[1])) {
						stream.held.set(pos[1], envelope);
					}
					if (stream.held.size > MAX_HELD_ENVELOPES) {
						stream.held.clear();
					}
				}
			}
		} finally {
			this.streamScheduler.report();
		}
		return events;
	}

	// A gap or reset marks the views it affects stale and hands them to the scheduler before anything is emitted, so no
	// listener can lose that debt. A reset reports at once; a gap reports only when no read is in flight, because that
	// read's settle re-applies the envelopes received since it started, and the last read's end reports a view still
	// stale then.
	private apply(envelope: SyncEnvelope, ordered: boolean): StoreEventKey[] {
		const duringRead = this.readsInFlight > 0;
		if (duringRead) {
			this.retain(envelope);
		}
		const outcome = this.applyEnvelopeState(envelope, ordered);
		if (outcome === 'reset' || (outcome === 'gap' && !duringRead)) {
			this.repairScheduler.report();
		}
		this.scheduleCachedRuntimeStateSave();
		const events = this.eventsForEnvelope(envelope);
		if (outcome === 'gap') {
			events.push('pages');
		}
		return events;
	}

	// A read's answer predates every envelope applied since it started, so those are applied again over it. Retained
	// history is bounded: beyond the bound it is dropped and the reads in flight run again.
	private retain(envelope: SyncEnvelope): void {
		this.liveDuringReads.add(envelope);
		if (this.liveDuringReads.size > MAX_RETAINED_ENVELOPES) {
			this.liveDuringReads.clear();
			this.generation += 1;
		}
	}

	// Every application of an envelope, including a read's re-application, moves the cursor of an unknown stream to its
	// own. While a position is held the cursor belongs to it, which only the ordered stream moves.
	private applyEnvelopeState(envelope: SyncEnvelope, ordered: boolean): EnvelopeOutcome {
		this.hasData = true;
		if (this.stream.tag === 'unknown') {
			this.state.cursor = envelope.cursor;
		}
		const outcome = applyOptimisticEnvelope(
			this.state,
			this.localPendingEnvelope(envelope),
			this.identity,
			this.pendingCommands,
			this.activeQuery,
			ordered || envelope.pos === undefined
		);
		// Without the stream's order a reset cannot wait for the envelopes of the commands it covers.
		if (outcome === 'reset' && !ordered) {
			this.settleAcknowledged();
		}
		return outcome;
	}

	// The commands the server acknowledged are covered by the reads a reset makes the views owe. A command without an
	// answer stays: its response settles it.
	private settleAcknowledged(): void {
		for (const [mutationId, command] of this.pendingCommands) {
			if (command.state === 'acked_waiting_delta') {
				this.pendingCommands.delete(mutationId);
			}
		}
		refreshData(this.state, this.identity, this.pendingCommands.values());
	}

	// An envelope or read without a position cannot be ordered, so the position held is no longer a proof. With envelopes
	// known to be missing every view is read again, the one a read without a position just installed too: that answer
	// does not prove it covers them. Without, the reads in flight were asked of the stream that ends here and run again.
	private downgrade(): StoreEventKey[] {
		const stream = this.stream;
		if (stream.tag === 'unknown') {
			return [];
		}
		if (stream.known > stream.seq) {
			return this.reset();
		}
		this.generation += 1;
		this.stream = { tag: 'unknown', head: undefined };
		return [];
	}

	// The stream cannot be trusted any further, so every loaded view is read again; reads in flight run again too. Held
	// envelopes are discarded: the reads cover them.
	private reset(): StoreEventKey[] {
		this.generation += 1;
		this.stream = { tag: 'unknown', head: undefined };
		this.settleAcknowledged();
		resetViews(this.state);
		this.repairScheduler.report();
		return [...RESET_EVENTS];
	}

	// Recovery of a stream that has fallen behind: wait for envelopes that arrive out of order, then ask for a replay
	// twice, then read every view again. A timer that fires after the stream caught up has nothing to recover and must
	// not spend the grace of the next gap.
	private streamPass(): SyncResult<void, SyncError> {
		const stream = this.stream;
		if (stream.tag === 'at' && stream.known > stream.seq) {
			if (stream.asks === 0) {
				stream.asks = 1;
			} else if (!(stream.asks <= 2 && this.requestReplay(stream))) {
				this.emit(...this.reset());
			}
		}
		return ok(undefined);
	}

	// Registers the scope again from the position the store holds, when it has a registration and the transport can. A
	// replay may answer at once and move the stream, so the attempt is counted before it is made.
	private requestReplay(recovery?: Extract<Stream, { tag: 'at' }>): boolean {
		const transport = this.runtime.transport;
		if (!this.realtime || !transport.requestReplay) {
			return false;
		}
		if (recovery) {
			recovery.asks += 1;
		}
		transport.requestReplay({
			connectUrl: this.connectUrl(),
			managerKey: this.config.key,
			scope: this.scopeCacheKey
		});
		return true;
	}

	// A read's answer is admitted unless a reset or dropped history came in between, or the stream was established
	// meanwhile by an answer that does not cover this one, or it belongs to another epoch. A refused read runs again,
	// at most twice. Admission and installation are one synchronous step: what the answer was admitted against is what
	// it installs into.
	private async runRead<TValue>(
		request: () => Promise<SyncResult<SyncHttpOk<TValue>, SyncError>>,
		install: (read: SyncHttpOk<TValue>, start: ReadStart) => SyncResult<TValue, SyncError>
	): Promise<SyncResult<TValue, SyncError>> {
		for (let reruns = 0; ; reruns += 1) {
			const start: ReadStart = {
				generation: this.generation,
				wasUnknown: this.stream.tag === 'unknown',
				liveStart: this.liveDuringReads.size
			};
			const result = await request();
			if (result.isErr()) {
				return result;
			}
			if (this.admits(start, result.value.envelope?.pos)) {
				return install(result.value, start);
			}
			if (reruns === MAX_READ_RERUNS) {
				return err('conflict', 'The stream changed while the read ran.');
			}
		}
	}

	private admits(start: ReadStart, pos: SyncPosition | undefined): boolean {
		const stream = this.stream;
		if (start.generation !== this.generation) {
			return false;
		}
		if (stream.tag === 'unknown') {
			return true;
		}
		if (start.wasUnknown) {
			return pos !== undefined && pos[0] === stream.epoch && pos[1] >= stream.base;
		}
		if (pos !== undefined && pos[0] !== stream.epoch) {
			this.emit(...this.reset());
			return false;
		}
		return true;
	}

	// The answer of an admitted read is installed. It predates every envelope applied since the read started, so those
	// are applied again over it; with a position that is only the envelopes after it. A first read of an unknown stream
	// establishes the position its answer holds.
	private settleRead(
		start: ReadStart,
		readEnvelope: SyncEnvelope | undefined,
		continuation: boolean,
		view: ViewRef
	): StoreEventKey[] {
		const stream = this.stream;
		const pos = readEnvelope?.pos;
		const journal = [...this.liveDuringReads];
		const retained = journal.slice(start.liveStart);
		const events: StoreEventKey[] = [];
		if (pos && stream.tag === 'at') {
			stream.known = Math.max(stream.known, pos[1]);
			// Everything the ordered stream applied after the answer's position, whenever the store first received it.
			const ordered = journal
				.filter(
					(e) =>
						e.pos !== undefined && e.pos[0] === stream.epoch && e.pos[1] > pos[1] && e.pos[1] <= stream.seq
				)
				.sort(bySeq);
			// Envelopes without a position keep their arrival order, after the ordered ones, as `establish` does.
			this.reapply([...ordered, ...retained.filter((e) => e.pos === undefined)], events);
		} else if (pos && !continuation) {
			this.establish(retained, readEnvelope?.cursor, pos, view, events);
		} else {
			// An answer without a position proves none, so a position held is given up before it settles as it did before.
			events.push(...this.downgrade());
			this.reapply(retained, events);
			if (retained.length === 0) {
				this.state.cursor = readEnvelope?.cursor;
			}
		}
		// What the answer showed to exist, or a head received before it, may be beyond what the stream delivered.
		this.streamScheduler.report();
		return events;
	}

	private reapply(envelopes: readonly SyncEnvelope[], events: StoreEventKey[]): void {
		const ordered = this.stream.tag === 'at';
		let staleViews = false;
		for (const envelope of envelopes) {
			if (this.applyEnvelopeState(envelope, ordered) !== 'applied') {
				staleViews = true;
			}
		}
		if (staleViews) {
			events.push('pages');
		}
	}

	private establish(
		retained: readonly SyncEnvelope[],
		cursor: string | undefined,
		[epoch, seq]: SyncPosition,
		view: ViewRef,
		events: StoreEventKey[]
	): void {
		events.push(...markViewsStale(this.state, view));
		const head = this.enterStream([epoch, seq]);
		this.state.cursor = cursor;
		const positioned = retained.filter((held) => held.pos?.[0] === epoch && held.pos[1] > seq);
		for (const envelope of positioned.sort(bySeq)) {
			events.push(...this.intake(envelope, 'stream'));
		}
		this.reapply(
			retained.filter((held) => held.pos === undefined),
			events
		);
		events.push(...this.joinStream(head));
	}

	// The store now holds a position, read or restored. The head it remembered while it held none is answered by
	// `joinStream`, once whatever else the position brings has been applied.
	private enterStream([epoch, seq]: SyncPosition): SyncPosition | undefined {
		const head = this.stream.tag === 'unknown' ? this.stream.head : undefined;
		this.stream = { tag: 'at', epoch, seq, base: seq, known: seq, held: new Map(), asks: 0 };
		return head;
	}

	// After a position is taken, from a read or a snapshot: a head remembered before it raises what is known, or, from
	// another epoch, resets. The registration may predate the position, so it asks again from it. Both debts, stale views
	// and a stream that is behind, are reported.
	private joinStream(head: SyncPosition | undefined): StoreEventKey[] {
		const stream = this.stream;
		if (stream.tag === 'unknown') {
			return [];
		}
		if (head) {
			if (head[0] !== stream.epoch) {
				return this.reset();
			}
			stream.known = Math.max(stream.known, head[1]);
		}
		this.requestReplay();
		this.repairScheduler.report();
		this.streamScheduler.report();
		return [];
	}

	// A write's response acknowledges the command if it is still pending; a command its own envelope already settled
	// is not brought back.
	private settleResponse(mutationId: string, envelope: SyncEnvelope | undefined): StoreEventKey[] {
		const command = this.pendingCommands.get(mutationId);
		if (!command) {
			return [];
		}
		if (!envelope) {
			return this.settleCommand(mutationId);
		}
		this.pendingCommands.set(mutationId, ackPendingCommand(command));
		return this.intake(this.writeResponseEnvelope(envelope, mutationId), 'response');
	}

	private settleCommand(mutationId: string): StoreEventKey[] {
		const method = this.pendingCommands.get(mutationId)?.method;
		this.pendingCommands.delete(mutationId);
		refreshData(this.state, this.identity, this.pendingCommands.values());
		return method === undefined ? [] : this.writeOptimisticEvents(method);
	}

	private localPendingEnvelope(envelope: SyncEnvelope): SyncEnvelope {
		if (
			!envelope.sourceMutationId ||
			envelope.sourceClientId === undefined ||
			envelope.sourceClientId === this.runtime.clientId
		) {
			return envelope;
		}
		// Mutation id is the finality key, but sourceClientId prevents another client with a colliding custom id from clearing local pending.
		return {
			...envelope,
			sourceMutationId: undefined
		};
	}

	private writeResponseEnvelope(envelope: SyncEnvelope, mutationId: string): SyncEnvelope {
		const sourceMutationId = envelope.sourceMutationId ?? mutationId;
		return {
			...envelope,
			sourceMutationId,
			sourceClientId: sourceMutationId === mutationId ? this.runtime.clientId : envelope.sourceClientId
		};
	}

	private rollback(originalError: SyncError): SyncError {
		refreshData(this.state, this.identity, this.pendingCommands.values());
		const recoveredError = syncError(originalError.code, originalError.message, {
			details: originalError.details,
			cause: originalError.cause,
			recovery: { restored: true, source: 'memory' },
			origin: 'write'
		});
		return recoveredError;
	}

	private scheduleCachedRuntimeStateSave(): void {
		if (this.disposed) {
			return;
		}
		this.cacheDirty = true;
		if (this.cacheSaveInFlight || this.cacheSaveTimer) {
			return;
		}
		this.cacheSaveTimer = setTimeout(this.flushScheduledCachedRuntimeStateSave, CACHE_SAVE_DELAY_MS);
	}

	// A snapshot is written only while no view is stale, so its cursor never lies past data that still needs repair.
	private async runScheduledCachedRuntimeStateSave(): Promise<void> {
		clearTimeout(this.cacheSaveTimer);
		this.cacheSaveTimer = undefined;
		if (this.cacheSaveInFlight || !this.cacheDirty || hasStaleView(this.state)) {
			return;
		}
		this.cacheDirty = false;
		this.cacheSaveInFlight = true;
		let failure: SyncError | undefined;
		try {
			await this.saveCachedState();
		} catch (cause) {
			failure = toStoreSyncError(cause);
		}
		// Bookkeeping settles before listeners are notified, so a throwing listener cannot leave the save in flight.
		const newerState = this.cacheDirty;
		this.cacheSaveInFlight = false;
		if (!newerState) {
			// The next change, or disposal, writes the same state again.
			this.cacheDirty = failure !== undefined;
		} else if (!this.disposed) {
			this.scheduleCachedRuntimeStateSave();
		}
		if (failure) {
			this.recordError('cache', failure);
		} else {
			this.clearError('cache');
		}
		// A disposed store has no later timer, so a change made during the save is written now.
		if (newerState && this.disposed) {
			await this.runScheduledCachedRuntimeStateSave();
		}
	}

	// Only a change not yet saved is written; a save in flight writes its own change when it ends.
	private readonly flushScheduledCachedRuntimeStateSave = (): void => {
		this.runScheduledCachedRuntimeStateSave().catch((cause) => this.recordError('cache', toStoreSyncError(cause)));
	};

	private async saveCachedState(): Promise<void> {
		const ttlMs = this.cacheTtlMs();
		await this.globalCache.adapter.set(this.cacheKey, {
			value: captureOptimisticState(this.state, this.position()),
			expiry: this.runtime.now() + ttlMs
		});
	}

	// The position the cursor belongs to, while the store holds one.
	private position(): SyncPosition | undefined {
		return this.stream.tag === 'at' ? [this.stream.epoch, this.stream.seq] : undefined;
	}

	// Each origin owns one slot. The store error is the most recent unresolved read, cache or registration failure, which
	// leaves the data in doubt; only without one is it the last failed write.
	private recordError(origin: SyncErrorOrigin, errorValue: SyncError): SyncError {
		const recorded = withOrigin(errorValue, origin);
		if (this.updateError(origin, recorded)) {
			this.emit('error');
		}
		return recorded;
	}

	private clearError(origin: SyncErrorOrigin): void {
		if (this.updateError(origin)) {
			this.emit('error');
		}
	}

	// Returns whether the visible error changed.
	private updateError(origin: SyncErrorOrigin, errorValue?: SyncError): boolean {
		const visible = this.currentError();
		this.errors.delete(origin);
		if (errorValue) {
			this.errors.set(origin, errorValue);
		}
		return this.currentError() !== visible;
	}

	private currentError(): SyncError | null {
		const unresolved = [...this.errors.values()];
		return unresolved.filter((error) => error.origin !== 'write').at(-1) ?? this.errors.get('write') ?? null;
	}

	private beginHydration(): void {
		this.activeHydrationCount += 1;
		if (this.hydrating) {
			return;
		}
		this.hydrating = true;
		this.emit('hydrating');
	}

	private endHydration(): void {
		if (this.disposed) {
			return;
		}
		this.activeHydrationCount -= 1;
		if (this.activeHydrationCount > 0) {
			return;
		}
		this.hydrating = false;
		this.emit('hydrating');
	}

	private writeOptimisticEvents(method: 'add' | 'mutate' | 'delete'): StoreEventKey[] {
		if (method === 'add') {
			return ['items', 'pending'];
		}
		return ['data', 'items', 'pending'];
	}

	// The events an envelope publishes; `emit` publishes each once.
	private eventsForEnvelope(envelope: SyncEnvelope): StoreEventKey[] {
		const events: StoreEventKey[] = [];
		for (const syncChange of envelope.changes) {
			switch (syncChange.type) {
				case 'pageLoaded':
					events.push('items', 'listMeta', 'pages');
					break;
				case 'itemAdded':
					events.push('items', 'pages');
					break;
				case 'itemUpdated':
				case 'itemDeleted':
					events.push('data', 'items');
					break;
				case 'reset':
					events.push(...RESET_EVENTS);
					break;
			}
		}
		if (envelope.reset) {
			events.push(...RESET_EVENTS);
		}
		if (envelope.sourceMutationId) {
			events.push('pending');
		}
		return events;
	}

	private emit(...events: readonly StoreEventKey[]): void {
		if (events.length === 0) {
			return;
		}
		if (events.includes('items')) {
			this.visibleItemsCache = undefined;
			this.listItemsCache.clear();
		}
		this.batch(() => {
			if (this.subscribers.size > 0) {
				const snapshot = this.snapshot();
				for (const subscriber of this.subscribers) {
					subscriber(snapshot);
				}
			}
			for (const event of new Set(events)) {
				this.emitEvent(event);
			}
		});
	}

	private emitEvent(event: StoreEventKey): void {
		const subscribers = this.eventSubscribers[event];
		if (subscribers.size === 0) {
			return;
		}
		const value = this.eventValue(event);
		for (const subscriber of subscribers) {
			subscriber(value as never);
		}
	}

	private eventValue(event: StoreEventKey): unknown {
		switch (event) {
			case 'data':
				return this.state.data;
			case 'items':
				return this.visibleItems();
			case 'listMeta':
				return activeListMeta(this.state);
			case 'pages':
				return activePages(this.state);
			case 'pending':
				return this.pendingValue();
			case 'hydrating':
				return this.hydrating;
			case 'refreshing':
				return this.refreshing;
			case 'disposed':
				return this.disposed;
			case 'error':
				return this.currentError();
		}
	}

	private subscribeEvent(event: StoreEventKey, callback: StoreEventCallback<never>): () => void {
		const subscribers = this.eventSubscribers[event];
		subscribers.add(callback);
		return () => {
			subscribers.delete(callback);
		};
	}

	private subscribeSignal<TPayload>(type: string, callback: StoreSignalCallback<TPayload>): () => void {
		const subscribers = this.signalSubscribers.get(type) ?? new Set<StoreSignalCallback>();
		subscribers.add(callback as StoreSignalCallback);
		this.signalSubscribers.set(type, subscribers);
		return () => {
			subscribers.delete(callback as StoreSignalCallback);
			if (subscribers.size === 0) {
				this.signalSubscribers.delete(type);
			}
		};
	}

	private emitSignals(envelope: SyncEnvelope): void {
		for (const signal of envelope.signals ?? []) {
			for (const subscriber of this.signalSubscribers.get(signal.type) ?? []) {
				subscriber(signal.payload);
			}
		}
	}

	private clearEventSubscribers(): void {
		for (const subscribers of Object.values(this.eventSubscribers)) {
			subscribers.clear();
		}
		this.signalSubscribers.clear();
	}

	private pendingValue(): readonly PendingCommand[] {
		return [...this.pendingCommands.values()].map(pendingSnapshot);
	}

	private visibleItems(): readonly CollectionItem<TManager>[] {
		if (!this.visibleItemsCache) {
			this.visibleItemsCache = activeItems<CollectionItem<TManager>>(
				this.state,
				this.identity,
				this.pendingCommands.values()
			);
		}
		return this.visibleItemsCache;
	}

	private list<TQuery>(query: TQuery): StoreListHandle<TManager> {
		return {
			items: () => this.itemsForList(query),
			meta: () => metaForQueryFamily(this.state, query),
			pages: () => pagesForQueryFamily(this.state, query),
			refresh: () => this.requestPage(query, undefined, false),
			loadMore: () => this.loadMore(query)
		};
	}

	private itemsForList<TQuery>(query: TQuery): readonly CollectionItem<TManager>[] {
		const key = stableStringify(query);
		const cached = this.listItemsCache.get(key);
		if (cached) {
			readFamily(this.state, key);
			return cached;
		}
		const items = itemsForQueryFamily<CollectionItem<TManager>, TQuery>(
			this.state,
			query,
			this.identity,
			this.pendingCommands.values()
		);
		this.listItemsCache.set(key, items);
		return items;
	}

	private cacheTtlMs(): number {
		return this.config.cache?.ttlMs ?? this.globalCache.ttlMs ?? 14 * 24 * 60 * 60 * 1000;
	}
}

function bySeq(left: SyncEnvelope, right: SyncEnvelope): number {
	return (left.pos?.[1] ?? 0) - (right.pos?.[1] ?? 0);
}

function toStoreSyncError(cause: unknown): SyncError {
	if (isSyncError(cause)) {
		return cause;
	}
	return syncError('internal', cause instanceof Error ? cause.message : String(cause));
}

function isStoreWriteOptions<TValue>(value: TValue): value is TValue & StoreWriteOptions {
	return isRecord(value) && 'signal' in value && (value.signal === undefined || value.signal instanceof AbortSignal);
}

function mergeCursor<TQuery>(query: TQuery, cursor: string | undefined) {
	if (!cursor) {
		return query;
	}
	if (!isRecord(query)) {
		return {
			cursor
		};
	}
	return {
		...query,
		cursor
	};
}

function combineAbortSignals(storeSignal: AbortSignal, callerSignal: AbortSignal | undefined) {
	if (!callerSignal) {
		return {
			signal: storeSignal,
			dispose() {}
		};
	}

	const controller = new AbortController();
	const abort = () => controller.abort();
	if (storeSignal.aborted || callerSignal.aborted) {
		controller.abort();
	} else {
		storeSignal.addEventListener('abort', abort, { once: true });
		callerSignal.addEventListener('abort', abort, { once: true });
	}

	return {
		signal: controller.signal,
		dispose() {
			storeSignal.removeEventListener('abort', abort);
			callerSignal.removeEventListener('abort', abort);
		}
	};
}

function withOrigin(errorValue: SyncError, origin: SyncErrorOrigin): SyncError {
	return errorValue.origin === origin
		? errorValue
		: syncError(errorValue.code, errorValue.message, {
				details: errorValue.details,
				cause: errorValue.cause,
				recovery: errorValue.recovery,
				origin
			});
}
