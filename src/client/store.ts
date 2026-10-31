import { isRecord, type ValueRecord } from '../shared/guards.ts';
import {
	isSyncError,
	syncError,
	type SyncEnvelope,
	type SyncError,
	type SyncErrorOrigin,
	type SyncHttpOk
} from '../shared/index.ts';
import { runInOrder } from '../shared/order.ts';
import { err, ok, type SyncResult } from '../shared/result.ts';
import { stableStringify } from '../shared/stableJson.ts';
import {
	ackPendingCommand,
	activeItems,
	activeListMeta,
	activePageMetas,
	activePages,
	applyEnvelope as applyOptimisticEnvelope,
	applyPageOutput,
	captureOptimisticState,
	createOptimisticState,
	createPendingCommand,
	hasQueryFamily,
	itemsForQueryFamily,
	metaForQueryFamily,
	pageMetasForQueryFamily,
	pagesForQueryFamily,
	pendingSnapshot,
	readFamily,
	reconcileFromConfig,
	refreshData,
	restoreOptimisticState,
	selectQueryFamily,
	setBaseData,
	type CachedOptimisticState,
	type InternalPendingCommand,
	type PendingCommand
} from './optimistic.ts';
import { createRepairScheduler, needsRepair, type RepairScheduler } from './repair.ts';
import { getSyncCacheOptions, getSyncRuntime, readSyncResponse, urlWithCursor } from './runtime.ts';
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
	private readonly repairScheduler: RepairScheduler = createRepairScheduler();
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
	private readsInFlight = 0;
	private liveDuringReads: SyncEnvelope[] = [];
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
	private cacheSaveRequested = false;
	private readonly scopeCacheKey: string;
	private readonly cacheKey: string;
	private cacheRead: Promise<SyncResult<void, SyncError>> | undefined;
	private activeHydrationCount = 0;
	private hydrating = false;
	private refreshing = false;
	private disposed = false;
	private repairRequested = false;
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
		this.cacheKey = `${this.scopeCacheKey}:view:v2`;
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
			repair: () => this.repair(),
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
				restoreOptimisticState(this.state, item.value, this.identity);
				this.emit('data', 'items', 'listMeta', 'pages');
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
		this.pendingCommands.clear();
		this.emit('disposed', 'pending', 'hydrating', 'refreshing');
		this.subscribers.clear();
		this.clearEventSubscribers();
	}

	private async get<TQuery>(query?: TQuery): Promise<SyncResult<OutputOf<TManager, 'get'>, SyncError>> {
		this.dataQuery = query;
		const queryKey = stableStringify(query);
		const isCurrentQuery = () => stableStringify(this.dataQuery) === queryKey;
		return this.singleflightRead<OutputOf<TManager, 'get'>>(
			`get:${queryKey}`,
			isCurrentQuery,
			async (settleRead) => {
				const result = await this.request<OutputOf<TManager, 'get'>>('get', 'GET', undefined, query);
				if (result.isErr()) {
					return result;
				}
				if (!isCurrentQuery()) {
					return ok(result.value.value);
				}
				this.hasData = true;
				setBaseData(this.state, result.value.value, this.identity, this.pendingCommands.values());
				settleRead(result.value.envelope);
				this.emit('data');
				this.scheduleCachedRuntimeStateSave();
				return ok(result.value.value);
			}
		);
	}

	private async refresh<TQuery>(query?: TQuery): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>> {
		const nextQuery = query ?? this.config.query?.();
		this.activeQuery = nextQuery;
		if (hasQueryFamily(this.state, nextQuery)) {
			selectQueryFamily(this.state, nextQuery);
			this.emit('items', 'listMeta', 'pages');
		}
		return this.requestPage(nextQuery, nextQuery, true);
	}

	private async requestPage<TViewQuery, TRequestQuery>(
		viewQuery: TViewQuery,
		requestQuery: TRequestQuery,
		activate: boolean
	): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>> {
		if (activate) {
			this.activeQuery = viewQuery;
		}
		const viewKey = stableStringify(viewQuery);
		const isActiveView = () => stableStringify(this.activeQuery) === viewKey;
		return this.singleflightRead<OutputOf<TManager, 'list'>>(
			`page:${stableStringify(requestQuery)}`,
			isActiveView,
			async (settleRead) => {
				const result = await this.request<OutputOf<TManager, 'list'>>('list', 'GET', undefined, requestQuery);
				if (result.isErr()) {
					return result;
				}
				if (activate && !isActiveView()) {
					return ok(result.value.value);
				}
				this.hasData = true;
				applyPageOutput(this.state, result.value.value, requestQuery, this.identity, activate);
				settleRead(result.value.envelope);
				this.emit('items', 'listMeta', 'pages');
				this.scheduleCachedRuntimeStateSave();
				return ok(result.value.value);
			}
		);
	}

	private async loadMore<TQuery>(query?: TQuery): Promise<SyncResult<OutputOf<TManager, 'list'>, SyncError>> {
		const viewQuery = query ?? this.activeQuery ?? this.config.query?.();
		const activate = query === undefined;
		if (activate) {
			this.activeQuery = viewQuery;
			selectQueryFamily(this.state, viewQuery);
		}
		const pages = activate ? activePageMetas(this.state) : pageMetasForQueryFamily(this.state, viewQuery);
		const page = pages[pages.length - 1];
		const requestQuery = mergeCursor(viewQuery, page?.cursorOut);
		return this.requestPage(viewQuery, requestQuery, activate);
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
		run: (settleRead: (envelope: SyncEnvelope | undefined) => void) => Promise<SyncResult<TValue, SyncError>>
	): Promise<SyncResult<TValue, SyncError>> {
		const existing = this.inflightReads.get(key);
		if (existing) {
			// The key includes the operation and serialized arguments, so a shared promise has the same TValue.
			return existing as Promise<SyncResult<TValue, SyncError>>;
		}

		const liveStart = this.liveDuringReads.length;
		this.readsInFlight += 1;
		const releaseRegistrations = this.runtime.transport.holdRegistrations?.();
		const task = run((envelope) => this.settleRead(liveStart, envelope))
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
				this.readsInFlight -= 1;
				if (this.readsInFlight === 0) {
					this.liveDuringReads = [];
				}
				if (this.inflightReads.get(key) === task) {
					this.inflightReads.delete(key);
				}
			});
		this.inflightReads.set(key, task);
		return task;
	}

	private async repair(): Promise<SyncResult<void, SyncError>> {
		if (this.disposed) {
			return err('disposed', 'Store is disposed.');
		}
		if (!this.repairRequested && !needsRepair(activePageMetas(this.state))) {
			return ok(undefined);
		}

		return this.repairScheduler.request(async () => {
			try {
				this.refreshing = true;
				this.emit('refreshing');
				const result =
					activePageMetas(this.state).length > 0 || this.activeQuery !== undefined || this.hasDefaultListQuery
						? await this.refresh(this.activeQuery)
						: await this.get(this.dataQuery);
				this.refreshing = false;
				this.emit('refreshing');
				if (result.isErr()) {
					return result;
				}
				this.repairRequested = false;
				return ok(undefined);
			} catch (cause) {
				this.refreshing = false;
				this.emit('refreshing');
				return err(this.recordError('read', toStoreSyncError(cause)));
			}
		});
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
				writeAbort.signal,
				() => this.request<TOutput>(method, 'POST', args, undefined, mutationId, writeAbort.signal),
				() => err('aborted', 'Sync request was aborted.')
			).finally(() => writeAbort.dispose());
			if (result.isErr()) {
				this.pendingCommands.delete(mutationId);
				return err(this.failWrite(this.rollback(result.error), 'data', 'items', 'pages', 'pending'));
			}

			this.pendingCommands.set(mutationId, ackPendingCommand(command));

			const envelope = result.value.envelope
				? this.writeResponseEnvelope(result.value.envelope, mutationId)
				: undefined;
			if (envelope) {
				this.applyEnvelope(envelope);
			} else {
				this.pendingCommands.delete(mutationId);
				refreshData(this.state, this.identity, this.pendingCommands.values());
			}
			const events = envelope ? this.eventsForEnvelope(envelope) : this.writeOptimisticEvents(method);
			this.emit(...events, ...(this.updateError('write') ? (['error'] as const) : []));
			this.scheduleCachedRuntimeStateSave();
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
		const baseUrl = this.config.getUrl(this.config.params).replace(/\/$/, '');
		const result = await this.runtime.transport.subscribe({
			connectUrl: urlWithCursor(`${baseUrl}/connect`, this.state.cursor),
			managerKey: this.config.key,
			scope: this.scopeCacheKey,
			signal: realtime.controller.signal,
			getCursor: () => this.state.cursor,
			onReconnect: this.handleReconnect,
			onRegistered: this.handleRegistered,
			onEnvelope: this.handleLiveEnvelope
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
		if (envelope.changes.length > 0) {
			this.applyEnvelope(envelope);
			this.scheduleCachedRuntimeStateSave();
			this.emit(...this.eventsForEnvelope(envelope));
		}
		this.emitSignals(envelope);
	};

	// A read response predates every envelope applied since the read started, so those envelopes are re-applied over it.
	// Otherwise the read defines the cursor, replacing one restored from cache or a reset that the server cannot replay.
	private settleRead(liveStart: number, readEnvelope: SyncEnvelope | undefined): void {
		const live = this.liveDuringReads.slice(liveStart);
		for (const envelope of live) {
			this.applyEnvelopeState(envelope);
		}
		if (live.length === 0) {
			this.state.cursor = readEnvelope?.cursor;
		}
	}

	private applyEnvelope(envelope: SyncEnvelope): void {
		if (this.readsInFlight > 0) {
			this.liveDuringReads.push(envelope);
		}
		this.applyEnvelopeState(envelope);
	}

	private applyEnvelopeState(envelope: SyncEnvelope): void {
		this.hasData = true;
		applyOptimisticEnvelope(
			this.state,
			this.localPendingEnvelope(envelope),
			this.identity,
			this.pendingCommands,
			this.activeQuery
		);
		if (needsRepair(activePageMetas(this.state), envelope.reset)) {
			this.repairRequested = true;
			this.repair();
		}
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
		this.cacheSaveRequested = true;
		if (this.cacheSaveInFlight || this.cacheSaveTimer) {
			return;
		}
		this.cacheSaveTimer = setTimeout(() => {
			this.runScheduledCachedRuntimeStateSave().catch((cause) =>
				this.recordError('cache', toStoreSyncError(cause))
			);
		}, CACHE_SAVE_DELAY_MS);
	}

	private async runScheduledCachedRuntimeStateSave(): Promise<void> {
		clearTimeout(this.cacheSaveTimer);
		this.cacheSaveTimer = undefined;
		if (this.disposed || this.cacheSaveInFlight || !this.cacheSaveRequested) {
			return;
		}
		this.cacheSaveRequested = false;
		this.cacheSaveInFlight = true;
		try {
			await this.saveCachedState();
			this.clearError('cache');
		} finally {
			this.cacheSaveInFlight = false;
			if (this.cacheSaveRequested && !this.disposed) {
				this.scheduleCachedRuntimeStateSave();
			}
		}
	}

	private flushScheduledCachedRuntimeStateSave(): void {
		this.cacheSaveRequested = true;
		this.runScheduledCachedRuntimeStateSave().catch((cause) => this.recordError('cache', toStoreSyncError(cause)));
	}

	private async saveCachedState(): Promise<void> {
		const ttlMs = this.cacheTtlMs();
		await this.globalCache.adapter.set(this.cacheKey, {
			value: captureOptimisticState(this.state),
			expiry: this.runtime.now() + ttlMs
		});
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

	private writeOptimisticEvents(method: 'add' | 'mutate' | 'delete'): readonly StoreEventKey[] {
		if (method === 'add') {
			return ['items', 'pending'];
		}
		return ['data', 'items', 'pending'];
	}

	private eventsForEnvelope(envelope: SyncEnvelope): readonly StoreEventKey[] {
		const events: StoreEventKey[] = [];
		for (const syncChange of envelope.changes) {
			if (syncChange.type === 'pageLoaded') {
				pushEvent(events, 'items');
				pushEvent(events, 'listMeta');
				pushEvent(events, 'pages');
				continue;
			}
			if (syncChange.type === 'itemAdded') {
				pushEvent(events, 'items');
				pushEvent(events, 'pages');
				continue;
			}
			if (syncChange.type === 'itemUpdated') {
				pushEvent(events, 'data');
				pushEvent(events, 'items');
				continue;
			}
			if (syncChange.type === 'itemDeleted') {
				pushEvent(events, 'data');
				pushEvent(events, 'items');
				continue;
			}
			pushEvent(events, 'data');
			pushEvent(events, 'items');
			pushEvent(events, 'pages');
			pushEvent(events, 'pending');
		}
		if (envelope.sourceMutationId) {
			pushEvent(events, 'pending');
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
			for (const event of events) {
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
			refresh: () => this.requestPage(query, query, false),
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

function pushEvent(events: StoreEventKey[], event: StoreEventKey): void {
	if (!events.includes(event)) {
		events.push(event);
	}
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
