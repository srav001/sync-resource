import { ACTOR_FEED_NAME, standardCodecAdapter } from '../contract/index.ts';
import type {
	ActionOut,
	ActionSpec,
	AnyActionSpec,
	AnyCollectionContract,
	AnyFeed,
	AnyLensContract,
	CodecAdapter,
	Contract,
	EffectSchemaLike,
	EventPayloadOf,
	FeedItem,
	FeedParams,
	OutcomeActionKeys,
	OutcomeVal,
	HasOutcome,
	RuntimeCodec,
	Tx,
	Val,
	ValueTx,
	WindowArgs,
	WindowOptions
} from '../contract/index.ts';
import { cacheIdentityMismatch, ClientKernel } from '../core/client-kernel.ts';
import type { CachedWindowRecord, ClientCommand, OpenWindowSpec, SnapshotContinuation } from '../core/client-kernel.ts';
import { TransportLeader } from '../core/leader.ts';
import type { LeaderRole, LockAdapter } from '../core/leader.ts';
import type { PendingMutation, RecordedPatchOp } from '../core/ledger.ts';
import { authoritativeRow, VALUE_KEY } from '../core/replica.ts';
import type {
	ReplicaFeedConfig,
	RowRecord,
	Snapshot,
	WindowDataState,
	WindowState,
	WindowStatus
} from '../core/replica.ts';
import {
	byteLengthUtf8,
	decodeServerFrame,
	encodeWireFrame,
	fromWireError,
	isBoolean,
	isFiniteNumber,
	isJsonObject,
	isJsonValue,
	isString,
	isSyncWireError,
	normalizeSyncError,
	PROTOCOL_VERSION,
	stableJson,
	syncError
} from '../shared/index.ts';
import type {
	AckItem,
	ActionReqFrame,
	ClientWireFrame,
	CreditItem,
	EventFrame,
	JobStatusReqFrame,
	JsonObject,
	JsonValue,
	Port,
	ResFrame,
	ResOkFrame,
	SnapshotReqFrame,
	SortKey,
	SortRange,
	SubAddSpec,
	SubRemoveSpec,
	SyncError
} from '../shared/index.ts';
import { CacheWorkQueue } from './cache.ts';
import type { CacheAdapter, CachePermit } from './cache.ts';
import {
	createBroadcastChannelPort,
	createWebLockAdapter,
	httpSseTransport as createHttpSseTransport,
	ResponseWaiters,
	wsTransport as createWsTransport
} from './transports.ts';
import type { HttpSseOptions, SyncTransport, TransportConnection, WsOptions } from './transports.ts';

export { memoryCacheAdapter, transactionalCacheAdapter } from './cache.ts';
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

// SAFETY: Trust the decoder by function identity, not a transport's advertised kind.
const validatedSnapshots = new WeakSet<SyncTransport['snapshot']>();

function snapshotMethod(transport: { readonly snapshot: SyncTransport['snapshot'] }): SyncTransport['snapshot'] {
	return transport.snapshot;
}

export function httpSseTransport(baseUrl: string, options?: HttpSseOptions): SyncTransport {
	const transport = createHttpSseTransport(baseUrl, options);
	validatedSnapshots.add(snapshotMethod(transport));
	return transport;
}

export function wsTransport(url: string, options?: WsOptions): SyncTransport {
	const transport = createWsTransport(url, options);
	validatedSnapshots.add(snapshotMethod(transport));
	return transport;
}

type Listener = () => void;
type Subscribe = (listener: Listener) => () => void;
type FeedsMap = Record<string, AnyFeed>;
type Actions = Readonly<Record<string, AnyActionSpec>>;
type Attached = Readonly<Record<string, AnyCollectionContract>>;
type Awaitable<T> = T | Promise<T>;
type ReadEffect = (signal?: AbortSignal) => Promise<void>;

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
	meta(): Meta | undefined;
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

export type ClientTree<Feeds extends FeedsMap, Mode extends 'promise' = 'promise'> = {
	readonly [K in keyof Feeds]: (
		params: FeedParams<Feeds[K]>
	) => Mode extends 'promise' ? FeedBinding<Feeds[K]> : never;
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

type Request = JobStatusReqFrame | ActionReqFrame;
interface LensMutation {
	readonly mutation: PendingMutation;
	readonly missing: ReadonlyMap<string, JsonObject>;
}

type LensPatches = ReadonlyMap<string, readonly RecordedPatchOp[]>;

type EvictCommand = Extract<ClientCommand, { type: 'evictCache' }>;
type RepairCommand = Extract<ClientCommand, { type: 'needSnapshot' }>;
type SaveCommand = Extract<ClientCommand, { type: 'saveCache' }>;
type RuntimeAction = ActionSpec<unknown, Tx<unknown> | ValueTx<unknown>, object, object, object, object>;
type RuntimeActions = Record<string, <Input>(input: Input) => Promise<unknown>>;
type RuntimeScope = { readonly wire: JsonValue; readonly key: string };
type ScopeSource = () => Awaitable<RuntimeScope>;

interface Deferred<T> {
	readonly promise: Promise<T>;
	readonly resolve: (value: T) => void;
	readonly reject: (cause: unknown) => void;
}

function deferred<T>(): Deferred<T> {
	let resolve!: Deferred<T>['resolve'];
	let reject!: Deferred<T>['reject'];
	const promise = new Promise<T>((res, rej) => {
		resolve = res;
		reject = rej;
	});
	return { promise, resolve, reject };
}

function disposable(dispose: () => void): EventsHandle {
	return { dispose, [Symbol.dispose]: dispose };
}

function wireValue(cause: unknown): JsonValue {
	if (!isJsonValue(cause)) {
		throw syncError('Validation', 'Codec must produce JSON.');
	}
	return cause;
}

function samePatchField(previous: JsonValue, next: JsonValue): boolean {
	return (
		previous === next ||
		((isJsonObject(previous) || Array.isArray(previous)) &&
			(isJsonObject(next) || Array.isArray(next)) &&
			stableJson(previous) === stableJson(next))
	);
}

function syncValue<T>(value: Awaitable<T>): T {
	if (value instanceof Promise) {
		value.catch(() => {});
		throw syncError('Validation', 'Optimistic transactions and collection predicates require synchronous codecs.');
	}
	return value;
}

function sortKey(cause: unknown): cause is SortKey {
	return Array.isArray(cause) && cause.every((key) => isString(key) || isFiniteNumber(key));
}

function snapshotRow(cause: unknown, validated: boolean): cause is RowRecord {
	return (
		isJsonObject(cause) &&
		isString(cause.key) &&
		Number.isSafeInteger(cause.rev) &&
		(validated ? Object.hasOwn(cause, 'row') : isJsonValue(cause.row)) &&
		(cause.sortKey === undefined || sortKey(cause.sortKey)) &&
		(cause.sourceScope === undefined || isString(cause.sourceScope))
	);
}

function snapshotRows(cause: unknown, validated: boolean): cause is readonly RowRecord[] {
	return Array.isArray(cause) && cause.every((row) => snapshotRow(row, validated));
}

function isSortRange(cause: unknown): cause is SortRange {
	return (
		isJsonObject(cause) &&
		(cause.from === undefined || sortKey(cause.from)) &&
		(cause.to === undefined || sortKey(cause.to)) &&
		(cause.fromInclusive === undefined || isBoolean(cause.fromInclusive)) &&
		(cause.toInclusive === undefined || isBoolean(cause.toInclusive))
	);
}

function parseSnapshot(frame: ResOkFrame, validated: boolean): Snapshot {
	const data = frame.data;
	if (!isJsonObject(data)) {
		throw syncError('Protocol', 'Expected a positioned snapshot.');
	}
	const { items, range, bound, next, meta, attached, includedMutations } = data;
	const at = frame.at ?? data.at;
	const epoch = frame.epoch ?? data.epoch;
	if (
		!snapshotRows(items, validated) ||
		!isFiniteNumber(at) ||
		!Number.isSafeInteger(at) ||
		at < 0 ||
		!isString(epoch) ||
		(bound !== undefined && !sortKey(bound)) ||
		(next !== undefined && !isString(next)) ||
		(range !== undefined && !isSortRange(range)) ||
		(attached !== undefined && !isJsonObject(attached)) ||
		(includedMutations !== undefined && (!Array.isArray(includedMutations) || !includedMutations.every(isString)))
	) {
		throw syncError('Protocol', 'Invalid positioned snapshot.');
	}
	const attachedRows = Object.fromEntries(
		Object.entries(attached ?? {}).map(([kind, rows]) => {
			if (!snapshotRows(rows, validated)) {
				throw syncError('Protocol', 'Invalid attached snapshot rows.');
			}
			return [kind, rows];
		})
	);
	return { at, epoch, items, bound, next, meta, range, includedMutations, attached: attachedRows };
}

function successful(frame: ResFrame): ResOkFrame {
	if (!frame.ok) {
		throw fromWireError(frame.error);
	}
	return frame;
}

function tabOf(subId: string): string {
	return subId.split('.', 1)[0]!;
}

function relayable(frame: ClientWireFrame): frame is Extract<ClientWireFrame, { t: 'req' | 'sub' | 'ack' | 'credit' }> {
	return frame.t === 'req' || frame.t === 'sub' || frame.t === 'ack' || frame.t === 'credit';
}

interface CoalescedControl {
	readonly frame: ClientWireFrame;
	readonly bytes: number;
}

type CompoundKind = 'ack' | 'credit' | 'subAdd' | 'subRemove';

const ENVELOPE_BYTES: Readonly<Record<CompoundKind, number>> = {
	ack: byteLengthUtf8(encodeWireFrame({ t: 'ack', items: [] })),
	credit: byteLengthUtf8(encodeWireFrame({ t: 'credit', items: [] })),
	subAdd: byteLengthUtf8(encodeWireFrame({ t: 'sub', add: [] })),
	subRemove: byteLengthUtf8(encodeWireFrame({ t: 'sub', remove: [] }))
};

type ControlAccumulator =
	| { readonly kind: 'ack'; readonly items: AckItem[]; bytes: number }
	| { readonly kind: 'credit'; readonly items: CreditItem[]; bytes: number }
	| { readonly kind: 'subAdd'; readonly items: SubAddSpec[]; bytes: number; readonly subIds: Set<string> }
	| { readonly kind: 'subRemove'; readonly items: SubRemoveSpec[]; bytes: number };

function buildAccumulatedFrame(acc: ControlAccumulator): ClientWireFrame {
	switch (acc.kind) {
		case 'ack':
			return { t: 'ack', items: acc.items };
		case 'credit':
			return { t: 'credit', items: acc.items };
		case 'subAdd':
			return { t: 'sub', add: acc.items };
		case 'subRemove':
			return { t: 'sub', remove: acc.items };
	}
}

function chunkControlFrames(
	frames: readonly ClientWireFrame[],
	maxBytes: number,
	onOversized?: (subId?: string) => void
): readonly (readonly ClientWireFrame[])[] {
	const maxItemBytes = maxBytes - 2;
	const coalesced: CoalescedControl[] = [];
	let active: ControlAccumulator | undefined;

	const seal = () => {
		if (active) {
			coalesced.push({ frame: buildAccumulatedFrame(active), bytes: active.bytes });
			active = undefined;
		}
	};

	function pushItems<K extends CompoundKind>(
		kind: K,
		items: readonly (K extends 'ack'
			? AckItem
			: K extends 'credit'
				? CreditItem
				: K extends 'subAdd'
					? SubAddSpec
					: SubRemoveSpec)[]
	): void {
		const envelope = ENVELOPE_BYTES[kind];
		for (const item of items) {
			const itemBytes = byteLengthUtf8(JSON.stringify(item));
			const singleBytes = envelope + itemBytes;
			if (singleBytes > maxItemBytes) {
				onOversized?.(kind === 'subAdd' ? item.subId : undefined);
				continue;
			}
			const duplicateSub =
				kind === 'subAdd' && active?.kind === 'subAdd' && active.subIds.has((item as SubAddSpec).subId);
			if (active?.kind === kind && !duplicateSub && active.bytes + 1 + itemBytes <= maxItemBytes) {
				(active.items as unknown[]).push(item);
				active.bytes += 1 + itemBytes;
				if (active.kind === 'subAdd') {
					active.subIds.add((item as SubAddSpec).subId);
				}
			} else {
				seal();
				active =
					kind === 'subAdd'
						? {
								kind: 'subAdd',
								items: [item as SubAddSpec],
								bytes: singleBytes,
								subIds: new Set([(item as SubAddSpec).subId])
							}
						: ({ kind, items: [item], bytes: singleBytes } as ControlAccumulator);
			}
		}
	}

	for (const frame of frames) {
		if (frame.t === 'ack') {
			pushItems('ack', frame.items);
		} else if (frame.t === 'credit') {
			pushItems('credit', frame.items);
		} else if (frame.t === 'sub') {
			if (frame.remove?.length) {
				pushItems('subRemove', frame.remove);
			}
			if (frame.add?.length) {
				pushItems('subAdd', frame.add);
			}
		} else {
			seal();
			const bytes = byteLengthUtf8(encodeWireFrame(frame));
			if (bytes > maxItemBytes) {
				onOversized?.();
				continue;
			}
			coalesced.push({ frame, bytes });
		}
	}
	seal();

	const chunks: ClientWireFrame[][] = [];
	let current: ClientWireFrame[] = [];
	let bytes = 2;
	for (const entry of coalesced) {
		const nextBytes = bytes + entry.bytes + Number(current.length > 0);
		if (current.length > 0 && nextBytes > maxBytes) {
			chunks.push(current);
			current = [entry.frame];
			bytes = 2 + entry.bytes;
		} else {
			current.push(entry.frame);
			bytes = nextBytes;
		}
	}
	if (current.length > 0) {
		chunks.push(current);
	}
	return chunks;
}

interface CapturedSave {
	readonly record: CachedWindowRecord;
	readonly permit?: CachePermit;
}

type CacheSaveEntry =
	| { readonly state: 'dirty'; command: SaveCommand }
	| { readonly state: 'scheduled'; readonly timer: ReturnType<typeof setTimeout>; command: SaveCommand }
	| { readonly state: 'queued'; readonly barrier: Promise<void>; command: SaveCommand; capture?: CapturedSave };

interface CacheSchedulerDeps {
	readonly cache?: CacheAdapter;
	readonly work: CacheWorkQueue;
	readonly version: string;
	readonly debounceMs: number;
	readonly isOwner: (key: string) => boolean;
	readonly isCurrent: (command: SaveCommand) => boolean;
	readonly capture: (command: SaveCommand) => CapturedSave | undefined;
	readonly onError: (cause: unknown) => void;
}

class CacheSaveScheduler {
	readonly #entries = new Map<string, CacheSaveEntry>();
	readonly #deps: CacheSchedulerDeps;

	constructor(deps: CacheSchedulerDeps) {
		this.#deps = deps;
	}

	schedule(key: string, command: SaveCommand): void {
		if (!this.#deps.cache) {
			return;
		}
		const existing = this.#entries.get(key);
		if (!this.#deps.isOwner(key)) {
			if (existing?.state === 'scheduled') {
				clearTimeout(existing.timer);
				this.#entries.set(key, { state: 'dirty', command });
			} else if (!existing || existing.state === 'dirty' || (existing.state === 'queued' && !existing.capture)) {
				this.#entries.set(key, { state: 'dirty', command });
			}
			return;
		}
		if (command.immediate || this.#deps.debounceMs <= 0) {
			if (existing?.state === 'scheduled') {
				clearTimeout(existing.timer);
			}
			this.#enqueue(key, command);
			return;
		}
		if (existing?.state === 'queued') {
			if (existing.barrier === this.#deps.work.barrier) {
				existing.command = command;
				existing.capture = undefined;
				return;
			}
			this.#entries.delete(key);
		} else if (existing?.state === 'scheduled') {
			existing.command = command;
			return;
		}
		const timer = setTimeout(() => {
			const current = this.#entries.get(key);
			if (current?.state === 'scheduled' && current.timer === timer) {
				if (this.#deps.isOwner(key)) {
					this.#enqueue(key, current.command);
				} else {
					this.#entries.set(key, { state: 'dirty', command: current.command });
				}
			}
		}, this.#deps.debounceMs);
		this.#entries.set(key, { state: 'scheduled', timer, command });
	}

	setOwned(key: string, owned: boolean): void {
		const existing = this.#entries.get(key);
		if (!existing) {
			return;
		}
		if (owned && existing.state === 'dirty') {
			this.schedule(key, { ...existing.command, immediate: true });
		} else if (!owned && existing.state === 'scheduled') {
			clearTimeout(existing.timer);
			this.#entries.set(key, { state: 'dirty', command: existing.command });
		}
	}

	captureSub(subId: string): void {
		for (const [key, entry] of this.#entries) {
			if (entry.command.subId !== subId) {
				continue;
			}
			if (entry.state === 'dirty') {
				this.#entries.delete(key);
			} else {
				this.#flushEntry(key, entry, true);
			}
		}
	}

	flushAll(captureNow: boolean): void {
		for (const [key, entry] of this.#entries) {
			if (entry.state !== 'dirty') {
				this.#flushEntry(key, entry, captureNow);
			}
		}
	}

	prepareEviction(scopeKey: string, accessGen: number, retiredEpoch?: string): void {
		for (const [key, entry] of this.#entries) {
			if (
				entry.command.scopeKey === scopeKey &&
				(entry.command.accessGen < accessGen ||
					(retiredEpoch !== undefined && entry.command.epoch === retiredEpoch))
			) {
				this.#cancel(key, entry);
			} else if (entry.state === 'scheduled') {
				this.#flushEntry(key, entry, false);
			}
		}
	}

	#cancel(key: string, entry: CacheSaveEntry): void {
		if (entry.state === 'scheduled') {
			clearTimeout(entry.timer);
		}
		this.#entries.delete(key);
	}

	#flushEntry(key: string, entry: Exclude<CacheSaveEntry, { readonly state: 'dirty' }>, captureNow: boolean): void {
		if (entry.state === 'scheduled') {
			clearTimeout(entry.timer);
			if (!captureNow) {
				this.#enqueue(key, entry.command);
				return;
			}
			const capture = this.#deps.capture(entry.command);
			if (capture) {
				this.#enqueue(key, entry.command, capture);
			} else {
				this.#entries.delete(key);
			}
			return;
		}
		if (captureNow && !entry.capture) {
			const capture = this.#deps.capture(entry.command);
			if (capture) {
				entry.capture = capture;
			} else {
				this.#entries.delete(key);
			}
		}
	}

	#enqueue(key: string, command: SaveCommand, capture?: CapturedSave): void {
		const cache = this.#deps.cache;
		if (!cache) {
			return;
		}
		const barrier = this.#deps.work.barrier;
		const existing = this.#entries.get(key);
		if (existing?.state === 'queued' && existing.barrier === barrier) {
			existing.command = command;
			existing.capture = capture;
			return;
		}
		const queued: Extract<CacheSaveEntry, { readonly state: 'queued' }> = {
			state: 'queued',
			barrier,
			command,
			capture
		};
		this.#entries.set(key, queued);
		this.#deps.work
			.write(key, async () => {
				if (this.#entries.get(key) !== queued) {
					return;
				}
				this.#entries.delete(key);
				const latest = queued.command;
				if (!this.#deps.isCurrent(latest)) {
					return;
				}
				const resolved = queued.capture ?? this.#deps.capture(latest);
				if (resolved) {
					await cache.saveAtomic(key, resolved.record, this.#deps.version, resolved.permit);
				}
			})
			.catch((cause) => this.#deps.onError(cause));
	}
}

const handleClients = new WeakMap<Listener, Client>();

export function setHandleBatch(handle: EventsHandle, batch: (run: () => void) => void): void {
	handleClients.get(handle.dispose)?.setBatch(batch);
}

class Task<T> {
	readonly controller = new AbortController();
	readonly #result: Promise<T>;
	#waiters = 0;

	constructor(run: (signal: AbortSignal) => Promise<T>) {
		this.#result = run(this.controller.signal);
	}

	async join(signal?: AbortSignal): Promise<T> {
		const active = signal ? AbortSignal.any([signal, this.controller.signal]) : this.controller.signal;
		if (active.aborted) {
			throw syncError('Cancelled', 'Sync request cancelled.');
		}
		this.#waiters++;
		let abort!: Listener;
		try {
			return await new Promise<T>((resolve, reject) => {
				abort = () => reject(syncError('Cancelled', 'Sync request cancelled.'));
				active.addEventListener('abort', abort, { once: true });
				this.#result.then(resolve, reject);
			});
		} finally {
			active.removeEventListener('abort', abort);
			if (--this.#waiters === 0) {
				this.controller.abort();
			}
		}
	}
}

export class DecodedActionError<T> {
	readonly value: T;
	constructor(value: T) {
		this.value = value;
	}
}

class Client {
	readonly #kernel: ClientKernel;
	readonly #leader?: TransportLeader;
	readonly #transport: SyncTransport;
	readonly #options: ConnectOptions;
	readonly #tabId: string;
	readonly #namespace: string;
	readonly #principal: string;
	readonly #version: string;
	readonly #codecAdapter: CodecAdapter;
	readonly #codecs = new Map<object, RuntimeCodec<JsonValue, unknown>>();
	readonly #sorts = new Map<string, NonNullable<ReplicaFeedConfig['sort']>>();
	readonly #actions = new Map<string, Deferred<ResFrame>>();
	readonly #remote: ResponseWaiters;
	readonly #lensMutations = new Map<string, LensMutation>();
	readonly #lensListeners = new Set<Listener>();
	readonly #lensPatches = new Map<string, LensPatches>();
	#lensRevision = 0;
	readonly #pickSources: ReadonlySet<string>;
	readonly #wrapDomainErrors: boolean;
	readonly #jobs = new Map<string, Task<unknown>>();
	readonly #relayedReads = new Set<string>();
	readonly #subscriptions = new Map<
		string,
		{ readonly spec: SubAddSpec; readonly cacheKey?: string; live: boolean }
	>();
	readonly #publishedOwners = new Map<string, string>();
	readonly #ownedCacheKeys = new Set<string>();
	readonly #windows = new Map<string, ClientWindow>();
	readonly #opening = new Set<ClientWindow>();
	readonly #evictionFailed = new Set<string>();
	readonly #cacheKeys = new Map<string, Set<string>>();
	readonly #readLifetime = new AbortController();
	readonly #actorListeners = new Map<string, Set<Listener>>();
	readonly #readyListeners = new Set<Listener>();
	#actorStarted = false;
	readonly #cacheWork = new CacheWorkQueue();
	readonly #cacheSaves: CacheSaveScheduler;
	#outbox: ClientWireFrame[] = [];
	#outboxConnection?: TransportConnection;
	#connection?: TransportConnection;
	#connected = false;
	#session = '';
	#sessionLifetime = new AbortController();
	#sessionGen = 0;
	#term = 0;
	#timer?: ReturnType<typeof setTimeout>;
	#failures = 0;
	#reconnects = 0;
	#lastError?: SyncError;
	#disposed = false;
	#paused = false;
	#draining = false;

	constructor(contract: Contract<FeedsMap>, options: ConnectOptions, wrapDomainErrors: boolean) {
		this.#options = options;
		this.#wrapDomainErrors = wrapDomainErrors;
		this.#pickSources = new Set(
			Object.values(contract.feeds).flatMap((feed) =>
				feed._kind === 'lens' && feed.pick ? [feed.from.name] : []
			)
		);
		this.#transport = options.transport;
		this.#remote = new ResponseWaiters(options.transport.responseLimits);
		this.#version = contract.version;
		this.#tabId = options.tabId ?? crypto.randomUUID();
		if (!/^[\w-]+$/u.test(this.#tabId)) {
			throw syncError('Validation', 'Tab ID must contain only letters, digits, underscores, or hyphens.');
		}
		this.#principal = options.principalKey ?? 'anonymous';
		const multi = options.multiTab === true ? {} : options.multiTab || undefined;
		const channelName =
			multi?.channelName ??
			stableJson(['sync-resource', this.#principal, contract.version, options.clientNamespace ?? null]);
		this.#namespace = options.clientNamespace ?? (multi ? channelName : this.#tabId);
		this.#codecAdapter = options.codecs ?? standardCodecAdapter;
		const locks = multi && (multi.locks ?? createWebLockAdapter());
		const port =
			multi?.port ??
			(multi && locks && globalThis.BroadcastChannel ? createBroadcastChannelPort(channelName) : undefined);
		if (multi && port) {
			this.#leader = new TransportLeader({ ...multi, tabId: this.#tabId, channelName, port, locks });
		}
		this.#kernel = new ClientKernel(contract, {
			tabId: this.#tabId,
			presenter: this.#leader,
			principalKey: this.#principal,
			hasCache: options.cache !== undefined,
			batch: options.batch,
			onObserverError: (cause) => this.report(cause)
		});
		this.#cacheSaves = new CacheSaveScheduler({
			cache: options.cache,
			work: this.#cacheWork,
			version: this.#version,
			debounceMs: options.cacheSaveDebounceMs ?? 250,
			isOwner: (key) => this.#isCacheOwner(key),
			isCurrent: (command) => this.#kernel.scopeAccessGen(command.scopeKey) === command.accessGen,
			capture: (command) => {
				const record = this.#kernel.exportCacheRecord(command.subId, this.#principal, command);
				return record && { record, permit: this.#windows.get(command.subId)?.cachePermit };
			},
			onError: (cause) => this.report(cause)
		});
		if (this.#leader || options.cache !== undefined) {
			globalThis.addEventListener?.('pagehide', this.#pageHide);
		}
		if (options.cache !== undefined) {
			globalThis.document?.addEventListener('visibilitychange', this.#visibilityChange);
		}
		if (this.#leader) {
			this.#leader.onLine((line) => this.#receive(line));
			this.#leader.onSend((frame) => this.#physicalSend(frame));
			this.#leader.onCacheOwner((key, owner) => {
				const owned = owner === this.#tabId;
				if (owned) {
					this.#ownedCacheKeys.add(key);
				} else {
					this.#ownedCacheKeys.delete(key);
				}
				this.#cacheSaves.setOwned(key, owned);
			});
			this.#leader.onTabClose((tab) => {
				const remove = [...this.#subscriptions.values()].flatMap(({ spec: { subId, gen } }) =>
					tabOf(subId) === tab ? [{ subId, gen }] : []
				);
				if (remove.length) {
					this.#physicalSend({ t: 'sub', remove });
				}
				for (const id of this.#relayedReads) {
					if (tabOf(id) === tab) {
						this.#physicalSend({ t: 'req', op: 'cancel', reqId: `${id}.cancel`, targetReqId: id });
					}
				}
				this.#flushOutbox();
			});
			let previousRole: LeaderRole = this.#leader.role;
			this.#leader.onRoleChange((role, term) => {
				const wasLeader = previousRole === 'leader' || previousRole === 'standalone';
				const isLeader = role === 'leader' || role === 'standalone';
				previousRole = role;
				if (term !== this.#term || (wasLeader && !isLeader)) {
					this.#cacheSaves.flushAll(true);
					this.#flushOutbox();
				}
				if (term !== this.#term || !isLeader) {
					this.#ownedCacheKeys.clear();
				}
				if (term !== this.#term || (!isLeader && this.#connection)) {
					this.#disconnect();
				}
				this.#term = term;
				if (isLeader) {
					this.#ownedCacheKeys.clear();
					this.#publishedOwners.clear();
					this.#open();
					if (!wasLeader) {
						this.#kernel.queueCacheSaves();
						this.drain();
					}
				}
			});
			this.#leader.start();
			globalThis.addEventListener?.('focus', this.notifyFocus);
			if (globalThis.document?.hasFocus()) {
				this.notifyFocus();
			}
		} else {
			this.#open();
		}
	}

	readonly #pageHide = (event: PageTransitionEvent) => {
		if (this.#leader && !event.persisted) {
			return this.dispose();
		}
		this.#cacheSaves.flushAll(true);
		this.#flushOutbox();
	};

	readonly #visibilityChange = () => {
		if (globalThis.document?.visibilityState === 'hidden') {
			this.#cacheSaves.flushAll(false);
		}
	};

	readonly dispose = () => {
		if (this.#disposed) {
			return;
		}
		this.#disposed = true;
		globalThis.removeEventListener?.('focus', this.notifyFocus);
		globalThis.removeEventListener?.('pagehide', this.#pageHide);
		globalThis.document?.removeEventListener('visibilitychange', this.#visibilityChange);
		this.#cacheSaves.flushAll(true);
		this.#flushOutbox();
		this.#disconnect();
		this.#readLifetime.abort();
		for (const window of this.#opening) {
			window.dispose();
		}
		for (const window of this.#windows.values()) {
			window.dispose();
		}
		this.#leader?.dispose();
		for (const action of this.#actions.values()) {
			action.reject(syncError('Cancelled', 'Sync client disposed.'));
		}
		this.#actions.clear();
		this.#cacheKeys.clear();
		this.#ownedCacheKeys.clear();
		this.#lensMutations.clear();
	};

	readonly role = (): LeaderRole => this.#leader?.role ?? 'standalone';
	readonly term = () => this.#term;
	readonly notifyFocus = () => this.#leader?.notifyFocus(Date.now());
	readonly isConnected = () => this.#connected;
	readonly stats = (): ClientStats => ({
		connected: this.#connected,
		role: this.role(),
		term: this.term(),
		windows: this.#windows.size,
		pendingActions: this.#actions.size,
		reconnects: this.#reconnects,
		lastError: this.#lastError
	});
	readonly abdicate = () => {
		this.#cacheSaves.flushAll(true);
		this.#flushOutbox();
		this.#paused = true;
		this.#disconnect();
		this.#leader?.abdicate();
	};
	readonly reconnect = () => {
		if (this.#disposed) {
			return;
		}
		this.#paused = false;
		this.#disconnect();
		if (this.#leader && this.role() !== 'leader' && this.role() !== 'standalone') {
			this.#leader.abdicate();
		}
		this.#leader?.start();
		this.#open();
	};

	report(cause: unknown): void {
		this.#lastError = normalizeSyncError(cause);
	}

	get kernel(): ClientKernel {
		return this.#kernel;
	}

	setBatch(batch: (run: () => void) => void): void {
		if (!this.#options.batch) {
			this.#kernel.setBatch(batch);
		}
	}

	#open(): void {
		if (
			this.#connection ||
			this.#disposed ||
			this.#paused ||
			(this.role() !== 'standalone' && this.role() !== 'leader')
		) {
			return;
		}
		const generation = ++this.#sessionGen;
		const active = () => generation === this.#sessionGen && !this.#disposed && !this.#paused;
		try {
			this.#connection = this.#transport.connectStream(
				{
					t: 'hello',
					v: PROTOCOL_VERSION,
					clientId: this.#namespace,
					term: this.#term,
					contractVersion: this.#version,
					sessionGen: generation
				},
				{
					onLine: (line) =>
						queueMicrotask(() => {
							if (active()) {
								this.#route(line);
							}
						}),
					onOpen: () => {},
					onClose: (reason) =>
						queueMicrotask(() => {
							if (active()) {
								this.#lost(syncError('Transport', reason));
							}
						})
				}
			);
		} catch (cause) {
			this.#lost(cause);
		}
	}

	#disconnect(): void {
		this.#sessionGen++;
		this.#connected = false;
		this.#session = '';
		this.#outbox = [];
		this.#outboxConnection = undefined;
		this.#sessionLifetime.abort();
		clearTimeout(this.#timer);
		const connection = this.#connection;
		this.#connection = undefined;
		connection?.close();
		this.#kernel.disconnected();
		this.#remote.close('Sync connection changed.');
		this.#subscriptions.clear();
		this.#publishedOwners.clear();
		this.#relayedReads.clear();
	}

	#lost(cause: unknown): void {
		this.report(cause);
		this.#disconnect();
		const base = this.#options.reconnectBaseMs ?? 250;
		const max = this.#options.reconnectMaxMs ?? 10000;
		const delay = Math.min(max, base * 2 ** Math.min(this.#failures++, 30));
		this.#timer = setTimeout(() => {
			this.#reconnects++;
			this.#open();
		}, delay);
	}

	#route(line: string): void {
		const leader = this.#leader;
		if (!leader) {
			this.#receive(line);
			return;
		}
		if (/^\s*\{\s*"t"\s*:\s*"(?:event|subResult|revoked|res)"/u.test(line)) {
			const decoded = decodeServerFrame(line);
			if (decoded.ok) {
				const frame = decoded.value;
				if (frame.t === 'subResult') {
					for (const { subId, gen, status } of frame.results) {
						const entry = this.#subscriptions.get(subId);
						if (entry?.spec.gen === gen) {
							entry.live = status !== 'denied';
						}
					}
					leader.routeServerLine(line, { tabs: ['*'] });
					return;
				} else if (frame.t === 'revoked') {
					const removed = this.#subscriptions.get(frame.subId);
					if (removed?.spec.gen === frame.gen) {
						this.#subscriptions.delete(frame.subId);
						if (removed.cacheKey) {
							this.#syncCacheOwners([removed.cacheKey]);
						}
					}
					leader.routeServerLine(line, { tabs: [tabOf(frame.subId)] });
					return;
				} else if (frame.t === 'res') {
					if (!frame.ok || frame.done !== false) {
						this.#relayedReads.delete(frame.reqId);
					}
					leader.routeServerLine(line, { tabs: [tabOf(frame.reqId)] });
					return;
				} else if (frame.t === 'event') {
					const tab = tabOf(frame.subId);
					const source = this.#subscriptions.get(frame.subId)?.spec;
					const eligible = new Set([tab]);
					if (source) {
						const identity = stableJson([source.feed, source.params]);
						for (const { live, spec } of this.#subscriptions.values()) {
							if (live && stableJson([spec.feed, spec.params]) === identity) {
								eligible.add(tabOf(spec.subId));
							}
						}
					}
					leader.routeServerLine(line, {
						tabs: [tab],
						eventId: frame.eventId,
						eventEligibleTabs: [...eligible]
					});
					return;
				}
			}
		}
		leader.routeServerLine(line);
	}

	#receive(line: string): void {
		this.#kernel.transaction(() => {
			try {
				const header = /^\s*\{\s*"t"\s*:\s*"([^"]+)"/u.exec(line)?.[1];
				if (
					header === 'welcome' ||
					(header === 'res' && this.#remote.size) ||
					(header === undefined && line.trimStart().startsWith('{'))
				) {
					const decoded = decodeServerFrame(line);
					if (!decoded.ok) {
						this.report(decoded.error);
						return;
					}
					const frame = decoded.value;
					if (frame.t === 'welcome') {
						if (frame.contractVersion !== this.#version) {
							this.#lost(syncError('Protocol', 'Server contract version mismatch.'));
							return;
						}
						const session = stableJson([frame.term, frame.sessionId, frame.sessionGen]);
						if (this.#session === session) {
							return;
						}
						this.#sessionLifetime.abort();
						this.#remote.close('Sync session changed.');
						this.#sessionLifetime = new AbortController();
						this.#session = session;
						this.#connected = true;
						this.#failures = 0;
						this.#kernel.handleFrame(frame);
						for (const listener of this.#readyListeners) {
							listener();
						}
					} else if (frame.t === 'res') {
						this.#remote.push(frame, byteLengthUtf8(line));
					} else if (this.#connected) {
						this.#kernel.handleFrame(frame);
					}
				} else if (this.#connected && header !== 'res') {
					this.#kernel.handleLine(line);
				}
			} catch (cause) {
				this.report(cause);
			} finally {
				this.drain();
			}
		});
	}

	#send(frame: ClientWireFrame): void {
		if (this.#leader && relayable(frame)) {
			this.#leader.send(frame);
		} else {
			this.#physicalSend(frame);
		}
	}

	#specCacheKey(spec: SubAddSpec): string | undefined {
		const feed = this.#kernel.contract.feedByName.get(spec.feed)?.feed;
		if (!feed || feed._kind === 'events') {
			return undefined;
		}
		const scopeKey = `${spec.feed}\0${stableJson(spec.params)}`;
		const queryKey = stableJson([spec.query ?? null, spec.window?.limit ?? null, spec.window?.after ?? null]);
		return stableJson([this.#principal, scopeKey, queryKey]);
	}

	#syncCacheOwners(keys: Iterable<string>): void {
		if (!this.#leader) {
			return;
		}
		for (const key of new Set(keys)) {
			let nextOwner: string | undefined;
			for (const { spec, cacheKey } of this.#subscriptions.values()) {
				if (cacheKey !== key) {
					continue;
				}
				const tab = tabOf(spec.subId);
				if (tab === this.#tabId) {
					nextOwner = this.#tabId;
					break;
				}
				if (nextOwner === undefined || tab < nextOwner) {
					nextOwner = tab;
				}
			}
			if (this.#publishedOwners.get(key) !== nextOwner) {
				if (nextOwner === undefined) {
					this.#publishedOwners.delete(key);
				} else {
					this.#publishedOwners.set(key, nextOwner);
				}
				this.#leader.publishCacheOwner(key, nextOwner);
			}
		}
	}

	#isCacheOwner(key: string): boolean {
		const role = this.role();
		return role === 'leader' || role === 'standalone' || this.#ownedCacheKeys.has(key);
	}

	#physicalSend(frame: ClientWireFrame): void {
		const connection = this.#connection;
		if (!connection || (this.#transport.kind === 'httpSse' && (frame.t === 'pong' || frame.t === 'ping'))) {
			return;
		}
		if (this.#leader && frame.t === 'req') {
			if (frame.op === 'cancel') {
				this.#relayedReads.delete(frame.targetReqId);
			} else if (frame.op !== 'action' && tabOf(frame.reqId) !== this.#tabId) {
				this.#relayedReads.add(frame.reqId);
			}
		}
		if (this.#leader && frame.t === 'sub') {
			const affected: string[] = [];
			for (const { subId, gen } of frame.remove ?? []) {
				const existing = this.#subscriptions.get(subId);
				if (existing?.spec.gen === gen) {
					this.#subscriptions.delete(subId);
					if (existing.cacheKey) {
						affected.push(existing.cacheKey);
					}
				}
			}
			for (const spec of frame.add ?? []) {
				const existing = this.#subscriptions.get(spec.subId);
				if (existing?.cacheKey) {
					affected.push(existing.cacheKey);
				}
				const cacheKey = this.#specCacheKey(spec);
				this.#subscriptions.set(spec.subId, { spec, cacheKey, live: false });
				if (cacheKey) {
					affected.push(cacheKey);
				}
			}
			if (affected.length) {
				this.#syncCacheOwners(affected);
			}
		}
		if (this.#outboxConnection !== connection) {
			this.#outbox = [];
			this.#outboxConnection = connection;
		}
		if (this.#outbox.push(frame) === 1) {
			queueMicrotask(() => this.#flushOutbox());
		}
	}

	#flushOutbox(): void {
		const connection = this.#outboxConnection;
		const frames = this.#outbox;
		this.#outbox = [];
		this.#outboxConnection = undefined;
		if (!frames.length || !connection || connection !== this.#connection) {
			return;
		}
		const chunks = chunkControlFrames(frames, this.#kernel.maxFrameBytes, (subId) => {
			const error = syncError('Protocol', 'Control frame exceeds its byte limit.');
			this.report(error);
			if (subId) {
				const window = this.#kernel.replica.windowsBySubId.get(subId);
				if (window) {
					this.#kernel.setWindowError(window, error);
				}
			}
		});
		for (const chunk of chunks) {
			connection
				.sendControl(chunk)
				.then((results) => {
					if (connection === this.#connection) {
						for (const result of results) {
							this.#route(encodeWireFrame(result));
						}
					}
				})
				.catch((cause) => {
					if (connection === this.#connection) {
						this.#lost(cause);
					}
				});
		}
	}

	#relayRequest(req: Request | SnapshotReqFrame, signal?: AbortSignal): Promise<ResFrame> | undefined {
		if (signal?.aborted) {
			throw syncError('Cancelled', 'Sync request cancelled.');
		}
		if (this.#transport.kind === 'ws' && this.role() === 'follower') {
			if (!this.#connected) {
				throw syncError('Transport', 'Sync leader is not connected.');
			}
			return this.#remote.request(req, (frame) => this.#send(frame), signal);
		}
		return undefined;
	}

	async #request(req: Request, signal?: AbortSignal): Promise<ResFrame> {
		return (
			this.#relayRequest(req, signal) ??
			(req.op === 'jobStatus' ? this.#transport.jobStatus(req, signal) : this.#transport.action(req))
		);
	}

	async #dispatchAction(frame: ActionReqFrame): Promise<void> {
		const lifetime = this.#sessionLifetime.signal;
		let delay = 100;
		while (!lifetime.aborted && this.#actions.has(frame.mutationId)) {
			let response: ResFrame | undefined;
			try {
				response = await this.#request(frame, lifetime);
			} catch (cause) {
				if (lifetime.aborted) {
					return;
				}
				if (this.role() !== 'follower' || this.#transport.kind !== 'ws') {
					this.#lost(cause);
					return;
				}
				this.report(cause);
			}
			if (lifetime.aborted) {
				return;
			}
			if (
				response &&
				(response.ok ||
					response.error._tag !== 'Unavailable' ||
					response.error.message !== 'Mutation is still in flight')
			) {
				this.#kernel.transaction(() => {
					try {
						this.#kernel.onReceipt(frame.mutationId, response);
					} finally {
						this.drain();
					}
				});
				return;
			}
			await new Promise<void>((resolve) => {
				const wake = () => {
					clearTimeout(timer);
					lifetime.removeEventListener('abort', wake);
					resolve();
				};
				const timer = setTimeout(wake, delay);
				lifetime.addEventListener('abort', wake, { once: true });
			});
			delay = Math.min(delay * 2, 2000);
		}
	}

	drain(): void {
		if (this.#draining) {
			return;
		}
		this.#draining = true;
		try {
			for (
				let commands = this.#kernel.drainCommands();
				commands.length;
				commands = this.#kernel.drainCommands()
			) {
				for (const command of commands) {
					switch (command.type) {
						case 'send': {
							const { frame } = command;
							if (frame.t === 'req' && frame.op === 'action') {
								this.#dispatchAction(frame).catch((cause) => this.report(cause));
							} else {
								this.#send(frame);
							}
							break;
						}
						case 'needSnapshot':
							this.#windows.get(command.subId)?.repair(command);
							break;
						case 'saveCache': {
							const key = this.#windows.get(command.subId)?.cacheKey;
							if (key) {
								this.#cacheSaves.schedule(key, command);
							}
							break;
						}
						case 'evictCache':
							this.#evictCache(command);
							break;
						case 'mutationReceipt':
							this.#actions.get(command.mutationId)?.resolve(command.response);
							break;
						case 'mutationFailed':
							this.#actions.get(command.mutationId)?.reject(command.error);
							break;
						case 'error':
							this.report(command.error);
							break;
					}
				}
			}
		} finally {
			this.#draining = false;
			if (this.#lensMutations.size) {
				for (const [id, { mutation, missing }] of this.#lensMutations) {
					if (
						mutation.state === 'failed' ||
						(mutation.state === 'settled' && !this.#awaitsLens(mutation, missing))
					) {
						this.#lensMutations.delete(id);
					}
				}
				this.#notifyLenses();
			}
		}
	}

	#evictCache(command: EvictCommand): void {
		const cache = this.#options.cache;
		if (!cache) {
			return;
		}
		const { scopeKey, retiredEpoch } = command;
		this.#cacheSaves.prepareEviction(scopeKey, command.accessGen, retiredEpoch);
		const keys = [...(this.#cacheKeys.get(scopeKey) ?? [])];
		const fence = { ...command, principalKey: this.#principal };
		this.#cacheWork
			.exclusive(async () => {
				const permits = new Map<string, CachePermit>();
				try {
					if (retiredEpoch === undefined && cache.revokeScope) {
						await cache.revokeScope(fence);
					} else {
						for (const key of keys) {
							if (retiredEpoch !== undefined && cache.fence) {
								await cache.fence(key, fence);
							} else {
								await cache.delete(key);
								if (retiredEpoch !== undefined && cache.readForOpen) {
									permits.set(key, (await cache.readForOpen(key, fence)).permit);
								}
							}
						}
					}
					if (retiredEpoch === undefined) {
						this.#evictionFailed.delete(scopeKey);
					}
				} catch (cause) {
					this.#evictionFailed.add(scopeKey);
					this.report(cause);
				} finally {
					if (permits.size) {
						for (const owner of this.#windows.values()) {
							const permit = owner.cacheKey && permits.get(owner.cacheKey);
							if (permit && owner.cachePermit && owner.cachePermit.scopeToken === permit.scopeToken) {
								owner.cachePermit = permit;
							}
						}
					}
				}
			})
			.catch((cause) => this.report(cause));
	}

	async openWindow(owner: ClientWindow, spec: OpenWindowSpec, events: boolean): Promise<WindowState | undefined> {
		const scopeKey = spec.scopeKey ?? `${spec.feedName}\0${stableJson(spec.params)}`;
		const queryKey = spec.queryKey ?? stableJson([spec.query ?? null, spec.limit ?? null, spec.after ?? null]);
		let record: CachedWindowRecord | undefined;
		const cache = this.#options.cache;
		if (!events && cache) {
			const key = stableJson([this.#principal, scopeKey, queryKey]);
			owner.cacheKey = key;
			const keys = this.#cacheKeys.get(scopeKey) ?? new Set<string>();
			keys.add(key);
			this.#cacheKeys.set(scopeKey, keys);
			const identity = { contractVersion: this.#version, principalKey: this.#principal, scopeKey };
			const read = async () =>
				(await cache.readForOpen?.(key, identity)) ?? { record: await cache.load(key), permit: undefined };
			const expected = { ...identity, feedName: spec.feedName, queryKey };
			const invalid = (cached?: CachedWindowRecord) => cached && cacheIdentityMismatch(cached, expected);
			try {
				while (!this.#disposed && !owner.disposed) {
					const barrier = this.#cacheWork.barrier;
					let loaded = await this.#cacheWork.read(key, read);
					if (
						barrier === this.#cacheWork.barrier &&
						!this.#evictionFailed.has(scopeKey) &&
						invalid(loaded.record)
					) {
						loaded = await this.#cacheWork.write(key, async () => {
							const current = await read();
							if (!invalid(current.record)) {
								return current;
							}
							await cache.delete(key);
							return read();
						});
					}
					// SAFETY: Do not install a record or permit read before a newly queued eviction.
					if (barrier === this.#cacheWork.barrier) {
						record =
							this.#evictionFailed.has(scopeKey) || invalid(loaded.record) ? undefined : loaded.record;
						owner.cachePermit = loaded.permit;
						break;
					}
				}
			} catch (cause) {
				this.report(cause);
			}
		}
		if (this.#disposed || owner.disposed) {
			return undefined;
		}
		const state = this.#kernel.openWindow({ ...spec, scopeKey, queryKey });
		this.#opening.delete(owner);
		this.#windows.set(state.subId, owner);
		this.#kernel.transaction(() => {
			if (record) {
				this.#kernel.hydrateFromCache(state.subId, record);
			}
			owner.install(state);
			if (!this.#disposed && !owner.disposed) {
				this.#kernel.registerWindow(state.subId);
				this.drain();
			}
		});
		return state;
	}

	trackOpening(owner: ClientWindow): void {
		if (this.#disposed) {
			owner.dispose();
			return;
		}
		this.#opening.add(owner);
		owner.onDispose(() => this.#opening.delete(owner));
	}

	closeWindow(state: WindowState): void {
		this.#cacheSaves.captureSub(state.subId);
		this.#windows.delete(state.subId);
		this.#kernel.transaction(() => {
			this.#kernel.closeWindow(state.subId);
			this.drain();
		});
	}

	async read(state: WindowState, params: JsonValue, attempt: WindowReadAttempt, signal: AbortSignal): Promise<void> {
		const { subId, query, limit, feedName } = state;
		const { gen, extend } = attempt;
		if (signal.aborted) {
			throw syncError('Cancelled', 'Snapshot cancelled.');
		}
		const request: SnapshotReqFrame & { readonly clientNamespace: string } = {
			t: 'req',
			op: extend ? 'extend' : 'snapshot',
			reqId: this.#kernel.nextRequestId(),
			feed: feedName,
			params,
			query,
			limit,
			after: extend ? state.next : state.after,
			subId,
			clientNamespace: this.#namespace,
			gen
		};
		let response: ResFrame;
		let validated = false;
		try {
			const relay = this.#relayRequest(request, signal);
			if (relay) {
				response = await relay;
			} else {
				const snapshot = snapshotMethod(this.#transport);
				validated = validatedSnapshots.has(snapshot);
				response = await (validated ? snapshot(request, signal) : this.#transport.snapshot(request, signal));
			}
		} catch (cause) {
			throw signal.aborted ? syncError('Cancelled', 'Snapshot cancelled.') : normalizeSyncError(cause);
		}
		const { repairGen } = attempt;
		if (signal.aborted || state.gen !== gen || state.repairGen !== repairGen) {
			throw syncError('Cancelled', 'Snapshot cancelled.');
		}
		const page = parseSnapshot(successful(response), validated);
		if (attempt.expectedEpoch !== undefined && page.epoch !== attempt.expectedEpoch) {
			throw syncError('Cancelled', 'Initial snapshot belongs to a different epoch.');
		}
		const applied = this.#kernel.transaction(() => {
			const ok = extend
				? this.#kernel.applyExtend(subId, gen, page)
				: this.#kernel.applySnapshot(subId, gen, page, repairGen, attempt.continuation);
			this.drain();
			return ok;
		});
		if (!applied) {
			throw syncError('Conflict', 'Snapshot no longer matches the open window.');
		}
	}

	codec<Schema extends object>(schema: Schema): RuntimeCodec<JsonValue, unknown> {
		let codec = this.#codecs.get(schema);
		if (!codec) {
			codec = this.#codecAdapter.compile(schema as EffectSchemaLike<unknown, JsonValue>);
			this.#codecs.set(schema, codec);
		}
		return codec;
	}

	scope<Params>(feed: AnyFeed, params: Params): ScopeSource {
		let scope: Awaitable<RuntimeScope> | undefined;
		return () => {
			if (!scope) {
				const encoded = this.codec(feed.params).encode(params);
				const bound = (value: JsonValue) => ({
					wire: wireValue(value),
					key: `${feed.name}\0${stableJson(value)}`
				});
				scope = encoded instanceof Promise ? encoded.then(bound) : bound(encoded);
			}
			return scope;
		};
	}

	config<Query>(feed: AnyFeed, query: Query): ReplicaFeedConfig | undefined {
		if (feed._kind !== 'collection') {
			return undefined;
		}
		const decode = (row: JsonValue) => syncValue(this.codec(feed.item).decode(row)) as never;
		let sort = this.#sorts.get(feed.name);
		if (feed.sort && !sort) {
			const feedSort = feed.sort;
			sort = (row) => feedSort(decode(row));
			this.#sorts.set(feed.name, sort);
		}
		return {
			sort,
			match: feed.match && ((_query, row) => feed.match!(query as never, decode(row)))
		};
	}

	async act<Params, Input>(
		feed: AnyCollectionContract | Extract<AnyFeed, { _kind: 'value' }>,
		action: RuntimeAction,
		name: string,
		scope: ScopeSource,
		params: Params,
		input: Input
	): Promise<unknown> {
		const bound = scope();
		const encoded = this.codec(action.input).encode(input);
		const [binding, wire] =
			bound instanceof Promise || encoded instanceof Promise
				? await Promise.all([bound, encoded])
				: [bound, encoded];
		if (this.#disposed) {
			throw syncError('Cancelled', 'Sync client disposed.');
		}
		const mutationId = crypto.randomUUID();
		const receipt = deferred<ResFrame>();
		const codec = this.codec(feed.item);
		const decode = (row: JsonValue | undefined) => (row === undefined ? undefined : syncValue(codec.decode(row)));
		this.#actions.set(mutationId, receipt);
		try {
			const missing = new Map<string, JsonObject>();
			const tracksLens = this.#pickSources.has(feed.name);
			this.#kernel.transaction(() => {
				const mutation = this.#kernel.enqueueMutation({
					feedName: feed.name,
					scopeKey: binding.key,
					actionName: name,
					params: binding.wire,
					input: wireValue(wire),
					mutationId,
					clientNamespace: this.#namespace,
					retry: action.retry,
					isValue: feed._kind === 'value',
					createdAt: Date.now(),
					conflictKeys: action.keys?.(params, input as never),
					keyFn: feed._kind === 'collection' ? (row) => feed.key(decode(row) as never) : undefined,
					applyFn:
						action.apply &&
						((tx, _input, ctx) => {
							missing.clear();
							const get = (id: string) => decode(tx.get(id));
							const put = <Item>(value: Item) => tx.put(wireValue(syncValue(codec.encode(value))));
							const patch = (id: string, fields: Partial<unknown>) => {
								const before = tx.get(id);
								const row = decode(before);
								if (before === undefined && tracksLens && isJsonObject(fields)) {
									missing.set(id, { ...missing.get(id), ...fields });
								} else if (isJsonObject(before) && row instanceof Object) {
									const patched = Object.assign(
										Object.create(Object.getPrototypeOf(row)) as Record<string, JsonValue>,
										row,
										fields
									);
									if (feed._kind === 'collection' && feed.key(patched as never) !== id) {
										throw syncError('Validation', 'Optimistic patch cannot change a row key.');
									}
									const after = wireValue(syncValue(codec.encode(patched)));
									if (
										!isJsonObject(after) ||
										Object.keys(before).some((key) => !Object.hasOwn(after, key))
									) {
										throw syncError(
											'Validation',
											'Optimistic patch must encode to an object without removing fields.'
										);
									}
									const patch = Object.fromEntries(
										Object.entries(after).filter(
											([key, value]) =>
												!Object.hasOwn(before, key) || !samePatchField(before[key]!, value)
										)
									);
									if (Object.keys(patch).length) {
										tx.patch(id, patch);
									}
								}
							};
							action.apply!(
								feed._kind === 'value'
									? {
											get: () => get(VALUE_KEY),
											put,
											patch: (fields: Partial<unknown>) => patch(VALUE_KEY, fields)
										}
									: { get, put, patch, remove: (id) => tx.remove(id) },
								input as never,
								ctx
							);
						})
				});
				if (tracksLens) {
					this.#lensMutations.set(mutationId, { mutation, missing });
				}
				this.drain();
			});
			const result = await receipt.promise;
			if (!result.ok) {
				if (action.error && result.actionError !== undefined) {
					const error = await this.codec(action.error).decode(result.actionError);
					throw this.#wrapDomainErrors ? new DecodedActionError(error) : error;
				}
				throw fromWireError(result.error);
			}
			if (!action.outcome) {
				return action.output && (await this.codec(action.output).decode(result.data));
			}
			if (!isJsonObject(result.data) || !isString(result.data.jobId) || result.data.output === undefined) {
				throw syncError('Protocol', 'Invalid durable action receipt.');
			}
			const { jobId, output } = result.data;
			const decoded = action.output && (await this.codec(action.output).decode(output));
			const schema = action.outcome;
			this.#ensureJobEvents();
			if (this.#wrapDomainErrors) {
				return { output: decoded, jobId };
			}
			const outcome = this.job(feed.name, name, schema, scope, jobId);
			outcome.catch(() => {});
			return { output: decoded, jobId, outcome };
		} finally {
			this.#actions.delete(mutationId);
			const pending = this.#lensMutations.get(mutationId);
			if (
				pending &&
				pending.mutation.state !== 'acked_waiting_coverage' &&
				!this.#awaitsLens(pending.mutation, pending.missing)
			) {
				this.#lensMutations.delete(mutationId);
				this.#notifyLenses();
			}
		}
	}

	#awaitsLens(mutation: PendingMutation, missing: ReadonlyMap<string, JsonObject>): boolean {
		return (
			missing.size > 0 &&
			mutation.ackAt !== undefined &&
			[...this.#windows.values()].some((window) => window.awaitsLens(mutation))
		);
	}

	get lensRevision(): number {
		return this.#lensRevision;
	}

	#notifyLenses(): void {
		this.#lensPatches.clear();
		this.#lensRevision++;
		this.#kernel.enqueueListeners(this.#lensListeners);
	}

	subscribeLens(listener: Listener): () => void {
		this.#lensListeners.add(listener);
		return () => this.#lensListeners.delete(listener);
	}

	projectLens(
		lens: AnyLensContract,
		sourceScope: string,
		key: string,
		row: JsonValue | undefined,
		window: WindowState
	): JsonValue | undefined {
		const prefix = sourceScope.indexOf('\0');
		if (!this.#lensMutations.size || !lens.pick || prefix < 0) {
			return row;
		}
		const scope = sourceScope.slice(prefix + 1);
		const identity = stableJson([lens.name, scope]);
		let patches = this.#lensPatches.get(identity);
		if (!patches) {
			const groups = new Map<string, RecordedPatchOp[]>();
			for (const op of this.#kernel.ledger.projectPickLens(scope, lens.pick)) {
				const group = groups.get(op.key) ?? [];
				group.push(op);
				groups.set(op.key, group);
			}
			patches = groups;
			this.#lensPatches.set(identity, patches);
		}
		for (const op of patches.get(key) ?? []) {
			if (op.kind === 'put') {
				row = op.row;
			} else if (op.kind === 'remove') {
				row = undefined;
			} else if (isJsonObject(row)) {
				row = { ...row, ...op.fields };
			}
		}
		for (const { mutation, missing } of this.#lensMutations.values()) {
			if (mutation.scopeKey === scope && mutation.state !== 'failed' && !coversMutation(window, mutation)) {
				const fields = missing.get(key);
				if (fields && isJsonObject(row)) {
					const selected = Object.fromEntries(
						lens.pick.flatMap((field) => {
							const name = String(field);
							return Object.hasOwn(fields, name) ? [[name, fields[name]!]] : [];
						})
					);
					if (Object.keys(selected).length) {
						row = { ...row, ...selected };
					}
				}
			}
		}
		return row;
	}

	readonly actorOn = (
		listener: (payload: JsonValue, event: EventFrame) => void,
		options?: EventOptions
	): EventsHandle => this.events({ feedName: ACTOR_FEED_NAME, params: null, tabs: options?.tabs }, listener);

	events(spec: Awaitable<OpenWindowSpec>, listener: (payload: JsonValue, event: EventFrame) => void): ClientWindow {
		const window = new ClientWindow(this, spec, true);
		window.subscribe((state) => this.#kernel.subscribeEvents(state.subId, listener));
		return window;
	}

	async job<Schema extends object>(
		feed: string,
		action: string,
		schema: Schema,
		scope: ScopeSource,
		jobId: string,
		signal?: AbortSignal
	): Promise<unknown> {
		const lifetime = this.#readLifetime.signal;
		const active = signal ? AbortSignal.any([lifetime, signal]) : lifetime;
		const { wire: params } = await scope();
		if (active.aborted) {
			throw syncError('Cancelled', 'Job wait cancelled.');
		}
		const key = stableJson([feed, action, params, jobId]);
		let task = this.#jobs.get(key);
		if (!task || task.controller.signal.aborted) {
			const next = new Task((pollSignal) =>
				this.#pollJob(feed, action, schema, params, jobId, pollSignal).finally(() => {
					if (this.#jobs.get(key) === next) {
						this.#jobs.delete(key);
					}
				})
			);
			this.#jobs.set(key, next);
			task = next;
		}
		return task.join(active);
	}

	#ensureJobEvents(): void {
		if (!this.#actorStarted) {
			this.#actorStarted = true;
			this.actorOn(
				(payload) => {
					if (isJsonObject(payload) && isString(payload.jobId)) {
						for (const listener of this.#actorListeners.get(payload.jobId) ?? []) {
							listener();
						}
					}
				},
				{ tabs: 'all' }
			);
		}
	}

	async #pollJob<Schema extends object>(
		feed: string,
		action: string,
		schema: Schema,
		params: JsonValue,
		jobId: string,
		signal: AbortSignal
	): Promise<unknown> {
		this.#ensureJobEvents();
		for (;;) {
			if (signal.aborted) {
				throw syncError('Cancelled', 'Sync client disposed.');
			}
			let frame: ResFrame | undefined;
			try {
				frame = await this.#request(
					{ t: 'req', op: 'jobStatus', reqId: this.#kernel.nextRequestId(), feed, action, params, jobId },
					signal
				);
			} catch (cause) {
				if (!normalizeSyncError(cause).retryable) {
					throw cause;
				}
			}
			if (frame) {
				const { data } = successful(frame);
				if (isJsonObject(data)) {
					if (data.status === 'done' && data.outcome !== undefined) {
						return this.codec(schema).decode(data.outcome);
					}
					if (data.status === 'failed' && isSyncWireError(data.error)) {
						throw fromWireError(data.error);
					}
					if (data.status !== 'pending') {
						throw syncError('Protocol', 'Invalid durable job status.');
					}
				} else {
					throw syncError('Protocol', 'Invalid durable job status.');
				}
			}
			await new Promise<void>((resolve) => {
				const listeners = this.#actorListeners.get(jobId) ?? new Set<Listener>();
				const wake = () => {
					clearTimeout(timer);
					signal.removeEventListener('abort', wake);
					this.#readyListeners.delete(wake);
					listeners.delete(wake);
					if (!listeners.size) {
						this.#actorListeners.delete(jobId);
					}
					resolve();
				};
				const timer = setTimeout(wake, this.#options.jobPollIntervalMs ?? 1000);
				listeners.add(wake);
				this.#actorListeners.set(jobId, listeners);
				this.#readyListeners.add(wake);
				signal.addEventListener('abort', wake, { once: true });
				if (signal.aborted) {
					wake();
				}
			});
		}
	}
}

function coversMutation(window: WindowState, mutation: PendingMutation): boolean {
	return (
		mutation.ackAt !== undefined &&
		(mutation.ackEpoch === undefined || mutation.ackEpoch === window.epoch) &&
		window.at >= mutation.ackAt
	);
}

interface WindowReadAttempt {
	readonly gen: number;
	repairGen: number;
	readonly extend: boolean;
	continuation: SnapshotContinuation;
	expectedEpoch?: string;
}

interface WindowRead {
	readonly task: Task<void>;
	readonly attempt: WindowReadAttempt;
}

class ClientWindow implements EventsHandle {
	readonly #ready: Promise<WindowState | undefined>;
	readonly #subscriptions = new Set<{
		readonly bind: (state: WindowState) => () => void;
		readonly initial?: Listener;
		readonly visibility?: Listener;
		remove?: () => void;
	}>();
	readonly #client: Client;
	readonly #viewListeners = new Set<Listener>();
	readonly #cleanup = new Set<Listener>();
	readonly #lens?: AnyLensContract;
	#state?: WindowState;
	#openError?: SyncError;
	#params: JsonValue = null;
	#pending?: WindowRead;
	#repairTimer?: ReturnType<typeof setTimeout>;
	#repairDelay = 250;
	#disposed = false;
	cacheKey?: string;
	cachePermit?: CachePermit;

	constructor(client: Client, spec: Awaitable<OpenWindowSpec>, events = false, lens?: AnyLensContract) {
		this.#client = client;
		this.#lens = lens;
		handleClients.set(this.dispose, client);
		this.#ready = Promise.resolve(spec)
			.then((resolved) => {
				this.#params = resolved.params;
				return client.openWindow(this, resolved, events);
			})
			.catch((cause) => {
				const error = normalizeSyncError(cause);
				client.report(error);
				if (!this.#disposed && error._tag !== 'Cancelled') {
					this.#openError = error;
					this.#client.kernel.enqueueListeners(this.#viewListeners);
				}
				throw error;
			});
		this.#ready.catch(() => {});
		client.trackOpening(this);
	}

	get disposed(): boolean {
		return this.#disposed;
	}

	install(state: WindowState): void {
		this.#state = state;
		let visible = this.#hasData();
		this.onDispose(
			this.#client.kernel.subscribeWindowIds(state.subId, () => {
				if (state.status === 'revoked') {
					this.#pending?.task.controller.abort();
					clearTimeout(this.#repairTimer);
				}
				const next = this.#hasData();
				if (next !== visible) {
					visible = next;
					this.#notifyVisibility();
				}
				this.#notifyView();
			})
		);
		const notify: Listener[] = [];
		for (const sub of this.#subscriptions) {
			sub.remove = sub.bind(state);
			if (sub.initial) {
				notify.push(sub.initial);
			}
		}
		for (const listener of this.#viewListeners) {
			notify.push(listener);
		}
		this.#client.kernel.enqueueListeners(notify);
	}

	subscribe(bind: (state: WindowState) => () => void, initial?: Listener, visibility?: Listener): () => void {
		if (this.#disposed) {
			return () => {};
		}
		const sub = { bind, initial, visibility, remove: this.#state && bind(this.#state) };
		this.#subscriptions.add(sub);
		return () => {
			sub.remove?.();
			this.#subscriptions.delete(sub);
		};
	}

	onDispose(cleanup: Listener): void {
		this.#cleanup.add(cleanup);
	}

	readonly dispose = () => {
		if (this.#disposed) {
			return;
		}
		this.#disposed = true;
		const notify: Listener[] = [];
		for (const { visibility } of this.#subscriptions) {
			if (visibility) {
				notify.push(visibility);
			}
		}
		for (const listener of this.#viewListeners) {
			notify.push(listener);
		}
		this.#client.kernel.enqueueListeners(notify);
		for (const cleanup of this.#cleanup) {
			cleanup();
		}
		this.#cleanup.clear();
		clearTimeout(this.#repairTimer);
		this.#pending?.task.controller.abort();
		for (const sub of this.#subscriptions) {
			sub.remove?.();
		}
		this.#subscriptions.clear();
		this.#viewListeners.clear();
		if (this.#state) {
			this.#client.closeWindow(this.#state);
		}
		this.#state = undefined;
	};

	readonly [Symbol.dispose] = this.dispose;
	get #view() {
		return !this.#disposed && this.#state ? this.#client.kernel.windowView(this.#state.subId) : undefined;
	}

	readonly status = (): WindowStatus =>
		this.#disposed || this.#openError ? 'idle' : (this.#view?.status ?? 'loading');
	readonly dataState = (): WindowDataState => this.#view?.dataState ?? 'none';
	readonly error = (): SyncError | undefined => (this.#disposed ? undefined : (this.#view?.error ?? this.#openError));
	readonly hasMore = () => this.#view?.hasMore ?? false;
	readonly ids = () => this.#view?.ids ?? [];
	readonly extend: ReadEffect = (signal) => this.#read(true, signal);
	readonly refresh: ReadEffect = (signal) => this.#read(false, signal);

	#hasData(): boolean {
		return !this.#disposed && this.#state !== undefined && this.#state.dataState !== 'none';
	}

	#notifyVisibility(): void {
		for (const { visibility } of this.#subscriptions) {
			if (visibility) {
				this.#notify(visibility);
			}
		}
	}

	#notifyView(): void {
		for (const listener of this.#viewListeners) {
			this.#notify(listener);
		}
	}

	#notify(listener: Listener): void {
		try {
			listener();
		} catch (cause) {
			this.#client.report(cause);
		}
	}

	readonly subscribeIds: Subscribe = (listener) => {
		if (this.#disposed) {
			return () => {};
		}
		this.#viewListeners.add(listener);
		return () => this.#viewListeners.delete(listener);
	};

	readonly subscribeRow = (id: string, listener: Listener) =>
		this.subscribe(
			(state) => this.#client.kernel.subscribeRow(state.scopeKey, id, () => this.#notify(listener)),
			() => {
				if (this.row(id) !== undefined) {
					listener();
				}
			},
			listener
		);

	readonly subscribeAttached = (kind: string, id: string, listener: Listener) =>
		this.subscribe(
			(state) => this.#client.kernel.subscribeAttached(state.scopeKey, kind, id, () => this.#notify(listener)),
			() => {
				if (this.attached(kind, id) !== undefined) {
					listener();
				}
			},
			listener
		);

	awaitsLens(mutation: PendingMutation): boolean {
		return (
			this.#lens?.from.name === mutation.feedName &&
			this.#state?.status === 'live' &&
			(this.#state.epoch === mutation.ackEpoch || mutation.ackEpoch === undefined) &&
			!coversMutation(this.#state, mutation)
		);
	}

	revision(id: string): number {
		const state = this.#state;
		return state && this.#hasData()
			? (this.#client.kernel.replica.replicas.get(state.scopeKey)?.rowRevisions.get(id) ?? 0)
			: 0;
	}

	row(id: string, lens?: AnyLensContract): JsonValue | undefined {
		const state = this.#state;
		if (!state || !this.#hasData()) {
			return undefined;
		}
		const replica = this.#client.kernel.replica;
		const row = replica.readRow(state.scopeKey, id);
		if (!lens?.pick) {
			return row;
		}
		const scope = replica.replicas.get(state.scopeKey);
		const record = scope && authoritativeRow(scope, id);
		const source = record?.sourceScope;
		if (!source) {
			return row;
		}
		let key = id;
		if (!lens.globallyUniqueKeys) {
			const parsed: JsonValue = JSON.parse(id);
			if (!Array.isArray(parsed) || parsed[0] !== source || !isString(parsed[1])) {
				return row;
			}
			key = parsed[1];
		}
		return this.#client.projectLens(lens, source, key, row, state);
	}

	attached(kind: string, id: string): JsonValue | undefined {
		const state = this.#state;
		return state && this.#hasData()
			? this.#client.kernel.replica.readAttached(state.scopeKey, kind, id)
			: undefined;
	}

	meta(): JsonValue | undefined {
		return this.#view?.meta;
	}

	repair(command: RepairCommand): void {
		const { gen, repairGen } = command;
		const state = this.#state;
		const active = () => !this.#disposed && state?.gen === gen && state.repairGen === repairGen && state.debt;
		if (!state || !active()) {
			return;
		}
		clearTimeout(this.#repairTimer);
		this.#readWindow(state, false, undefined, command)
			.then(() => {
				this.#repairDelay = 250;
			})
			.catch((cause) => {
				if (active()) {
					this.#client.report(cause);
					clearTimeout(this.#repairTimer);
					this.#repairTimer = setTimeout(
						() => this.repair({ ...command, adoptInitial: undefined }),
						this.#repairDelay
					);
					this.#repairDelay = Math.min(10000, this.#repairDelay * 2);
				}
			});
	}

	async #read(extend: boolean, signal?: AbortSignal): Promise<void> {
		const state = await this.#ready;
		if (!state || this.#disposed || signal?.aborted) {
			throw syncError('Cancelled', 'Window read cancelled.');
		}
		if (state.status === 'revoked') {
			throw state.error ?? syncError('Revoked', 'Window access revoked.');
		}
		if (!extend || this.hasMore()) {
			await this.#readWindow(state, extend, signal);
		}
	}

	#readWindow(state: WindowState, extend: boolean, signal?: AbortSignal, repair?: RepairCommand): Promise<void> {
		const pending = this.#pending;
		const { gen, repairGen } = state;
		if (pending && !pending.task.controller.signal.aborted && (extend || !pending.attempt.extend)) {
			const attempt = pending.attempt;
			if (attempt.gen === gen) {
				if (repair?.adoptInitial && attempt.repairGen === 0) {
					attempt.repairGen = repairGen;
					attempt.expectedEpoch = repair.expectedEpoch;
					attempt.continuation = { kind: 'register' };
				}
				if (attempt.repairGen === repairGen) {
					return pending.task.join(signal);
				}
			}
		}
		pending?.task.controller.abort();
		const attempt: WindowReadAttempt = {
			gen,
			repairGen,
			extend,
			continuation: repair?.continuation ?? { kind: 'register' }
		};
		const task: Task<void> = new Task(async (active) => {
			await Promise.resolve();
			try {
				await this.#client.read(state, this.#params, attempt, active);
			} catch (cause) {
				const error = normalizeSyncError(cause);
				if (
					!active.aborted &&
					state.gen === gen &&
					state.repairGen === attempt.repairGen &&
					error._tag !== 'Cancelled'
				) {
					this.#client.kernel.setWindowError(state, error);
				}
				throw error;
			} finally {
				if (this.#pending?.task === task) {
					this.#pending = undefined;
				}
			}
		});
		this.#pending = { task, attempt };
		return task.join(signal);
	}
}

function reader<Schema extends object>(
	client: Client,
	schema: Schema | undefined,
	read: () => JsonValue | undefined,
	subscribe: Subscribe,
	revision?: () => number | string,
	equal = Object.is
) {
	const listeners = new Set<Listener>();
	let previous: JsonValue | undefined;
	let decoded: unknown;
	let unsubscribe: (() => void) | undefined;
	let lastRevision: number | string | undefined;
	const get = () => {
		const currentRevision = revision?.();
		if (currentRevision !== undefined && currentRevision === lastRevision) {
			return decoded;
		}
		lastRevision = currentRevision;
		const next = read();
		if (!equal(next, previous)) {
			previous = next;
			if (next === undefined || schema === undefined) {
				decoded = next;
			} else {
				try {
					const value = client.codec(schema).decode(next);
					if (value instanceof Promise) {
						decoded = undefined;
						value
							.then((result) => {
								if (previous === next) {
									decoded = result;
									for (const listener of listeners) {
										listener();
									}
								}
							})
							.catch((cause) => client.report(cause));
					} else {
						decoded = value;
					}
				} catch (cause) {
					decoded = undefined;
					client.report(cause);
				}
			}
		}
		return decoded;
	};
	return {
		get,
		get observed() {
			return listeners.size > 0;
		},
		subscribe(listener: Listener, changedOnly = false) {
			listeners.add(listener);
			unsubscribe ??= subscribe(() => {
				const before = decoded;
				if (!Object.is(before, get()) || !changedOnly) {
					for (const notify of listeners) {
						notify();
					}
				}
			});
			return () => {
				listeners.delete(listener);
				if (!listeners.size) {
					unsubscribe?.();
					unsubscribe = undefined;
				}
			};
		}
	};
}

function own<T>(map: Readonly<Record<string, T>> | undefined, key: string): T | undefined {
	return map && Object.hasOwn(map, key) ? map[key] : undefined;
}

function windowHandle(
	client: Client,
	window: ClientWindow,
	feed: AnyCollectionContract | Extract<AnyFeed, { _kind: 'lens' }>
) {
	const readers = new Map<string, ReturnType<typeof reader>>();
	const pickLens = feed._kind === 'lens' && feed.pick ? feed : undefined;
	const get = (key: string, make: () => ReturnType<typeof reader>) => {
		const entry = readers.get(key) ?? make();
		readers.set(key, entry);
		return entry;
	};
	const subscribe = (key: string, entry: ReturnType<typeof reader>, listener: Listener) => {
		const stop = entry.subscribe(listener, true);
		return () => {
			stop();
			if (!entry.observed) {
				readers.delete(key);
			}
		};
	};
	const rowKey = (id: string) => stableJson([id]);
	const row = (id: string) =>
		get(rowKey(id), () =>
			reader(
				client,
				feed.item,
				() => window.row(id, pickLens),
				(listener) => {
					const stopRow = window.subscribeRow(id, listener);
					const stopLens = pickLens && window.subscribe(() => client.subscribeLens(listener));
					return () => {
						stopRow();
						stopLens?.();
					};
				},
				pickLens ? () => `${window.revision(id)}:${client.lensRevision}` : () => window.revision(id),
				pickLens
					? (left: JsonValue | undefined, right: JsonValue | undefined) =>
							left === right ||
							(left !== undefined && right !== undefined && stableJson(left) === stableJson(right))
					: undefined
			)
		);
	const stopPrune = window.subscribeIds(() => {
		for (const [key, entry] of readers) {
			if (!entry.observed && entry.get() === undefined) {
				readers.delete(key);
			}
		}
	});
	window.onDispose(() => {
		stopPrune();
		readers.clear();
	});
	const base = {
		...disposable(window.dispose),
		ids: window.ids,
		row: (id: string) => {
			const entry = row(id);
			const value = entry.get();
			if (value === undefined && !entry.observed && !window.revision(id)) {
				readers.delete(rowKey(id));
			}
			return value;
		},
		status: window.status,
		dataState: window.dataState,
		error: window.error,
		hasMore: window.hasMore,
		extend: window.extend,
		refresh: window.refresh,
		subscribeIds: window.subscribeIds,
		subscribeRow: (id: string, listener: Listener) => subscribe(rowKey(id), row(id), listener)
	};
	if (feed._kind === 'lens') {
		return base;
	}
	const meta = reader(client, feed.meta, () => window.meta(), window.subscribeIds);
	const attachedKey = (kind: string, id: string) => stableJson([kind, id]);
	const attached = (kind: string, id: string) =>
		get(attachedKey(kind, id), () =>
			reader(
				client,
				own(feed.attached, kind)?.item,
				() => window.attached(kind, id),
				(listener) => window.subscribeAttached(kind, id, listener)
			)
		);
	return {
		...base,
		meta: meta.get,
		attached: (kind: string, id: string) => {
			const entry = attached(kind, id);
			const value = entry.get();
			if (value === undefined && !entry.observed && window.attached(kind, id) === undefined) {
				readers.delete(attachedKey(kind, id));
			}
			return value;
		},
		subscribeAttached: (kind: string, id: string, listener: Listener) =>
			subscribe(attachedKey(kind, id), attached(kind, id), listener)
	};
}

function bindFeed<Params>(client: Client, feed: AnyFeed, params: Params) {
	const scope = client.scope(feed, params);
	const spec = async <Query>(
		query?: Query,
		options?: WindowOptions,
		tabs?: EventOptions['tabs']
	): Promise<OpenWindowSpec> => {
		const binding = await scope();
		return {
			feedName: feed.name,
			params: binding.wire,
			scopeKey: binding.key,
			limit: options?.limit,
			after: options?.after,
			query:
				feed._kind === 'collection' && feed.query !== undefined
					? wireValue(await client.codec(feed.query).encode(query))
					: undefined,
			config: client.config(feed, query),
			tabs
		};
	};
	if (feed._kind === 'events') {
		return {
			on(listener: (payload: never, event: EventFrame) => void, options?: EventOptions) {
				const handle = client.events(spec(undefined, undefined, options?.tabs), (payload, event) => {
					const decoded = client.codec(feed.event).decode(payload);
					if (decoded instanceof Promise) {
						decoded
							.then((value) => {
								if (!handle.disposed) {
									listener(value as never, event);
								}
							})
							.catch((cause) => client.report(cause));
					} else {
						listener(decoded as never, event);
					}
				});
				return handle;
			}
		};
	}
	if (feed._kind === 'lens') {
		return {
			window: (options?: WindowOptions) =>
				windowHandle(client, new ClientWindow(client, spec(undefined, options), false, feed), feed)
		};
	}
	const actions: RuntimeActions = Object.create(null);
	const jobs: Record<string, (jobId: string, signal?: AbortSignal) => Promise<unknown>> = Object.create(null);
	for (const [name, erased] of Object.entries(feed.actions)) {
		const action = erased as RuntimeAction;
		actions[name] = (input) => client.act(feed, action, name, scope, params, input);
		if (action.outcome) {
			const schema = action.outcome;
			jobs[name] = (jobId, signal) => client.job(feed.name, name, schema, scope, jobId, signal);
		}
	}
	const methods = Object.keys(jobs).length ? { act: actions, job: jobs } : { act: actions };
	if (feed._kind === 'value') {
		return {
			...methods,
			open() {
				const window = new ClientWindow(client, spec());
				const value = reader(
					client,
					feed.item,
					() => window.row(VALUE_KEY),
					(listener) => window.subscribeRow(VALUE_KEY, listener)
				);
				return {
					...disposable(window.dispose),
					value: value.get,
					status: window.status,
					dataState: window.dataState,
					error: window.error,
					refresh: window.refresh,
					subscribe(listener: Listener) {
						const stopValue = value.subscribe(listener);
						const stopView = window.subscribeIds(listener);
						return () => {
							stopValue();
							stopView();
						};
					}
				};
			}
		};
	}
	return {
		...methods,
		window: (...args: [query?: unknown, options?: WindowOptions]) => {
			const query = feed.query === undefined ? undefined : args[0];
			const options = feed.query === undefined ? (args[0] as WindowOptions | undefined) : args[1];
			return windowHandle(client, new ClientWindow(client, spec(query, options)), feed);
		}
	};
}

export function connect<Feeds extends FeedsMap>(
	contract: Contract<Feeds>,
	options: ConnectOptions,
	wrapDomainErrors = false
): ClientTree<Feeds, 'promise'> & { readonly $client: SyncClientControl } {
	if (Object.hasOwn(contract.feeds, '$client')) {
		throw syncError('Validation', 'The contract key "$client" is reserved.');
	}
	const client = new Client(contract, options, wrapDomainErrors);
	const feeds: FeedsMap = contract.feeds;
	const tree = Object.fromEntries(
		Object.entries(feeds).map(([key, feed]) => [key, <Params>(params: Params) => bindFeed(client, feed, params)])
	);
	return Object.assign(tree as ClientTree<Feeds, 'promise'>, {
		$client: {
			...disposable(client.dispose),
			role: client.role,
			term: client.term,
			notifyFocus: client.notifyFocus,
			isConnected: client.isConnected,
			abdicate: client.abdicate,
			reconnect: client.reconnect,
			stats: client.stats,
			actorOn: client.actorOn
		}
	});
}
