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
import type { CacheAdvanceResult, CachedWindowRecord, ClientCommand, OpenWindowSpec } from '../core/client-kernel.ts';
import { TransportLeader } from '../core/leader.ts';
import type { LeaderRole, LockAdapter } from '../core/leader.ts';
import { projectPickRow } from '../core/ledger.ts';
import type { PendingMutation } from '../core/ledger.ts';
import { authoritativeRow, VALUE_KEY } from '../core/replica.ts';
import type {
	ReplicaFeedConfig,
	RowRecord,
	ScopeReplica,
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
	CacheFreshnessTouch,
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

// EDGE_CASE: Trust the decoder by function identity, not a transport's advertised kind.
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
	readonly coveredLenses: Set<string>;
}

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
		// oxlint-disable-next-line code-rules/no-array-copy-chains -- PERF: a loop here makes V8 retain more compiled code, with no measured CPU or allocation gain.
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

function scopeKeyFor(feedName: string, params: JsonValue): string {
	return `${feedName}\0${stableJson(params)}`;
}

function queryKeyFor(query: JsonValue | undefined, limit: number | undefined, after: string | undefined): string {
	return stableJson([query ?? null, limit ?? null, after ?? null]);
}

function cacheKeyFor(principal: string, scopeKey: string, queryKey: string): string {
	return stableJson([principal, scopeKey, queryKey]);
}

function tabOf(subId: string): string {
	return subId.split('.', 1)[0]!;
}

function hasTab(members: ReadonlySet<string>, tab: string): boolean {
	for (const subId of members) {
		if (tabOf(subId) === tab) {
			return true;
		}
	}
	return false;
}

function lensSourceKey(lens: AnyLensContract, id: string, sourceScope: string): string | undefined {
	if (lens.globallyUniqueKeys) {
		return id;
	}
	const parsed: JsonValue = JSON.parse(id);
	return Array.isArray(parsed) && parsed[0] === sourceScope && isString(parsed[1]) ? parsed[1] : undefined;
}

function relayable(frame: ClientWireFrame): frame is Extract<ClientWireFrame, { t: 'req' | 'sub' | 'ack' | 'credit' }> {
	return frame.t === 'req' || frame.t === 'sub' || frame.t === 'ack' || frame.t === 'credit';
}

type CompoundKind = 'ack' | 'credit' | 'subAdd' | 'subRemove';

const ENVELOPE_BYTES: Readonly<Record<CompoundKind, number>> = {
	ack: byteLengthUtf8(encodeWireFrame({ t: 'ack', items: [] })),
	credit: byteLengthUtf8(encodeWireFrame({ t: 'credit', items: [] })),
	subAdd: byteLengthUtf8(encodeWireFrame({ t: 'sub', add: [] })),
	subRemove: byteLengthUtf8(encodeWireFrame({ t: 'sub', remove: [] }))
};

interface ControlBudgetCallbacks {
	readonly onOversizedSub: (spec: SubAddSpec) => void;
	readonly onOversizedFrame: (frame: ClientWireFrame) => void;
}

function bareSubAdd(spec: SubAddSpec): SubAddSpec | undefined {
	if (
		spec.at === undefined &&
		spec.epoch === undefined &&
		spec.attachedRefs === undefined &&
		spec.cutGrant === undefined
	) {
		return undefined;
	}
	const { at: _at, epoch: _epoch, attachedRefs: _attachedRefs, cutGrant: _cutGrant, ...bare } = spec;
	return bare;
}

function chunkControlFrames(
	frames: readonly ClientWireFrame[],
	maxBytes: number,
	arrayFramed: boolean,
	callbacks: ControlBudgetCallbacks
): readonly (readonly ClientWireFrame[])[] {
	const wrapperBytes = arrayFramed ? 2 : 0;
	const maxFrameBytes = maxBytes - wrapperBytes;
	const chunks: ClientWireFrame[][] = [];
	let currentChunk: ClientWireFrame[] = [];
	let chunkBytes = wrapperBytes;

	const emitFrame = (frame: ClientWireFrame, bytes: number) => {
		if (!arrayFramed) {
			currentChunk.push(frame);
			return;
		}
		const nextBytes = chunkBytes + bytes + Number(currentChunk.length > 0);
		if (currentChunk.length > 0 && nextBytes > maxBytes) {
			chunks.push(currentChunk);
			currentChunk = [frame];
			chunkBytes = wrapperBytes + bytes;
		} else {
			currentChunk.push(frame);
			chunkBytes = nextBytes;
		}
	};

	let flushActive: (() => void) | undefined;
	const seal = () => {
		flushActive?.();
		flushActive = undefined;
	};

	function makeBatcher<T>(
		kind: 'ack' | 'credit' | 'subRemove',
		buildFrame: (items: readonly T[]) => ClientWireFrame
	) {
		const envelope = ENVELOPE_BYTES[kind];
		let batch: { readonly items: T[]; bytes: number } | undefined;
		const flush = () => {
			if (batch) {
				emitFrame(buildFrame(batch.items), batch.bytes);
				batch = undefined;
			}
		};
		return (items: readonly T[]) => {
			for (const item of items) {
				const itemBytes = byteLengthUtf8(JSON.stringify(item));
				const singleBytes = envelope + itemBytes;
				if (singleBytes > maxFrameBytes) {
					callbacks.onOversizedFrame(buildFrame([item]));
					continue;
				}
				if (batch && batch.bytes + 1 + itemBytes <= maxFrameBytes) {
					batch.items.push(item);
					batch.bytes += 1 + itemBytes;
				} else {
					seal();
					batch = { items: [item], bytes: singleBytes };
					flushActive = flush;
				}
			}
		};
	}

	const appendAck = makeBatcher<AckItem>('ack', (items) => ({ t: 'ack', items }));
	const appendCredit = makeBatcher<CreditItem>('credit', (items) => ({ t: 'credit', items }));
	const appendSubRemove = makeBatcher<SubRemoveSpec>('subRemove', (remove) => ({ t: 'sub', remove }));

	let subAddBatch: { readonly items: SubAddSpec[]; bytes: number; readonly subIds: Set<string> } | undefined;
	const flushSubAdd = () => {
		if (subAddBatch) {
			emitFrame({ t: 'sub', add: subAddBatch.items }, subAddBatch.bytes);
			subAddBatch = undefined;
		}
	};
	const appendSubAdd = (items: readonly SubAddSpec[]) => {
		const envelope = ENVELOPE_BYTES.subAdd;
		for (const rawItem of items) {
			let item = rawItem;
			let itemBytes = byteLengthUtf8(JSON.stringify(item));
			if (envelope + itemBytes > maxFrameBytes) {
				const bare = bareSubAdd(item);
				const bareBytes = bare ? byteLengthUtf8(JSON.stringify(bare)) : Infinity;
				if (!bare || envelope + bareBytes > maxFrameBytes) {
					callbacks.onOversizedSub(rawItem);
					continue;
				}
				item = bare;
				itemBytes = bareBytes;
			}
			const singleBytes = envelope + itemBytes;
			if (
				subAddBatch &&
				!subAddBatch.subIds.has(item.subId) &&
				subAddBatch.bytes + 1 + itemBytes <= maxFrameBytes
			) {
				subAddBatch.items.push(item);
				subAddBatch.bytes += 1 + itemBytes;
				subAddBatch.subIds.add(item.subId);
			} else {
				seal();
				subAddBatch = { items: [item], bytes: singleBytes, subIds: new Set([item.subId]) };
				flushActive = flushSubAdd;
			}
		}
	};

	for (const frame of frames) {
		if (frame.t === 'ack') {
			appendAck(frame.items);
		} else if (frame.t === 'credit') {
			appendCredit(frame.items);
		} else if (frame.t === 'sub') {
			if (frame.remove?.length) {
				appendSubRemove(frame.remove);
			}
			if (frame.add?.length) {
				appendSubAdd(frame.add);
			}
		} else {
			seal();
			const bytes = byteLengthUtf8(encodeWireFrame(frame));
			if (bytes > maxFrameBytes) {
				callbacks.onOversizedFrame(frame);
				continue;
			}
			emitFrame(frame, bytes);
		}
	}
	seal();
	if (currentChunk.length > 0) {
		chunks.push(currentChunk);
	}
	return chunks;
}

function optionalJson(value: JsonValue | undefined): JsonValue {
	return value === undefined ? 0 : [1, value];
}

function compareStrings(left: string, right: string): number {
	return left < right ? -1 : left > right ? 1 : 0;
}

function cachedRowsJson(rows: Readonly<Record<string, CachedWindowRecord['rows'][string]>>): JsonValue {
	return Object.entries(rows)
		.sort(([left], [right]) => compareStrings(left, right))
		.map(([key, item]) => [
			key,
			item.row,
			item.rev,
			optionalJson(item.sortKey),
			optionalJson(item.sourceScope),
			optionalJson(item.textGenerations)
		]);
}

function recordFingerprint(record: CachedWindowRecord): string {
	const attached = record.attached
		? Object.entries(record.attached)
				.sort(([left], [right]) => compareStrings(left, right))
				.map(([kind, rows]) => [kind, cachedRowsJson(rows)])
		: 0;
	const json = stableJson([
		record.contractVersion,
		record.principalKey,
		record.feedName,
		record.scopeKey,
		record.queryKey,
		record.epoch,
		record.checkpoint,
		record.accessGen ?? 0,
		record.ids,
		cachedRowsJson(record.rows),
		[
			optionalJson(record.range.from),
			optionalJson(record.range.to),
			optionalJson(record.range.fromInclusive),
			optionalJson(record.range.toInclusive)
		],
		optionalJson(record.bound),
		record.next,
		optionalJson(record.meta),
		attached
	]);
	let hash = 0xcbf29ce484222325n;
	for (let i = 0; i < json.length; i++) {
		hash ^= BigInt(json.charCodeAt(i));
		hash = BigInt.asUintN(64, hash * 0x100000001b3n);
	}
	return `${record.epoch}\0${record.checkpoint}\0${record.accessGen ?? 0}\0${json.length}\0${hash.toString(36)}`;
}

let pendingFlush: Promise<void> | undefined;

function resetMessageFlush(): void {
	pendingFlush = undefined;
}

function flushMessages(): Promise<void> {
	const Channel = globalThis.MessageChannel;
	if (!Channel) {
		return Promise.resolve();
	}
	if (!pendingFlush) {
		const flush = new Promise<void>((resolve) => {
			const channel = new Channel();
			channel.port1.onmessage = () => {
				if (pendingFlush === flush) {
					pendingFlush = undefined;
				}
				channel.port1.close();
				channel.port2.close();
				resolve();
			};
			channel.port2.postMessage(undefined);
		});
		pendingFlush = flush;
	}
	return pendingFlush;
}

function safeRecordFingerprint(record: CachedWindowRecord, onError: (cause: unknown) => void): string | undefined {
	try {
		return recordFingerprint(record);
	} catch (cause) {
		onError(cause);
		return undefined;
	}
}

type SaveSource = 'delta' | 'open' | 'refresh';
type ScheduledSaveCommand = SaveCommand & { readonly source: SaveSource };

interface CachePosition {
	readonly accessGen: number;
	readonly epoch: string;
	readonly checkpoint: number;
	readonly savedAt: number;
	readonly rowCount: number;
}

function recordPosition(record: CachedWindowRecord): CachePosition {
	return {
		accessGen: record.accessGen ?? 0,
		epoch: record.epoch,
		checkpoint: record.checkpoint,
		savedAt: record.savedAt ?? 0,
		rowCount: record.ids.length
	};
}

// EDGE_CASE: > 0 keeps existing, < 0 lets incoming win, 0 if equal; at the same accessGen, a different epoch lets incoming win.
function compareCachePosition(existing: CachePosition, incoming: CachePosition): number {
	if (existing.accessGen !== incoming.accessGen) {
		return existing.accessGen - incoming.accessGen;
	}
	if (existing.epoch !== incoming.epoch) {
		return -1;
	}
	if (existing.savedAt !== incoming.savedAt) {
		return existing.savedAt - incoming.savedAt;
	}
	if (existing.checkpoint !== incoming.checkpoint) {
		return existing.checkpoint - incoming.checkpoint;
	}
	return existing.rowCount - incoming.rowCount;
}

function canAdvanceDelta(existingPos: CachePosition, incomingPos: CachePosition, source: SaveSource): boolean {
	return (
		source === 'delta' &&
		existingPos.accessGen === incomingPos.accessGen &&
		existingPos.epoch === incomingPos.epoch &&
		incomingPos.checkpoint > existingPos.checkpoint
	);
}

function shouldSkipPersist(
	existingPos: CachePosition,
	existingFp: string | undefined,
	incomingPos: CachePosition,
	incomingFp: string,
	allowSameContentAdvance: boolean
): boolean {
	const cmp = compareCachePosition(existingPos, incomingPos);
	if (cmp > 0) {
		return true;
	}
	if (existingFp === incomingFp) {
		return !allowSameContentAdvance || existingPos.savedAt >= incomingPos.savedAt;
	}
	return cmp >= 0;
}

type CacheRecordAdvancer = (base: CachedWindowRecord) => CacheAdvanceResult;

interface CapturedSave {
	readonly record: CachedWindowRecord;
	readonly permit?: CachePermit;
	readonly advance?: CacheRecordAdvancer;
}

interface PendingDelta {
	readonly command: ScheduledSaveCommand;
	readonly accessGen: number;
	readonly checkpoint: number;
	advance?: CacheRecordAdvancer;
}

interface ActiveCacheWrite {
	readonly command: ScheduledSaveCommand;
	position: CachePosition;
	phase: 'preparing' | 'committing';
	advance?: CacheRecordAdvancer;
	pendingDelta?: PendingDelta;
	teardownAnnounced?: boolean;
}

type QueuedCacheEntry = {
	readonly state: 'queued';
	readonly barrier: Promise<void>;
	command: ScheduledSaveCommand;
	capture?: CapturedSave;
	pendingDelta?: PendingDelta;
	teardownAnnounced?: boolean;
};

type CacheSaveEntry =
	| { readonly state: 'dirty'; command: ScheduledSaveCommand; pendingDelta?: PendingDelta }
	| {
			readonly state: 'scheduled';
			readonly timer: ReturnType<typeof setTimeout>;
			command: ScheduledSaveCommand;
			pendingDelta?: PendingDelta;
	  }
	| QueuedCacheEntry;

function positionCacheRecord(record: CachedWindowRecord, permit?: CachePermit): CachedWindowRecord {
	if (permit?.minimumAccessGen === undefined || (record.accessGen ?? 0) >= permit.minimumAccessGen) {
		return record;
	}
	return { ...record, accessGen: permit.minimumAccessGen };
}

interface CacheSchedulerDeps {
	readonly cache: CacheAdapter;
	readonly work: CacheWorkQueue;
	readonly locks?: LockAdapter;
	readonly version: string;
	readonly principalKey: string;
	readonly debounceMs: number;
	readonly isOwner: (key: string) => boolean;
	readonly observeClock: (savedAt?: number) => void;
	readonly isCurrent: (command: SaveCommand) => boolean;
	readonly position: (command: SaveCommand) => CachePosition | undefined;
	readonly capture: (command: ScheduledSaveCommand, forTeardown: boolean) => CapturedSave | undefined;
	readonly captureAdvancer: (command: SaveCommand) => CacheRecordAdvancer | undefined;
	readonly advanceRecord: (command: SaveCommand, base: CachedWindowRecord) => CacheAdvanceResult;
	readonly onRemovalOverflow?: (command: SaveCommand) => void;
	readonly onPersisted?: (key: string, savedAt: number, snapshot: boolean) => void;
	readonly onPersistedSnapshot?: (key: string, savedAt: number) => void;
	readonly onError: (cause: unknown) => void;
}

class CacheSaveScheduler {
	readonly #entries = new Map<string, CacheSaveEntry>();
	readonly #inFlight = new Map<string, ActiveCacheWrite>();
	readonly #tracked = new Map<string, number>();
	readonly #persisted = new Map<string, { readonly position: CachePosition; readonly fingerprint: string }>();
	readonly #activeWrites = new Map<string, number>();
	readonly #deps: CacheSchedulerDeps;

	constructor(deps: CacheSchedulerDeps) {
		this.#deps = deps;
	}

	isStaleHydration(key: string, loaded: CachedWindowRecord): boolean {
		const loadedPos = recordPosition(loaded);
		const entry = this.#entries.get(key);
		const entryPos = entry
			? entry.state === 'queued' && entry.capture
				? recordPosition(entry.capture.record)
				: this.#deps.position(entry.command)
			: undefined;
		return [this.#persisted.get(key)?.position, this.#inFlight.get(key)?.position, entryPos].some(
			(pos) =>
				pos !== undefined &&
				(compareCachePosition(pos, loadedPos) > 0 ||
					(pos.epoch !== loadedPos.epoch && pos.savedAt > loadedPos.savedAt))
		);
	}

	beginOpen(key: string): void {
		this.#tracked.set(key, (this.#tracked.get(key) ?? 0) + 1);
	}

	finishOpen(key: string, loaded?: CachedWindowRecord): void {
		if (loaded !== undefined) {
			const loadedPos = recordPosition(loaded);
			const current = this.#persisted.get(key);
			if (current !== undefined && compareCachePosition(current.position, loadedPos) >= 0) {
				return;
			}
			const fingerprint = safeRecordFingerprint(loaded, this.#deps.onError);
			if (fingerprint !== undefined) {
				this.#persisted.set(key, { position: loadedPos, fingerprint });
			}
		}
	}

	untrackKey(key: string): void {
		const remaining = (this.#tracked.get(key) ?? 0) - 1;
		if (remaining > 0) {
			this.#tracked.set(key, remaining);
			return;
		}
		this.#tracked.delete(key);
		this.#cleanupIfUntracked(key);
	}

	schedule(key: string, incoming: ScheduledSaveCommand): void {
		const existing = this.#entries.get(key);
		if (existing && this.#tryKeepExisting(existing, incoming)) {
			if (incoming.immediate && existing.state === 'scheduled' && this.#deps.isOwner(key)) {
				this.#flushEntry(key, existing, false);
			}
			return;
		}
		const promotedRefresh =
			existing !== undefined &&
			existing.command.subId === incoming.subId &&
			existing.command.source === 'refresh' &&
			incoming.source === 'delta';
		const command = promotedRefresh
			? { ...incoming, source: 'refresh' as const, immediate: existing.command.immediate }
			: incoming;
		const incomingPos = promotedRefresh ? this.#deps.position(incoming) : undefined;
		const pendingDelta: PendingDelta | undefined =
			incomingPos !== undefined
				? { command: incoming, accessGen: incomingPos.accessGen, checkpoint: incomingPos.checkpoint }
				: undefined;
		const owned = this.#deps.isOwner(key);
		const persistNonOwner =
			command.source === 'refresh' || (command.source === 'open' && Boolean(this.#deps.locks));
		if (!owned && !persistNonOwner) {
			if (!existing || existing.state !== 'queued' || !existing.capture) {
				this.#demote(key, existing, command, pendingDelta);
			}
			return;
		}
		if (command.immediate || this.#deps.debounceMs <= 0 || !owned) {
			if (existing) {
				this.#clearTimer(existing);
			}
			this.#enqueue(key, command, undefined, pendingDelta);
			return;
		}
		if (existing?.state === 'queued') {
			if (this.#replaceQueued(existing, command, undefined, pendingDelta)) {
				return;
			}
			this.#entries.delete(key);
		} else if (existing?.state === 'scheduled') {
			existing.command = command;
			existing.pendingDelta = pendingDelta;
			return;
		}
		const timer = setTimeout(() => {
			const current = this.#entries.get(key);
			if (current?.state === 'scheduled' && current.timer === timer) {
				if (this.#deps.isOwner(key)) {
					this.#enqueue(key, current.command, undefined, current.pendingDelta);
				} else {
					this.#entries.set(key, {
						state: 'dirty',
						command: current.command,
						pendingDelta: current.pendingDelta
					});
				}
			}
		}, this.#deps.debounceMs);
		this.#entries.set(key, { state: 'scheduled', timer, command, pendingDelta });
	}

	setOwned(key: string, owned: boolean): void {
		const existing = this.#entries.get(key);
		if (!existing) {
			return;
		}
		if (owned) {
			if (existing.state === 'dirty') {
				this.#enqueue(key, { ...existing.command, immediate: true }, undefined, existing.pendingDelta);
			}
		} else if (
			existing.state === 'scheduled' ||
			(existing.state === 'queued' && !existing.capture && existing.command.source === 'delta')
		) {
			this.#demote(key, existing, existing.command, existing.pendingDelta);
		}
	}

	captureKey(key: string, subId: string): void {
		const active = this.#inFlight.get(key);
		if (active) {
			this.#captureActive(active, subId);
		}
		const entry = this.#entries.get(key);
		if (!entry) {
			return;
		}
		this.#captureDelta(entry.pendingDelta, subId);
		if (entry.command.subId !== subId) {
			return;
		}
		if (entry.state === 'dirty') {
			this.#entries.delete(key);
		} else {
			this.#flushEntry(key, entry, true);
		}
	}

	flushAll(captureNow: boolean): void {
		if (captureNow) {
			for (const active of this.#inFlight.values()) {
				this.#captureActive(active);
			}
		}
		for (const [key, entry] of this.#entries) {
			if (captureNow) {
				this.#captureDelta(entry.pendingDelta);
			}
			if (entry.state !== 'dirty') {
				this.#flushEntry(key, entry, captureNow);
			}
		}
	}

	#captureDelta(delta: PendingDelta | undefined, subId?: string): void {
		if (delta && (subId === undefined || delta.command.subId === subId) && !delta.advance) {
			delta.advance = this.#deps.captureAdvancer(delta.command);
		}
	}

	#captureActive(active: ActiveCacheWrite, subId?: string): void {
		if (active.phase === 'committing') {
			return;
		}
		if (
			(subId === undefined || active.command.subId === subId) &&
			active.command.source === 'delta' &&
			!active.advance
		) {
			active.advance = this.#deps.captureAdvancer(active.command);
		}
		this.#captureDelta(active.pendingDelta, subId);
	}

	#advanceWith(delta: PendingDelta, base: CachedWindowRecord, permit?: CachePermit): CachedWindowRecord | undefined {
		const result = delta.advance?.(base) ?? this.#deps.advanceRecord(delta.command, base);
		if (result.status === 'advanced') {
			return positionCacheRecord(result.record, permit);
		}
		if (result.status === 'overflow') {
			this.#deps.onRemovalOverflow?.(delta.command);
		}
		return undefined;
	}

	activeSavedAt(): readonly (readonly [string, number, boolean])[] {
		const out: [string, number, boolean][] = [];
		for (const key of this.#activeWrites.keys()) {
			const entry = this.#entries.get(key);
			const active = this.#inFlight.get(key);
			if (entry?.state === 'queued' && entry.capture) {
				const savedAt = entry.capture.record.savedAt;
				if (savedAt !== undefined && !entry.teardownAnnounced) {
					entry.teardownAnnounced = true;
					out.push([key, savedAt, entry.command.source !== 'delta']);
				}
			} else if (active && !active.teardownAnnounced) {
				active.teardownAnnounced = true;
				out.push([key, active.position.savedAt, active.command.source !== 'delta']);
			}
		}
		return out;
	}

	clearPersisted(keys: Iterable<string>): void {
		for (const key of keys) {
			this.#persisted.delete(key);
		}
	}

	cancelDisposed(scopeKey: string, keys: Iterable<string>, isDisposed: (subId: string) => boolean): void {
		this.clearPersisted(keys);
		for (const [key, entry] of this.#entries) {
			if (entry.command.scopeKey === scopeKey && isDisposed(entry.command.subId)) {
				this.#clearTimer(entry);
				this.#entries.delete(key);
				this.#cleanupIfUntracked(key);
			}
		}
	}

	clearAllPersisted(): void {
		this.#persisted.clear();
	}

	prepareEviction(
		scopeKey: string,
		accessGen: number,
		retiredEpoch: string | undefined,
		keys: Iterable<string>
	): void {
		this.clearPersisted(keys);
		for (const [key, entry] of this.#entries) {
			if (
				entry.command.scopeKey === scopeKey &&
				(entry.command.accessGen < accessGen ||
					(retiredEpoch !== undefined && entry.command.epoch === retiredEpoch))
			) {
				this.#clearTimer(entry);
				this.#entries.delete(key);
				this.#cleanupIfUntracked(key);
			} else if (entry.state === 'scheduled') {
				this.#flushEntry(key, entry, false);
			}
		}
	}

	#tryKeepExisting(existing: CacheSaveEntry, incoming: ScheduledSaveCommand): boolean {
		const incomingPos = this.#deps.position(incoming);
		let existingPos: CachePosition | undefined;
		if (existing.state === 'queued' && existing.capture) {
			if (incomingPos === undefined) {
				return true;
			}
			existingPos = recordPosition(existing.capture.record);
		} else if (existing.command.subId !== incoming.subId && incomingPos !== undefined) {
			existingPos = this.#deps.position(existing.command);
		}
		if (
			existingPos === undefined ||
			incomingPos === undefined ||
			compareCachePosition(existingPos, incomingPos) <= 0
		) {
			return false;
		}
		if (canAdvanceDelta(existingPos, incomingPos, incoming.source)) {
			const prevCheckpoint = existing.pendingDelta?.checkpoint ?? -1;
			if (incomingPos.checkpoint >= prevCheckpoint) {
				existing.pendingDelta = {
					command: incoming,
					accessGen: incomingPos.accessGen,
					checkpoint: incomingPos.checkpoint
				};
			}
		}
		return true;
	}

	#cleanupIfUntracked(key: string): void {
		if (!this.#tracked.has(key) && !this.#activeWrites.has(key) && !this.#entries.has(key)) {
			this.#persisted.delete(key);
		}
	}

	#clearTimer(entry: CacheSaveEntry): void {
		if (entry.state === 'scheduled') {
			clearTimeout(entry.timer);
		}
	}

	#demote(
		key: string,
		entry: CacheSaveEntry | undefined,
		command: ScheduledSaveCommand,
		pendingDelta?: PendingDelta
	): void {
		if (entry) {
			this.#clearTimer(entry);
		}
		this.#entries.set(key, { state: 'dirty', command, pendingDelta });
	}

	#replaceQueued(
		entry: QueuedCacheEntry,
		command: ScheduledSaveCommand,
		capture: CapturedSave | undefined,
		pendingDelta?: PendingDelta
	): boolean {
		if (entry.barrier !== this.#deps.work.barrier) {
			return false;
		}
		entry.command = command;
		entry.capture = capture;
		entry.pendingDelta = pendingDelta;
		entry.teardownAnnounced = false;
		return true;
	}

	#recordPersisted(key: string, position: CachePosition, fingerprint: string): void {
		const current = this.#persisted.get(key);
		if (current === undefined || compareCachePosition(current.position, position) <= 0) {
			this.#persisted.set(key, { position, fingerprint });
		}
	}

	async #touchFreshness(
		key: string,
		scopeKey: string,
		existing: CachedWindowRecord | undefined,
		existingPos: CachePosition,
		existingFp: string,
		incomingPos: CachePosition,
		permit: CachePermit | undefined,
		active: ActiveCacheWrite
	): Promise<void> {
		const cache = this.#deps.cache;
		let touched = false;
		if (cache.touchSavedAt) {
			touched = await cache.touchSavedAt(
				key,
				{
					contractVersion: this.#deps.version,
					principalKey: this.#deps.principalKey,
					scopeKey,
					epoch: existingPos.epoch,
					accessGen: existingPos.accessGen,
					checkpoint: existingPos.checkpoint,
					fromSavedAt: existingPos.savedAt,
					savedAt: incomingPos.savedAt
				},
				permit
			);
		} else {
			const base = existing ?? (await cache.load(key));
			if (
				base &&
				base.epoch === existingPos.epoch &&
				compareCachePosition(recordPosition(base), existingPos) === 0
			) {
				touched = await cache.saveAtomic(
					key,
					{ ...base, savedAt: incomingPos.savedAt },
					this.#deps.version,
					permit
				);
			}
		}
		if (touched) {
			this.#recordPersisted(key, { ...existingPos, savedAt: incomingPos.savedAt }, existingFp);
			if (!active.teardownAnnounced) {
				this.#deps.onPersisted?.(key, incomingPos.savedAt, false);
			}
		}
	}

	#flushEntry(key: string, entry: Exclude<CacheSaveEntry, { readonly state: 'dirty' }>, captureNow: boolean): void {
		if (entry.state === 'scheduled') {
			clearTimeout(entry.timer);
		}
		if (!captureNow) {
			if (entry.state === 'scheduled') {
				this.#enqueue(key, entry.command, undefined, entry.pendingDelta);
			}
			return;
		}
		if (entry.state === 'queued' && entry.capture) {
			return;
		}
		const capture = this.#deps.capture(entry.command, true);
		if (!capture) {
			this.#entries.delete(key);
			this.#cleanupIfUntracked(key);
			return;
		}
		if (entry.state === 'queued') {
			entry.capture = capture;
		} else {
			this.#enqueue(key, entry.command, capture, entry.pendingDelta);
		}
	}

	#enqueue(
		key: string,
		command: ScheduledSaveCommand,
		capture: CapturedSave | undefined,
		pendingDelta?: PendingDelta
	): void {
		const existing = this.#entries.get(key);
		if (existing?.state === 'queued' && this.#replaceQueued(existing, command, capture, pendingDelta)) {
			return;
		}
		const queued: QueuedCacheEntry = {
			state: 'queued',
			barrier: this.#deps.work.barrier,
			command,
			capture,
			pendingDelta
		};
		this.#entries.set(key, queued);
		this.#activeWrites.set(key, (this.#activeWrites.get(key) ?? 0) + 1);
		const run = async () => {
			if (this.#entries.get(key) !== queued) {
				return;
			}
			const latest = queued.command;
			const owned = this.#deps.isOwner(key);
			if (!queued.capture && !owned && latest.source === 'delta') {
				this.#entries.set(key, { state: 'dirty', command: latest, pendingDelta: queued.pendingDelta });
				return;
			}
			this.#entries.delete(key);
			if (!this.#deps.isCurrent(latest)) {
				return;
			}
			const resolved = queued.capture ?? this.#deps.capture(latest, false);
			if (!resolved) {
				return;
			}
			const { permit } = resolved;
			let { record } = resolved;
			let incomingPos = recordPosition(record);
			const active: ActiveCacheWrite = {
				command: latest,
				position: incomingPos,
				phase: 'preparing',
				pendingDelta: queued.pendingDelta,
				teardownAnnounced: queued.teardownAnnounced
			};
			this.#inFlight.set(key, active);
			try {
				const stored = this.#deps.locks ? await this.#deps.cache.load(key) : undefined;
				if (this.#deps.locks && stored === undefined && !owned && latest.source === 'open') {
					if (!queued.capture && !this.#entries.has(key)) {
						this.#entries.set(key, { state: 'dirty', command: latest, pendingDelta: active.pendingDelta });
					}
					return;
				}
				const persisted = this.#persisted.get(key);
				let existingPos: CachePosition | undefined;
				let existingFp: string | undefined;
				let regressed = false;
				if (stored !== undefined) {
					this.#deps.observeClock(stored.savedAt);
					existingPos = recordPosition(stored);
					regressed =
						persisted !== undefined &&
						existingPos.epoch === persisted.position.epoch &&
						existingPos.savedAt < persisted.position.savedAt;
				} else if (!this.#deps.locks && persisted !== undefined) {
					existingPos = persisted.position;
					existingFp = persisted.fingerprint;
				}
				let advancedExisting = false;
				if (existingPos !== undefined && compareCachePosition(existingPos, incomingPos) > 0) {
					const pending = active.pendingDelta;
					const delta: PendingDelta | undefined =
						pending ??
						(latest.source === 'delta'
							? { command: latest, accessGen: incomingPos.accessGen, checkpoint: incomingPos.checkpoint }
							: undefined);
					const deltaAccessGen =
						delta && permit?.minimumAccessGen !== undefined
							? Math.max(delta.accessGen, permit.minimumAccessGen)
							: delta?.accessGen;
					if (
						!delta ||
						!this.#deps.isCurrent(delta.command) ||
						deltaAccessGen !== existingPos.accessGen ||
						delta.command.epoch !== existingPos.epoch ||
						delta.checkpoint <= existingPos.checkpoint
					) {
						return;
					}
					const base = stored ?? (await this.#deps.cache.load(key));
					if (
						!base ||
						base.epoch !== existingPos.epoch ||
						compareCachePosition(recordPosition(base), existingPos) !== 0
					) {
						return;
					}
					if (!pending) {
						delta.advance = resolved.advance ?? active.advance;
					}
					const advanced = this.#advanceWith(delta, base, permit);
					if (!advanced) {
						return;
					}
					record = advanced;
					incomingPos = active.position = recordPosition(record);
					advancedExisting = true;
				} else if (active.pendingDelta && this.#deps.isCurrent(active.pendingDelta.command)) {
					const advanced = this.#advanceWith(active.pendingDelta, record, permit);
					if (advanced) {
						record = advanced;
						incomingPos = active.position = recordPosition(record);
					}
				}
				const fingerprint = safeRecordFingerprint(record, this.#deps.onError);
				if (fingerprint === undefined) {
					return;
				}
				if (existingPos !== undefined) {
					if (
						stored !== undefined &&
						existingPos.accessGen === incomingPos.accessGen &&
						existingPos.epoch === incomingPos.epoch &&
						existingPos.checkpoint === incomingPos.checkpoint &&
						existingPos.rowCount === incomingPos.rowCount
					) {
						existingFp = safeRecordFingerprint(stored, this.#deps.onError);
					}
					if (
						shouldSkipPersist(
							existingPos,
							existingFp,
							incomingPos,
							fingerprint,
							latest.source === 'refresh' || regressed
						)
					) {
						if (existingFp !== undefined) {
							if (existingFp === fingerprint && incomingPos.savedAt > existingPos.savedAt) {
								active.phase = 'committing';
								await this.#touchFreshness(
									key,
									record.scopeKey,
									stored,
									existingPos,
									existingFp,
									incomingPos,
									permit,
									active
								);
							} else if (stored !== undefined) {
								this.#recordPersisted(key, existingPos, existingFp);
							}
						}
						return;
					}
				}
				if (!advancedExisting && existingPos !== undefined && incomingPos.savedAt <= existingPos.savedAt) {
					const savedAt = existingPos.savedAt + 1;
					this.#deps.observeClock(savedAt);
					record = { ...record, savedAt };
					incomingPos = active.position = recordPosition(record);
				}
				active.phase = 'committing';
				const accepted = await this.#deps.cache.saveAtomic(key, record, this.#deps.version, permit);
				if (accepted) {
					this.#recordPersisted(key, incomingPos, fingerprint);
					if (!active.teardownAnnounced) {
						this.#deps.onPersisted?.(key, incomingPos.savedAt, latest.source !== 'delta');
					}
					if (
						!advancedExisting &&
						(latest.source === 'refresh' || (latest.source === 'open' && stored !== undefined))
					) {
						this.#deps.onPersistedSnapshot?.(key, incomingPos.savedAt);
					}
				}
			} finally {
				if (this.#inFlight.get(key) === active) {
					this.#inFlight.delete(key);
				}
			}
		};
		this.#deps.work
			.write(key, () =>
				this.#deps.locks ? this.#deps.locks.request(`sync-resource:cache:${key}`, {}, run) : run()
			)
			.catch((cause) => this.#deps.onError(cause))
			.finally(() => {
				const remaining = (this.#activeWrites.get(key) ?? 0) - 1;
				if (remaining > 0) {
					this.#activeWrites.set(key, remaining);
				} else {
					this.#activeWrites.delete(key);
					this.#cleanupIfUntracked(key);
				}
			});
	}
}

const HANDLE_BATCH = Symbol('sync-resource.handleBatch');

interface BatchableHandle {
	readonly [HANDLE_BATCH]: (batch: (run: () => void) => void) => void;
}

function hasHandleBatch(handle: EventsHandle): handle is EventsHandle & BatchableHandle {
	return HANDLE_BATCH in handle;
}

export function setHandleBatch(handle: EventsHandle, batch: (run: () => void) => void): void {
	if (hasHandleBatch(handle)) {
		handle[HANDLE_BATCH](batch);
	}
}

async function waitForResult<T>(result: Promise<T>, signal: AbortSignal, message: string): Promise<T> {
	let abort!: Listener;
	try {
		return await new Promise<T>((resolve, reject) => {
			abort = () => reject(syncError('Cancelled', message));
			signal.addEventListener('abort', abort, { once: true });
			result.then(resolve, reject);
		});
	} finally {
		signal.removeEventListener('abort', abort);
	}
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
		try {
			return await waitForResult(this.#result, active, 'Sync request cancelled.');
		} finally {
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
	#lensRevision = 0;
	readonly #pickSources = new Set<string>();
	readonly #wrapDomainErrors: boolean;
	readonly #jobs = new Map<string, Task<unknown>>();
	readonly #relayedReads = new Set<string>();
	readonly #subscriptions = new Map<
		string,
		{ readonly spec: SubAddSpec; readonly cacheKey?: string; live: boolean }
	>();
	readonly #keyMembers = new Map<string, Set<string>>();
	readonly #publishedOwners = new Map<string, string>();
	readonly #preferredOwners = new Map<string, { readonly tab: string; readonly savedAt: number }>();
	readonly #ownedCacheKeys = new Set<string>();
	readonly #remoteSavedAt = new Map<string, number>();
	readonly #windowFreshness = new Map<string, number>();
	#snapshotSaveSource?: { readonly subId: string; readonly source: SaveSource };
	#clock = 0;
	readonly #windows = new Map<string, ClientWindow>();
	readonly #opening = new Set<ClientWindow>();
	readonly #evictionFailed = new Set<string>();
	readonly #localEvicting = new Set<string>();
	readonly #cacheKeys = new Map<string, Set<string>>();
	readonly #readLifetime = new AbortController();
	readonly #actorListeners = new Map<string, Set<Listener>>();
	readonly #readyListeners = new Set<Listener>();
	#actorStarted = false;
	readonly #locks?: LockAdapter;
	readonly #cacheWork = new CacheWorkQueue();
	readonly #cacheSaves?: CacheSaveScheduler;
	#outbox?: { readonly connection: TransportConnection; readonly frames: ClientWireFrame[] };
	#connection?: TransportConnection;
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
		for (const feed of Object.values(contract.feeds)) {
			if (feed._kind === 'lens' && feed.pick) {
				this.#pickSources.add(feed.from.name);
			}
		}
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
			this.#leader = new TransportLeader({
				...multi,
				tabId: this.#tabId,
				channelName,
				port,
				locks,
				cache: options.cache !== undefined
			});
		}
		this.#locks = this.#leader ? locks : undefined;
		this.#kernel = new ClientKernel(contract, {
			tabId: this.#tabId,
			presenter: this.#leader,
			principalKey: this.#principal,
			hasCache: options.cache !== undefined,
			batch: options.batch,
			onObserverError: (cause) => this.report(cause),
			onMutationCoverage: (subId, mutationIds) => {
				for (const id of mutationIds) {
					this.#lensMutations.get(id)?.coveredLenses.add(subId);
				}
			}
		});
		if (options.cache) {
			this.#cacheSaves = new CacheSaveScheduler({
				cache: options.cache,
				work: this.#cacheWork,
				locks: this.#locks,
				version: this.#version,
				principalKey: this.#principal,
				debounceMs: options.cacheSaveDebounceMs ?? 250,
				isOwner: (key) => this.#isCacheOwner(key),
				observeClock: (savedAt) => this.#observeClock(savedAt),
				isCurrent: (command) => this.#kernel.scopeAccessGen(command.scopeKey) === command.accessGen,
				position: (command) => {
					const pos = this.#kernel.windowCachePosition(command.subId, command);
					if (!pos) {
						return undefined;
					}
					const permit = this.#windows.get(command.subId)?.cachePermit;
					const accessGen =
						permit?.minimumAccessGen !== undefined && pos.accessGen < permit.minimumAccessGen
							? permit.minimumAccessGen
							: pos.accessGen;
					return {
						accessGen,
						epoch: pos.epoch,
						checkpoint: pos.checkpoint,
						savedAt: this.#windowFreshness.get(command.subId) ?? 0,
						rowCount: pos.rowCount
					};
				},
				capture: (command, forTeardown) => {
					const record = this.#kernel.exportCacheRecord(command.subId, this.#principal, command);
					if (!record) {
						return undefined;
					}
					const permit = this.#windows.get(command.subId)?.cachePermit;
					const positioned = positionCacheRecord(record, permit);
					const savedAt = this.#windowFreshness.get(command.subId);
					const advance =
						forTeardown && command.source === 'delta'
							? this.#kernel.captureCacheAdvancer(command.subId, this.#principal, command)
							: undefined;
					return {
						record: savedAt === undefined ? positioned : { ...positioned, savedAt },
						permit,
						advance
					};
				},
				captureAdvancer: (command) =>
					this.#kernel.captureCacheAdvancer(command.subId, this.#principal, command),
				advanceRecord: (command, base) =>
					this.#kernel.advanceCachedRecord(command.subId, this.#principal, base, command),
				onRemovalOverflow: (command) => {
					this.#kernel.transaction(() => {
						this.#kernel.requestRepair(command.subId);
						this.drain();
					});
				},
				onPersisted: this.#leader
					? (key, savedAt, snapshot) => {
							resetMessageFlush();
							this.#leader?.publishCacheSaved(key, savedAt, snapshot);
						}
					: undefined,
				onPersistedSnapshot: this.#leader
					? (key, savedAt) => {
							if (this.role() === 'leader') {
								this.#claimPreferredOwner(key, this.#tabId, savedAt);
							} else {
								this.#leader?.claimCacheOwner(key, savedAt);
							}
						}
					: undefined,
				onError: (cause) => this.report(cause)
			});
		}
		if (this.#leader || options.cache !== undefined) {
			globalThis.addEventListener?.('pagehide', this.#pageHide);
		}
		if (options.cache !== undefined) {
			globalThis.document?.addEventListener('visibilitychange', this.#visibilityChange);
		}
		if (this.#leader) {
			this.#leader.onLine((line) => this.#receive(line));
			this.#leader.onSend((frame) => this.#physicalSend(frame));
			this.#leader.onCacheOwnerClaim((key, owner, savedAt) => {
				this.#observeClock(savedAt);
				this.#claimPreferredOwner(key, owner, savedAt);
			});
			this.#leader.onCacheSaved((key, savedAt, snapshot) => {
				this.#observeClock(savedAt);
				this.#rememberRemoteSavedAt(key, savedAt);
				for (const owner of this.#opening) {
					if (owner.cacheKey === key && savedAt > owner.observedSavedAt) {
						owner.observedSavedAt = savedAt;
					}
				}
				if (snapshot) {
					this.#repairWindows(
						(owner) =>
							owner.hydratedSavedAt !== undefined &&
							owner.cacheKey === key &&
							owner.hydratedSavedAt < savedAt
					);
				}
			});
			this.#leader.onCacheEvict((scopeKey, retiredEpoch) => {
				this.#cacheSaves?.cancelDisposed(
					scopeKey,
					this.#cacheKeys.get(scopeKey) ?? [],
					(subId) => !this.#windows.has(subId)
				);
				this.#invalidateOpening(scopeKey);
				this.#repairWindows(
					(owner) =>
						owner.scopeKey === scopeKey &&
						owner.status() !== 'revoked' &&
						(retiredEpoch === undefined ||
							owner.hydratedSavedAt !== undefined ||
							owner.status() === 'loading' ||
							owner.status() === 'repairing'),
					true
				);
			});
			this.#leader.onSessionReset(() => {
				if (this.#session) {
					this.#disconnect(true);
				}
			});
			this.#leader.onCacheOwner((key, owner) => {
				const owned = owner === this.#tabId;
				if (owned) {
					this.#ownedCacheKeys.add(key);
				} else {
					this.#ownedCacheKeys.delete(key);
				}
				this.#cacheSaves?.setOwned(key, owned);
			});
			this.#leader.onSubFailed((subId, gen, wireError) => {
				const error = fromWireError(wireError);
				this.report(error);
				this.#kernel.transaction(() => {
					this.#kernel.failRegistration(subId, error, gen);
					this.drain();
				});
			});
			this.#leader.onTabJoin((tab) => {
				const affected: string[] = [];
				for (const [key, members] of this.#keyMembers) {
					if (hasTab(members, tab)) {
						affected.push(key);
					}
				}
				if (affected.length) {
					this.#syncCacheOwners(affected, tab);
				}
			});
			this.#leader.onTabClose((tab) => {
				const remove: { subId: string; gen: number }[] = [];
				for (const { spec } of this.#subscriptions.values()) {
					if (tabOf(spec.subId) === tab) {
						remove.push({ subId: spec.subId, gen: spec.gen });
					}
				}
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
			let activeRole: LeaderRole | 'paused' = this.#leader.paused ? 'paused' : this.#leader.role;
			this.#leader.onRoleChange((role, term) => {
				const next: LeaderRole | 'paused' = this.#leader!.paused ? 'paused' : role;
				const wasPaused = activeRole === 'paused';
				const wasLeader = activeRole === 'leader' || activeRole === 'standalone';
				const isLeader = next === 'leader' || next === 'standalone';
				const termChanged = term !== this.#term;
				const suspended = next === 'paused';
				activeRole = next;
				this.#term = term;
				if (suspended || wasPaused) {
					this.#invalidateOpening();
				}
				if (wasPaused && !suspended && !this.#disposed) {
					this.#revalidateOnResume();
				}
				if ((suspended || termChanged || (wasLeader && !isLeader)) && !this.#disposed) {
					this.#flushTeardown();
				}
				if (suspended || termChanged || wasLeader || isLeader) {
					this.#ownedCacheKeys.clear();
				}
				if (suspended || termChanged || (!isLeader && this.#connection)) {
					this.#disconnect(suspended);
				}
				if (isLeader) {
					this.#publishedOwners.clear();
					this.#preferredOwners.clear();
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

	#invalidateOpening(scopeKey?: string): void {
		for (const owner of this.#opening) {
			if (scopeKey === undefined || owner.scopeKey === scopeKey) {
				owner.evictionGen++;
			}
		}
	}

	#repairWindows(match: (owner: ClientWindow) => boolean, renewPermit = false): void {
		let repaired = false;
		for (const [subId, owner] of this.#windows) {
			if (!match(owner)) {
				continue;
			}
			if (!renewPermit || !this.#holdAndRenewPermit(subId, owner)) {
				owner.hydratedSavedAt = undefined;
				this.#kernel.requestRepair(subId);
			}
			repaired = true;
		}
		if (repaired) {
			this.drain();
		}
	}

	async #barrierAndProbeWrite(scopeKey: string, key: string): Promise<boolean> {
		const locks = this.#locks;
		if (!locks) {
			return false;
		}
		let busy = false;
		const probe = () =>
			locks.request(`sync-resource:cache:${key}`, { ifAvailable: true }, async (acquired) => {
				busy = !acquired;
			});
		if (this.#localEvicting.has(scopeKey)) {
			await probe();
		} else {
			await locks.request(`sync-resource:evict:${scopeKey}`, {}, probe);
		}
		return busy;
	}

	#rememberRemoteSavedAt(key: string, savedAt: number): void {
		const current = this.#remoteSavedAt.get(key);
		if (current !== undefined && current >= savedAt) {
			return;
		}
		this.#remoteSavedAt.delete(key);
		this.#remoteSavedAt.set(key, savedAt);
		if (this.#remoteSavedAt.size > 512) {
			const oldest = this.#remoteSavedAt.keys().next().value;
			if (oldest !== undefined) {
				this.#remoteSavedAt.delete(oldest);
			}
		}
	}

	async #readCacheOpen(key: string, expected: Required<Parameters<typeof cacheIdentityMismatch>[1]>) {
		const cache = this.#options.cache!;
		const { contractVersion, principalKey, scopeKey } = expected;
		if (cache.readForOpen) {
			return cache.readForOpen(key, { contractVersion, principalKey, scopeKey });
		}
		const record = await cache.load(key);
		return {
			record,
			permit:
				record && !cacheIdentityMismatch(record, expected) && record.accessGen !== undefined
					? { minimumAccessGen: record.accessGen }
					: undefined
		};
	}

	#holdAndRenewPermit(subId: string, owner: ClientWindow): boolean {
		const { cacheKey: key, scopeKey } = owner;
		const state = this.#kernel.replica.windowsBySubId.get(subId);
		if (!this.#options.cache || !key || !scopeKey || !state) {
			return false;
		}
		const expected = {
			contractVersion: this.#version,
			principalKey: this.#principal,
			scopeKey,
			feedName: state.feedName,
			queryKey: state.queryKey
		};
		owner.hydratedSavedAt = undefined;
		owner.cachePermit = undefined;
		const gen = ++owner.evictionGen;
		const releaseHold = owner.holdPermit();
		this.#kernel.holdRepair(subId);
		const aborted = () =>
			this.#disposed ||
			owner.disposed ||
			state.status === 'revoked' ||
			this.#paused ||
			this.#leader?.paused ||
			owner.evictionGen !== gen;
		const release = () =>
			this.#kernel.transaction(() => {
				this.#kernel.releaseRepair(subId);
				this.drain();
			});
		const renew = async () => {
			try {
				while (!aborted()) {
					if (this.#locks && !this.#localEvicting.has(scopeKey)) {
						await this.#locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});
					}
					if (aborted()) {
						return;
					}
					const barrier = this.#cacheWork.barrier;
					const { permit } = await this.#cacheWork.read(key, () => this.#readCacheOpen(key, expected));
					if (this.#leader) {
						await flushMessages();
					}
					if (aborted()) {
						return;
					}
					if (barrier === this.#cacheWork.barrier) {
						owner.cachePermit = permit;
						release();
						return;
					}
				}
			} catch (cause) {
				this.report(cause);
				if (!aborted()) {
					release();
				}
			} finally {
				releaseHold();
			}
		};
		renew().catch((cause) => this.report(cause));
		return true;
	}

	#revalidateOnResume(): void {
		this.#cacheSaves?.clearAllPersisted();
		this.#remoteSavedAt.clear();
		this.#repairWindows((owner) => owner.status() !== 'revoked', true);
	}

	#canHydrate(owner: ClientWindow, record: CachedWindowRecord | undefined): record is CachedWindowRecord {
		const key = owner.cacheKey;
		if (!record || !key) {
			return false;
		}
		const savedAt = record.savedAt ?? 0;
		return (
			Math.max(owner.observedSavedAt, this.#remoteSavedAt.get(key) ?? 0, this.#localKeyFreshness(key)) <=
				savedAt && !this.#cacheSaves?.isStaleHydration(key, record)
		);
	}

	#flushTeardown(): void {
		this.#cacheSaves?.flushAll(true);
		for (const [key, savedAt, snapshot] of this.#cacheSaves?.activeSavedAt() ?? []) {
			resetMessageFlush();
			this.#leader?.publishCacheSaved(key, savedAt, snapshot);
		}
		this.#flushOutbox();
	}

	readonly #pageHide = (event: PageTransitionEvent) => {
		if (this.#leader && !event.persisted) {
			return this.dispose();
		}
		if (this.#locks) {
			return;
		}
		this.#invalidateOpening();
		this.#flushTeardown();
	};

	readonly #visibilityChange = () => {
		if (globalThis.document?.visibilityState === 'hidden') {
			this.#cacheSaves?.flushAll(false);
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
		this.#flushTeardown();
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
		this.#remoteSavedAt.clear();
		this.#preferredOwners.clear();
		this.#windowFreshness.clear();
		this.#lensMutations.clear();
	};

	readonly role = (): LeaderRole => this.#leader?.role ?? 'standalone';
	readonly term = () => this.#term;
	readonly notifyFocus = () => this.#leader?.notifyFocus(Date.now());
	readonly isConnected = () => this.#session !== '';
	readonly stats = (): ClientStats => ({
		connected: this.isConnected(),
		role: this.role(),
		term: this.term(),
		windows: this.#windows.size,
		pendingActions: this.#actions.size,
		reconnects: this.#reconnects,
		lastError: this.#lastError
	});
	readonly abdicate = () => {
		this.#paused = true;
		if (this.#leader && !this.#leader.paused) {
			this.#leader.abdicate();
			return;
		}
		this.#invalidateOpening();
		this.#flushTeardown();
		this.#disconnect(true);
	};
	readonly reconnect = () => {
		if (this.#disposed) {
			return;
		}
		const wasPaused = this.#paused;
		const leaderPaused = this.#leader?.paused ?? false;
		this.#paused = false;
		this.#disconnect();
		if (this.#leader && this.role() !== 'leader' && this.role() !== 'standalone') {
			this.#leader.abdicate();
		}
		this.#leader?.start();
		if (!leaderPaused) {
			this.#invalidateOpening();
			if (wasPaused && !this.#leader) {
				this.#revalidateOnResume();
			}
		}
		this.#open();
	};

	report(cause: unknown): void {
		this.#lastError = normalizeSyncError(cause);
	}

	get kernel(): ClientKernel {
		return this.#kernel;
	}

	readonly setBatch = (batch: (run: () => void) => void): void => {
		if (!this.#options.batch) {
			this.#kernel.setBatch(batch);
		}
	};

	bindHandle(dispose: () => void): EventsHandle & BatchableHandle {
		return { ...disposable(dispose), [HANDLE_BATCH]: this.setBatch };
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

	#disconnect(invalidateSubs = false): void {
		this.#sessionGen++;
		this.#session = '';
		this.#outbox = undefined;
		this.#sessionLifetime.abort();
		clearTimeout(this.#timer);
		const connection = this.#connection;
		this.#connection = undefined;
		connection?.close();
		this.#kernel.disconnected(invalidateSubs);
		this.#remote.close('Sync connection changed.');
		this.#subscriptions.clear();
		this.#keyMembers.clear();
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
							if (status === 'denied') {
								this.#invalidateOpening(scopeKeyFor(entry.spec.feed, entry.spec.params));
							}
						}
					}
					leader.routeServerLine(line, { tabs: ['*'] });
					return;
				} else if (frame.t === 'revoked') {
					const entry = this.#subscriptions.get(frame.subId);
					if (entry && (frame.gen === undefined || entry.spec.gen === frame.gen)) {
						this.#invalidateOpening(scopeKeyFor(entry.spec.feed, entry.spec.params));
					}
					const affected = this.#untrackSub(frame.subId, frame.gen);
					if (affected) {
						this.#syncCacheOwners([affected]);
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
						this.#failures = 0;
						this.#kernel.handleFrame(frame);
						for (const listener of this.#readyListeners) {
							listener();
						}
					} else if (frame.t === 'res') {
						this.#remote.push(frame, byteLengthUtf8(line));
					} else if (this.isConnected()) {
						this.#kernel.handleFrame(frame);
					}
				} else if (this.isConnected() && header !== 'res') {
					this.#kernel.handleLine(line);
				}
			} catch (cause) {
				this.report(cause);
			} finally {
				this.drain();
			}
		});
	}

	#oversizedError(): SyncError {
		const error = syncError('Protocol', 'Control frame exceeds its byte limit.');
		this.report(error);
		return error;
	}

	#failSubRegistration(spec: SubAddSpec, untrack: boolean): void {
		const error = this.#oversizedError();
		if (untrack) {
			const affected = this.#untrackSub(spec.subId, spec.gen);
			if (affected) {
				this.#syncCacheOwners([affected]);
			}
		}
		if (tabOf(spec.subId) === this.#tabId) {
			this.#kernel.failRegistration(spec.subId, error, spec.gen);
		} else {
			this.#leader?.failFollowerSub(tabOf(spec.subId), spec.subId, spec.gen, error.toWire());
		}
	}

	#send(frame: ClientWireFrame): void {
		if (this.#leader && relayable(frame)) {
			if (this.role() === 'follower' && frame.t !== 'req') {
				const chunks = chunkControlFrames(
					[frame],
					this.#kernel.maxFrameBytes,
					this.#transport.kind === 'httpSse',
					{
						onOversizedSub: (spec) => this.#failSubRegistration(spec, false),
						onOversizedFrame: () => {
							this.#oversizedError();
						}
					}
				);
				for (const chunk of chunks) {
					for (const item of chunk) {
						if (relayable(item)) {
							this.#leader.send(item);
						}
					}
				}
				return;
			}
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
		return cacheKeyFor(
			this.#principal,
			scopeKeyFor(spec.feed, spec.params),
			queryKeyFor(spec.query, spec.window?.limit, spec.window?.after)
		);
	}

	#trackSub(spec: SubAddSpec, affected: string[]): void {
		const prior = this.#untrackSub(spec.subId);
		if (prior) {
			affected.push(prior);
		}
		const cacheKey = this.#specCacheKey(spec);
		this.#subscriptions.set(spec.subId, { spec, cacheKey, live: false });
		if (cacheKey) {
			let members = this.#keyMembers.get(cacheKey);
			if (!members) {
				members = new Set();
				this.#keyMembers.set(cacheKey, members);
			}
			members.add(spec.subId);
			affected.push(cacheKey);
		}
	}

	#untrackSub(subId: string, gen?: number): string | undefined {
		const existing = this.#subscriptions.get(subId);
		if (!existing || (gen !== undefined && existing.spec.gen !== gen)) {
			return undefined;
		}
		this.#subscriptions.delete(subId);
		const key = existing.cacheKey;
		if (key) {
			const members = this.#keyMembers.get(key);
			if (members?.delete(subId) && !members.size) {
				this.#keyMembers.delete(key);
			}
		}
		return key;
	}

	#localKeyFreshness(key: string): number {
		let max = 0;
		for (const [subId, owner] of this.#windows) {
			if (owner.cacheKey === key) {
				const at = this.#windowFreshness.get(subId) ?? 0;
				if (at > max) {
					max = at;
				}
			}
		}
		return max;
	}

	#claimPreferredOwner(key: string, tab: string, savedAt: number): void {
		const leader = this.#leader;
		if (!leader || this.role() !== 'leader' || !leader.isCacheTab(tab)) {
			return;
		}
		const members = this.#keyMembers.get(key);
		if (!members || !hasTab(members, tab)) {
			return;
		}
		const current = this.#preferredOwners.get(key)?.savedAt ?? 0;
		const floor = tab === this.#tabId ? current : Math.max(current, this.#localKeyFreshness(key));
		if (savedAt >= floor) {
			this.#preferredOwners.set(key, { tab, savedAt });
			this.#syncCacheOwners([key]);
		}
	}

	#syncCacheOwners(keys: Iterable<string>, rejoinedTab?: string): void {
		const leader = this.#leader;
		if (!leader) {
			return;
		}
		for (const key of new Set(keys)) {
			const members = this.#keyMembers.get(key);
			const preferred = this.#preferredOwners.get(key);
			let nextOwner: string | undefined;
			if (preferred && leader.isCacheTab(preferred.tab) && members && hasTab(members, preferred.tab)) {
				nextOwner = preferred.tab;
			}
			if (nextOwner === undefined) {
				if (preferred) {
					this.#preferredOwners.delete(key);
				}
				for (const subId of members ?? []) {
					const tab = tabOf(subId);
					if (!leader.isCacheTab(tab)) {
						continue;
					}
					if (tab === this.#tabId) {
						nextOwner = this.#tabId;
						break;
					}
					if (nextOwner === undefined || tab < nextOwner) {
						nextOwner = tab;
					}
				}
			}
			const changed = this.#publishedOwners.get(key) !== nextOwner;
			if (changed) {
				if (nextOwner === undefined) {
					this.#publishedOwners.delete(key);
				} else {
					this.#publishedOwners.set(key, nextOwner);
				}
			}
			if (changed || (rejoinedTab !== undefined && nextOwner === rejoinedTab)) {
				leader.publishCacheOwner(key, nextOwner);
			}
			if (changed && this.#cacheSaves) {
				this.#cacheSaves.setOwned(key, nextOwner === this.#tabId);
			}
		}
	}

	#isCacheOwner(key: string): boolean {
		const role = this.role();
		if (role === 'standalone') {
			return true;
		}
		if (role === 'leader') {
			const published = this.#publishedOwners.get(key);
			return published === undefined || published === this.#tabId;
		}
		return this.#ownedCacheKeys.has(key);
	}

	#tickClock(): number {
		return this.#leader ? this.#leader.tickClock() : ++this.#clock;
	}

	#observeClock(value?: number): void {
		if (value !== undefined && Number.isSafeInteger(value)) {
			if (this.#leader) {
				this.#leader.observeClock(value);
			} else if (value > this.#clock) {
				this.#clock = value;
			}
		}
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
				const removed = this.#untrackSub(subId, gen);
				if (removed) {
					affected.push(removed);
				}
			}
			for (const spec of frame.add ?? []) {
				this.#trackSub(spec, affected);
			}
			if (affected.length) {
				this.#syncCacheOwners(affected);
			}
		}
		if (this.#outbox?.connection !== connection) {
			this.#outbox = { connection, frames: [] };
		}
		if (this.#outbox.frames.push(frame) === 1) {
			queueMicrotask(() => this.#flushOutbox());
		}
	}

	#flushOutbox(): void {
		const pending = this.#outbox;
		this.#outbox = undefined;
		if (!pending || !pending.frames.length || pending.connection !== this.#connection) {
			return;
		}
		const { connection, frames } = pending;
		const chunks = chunkControlFrames(frames, this.#kernel.maxFrameBytes, this.#transport.kind === 'httpSse', {
			onOversizedSub: (spec) => this.#failSubRegistration(spec, true),
			onOversizedFrame: (frame) => {
				const error = this.#oversizedError();
				if (frame.t === 'req' && frame.op !== 'cancel') {
					this.#route(encodeWireFrame({ t: 'res', reqId: frame.reqId, ok: false, error: error.toWire() }));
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

	#oversizedRequestResponse(req: Request | SnapshotReqFrame): ResFrame | undefined {
		if (
			this.#transport.kind === 'ws' &&
			this.isConnected() &&
			byteLengthUtf8(encodeWireFrame(req)) > this.#kernel.maxFrameBytes
		) {
			return { t: 'res', reqId: req.reqId, ok: false, error: this.#oversizedError().toWire() };
		}
		return undefined;
	}

	#relayRequest(req: Request | SnapshotReqFrame, signal?: AbortSignal): Promise<ResFrame> | undefined {
		if (signal?.aborted) {
			throw syncError('Cancelled', 'Sync request cancelled.');
		}
		const rejected = this.#oversizedRequestResponse(req);
		if (rejected) {
			return Promise.resolve(rejected);
		}
		if (this.#transport.kind === 'ws' && this.role() === 'follower') {
			if (!this.isConnected()) {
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
							const owner = this.#windows.get(command.subId);
							const key = owner?.cacheKey;
							if (key) {
								const source: SaveSource =
									this.#snapshotSaveSource?.subId === command.subId
										? this.#snapshotSaveSource.source
										: 'delta';
								if (source !== 'delta') {
									owner.hydratedSavedAt = undefined;
								}
								this.#cacheSaves?.schedule(key, { ...command, source });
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
			this.#reconcileLensMutations();
		}
	}

	#evictCache(command: EvictCommand): void {
		const cache = this.#options.cache;
		if (!cache) {
			return;
		}
		const { scopeKey, retiredEpoch } = command;
		const keys = [...(this.#cacheKeys.get(scopeKey) ?? [])];
		this.#cacheSaves?.prepareEviction(scopeKey, command.accessGen, retiredEpoch, keys);
		const fence = { ...command, principalKey: this.#principal };
		const runEvict = () =>
			this.#cacheWork.exclusive(async () => {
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
			});
		const work = this.#locks
			? this.#locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {
					this.#localEvicting.add(scopeKey);
					try {
						await runEvict();
					} finally {
						this.#localEvicting.delete(scopeKey);
					}
				})
			: runEvict();
		resetMessageFlush();
		this.#leader?.publishCacheEvict(scopeKey, retiredEpoch);
		work.catch((cause) => this.report(cause));
	}

	async openWindow(owner: ClientWindow, spec: OpenWindowSpec, events: boolean): Promise<WindowState | undefined> {
		const scopeKey = spec.scopeKey ?? scopeKeyFor(spec.feedName, spec.params);
		const queryKey = spec.queryKey ?? queryKeyFor(spec.query, spec.limit, spec.after);
		owner.scopeKey = scopeKey;
		let record: CachedWindowRecord | undefined;
		const cache = this.#options.cache;
		if (!events && cache) {
			const key = cacheKeyFor(this.#principal, scopeKey, queryKey);
			owner.cacheKey = key;
			this.#cacheSaves?.beginOpen(key);
			const keys = this.#cacheKeys.get(scopeKey) ?? new Set<string>();
			keys.add(key);
			this.#cacheKeys.set(scopeKey, keys);
			const expected = {
				contractVersion: this.#version,
				principalKey: this.#principal,
				scopeKey,
				feedName: spec.feedName,
				queryKey
			};
			const invalid = (cached?: CachedWindowRecord) => cached && cacheIdentityMismatch(cached, expected);
			const read = () => this.#readCacheOpen(key, expected);
			try {
				while (!this.#disposed && !owner.disposed) {
					const writeBusyBefore = await this.#barrierAndProbeWrite(scopeKey, key);
					if (this.#disposed || owner.disposed) {
						break;
					}
					const barrier = this.#cacheWork.barrier;
					const evictionGen = owner.evictionGen;
					let loaded = await this.#cacheWork.read(key, read);
					if (this.#disposed || owner.disposed) {
						break;
					}
					if (
						barrier === this.#cacheWork.barrier &&
						evictionGen === owner.evictionGen &&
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
					const writeBusy =
						writeBusyBefore ||
						(loaded.record !== undefined && (await this.#barrierAndProbeWrite(scopeKey, key)));
					if (this.#leader) {
						await flushMessages();
					}
					if (this.#disposed || owner.disposed) {
						break;
					}
					// EDGE_CASE: Do not install a record or permit read before a local/cross-tab eviction or suspend/resume.
					if (barrier === this.#cacheWork.barrier && evictionGen === owner.evictionGen) {
						record =
							writeBusy || this.#evictionFailed.has(scopeKey) || invalid(loaded.record)
								? undefined
								: loaded.record;
						owner.cachePermit = loaded.permit;
						break;
					}
				}
			} catch (cause) {
				this.report(cause);
			}
		}
		if (this.#disposed || owner.disposed) {
			if (owner.cacheKey) {
				this.#cacheSaves?.untrackKey(owner.cacheKey);
			}
			return undefined;
		}
		if (record) {
			this.#observeClock(record.savedAt);
		}
		const state = this.#kernel.openWindow({ ...spec, scopeKey, queryKey });
		this.#opening.delete(owner);
		this.#windows.set(state.subId, owner);
		const hydrated = this.#canHydrate(owner, record) ? record : undefined;
		if (owner.cacheKey) {
			this.#cacheSaves?.finishOpen(owner.cacheKey, hydrated);
		}
		this.#kernel.transaction(() => {
			if (hydrated) {
				owner.hydratedSavedAt = hydrated.savedAt ?? 0;
				this.#windowFreshness.set(state.subId, owner.hydratedSavedAt);
				this.#kernel.hydrateFromCache(state.subId, hydrated);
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

	closeWindow(owner: ClientWindow, state: WindowState): void {
		if (owner.cacheKey) {
			this.#cacheSaves?.captureKey(owner.cacheKey, state.subId);
			this.#cacheSaves?.untrackKey(owner.cacheKey);
		}
		this.#windowFreshness.delete(state.subId);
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
		const requestSeq = this.#tickClock();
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
			gen,
			cutGrant: !extend || undefined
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
		const okFrame = successful(response);
		const page = parseSnapshot(okFrame, validated);
		if (attempt.expectedEpoch !== undefined && page.epoch !== attempt.expectedEpoch) {
			throw syncError('Cancelled', 'Initial snapshot belongs to a different epoch.');
		}
		const saveSource: SaveSource = attempt.extend || attempt.explicit ? 'refresh' : 'open';
		const applied = this.#kernel.transaction(() => {
			const ok = extend
				? this.#kernel.applyExtend(subId, gen, page)
				: this.#kernel.applySnapshot(
						subId,
						gen,
						page,
						repairGen,
						okFrame.cutOffered === true,
						attempt.fromRepair,
						okFrame.cutGrant
					);
			if (ok) {
				const freshness = okFrame.snapshotSeq ?? requestSeq;
				this.#observeClock(freshness);
				this.#windowFreshness.set(subId, freshness);
				if (this.role() === 'leader') {
					this.#leader?.broadcastClock();
				}
			}
			this.#snapshotSaveSource = { subId, source: saveSource };
			try {
				this.drain();
			} finally {
				this.#snapshotSaveSource = undefined;
			}
			return ok;
		});
		if (!applied) {
			throw syncError('Conflict', 'Snapshot no longer matches the open window.');
		}
	}

	codec<Schema extends object>(schema: Schema): RuntimeCodec<JsonValue, unknown> {
		let codec = this.#codecs.get(schema);
		if (!codec) {
			// SAFETY: compile accepts any contract schema; the cast only fixes its codec to JSON wire values.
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
					key: scopeKeyFor(feed.name, value)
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
		// SAFETY: Rows are decoded with feed.item, and the type-erased callbacks below take that decoded value.
		const decode = (row: JsonValue) => syncValue(this.codec(feed.item).decode(row)) as never;
		let sort = this.#sorts.get(feed.name);
		if (feed.sort && !sort) {
			const feedSort = feed.sort;
			sort = (row) => feedSort(decode(row));
			this.#sorts.set(feed.name, sort);
		}
		return {
			sort,
			// SAFETY: query is this feed's query; its static type is erased here.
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
					// SAFETY: input is this action's input; its static type is erased here.
					conflictKeys: action.keys?.(params, input as never),
					// SAFETY: The row is decoded with feed.item, which is what feed.key takes.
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
									// SAFETY: Object.create returns any; this only types the copy's target, and feed.item's codec encodes the result.
									const patched = Object.assign(
										Object.create(Object.getPrototypeOf(row)) as Record<string, JsonValue>,
										row,
										fields
									);
									// SAFETY: patched is the decoded row plus the patch fields, which feed.key takes.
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
										// oxlint-disable-next-line code-rules/no-array-copy-chains -- EDGE_CASE: Object.fromEntries keeps a "__proto__" key as an own property.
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
								// SAFETY: input is this action's input; its static type is erased here.
								input as never,
								ctx
							);
						})
				});
				if (tracksLens) {
					this.#lensMutations.set(mutationId, { mutation, missing, coveredLenses: new Set() });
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
		}
	}

	#reconcileLensMutations(): void {
		if (!this.#lensMutations.size) {
			return;
		}
		for (const [id, entry] of this.#lensMutations) {
			const { mutation } = entry;
			if (mutation.state === 'failed' || (mutation.state === 'settled' && !this.#awaitsLens(entry))) {
				this.#lensMutations.delete(id);
			}
		}
		this.#notifyLenses();
	}

	#awaitsLens(entry: LensMutation): boolean {
		for (const window of this.#windows.values()) {
			if (window.awaitsLens(entry)) {
				return true;
			}
		}
		return false;
	}

	get lensRevision(): number {
		return this.#lensRevision;
	}

	#notifyLenses(): void {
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
		window: WindowState,
		replica?: ScopeReplica
	): JsonValue | undefined {
		const prefix = sourceScope.indexOf('\0');
		if (!this.#lensMutations.size || !lens.pick || prefix < 0) {
			return row;
		}
		const scope = sourceScope.slice(prefix + 1);
		for (const entry of this.#lensMutations.values()) {
			if (
				entry.mutation.scopeKey !== scope ||
				entry.mutation.state === 'failed' ||
				coversLensMutation(window, entry, replica)
			) {
				continue;
			}
			row = projectPickRow(row, key, lens.pick, entry.mutation.patchOps, entry.missing.get(key));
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

function coversLensMutation(window: WindowState, entry: LensMutation, replica?: ScopeReplica): boolean {
	if (entry.coveredLenses.has(window.subId)) {
		return true;
	}
	const { ackAt, ackEpoch } = entry.mutation;
	if (ackAt === undefined || window.epoch === undefined) {
		return false;
	}
	if (ackEpoch !== undefined && replica?.pastEpochs.has(ackEpoch)) {
		return true;
	}
	return (ackEpoch === undefined || ackEpoch === window.epoch) && window.at >= ackAt;
}

interface WindowReadAttempt {
	readonly gen: number;
	repairGen: number;
	readonly extend: boolean;
	explicit: boolean;
	fromRepair: boolean;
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
	#lensScopeIds?: readonly string[];
	#lensScopeAt?: number;
	#lensSourceScopes?: Map<string, Set<string>>;
	#state?: WindowState;
	#openError?: SyncError;
	#params: JsonValue = null;
	#pending?: WindowRead;
	#repairTimer?: ReturnType<typeof setTimeout>;
	#repairDelay = 250;
	#disposed = false;
	#permitHold?: Deferred<void>;
	scopeKey?: string;
	cacheKey?: string;
	cachePermit?: CachePermit;
	hydratedSavedAt?: number;
	observedSavedAt = 0;
	evictionGen = 0;

	constructor(client: Client, spec: Awaitable<OpenWindowSpec>, events = false, lens?: AnyLensContract) {
		this.#client = client;
		this.#lens = lens;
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

	holdPermit(): () => void {
		this.#permitHold?.resolve();
		const next = deferred<void>();
		this.#permitHold = next;
		return () => {
			if (this.#permitHold === next) {
				this.#permitHold = undefined;
			}
			next.resolve();
		};
	}

	#clearPermitHold(): void {
		this.#permitHold?.resolve();
		this.#permitHold = undefined;
	}

	#notifyWindowListeners(kind?: 'initial' | 'visibility'): void {
		const notify: Listener[] = [];
		if (kind !== undefined) {
			for (const sub of this.#subscriptions) {
				const listener = sub[kind];
				if (listener) {
					notify.push(listener);
				}
			}
		}
		for (const listener of this.#viewListeners) {
			notify.push(listener);
		}
		this.#client.kernel.enqueueListeners(notify);
	}

	install(state: WindowState): void {
		this.#state = state;
		let visible = this.#hasData();
		this.onDispose(
			this.#client.kernel.subscribeWindowIds(state.subId, () => {
				if (state.status === 'revoked') {
					this.#pending?.task.controller.abort();
					clearTimeout(this.#repairTimer);
					this.#clearPermitHold();
				}
				const next = this.#hasData();
				const visibilityChanged = next !== visible;
				visible = next;
				this.#notifyWindowListeners(visibilityChanged ? 'visibility' : undefined);
			})
		);
		for (const sub of this.#subscriptions) {
			sub.remove = sub.bind(state);
		}
		this.#notifyWindowListeners('initial');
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
		this.#clearPermitHold();
		this.#lensScopeIds = undefined;
		this.#lensSourceScopes = undefined;
		this.#notifyWindowListeners('visibility');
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
			this.#client.closeWindow(this, this.#state);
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

	readonly subscribeIds: Subscribe = (listener) => {
		if (this.#disposed) {
			return () => {};
		}
		this.#viewListeners.add(listener);
		return () => this.#viewListeners.delete(listener);
	};

	readonly subscribeRow = (id: string, listener: Listener) =>
		this.subscribe(
			(state) => this.#client.kernel.subscribeRow(state.scopeKey, id, listener),
			() => {
				if (this.row(id) !== undefined) {
					listener();
				}
			},
			listener
		);

	readonly subscribeAttached = (kind: string, id: string, listener: Listener) =>
		this.subscribe(
			(state) => this.#client.kernel.subscribeAttached(state.scopeKey, kind, id, listener),
			() => {
				if (this.attached(kind, id) !== undefined) {
					listener();
				}
			},
			listener
		);

	#currentLensSourceScopes(
		state: WindowState,
		lens: AnyLensContract,
		replica: ScopeReplica
	): Map<string, Set<string>> {
		if (this.#lensSourceScopes && this.#lensScopeIds === state.ids && this.#lensScopeAt === replica.at) {
			return this.#lensSourceScopes;
		}
		const scopes = new Map<string, Set<string>>();
		for (const id of state.ids) {
			const sourceScope = authoritativeRow(replica, id)?.sourceScope;
			if (!sourceScope) {
				continue;
			}
			const sep = sourceScope.indexOf('\0');
			if (sep < 0) {
				continue;
			}
			const sourceKey = lensSourceKey(lens, id, sourceScope);
			if (sourceKey === undefined) {
				continue;
			}
			const scope = sourceScope.slice(sep + 1);
			let keys = scopes.get(scope);
			if (!keys) {
				keys = new Set();
				scopes.set(scope, keys);
			}
			keys.add(sourceKey);
		}
		this.#lensScopeIds = state.ids;
		this.#lensScopeAt = replica.at;
		this.#lensSourceScopes = scopes;
		return scopes;
	}

	awaitsLens(entry: LensMutation): boolean {
		const lens = this.#lens;
		const state = this.#state;
		if (
			!lens?.pick ||
			!state ||
			!this.#hasData() ||
			state.status === 'revoked' ||
			lens.from.name !== entry.mutation.feedName
		) {
			return false;
		}
		const replica = this.#client.kernel.replica.replicas.get(state.scopeKey);
		if (!replica || !state.ids.length || coversLensMutation(state, entry, replica)) {
			return false;
		}
		const keys = this.#currentLensSourceScopes(state, lens, replica).get(entry.mutation.scopeKey);
		if (!keys) {
			return false;
		}
		for (const key of entry.mutation.writtenKeys) {
			if (keys.has(key)) {
				return true;
			}
		}
		for (const key of entry.missing.keys()) {
			if (keys.has(key)) {
				return true;
			}
		}
		return false;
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
		const key = lensSourceKey(lens, id, source);
		return key === undefined ? row : this.#client.projectLens(lens, source, key, row, state, scope);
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
						() => this.repair({ ...command, adoptRepairGen: undefined }),
						this.#repairDelay
					);
					this.#repairDelay = Math.min(10000, this.#repairDelay * 2);
				}
			});
	}

	async #read(extend: boolean, signal?: AbortSignal): Promise<void> {
		const state = await this.#ready;
		while (this.#permitHold && !this.#disposed && !signal?.aborted) {
			if (signal) {
				await waitForResult(this.#permitHold.promise, signal, 'Window read cancelled.');
			} else {
				await this.#permitHold.promise;
			}
		}
		if (!state || this.#disposed || signal?.aborted || this.#client.kernel.isHeld(state.subId)) {
			throw syncError('Cancelled', 'Window read cancelled.');
		}
		if (state.status === 'revoked') {
			throw state.error ?? syncError('Revoked', 'Window access revoked.');
		}
		if (extend && state.debt && this.hasMore()) {
			await this.#readWindow(state, false, signal);
			return this.#read(true, signal);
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
				if (repair && repair.adoptRepairGen === attempt.repairGen) {
					attempt.repairGen = repairGen;
					attempt.expectedEpoch = repair.expectedEpoch;
					attempt.fromRepair = true;
				}
				if (repair === undefined) {
					attempt.explicit = true;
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
			explicit: repair === undefined,
			fromRepair: repair !== undefined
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
									client.kernel.enqueueListeners(listeners);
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
					client.kernel.enqueueListeners(listeners);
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
		...client.bindHandle(window.dispose),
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
									// SAFETY: The value is decoded with feed.event, so it is the listener's payload; its static type is erased here.
									listener(value as never, event);
								}
							})
							.catch((cause) => client.report(cause));
					} else {
						// SAFETY: The value is decoded with feed.event, so it is the listener's payload; its static type is erased here.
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
		// SAFETY: Every feed.actions entry is an ActionSpec from the contract's action builder; RuntimeAction is that spec with its types erased.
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
					...client.bindHandle(window.dispose),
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
			// SAFETY: With no feed query the window takes only options, so args[0] is WindowOptions | undefined.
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
	const tree: Record<string, (params: never) => ReturnType<typeof bindFeed>> = {};
	for (const [key, feed] of Object.entries(feeds)) {
		tree[key] = <Params>(params: Params) => bindFeed(client, feed, params);
	}
	// SAFETY: tree holds one binding per contract feed, which is the shape ClientTree describes.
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
