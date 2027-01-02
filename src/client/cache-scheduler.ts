import type { CachedWindowRecord, ClientCommand, ClientKernel } from '../core/client-kernel.ts';
import type { LockAdapter } from '../core/leader.ts';
import { isBoolean, isFiniteNumber, isJsonObject, isJsonValue, isString } from '../shared/index.ts';
import type { JsonArray, JsonObject, SortKey } from '../shared/index.ts';
import { createJsonHasher, hasInvalidToJson } from '../shared/stableJson.ts';
import type { CacheAdapter, CachePermit, CacheWorkQueue } from './cache.ts';

type SaveCommand = Extract<ClientCommand, { type: 'saveCache' }>;
export type SaveSource = 'delta' | 'open' | 'refresh';
type ScheduledSaveCommand = SaveCommand & { readonly source: SaveSource };

export interface WindowCacheMeta {
	readonly permit?: CachePermit;
	readonly freshness?: number;
}

const INVALID = Symbol('invalid');
const REQUIRED_RECORD_STRINGS = [
	'contractVersion',
	'principalKey',
	'feedName',
	'scopeKey',
	'queryKey',
	'epoch',
	'next'
] as const;
const OPTIONAL_RECORD_NUMBERS = ['accessGen', 'savedAt', 'snapshotSeq'] as const;

type ValueGuard<T> = (value: unknown) => value is T;

function own(target: JsonObject | JsonArray, key: string | number): unknown {
	const desc = Object.getOwnPropertyDescriptor(target, key);
	return !desc ? undefined : Object.hasOwn(desc, 'value') ? desc.value : INVALID;
}

function opt<T>(value: unknown, check: ValueGuard<T>): value is T | undefined {
	return value === undefined || check(value);
}

function plainObj(value: unknown): value is JsonObject {
	if (!isJsonObject(value)) {
		return false;
	}
	const proto: unknown = Object.getPrototypeOf(value);
	return (proto === Object.prototype || proto === null) && !hasInvalidToJson(value);
}

function everyOwn<T>(value: unknown, check: ValueGuard<T>): value is JsonObject {
	return plainObj(value) && Object.keys(value).every((key) => check(own(value, key)));
}

function everyIndex<T>(value: unknown, check: ValueGuard<T>): value is JsonArray {
	if (!Array.isArray(value) || Object.getPrototypeOf(value) !== Array.prototype || hasInvalidToJson(value)) {
		return false;
	}
	for (let i = 0; i < value.length; i++) {
		if (!check(own(value, i))) {
			return false;
		}
	}
	return true;
}

function isValidSortKey(value: unknown): value is SortKey {
	return everyIndex(value, (item): item is string | number => isString(item) || isFiniteNumber(item));
}

function isValidCachedRows(value: unknown): value is JsonObject {
	return everyOwn(
		value,
		(item): item is JsonObject =>
			plainObj(item) &&
			isJsonValue(own(item, 'row')) &&
			isFiniteNumber(own(item, 'rev')) &&
			opt(own(item, 'sortKey'), isValidSortKey) &&
			opt(own(item, 'sourceScope'), isString) &&
			opt(own(item, 'textGenerations'), (textGen): textGen is JsonObject => everyOwn(textGen, isFiniteNumber))
	);
}

export function isValidCachedWindowRecord(value: unknown): value is CachedWindowRecord {
	if (
		!plainObj(value) ||
		!isFiniteNumber(own(value, 'checkpoint')) ||
		!REQUIRED_RECORD_STRINGS.every((key) => isString(own(value, key))) ||
		!OPTIONAL_RECORD_NUMBERS.every((key) => opt(own(value, key), isFiniteNumber))
	) {
		return false;
	}
	const rows = own(value, 'rows');
	const range = own(value, 'range');
	return (
		isValidCachedRows(rows) &&
		everyIndex(
			own(value, 'ids'),
			(id): id is string => isString(id) && Object.prototype.propertyIsEnumerable.call(rows, id)
		) &&
		plainObj(range) &&
		opt(own(range, 'from'), isValidSortKey) &&
		opt(own(range, 'to'), isValidSortKey) &&
		opt(own(range, 'fromInclusive'), isBoolean) &&
		opt(own(range, 'toInclusive'), isBoolean) &&
		opt(own(value, 'bound'), isValidSortKey) &&
		opt(own(value, 'meta'), isJsonValue) &&
		opt(own(value, 'attached'), (attached): attached is JsonObject => everyOwn(attached, isValidCachedRows))
	);
}

function sortedKeys<T>(obj: Readonly<Record<string, T>>): string[] {
	const keys = Object.keys(obj);
	if (keys.length > 1) {
		keys.sort();
	}
	return keys;
}

function hashRows(hash: ReturnType<typeof createJsonHasher>, rows: CachedWindowRecord['rows']): void {
	if (!isJsonObject(rows)) {
		throw new TypeError('Expected cached rows object.');
	}
	const keys = sortedKeys(rows);
	hash.write(`R${keys.length}\0`);
	for (let i = 0; i < keys.length; i++) {
		const key = keys[i]!;
		const item = rows[key];
		if (!isJsonObject(item)) {
			throw new TypeError('Expected cached row object.');
		}
		hash.json(key);
		hash.json(item.row);
		hash.json(item.rev);
		hash.opt(item.sortKey);
		hash.opt(item.sourceScope);
		hash.opt(item.textGenerations);
	}
}

export function recordFingerprint(record: CachedWindowRecord): string {
	if (record.savedAt !== undefined && !isFiniteNumber(record.savedAt)) {
		throw new TypeError('Expected finite cached savedAt.');
	}
	const accessGen = record.accessGen ?? 0;
	const hash = createJsonHasher();
	hash.json(record.contractVersion);
	hash.json(record.principalKey);
	hash.json(record.feedName);
	hash.json(record.scopeKey);
	hash.json(record.queryKey);
	hash.json(record.epoch);
	hash.json(record.checkpoint);
	hash.json(accessGen);
	hash.json(record.ids);
	hashRows(hash, record.rows);
	if (!isJsonObject(record.range)) {
		throw new TypeError('Expected cached range object.');
	}
	hash.opt(record.range.from);
	hash.opt(record.range.to);
	hash.opt(record.range.fromInclusive);
	hash.opt(record.range.toInclusive);
	hash.opt(record.bound);
	hash.json(record.next);
	hash.opt(record.meta);
	if (record.attached === undefined) {
		hash.write('\x01');
	} else {
		if (!isJsonObject(record.attached)) {
			throw new TypeError('Expected cached attached object.');
		}
		const kinds = sortedKeys(record.attached);
		hash.write(`A${kinds.length}\0`);
		for (let i = 0; i < kinds.length; i++) {
			const kind = kinds[i]!;
			hash.json(kind);
			hashRows(hash, record.attached[kind]!);
		}
	}
	return `${record.epoch}\0${record.checkpoint}\0${accessGen}\0${hash.digest()}`;
}

let pendingFlush: Promise<void> | undefined;

export function resetMessageFlush(): void {
	pendingFlush = undefined;
}

export function flushMessages(): Promise<void> {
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
function compareCachePosition(a: CachePosition, b: CachePosition): number {
	return a.accessGen !== b.accessGen
		? a.accessGen - b.accessGen
		: a.epoch !== b.epoch
			? -1
			: a.savedAt - b.savedAt || a.checkpoint - b.checkpoint || a.rowCount - b.rowCount;
}

function isNewerHydration(pos: CachePosition | undefined, loadedPos: CachePosition): boolean {
	return (
		pos !== undefined &&
		(compareCachePosition(pos, loadedPos) > 0 || (pos.epoch !== loadedPos.epoch && pos.savedAt > loadedPos.savedAt))
	);
}

type CacheRecordAdvancer = NonNullable<ReturnType<ClientKernel['captureCacheAdvancer']>>;

interface CapturedSave {
	readonly record: CachedWindowRecord;
	readonly permit?: CachePermit;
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
	ownAdvance?: CacheRecordAdvancer;
	pendingDelta?: PendingDelta;
	teardownAnnounced?: boolean;
}

type QueuedCacheEntry = {
	readonly state: 'queued';
	readonly barrier: Promise<void>;
	command: ScheduledSaveCommand;
	capture?: CapturedSave;
	ownAdvance?: CacheRecordAdvancer;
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

interface PersistedCacheState {
	readonly position: CachePosition;
	readonly fingerprint: string;
}

interface CacheKeySlot {
	scopeKey?: string;
	tracked: number;
	activeWrites: number;
	entry?: CacheSaveEntry;
	inFlight?: ActiveCacheWrite;
	persisted?: PersistedCacheState;
}

function effectiveAccessGen(accessGen = 0, permit?: CachePermit): number {
	return Math.max(accessGen, permit?.minimumAccessGen ?? 0);
}

function positionCacheRecord(record: CachedWindowRecord, permit?: CachePermit, savedAt?: number): CachedWindowRecord {
	const accessGen = effectiveAccessGen(record.accessGen, permit);
	const setGen = accessGen !== (record.accessGen ?? 0);
	const setAt = savedAt !== undefined && savedAt !== record.savedAt;
	return !setGen && !setAt ? record : { ...record, ...(setGen && { accessGen }), ...(setAt && { savedAt }) };
}

interface CacheSchedulerDeps {
	readonly kernel: ClientKernel;
	readonly cache: CacheAdapter;
	readonly work: CacheWorkQueue;
	readonly locks?: LockAdapter;
	readonly version: string;
	readonly principalKey: string;
	readonly debounceMs: number;
	readonly isOwner: (key: string) => boolean;
	readonly windowCache: (subId: string) => WindowCacheMeta | undefined;
	readonly observeClock: (savedAt?: number) => void;
	readonly onRemovalOverflow: (command: SaveCommand) => void;
	readonly onPersisted?: (key: string, savedAt: number, snapshot: boolean) => void;
	readonly onPersistedSnapshot?: (key: string, savedAt: number) => void;
	readonly onError: (cause: unknown) => void;
}

export class CacheSaveScheduler {
	readonly #slots = new Map<string, CacheKeySlot>();
	readonly #deps: CacheSchedulerDeps;

	constructor(deps: CacheSchedulerDeps) {
		this.#deps = deps;
	}

	isStaleHydration(key: string, loaded: CachedWindowRecord): boolean {
		const slot = this.#slots.get(key);
		if (!slot) {
			return false;
		}
		const loadedPos = recordPosition(loaded);
		return (
			isNewerHydration(slot.persisted?.position, loadedPos) ||
			isNewerHydration(slot.inFlight?.position, loadedPos) ||
			(slot.entry !== undefined &&
				isNewerHydration(
					slot.entry.state === 'queued' && slot.entry.capture
						? recordPosition(slot.entry.capture.record)
						: this.#position(slot.entry.command),
					loadedPos
				))
		);
	}

	beginOpen(key: string, scopeKey: string): void {
		const slot = this.#slot(key);
		slot.scopeKey = scopeKey;
		slot.tracked++;
	}

	fingerprint(loaded: CachedWindowRecord): string | undefined {
		return this.#fingerprint(loaded);
	}

	finishOpen(key: string, loaded: CachedWindowRecord, fingerprint: string): void {
		const slot = this.#slot(key);
		slot.scopeKey = loaded.scopeKey;
		const loadedPos = recordPosition(loaded);
		if (!slot.persisted || compareCachePosition(slot.persisted.position, loadedPos) < 0) {
			slot.persisted = { position: loadedPos, fingerprint };
		}
	}

	untrackKey(key: string): void {
		const slot = this.#slots.get(key);
		if (slot) {
			if (slot.tracked > 0) {
				slot.tracked--;
			}
			this.#pruneSlot(key, slot);
		}
	}

	schedule(key: string, incoming: ScheduledSaveCommand): void {
		const deps = this.#deps;
		const slot = this.#slot(key);
		slot.scopeKey = incoming.scopeKey;
		const existing = slot.entry;
		if (existing && this.#tryKeepExisting(existing, incoming)) {
			if (incoming.immediate && existing.state === 'scheduled' && deps.isOwner(key)) {
				this.#flushEntry(key, slot, existing, false);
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
		const incomingPos = promotedRefresh ? this.#position(incoming) : undefined;
		const pendingDelta = incomingPos && {
			command: incoming,
			accessGen: incomingPos.accessGen,
			checkpoint: incomingPos.checkpoint
		};
		const owned = deps.isOwner(key);
		const persistNonOwner = command.source === 'refresh' || (command.source === 'open' && Boolean(deps.locks));
		if (!owned && !persistNonOwner) {
			if (existing?.state !== 'queued' || !existing.capture) {
				this.#demote(slot, existing, command, pendingDelta);
			}
			return;
		}
		if (command.immediate || deps.debounceMs <= 0 || !owned) {
			this.#clearTimer(existing);
			this.#enqueue(key, slot, command, pendingDelta);
			return;
		}
		if (existing?.state === 'queued') {
			if (this.#replaceQueued(existing, command, pendingDelta)) {
				return;
			}
			slot.entry = undefined;
		} else if (existing?.state === 'scheduled') {
			existing.command = command;
			existing.pendingDelta = pendingDelta;
			return;
		}
		const timer = setTimeout(() => {
			const current = slot.entry;
			if (this.#slots.get(key) === slot && current?.state === 'scheduled' && current.timer === timer) {
				if (deps.isOwner(key)) {
					this.#enqueue(key, slot, current.command, current.pendingDelta);
				} else {
					this.#demote(slot, current, current.command, current.pendingDelta);
				}
			}
		}, deps.debounceMs);
		slot.entry = { state: 'scheduled', timer, command, pendingDelta };
	}

	setOwned(key: string, owned: boolean): void {
		const slot = this.#slots.get(key);
		const existing = slot?.entry;
		if (!slot || !existing) {
			return;
		}
		if (owned) {
			if (existing.state === 'dirty') {
				this.#enqueue(key, slot, { ...existing.command, immediate: true }, existing.pendingDelta);
			}
		} else if (
			existing.state === 'scheduled' ||
			(existing.state === 'queued' && !existing.capture && existing.command.source === 'delta')
		) {
			this.#demote(slot, existing, existing.command, existing.pendingDelta);
		}
	}

	captureKey(key: string, subId: string): void {
		const slot = this.#slots.get(key);
		if (!slot) {
			return;
		}
		if (slot.inFlight) {
			this.#captureActive(slot.inFlight, subId);
		}
		const entry = slot.entry;
		if (!entry) {
			return;
		}
		this.#captureDelta(entry.pendingDelta, subId);
		if (entry.command.subId !== subId) {
			return;
		}
		if (entry.state === 'dirty') {
			this.#drop(key, slot, entry);
		} else {
			this.#flushEntry(key, slot, entry, true);
		}
	}

	flushAll(captureNow: boolean, onActive?: (key: string, savedAt: number, snapshot: boolean) => void): void {
		for (const [key, slot] of this.#slots) {
			if (captureNow && slot.inFlight) {
				this.#captureActive(slot.inFlight);
			}
			const entry = slot.entry;
			if (entry) {
				if (captureNow) {
					this.#captureDelta(entry.pendingDelta);
				}
				if (entry.state !== 'dirty') {
					this.#flushEntry(key, slot, entry, captureNow);
				}
			}
			if (onActive && slot.activeWrites) {
				const next = slot.entry;
				const active = slot.inFlight;
				const target = next?.state === 'queued' && next.capture ? next : active;
				const savedAt = target === next ? next?.capture?.record.savedAt : active?.position.savedAt;
				if (target && savedAt !== undefined && !target.teardownAnnounced) {
					target.teardownAnnounced = true;
					onActive(key, savedAt, target.command.source !== 'delta');
				}
			}
		}
	}

	cancelDisposed(scopeKey: string, isDisposed: (subId: string) => boolean): void {
		for (const [key, slot] of this.#slots) {
			if (slot.scopeKey === scopeKey) {
				slot.persisted = undefined;
				this.#pruneSlot(key, slot);
			}
			const entry = slot.entry;
			if (entry && entry.command.scopeKey === scopeKey && isDisposed(entry.command.subId)) {
				this.#drop(key, slot, entry);
			}
		}
	}

	clearAllPersisted(): void {
		for (const [key, slot] of this.#slots) {
			slot.persisted = undefined;
			this.#pruneSlot(key, slot);
		}
	}

	prepareEviction(scopeKey: string, accessGen: number, retiredEpoch: string | undefined): void {
		for (const [key, slot] of this.#slots) {
			if (slot.scopeKey === scopeKey) {
				slot.persisted = undefined;
			}
			const entry = slot.entry;
			if (
				entry &&
				entry.command.scopeKey === scopeKey &&
				(entry.command.accessGen < accessGen ||
					(retiredEpoch !== undefined && entry.command.epoch === retiredEpoch))
			) {
				this.#drop(key, slot, entry);
			} else if (entry?.state === 'scheduled') {
				this.#flushEntry(key, slot, entry, false);
			} else if (slot.scopeKey === scopeKey) {
				this.#pruneSlot(key, slot);
			}
		}
	}

	#isCurrent(command: SaveCommand): boolean {
		return this.#deps.kernel.scopeAccessGen(command.scopeKey) === command.accessGen;
	}

	#position(command: SaveCommand): CachePosition | undefined {
		const pos = this.#deps.kernel.windowCachePosition(command.subId, command);
		if (!pos) {
			return undefined;
		}
		const meta = this.#deps.windowCache(command.subId);
		return {
			accessGen: effectiveAccessGen(pos.accessGen, meta?.permit),
			epoch: pos.epoch,
			checkpoint: pos.checkpoint,
			savedAt: meta?.freshness ?? 0,
			rowCount: pos.rowCount
		};
	}

	#capture(command: SaveCommand): CapturedSave | undefined {
		const record = this.#deps.kernel.exportCacheRecord(command.subId, this.#deps.principalKey, command);
		if (!record) {
			return undefined;
		}
		const meta = this.#deps.windowCache(command.subId);
		return { record: positionCacheRecord(record, meta?.permit, meta?.freshness), permit: meta?.permit };
	}

	#captureAdvancer(command: SaveCommand): CacheRecordAdvancer | undefined {
		return this.#deps.kernel.captureCacheAdvancer(command.subId, this.#deps.principalKey, command);
	}

	#fingerprint(record: CachedWindowRecord): string | undefined {
		try {
			return recordFingerprint(record);
		} catch (cause) {
			this.#deps.onError(cause);
			return undefined;
		}
	}

	#slot(key: string): CacheKeySlot {
		let slot = this.#slots.get(key);
		if (!slot) {
			slot = { tracked: 0, activeWrites: 0 };
			this.#slots.set(key, slot);
		}
		return slot;
	}

	#pruneSlot(key: string, slot: CacheKeySlot): void {
		if (!slot.tracked && !slot.activeWrites && !slot.entry && !slot.inFlight) {
			this.#slots.delete(key);
		}
	}

	#captureDelta(delta: PendingDelta | undefined, subId?: string): void {
		if (delta && (subId === undefined || delta.command.subId === subId) && !delta.advance) {
			delta.advance = this.#captureAdvancer(delta.command);
		}
	}

	#captureActive(active: ActiveCacheWrite, subId?: string): void {
		if (active.phase === 'committing') {
			return;
		}
		if (
			(subId === undefined || active.command.subId === subId) &&
			active.command.source === 'delta' &&
			!active.ownAdvance
		) {
			active.ownAdvance = this.#captureAdvancer(active.command);
		}
		this.#captureDelta(active.pendingDelta, subId);
	}

	#advanceWith(delta: PendingDelta, base: CachedWindowRecord, permit?: CachePermit): CachedWindowRecord | undefined {
		const result =
			delta.advance?.(base) ??
			this.#deps.kernel.advanceCachedRecord(delta.command.subId, this.#deps.principalKey, base, delta.command);
		if (result.status === 'advanced') {
			return positionCacheRecord(result.record, permit);
		}
		if (result.status === 'overflow') {
			this.#deps.onRemovalOverflow(delta.command);
		}
		return undefined;
	}

	#tryKeepExisting(existing: CacheSaveEntry, incoming: ScheduledSaveCommand): boolean {
		const incomingPos = this.#position(incoming);
		let existingPos: CachePosition | undefined;
		if (existing.state === 'queued' && existing.capture) {
			if (!incomingPos) {
				return true;
			}
			existingPos = recordPosition(existing.capture.record);
		} else if (existing.command.subId !== incoming.subId && incomingPos) {
			existingPos = this.#position(existing.command);
		}
		if (!existingPos || !incomingPos || compareCachePosition(existingPos, incomingPos) <= 0) {
			return false;
		}
		if (
			incoming.source === 'delta' &&
			existingPos.accessGen === incomingPos.accessGen &&
			existingPos.epoch === incomingPos.epoch &&
			incomingPos.checkpoint > existingPos.checkpoint &&
			incomingPos.checkpoint >= (existing.pendingDelta?.checkpoint ?? -1)
		) {
			existing.pendingDelta = {
				command: incoming,
				accessGen: incomingPos.accessGen,
				checkpoint: incomingPos.checkpoint
			};
		}
		return true;
	}

	#clearTimer(entry?: CacheSaveEntry): void {
		if (entry?.state === 'scheduled') {
			clearTimeout(entry.timer);
		}
	}

	#demote(
		slot: CacheKeySlot,
		entry: CacheSaveEntry | undefined,
		command: ScheduledSaveCommand,
		pendingDelta?: PendingDelta
	): void {
		this.#clearTimer(entry);
		slot.entry = { state: 'dirty', command, pendingDelta };
	}

	#drop(key: string, slot: CacheKeySlot, entry: CacheSaveEntry): void {
		this.#clearTimer(entry);
		if (slot.entry === entry) {
			slot.entry = undefined;
		}
		this.#pruneSlot(key, slot);
	}

	#replaceQueued(
		entry: QueuedCacheEntry,
		command: ScheduledSaveCommand,
		pendingDelta?: PendingDelta,
		capture?: CapturedSave,
		ownAdvance?: CacheRecordAdvancer
	): boolean {
		if (entry.barrier !== this.#deps.work.barrier) {
			return false;
		}
		entry.command = command;
		entry.capture = capture;
		entry.ownAdvance = ownAdvance;
		entry.pendingDelta = pendingDelta;
		entry.teardownAnnounced = false;
		return true;
	}

	#recordPersisted(slot: CacheKeySlot, position: CachePosition, fingerprint: string): void {
		if (!slot.persisted || compareCachePosition(slot.persisted.position, position) <= 0) {
			slot.persisted = { position, fingerprint };
		}
	}

	#flushEntry(
		key: string,
		slot: CacheKeySlot,
		entry: Exclude<CacheSaveEntry, { readonly state: 'dirty' }>,
		captureNow: boolean
	): void {
		this.#clearTimer(entry);
		if (!captureNow) {
			if (entry.state === 'scheduled') {
				this.#enqueue(key, slot, entry.command, entry.pendingDelta);
			}
			return;
		}
		if (entry.state === 'queued' && entry.capture) {
			if (entry.command.source === 'delta' && !entry.ownAdvance) {
				entry.ownAdvance = this.#captureAdvancer(entry.command);
			}
			return;
		}
		const capture = this.#capture(entry.command);
		if (!capture) {
			this.#drop(key, slot, entry);
			return;
		}
		const ownAdvance = entry.command.source === 'delta' ? this.#captureAdvancer(entry.command) : undefined;
		if (entry.state === 'queued') {
			entry.capture = capture;
			entry.ownAdvance = ownAdvance;
		} else {
			this.#enqueue(key, slot, entry.command, entry.pendingDelta, capture, ownAdvance);
		}
	}

	#enqueue(
		key: string,
		slot: CacheKeySlot,
		command: ScheduledSaveCommand,
		pendingDelta?: PendingDelta,
		capture?: CapturedSave,
		ownAdvance?: CacheRecordAdvancer
	): void {
		const deps = this.#deps;
		const existing = slot.entry;
		if (existing?.state === 'queued' && this.#replaceQueued(existing, command, pendingDelta, capture, ownAdvance)) {
			return;
		}
		const queued: QueuedCacheEntry = {
			state: 'queued',
			barrier: deps.work.barrier,
			command,
			capture,
			ownAdvance,
			pendingDelta
		};
		slot.entry = queued;
		slot.activeWrites++;
		const run = async () => {
			if (slot.entry !== queued) {
				return;
			}
			const latest = queued.command;
			const owned = deps.isOwner(key);
			if (!queued.capture && !owned && latest.source === 'delta') {
				this.#demote(slot, queued, latest, queued.pendingDelta);
				return;
			}
			slot.entry = undefined;
			if (!this.#isCurrent(latest)) {
				return;
			}
			const resolved = queued.capture ?? this.#capture(latest);
			if (!resolved) {
				return;
			}
			let { record } = resolved;
			const { permit } = resolved;
			let incomingPos = recordPosition(record);
			const active: ActiveCacheWrite = {
				command: latest,
				position: incomingPos,
				phase: 'preparing',
				ownAdvance: queued.ownAdvance,
				pendingDelta: queued.pendingDelta,
				teardownAnnounced: queued.teardownAnnounced
			};
			slot.inFlight = active;
			const setRecord = (next: CachedWindowRecord) => {
				record = next;
				incomingPos = active.position = recordPosition(next);
			};
			const announce = (snapshot: boolean) => {
				if (!active.teardownAnnounced) {
					deps.onPersisted?.(key, incomingPos.savedAt, snapshot);
				}
			};
			try {
				const { cache, locks, version, principalKey } = deps;
				const loadValid = async () => {
					const loaded = await cache.load(key);
					if (loaded !== undefined && !isValidCachedWindowRecord(loaded)) {
						deps.onError(new TypeError('Invalid cached window record.'));
						return undefined;
					}
					return loaded;
				};
				const stored = locks ? await loadValid() : undefined;
				if (locks && stored === undefined && !owned && latest.source === 'open') {
					if (!queued.capture && !slot.entry) {
						this.#demote(slot, undefined, latest, active.pendingDelta);
					}
					return;
				}
				const loadBase = async (pos: CachePosition) => {
					const base = stored ?? (await loadValid());
					return base && compareCachePosition(recordPosition(base), pos) === 0 ? base : undefined;
				};
				const persisted = slot.persisted;
				let existingPos: CachePosition | undefined;
				let existingFp: string | undefined;
				let regressed = false;
				if (stored !== undefined) {
					deps.observeClock(stored.savedAt);
					existingPos = recordPosition(stored);
					regressed =
						persisted !== undefined &&
						existingPos.epoch === persisted.position.epoch &&
						existingPos.savedAt < persisted.position.savedAt;
				} else if (!locks && persisted) {
					existingPos = persisted.position;
					existingFp = persisted.fingerprint;
				}

				let advancedExisting = false;
				if (existingPos && compareCachePosition(existingPos, incomingPos) > 0) {
					const pending = active.pendingDelta;
					const delta: PendingDelta | undefined =
						pending ??
						(latest.source === 'delta'
							? { command: latest, accessGen: incomingPos.accessGen, checkpoint: incomingPos.checkpoint }
							: undefined);
					if (
						!delta ||
						!this.#isCurrent(delta.command) ||
						effectiveAccessGen(delta.accessGen, permit) !== existingPos.accessGen ||
						delta.command.epoch !== existingPos.epoch ||
						delta.checkpoint <= existingPos.checkpoint
					) {
						return;
					}
					const base = await loadBase(existingPos);
					if (!base) {
						return;
					}
					// EDGE_CASE: Read active.ownAdvance after awaiting load() because disposal during load() populates it.
					if (!pending) {
						delta.advance = active.ownAdvance;
					}
					const advanced = this.#advanceWith(delta, base, permit);
					if (!advanced) {
						return;
					}
					setRecord(advanced);
					advancedExisting = true;
				} else if (active.pendingDelta && this.#isCurrent(active.pendingDelta.command)) {
					const advanced = this.#advanceWith(active.pendingDelta, record, permit);
					if (advanced) {
						setRecord(advanced);
					}
				}

				const fingerprint = this.#fingerprint(record);
				if (fingerprint === undefined) {
					return;
				}
				if (existingPos) {
					if (
						stored &&
						existingPos.accessGen === incomingPos.accessGen &&
						existingPos.epoch === incomingPos.epoch &&
						existingPos.checkpoint === incomingPos.checkpoint &&
						existingPos.rowCount === incomingPos.rowCount
					) {
						existingFp = this.#fingerprint(stored);
					}
					const cmp = compareCachePosition(existingPos, incomingPos);
					const skip =
						cmp > 0 ||
						(existingFp === fingerprint
							? !(latest.source === 'refresh' || regressed) || existingPos.savedAt >= incomingPos.savedAt
							: cmp >= 0);
					if (skip) {
						if (existingFp !== undefined) {
							if (existingFp === fingerprint && incomingPos.savedAt > existingPos.savedAt) {
								active.phase = 'committing';
								let touched = false;
								if (cache.touchSavedAt) {
									const { epoch, accessGen, checkpoint, savedAt: fromSavedAt } = existingPos;
									touched = await cache.touchSavedAt(
										key,
										{
											contractVersion: version,
											principalKey,
											scopeKey: record.scopeKey,
											epoch,
											accessGen,
											checkpoint,
											fromSavedAt,
											savedAt: incomingPos.savedAt
										},
										permit
									);
								} else {
									const base = await loadBase(existingPos);
									if (base) {
										touched = await cache.saveAtomic(
											key,
											{ ...base, savedAt: incomingPos.savedAt },
											version,
											permit
										);
									}
								}
								if (touched) {
									this.#recordPersisted(
										slot,
										{ ...existingPos, savedAt: incomingPos.savedAt },
										existingFp
									);
									announce(false);
								}
							} else if (stored) {
								this.#recordPersisted(slot, existingPos, existingFp);
							}
						}
						return;
					}
				}
				if (!advancedExisting && existingPos && incomingPos.savedAt <= existingPos.savedAt) {
					const savedAt = existingPos.savedAt + 1;
					deps.observeClock(savedAt);
					setRecord({ ...record, savedAt });
				}
				active.phase = 'committing';
				if (await cache.saveAtomic(key, record, version, permit)) {
					this.#recordPersisted(slot, incomingPos, fingerprint);
					announce(latest.source !== 'delta');
					if (
						!advancedExisting &&
						(latest.source === 'refresh' || (latest.source === 'open' && stored !== undefined))
					) {
						deps.onPersistedSnapshot?.(key, incomingPos.savedAt);
					}
				}
			} finally {
				if (slot.inFlight === active) {
					slot.inFlight = undefined;
				}
			}
		};
		deps.work
			.write(key, () => (deps.locks ? deps.locks.request(`sync-resource:cache:${key}`, {}, run) : run()))
			.catch((cause) => deps.onError(cause))
			.finally(() => {
				slot.activeWrites--;
				this.#pruneSlot(key, slot);
			});
	}
}
