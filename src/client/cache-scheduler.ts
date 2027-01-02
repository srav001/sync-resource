import type { CacheAdvanceResult, CachedWindowRecord, ClientCommand } from '../core/client-kernel.ts';
import type { LockAdapter } from '../core/leader.ts';
import { isBoolean, isFiniteNumber, isJsonObject, isString } from '../shared/index.ts';
import type { JsonValue } from '../shared/index.ts';
import type { CacheAdapter, CachePermit, CacheWorkQueue } from './cache.ts';

export type SaveCommand = Extract<ClientCommand, { type: 'saveCache' }>;
export type SaveSource = 'delta' | 'open' | 'refresh';
export type ScheduledSaveCommand = SaveCommand & { readonly source: SaveSource };

const MAX_JSON_DEPTH = 128;

function isCallable(value: unknown): value is (...args: never[]) => unknown {
	return typeof value === 'function';
}

// PERF: Local-register dual 32-bit Math.imul streaming hasher avoids BigInt heap allocations and intermediate JSON strings.
export function recordFingerprint(record: CachedWindowRecord): string {
	let h1 = 0x811c9dc5;
	let h2 = 0x9e3779b9;
	let len = 0;
	const ancestors = new Set<object>();

	function mix(value: number): void {
		len++;
		h1 = Math.imul(h1 ^ value, 0x01000193);
		const m = Math.imul(h2 ^ value, 0x85ebca6b);
		h2 = (m << 13) | (m >>> 19);
	}

	function str(value: string): void {
		if (!isString(value)) {
			throw new TypeError('Expected a JSON string.');
		}
		mix(0x53);
		mix(value.length);
		for (let i = 0; i < value.length; i++) {
			mix(value.charCodeAt(i));
		}
	}

	function num(value: number): void {
		if (!isFiniteNumber(value)) {
			throw new TypeError('Expected a finite JSON number.');
		}
		mix(0x4e);
		// EDGE_CASE: JSON canonicalizes -0 to 0.
		const n = value === 0 ? 0 : value;
		if (Number.isInteger(n) && n >= -0x80000000 && n <= 0x7fffffff) {
			mix(0x49);
			mix(n | 0);
		} else {
			str(String(n));
		}
	}

	function json(value: JsonValue): void {
		if (value === null) {
			mix(0x4c);
		} else if (isString(value)) {
			str(value);
		} else if (isBoolean(value)) {
			mix(value ? 0x54 : 0x46);
		} else if (isFiniteNumber(value)) {
			num(value);
		} else {
			const array = Array.isArray(value);
			if (ancestors.size > MAX_JSON_DEPTH || (!array && !isJsonObject(value)) || ancestors.has(value)) {
				throw new TypeError('Expected a plain JSON value.');
			}
			const proto: unknown = Object.getPrototypeOf(value);
			if (array ? proto !== Array.prototype : proto !== Object.prototype && proto !== null) {
				throw new TypeError('Expected a plain JSON value.');
			}
			if (Object.hasOwn(value, 'toJSON')) {
				const desc = Object.getOwnPropertyDescriptor(value, 'toJSON');
				if (desc && (!Object.hasOwn(desc, 'value') || isCallable(desc.value))) {
					throw new TypeError('Expected a plain JSON value.');
				}
			}
			ancestors.add(value);
			if (array) {
				mix(0x5b);
				mix(value.length);
				for (let i = 0; i < value.length; i++) {
					if (!Object.hasOwn(value, i)) {
						throw new TypeError('Expected a plain JSON array.');
					}
					json(value[i]!);
				}
				mix(0x5d);
			} else {
				const keys = Object.keys(value);
				if (keys.length > 1) {
					keys.sort();
				}
				mix(0x7b);
				mix(keys.length);
				for (let i = 0; i < keys.length; i++) {
					const key = keys[i]!;
					str(key);
					json(value[key]!);
				}
				mix(0x7d);
			}
			ancestors.delete(value);
		}
	}

	function opt(value: JsonValue | undefined): void {
		if (value === undefined) {
			mix(0x55);
		} else {
			mix(0x50);
			json(value);
		}
	}

	function rows(map: Readonly<Record<string, CachedWindowRecord['rows'][string]>>): void {
		if (!isJsonObject(map)) {
			throw new TypeError('Expected cached rows object.');
		}
		const keys = Object.keys(map);
		if (keys.length > 1) {
			keys.sort();
		}
		mix(0x52);
		mix(keys.length);
		for (let i = 0; i < keys.length; i++) {
			const key = keys[i]!;
			const item = map[key];
			if (!isJsonObject(item)) {
				throw new TypeError('Expected cached row object.');
			}
			str(key);
			json(item.row);
			num(item.rev);
			opt(item.sortKey);
			opt(item.sourceScope);
			opt(item.textGenerations);
		}
	}

	const accessGen = record.accessGen ?? 0;
	str(record.contractVersion);
	str(record.principalKey);
	str(record.feedName);
	str(record.scopeKey);
	str(record.queryKey);
	str(record.epoch);
	num(record.checkpoint);
	num(accessGen);
	if (!Array.isArray(record.ids)) {
		throw new TypeError('Expected cached ids array.');
	}
	num(record.ids.length);
	for (let i = 0; i < record.ids.length; i++) {
		str(record.ids[i]!);
	}
	rows(record.rows);
	if (!isJsonObject(record.range)) {
		throw new TypeError('Expected cached range object.');
	}
	opt(record.range.from);
	opt(record.range.to);
	opt(record.range.fromInclusive);
	opt(record.range.toInclusive);
	opt(record.bound);
	str(record.next);
	opt(record.meta);
	if (record.attached === undefined) {
		mix(0x55);
	} else {
		if (!isJsonObject(record.attached)) {
			throw new TypeError('Expected cached attached object.');
		}
		const kinds = Object.keys(record.attached);
		if (kinds.length > 1) {
			kinds.sort();
		}
		num(kinds.length);
		for (let i = 0; i < kinds.length; i++) {
			const kind = kinds[i]!;
			str(kind);
			rows(record.attached[kind]!);
		}
	}
	return `${record.epoch}\0${record.checkpoint}\0${accessGen}\0${len}\0${(h1 >>> 0).toString(36)}_${(h2 >>> 0).toString(36)}`;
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

function safeRecordFingerprint(record: CachedWindowRecord, onError: (cause: unknown) => void): string | undefined {
	try {
		return recordFingerprint(record);
	} catch (cause) {
		onError(cause);
		return undefined;
	}
}

export interface CachePosition {
	readonly accessGen: number;
	readonly epoch: string;
	readonly checkpoint: number;
	readonly savedAt: number;
	readonly rowCount: number;
}

export function recordPosition(record: CachedWindowRecord): CachePosition {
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

function isNewerHydration(pos: CachePosition | undefined, loadedPos: CachePosition): boolean {
	return (
		pos !== undefined &&
		(compareCachePosition(pos, loadedPos) > 0 || (pos.epoch !== loadedPos.epoch && pos.savedAt > loadedPos.savedAt))
	);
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

export type CacheRecordAdvancer = (base: CachedWindowRecord) => CacheAdvanceResult;

export interface CapturedSave {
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
	tracked: number;
	activeWrites: number;
	entry?: CacheSaveEntry;
	inFlight?: ActiveCacheWrite;
	persisted?: PersistedCacheState;
}

interface StoredStateResolution {
	readonly stored?: CachedWindowRecord;
	readonly existingPos?: CachePosition;
	readonly existingFp?: string;
	readonly regressed: boolean;
}

interface AdvancedSaveState {
	readonly record: CachedWindowRecord;
	readonly incomingPos: CachePosition;
	readonly advancedExisting: boolean;
}

export function positionCacheRecord(record: CachedWindowRecord, permit?: CachePermit): CachedWindowRecord {
	if (permit?.minimumAccessGen === undefined || (record.accessGen ?? 0) >= permit.minimumAccessGen) {
		return record;
	}
	return { ...record, accessGen: permit.minimumAccessGen };
}

export interface CacheSchedulerDeps {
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
	readonly capture: (command: ScheduledSaveCommand) => CapturedSave | undefined;
	readonly captureAdvancer: (command: SaveCommand) => CacheRecordAdvancer | undefined;
	readonly advanceRecord: (command: SaveCommand, base: CachedWindowRecord) => CacheAdvanceResult;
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
		if (
			isNewerHydration(slot.persisted?.position, loadedPos) ||
			isNewerHydration(slot.inFlight?.position, loadedPos)
		) {
			return true;
		}
		const entry = slot.entry;
		if (!entry) {
			return false;
		}
		const entryPos =
			entry.state === 'queued' && entry.capture
				? recordPosition(entry.capture.record)
				: this.#deps.position(entry.command);
		return isNewerHydration(entryPos, loadedPos);
	}

	beginOpen(key: string): void {
		this.#slot(key).tracked++;
	}

	finishOpen(key: string, loaded?: CachedWindowRecord): void {
		if (loaded === undefined) {
			return;
		}
		const slot = this.#slot(key);
		const loadedPos = recordPosition(loaded);
		if (slot.persisted !== undefined && compareCachePosition(slot.persisted.position, loadedPos) >= 0) {
			return;
		}
		const fingerprint = safeRecordFingerprint(loaded, this.#deps.onError);
		if (fingerprint !== undefined) {
			slot.persisted = { position: loadedPos, fingerprint };
		}
	}

	untrackKey(key: string): void {
		const slot = this.#slots.get(key);
		if (!slot) {
			return;
		}
		if (slot.tracked > 0) {
			slot.tracked--;
		}
		this.#pruneSlot(key, slot);
	}

	schedule(key: string, incoming: ScheduledSaveCommand): void {
		const slot = this.#slot(key);
		const existing = slot.entry;
		if (existing && this.#tryKeepExisting(existing, incoming)) {
			if (incoming.immediate && existing.state === 'scheduled' && this.#deps.isOwner(key)) {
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
		const incomingPos = promotedRefresh ? this.#deps.position(incoming) : undefined;
		const pendingDelta: PendingDelta | undefined =
			incomingPos !== undefined
				? { command: incoming, accessGen: incomingPos.accessGen, checkpoint: incomingPos.checkpoint }
				: undefined;
		const owned = this.#deps.isOwner(key);
		const persistNonOwner =
			command.source === 'refresh' || (command.source === 'open' && Boolean(this.#deps.locks));
		if (!owned && !persistNonOwner) {
			if (existing?.state !== 'queued' || !existing.capture) {
				this.#demote(slot, existing, command, pendingDelta);
			}
			return;
		}
		if (command.immediate || this.#deps.debounceMs <= 0 || !owned) {
			if (existing) {
				this.#clearTimer(existing);
			}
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
			const currentSlot = this.#slots.get(key);
			const current = currentSlot?.entry;
			if (currentSlot && current?.state === 'scheduled' && current.timer === timer) {
				if (this.#deps.isOwner(key)) {
					this.#enqueue(key, currentSlot, current.command, current.pendingDelta);
				} else {
					this.#demote(currentSlot, current, current.command, current.pendingDelta);
				}
			}
		}, this.#deps.debounceMs);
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

	flushAll(captureNow: boolean): void {
		for (const [key, slot] of this.#slots) {
			if (captureNow && slot.inFlight) {
				this.#captureActive(slot.inFlight);
			}
			const entry = slot.entry;
			if (!entry) {
				continue;
			}
			if (captureNow) {
				this.#captureDelta(entry.pendingDelta);
			}
			if (entry.state !== 'dirty') {
				this.#flushEntry(key, slot, entry, captureNow);
			}
		}
	}

	activeSavedAt(): readonly (readonly [string, number, boolean])[] {
		const out: [string, number, boolean][] = [];
		for (const [key, slot] of this.#slots) {
			if (slot.activeWrites === 0) {
				continue;
			}
			const entry = slot.entry;
			const active = slot.inFlight;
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
			const slot = this.#slots.get(key);
			if (slot) {
				slot.persisted = undefined;
				this.#pruneSlot(key, slot);
			}
		}
	}

	cancelDisposed(scopeKey: string, keys: Iterable<string>, isDisposed: (subId: string) => boolean): void {
		this.clearPersisted(keys);
		for (const [key, slot] of this.#slots) {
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

	prepareEviction(
		scopeKey: string,
		accessGen: number,
		retiredEpoch: string | undefined,
		keys: Iterable<string>
	): void {
		this.clearPersisted(keys);
		for (const [key, slot] of this.#slots) {
			const entry = slot.entry;
			if (!entry) {
				continue;
			}
			if (
				entry.command.scopeKey === scopeKey &&
				(entry.command.accessGen < accessGen ||
					(retiredEpoch !== undefined && entry.command.epoch === retiredEpoch))
			) {
				this.#drop(key, slot, entry);
			} else if (entry.state === 'scheduled') {
				this.#flushEntry(key, slot, entry, false);
			}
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
		if (slot.tracked === 0 && slot.activeWrites === 0 && !slot.entry && !slot.inFlight) {
			this.#slots.delete(key);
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
			!active.ownAdvance
		) {
			active.ownAdvance = this.#deps.captureAdvancer(active.command);
		}
		this.#captureDelta(active.pendingDelta, subId);
	}

	#advanceWith(delta: PendingDelta, base: CachedWindowRecord, permit?: CachePermit): CachedWindowRecord | undefined {
		const result = delta.advance?.(base) ?? this.#deps.advanceRecord(delta.command, base);
		if (result.status === 'advanced') {
			return positionCacheRecord(result.record, permit);
		}
		if (result.status === 'overflow') {
			this.#deps.onRemovalOverflow(delta.command);
		}
		return undefined;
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

	#clearTimer(entry: CacheSaveEntry): void {
		if (entry.state === 'scheduled') {
			clearTimeout(entry.timer);
		}
	}

	#demote(
		slot: CacheKeySlot,
		entry: CacheSaveEntry | undefined,
		command: ScheduledSaveCommand,
		pendingDelta?: PendingDelta
	): void {
		if (entry) {
			this.#clearTimer(entry);
		}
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
		if (slot.persisted === undefined || compareCachePosition(slot.persisted.position, position) <= 0) {
			slot.persisted = { position, fingerprint };
		}
	}

	async #touchFreshness(
		key: string,
		slot: CacheKeySlot,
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
			if (base && compareCachePosition(recordPosition(base), existingPos) === 0) {
				touched = await cache.saveAtomic(
					key,
					{ ...base, savedAt: incomingPos.savedAt },
					this.#deps.version,
					permit
				);
			}
		}
		if (touched) {
			this.#recordPersisted(slot, { ...existingPos, savedAt: incomingPos.savedAt }, existingFp);
			if (!active.teardownAnnounced) {
				this.#deps.onPersisted?.(key, incomingPos.savedAt, false);
			}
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
				entry.ownAdvance = this.#deps.captureAdvancer(entry.command);
			}
			return;
		}
		const capture = this.#deps.capture(entry.command);
		if (!capture) {
			this.#drop(key, slot, entry);
			return;
		}
		const ownAdvance = entry.command.source === 'delta' ? this.#deps.captureAdvancer(entry.command) : undefined;
		if (entry.state === 'queued') {
			entry.capture = capture;
			entry.ownAdvance = ownAdvance;
		} else {
			this.#enqueue(key, slot, entry.command, entry.pendingDelta, capture, ownAdvance);
		}
	}

	async #resolveStoredState(
		key: string,
		slot: CacheKeySlot,
		latest: ScheduledSaveCommand,
		owned: boolean,
		hasCapture: boolean,
		pendingDelta: PendingDelta | undefined
	): Promise<StoredStateResolution | undefined> {
		const stored = this.#deps.locks ? await this.#deps.cache.load(key) : undefined;
		if (this.#deps.locks && stored === undefined && !owned && latest.source === 'open') {
			if (!hasCapture && !slot.entry) {
				this.#demote(slot, undefined, latest, pendingDelta);
			}
			return undefined;
		}
		const persisted = slot.persisted;
		if (stored !== undefined) {
			this.#deps.observeClock(stored.savedAt);
			const existingPos = recordPosition(stored);
			const regressed =
				persisted !== undefined &&
				existingPos.epoch === persisted.position.epoch &&
				existingPos.savedAt < persisted.position.savedAt;
			return { stored, existingPos, regressed };
		}
		if (!this.#deps.locks && persisted !== undefined) {
			return { existingPos: persisted.position, existingFp: persisted.fingerprint, regressed: false };
		}
		return { regressed: false };
	}

	async #maybeAdvanceRecord(
		key: string,
		latest: ScheduledSaveCommand,
		active: ActiveCacheWrite,
		record: CachedWindowRecord,
		incomingPos: CachePosition,
		permit: CachePermit | undefined,
		stored: CachedWindowRecord | undefined,
		existingPos: CachePosition | undefined
	): Promise<AdvancedSaveState | undefined> {
		if (existingPos !== undefined && compareCachePosition(existingPos, incomingPos) > 0) {
			const pending = active.pendingDelta;
			const delta: PendingDelta | undefined =
				pending ??
				(latest.source === 'delta'
					? {
							command: latest,
							accessGen: incomingPos.accessGen,
							checkpoint: incomingPos.checkpoint
						}
					: undefined);
			if (
				!delta ||
				!this.#deps.isCurrent(delta.command) ||
				Math.max(delta.accessGen, permit?.minimumAccessGen ?? delta.accessGen) !== existingPos.accessGen ||
				delta.command.epoch !== existingPos.epoch ||
				delta.checkpoint <= existingPos.checkpoint
			) {
				return undefined;
			}
			const base = stored ?? (await this.#deps.cache.load(key));
			if (!base || compareCachePosition(recordPosition(base), existingPos) !== 0) {
				return undefined;
			}
			// EDGE_CASE: Read active.ownAdvance after awaiting load() because disposal during load() populates it.
			if (!pending) {
				delta.advance = active.ownAdvance;
			}
			const advanced = this.#advanceWith(delta, base, permit);
			if (!advanced) {
				return undefined;
			}
			const nextPos = recordPosition(advanced);
			active.position = nextPos;
			return { record: advanced, incomingPos: nextPos, advancedExisting: true };
		}
		if (active.pendingDelta && this.#deps.isCurrent(active.pendingDelta.command)) {
			const advanced = this.#advanceWith(active.pendingDelta, record, permit);
			if (advanced) {
				const nextPos = recordPosition(advanced);
				active.position = nextPos;
				return { record: advanced, incomingPos: nextPos, advancedExisting: false };
			}
		}
		return { record, incomingPos, advancedExisting: false };
	}

	async #persistOrTouch(
		key: string,
		slot: CacheKeySlot,
		latest: ScheduledSaveCommand,
		active: ActiveCacheWrite,
		state: AdvancedSaveState,
		permit: CachePermit | undefined,
		resolution: StoredStateResolution
	): Promise<void> {
		let { record, incomingPos } = state;
		const { advancedExisting } = state;
		const { stored, existingPos, regressed } = resolution;
		let { existingFp } = resolution;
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
							slot,
							record.scopeKey,
							stored,
							existingPos,
							existingFp,
							incomingPos,
							permit,
							active
						);
					} else if (stored !== undefined) {
						this.#recordPersisted(slot, existingPos, existingFp);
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
			this.#recordPersisted(slot, incomingPos, fingerprint);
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
	}

	#enqueue(
		key: string,
		slot: CacheKeySlot,
		command: ScheduledSaveCommand,
		pendingDelta?: PendingDelta,
		capture?: CapturedSave,
		ownAdvance?: CacheRecordAdvancer
	): void {
		const existing = slot.entry;
		if (existing?.state === 'queued' && this.#replaceQueued(existing, command, pendingDelta, capture, ownAdvance)) {
			return;
		}
		const queued: QueuedCacheEntry = {
			state: 'queued',
			barrier: this.#deps.work.barrier,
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
			const owned = this.#deps.isOwner(key);
			if (!queued.capture && !owned && latest.source === 'delta') {
				this.#demote(slot, queued, latest, queued.pendingDelta);
				return;
			}
			slot.entry = undefined;
			if (!this.#deps.isCurrent(latest)) {
				return;
			}
			const resolved = queued.capture ?? this.#deps.capture(latest);
			if (!resolved) {
				return;
			}
			const incomingPos = recordPosition(resolved.record);
			const active: ActiveCacheWrite = {
				command: latest,
				position: incomingPos,
				phase: 'preparing',
				ownAdvance: queued.ownAdvance,
				pendingDelta: queued.pendingDelta,
				teardownAnnounced: queued.teardownAnnounced
			};
			slot.inFlight = active;
			try {
				const resolution = await this.#resolveStoredState(
					key,
					slot,
					latest,
					owned,
					queued.capture !== undefined,
					active.pendingDelta
				);
				if (!resolution) {
					return;
				}
				const advanced = await this.#maybeAdvanceRecord(
					key,
					latest,
					active,
					resolved.record,
					incomingPos,
					resolved.permit,
					resolution.stored,
					resolution.existingPos
				);
				if (!advanced) {
					return;
				}
				await this.#persistOrTouch(key, slot, latest, active, advanced, resolved.permit, resolution);
			} finally {
				if (slot.inFlight === active) {
					slot.inFlight = undefined;
				}
			}
		};
		this.#deps.work
			.write(key, () =>
				this.#deps.locks ? this.#deps.locks.request(`sync-resource:cache:${key}`, {}, run) : run()
			)
			.catch((cause) => this.#deps.onError(cause))
			.finally(() => {
				slot.activeWrites--;
				this.#pruneSlot(key, slot);
			});
	}
}
