import {
	applyAppendToRope,
	compareSortKeys,
	createRope,
	flattenRope,
	inRange,
	isJsonObject,
	isString
} from '../shared/index.ts';
import type { DeltaBody, DeltaOp, JsonValue, SortKey, SortRange, SyncError, TextRope } from '../shared/index.ts';

export interface RowRecord {
	readonly key: string;
	readonly row: JsonValue;
	readonly rev: number;
	readonly sortKey?: SortKey;
	readonly sourceScope?: string;
	readonly ropes?: ReadonlyMap<string, TextRope>;
	readonly textGenerations?: Map<string, number> | Readonly<Record<string, number>>;
}

export interface AttachedRecord {
	readonly kind: string;
	readonly key: string;
	readonly row: JsonValue;
	readonly rev: number;
	refs: number;
}

export type WindowStatus = 'idle' | 'loading' | 'live' | 'repairing' | 'revoked';

export type WindowDataState = 'none' | 'cached' | 'live';

export interface WindowState {
	readonly subId: string;
	gen: number;
	readonly feedName: string;
	readonly scopeKey: string;
	readonly queryKey: string;
	readonly query?: JsonValue;
	readonly isValue: boolean;
	readonly limit?: number;
	readonly after?: string;
	ids: readonly string[];
	range: SortRange;
	bound?: SortKey;
	next: string;
	meta?: JsonValue;
	readonly attachedRefs: Map<string, Set<string>>;
	epoch?: string;
	at: number;
	pageAt: number;
	ignoredDeltaAt?: number;
	removedRevs?: Map<string, number>;
	removedOverflowAt?: number;
	readonly debt: boolean;
	status: WindowStatus;
	dataState: WindowDataState;
	error?: SyncError;
	config?: ReplicaFeedConfig;
	repairGen: number;
	readonly authorized: boolean;
}

export interface WindowSpec extends Pick<
	WindowState,
	'subId' | 'gen' | 'feedName' | 'scopeKey' | 'queryKey' | 'query' | 'isValue' | 'limit' | 'after'
> {}

export interface ScopeReplica {
	readonly feedName: string;
	readonly scopeKey: string;
	readonly isValue: boolean;
	epoch?: string;
	at: number;
	readonly rows: Map<string, RowRecord>;
	readonly overlayRows: Map<string, RowRecord | null>;
	readonly pastEpochs: Set<string>;
	readonly tombstones: Map<string, { rev: number; at: number }>;
	valueAbsentAt?: number;
	prunedThrough: number;
	readonly rowRevisions: Map<string, number>;
	readonly attached: Map<string, Map<string, AttachedRecord>>;
	readonly windows: Map<string, WindowState>;
	valueRow?: RowRecord;
}

export interface ReplicaFeedConfig {
	readonly sort?: (row: JsonValue) => SortKey;
	readonly match?: (query: JsonValue | undefined, row: JsonValue) => boolean | 'server-filtered';
}

export interface Snapshot {
	readonly epoch: string;
	readonly at: number;
	readonly items: readonly RowRecord[];
	readonly range?: SortRange;
	readonly bound?: SortKey;
	readonly next?: string;
	readonly meta?: JsonValue;
	readonly attached?: Readonly<Record<string, readonly RowRecord[]>>;
	readonly includedMutations?: readonly string[];
}

export interface AttachedKey {
	readonly kind: string;
	readonly key: string;
}

export interface ReplicaChanges {
	readonly needsRepair: boolean;
	readonly coveredMutations: readonly string[];
	readonly changedRowKeys: ReadonlySet<string>;
	readonly changedAttached: readonly AttachedKey[];
	readonly changedWindows: ReadonlySet<string>;
}

class Changes implements ReplicaChanges {
	readonly changedRowKeys = new Set<string>();
	readonly changedAttached: AttachedKey[] = [];
	readonly changedWindows = new Set<string>();
	coveredMutations: readonly string[] = [];
	needsRepair = false;
}

export const VALUE_KEY = '$value';

const windowMembership = new WeakMap<readonly string[], ReadonlySet<string>>();

export function windowMembers(ids: readonly string[]): ReadonlySet<string> {
	let members = windowMembership.get(ids);
	if (!members) {
		members = new Set(ids);
		windowMembership.set(ids, members);
	}
	return members;
}

function compareWindowRows(a: string, b: string, left?: SortKey, right?: SortKey): number {
	return left && right
		? compareSortKeys(left, right) || (a < b ? -1 : Number(a !== b))
		: Number(!left) - Number(!right);
}

export function flattenRow(record: RowRecord): JsonValue {
	if (!record.ropes?.size || !isJsonObject(record.row)) {
		return record.row;
	}
	const out = { ...record.row };
	for (const [field, rope] of record.ropes) {
		const value = flattenRope(rope);
		if (field === '__proto__') {
			Object.defineProperty(out, field, { value, enumerable: true, writable: true, configurable: true });
		} else {
			out[field] = value;
		}
	}
	return out;
}

export function authoritativeRow(replica: ScopeReplica, key: string): RowRecord | undefined {
	return replica.isValue ? (key === VALUE_KEY ? replica.valueRow : undefined) : replica.rows.get(key);
}

let rowRevision = 0;

export function bumpRow(replica: ScopeReplica, key: string): void {
	if (authoritativeRow(replica, key) || replica.overlayRows.has(key)) {
		replica.rowRevisions.set(key, ++rowRevision);
	} else {
		replica.rowRevisions.delete(key);
	}
}

export function sameIds(a: readonly string[], b: readonly string[]): boolean {
	return a === b || (a.length === b.length && a.every((key, index) => key === b[index]));
}

export function markLive(window: WindowState): void {
	window.dataState = 'live';
	window.status = 'live';
	window.error = undefined;
}

function discardWindowData(window: WindowState): void {
	window.ids = [];
	window.meta = undefined;
	window.bound = undefined;
	window.range = {};
	window.next = 'end';
	window.dataState = 'none';
	window.ignoredDeltaAt = undefined;
	window.removedRevs = undefined;
	window.removedOverflowAt = undefined;
}

function repair(window: WindowState): void {
	window.repairGen++;
	window.status = 'repairing';
	window.ignoredDeltaAt = undefined;
	window.removedRevs = undefined;
	window.removedOverflowAt = undefined;
}

function sameSortKey(a?: SortKey, b?: SortKey): boolean {
	return a === b || (a !== undefined && b !== undefined && compareSortKeys(a, b) === 0);
}

function sameSortRange(a: SortRange, b: SortRange): boolean {
	return (
		sameSortKey(a.from, b.from) &&
		sameSortKey(a.to, b.to) &&
		(a.fromInclusive ?? true) === (b.fromInclusive ?? true) &&
		(a.toInclusive ?? true) === (b.toInclusive ?? true)
	);
}

export function createWindow(spec: WindowSpec): WindowState {
	return {
		...spec,
		ids: [],
		range: {},
		next: 'end',
		attachedRefs: new Map(),
		at: 0,
		pageAt: 0,
		get debt() {
			return this.status === 'repairing';
		},
		get authorized() {
			return this.status === 'live';
		},
		status: 'idle',
		dataState: 'none',
		repairGen: 0
	};
}

function append(record: RowRecord, op: Extract<DeltaOp, { readonly op: 'append' }>): RowRecord | undefined {
	const existing = record.ropes?.get(op.field);
	const initial = isJsonObject(record.row) && Object.hasOwn(record.row, op.field) ? record.row[op.field] : undefined;
	let rope: TextRope;
	try {
		const generations = record.textGenerations;
		const knownGen =
			generations instanceof Map
				? generations.get(op.field)
				: generations && Object.hasOwn(generations, op.field)
					? generations[op.field]
					: undefined;
		rope = existing ?? createRope(isString(initial) && op.textGen <= (knownGen ?? 0) ? initial : '', knownGen ?? 0);
	} catch (cause) {
		if (cause instanceof RangeError) {
			return undefined;
		}
		throw cause;
	}
	const update = applyAppendToRope(rope, op);
	if (!update.ok) {
		return update.reason === 'stale_gen' ? record : undefined;
	}
	if (!update.changed) {
		return op.rev > record.rev ? { ...record, rev: op.rev } : record;
	}
	const ropes = new Map(record.ropes);
	ropes.set(op.field, update.rope);
	return { ...record, rev: op.rev, ropes };
}

function extendRange(left: SortRange, right: SortRange): SortRange {
	const edge = (side: 'from' | 'to', direction: 1 | -1) => {
		const a = left[side];
		const b = right[side];
		const inclusive = side === 'from' ? 'fromInclusive' : 'toInclusive';
		if (!a || !b) {
			return {};
		}
		const order = direction * compareSortKeys(a, b);
		return {
			[side]: order <= 0 ? a : b,
			[inclusive]:
				order === 0
					? left[inclusive] !== false || right[inclusive] !== false
					: (order < 0 ? left : right)[inclusive]
		};
	};
	return { ...edge('from', 1), ...edge('to', -1) };
}

interface PruneIndex {
	readonly heap: number[];
	readonly byAt: Map<number, Set<string>>;
	readonly blocked: Set<string>;
}

interface PruneOptions {
	readonly retained?: ReadonlySet<string>;
	readonly unretained?: ReadonlySet<string>;
	readonly checkBlocked?: boolean;
}

function pushHeap(heap: number[], value: number): void {
	let index = heap.length;
	heap.push(value);
	while (index > 0) {
		const parent = (index - 1) >> 1;
		if (heap[parent]! <= value) {
			break;
		}
		heap[index] = heap[parent]!;
		index = parent;
	}
	heap[index] = value;
}

function siftDown(heap: number[], start: number, value: number): void {
	let index = start;
	const half = heap.length >> 1;
	while (index < half) {
		let child = (index << 1) + 1;
		const right = child + 1;
		if (right < heap.length && heap[right]! < heap[child]!) {
			child = right;
		}
		if (value <= heap[child]!) {
			break;
		}
		heap[index] = heap[child]!;
		index = child;
	}
	heap[index] = value;
}

function popHeap(heap: number[]): number | undefined {
	if (!heap.length) {
		return undefined;
	}
	const min = heap[0]!;
	const last = heap.pop()!;
	if (heap.length) {
		siftDown(heap, 0, last);
	}
	return min;
}

function maybeCompactHeap(index: PruneIndex): void {
	const { heap } = index;
	if (heap.length <= index.byAt.size * 2 + 16) {
		return;
	}
	heap.length = 0;
	for (const at of index.byAt.keys()) {
		heap.push(at);
	}
	for (let i = (heap.length >> 1) - 1; i >= 0; i--) {
		siftDown(heap, i, heap[i]!);
	}
}

export class ReplicaStore {
	readonly replicas = new Map<string, ScopeReplica>();
	readonly windowsBySubId = new Map<string, WindowState>();
	readonly #sortKeys = new WeakMap<NonNullable<ReplicaFeedConfig['sort']>, WeakMap<RowRecord, SortKey>>();
	readonly #pruneIndex = new WeakMap<ScopeReplica, PruneIndex>();

	getOrCreateReplica(feedName: string, scopeKey: string, isValue: boolean): ScopeReplica {
		let replica = this.replicas.get(scopeKey);
		if (!replica) {
			replica = {
				feedName,
				scopeKey,
				isValue,
				at: 0,
				rows: new Map(),
				overlayRows: new Map(),
				pastEpochs: new Set(),
				tombstones: new Map(),
				prunedThrough: 0,
				rowRevisions: new Map(),
				attached: new Map(),
				windows: new Map()
			};
			this.replicas.set(scopeKey, replica);
		}
		return replica;
	}

	openWindow(spec: WindowSpec): WindowState {
		this.closeWindow(spec.subId);
		const replica = this.getOrCreateReplica(spec.feedName, spec.scopeKey, spec.isValue);
		const window = createWindow(spec);
		this.windowsBySubId.set(window.subId, window);
		replica.windows.set(window.subId, window);
		return window;
	}

	closeWindow(subId: string): ReplicaChanges | undefined {
		const window = this.windowsBySubId.get(subId);
		if (!window) {
			return;
		}
		const replica = this.replicas.get(window.scopeKey)!;
		const c = new Changes();
		this.#replaceAttached(replica, window, undefined, false, c);
		this.windowsBySubId.delete(subId);
		replica.windows.delete(subId);
		this.#prune(replica, c);
		this.releaseUnused(replica);
		return this.#finish(replica, c);
	}

	releaseUnused(replica: ScopeReplica): void {
		if (!replica.windows.size && !replica.overlayRows.size && this.replicas.get(replica.scopeKey) === replica) {
			this.replicas.delete(replica.scopeKey);
		}
	}

	applySnapshot(
		subId: string,
		gen: number,
		snapshot: Snapshot,
		feedConfig?: ReplicaFeedConfig,
		expectedRepairGen?: number
	): ReplicaChanges | undefined {
		return this.#applyPage(subId, gen, snapshot, feedConfig, false, false, expectedRepairGen);
	}

	hydrate(
		subId: string,
		gen: number,
		snapshot: Snapshot,
		feedConfig?: ReplicaFeedConfig
	): ReplicaChanges | undefined {
		return this.#applyPage(subId, gen, snapshot, feedConfig, false, true);
	}

	applyExtend(
		subId: string,
		gen: number,
		page: Snapshot,
		feedConfig?: ReplicaFeedConfig
	): ReplicaChanges | undefined {
		return this.#applyPage(subId, gen, page, feedConfig, true, false);
	}

	#applyPage(
		subId: string,
		gen: number,
		page: Snapshot,
		config: ReplicaFeedConfig | undefined,
		extend: boolean,
		cached: boolean,
		expectedRepairGen?: number
	): ReplicaChanges | undefined {
		const window = this.#activeWindow(subId, gen);
		if (
			!window ||
			(expectedRepairGen !== undefined && expectedRepairGen !== window.repairGen) ||
			!Number.isSafeInteger(page.at) ||
			page.at < 0 ||
			(extend && (window.debt || window.status !== 'live' || window.epoch !== page.epoch)) ||
			(cached && (window.debt || window.epoch !== undefined)) ||
			(window.epoch === page.epoch && page.at < Math.max(window.at, window.pageAt))
		) {
			return undefined;
		}
		const replica = this.replicas.get(window.scopeKey)!;
		const c = new Changes();
		const past = replica.pastEpochs;
		if (
			past.has(page.epoch) ||
			(replica.epoch === page.epoch && page.at < replica.prunedThrough) ||
			(cached &&
				replica.epoch !== undefined &&
				(replica.epoch !== page.epoch ||
					(window.isValue &&
						(page.at < replica.at ||
							(page.items.length ? page.at === replica.valueAbsentAt : replica.valueRow !== undefined)))))
		) {
			return undefined;
		}
		if (replica.epoch !== undefined && replica.epoch !== page.epoch) {
			past.add(replica.epoch);
			replica.valueAbsentAt = undefined;
			for (const key of replica.rows.keys()) {
				c.changedRowKeys.add(key);
			}
			if (replica.valueRow) {
				c.changedRowKeys.add(VALUE_KEY);
			}
			replica.rows.clear();
			replica.rowRevisions.clear();
			replica.valueRow = undefined;
			replica.tombstones.clear();
			this.#pruneIndex.delete(replica);
			for (const sibling of replica.windows.values()) {
				this.#replaceAttached(replica, sibling, undefined, false, c);
				if (sibling !== window && sibling.status !== 'revoked') {
					discardWindowData(sibling);
					repair(sibling);
					c.changedWindows.add(sibling.subId);
				}
			}
			replica.at = replica.prunedThrough = 0;
		}
		window.config = config ?? window.config;
		if (window.isValue) {
			const row = page.items[0];
			if (row && page.at > (replica.valueAbsentAt ?? -1)) {
				this.#installPageRow(replica, { ...row, key: VALUE_KEY }, c);
			} else if (!row && !cached && replica.at <= page.at) {
				replica.valueAbsentAt = page.at;
				this.#commit(replica, VALUE_KEY, null, c);
			}
		} else {
			const tombstones = replica.tombstones;
			const ids = new Set(extend ? window.ids : []);
			for (const row of page.items) {
				this.#installPageRow(replica, row, c);
				if (row.rev > (tombstones.get(row.key)?.rev ?? -Infinity)) {
					ids.add(row.key);
				}
			}
			this.#setIds(window, extend ? this.#sorted(ids, replica, window.config ?? {}, false) : [...ids], c);
			window.range = extend ? extendRange(window.range, page.range ?? {}) : (page.range ?? {});
			window.bound = page.bound;
			window.next = page.next ?? 'end';
			if (!extend || page.meta !== undefined) {
				window.meta = page.meta;
			}
			this.#replaceAttached(replica, window, page.attached, extend, c);
		}
		window.epoch = replica.epoch = page.epoch;
		window.pageAt = page.at;
		// EDGE_CASE: A newer suffix does not prove the loaded prefix through that cut.
		if (!extend) {
			window.at = page.at;
			window.ignoredDeltaAt = undefined;
			window.removedRevs = undefined;
			window.removedOverflowAt = undefined;
		}
		replica.at = Math.max(replica.at, page.at);
		if (cached) {
			window.dataState = 'cached';
		} else {
			markLive(window);
		}
		if (extend) {
			this.#pruneTombstones(replica);
		} else {
			this.#prune(replica, c);
		}
		c.changedWindows.add(subId);
		return this.#finish(replica, c, cached ? undefined : page.includedMutations);
	}

	applyDelta(
		subId: string,
		gen: number,
		delta: DeltaBody,
		feedConfig?: ReplicaFeedConfig
	): ReplicaChanges | undefined {
		const window = this.#activeWindow(subId, gen);
		if (!window || window.debt) {
			return undefined;
		}
		const c = new Changes();
		const replica = this.replicas.get(window.scopeKey)!;
		if (window.epoch === delta.epoch && delta.throughInclusive <= window.at) {
			return undefined;
		}
		if (
			window.at !== delta.fromExclusive ||
			window.epoch !== delta.epoch ||
			replica.epoch !== delta.epoch ||
			delta.throughInclusive < delta.fromExclusive
		) {
			repair(window);
			c.changedWindows.add(subId);
			c.needsRepair = true;
			return c;
		}
		const config = feedConfig ?? window.config ?? {};
		const bounded = window.range.from !== undefined || window.range.to !== undefined;
		const tombstones = replica.tombstones;
		const staged = new Map<string, RowRecord | null>();
		const removals = new Map<string, number>();
		let unretained: Set<string> | undefined;
		const attachments: Extract<DeltaOp, { op: 'attachUpsert' | 'attachRemove' }>[] = [];
		let ids: Set<string> | undefined;
		let checkOrder = false;
		for (const op of delta.ops) {
			if (op.op === 'attachUpsert' || op.op === 'attachRemove') {
				attachments.push(op);
				continue;
			}
			if (op.op === 'advance') {
				continue;
			}
			if (replica.isValue && delta.throughInclusive <= (replica.valueAbsentAt ?? -1)) {
				continue;
			}
			const key = replica.isValue ? VALUE_KEY : op.key;
			const current = staged.has(key) ? staged.get(key) : authoritativeRow(replica, key);
			const tombstone = removals.get(key) ?? tombstones.get(key)?.rev ?? -Infinity;
			if (op.op === 'remove') {
				const hadKey = (ids ?? windowMembers(window.ids)).has(key);
				if (!replica.isValue) {
					let removed = window.removedRevs;
					if (!removed) {
						removed = new Map();
						window.removedRevs = removed;
					}
					const prevRev = removed.get(key);
					if (prevRev !== undefined) {
						if (op.rev > prevRev) {
							removed.set(key, op.rev);
						}
					} else if (removed.size < 256) {
						removed.set(key, op.rev);
					} else {
						window.removedOverflowAt = delta.throughInclusive;
					}
				}
				if (!replica.isValue && op.rev >= tombstone && op.rev >= (current?.rev ?? -Infinity) && hadKey) {
					(ids ??= new Set(window.ids)).delete(key);
					(unretained ??= new Set()).add(key);
				}
				if (op.rev > tombstone && op.rev >= (current?.rev ?? -Infinity)) {
					staged.set(key, null);
					removals.set(key, op.rev);
					(unretained ??= new Set()).add(key);
				}
			} else if (op.rev <= tombstone) {
				continue;
			} else if (op.op === 'upsert') {
				const row = current && current.rev >= op.rev ? current : { ...op, key };
				const belongs = replica.isValue || this.#fits(window, row, config, true);
				if (belongs || current) {
					staged.set(key, row);
				}
				if (!replica.isValue && !belongs && bounded) {
					window.ignoredDeltaAt = delta.throughInclusive;
				}
				if (!replica.isValue && (belongs || current)) {
					checkOrder = true;
					if (belongs !== (ids ?? windowMembers(window.ids)).has(key)) {
						ids ??= new Set(window.ids);
						if (belongs) {
							ids.add(key);
						} else {
							ids.delete(key);
							(unretained ??= new Set()).add(key);
						}
					}
				}
			} else {
				if (!current && !replica.isValue && !(ids ?? windowMembers(window.ids)).has(key)) {
					if (bounded) {
						window.ignoredDeltaAt = delta.throughInclusive;
					}
					continue;
				}
				if (op.rev < (current?.rev ?? -Infinity)) {
					continue;
				}
				const row = current && append(current, op);
				if (!row) {
					repair(window);
					c.changedWindows.add(subId);
					c.needsRepair = true;
					return c;
				}
				staged.set(key, row);
			}
		}
		for (const [key, rev] of removals) {
			this.#recordTombstone(replica, key, rev, delta.throughInclusive);
		}
		const removed = new Set<string>();
		for (const [key, row] of staged) {
			this.#commit(replica, key, row, c);
			if (row === null) {
				removed.add(key);
			}
		}
		if (!replica.isValue) {
			if (ids || (checkOrder && config.sort && !this.#inOrder(window.ids, replica, config.sort))) {
				this.#setIds(window, this.#sorted(ids ?? windowMembers(window.ids), replica, config, false), c);
			}
			if (removed.size) {
				for (const sibling of replica.windows.values()) {
					if (sibling !== window) {
						this.#setIds(
							sibling,
							sibling.ids.filter((key) => !removed.has(key)),
							c
						);
					}
				}
			}
			for (const op of attachments) {
				if (op.op === 'attachUpsert') {
					this.#attach(replica, window, op.kind, op, c);
				} else if (op.op === 'attachRemove') {
					window.ignoredDeltaAt = delta.throughInclusive;
					const row = replica.attached.get(op.kind)?.get(op.key);
					if (row && op.rev >= row.rev) {
						this.#detach(replica, window, op.kind, op.key, c);
					}
				}
			}
		}
		window.at = delta.throughInclusive;
		replica.at = Math.max(replica.at, window.at);
		this.#pruneTombstones(replica, unretained ? { unretained } : undefined);
		return this.#finish(replica, c, delta.includedMutations);
	}

	applyReset(subId: string, gen: number): boolean {
		const window = this.#activeWindow(subId, gen);
		if (!window) {
			return false;
		}
		repair(window);
		return true;
	}

	applyRevoked(subId: string, gen: number, error: SyncError): ReplicaChanges | undefined {
		const window = this.#activeWindow(subId, gen);
		if (!window) {
			return undefined;
		}
		const replica = this.replicas.get(window.scopeKey)!;
		const c = new Changes();
		window.status = 'revoked';
		window.error = error;
		discardWindowData(window);
		window.at = window.pageAt = 0;
		window.epoch = undefined;
		this.#replaceAttached(replica, window, undefined, false, c);
		this.#prune(replica, c);
		if (![...replica.windows.values()].some((sibling) => sibling.status !== 'revoked')) {
			replica.at = replica.prunedThrough = 0;
			replica.epoch = undefined;
			replica.pastEpochs.clear();
			replica.valueAbsentAt = undefined;
		}
		c.changedWindows.add(subId);
		return this.#finish(replica, c);
	}

	#prune(replica: ScopeReplica, c: Changes): void {
		const retained = new Set<string>();
		if (replica.isValue) {
			let hasActive = false;
			for (const window of replica.windows.values()) {
				if (window.status !== 'revoked') {
					hasActive = true;
					break;
				}
			}
			if (!hasActive) {
				this.#commit(replica, VALUE_KEY, null, c);
			}
			if (replica.valueRow !== undefined) {
				retained.add(VALUE_KEY);
			}
		} else {
			for (const window of replica.windows.values()) {
				if (window.status !== 'revoked') {
					for (const key of window.ids) {
						retained.add(key);
					}
				}
			}
			for (const key of replica.rows.keys()) {
				if (!retained.has(key)) {
					this.#commit(replica, key, null, c);
				}
			}
		}
		this.#pruneTombstones(replica, { retained, checkBlocked: true });
	}

	#getPruneIndex(replica: ScopeReplica): PruneIndex {
		let index = this.#pruneIndex.get(replica);
		if (!index) {
			index = { heap: [], byAt: new Map(), blocked: new Set() };
			for (const [key, tombstone] of replica.tombstones) {
				this.#indexTombstone(index, key, tombstone.at);
			}
			this.#pruneIndex.set(replica, index);
		}
		return index;
	}

	#indexTombstone(index: PruneIndex, key: string, at: number): void {
		let keys = index.byAt.get(at);
		if (!keys) {
			keys = new Set();
			index.byAt.set(at, keys);
			pushHeap(index.heap, at);
		}
		keys.add(key);
	}

	#recordTombstone(replica: ScopeReplica, key: string, rev: number, at: number): void {
		const previous = replica.tombstones.get(key);
		replica.tombstones.set(key, { rev, at });
		const index = this.#pruneIndex.get(replica);
		if (!index) {
			return;
		}
		if (previous) {
			const priorBucket = index.byAt.get(previous.at);
			if (priorBucket?.delete(key) && !priorBucket.size) {
				index.byAt.delete(previous.at);
				maybeCompactHeap(index);
			}
			index.blocked.delete(key);
		}
		this.#indexTombstone(index, key, at);
	}

	#pruneTombstones(replica: ScopeReplica, options?: PruneOptions): void {
		if (!replica.tombstones.size) {
			this.#pruneIndex.delete(replica);
			return;
		}
		let oldest = Infinity;
		for (const window of replica.windows.values()) {
			if (window.status !== 'revoked') {
				oldest = Math.min(oldest, window.at);
			}
		}
		const index = this.#getPruneIndex(replica);
		const isRetained = (key: string) =>
			options?.retained ? options.retained.has(key) : this.#isRetained(replica, key);
		const retire = (key: string, at: number) => {
			replica.tombstones.delete(key);
			replica.prunedThrough = Math.max(replica.prunedThrough, at);
		};
		while (index.heap.length && index.heap[0]! <= oldest) {
			const at = popHeap(index.heap)!;
			const keys = index.byAt.get(at);
			if (!keys) {
				continue;
			}
			index.byAt.delete(at);
			for (const key of keys) {
				const tombstone = replica.tombstones.get(key);
				if (!tombstone || tombstone.at !== at) {
					continue;
				}
				if (isRetained(key)) {
					index.blocked.add(key);
				} else {
					retire(key, tombstone.at);
				}
			}
		}
		if (index.blocked.size && (options?.checkBlocked || options?.unretained?.size)) {
			const targets = options.checkBlocked ? index.blocked : options.unretained!;
			for (const key of targets) {
				if (!index.blocked.has(key)) {
					continue;
				}
				const tombstone = replica.tombstones.get(key);
				if (!tombstone) {
					index.blocked.delete(key);
				} else if (oldest < tombstone.at) {
					index.blocked.delete(key);
					this.#indexTombstone(index, key, tombstone.at);
				} else if (!isRetained(key)) {
					index.blocked.delete(key);
					retire(key, tombstone.at);
				}
			}
		}
		if (!replica.tombstones.size) {
			this.#pruneIndex.delete(replica);
		} else {
			maybeCompactHeap(index);
		}
	}

	#isRetained(replica: ScopeReplica, key: string): boolean {
		if (replica.isValue) {
			return key === VALUE_KEY && replica.valueRow !== undefined;
		}
		for (const window of replica.windows.values()) {
			if (window.status !== 'revoked' && windowMembers(window.ids).has(key)) {
				return true;
			}
		}
		return false;
	}

	readRow(scopeKey: string, id: string): JsonValue | undefined {
		const replica = this.replicas.get(scopeKey);
		if (!replica) {
			return undefined;
		}
		const row = this.#row(replica, id, true);
		return row ? flattenRow(row) : undefined;
	}

	readValue(scopeKey: string): JsonValue | undefined {
		return this.readRow(scopeKey, VALUE_KEY);
	}

	readAttached(scopeKey: string, kind: string, id: string): JsonValue | undefined {
		return this.replicas.get(scopeKey)?.attached.get(kind)?.get(id)?.row;
	}

	readWindowIds(subId: string): readonly string[] {
		const window = this.windowsBySubId.get(subId);
		if (!window || window.dataState === 'none') {
			return [];
		}
		const replica = this.replicas.get(window.scopeKey)!;
		if (window.isValue || !replica.overlayRows.size) {
			return window.ids;
		}
		const config = window.config ?? {};
		const ids = new Set(window.ids);
		for (const [key, row] of replica.overlayRows) {
			if (row && this.#fits(window, row, config, ids.has(key))) {
				ids.add(key);
			} else {
				ids.delete(key);
			}
		}
		const sorted = this.#sorted(ids, replica, config, true);
		return sameIds(window.ids, sorted) ? window.ids : sorted;
	}

	#activeWindow(subId: string, gen: number): WindowState | undefined {
		const window = this.windowsBySubId.get(subId);
		return window?.gen === gen && window.status !== 'revoked' ? window : undefined;
	}

	#installPageRow(replica: ScopeReplica, row: RowRecord, c: Changes): void {
		if (
			row.rev > (replica.tombstones.get(row.key)?.rev ?? -Infinity) &&
			row.rev > (authoritativeRow(replica, row.key)?.rev ?? -Infinity)
		) {
			this.#commit(replica, row.key, row, c);
		}
	}

	#commit(replica: ScopeReplica, key: string, row: RowRecord | null, c: Changes): void {
		const previous = authoritativeRow(replica, key);
		if (replica.isValue) {
			replica.valueRow = row ?? undefined;
		} else if (row) {
			replica.rows.set(key, row);
		} else {
			replica.rows.delete(key);
		}
		if (previous?.row !== row?.row || previous?.ropes !== row?.ropes) {
			c.changedRowKeys.add(key);
		}
	}

	#finish(replica: ScopeReplica, c: Changes, covered?: readonly string[]): ReplicaChanges {
		for (const key of c.changedRowKeys) {
			bumpRow(replica, key);
		}
		c.coveredMutations = covered ?? [];
		return c;
	}

	#row(replica: ScopeReplica, key: string, optimistic: boolean): RowRecord | undefined {
		const overlay = optimistic ? replica.overlayRows.get(key) : undefined;
		return overlay === null ? undefined : (overlay ?? authoritativeRow(replica, key));
	}

	#sortKey(row: RowRecord, sort: NonNullable<ReplicaFeedConfig['sort']>, flattened?: JsonValue): SortKey {
		if (row.sortKey !== undefined) {
			return row.sortKey;
		}
		let cache = this.#sortKeys.get(sort);
		if (!cache) {
			cache = new WeakMap();
			this.#sortKeys.set(sort, cache);
		}
		let key = cache.get(row);
		if (key === undefined) {
			key = sort(flattened ?? flattenRow(row));
			cache.set(row, key);
		}
		return key;
	}

	advanceCachedWindow(
		window: WindowState,
		replica: Pick<ScopeReplica, 'rows' | 'tombstones' | 'valueRow' | 'attached'>,
		base: {
			readonly checkpoint: number;
			readonly ids: readonly string[];
			readonly rows: Readonly<Record<string, Omit<RowRecord, 'key'>>>;
			readonly range: SortRange;
			readonly bound?: SortKey;
			readonly attached?: Readonly<
				Record<string, Readonly<Record<string, { readonly row: JsonValue; readonly rev: number }>>>
			>;
		}
	) {
		if (window.at <= base.checkpoint || window.pageAt > base.checkpoint) {
			return undefined;
		}
		if (window.isValue) {
			const rows = new Map<string, RowRecord>(replica.valueRow ? [[VALUE_KEY, replica.valueRow]] : []);
			return {
				checkpoint: window.at,
				ids: replica.valueRow ? [VALUE_KEY] : [],
				rows,
				attached: base.attached ?? {}
			};
		}
		if (sameSortRange(window.range, base.range) && sameSortKey(window.bound, base.bound)) {
			const rows = new Map<string, RowRecord>();
			for (const key of window.ids) {
				const row = replica.rows.get(key);
				if (!row) {
					return undefined;
				}
				rows.set(key, row);
			}
			const attached = new Map<
				string,
				Readonly<Record<string, { readonly row: JsonValue; readonly rev: number }>>
			>();
			for (const [kind, refs] of window.attachedRefs) {
				const records = new Map<string, { readonly row: JsonValue; readonly rev: number }>();
				const byKind = replica.attached.get(kind);
				for (const key of refs) {
					const row = byKind?.get(key);
					if (row) {
						records.set(key, { row: row.row, rev: row.rev });
					}
				}
				attached.set(kind, Object.fromEntries(records));
			}
			return { checkpoint: window.at, ids: [...window.ids], rows, attached: Object.fromEntries(attached) };
		}
		if (
			(window.ignoredDeltaAt !== undefined && window.ignoredDeltaAt > base.checkpoint) ||
			(window.removedOverflowAt ?? 0) > base.checkpoint
		) {
			return undefined;
		}
		const config = window.config ?? {};
		const baseTarget = { query: window.query, range: base.range };
		const merged = new Map<string, RowRecord>();
		for (const key of base.ids) {
			if (!Object.hasOwn(base.rows, key)) {
				return undefined;
			}
			const stored = base.rows[key]!;
			const live = replica.rows.get(key);
			const baseRow: RowRecord = { ...stored, key };
			if (live) {
				const chosen = live.rev >= stored.rev ? live : baseRow;
				if (this.#fits(baseTarget, chosen, config, true)) {
					merged.set(key, chosen);
				}
			} else if (
				Math.max(replica.tombstones.get(key)?.rev ?? -Infinity, window.removedRevs?.get(key) ?? -Infinity) <
				stored.rev
			) {
				merged.set(key, baseRow);
			}
		}
		for (const key of window.ids) {
			if (merged.has(key)) {
				continue;
			}
			const live = replica.rows.get(key);
			if (!live) {
				return undefined;
			}
			if (this.#fits(baseTarget, live, config, true)) {
				merged.set(key, live);
			}
		}
		const ids = this.#sorted(new Set(merged.keys()), undefined, config, false, (key) => merged.get(key));
		const attached = new Map<string, Map<string, { readonly row: JsonValue; readonly rev: number }>>(
			Object.entries(base.attached ?? {}).map(([kind, entries]) => [kind, new Map(Object.entries(entries))])
		);
		for (const [kind, refs] of window.attachedRefs) {
			const map = attached.get(kind) ?? new Map<string, { readonly row: JsonValue; readonly rev: number }>();
			attached.set(kind, map);
			const byKind = replica.attached.get(kind);
			for (const key of refs) {
				const row = byKind?.get(key);
				const existing = map.get(key);
				if (row && (!existing || row.rev > existing.rev)) {
					map.set(key, { row: row.row, rev: row.rev });
				}
			}
		}
		return {
			checkpoint: window.at,
			ids,
			rows: merged,
			attached: Object.fromEntries([...attached].map(([kind, map]) => [kind, Object.fromEntries(map)]))
		};
	}

	#fits(
		window: Pick<WindowState, 'query' | 'range'>,
		row: RowRecord,
		config: ReplicaFeedConfig,
		trusted: boolean
	): boolean {
		let flattened: JsonValue | undefined;
		if (config.match) {
			flattened = flattenRow(row);
			const match = config.match(window.query, flattened);
			if (match === 'server-filtered') {
				return trusted;
			}
			if (match === false) {
				return false;
			}
		}
		const sortKey = config.sort ? this.#sortKey(row, config.sort, flattened) : row.sortKey;
		return !sortKey || inRange(sortKey, window.range);
	}

	#inOrder(ids: readonly string[], replica: ScopeReplica, sort: NonNullable<ReplicaFeedConfig['sort']>): boolean {
		let previous: string | undefined;
		let previousSortKey: SortKey | undefined;
		for (const key of ids) {
			const row = authoritativeRow(replica, key);
			const sortKey = row && this.#sortKey(row, sort);
			if (previous !== undefined && compareWindowRows(previous, key, previousSortKey, sortKey) > 0) {
				return false;
			}
			previous = key;
			previousSortKey = sortKey;
		}
		return true;
	}

	#sorted(
		ids: ReadonlySet<string>,
		replica: ScopeReplica | undefined,
		config: ReplicaFeedConfig,
		optimistic: boolean,
		resolveRow?: (key: string) => RowRecord | undefined
	): string[] {
		const keys = [...ids];
		const { sort } = config;
		if (!sort) {
			return keys;
		}
		const sortKeys = new Map(
			keys.map((key) => {
				const row = resolveRow ? resolveRow(key) : replica && this.#row(replica, key, optimistic);
				return [key, row && this.#sortKey(row, sort)] as const;
			})
		);
		return keys.sort((a, b) => compareWindowRows(a, b, sortKeys.get(a), sortKeys.get(b)));
	}

	#setIds(window: WindowState, ids: readonly string[], c: Changes): void {
		if (!sameIds(window.ids, ids)) {
			window.ids = ids;
			c.changedWindows.add(window.subId);
		}
	}

	#replaceAttached(
		replica: ScopeReplica,
		window: WindowState,
		incoming: Snapshot['attached'],
		extend: boolean,
		c: Changes
	): void {
		if (!extend) {
			for (const [kind, ids] of window.attachedRefs) {
				const retained = new Set(
					incoming && Object.hasOwn(incoming, kind) ? incoming[kind]?.map(({ key }) => key) : undefined
				);
				for (const key of ids) {
					if (!retained.has(key)) {
						this.#detach(replica, window, kind, key, c);
					}
				}
			}
		}
		for (const [kind, rows] of Object.entries(incoming ?? {})) {
			for (const row of rows) {
				this.#attach(replica, window, kind, row, c);
			}
		}
	}

	#attach(replica: ScopeReplica, window: WindowState, kind: string, row: RowRecord, c: Changes): void {
		let rows = replica.attached.get(kind);
		if (!rows) {
			rows = new Map();
			replica.attached.set(kind, rows);
		}
		let refs = window.attachedRefs.get(kind);
		if (!refs) {
			refs = new Set();
			window.attachedRefs.set(kind, refs);
		}
		const previous = rows.get(row.key);
		const added = !refs.has(row.key);
		refs.add(row.key);
		if (!previous || row.rev > previous.rev) {
			rows.set(row.key, {
				kind,
				key: row.key,
				row: row.row,
				rev: row.rev,
				refs: (previous?.refs ?? 0) + Number(added)
			});
			c.changedAttached.push({ kind, key: row.key });
		} else if (added) {
			previous.refs++;
		}
	}

	#detach(replica: ScopeReplica, window: WindowState, kind: string, key: string, c: Changes): void {
		const refs = window.attachedRefs.get(kind);
		if (!refs?.delete(key)) {
			return;
		}
		if (!refs.size) {
			window.attachedRefs.delete(kind);
		}
		const rows = replica.attached.get(kind)!;
		const record = rows.get(key)!;
		if (--record.refs === 0) {
			rows.delete(key);
			c.changedAttached.push({ kind, key });
		}
		if (!rows.size) {
			replica.attached.delete(kind);
		}
	}
}
