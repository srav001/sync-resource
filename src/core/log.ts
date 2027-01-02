import type { AnyFeed, HasAnyOutcome } from '../contract/index.ts';
import { byteLengthUtf8, fnv1aHash, isJsonObject, syncError } from '../shared/index.ts';
import type { DeltaOp, JsonArray, JsonObject, JsonValue, SyncWireError } from '../shared/index.ts';

type UpsertOp = Extract<DeltaOp, { readonly op: 'upsert' | 'attachUpsert' }>;
export type JournalOp =
	| Exclude<DeltaOp, UpsertOp>
	| (UpsertOp & {
			readonly textGenerations?: Readonly<Record<string, number>>;
	  });

export interface LogEntry {
	readonly seq: number;
	readonly epoch: string;
	readonly ts: number;
	readonly tenantId: string;
	readonly feedName: string;
	readonly scopeKey: string;
	readonly sourceScope: string;
	readonly ops: readonly JournalOp[];
	readonly bytes: number;
	readonly writerNamespace?: string;
	readonly writerActorId?: string;
	readonly mutationId?: string;
}

export interface AppendLogInput extends Omit<LogEntry, 'seq' | 'epoch' | 'ts' | 'bytes'> {
	readonly now: number;
}

export interface MutationReceiptKey {
	readonly tenantId: string;
	readonly actorId: string;
	readonly clientNamespace: string;
	readonly mutationId: string;
}

export interface MutationReceiptMeta {
	readonly contractVersion: string;
	readonly action: string;
	readonly paramsHash: string;
	readonly inputHash: string;
	readonly identity?: string;
	readonly now: number;
}

export interface MutationReceiptRecord extends Omit<MutationReceiptMeta, 'now'> {
	readonly status: 'in_flight' | 'committed' | 'failed';
	readonly output?: JsonValue;
	readonly jobId?: string;
	readonly at?: number;
	readonly epoch?: string;
	readonly error?: SyncWireError;
	readonly actionError?: JsonValue;
	readonly ts: number;
}

export interface MutationReceiptResult extends Omit<
	MutationReceiptRecord,
	keyof MutationReceiptMeta | 'ts' | 'status'
> {
	readonly status: 'committed' | 'failed';
	readonly now: number;
}

export type BeginReceiptResult =
	| { readonly kind: 'started' }
	| { readonly kind: 'existing'; readonly record: MutationReceiptRecord }
	| { readonly kind: 'conflict'; readonly message: string };

export type ReplayResult =
	| { readonly ok: true; readonly epoch: string; readonly head: number; readonly entries: readonly LogEntry[] }
	| { readonly ok: false; readonly reason: 'gap' | 'restart'; readonly epoch: string; readonly head: number };

export interface DurableJobRecord {
	readonly jobId: string;
	readonly tenantId: string;
	readonly feedName: string;
	readonly action: string;
	readonly paramsHash: string;
	readonly status: 'pending' | 'done' | 'failed';
	readonly outcome?: JsonValue;
	readonly error?: SyncWireError;
	readonly updatedAt: number;
}

export interface SyncLog {
	readonly _tier: 'memory' | 'transactional';
	readonly epoch: string;
	head(tenantId: string): number;
	nextSnapshotSeq?(): number;
	expire?(now: number): void;
	append(input: AppendLogInput): LogEntry;
	replay(
		tenantId: string,
		feedName: string,
		scopeKey: string,
		epoch: string,
		fromExclusive: number,
		now: number,
		limit?: number
	): ReplayResult;
	replaySources?(
		tenantId: string,
		sourceScopes: readonly string[],
		epoch: string,
		fromExclusive: number,
		now: number,
		limit?: number
	): ReplayResult;
	getReceipt(key: MutationReceiptKey, now?: number): MutationReceiptRecord | undefined;
	beginReceipt(key: MutationReceiptKey, meta: MutationReceiptMeta): BeginReceiptResult;
	finishReceipt(key: MutationReceiptKey, result: MutationReceiptResult): void;
	isNamespaceRetired(tenantId: string, clientNamespace: string): boolean;
	retireNamespace(tenantId: string, clientNamespace: string): void;
	putJob?(record: DurableJobRecord): void;
	getJob?(tenantId: string, jobId: string): DurableJobRecord | undefined;
	stats(): { readonly globalBytes: number; readonly entryCount: number; readonly receiptCount: number };
}

export interface MemoryLog extends SyncLog {
	readonly _tier: 'memory';
}

export interface TxLogStorageAdapter extends Omit<SyncLog, '_tier' | 'putJob' | 'getJob'> {
	withTransaction?<T>(fn: (tx: TxLogStorageAdapter) => Promise<T> | T): Promise<T>;
	applyWake?(wakeId: string, input: AppendLogInput): { readonly applied: boolean; readonly entry?: LogEntry };
	putJob(record: DurableJobRecord): void;
	getJob(tenantId: string, jobId: string): DurableJobRecord | undefined;
}

export interface TxLog extends SyncLog, TxLogStorageAdapter {
	readonly _tier: 'transactional';
	putJob(record: DurableJobRecord): void;
	getJob(tenantId: string, jobId: string): DurableJobRecord | undefined;
}

export type SyncLogConfig<Feeds extends Record<string, AnyFeed>> = HasAnyOutcome<Feeds> extends true ? TxLog : SyncLog;

export interface MemoryLogOptions {
	readonly maxGlobalBytes?: number;
	readonly maxTenantBytes?: number;
	readonly maxPerFeedBytes?: number;
	readonly maxAgeMs?: number;
	readonly maxReceipts?: number;
	readonly epoch?: string;
}

type Previous = 'globalPrev' | 'tenantPrev' | 'feedPrev';
type Next = 'globalNext' | 'tenantNext' | 'feedNext';

class Bucket {
	first?: RetainedEntry;
	last?: RetainedEntry;
	bytes = 0;
	readonly previous: Previous;
	readonly next: Next;

	constructor(previous: Previous, next: Next) {
		this.previous = previous;
		this.next = next;
	}

	push(retained: RetainedEntry): void {
		retained[this.previous] = this.last;
		if (this.last) {
			this.last[this.next] = retained;
		} else {
			this.first = retained;
		}
		this.last = retained;
		this.bytes += retained.entry.bytes;
	}

	delete(retained: RetainedEntry): void {
		const previous = retained[this.previous];
		const next = retained[this.next];
		if (previous) {
			previous[this.next] = next;
		} else {
			this.first = next;
		}
		if (next) {
			next[this.previous] = previous;
		} else {
			this.last = previous;
		}
		this.bytes -= retained.entry.bytes;
	}
}

interface SourceLog {
	entries: (LogEntry | undefined)[];
	start: number;
}

class TenantLog extends Bucket {
	head = 0;
	lastAppendAt = -Infinity;
	forgottenThrough = 0;
	readonly feeds = new Map<string, Bucket>();
	readonly sources = new Map<string, SourceLog>();
	readonly discarded = new Map<string, number>();

	constructor() {
		super('tenantPrev', 'tenantNext');
	}
}

interface RetainedEntry {
	readonly entry: LogEntry;
	readonly retainedAt: number;
	readonly tenant: TenantLog;
	readonly feed: Bucket;
	globalPrev?: RetainedEntry;
	globalNext?: RetainedEntry;
	tenantPrev?: RetainedEntry;
	tenantNext?: RetainedEntry;
	feedPrev?: RetainedEntry;
	feedNext?: RetainedEntry;
}

const MAX_TENANTS = 50_000;
const MAX_GAP_INDEX_BYTES = 4 * 1024 * 1024;
const MAX_RECORD_BYTES = 32 * 1024 * 1024;

interface StoredRecord<T> {
	readonly value: T;
	readonly bytes: number;
}

class BoundedRecords<T extends MutationReceiptRecord | DurableJobRecord> {
	readonly entries = new Map<string, StoredRecord<T>>();
	#bytes = 0;

	get bytes(): number {
		return this.#bytes;
	}

	measure(key: string, value: T, reserve = 0): number {
		return reserve + 64 + key.length * 2 + byteLengthUtf8(JSON.stringify(value)) * 2;
	}

	put(key: string, value: T, maxCount: number, reserve = 0): boolean {
		if (!this.entries.has(key) && this.entries.size >= maxCount) {
			return false;
		}
		return this.putMeasured(key, value, this.measure(key, value, reserve), maxCount);
	}

	putMeasured(key: string, value: T, bytes: number, maxCount: number): boolean {
		const previous = this.entries.get(key);
		if (!previous && this.entries.size >= maxCount) {
			return false;
		}
		const total = this.#bytes + bytes - (previous?.bytes ?? 0);
		if (total > MAX_RECORD_BYTES) {
			return false;
		}
		this.#bytes = total;
		this.entries.set(key, { value, bytes });
		return true;
	}

	delete(key: string): void {
		const record = this.entries.get(key);
		if (record) {
			this.#bytes -= record.bytes;
			this.entries.delete(key);
		}
	}
}

function limit(value: number | undefined, fallback: number): number {
	if (value === undefined) {
		return fallback;
	}
	if (!Number.isSafeInteger(value) || value < 0) {
		throw new RangeError('Log limits must be non-negative safe integers');
	}
	return value;
}

function namespaceKey(tenantId: string, clientNamespace: string): string {
	return JSON.stringify([tenantId, clientNamespace]);
}

function receiptId(key: MutationReceiptKey): string {
	return JSON.stringify([key.tenantId, key.clientNamespace, key.actorId, key.mutationId]);
}

export const REVISION_STRIDE = 4096;
export const MAX_SAFE_LOG_SEQ = Math.floor(Number.MAX_SAFE_INTEGER / REVISION_STRIDE) - 1;

export function nextLogSequence(head: number): number {
	if (!Number.isSafeInteger(head) || head < 0 || head >= MAX_SAFE_LOG_SEQ) {
		throw syncError('Unavailable', 'Log sequence limit reached');
	}
	return head + 1;
}

export function checkRevision(rev: number): number {
	if (!Number.isSafeInteger(rev) || rev < 0) {
		throw syncError('Protocol', 'Row revision must be a non-negative safe integer');
	}
	return rev;
}

function commitRevision(
	op: Exclude<JournalOp, { op: 'advance' }>,
	base: number,
	end: number,
	previous: number,
	count: number
) {
	checkRevision(op.rev);
	const rev = op.rev <= base ? Math.max(base + count, previous + 1) : op.rev;
	if (count >= REVISION_STRIDE || rev <= previous || rev >= end) {
		throw syncError('Protocol', 'Invalid commit row revision');
	}
	return rev === op.rev ? op : { ...op, rev };
}

export function commitRevisions(input: AppendLogInput, seq: number): AppendLogInput {
	const base = (seq - 1) * REVISION_STRIDE;
	const end = seq * REVISION_STRIDE;
	if (input.ops.length <= 1) {
		const op = input.ops[0];
		if (!op || op.op === 'advance') {
			return input;
		}
		const revised = commitRevision(op, base, end, base, 1);
		return revised === op ? input : { ...input, ops: [revised] };
	}
	const revisions = new Map<string, number>();
	let count = 0;
	const ops = input.ops.map((op) => {
		if (op.op === 'advance') {
			return op;
		}
		const key = 'kind' in op ? `\0${op.kind.length}:${op.kind}${op.key}` : `\x01${op.key}`;
		const revised = commitRevision(op, base, end, revisions.get(key) ?? base, ++count);
		revisions.set(key, revised.rev);
		return revised;
	});
	return { ...input, ops };
}

function deepFreeze(value: Omit<AppendLogInput, 'now'>): void {
	const pending: (Omit<AppendLogInput, 'now'> | JsonObject | JsonArray)[] = [value];
	while (pending.length) {
		const object = pending.pop()!;
		const children: readonly unknown[] = Array.isArray(object) ? object : Object.values(object);
		for (const child of children) {
			if (isJsonObject(child) || Array.isArray(child)) {
				pending.push(child);
			}
		}
		Object.freeze(object);
	}
}

export function memoryLog(options?: MemoryLogOptions): MemoryLog {
	const maxGlobalBytes = limit(options?.maxGlobalBytes, 64 * 1024 * 1024);
	const maxTenantBytes = limit(options?.maxTenantBytes, 16 * 1024 * 1024);
	const maxPerFeedBytes = limit(options?.maxPerFeedBytes, 4 * 1024 * 1024);
	const maxAgeMs = limit(options?.maxAgeMs, 5 * 60_000);
	const maxReceipts = limit(options?.maxReceipts, 50_000);
	const capacity = Math.min(maxGlobalBytes, maxTenantBytes, maxPerFeedBytes);
	const epoch = options?.epoch ?? crypto.randomUUID();
	const global = new Bucket('globalPrev', 'globalNext');
	const tenants = new Map<string, TenantLog>();
	let reclaimedHeads: Float64Array | undefined;
	const headBucket = (tenantId: string) => Number.parseInt(fnv1aHash(tenantId), 16) % MAX_TENANTS;
	const reclaimedHead = (tenantId: string) => reclaimedHeads?.[headBucket(tenantId)] ?? 0;
	const head = (tenantId: string) => tenants.get(tenantId)?.head ?? reclaimedHead(tenantId);
	const receipts = new BoundedRecords<MutationReceiptRecord>();
	const receiptsByNamespace = new Map<string, Set<string>>();
	const completed = new Map<string, { namespace: string; at: number; bytes: number }>();
	const retired = new Set<string>();
	let completedBytes = 0;
	let namesClosed = false;
	let retiredBytes = 0;
	let entryCount = 0;
	let gapIndexBytes = 0;
	let clock = -Infinity;
	let snapshotSeq = 0;

	function isNamespaceRetired(tenantId: string, clientNamespace: string): boolean {
		return namesClosed || retired.has(namespaceKey(tenantId, clientNamespace));
	}

	function markCompleted(id: string, namespace: string): void {
		const bytes = receipts.entries.get(id)!.bytes;
		const previous = completed.get(id);
		if (previous) {
			completedBytes -= previous.bytes;
		}
		completed.set(id, { namespace, at: clock, bytes });
		completedBytes += bytes;
	}

	function dropReceipt(id: string, namespace: string): void {
		receipts.delete(id);
		const done = completed.get(id);
		if (done) {
			completedBytes -= done.bytes;
			completed.delete(id);
		}
		const ids = receiptsByNamespace.get(namespace);
		if (ids?.delete(id) && !ids.size) {
			receiptsByNamespace.delete(namespace);
		}
	}

	function admitReceipt(id: string, value: MutationReceiptRecord, reserve = 0): boolean {
		const previous = receipts.entries.get(id);
		if (!previous && (maxReceipts === 0 || receipts.entries.size - completed.size >= maxReceipts)) {
			return false;
		}
		const bytes = receipts.measure(id, value, reserve);
		const previousInFlightBytes = previous && !completed.has(id) ? previous.bytes : 0;
		if (receipts.bytes - completedBytes - previousInFlightBytes + bytes > MAX_RECORD_BYTES) {
			return false;
		}
		while (!receipts.putMeasured(id, value, bytes, maxReceipts)) {
			const oldest = completed.entries().next().value;
			if (!oldest) {
				return false;
			}
			dropReceipt(oldest[0], oldest[1].namespace);
		}
		return true;
	}

	function discard(tenant: TenantLog, entry: LogEntry): void {
		const key = entry.sourceScope;
		const previous = tenant.discarded.get(key);
		const cost = 32 + 2 * key.length;
		if (previous !== undefined || gapIndexBytes + cost <= MAX_GAP_INDEX_BYTES) {
			gapIndexBytes += previous === undefined ? cost : 0;
			tenant.discarded.set(key, Math.max(previous ?? 0, entry.seq));
		} else {
			tenant.forgottenThrough = Math.max(tenant.forgottenThrough, entry.seq);
		}
	}

	function releaseGaps(tenant: TenantLog): void {
		for (const key of tenant.discarded.keys()) {
			gapIndexBytes -= 32 + 2 * key.length;
		}
		tenant.discarded.clear();
	}

	function evict(retained: RetainedEntry): void {
		const { entry, tenant, feed } = retained;
		global.delete(retained);
		tenant.delete(retained);
		feed.delete(retained);
		entryCount--;
		const source = tenant.sources.get(entry.sourceScope)!;
		source.entries[source.start++] = undefined;
		if (source.start === source.entries.length) {
			tenant.sources.delete(entry.sourceScope);
		} else if (source.start * 2 >= source.entries.length) {
			source.entries = source.entries.slice(source.start);
			source.start = 0;
		}
		if (!feed.first) {
			tenant.feeds.delete(entry.feedName);
		}
		discard(tenant, entry);
	}

	function expire(now: number): void {
		clock = Math.max(clock, now);
		while (global.first && clock - global.first.retainedAt >= maxAgeMs) {
			const { tenant } = global.first;
			evict(global.first);
			if (!tenant.first) {
				tenant.forgottenThrough = tenant.head;
				releaseGaps(tenant);
			}
		}
		for (const [id, { namespace, at }] of completed) {
			if (clock - at < maxAgeMs) {
				break;
			}
			dropReceipt(id, namespace);
		}
	}

	function replay(
		tenantId: string,
		keys: readonly string[],
		requestedEpoch: string,
		from: number,
		now: number,
		maxEntries = Infinity
	): ReplayResult {
		expire(now);
		const tenant = tenants.get(tenantId);
		const floor = tenant?.forgottenThrough ?? reclaimedHead(tenantId);
		const head = tenant?.head ?? floor;
		if (epoch !== requestedEpoch) {
			return { ok: false, reason: 'restart', epoch, head };
		}
		if (
			!Number.isSafeInteger(from) ||
			from < 0 ||
			from > head ||
			from < floor ||
			keys.some((key) => from < (tenant?.discarded.get(key) ?? 0))
		) {
			return { ok: false, reason: 'gap', epoch, head };
		}
		const entries: LogEntry[] = [];
		if (!tenant || from === head) {
			return { ok: true, epoch, head, entries };
		}
		// oxlint-disable-next-line code-rules/no-array-copy-chains -- PERF: a loop here makes V8 retain more compiled code, with no measured CPU or allocation gain.
		const cursors = [...new Set(keys)].flatMap((key) => {
			const source = tenant.sources.get(key);
			if (!source) {
				return [];
			}
			let left = source.start;
			let right = source.entries.length;
			while (left < right) {
				const mid = (left + right) >>> 1;
				if (source.entries[mid]!.seq <= from) {
					left = mid + 1;
				} else {
					right = mid;
				}
			}
			return left < source.entries.length ? [{ entries: source.entries, offset: left }] : [];
		});
		if (cursors.length > 4) {
			type Cursor = (typeof cursors)[number];
			const sequence = (cursor: Cursor) => cursor.entries[cursor.offset]!.seq;
			const siftDown = (start: number, cursor: Cursor) => {
				let index = start;
				while (index * 2 + 1 < cursors.length) {
					let child = index * 2 + 1;
					if (child + 1 < cursors.length && sequence(cursors[child + 1]!) < sequence(cursors[child]!)) {
						child++;
					}
					if (sequence(cursor) <= sequence(cursors[child]!)) {
						break;
					}
					cursors[index] = cursors[child]!;
					index = child;
				}
				cursors[index] = cursor;
			};
			for (let i = (cursors.length >>> 1) - 1; i >= 0; i--) {
				siftDown(i, cursors[i]!);
			}
			while (entries.length < maxEntries && cursors.length) {
				const cursor = cursors[0]!;
				entries.push(cursor.entries[cursor.offset++]!);
				const next = cursor.offset === cursor.entries.length ? cursors.pop()! : cursor;
				if (cursors.length) {
					siftDown(0, next);
				}
			}
		} else {
			while (entries.length < maxEntries && cursors.length) {
				let first = 0;
				for (let i = 1; i < cursors.length; i++) {
					const cursor = cursors[i]!;
					const best = cursors[first]!;
					if (cursor.entries[cursor.offset]!.seq < best.entries[best.offset]!.seq) {
						first = i;
					}
				}
				const cursor = cursors[first]!;
				const entry = cursor.entries[cursor.offset++]!;
				entries.push(entry);
				if (cursor.offset === cursor.entries.length) {
					cursors[first] = cursors.at(-1)!;
					cursors.pop();
				}
			}
		}
		return { ok: true, epoch, head, entries };
	}

	return {
		_tier: 'memory',
		get epoch() {
			return epoch;
		},
		expire,
		head,
		append(input) {
			const seq = nextLogSequence(head(input.tenantId));
			const { now, ...data } = commitRevisions(input, seq);
			if (data.sourceScope !== `${data.tenantId}\0${data.scopeKey}`) {
				throw syncError('Protocol', 'Inconsistent log source scope');
			}
			const serialized = JSON.stringify(data);
			expire(now);
			let tenant = tenants.get(data.tenantId);
			if (!tenant) {
				if (data.tenantId.length > 256) {
					throw syncError('RateLimited', 'Log tenant capacity exceeded');
				}
				if (tenants.size >= MAX_TENANTS) {
					for (const [id, partition] of tenants) {
						if (!partition.first && clock - partition.lastAppendAt >= maxAgeMs) {
							releaseGaps(partition);
							// EDGE_CASE: Collisions can require a fresh snapshot, but never reuse a reclaimed sequence.
							reclaimedHeads ??= new Float64Array(MAX_TENANTS);
							const bucket = headBucket(id);
							reclaimedHeads[bucket] = Math.max(reclaimedHeads[bucket]!, partition.head);
							tenants.delete(id);
						}
					}
					if (tenants.size >= MAX_TENANTS) {
						throw syncError('RateLimited', 'Log tenant capacity exceeded');
					}
				}
				tenant = new TenantLog();
				tenant.head = tenant.forgottenThrough = seq - 1;
				tenants.set(data.tenantId, tenant);
			}
			tenant.lastAppendAt = clock;
			tenant.head = seq;
			// SAFETY: `serialized` is JSON.stringify(data), so the parsed value has data's JSON shape.
			const detached = JSON.parse(serialized) as typeof data;
			deepFreeze(detached);
			const entry: LogEntry = Object.freeze({
				...detached,
				seq,
				epoch,
				ts: now,
				bytes: byteLengthUtf8(serialized)
			});
			if (entry.bytes > capacity || maxAgeMs === 0) {
				discard(tenant, entry);
				return entry;
			}
			while (global.first && global.bytes + entry.bytes > maxGlobalBytes) {
				evict(global.first);
			}
			while (tenant.first && tenant.bytes + entry.bytes > maxTenantBytes) {
				evict(tenant.first);
			}
			const feed = tenant.feeds.get(data.feedName) ?? new Bucket('feedPrev', 'feedNext');
			while (feed.first && feed.bytes + entry.bytes > maxPerFeedBytes) {
				evict(feed.first);
			}
			tenant.feeds.set(data.feedName, feed);
			const retained: RetainedEntry = { entry, retainedAt: clock, tenant, feed };
			global.push(retained);
			tenant.push(retained);
			feed.push(retained);
			entryCount++;
			const source = tenant.sources.get(data.sourceScope);
			if (source) {
				source.entries.push(entry);
			} else {
				tenant.sources.set(data.sourceScope, { entries: [entry], start: 0 });
			}
			return entry;
		},
		replay(tenantId, _feedName, scopeKey, requestedEpoch, from, now, maxEntries) {
			return replay(tenantId, [`${tenantId}\0${scopeKey}`], requestedEpoch, from, now, maxEntries);
		},
		replaySources: replay,
		getReceipt(key, now) {
			if (now !== undefined) {
				expire(now);
			}
			return receipts.entries.get(receiptId(key))?.value;
		},
		beginReceipt(key, meta) {
			if (isNamespaceRetired(key.tenantId, key.clientNamespace)) {
				return { kind: 'conflict', message: 'Retry horizon expired' };
			}
			const id = receiptId(key);
			const { now, ...identity } = meta;
			expire(now);
			const record = receipts.entries.get(id)?.value;
			if (record) {
				if (
					record.contractVersion !== meta.contractVersion ||
					record.action !== meta.action ||
					record.paramsHash !== meta.paramsHash ||
					record.inputHash !== meta.inputHash ||
					record.identity !== meta.identity
				) {
					return { kind: 'conflict', message: 'Mutation ID already used with a different request' };
				}
				return { kind: 'existing', record };
			}
			const value: MutationReceiptRecord = { ...identity, ts: now, status: 'in_flight' };
			if (!admitReceipt(id, value, 512)) {
				return { kind: 'conflict', message: 'Mutation receipt capacity exceeded' };
			}
			const namespace = namespaceKey(key.tenantId, key.clientNamespace);
			const ids = receiptsByNamespace.get(namespace);
			if (ids) {
				ids.add(id);
			} else {
				receiptsByNamespace.set(namespace, new Set([id]));
			}
			return { kind: 'started' };
		},
		finishReceipt(key, result) {
			const id = receiptId(key);
			const record = receipts.entries.get(id)?.value;
			if (record?.status !== 'in_flight') {
				return;
			}
			const namespace = namespaceKey(key.tenantId, key.clientNamespace);
			if (isNamespaceRetired(key.tenantId, key.clientNamespace)) {
				dropReceipt(id, namespace);
				throw syncError('OutcomeUnknown', 'Retry horizon expired during mutation');
			}
			const { now, ...fields } = result;
			expire(now);
			const finished: MutationReceiptRecord = { ...record, ...fields, ts: now };
			if (!admitReceipt(id, finished)) {
				const error = syncError('OutcomeUnknown', 'Mutation outcome exceeds receipt capacity');
				const failed: MutationReceiptRecord = {
					...record,
					ts: now,
					status: 'failed',
					error: error.toWire()
				};
				if (receipts.put(id, failed, maxReceipts)) {
					markCompleted(id, namespace);
				} else {
					dropReceipt(id, namespace);
				}
				throw error;
			}
			markCompleted(id, namespace);
		},
		isNamespaceRetired,
		retireNamespace(tenantId, clientNamespace) {
			const namespace = namespaceKey(tenantId, clientNamespace);
			if (namesClosed || retired.has(namespace)) {
				return;
			}
			const cost = 32 + namespace.length * 2;
			if (retiredBytes + cost <= MAX_GAP_INDEX_BYTES) {
				retired.add(namespace);
				retiredBytes += cost;
			} else {
				// EDGE_CASE: Never forget a retired namespace and accept it as a fresh one.
				namesClosed = true;
				retired.clear();
			}
			for (const id of receiptsByNamespace.get(namespace) ?? []) {
				if (completed.has(id)) {
					dropReceipt(id, namespace);
				}
			}
		},
		stats() {
			return { globalBytes: global.bytes, entryCount, receiptCount: receipts.entries.size };
		},
		nextSnapshotSeq() {
			snapshotSeq = Math.max(snapshotSeq + 1, Date.now() * 1024);
			return snapshotSeq;
		}
	};
}

const ownedTxAdapters = new WeakSet<TxLogStorageAdapter>();

export function isOwnedTxAdapter(adapter: TxLogStorageAdapter): boolean {
	return ownedTxAdapters.has(adapter);
}

export function createMemoryTxLogAdapter(options?: MemoryLogOptions): TxLogStorageAdapter {
	const log = memoryLog(options);
	const { _tier: _ignore, ...base } = log;
	const jobs = new BoundedRecords<DurableJobRecord>();
	const maxJobs = limit(options?.maxReceipts, 50_000);
	const wakes = new Map<string, true>();
	const adapter: TxLogStorageAdapter = {
		...base,
		get epoch() {
			return log.epoch;
		},
		applyWake(wakeId, input) {
			const key = JSON.stringify([input.tenantId, wakeId]);
			if (wakes.has(key)) {
				return { applied: false };
			}
			// EDGE_CASE: Forgetting an unacknowledged wake would allow it to append twice.
			if (wakes.size >= maxJobs || key.length > 512) {
				throw syncError('RateLimited', 'Wake marker capacity exceeded');
			}
			const entry = log.append(input);
			wakes.set(key, true);
			return { applied: true, entry };
		},
		putJob(record) {
			const key = JSON.stringify([record.tenantId, record.jobId]);
			if (!jobs.put(key, record, maxJobs)) {
				throw syncError('RateLimited', 'Durable job capacity exceeded');
			}
		},
		getJob(tenantId, jobId) {
			return jobs.entries.get(JSON.stringify([tenantId, jobId]))?.value;
		}
	};
	ownedTxAdapters.add(adapter);
	return adapter;
}

const SNAPSHOT_SEQ_MAP = Symbol.for('sync-resource.snapshotSeqMap');

export function allocateSnapshotSeq(source: object & { readonly nextSnapshotSeq?: () => number }): number {
	if (source.nextSnapshotSeq) {
		return source.nextSnapshotSeq();
	}
	// SAFETY: This Symbol.for slot is written only by this function, as a WeakMap<object, number>.
	const root = globalThis as { [SNAPSHOT_SEQ_MAP]?: WeakMap<object, number> };
	const fallback = (root[SNAPSHOT_SEQ_MAP] ??= new WeakMap<object, number>());
	const next = Math.max((fallback.get(source) ?? 0) + 1, Date.now() * 1024);
	fallback.set(source, next);
	return next;
}

export function txLog(adapter: TxLogStorageAdapter = createMemoryTxLogAdapter()): TxLog {
	const owned = ownedTxAdapters.has(adapter);
	const prepare = (input: AppendLogInput) => commitRevisions(input, nextLogSequence(adapter.head(input.tenantId)));
	const applyWake = adapter.applyWake?.bind(adapter);
	return {
		_tier: 'transactional',
		get epoch() {
			return adapter.epoch;
		},
		head: adapter.head.bind(adapter),
		nextSnapshotSeq: () => allocateSnapshotSeq(adapter),
		expire: adapter.expire?.bind(adapter),
		append(input) {
			return owned ? adapter.append(input) : adapter.append(prepare(input));
		},
		replay: adapter.replay.bind(adapter),
		replaySources: adapter.replaySources?.bind(adapter),
		getReceipt: adapter.getReceipt.bind(adapter),
		beginReceipt: adapter.beginReceipt.bind(adapter),
		finishReceipt: adapter.finishReceipt.bind(adapter),
		isNamespaceRetired: adapter.isNamespaceRetired.bind(adapter),
		retireNamespace: adapter.retireNamespace.bind(adapter),
		putJob: adapter.putJob.bind(adapter),
		getJob: adapter.getJob.bind(adapter),
		stats: adapter.stats.bind(adapter),
		withTransaction: adapter.withTransaction?.bind(adapter),
		applyWake: applyWake && (owned ? applyWake : (wakeId, input) => applyWake(wakeId, prepare(input)))
	};
}
