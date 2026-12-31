import { ACTOR_FEED_NAME } from '../contract/index.ts';
import { byteLengthUtf8, DEFAULT_CREDIT, encodeUtf8, encodeWireFrame } from '../shared/index.ts';
import type { DeltaBody, DeltaOp, JsonValue, ResetReason, ServerWireFrame } from '../shared/index.ts';

export const DEFAULT_CONN_PENDING_BYTES = 64 * 1024;
export const DEFAULT_GLOBAL_PENDING_BYTES = 256 * 1024 * 1024;

export interface ConnectionSink {
	clearPending?(): void;
	// EDGE_CASE: Frames are shared across recipients; sinks must not mutate their bytes.
	writePreEncodedSse?(sseFrameBytes: Uint8Array): boolean;
	writePreEncodedText?(line: string): boolean;
	writeFrame(frameJson: string, frameBytes?: Uint8Array): boolean;
	writeCoalescedDelta(header: string, bodyBytes: Uint8Array): boolean;
	writeHeartbeat(): boolean;
	bufferedBytes(): number;
	close(reason?: string): void;
}

export interface SubSlot {
	readonly conn: ConnectionSlot;
	readonly subId: string;
	readonly gen: number;
	readonly targetToken: string;
	eventPrefix?: string;
	readonly feedName: string;
	readonly scopeKey: string;
	readonly sourceScopes: readonly string[];
	readonly classKey: string;
	readonly kind: 'collection' | 'value' | 'lens' | 'events';
	state: 'awaiting_snapshot' | 'catching_up' | 'live' | 'revoked';
	sentSeq: number;
	ackSeq: number;
	epoch: string;
	credit: number;
	lastGrantSeq?: number;
	policyGen: number;
	pendingThrough?: number;
	coveredThrough?: number;
	readonly lastSeq: number;
}

export interface ConnectionSlot {
	readonly connId: string;
	readonly principalId: string;
	readonly tenantId: string;
	readonly actorId?: string;
	readonly clientNamespace: string;
	readonly browserGroup: string;
	readonly authSession: string;
	readonly term: number;
	sessionGen: number;
	policyGen: number;
	readonly sink: ConnectionSink;
	readonly subs: Map<string, SubSlot>;
	readonly maxPendingBytes: number;
	readonly maxFrameBytes?: number;
	closed: boolean;
}

export interface BroadcastDeltaInput {
	readonly sourceScope: string;
	readonly epoch: string;
	readonly fromExclusive: number;
	readonly throughInclusive: number;
	readonly ops: readonly DeltaOp[];
	readonly writerNamespace?: string;
	readonly writerActorId?: string;
	readonly mutationId?: string;
	readonly projectLens?: (slot: SubSlot, ops: readonly DeltaOp[]) => readonly DeltaOp[];
	readonly tenantId?: string;
}

export interface RouterOptions {
	readonly maxConnectionsPerPrincipal?: number;
	readonly maxCredit?: number;
	readonly maxSubscriptionsPerConnection?: number;
	readonly maxGlobalPendingBytes?: number;
}

interface TenantProgress {
	connections: number;
	epoch?: string;
	through?: number;
	floor?: number;
}

interface BroadcastPayload {
	readonly bodyJson: string;
	byteLength?: number;
	textCache?: Map<string, string>;
	bytes?: Uint8Array;
	sseCache?: SseFrameCache;
}

type DeltaClass = {
	readonly body: DeltaBody;
	recipients?: Map<ConnectionSlot, SubSlot | SubSlot[]>;
} & (BroadcastPayload | { readonly shared: BroadcastPayload });

function payloadOf(group: DeltaClass): BroadcastPayload {
	return 'shared' in group ? group.shared : group;
}

class DeltaPayloads {
	readonly #byOps = new Map<readonly DeltaOp[], Map<number, BroadcastPayload>>();
	#byJson?: Map<string, Map<number, BroadcastPayload>>;

	at(ops: readonly DeltaOp[]): Map<number, BroadcastPayload> {
		let positions = this.#byOps.get(ops);
		if (!positions) {
			if (!this.#byOps.size) {
				positions = new Map();
			} else {
				if (!this.#byJson) {
					this.#byJson = new Map();
					for (const [prior, payloads] of this.#byOps) {
						this.#byJson.set(JSON.stringify(prior), payloads);
					}
				}
				const json = JSON.stringify(ops);
				positions = this.#byJson.get(json);
				if (!positions) {
					positions = new Map();
					this.#byJson.set(json, positions);
				}
			}
			this.#byOps.set(ops, positions);
		}
		return positions;
	}
}

const SSE_PREFIX = 'data: ';
const SSE_SUFFIX = encodeUtf8('\n\n');
const SSE_OVERHEAD = SSE_PREFIX.length + SSE_SUFFIX.byteLength;

export function buildSseFrame(prefix: Uint8Array, body: Uint8Array): Uint8Array {
	const frame = new Uint8Array(prefix.byteLength + body.byteLength + SSE_SUFFIX.byteLength);
	frame.set(prefix);
	frame.set(body, prefix.byteLength);
	frame.set(SSE_SUFFIX, prefix.byteLength + body.byteLength);
	return frame;
}

interface CacheBudget {
	bytes: number;
}

const BROADCAST_CACHE_MAX_BYTES = 1024 * 1024;

function reserveCacheBytes(budget: CacheBudget, bytes: number): boolean {
	if (budget.bytes + bytes > BROADCAST_CACHE_MAX_BYTES) {
		return false;
	}
	budget.bytes += bytes;
	return true;
}

function cachedText(
	cache: Map<string, string>,
	key: string,
	tail: string,
	tailBytes: number,
	budget: CacheBudget,
	separator = ''
): string {
	const cached = cache.get(key);
	if (cached !== undefined) {
		return cached;
	}
	const line = key + separator + tail;
	if (reserveCacheBytes(budget, byteLengthUtf8(key) + separator.length + tailBytes)) {
		cache.set(key, line);
	}
	return line;
}

class SseFrameCache {
	readonly #frames = new Map<string, Uint8Array>();

	get(key: string, body: Uint8Array, budget: CacheBudget, separator = ''): Uint8Array {
		const cached = this.#frames.get(key);
		if (cached) {
			return cached;
		}
		const frame = buildSseFrame(encodeUtf8(SSE_PREFIX + key + separator), body);
		// PERF: Unique tab IDs must not retain a full body copy per recipient.
		if (reserveCacheBytes(budget, frame.byteLength)) {
			this.#frames.set(key, frame);
		}
		return frame;
	}
}

function termKey(conn: ConnectionSlot): string {
	return JSON.stringify([conn.tenantId, conn.principalId, conn.browserGroup, conn.authSession]);
}

function actorKey(tenantId: string, actorId: string): string {
	return `\0actor${JSON.stringify([tenantId, actorId])}`;
}

function indexAdd<V>(index: Map<string, Set<V>>, key: string, value: V): void {
	const entries = index.get(key);
	if (entries) {
		entries.add(value);
	} else {
		index.set(key, new Set([value]));
	}
}

function indexRemove<V>(index: Map<string, Set<V>>, key: string, value: V): void {
	const entries = index.get(key);
	entries?.delete(value);
	if (entries?.size === 0) {
		index.delete(key);
	}
}

function principalView(
	index: ReadonlyMap<string, ConnectionSlot | Set<ConnectionSlot>>
): ReadonlyMap<string, ReadonlySet<ConnectionSlot>> {
	const asSet = (entry: ConnectionSlot | Set<ConnectionSlot>) => (entry instanceof Set ? entry : new Set([entry]));
	return {
		get size() {
			return index.size;
		},
		get(key) {
			const entry = index.get(key);
			return entry && asSet(entry);
		},
		has: (key) => index.has(key),
		keys: () => index.keys(),
		*values() {
			for (const value of index.values()) {
				yield asSet(value);
			}
			return undefined;
		},
		*entries() {
			for (const [key, value] of index) {
				yield [key, asSet(value)];
			}
			return undefined;
		},
		[Symbol.iterator]() {
			return this.entries();
		},
		forEach(callback, thisArg) {
			for (const [key, value] of this) {
				callback.call(thisArg, value, key, this);
			}
		}
	};
}

export class ConnectionRouter {
	readonly connections = new Map<string, ConnectionSlot>();
	readonly #principals = new Map<string, ConnectionSlot | Set<ConnectionSlot>>();
	readonly principalConns = principalView(this.#principals);
	readonly scopeIndex = new Map<string, Set<SubSlot>>();
	readonly winningTerms = new Map<string, { readonly term: number; readonly conn?: ConnectionSlot }>();
	readonly #inactiveTerms = new Set<string>();
	readonly #removedGenerations = new WeakMap<ConnectionSlot, Map<string, number>>();
	readonly #pending = new Map<ConnectionSlot, number>();
	readonly #maxGlobalPending: number;
	#pendingBytes = 0;
	#actorKeys = 0;
	readonly #tenantProgress = new Map<string, TenantProgress>();
	readonly #maxConnections: number;
	readonly #maxCredit: number;
	readonly #maxSubscriptions: number;
	#subscriptionCount = 0;

	constructor(options?: RouterOptions) {
		this.#maxGlobalPending = options?.maxGlobalPendingBytes ?? DEFAULT_GLOBAL_PENDING_BYTES;
		this.#maxConnections = options?.maxConnectionsPerPrincipal ?? 128;
		this.#maxCredit = options?.maxCredit ?? 16 * DEFAULT_CREDIT;
		this.#maxSubscriptions = options?.maxSubscriptionsPerConnection ?? 4096;
	}

	activeTenants(): IterableIterator<string> {
		return this.#tenantProgress.keys();
	}

	registerConnection(conn: ConnectionSlot): boolean {
		if (
			conn.closed ||
			conn.subs.size !== 0 ||
			this.connections.has(conn.connId) ||
			!Number.isSafeInteger(conn.term) ||
			conn.term < 0
		) {
			return false;
		}
		const key = termKey(conn);
		const winner = this.winningTerms.get(key);
		const principal = this.#principals.get(conn.principalId);
		if (
			(winner && (conn.term < winner.term || (winner.conn && conn.term === winner.term))) ||
			(principal instanceof Set ? principal.size : Number(principal !== undefined)) -
				Number(winner?.conn !== undefined) >=
				this.#maxConnections
		) {
			return false;
		}
		if (!winner && this.winningTerms.size >= 100_000) {
			const oldest = this.#inactiveTerms.values().next().value;
			if (oldest === undefined) {
				return false;
			}
			this.#inactiveTerms.delete(oldest);
			this.winningTerms.delete(oldest);
		}
		this.#inactiveTerms.delete(key);
		this.connections.set(conn.connId, conn);
		if (principal instanceof Set) {
			principal.add(conn);
		} else {
			this.#principals.set(conn.principalId, principal ? new Set([principal, conn]) : conn);
		}
		const progress = this.#tenantProgress.get(conn.tenantId);
		if (progress) {
			progress.connections++;
		} else {
			this.#tenantProgress.set(conn.tenantId, { connections: 1 });
		}
		this.winningTerms.set(key, { term: conn.term, conn });
		if (winner?.conn) {
			this.#close(winner.conn, 'stale_leader');
		}
		return this.isTermValid(conn);
	}

	isTermValid(conn: ConnectionSlot): boolean {
		return !conn.closed && this.connections.get(conn.connId) === conn;
	}

	removeConnection(connId: string): void {
		const conn = this.connections.get(connId);
		if (!conn) {
			return;
		}
		conn.closed = true;
		this.#setPending(conn, 0);
		this.#removedGenerations.delete(conn);
		for (const sub of conn.subs.values()) {
			this.#unlinkSub(conn, sub);
		}
		this.connections.delete(connId);
		const principal = this.#principals.get(conn.principalId);
		if (principal instanceof Set) {
			principal.delete(conn);
			if (principal.size === 1) {
				const remaining = principal.values().next().value;
				if (remaining) {
					this.#principals.set(conn.principalId, remaining);
				}
			}
		} else {
			this.#principals.delete(conn.principalId);
		}
		const progress = this.#tenantProgress.get(conn.tenantId);
		if (progress && --progress.connections === 0) {
			this.#tenantProgress.delete(conn.tenantId);
		}
		const key = termKey(conn);
		if (this.winningTerms.get(key)?.conn === conn) {
			this.winningTerms.set(key, { term: conn.term });
			this.#inactiveTerms.add(key);
		}
	}

	#close(conn: ConnectionSlot, reason: string): void {
		if (!conn.closed) {
			this.removeConnection(conn.connId);
			try {
				conn.sink.close(reason);
			} catch {
				// EDGE_CASE: Transport teardown must not interrupt fan-out.
			}
		}
	}

	#indexSub(sub: SubSlot, add: boolean): void {
		const { conn } = sub;
		const update = add ? indexAdd : indexRemove;
		if (sub.feedName === ACTOR_FEED_NAME) {
			const key = actorKey(conn.tenantId, conn.actorId ?? conn.principalId);
			const existed = this.scopeIndex.has(key);
			update(this.scopeIndex, key, sub);
			this.#actorKeys += Number(this.scopeIndex.has(key)) - Number(existed);
		} else {
			for (const scope of sub.sourceScopes) {
				update(this.scopeIndex, scope, sub);
			}
		}
	}

	#unlinkSub(conn: ConnectionSlot, sub: SubSlot): void {
		sub.state = 'revoked';
		conn.subs.delete(sub.subId);
		this.#indexSub(sub, false);
		this.#subscriptionCount--;
	}

	#rememberRemoval(conn: ConnectionSlot, subId: string, gen: number, deferClose = false): boolean {
		let removed = this.#removedGenerations.get(conn);
		if (!removed) {
			removed = new Map();
			this.#removedGenerations.set(conn, removed);
		}
		const previous = removed.get(subId);
		if (previous === undefined && removed.size >= 2 * this.#maxSubscriptions) {
			if (!deferClose) {
				this.#close(conn, 'subscription_limit');
			}
			return true;
		}
		if (previous === undefined || gen > previous) {
			removed.set(subId, gen);
		}
		return false;
	}

	addSub(connId: string, slot: SubSlot): boolean {
		const conn = slot.conn;
		const existing = conn.subs.get(slot.subId);
		const removed = this.#removedGenerations.get(conn);
		if (
			conn.connId !== connId ||
			!this.isTermValid(conn) ||
			slot.state === 'revoked' ||
			slot.policyGen !== conn.policyGen ||
			!Number.isSafeInteger(slot.gen) ||
			slot.gen <= 0 ||
			!/^[\w.-]+$/u.test(slot.subId) ||
			slot.gen <= (existing?.gen ?? removed?.get(slot.subId) ?? 0) ||
			(!existing && conn.subs.size >= this.#maxSubscriptions)
		) {
			return false;
		}
		if (existing) {
			this.#unlinkSub(conn, existing);
		}
		if (removed?.delete(slot.subId) && !removed.size) {
			this.#removedGenerations.delete(conn);
		}
		if (slot.kind === 'events') {
			slot.eventPrefix = `{"t":"event","subId":${JSON.stringify(slot.subId)},"gen":${slot.gen}`;
		}
		slot.credit = Math.max(0, Math.min(slot.credit, this.#maxCredit));
		this.#subscriptionCount++;
		conn.subs.set(slot.subId, slot);
		this.#indexSub(slot, true);
		return true;
	}

	removeSub(connId: string, subId: string, gen: number): void {
		const conn = this.connections.get(connId);
		const sub = conn?.subs.get(subId);
		if (!conn || !Number.isSafeInteger(gen) || gen <= 0 || (sub && sub.gen > gen)) {
			return;
		}
		if (sub) {
			this.#unlinkSub(conn, sub);
		}
		this.#rememberRemoval(conn, subId, gen);
	}

	ackSub(connId: string, subId: string, gen: number, seq: number): void {
		const sub = this.connections.get(connId)?.subs.get(subId);
		if (sub?.gen === gen && Number.isSafeInteger(seq) && seq <= Math.max(sub.sentSeq, sub.coveredThrough ?? 0)) {
			sub.ackSeq = Math.max(sub.ackSeq, seq);
		}
	}

	addCredit(connId: string, subId: string, gen: number, add: number, grantSeq?: number): void {
		const sub = this.connections.get(connId)?.subs.get(subId);
		if (
			sub?.gen === gen &&
			Number.isSafeInteger(add) &&
			add > 0 &&
			(grantSeq === undefined || (Number.isSafeInteger(grantSeq) && grantSeq > (sub.lastGrantSeq ?? -1)))
		) {
			sub.lastGrantSeq = grantSeq ?? sub.lastGrantSeq;
			sub.credit = Math.min(this.#maxCredit, sub.credit + add);
		}
	}

	revokePrincipalScope(principalId: string, scopeKey: string, reason?: string): void {
		const principal = this.#principals.get(principalId);
		for (const conn of principal instanceof Set ? principal : principal ? [principal] : []) {
			conn.policyGen++;
			const revoked: SubSlot[] = [];
			let limitExceeded = false;
			for (const sub of conn.subs.values()) {
				if (sub.scopeKey === scopeKey || sub.sourceScopes.includes(scopeKey)) {
					this.#unlinkSub(conn, sub);
					if (this.#rememberRemoval(conn, sub.subId, sub.gen, true)) {
						limitExceeded = true;
					}
					revoked.push(sub);
				} else {
					sub.policyGen = conn.policyGen;
				}
			}
			if (!revoked.length) {
				continue;
			}
			try {
				const pending = conn.sink.bufferedBytes();
				const clearPending = conn.sink.clearPending?.bind(conn.sink);
				if (clearPending) {
					clearPending();
					this.#setPending(conn, 0);
				}
				// EDGE_CASE: Queue revocations before enforcing backpressure or removal limits so clients can purge revoked data.
				let failed = false;
				for (const { subId, gen } of revoked) {
					const json = encodeWireFrame({ t: 'revoked', subId, gen, scope: scopeKey, reason });
					if (byteLengthUtf8(json) > (conn.maxFrameBytes ?? Infinity) || !conn.sink.writeFrame(json)) {
						failed = true;
					}
				}
				if (failed || limitExceeded || (pending > 0 && !clearPending)) {
					this.#close(conn, failed ? 'revoked' : limitExceeded ? 'subscription_limit' : 'slow_reader');
				} else if (this.#sample(conn, 'slow_reader') && pending > 0) {
					for (const sub of conn.subs.values()) {
						this.resetSub(sub, 'gap');
					}
				}
			} catch {
				this.#close(conn, 'revoked');
			}
		}
	}

	#setPending(conn: ConnectionSlot, bytes: number): void {
		this.#pendingBytes += bytes - (this.#pending.get(conn) ?? 0);
		if (bytes) {
			this.#pending.set(conn, bytes);
		} else {
			this.#pending.delete(conn);
		}
	}

	#sample(conn: ConnectionSlot, reason?: string, extra = 0): boolean {
		if (conn.closed) {
			return false;
		}
		try {
			const queued = conn.sink.bufferedBytes();
			if (conn.closed) {
				return false;
			}
			if (Number.isSafeInteger(queued) && queued >= 0) {
				this.#setPending(conn, queued);
				if (
					queued + extra <= conn.maxPendingBytes &&
					(queued + extra === 0 || this.#pendingBytes + extra <= this.#maxGlobalPending)
				) {
					return true;
				}
			}
		} catch {
			// EDGE_CASE: A transport can fail while sampling its queue.
		}
		if (reason) {
			this.#close(conn, reason);
		}
		return false;
	}

	#sendSampled(
		conn: ConnectionSlot,
		frame?: string,
		body?: Uint8Array,
		sse?: Uint8Array,
		preEncodedText = false,
		ephemeral = false
	): boolean {
		const reason = frame === undefined && !sse ? 'heartbeat_failed' : 'slow_reader';
		try {
			const written = sse
				? conn.sink.writePreEncodedSse?.(sse)
				: frame === undefined
					? conn.sink.writeHeartbeat()
					: body
						? conn.sink.writeCoalescedDelta(frame, body)
						: preEncodedText
							? conn.sink.writePreEncodedText?.(frame)
							: conn.sink.writeFrame(frame);
			if (written) {
				return this.#sample(conn, ephemeral ? undefined : reason) || ephemeral;
			}
		} catch {
			// EDGE_CASE: The transport can fail during a write.
		}
		if (!ephemeral) {
			this.#close(conn, reason);
		}
		return false;
	}

	#write(conn: ConnectionSlot, frame: ServerWireFrame): boolean {
		const json = encodeWireFrame(frame);
		if (byteLengthUtf8(json) > (conn.maxFrameBytes ?? Infinity)) {
			this.#close(conn, 'overflow');
			return false;
		}
		return this.#sample(conn, 'slow_reader') && this.#sendSampled(conn, json);
	}

	resetSub(sub: SubSlot, reason: ResetReason): void {
		const { conn } = sub;
		if (conn.subs.get(sub.subId) === sub) {
			this.#unlinkSub(conn, sub);
			this.#rememberRemoval(conn, sub.subId, sub.gen);
			this.#write(conn, { t: 'reset', subId: sub.subId, gen: sub.gen, reason });
		}
	}

	deliverReplay(sub: SubSlot, body: DeltaBody): boolean {
		const { conn } = sub;
		if (!this.#eligible(sub, body, 'catching_up') || !this.#sample(conn, 'slow_reader')) {
			return false;
		}
		if (!this.#eligible(sub, body, 'catching_up')) {
			return false;
		}
		const json = JSON.stringify(body);
		if (sub.targetToken.length + 1 + byteLengthUtf8(json) > (conn.maxFrameBytes ?? Infinity)) {
			this.resetSub(sub, 'overflow');
			return false;
		}
		const sent = conn.sink.writePreEncodedText
			? this.#sendSampled(conn, sub.targetToken + '\t' + json, undefined, undefined, true)
			: this.#sendSampled(conn, sub.targetToken, encodeUtf8(json));
		if (sent) {
			sub.credit--;
			sub.sentSeq = body.throughInclusive;
		}
		return sent;
	}

	#current(sub: SubSlot, state: SubSlot['state'] = 'live'): boolean {
		return !sub.conn.closed && sub.state === state && sub.policyGen === sub.conn.policyGen;
	}

	#eligible(sub: SubSlot, body: DeltaBody, state?: SubSlot['state']): boolean {
		return (
			this.#current(sub, state) &&
			sub.credit > 0 &&
			sub.epoch === body.epoch &&
			sub.sentSeq === body.fromExclusive
		);
	}

	#deliverBroadcast(
		conn: ConnectionSlot,
		header: string,
		group: DeltaClass,
		targets: SubSlot | SubSlot[],
		budget: CacheBudget
	): number {
		const { body } = group;
		if ((!Array.isArray(targets) && !this.#eligible(targets, body)) || !this.#sample(conn, 'slow_reader')) {
			return 0;
		}
		if (Array.isArray(targets)) {
			const count = targets.length;
			let keep = 0;
			for (const sub of targets) {
				if (this.#eligible(sub, body)) {
					targets[keep++] = sub;
				}
			}
			if (!keep) {
				return 0;
			}
			if (keep !== count) {
				targets.length = keep;
				// oxlint-disable-next-line code-rules/no-array-copy-chains -- PERF: map().join() measured faster than a copy loop or string concatenation at 10+ items.
				header = targets.map((sub) => sub.targetToken).join(',');
			}
		} else if (!this.#eligible(targets, body)) {
			return 0;
		} else if (header.length + 1 + this.#bodyLength(payloadOf(group)) > (conn.maxFrameBytes ?? Infinity)) {
			this.resetSub(targets, 'overflow');
			return 0;
		}

		if (!this.#sendPayload(conn, header, payloadOf(group), budget, '\t')) {
			return 0;
		}
		if (Array.isArray(targets)) {
			for (const sub of targets) {
				sub.credit--;
				sub.sentSeq = body.throughInclusive;
			}
			return targets.length;
		}
		targets.credit--;
		targets.sentSeq = body.throughInclusive;
		return 1;
	}

	#bodyLength(payload: BroadcastPayload): number {
		return (payload.byteLength ??= byteLengthUtf8(payload.bodyJson));
	}

	#sendPayload(
		conn: ConnectionSlot,
		header: string,
		payload: BroadcastPayload,
		budget: CacheBudget,
		separator: '' | '\t'
	): boolean {
		const event = separator === '';
		if (conn.sink.writePreEncodedText) {
			const line = cachedText(
				(payload.textCache ??= new Map()),
				header,
				payload.bodyJson,
				this.#bodyLength(payload),
				budget,
				separator
			);
			return this.#sendSampled(conn, line, undefined, undefined, true, event);
		}
		if (event && !conn.sink.writePreEncodedSse) {
			return this.#sendSampled(conn, header + payload.bodyJson, undefined, undefined, false, true);
		}
		const bytes = (payload.bytes ??= encodeUtf8(payload.bodyJson));
		const sse = conn.sink.writePreEncodedSse
			? (payload.sseCache ??= new SseFrameCache()).get(header, bytes, budget, separator)
			: undefined;
		return this.#sendSampled(conn, header, bytes, sse, false, event);
	}

	broadcastDelta(input: BroadcastDeltaInput) {
		const progress = input.tenantId === undefined ? undefined : this.#tenantProgress.get(input.tenantId);
		if (progress) {
			// EDGE_CASE: A journal append outside this router invalidates sparse cursor coverage across the jump.
			if (progress.epoch !== input.epoch || progress.through !== input.fromExclusive) {
				progress.floor = input.fromExclusive;
			}
			progress.epoch = input.epoch;
			progress.through = input.throughInclusive;
		}
		let delivered = 0;
		let encodedPayloads = 0;
		let evicted = 0;
		const subscribers = this.scopeIndex.get(input.sourceScope);
		if (!subscribers?.size) {
			return { delivered, connectionsWritten: 0, encodedPayloads, evicted };
		}
		const encodedClasses = new Map<string, Map<number, DeltaClass>>();
		const frameBudget = { bytes: 0 };
		let singleWritten = 0;
		let projections: Map<string, readonly DeltaOp[] | null> | undefined;
		let sharedPayloads: DeltaPayloads | undefined;
		const baseOps = input.ops.some((op) => op.op === 'advance')
			? input.ops.filter((op) => op.op !== 'advance')
			: input.ops;
		for (const sub of subscribers) {
			const { conn } = sub;
			if (
				conn.closed ||
				sub.kind === 'events' ||
				sub.state === 'revoked' ||
				sub.state === 'awaiting_snapshot' ||
				sub.policyGen !== conn.policyGen ||
				(input.tenantId !== undefined && conn.tenantId !== input.tenantId)
			) {
				continue;
			}
			if (sub.epoch === input.epoch && sub.sentSeq >= input.throughInclusive) {
				continue;
			}
			if (sub.epoch === input.epoch && (sub.state === 'catching_up' || sub.credit <= 0)) {
				if (!this.#sample(conn, 'slow_reader')) {
					evicted++;
					continue;
				}
				if (!this.#current(sub) && !this.#current(sub, 'catching_up')) {
					continue;
				}
				sub.state = 'catching_up';
				sub.pendingThrough = Math.max(sub.pendingThrough ?? 0, input.throughInclusive);
				continue;
			}
			const contiguous =
				sub.sentSeq === input.fromExclusive ||
				(progress?.floor !== undefined &&
					sub.sentSeq < input.fromExclusive &&
					Math.max(sub.sentSeq, sub.coveredThrough ?? 0) >= progress.floor);
			if (sub.epoch !== input.epoch || !contiguous) {
				this.resetSub(sub, sub.epoch === input.epoch ? 'gap' : 'restart');
				evicted += Number(conn.closed);
				continue;
			}
			const isWriter =
				input.mutationId !== undefined &&
				input.writerNamespace === conn.clientNamespace &&
				input.writerActorId === (conn.actorId ?? conn.principalId);
			let ops = baseOps;
			if (sub.kind === 'lens' && input.projectLens) {
				let projection = (projections ??= new Map()).get(sub.feedName);
				if (projection === undefined) {
					try {
						projection = input.projectLens(sub, ops);
					} catch {
						projection = null;
					}
					projections.set(sub.feedName, projection);
				}
				if (projection === null) {
					this.resetSub(sub, 'gap');
					evicted += Number(conn.closed);
					continue;
				}
				ops = projection;
			}
			if (!ops.length && !isWriter) {
				continue;
			}
			let positions = encodedClasses.get(sub.classKey);
			if (!positions) {
				if (!sharedPayloads && encodedClasses.size === 1) {
					sharedPayloads = new DeltaPayloads();
					for (const prior of encodedClasses.values()) {
						for (const [position, group] of prior) {
							sharedPayloads.at(group.body.ops).set(position, payloadOf(group));
						}
					}
				}
				positions = new Map();
				encodedClasses.set(sub.classKey, positions);
			}
			const key = isWriter ? -sub.sentSeq - 1 : sub.sentSeq;
			let group = positions.get(key);
			if (!group) {
				const body: DeltaBody = {
					epoch: input.epoch,
					fromExclusive: sub.sentSeq,
					throughInclusive: input.throughInclusive,
					ops: ops.length ? ops : [{ op: 'advance', through: input.throughInclusive }],
					includedMutations: isWriter && input.mutationId !== undefined ? [input.mutationId] : undefined
				};
				const shared = sharedPayloads?.at(body.ops);
				const payload = shared?.get(key);
				if (payload) {
					group = { body, shared: payload };
				} else {
					group = { body, bodyJson: JSON.stringify(body) };
					shared?.set(key, group);
					encodedPayloads++;
				}
				positions.set(key, group);
			}
			if (conn.subs.size === 1) {
				const sent = this.#deliverBroadcast(conn, sub.targetToken, group, sub, frameBudget);
				singleWritten += sent;
				delivered += sent;
				evicted += Number(conn.closed);
				continue;
			}
			const recipients = (group.recipients ??= new Map());
			const targets = recipients.get(conn);
			if (Array.isArray(targets)) {
				targets.push(sub);
			} else {
				recipients.set(conn, targets ? [targets, sub] : sub);
			}
		}
		let multiWritten: Set<ConnectionSlot> | undefined;
		for (const positions of encodedClasses.values()) {
			for (const group of positions.values()) {
				const { body, recipients } = group;
				if (!recipients) {
					continue;
				}
				for (const [conn, targets] of recipients) {
					if (conn.closed) {
						continue;
					}
					if (!Array.isArray(targets)) {
						if (this.#deliverBroadcast(conn, targets.targetToken, group, targets, frameBudget)) {
							(multiWritten ??= new Set()).add(conn);
							delivered++;
						}
					} else {
						const maxHeader = (conn.maxFrameBytes ?? Infinity) - this.#bodyLength(payloadOf(group)) - 1;
						let header = '';
						let chunk: SubSlot[] = [];
						const flush = () => {
							const sent =
								chunk.length && this.#deliverBroadcast(conn, header, group, chunk, frameBudget);
							if (sent) {
								(multiWritten ??= new Set()).add(conn);
								delivered += sent;
							}
							chunk = [];
							header = '';
						};
						for (const sub of targets) {
							if (!this.#eligible(sub, body)) {
								continue;
							}
							const token = sub.targetToken;
							if (token.length > maxHeader) {
								flush();
								this.resetSub(sub, 'overflow');
								continue;
							}
							if (header.length + 1 + token.length > maxHeader) {
								flush();
							}
							if (this.#eligible(sub, body)) {
								header += header ? ',' + token : token;
								chunk.push(sub);
							}
						}
						flush();
					}
					evicted += Number(conn.closed);
				}
			}
		}
		return { delivered, connectionsWritten: singleWritten + (multiWritten?.size ?? 0), encodedPayloads, evicted };
	}

	#broadcastEvent(subscribers: Set<SubSlot> | undefined, eventId: string, payload: JsonValue) {
		let delivered = 0;
		if (!subscribers?.size) {
			return { delivered, evicted: 0 };
		}
		const event: BroadcastPayload = {
			bodyJson: `,"eventId":${JSON.stringify(eventId)},"payload":${JSON.stringify(payload)}}`
		};
		const tailLength = this.#bodyLength(event);
		const frameBudget = { bytes: 0 };
		let evicted = 0;
		for (const sub of subscribers) {
			const { conn } = sub;
			if (sub.kind !== 'events' || !this.#current(sub)) {
				continue;
			}
			const prefix = sub.eventPrefix;
			if (prefix === undefined) {
				continue;
			}
			const bytes = byteLengthUtf8(prefix) + tailLength;
			if (
				bytes > (conn.maxFrameBytes ?? Infinity) ||
				!this.#sample(
					conn,
					undefined,
					bytes + (conn.sink.writePreEncodedSse && !conn.sink.writePreEncodedText ? SSE_OVERHEAD : 0)
				) ||
				!this.#current(sub)
			) {
				continue;
			}
			delivered += Number(this.#sendPayload(conn, prefix, event, frameBudget, ''));
			evicted += Number(conn.closed);
		}
		return { delivered, evicted };
	}

	broadcastEvent(sourceScope: string, eventId: string, payload: JsonValue) {
		return this.#broadcastEvent(this.scopeIndex.get(sourceScope), eventId, payload);
	}

	broadcastActorEvent(tenantId: string, actorId: string, eventId: string, payload: JsonValue) {
		return this.#broadcastEvent(this.scopeIndex.get(actorKey(tenantId, actorId)), eventId, payload);
	}

	tickHeartbeat(_now?: number) {
		let sent = 0;
		let evicted = 0;
		for (const conn of this.connections.values()) {
			if (this.#sample(conn, 'heartbeat_failed') && this.#sendSampled(conn)) {
				sent++;
			} else {
				evicted++;
			}
		}
		return { sent, evicted };
	}

	stats() {
		return {
			connections: this.connections.size,
			subscriptions: this.#subscriptionCount,
			scopeKeys: this.scopeIndex.size - this.#actorKeys,
			principalKeys: this.#principals.size,
			actorKeys: this.#actorKeys
		};
	}
}
