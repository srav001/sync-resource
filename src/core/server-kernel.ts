import { ACTOR_FEED_NAME, standardCodecAdapter } from '../contract/index.ts';
import type { AnyFeed, AnyLensContract, Contract, EffectSchemaLike, RuntimeCodec } from '../contract/index.ts';
import {
	applyAppendToRope,
	compareSortKeys,
	createRope,
	DEFAULT_CREDIT,
	DEFAULT_MAX_FRAME_BYTES,
	flattenRope,
	fnv1aHash,
	formatSubTarget,
	inRange,
	isJsonObject,
	isJsonValue,
	isString,
	PROTOCOL_VERSION,
	stableJson,
	syncError
} from '../shared/index.ts';
import type {
	AckFrame,
	ActionReqFrame,
	CreditFrame,
	DeltaOp,
	HelloFrame,
	JsonValue,
	SortKey,
	SortRange,
	SubAddSpec,
	SubFrame,
	SubResultEntry,
	SubResultFrame,
	SyncError,
	SyncWireError,
	TextRope,
	WelcomeFrame
} from '../shared/index.ts';
import { allocateSnapshotSeq, checkRevision, MAX_SAFE_LOG_SEQ, REVISION_STRIDE } from './log.ts';
import type {
	AppendLogInput,
	JournalOp,
	LogEntry,
	MutationReceiptKey,
	MutationReceiptRecord,
	ReplayResult,
	SyncLog,
	SyncLogConfig,
	TxLogStorageAdapter
} from './log.ts';
import { ConnectionRouter, DEFAULT_CONN_PENDING_BYTES, DEFAULT_GLOBAL_PENDING_BYTES } from './router.ts';
import type { ConnectionSink, ConnectionSlot, SubSlot } from './router.ts';

export interface PrincipalContext {
	readonly tenantId: string;
	readonly actorId: string;
	readonly principalId: string;
	readonly authSession: string;
	readonly browserGroup?: string;
	readonly policyGen?: number;
	readonly clientNamespace?: string;
}

export interface KernelLimits {
	readonly maxFrameBytes?: number;
	readonly maxPendingBytesPerConn?: number;
	readonly maxGlobalPendingBytes?: number;
	readonly maxConnectionsPerPrincipal?: number;
	readonly defaultCredit?: number;
	readonly heartbeatMs?: number;
	readonly maxPendingWritesPerPrincipal?: number;
}

export type ResolvedSub =
	| { readonly subId: string; readonly gen: number; readonly sourceScopes: readonly string[] }
	| { readonly subId: string; readonly gen: number; readonly denied: SyncWireError };

export type CatchUp = SubSlot;

export interface SubApplication {
	readonly frame: SubResultFrame;
	readonly catchUp: readonly CatchUp[];
}

export type MutationPreparation =
	| { readonly kind: 'reject' | 'outcome_unknown'; readonly error: SyncError }
	| { readonly kind: 'in_flight' }
	| { readonly kind: 'replay_committed' | 'replay_failed'; readonly record: MutationReceiptRecord }
	| { readonly kind: 'execute'; readonly key: MutationReceiptKey };

export interface SnapshotRow {
	readonly key: string;
	readonly row: JsonValue;
	readonly rev: number;
	readonly sortKey?: SortKey;
	readonly sourceScope?: string;
	readonly textGenerations?: Readonly<Record<string, number>>;
}

export interface PositionedSnapshot {
	readonly at: number;
	readonly epoch?: string;
	readonly items: readonly SnapshotRow[];
	readonly range?: SortRange;
	readonly bound?: SortKey;
	readonly next?: string;
	readonly meta?: JsonValue;
	readonly attached?: Readonly<Record<string, readonly SnapshotRow[]>>;
	readonly includedMutations?: readonly string[];
}

export interface SnapshotGrantScope {
	readonly principalId: string;
	readonly actorId: string;
	readonly authSession: string;
	readonly clientNamespace?: string;
	readonly browserGroup?: string;
	readonly subId?: string;
	readonly gen?: number;
	readonly cutGrant?: boolean;
}

export interface SnapshotReplayOptions {
	readonly now?: number;
	readonly actorId?: string;
	readonly principalId?: string;
	readonly grant?: boolean | SnapshotGrantScope;
	readonly query?: JsonValue;
	readonly matches?: (wire: JsonValue) => boolean | 'server-filtered';
	readonly sourceScopes?: readonly string[];
}

export interface FinalizedSnapshot extends PositionedSnapshot {
	readonly epoch: string;
	readonly includedMutations: readonly string[];
	readonly cutGrant?: string;
}

export interface CommitEvent {
	readonly sourceScope?: string;
	readonly eventId?: string;
	readonly payload: JsonValue;
}

export interface PublishCommitInput extends AppendLogInput {
	readonly events?: readonly CommitEvent[];
}

type LensDecodeCache = Map<AnyLensContract['from']['item'], readonly DecodedOp[]>;

export type LensProjection = (
	lens: AnyLensContract,
	sourceScope: string,
	ops: readonly DeltaOp[],
	cache?: LensDecodeCache
) => readonly DeltaOp[];

interface MutationAction {
	readonly retry: 'safe' | 'unsafe';
}

export interface MutationSession {
	readonly log: Pick<SyncLog, 'getJob' | 'putJob'>;
	prepareMutation(
		principal: PrincipalContext,
		req: ActionReqFrame,
		actionSpec: MutationAction,
		now?: number
	): MutationPreparation;
	appendCommit(
		input: PublishCommitInput,
		beforeAppend?: () => void
	): { readonly entry: LogEntry; readonly events: readonly CommitEvent[] };
	finishMutation(key: MutationReceiptKey, result: Parameters<SyncLog['finishReceipt']>[1]): void;
}

export function makeScopeKey(feedName: string, paramsWire: JsonValue): string {
	return `${feedName}\0${stableJson(paramsWire)}`;
}

export function makeSourceScope(tenantId: string, feedName: string, paramsWire: JsonValue): string {
	checkTenant(tenantId);
	return `${tenantId}\0${makeScopeKey(feedName, paramsWire)}`;
}

export function namespaceMismatch(): SyncError {
	return syncError('Forbidden', 'Client namespace does not match the authenticated session');
}

function checkTenant(tenantId: string): void {
	if (tenantId.includes('\0')) {
		throw syncError('Protocol', 'Invalid tenant identifier');
	}
}

function validateLimit(value: number, minimum = 1): number {
	if (!Number.isSafeInteger(value) || value < minimum) {
		throw new RangeError('Invalid kernel limit');
	}
	return value;
}

function hasOutcome(feed: AnyFeed): boolean {
	return (
		(feed._kind === 'collection' || feed._kind === 'value') &&
		Object.values(feed.actions).some((action) => action.outcome !== undefined)
	);
}

type Upsert = Extract<JournalOp, { readonly op: 'upsert' }>;
type DecodedOp = Exclude<DeltaOp, Upsert> | (Omit<Upsert, 'row'> & { readonly row: unknown });

function syncCodec<T>(value: T | Promise<T>): T {
	if (value instanceof Promise) {
		value.catch(() => undefined);
		throw syncError('Conflict', 'Projection requires a synchronous codec or a driver-supplied projection');
	}
	return value;
}

type CodecResolver = (schema: AnyLensContract['from']['item']) => RuntimeCodec<JsonValue, unknown>;

const defaultCodecs = new WeakMap<AnyLensContract['from']['item'], RuntimeCodec<JsonValue, unknown>>();

function resolveDefaultCodec(schema: AnyLensContract['from']['item']): RuntimeCodec<JsonValue, unknown> {
	let codec = defaultCodecs.get(schema);
	if (!codec) {
		// SAFETY: Contract schemas passed here are erased wire schemas compiled by standardCodecAdapter.
		codec = standardCodecAdapter.compile(schema as EffectSchemaLike<unknown, JsonValue>);
		defaultCodecs.set(schema, codec);
	}
	return codec;
}

function defaultDecode(schema: AnyLensContract['from']['item'], value: JsonValue): unknown {
	return syncCodec(resolveDefaultCodec(schema).decode(value));
}

function prepareTxAppend(log: Pick<SyncLog, 'head'>, input: AppendLogInput): AppendLogInput {
	const head = log.head(input.tenantId);
	if (!Number.isSafeInteger(head) || head < 0 || head >= MAX_SAFE_LOG_SEQ) {
		throw syncError('Unavailable', 'Log sequence limit reached');
	}
	const seq = head + 1;
	const base = (seq - 1) * REVISION_STRIDE;
	const end = seq * REVISION_STRIDE;
	const revise = (op: Exclude<JournalOp, { readonly op: 'advance' }>, previous: number, count: number) => {
		checkRevision(op.rev);
		const rev = op.rev <= base ? Math.max(base + count, previous + 1) : op.rev;
		if (count >= REVISION_STRIDE || rev <= previous || rev >= end) {
			throw syncError('Protocol', 'Invalid commit row revision');
		}
		return rev === op.rev ? op : { ...op, rev };
	};
	if (input.ops.length <= 1) {
		const op = input.ops[0];
		if (!op || op.op === 'advance') {
			return input;
		}
		const revised = revise(op, base, 1);
		return revised === op ? input : { ...input, ops: [revised] };
	}
	const revisions = new Map<string, number>();
	let count = 0;
	const ops = input.ops.map((op) => {
		if (op.op === 'advance') {
			return op;
		}
		const key = 'kind' in op ? `\0${op.kind.length}:${op.kind}${op.key}` : `\x01${op.key}`;
		const revised = revise(op, revisions.get(key) ?? base, ++count);
		revisions.set(key, revised.rev);
		return revised;
	});
	return { ...input, ops };
}

function matchesQuery<Q, R>(
	match: ((query: never, item: never) => boolean | 'server-filtered') | undefined,
	query: Q,
	row: R
): boolean {
	// SAFETY: The caller supplies decoded values for the schemas of this erased contract.
	const matched = match
		? match(query as never, row as never)
		: isJsonValue(query) &&
			isJsonObject(query) &&
			isJsonValue(row) &&
			isJsonObject(row) &&
			Object.entries(query).every(
				([key, value]) => Object.hasOwn(row, key) && stableJson(row[key]!) === stableJson(value)
			);
	if (matched === 'server-filtered') {
		throw syncError('Conflict', 'Cannot prove membership in a server-filtered view');
	}
	return matched;
}

export function projectLensFromDecoded<Target>(
	lens: AnyLensContract,
	sourceScope: string,
	decodedOps: readonly DecodedOp[],
	encodeTarget: (value: Target) => JsonValue
): readonly DeltaOp[];
export function projectLensFromDecoded<Target>(
	lens: AnyLensContract,
	sourceScope: string,
	decodedOps: readonly DecodedOp[],
	encodeTarget: (value: Target) => JsonValue | Promise<JsonValue>
): readonly DeltaOp[] | Promise<readonly DeltaOp[]>;
export function projectLensFromDecoded<Target>(
	lens: AnyLensContract,
	sourceScope: string,
	decodedOps: readonly DecodedOp[],
	encodeTarget: (value: Target) => JsonValue | Promise<JsonValue>
): readonly DeltaOp[] | Promise<readonly DeltaOp[]> {
	const sync: DeltaOp[] = [];
	let asyncOps: Promise<DeltaOp>[] | undefined;
	const pushSync = (op: DeltaOp) => {
		if (asyncOps) {
			asyncOps.push(Promise.resolve(op));
		} else {
			sync.push(op);
		}
	};
	const keyFor = (key: string) => (lens.globallyUniqueKeys ? key : JSON.stringify([sourceScope, key]));
	for (const op of decodedOps) {
		if (op.op === 'upsert') {
			const key = keyFor(op.key);
			if (lens.where !== undefined && !matchesQuery(lens.from.match, lens.where, op.row)) {
				pushSync({ op: 'remove', key, rev: op.rev, sourceScope });
				continue;
			}
			let target = op.row;
			if (lens.pick) {
				if (!(target instanceof Object) && !isJsonObject(target)) {
					throw syncError('Protocol', 'Lens pick needs an object row');
				}
				const source = target;
				const picked: Record<PropertyKey, JsonValue> = {};
				for (const field of lens.pick) {
					const descriptor = Object.getOwnPropertyDescriptor(source, field);
					if (descriptor) {
						picked[field] = descriptor.value;
					}
				}
				target = picked;
			} else if (lens.map) {
				// SAFETY: This is the decoded value of lens.from.item.
				target = lens.map(op.row as never);
			}
			const encode = (row: JsonValue): Upsert => ({
				...op,
				key,
				row,
				sourceScope,
				textGenerations: lens.map ? undefined : op.textGenerations
			});
			// SAFETY: The caller chooses the encoder for this lens target.
			const wire = encodeTarget(target as Target);
			if (wire instanceof Promise) {
				const pending = wire.then(encode);
				pending.catch(() => undefined);
				if (asyncOps) {
					asyncOps.push(pending);
				} else {
					asyncOps = sync.map((existing) => Promise.resolve(existing));
					asyncOps.push(pending);
				}
			} else {
				pushSync(encode(wire));
			}
		} else if (op.op === 'remove') {
			pushSync({ ...op, key: keyFor(op.key), sourceScope });
		} else if (op.op === 'append') {
			if (lens.map || lens.where !== undefined) {
				throw syncError('Conflict', 'Projected append requires a fresh lens snapshot');
			}
			if (lens.pick?.includes(op.field)) {
				pushSync({ ...op, key: keyFor(op.key) });
			}
		}
	}
	return asyncOps ? Promise.all(asyncOps) : sync;
}

export function decodeLensOps(
	lens: AnyLensContract,
	ops: readonly DeltaOp[],
	decode: (row: JsonValue) => unknown,
	cache?: LensDecodeCache
): readonly DecodedOp[] {
	// EDGE_CASE: User mapping, matching and target encoding must not share decoded rows.
	const shared = lens.pick && !lens.map && lens.where === undefined && lens.item === undefined ? cache : undefined;
	const schema = lens.from.item;
	const cached = shared?.get(schema);
	if (cached !== undefined) {
		return cached;
	}
	const decoded = ops.map((op) => (op.op === 'upsert' ? { ...op, row: decode(op.row) } : op));
	shared?.set(schema, decoded);
	return decoded;
}

export function createLensProjector(resolveCodec: CodecResolver): LensProjection {
	return (lens, sourceScope, ops, cache) => {
		const source = resolveCodec(lens.from.item);
		const decoded = decodeLensOps(lens, ops, (row) => syncCodec(source.decode(row)), cache);
		const target = lens.item === undefined ? undefined : resolveCodec(lens.item);
		return projectLensFromDecoded(lens, sourceScope, decoded, (value) => {
			// SAFETY: Only the output of this lens reaches its target encoder.
			const wire: unknown = target ? syncCodec(target.encode(value as never)) : value;
			if (!isJsonValue(wire)) {
				throw syncError('Protocol', 'Lens projection needs a JSON wire value');
			}
			return wire;
		});
	};
}

const projectLensOps: LensProjection = createLensProjector(resolveDefaultCodec);

class SnapshotRows {
	readonly #rows = new Map<string, SnapshotRow>();
	readonly #revisions = new Map<string, number>();
	readonly #ropes = new Map<string, Map<string, TextRope>>();

	constructor(rows: readonly SnapshotRow[]) {
		for (const row of rows) {
			checkRevision(row.rev);
			this.#rows.set(row.key, row);
		}
	}

	accepts(key: string, rev: number): boolean {
		return checkRevision(rev) >= this.#revision(key);
	}

	set(key: string, rev: number, row?: SnapshotRow): void {
		if (this.accepts(key, rev)) {
			this.#revisions.set(key, rev);
			this.#ropes.delete(key);
			if (row) {
				this.#rows.set(key, row);
			} else {
				this.#rows.delete(key);
			}
		}
	}

	#revision(key: string): number {
		return this.#revisions.get(key) ?? this.#rows.get(key)?.rev ?? -Infinity;
	}

	append(op: Extract<DeltaOp, { readonly op: 'append' }>): void {
		const row = this.#rows.get(op.key);
		if (!row || !this.accepts(op.key, op.rev)) {
			return;
		}
		if (!isJsonObject(row.row)) {
			throw syncError('Conflict', 'Cannot apply text suffix to a non-object row');
		}
		let fields = this.#ropes.get(op.key);
		if (!fields) {
			fields = new Map();
			this.#ropes.set(op.key, fields);
		}
		const value = Object.hasOwn(row.row, op.field) ? row.row[op.field] : undefined;
		const generations = row.textGenerations;
		const generation = generations && Object.hasOwn(generations, op.field) ? generations[op.field] : undefined;
		const rope = fields.get(op.field);
		if (
			!rope &&
			generation === undefined &&
			op.baseOffset === 0 &&
			isString(value) &&
			value.length &&
			op.textGen > 0
		) {
			throw syncError('Conflict', 'Cannot prove the snapshot text generation');
		}
		const before = rope ?? createRope(isString(value) ? value : '', generation ?? op.textGen);
		const next = applyAppendToRope(before, op);
		if (!next.ok) {
			if (next.reason === 'stale_gen') {
				return;
			}
			throw syncError('Conflict', 'Snapshot text suffix cannot be applied');
		}
		fields.set(op.field, next.rope);
		this.#revisions.set(op.key, op.rev);
	}

	row(key: string): SnapshotRow | undefined {
		const row = this.#rows.get(key);
		const ropes = this.#ropes.get(key);
		if (!row || !ropes || !isJsonObject(row.row)) {
			return row;
		}
		const fields = new Map(Object.entries(row.row));
		const generations = new Map(Object.entries(row.textGenerations ?? {}));
		for (const [field, rope] of ropes) {
			fields.set(field, flattenRope(rope));
			generations.set(field, rope.textGen);
		}
		return {
			...row,
			row: Object.fromEntries(fields),
			rev: this.#revision(key),
			textGenerations: Object.fromEntries(generations)
		};
	}

	items(sort = false): SnapshotRow[] {
		const items = [...this.#rows.values()];
		if (this.#ropes.size) {
			for (let i = 0; i < items.length; i++) {
				const { key } = items[i]!;
				if (this.#ropes.has(key)) {
					items[i] = this.row(key)!;
				}
			}
		}
		if (sort && items.every((row) => row.sortKey !== undefined)) {
			items.sort((left, right) => compareSortKeys(left.sortKey ?? [], right.sortKey ?? []));
		}
		return items;
	}
}

export class ServerKernel<Feeds extends Record<string, AnyFeed> = Record<string, AnyFeed>> {
	readonly contract: Contract<Feeds>;
	readonly log: SyncLog;
	readonly router: ConnectionRouter;
	readonly limits: Required<KernelLimits>;
	readonly #acceptedWrites = new Map<string, Set<string>>();
	readonly #projectLens: LensProjection;
	readonly #initialEpoch: string;
	readonly #awaitingSubResult = new WeakSet<SubSlot>();
	readonly #connGrants = new WeakMap<
		ConnectionSlot,
		Map<
			string,
			{
				readonly token: string;
				readonly gen: number;
				readonly scopeKey: string;
				readonly epoch: string;
				readonly at: number;
			}
		>
	>();

	matchingConnections(tenantId: string, grant: Omit<SnapshotGrantScope, 'subId' | 'gen'>): ConnectionSlot[] {
		const matched: ConnectionSlot[] = [];
		this.router.forEachPrincipalConn(grant.principalId, (conn) => {
			if (
				conn.tenantId === tenantId &&
				conn.actorId === grant.actorId &&
				conn.authSession === grant.authSession &&
				(grant.clientNamespace === undefined || conn.clientNamespace === grant.clientNamespace) &&
				(grant.browserGroup === undefined || grant.browserGroup === conn.browserGroup)
			) {
				matched.push(conn);
			}
		});
		return matched;
	}

	nextSnapshotSeq(): number {
		return allocateSnapshotSeq(this.log);
	}

	retireSnapshotGrant(conn: ConnectionSlot, subId: string, cutGrant?: string): void {
		const grants = this.#connGrants.get(conn);
		const entry = grants?.get(subId);
		if (entry && (cutGrant === undefined || entry.token === cutGrant)) {
			grants!.delete(subId);
		}
	}

	#grantSnapshot(
		tenantId: string,
		scopeKey: string,
		epoch: string,
		at: number,
		grant: boolean | SnapshotGrantScope | undefined
	): string | undefined {
		if (grant === false || grant === true || grant === undefined) {
			return undefined;
		}
		if (grant.subId === undefined || grant.gen === undefined || !grant.cutGrant) {
			return undefined;
		}
		const token = crypto.randomUUID();
		for (const conn of this.matchingConnections(tenantId, grant)) {
			let bySub = this.#connGrants.get(conn);
			if (!bySub) {
				bySub = new Map();
				this.#connGrants.set(conn, bySub);
			}
			bySub.set(grant.subId, { token, gen: grant.gen, scopeKey, epoch, at });
		}
		return token;
	}

	#consumeSnapshotGrant(conn: ConnectionSlot, spec: SubAddSpec, scopeKey: string): boolean {
		const { subId, gen, epoch, at, cutGrant } = spec;
		const grants = this.#connGrants.get(conn);
		const entry = grants?.get(subId);
		grants?.delete(subId);
		return (
			epoch !== undefined &&
			at !== undefined &&
			cutGrant !== undefined &&
			entry !== undefined &&
			entry.token === cutGrant &&
			entry.scopeKey === scopeKey &&
			entry.epoch === epoch &&
			entry.at === at &&
			(gen === entry.gen || gen === entry.gen + 1)
		);
	}

	constructor(
		contract: Contract<Feeds>,
		log: SyncLogConfig<NoInfer<Feeds>>,
		limits?: KernelLimits,
		projectLens: LensProjection = projectLensOps
	) {
		if (log._tier === 'memory') {
			for (const { feed } of contract.feedByName.values()) {
				if (hasOutcome(feed)) {
					throw syncError('Protocol', 'Contracts with durable outcome actions require txLog()');
				}
			}
		}
		this.contract = contract;
		this.log = log;
		this.#initialEpoch = log.epoch;
		this.#projectLens = projectLens;
		this.limits = {
			maxFrameBytes: validateLimit(limits?.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES),
			maxPendingBytesPerConn: validateLimit(limits?.maxPendingBytesPerConn ?? DEFAULT_CONN_PENDING_BYTES),
			maxGlobalPendingBytes: validateLimit(limits?.maxGlobalPendingBytes ?? DEFAULT_GLOBAL_PENDING_BYTES),
			maxConnectionsPerPrincipal: validateLimit(limits?.maxConnectionsPerPrincipal ?? 128, 0),
			defaultCredit: validateLimit(limits?.defaultCredit ?? DEFAULT_CREDIT, 0),
			heartbeatMs: validateLimit(limits?.heartbeatMs ?? 15_000),
			maxPendingWritesPerPrincipal: validateLimit(limits?.maxPendingWritesPerPrincipal ?? 64, 0)
		};
		this.router = new ConnectionRouter({
			maxGlobalPendingBytes: this.limits.maxGlobalPendingBytes,
			maxConnectionsPerPrincipal: this.limits.maxConnectionsPerPrincipal,
			maxCredit: Math.max(this.limits.defaultCredit, DEFAULT_CREDIT) * 16
		});
	}

	handleHello(
		connId: string,
		principal: PrincipalContext,
		frame: HelloFrame,
		sink: ConnectionSink,
		beforeRegister?: (welcome: WelcomeFrame) => void
	): WelcomeFrame {
		if (frame.v !== PROTOCOL_VERSION || frame.contractVersion !== this.contract.version) {
			throw syncError('Protocol', 'Unsupported protocol or contract version');
		}
		if (
			!frame.clientId ||
			(principal.clientNamespace !== undefined && frame.clientId !== principal.clientNamespace)
		) {
			throw namespaceMismatch();
		}
		checkTenant(principal.tenantId);
		const sessionGen = frame.sessionGen ?? 1;
		const proposedBytes = frame.maxFrameBytes ?? this.limits.maxFrameBytes;
		if (
			!Number.isSafeInteger(sessionGen) ||
			sessionGen <= 0 ||
			!Number.isSafeInteger(frame.term) ||
			frame.term < 0 ||
			!Number.isSafeInteger(proposedBytes) ||
			proposedBytes <= 0
		) {
			throw syncError('Protocol', 'Invalid hello session, term, or frame limit');
		}
		const maxFrameBytes = Math.min(this.limits.maxFrameBytes, proposedBytes);
		const conn: ConnectionSlot = {
			connId,
			principalId: principal.principalId,
			tenantId: principal.tenantId,
			actorId: principal.actorId,
			clientNamespace: frame.clientId,
			browserGroup: principal.browserGroup ?? frame.clientId,
			authSession: principal.authSession,
			term: frame.term,
			sessionGen,
			policyGen: principal.policyGen ?? 0,
			sink,
			subs: new Map(),
			maxPendingBytes: this.limits.maxPendingBytesPerConn,
			maxFrameBytes,
			closed: false
		};
		const welcome: WelcomeFrame = {
			t: 'welcome',
			v: PROTOCOL_VERSION,
			contractVersion: this.contract.version,
			sessionId: connId,
			sessionGen,
			term: frame.term,
			maxFrameBytes,
			defaultCredit: this.limits.defaultCredit,
			heartbeatMs: this.limits.heartbeatMs
		};
		beforeRegister?.(welcome);
		if (!this.router.registerConnection(conn)) {
			throw syncError('Conflict', 'Stale leader term or connection limit exceeded');
		}
		return welcome;
	}

	validateTerm(connId: string): ConnectionSlot {
		const conn = this.router.connections.get(connId);
		if (!conn || !this.router.isTermValid(conn)) {
			throw syncError('Conflict', 'Stale leader term');
		}
		return conn;
	}

	applySubResults(
		connId: string,
		frame: SubFrame,
		resolvedSubs: readonly ResolvedSub[],
		now = Date.now(),
		policyGen?: number
	): SubApplication {
		const conn = this.validateTerm(connId);
		if (policyGen !== undefined && policyGen !== conn.policyGen) {
			throw syncError('Revoked', 'Subscription authorization is no longer current');
		}
		for (const { subId, gen } of frame.remove ?? []) {
			this.#connGrants.get(conn)?.delete(subId);
			this.router.removeSub(connId, subId, gen);
		}
		const results: SubResultEntry[] = [];
		const catchUp: CatchUp[] = [];
		const resolved = new Map<string, ResolvedSub>();
		for (const sub of resolvedSubs) {
			resolved.set(formatSubTarget(sub.subId, sub.gen), sub);
		}
		for (const spec of frame.add ?? []) {
			const { subId, gen, feed: feedName } = spec;
			const targetToken = formatSubTarget(subId, gen);
			const resolution = resolved.get(targetToken);
			const feed = this.contract.feedByName.get(feedName)?.feed;
			const kind = feedName === ACTOR_FEED_NAME ? 'events' : feed?._kind;
			const sourceScopes =
				resolution && 'sourceScopes' in resolution
					? this.#sourceScopes(conn.tenantId, feedName, resolution.sourceScopes, feed)
					: undefined;
			if (!kind || !sourceScopes) {
				this.router.removeSub(connId, subId, gen);
				const error =
					resolution && 'denied' in resolution
						? resolution.denied
						: syncError('Forbidden', 'Subscription not authorized for the requested scopes').toWire();
				results.push({ subId, gen, status: 'denied', error });
				continue;
			}
			const scopeKey = makeScopeKey(feedName, spec.params);
			const epoch = this.log.epoch;
			const classKey = stableJson([
				scopeKey,
				spec.query === undefined ? '' : stableJson(spec.query),
				spec.window?.limit ?? null,
				spec.window?.after ?? null,
				spec.attachedRefs ?? null
			]);
			const existing = conn.subs.get(subId);
			if (
				existing?.gen === gen &&
				existing.epoch === epoch &&
				existing.classKey === classKey &&
				existing.policyGen === conn.policyGen &&
				existing.sourceScopes.length === sourceScopes.length &&
				existing.sourceScopes.every((scope, index) => scope === sourceScopes[index])
			) {
				results.push({
					subId,
					gen,
					epoch,
					at: existing.sentSeq,
					status: existing.state === 'awaiting_snapshot' ? 'snapshot_required' : 'resumed'
				});
				continue;
			}
			const allowsReplay = feed === undefined || !('replay' in feed) || feed.replay !== false;
			const canResume = allowsReplay || this.#consumeSnapshotGrant(conn, spec, scopeKey);
			const replay =
				kind !== 'events' && canResume && spec.at !== undefined && spec.epoch !== undefined
					? this.#replay(conn.tenantId, feedName, scopeKey, sourceScopes, spec.epoch, spec.at, now, 1)
					: undefined;
			const resumed = kind === 'events' || replay?.ok === true;
			const catchingUp = replay?.ok === true && replay.entries.length > 0;
			const at = replay?.ok ? spec.at! : this.log.head(conn.tenantId);
			const slot: SubSlot = {
				conn,
				subId,
				gen,
				targetToken,
				feedName,
				scopeKey,
				sourceScopes,
				classKey,
				kind,
				state: !resumed ? 'awaiting_snapshot' : catchingUp ? 'catching_up' : 'live',
				sentSeq: resumed ? at : 0,
				ackSeq: resumed ? at : 0,
				epoch,
				credit: this.limits.defaultCredit,
				policyGen: conn.policyGen,
				pendingThrough: catchingUp ? replay.head : undefined,
				coveredThrough: replay?.ok && !catchingUp ? replay.head : undefined
			};
			if (!this.router.addSub(connId, slot)) {
				results.push({
					subId,
					gen,
					status: 'denied',
					error: syncError('Conflict', 'Stale or invalid subscription').toWire()
				});
				continue;
			}
			if (catchingUp) {
				this.#awaitingSubResult.add(slot);
				catchUp.push(slot);
			}
			results.push({ subId, gen, status: resumed ? 'resumed' : 'snapshot_required', epoch, at });
		}
		return { frame: { t: 'subResult', results }, catchUp };
	}

	#sourceScopes(
		tenantId: string,
		feedName: string,
		scopes: readonly string[],
		feed = this.contract.feedByName.get(feedName)?.feed
	): readonly string[] | undefined {
		if (feedName === ACTOR_FEED_NAME) {
			return [];
		}
		const prefix =
			feed?._kind === 'events'
				? `${tenantId}\0`
				: `${tenantId}\0${feed?._kind === 'lens' ? feed.from.name : feedName}\0`;
		if (
			scopes.some((scope) => !scope.startsWith(prefix)) ||
			(scopes.length === 0 && (feed?._kind === 'collection' || feed?._kind === 'value'))
		) {
			return undefined;
		}
		return [...new Set(scopes)];
	}

	#replay(
		tenantId: string,
		feedName: string,
		scopeKey: string,
		sources: readonly string[],
		epoch: string,
		at: number,
		now: number,
		limit?: number
	): ReplayResult {
		if (sources.length === 1 && sources[0] === `${tenantId}\0${scopeKey}`) {
			return this.log.replay(tenantId, feedName, scopeKey, epoch, at, now, limit);
		}
		return (
			this.log.replaySources?.(tenantId, sources, epoch, at, now, limit) ?? {
				ok: false,
				reason: this.log.epoch === epoch ? 'gap' : 'restart',
				epoch: this.log.epoch,
				head: this.log.head(tenantId)
			}
		);
	}

	confirmSnapshotCut(
		connId: string,
		subId: string,
		gen: number,
		epoch: string,
		at: number,
		now = Date.now()
	): boolean {
		const conn = this.validateTerm(connId);
		const sub = conn.subs.get(subId);
		if (
			sub?.gen !== gen ||
			sub.state !== 'awaiting_snapshot' ||
			sub.policyGen !== conn.policyGen ||
			epoch !== this.log.epoch ||
			!Number.isSafeInteger(at) ||
			at < 0 ||
			at > this.log.head(conn.tenantId)
		) {
			return false;
		}
		this.#connGrants.get(conn)?.delete(subId);
		sub.epoch = epoch;
		sub.sentSeq = at;
		sub.state = 'catching_up';
		this.#recoverPending(sub, now);
		return conn.subs.get(subId) === sub;
	}

	handleAck(connId: string, frame: AckFrame): void {
		this.validateTerm(connId);
		for (const { subId, gen, seq } of frame.items) {
			this.router.ackSub(connId, subId, gen, seq);
		}
	}

	handleCredit(connId: string, frame: CreditFrame, now = Date.now()): void {
		const conn = this.validateTerm(connId);
		for (const item of frame.items) {
			const { subId, gen, add, grantSeq } = item;
			this.router.addCredit(connId, subId, gen, add, grantSeq);
			const sub = conn.subs.get(subId);
			if (sub?.gen === gen) {
				this.#recoverPending(sub, now);
			}
		}
	}

	flushCatchUp(connId: string, cursors: readonly CatchUp[], now = Date.now()): void {
		const conn = this.validateTerm(connId);
		for (const sub of cursors) {
			if (sub.conn === conn && this.#awaitingSubResult.delete(sub)) {
				this.#recoverPending(sub, now);
			}
		}
	}

	#recoverPending(sub: SubSlot, now: number): void {
		const { conn } = sub;
		if (sub.state !== 'catching_up' || conn.subs.get(sub.subId) !== sub || this.#awaitingSubResult.has(sub)) {
			return;
		}
		const replay = this.#replay(
			conn.tenantId,
			sub.feedName,
			sub.scopeKey,
			sub.sourceScopes,
			sub.epoch,
			Math.max(sub.sentSeq, sub.coveredThrough ?? 0),
			now,
			sub.credit + 1
		);
		if (!replay.ok) {
			this.router.resetSub(sub, replay.reason);
			return;
		}
		const lens = this.contract.feedByName.get(sub.feedName)?.feed;
		const count = Math.min(sub.credit, replay.entries.length);
		for (let i = 0; i < count; i++) {
			const entry = replay.entries[i]!;
			const mutationId =
				entry.writerNamespace === conn.clientNamespace &&
				entry.writerActorId === (conn.actorId ?? conn.principalId)
					? entry.mutationId
					: undefined;
			let ops: readonly DeltaOp[];
			try {
				ops = (
					lens?._kind === 'lens' ? this.#projectLens(lens, entry.sourceScope, entry.ops) : entry.ops
				).filter((op) => op.op !== 'advance');
			} catch {
				this.router.resetSub(sub, 'gap');
				return;
			}
			if (
				!this.router.deliverReplay(sub, {
					epoch: entry.epoch,
					fromExclusive: sub.sentSeq,
					throughInclusive: entry.seq,
					ops: ops.length ? ops : [{ op: 'advance', through: entry.seq }],
					includedMutations: mutationId === undefined ? undefined : [mutationId]
				})
			) {
				return;
			}
		}
		if (count === replay.entries.length && (sub.pendingThrough ?? 0) <= replay.head) {
			sub.state = 'live';
			sub.pendingThrough = undefined;
			sub.coveredThrough = replay.head;
		}
	}

	mutationSession(tx: TxLogStorageAdapter): MutationSession {
		return {
			log: tx,
			prepareMutation: (principal, req, actionSpec, now) =>
				this.#prepareMutation(tx, principal, req, actionSpec, now, true),
			appendCommit: (input, beforeAppend) => this.#appendCommit(tx, input, beforeAppend, true),
			finishMutation: (key, result) => {
				tx.finishReceipt(key, result);
			}
		};
	}

	#prepareMutation(
		log: Pick<SyncLog, 'head' | 'getReceipt' | 'beginReceipt' | 'isNamespaceRetired'>,
		principal: PrincipalContext,
		req: ActionReqFrame,
		actionSpec: MutationAction,
		now = Date.now(),
		inTransaction = false
	): MutationPreparation {
		if (principal.clientNamespace !== undefined && req.clientNamespace !== principal.clientNamespace) {
			return { kind: 'reject', error: namespaceMismatch() };
		}
		if (log.isNamespaceRetired(principal.tenantId, req.clientNamespace)) {
			return { kind: 'reject', error: syncError('Conflict', 'Retry horizon expired') };
		}
		if (!Number.isSafeInteger(req.attempt) || req.attempt < 1) {
			return { kind: 'reject', error: syncError('Protocol', 'Invalid mutation attempt') };
		}
		const key: MutationReceiptKey = {
			tenantId: principal.tenantId,
			actorId: principal.actorId,
			clientNamespace: req.clientNamespace,
			mutationId: req.mutationId
		};
		const existing = log.getReceipt(key, now);
		if (!existing && log.head(principal.tenantId) >= MAX_SAFE_LOG_SEQ) {
			return { kind: 'reject', error: syncError('Unavailable', 'Log sequence limit reached') };
		}
		if (
			!existing &&
			req.attempt > 1 &&
			actionSpec.retry !== 'safe' &&
			!inTransaction &&
			(this.log._tier === 'memory' || !('withTransaction' in this.log && this.log.withTransaction))
		) {
			return {
				kind: 'outcome_unknown',
				error: syncError('OutcomeUnknown', 'Unsafe action retry has no receipt')
			};
		}
		const pendingKey = inTransaction ? undefined : JSON.stringify([principal.tenantId, principal.actorId]);
		const pending = pendingKey === undefined ? undefined : this.#acceptedWrites.get(pendingKey);
		if (!inTransaction && !existing && (pending?.size ?? 0) >= this.limits.maxPendingWritesPerPrincipal) {
			return { kind: 'reject', error: syncError('RateLimited', 'Too many pending mutations') };
		}
		const params = stableJson(req.params);
		const input = stableJson(req.input);
		const receipt = log.beginReceipt(key, {
			contractVersion: this.contract.version,
			action: req.action,
			paramsHash: fnv1aHash(params),
			inputHash: fnv1aHash(input),
			identity: JSON.stringify([req.feed, params, input]),
			now
		});
		if (receipt.kind === 'conflict') {
			return { kind: 'reject', error: syncError('Conflict', receipt.message) };
		}
		if (receipt.kind === 'existing') {
			const { record } = receipt;
			if (record.status === 'in_flight') {
				return { kind: 'in_flight' };
			}
			return { kind: record.status === 'committed' ? 'replay_committed' : 'replay_failed', record };
		}
		if (pendingKey !== undefined) {
			const id = JSON.stringify([key.clientNamespace, key.mutationId]);
			if (pending) {
				pending.add(id);
			} else {
				this.#acceptedWrites.set(pendingKey, new Set([id]));
			}
		}
		return { kind: 'execute', key };
	}

	prepareMutation(
		principal: PrincipalContext,
		req: ActionReqFrame,
		actionSpec: MutationAction,
		now = Date.now()
	): MutationPreparation {
		return this.#prepareMutation(this.log, principal, req, actionSpec, now, false);
	}

	finishMutation(key: MutationReceiptKey, result: Parameters<SyncLog['finishReceipt']>[1]): void {
		try {
			this.log.finishReceipt(key, result);
		} finally {
			const pendingKey = JSON.stringify([key.tenantId, key.actorId]);
			const keys = this.#acceptedWrites.get(pendingKey);
			if (keys?.delete(JSON.stringify([key.clientNamespace, key.mutationId])) && !keys.size) {
				this.#acceptedWrites.delete(pendingKey);
			}
		}
	}

	finalizeSnapshot(
		tenantId: string,
		feedName: string,
		scopeKey: string,
		snapshot: PositionedSnapshot,
		clientNamespace?: string,
		options?: SnapshotReplayOptions
	): FinalizedSnapshot {
		const match = options?.matches;
		const plan = this.snapshotReplayPlan(tenantId, feedName, scopeKey, snapshot, clientNamespace, options, !!match);
		let step = plan.next();
		while (!step.done) {
			step = plan.next(match!(step.value));
		}
		return step.value;
	}

	*snapshotReplayPlan(
		tenantId: string,
		feedName: string,
		scopeKey: string,
		snapshot: PositionedSnapshot,
		clientNamespace?: string,
		options?: SnapshotReplayOptions,
		matchRows = false
	): Generator<JsonValue, FinalizedSnapshot, boolean | 'server-filtered'> {
		checkTenant(tenantId);
		const epoch = snapshot.epoch ?? this.#initialEpoch;
		if (
			!Number.isSafeInteger(snapshot.at) ||
			snapshot.at < 0 ||
			snapshot.at > Math.min(MAX_SAFE_LOG_SEQ, this.log.head(tenantId))
		) {
			throw syncError('Protocol', 'Snapshot position is outside the log');
		}
		const now = options?.now ?? Date.now();
		const feed = this.contract.feedByName.get(feedName)?.feed;
		if (feed?._kind === 'lens' && options?.sourceScopes === undefined) {
			throw syncError('Protocol', 'A lens snapshot requires authorized source scopes');
		}
		const sourceScopes = options?.sourceScopes && this.#sourceScopes(tenantId, feedName, options.sourceScopes);
		if (options?.sourceScopes && !sourceScopes) {
			throw syncError('Forbidden', 'Invalid snapshot source scopes');
		}
		const replay = sourceScopes
			? this.#replay(tenantId, feedName, scopeKey, sourceScopes, epoch, snapshot.at, now)
			: this.log.replay(tenantId, feedName, scopeKey, epoch, snapshot.at, now);
		if (!replay.ok) {
			throw syncError('Conflict', `Cannot prove snapshot cut: ${replay.reason}`);
		}
		const actorId = options?.actorId;
		const included = new Set<string>();
		if (actorId !== undefined && clientNamespace !== undefined) {
			for (const mutationId of snapshot.includedMutations ?? []) {
				const receipt = this.log.getReceipt({ tenantId, actorId, clientNamespace, mutationId });
				if (
					receipt?.status === 'committed' &&
					receipt.epoch === epoch &&
					receipt.at !== undefined &&
					Number.isSafeInteger(receipt.at) &&
					receipt.at >= 0 &&
					receipt.at <= snapshot.at
				) {
					included.add(mutationId);
				}
			}
		}
		const query = options?.query;
		let filter: ((value: JsonValue) => boolean) | undefined;
		if (replay.entries.length && !matchRows && query !== undefined && feed?._kind === 'collection') {
			if (!feed.match) {
				throw syncError('Conflict', 'Cannot replay a filtered snapshot without a collection matcher');
			}
			const decoded = feed.query === undefined ? query : defaultDecode(feed.query, query);
			filter = (value) => matchesQuery(feed.match, decoded, defaultDecode(feed.item, value));
		}
		const filtered = matchRows || filter !== undefined;
		function* matches(value: JsonValue): Generator<JsonValue, boolean, boolean | 'server-filtered'> {
			const matched = matchRows ? yield value : (filter?.(value) ?? true);
			if (matched === 'server-filtered') {
				throw syncError('Conflict', 'Cannot prove snapshot query membership');
			}
			return matched;
		}
		const grantCut = (): string | undefined =>
			feed !== undefined && 'replay' in feed && feed.replay === false
				? this.#grantSnapshot(tenantId, scopeKey, replay.epoch, replay.head, options?.grant)
				: undefined;
		if (!replay.entries.length) {
			for (const row of snapshot.items) {
				checkRevision(row.rev);
			}
			for (const rows of Object.values(snapshot.attached ?? {})) {
				for (const row of rows) {
					checkRevision(row.rev);
				}
			}
			const cutGrant = grantCut();
			return { ...snapshot, at: replay.head, epoch: replay.epoch, includedMutations: [...included], cutGrant };
		}
		const range = snapshot.range ?? (snapshot.bound === undefined ? undefined : { to: snapshot.bound });
		const rows = new SnapshotRows(snapshot.items);
		const attached = new Map(
			// oxlint-disable-next-line code-rules/no-array-copy-chains -- PERF: a loop here makes V8 retain more compiled code, with no measured CPU or allocation gain.
			Object.entries(snapshot.attached ?? {}).map(([kind, values]) => [kind, new SnapshotRows(values)])
		);
		for (const entry of replay.entries) {
			if (
				entry.mutationId !== undefined &&
				clientNamespace !== undefined &&
				entry.writerNamespace === clientNamespace &&
				actorId !== undefined &&
				entry.writerActorId === actorId
			) {
				included.add(entry.mutationId);
			}
			const ops = feed?._kind === 'lens' ? this.#projectLens(feed, entry.sourceScope, entry.ops) : entry.ops;
			for (const op of ops) {
				switch (op.op) {
					case 'upsert': {
						const { op: _op, ...row } = op;
						if (!rows.accepts(row.key, row.rev)) {
							break;
						}
						const matched = !filtered || (yield* matches(row.row));
						if (
							matched &&
							(range?.from !== undefined || range?.to !== undefined) &&
							row.sortKey === undefined
						) {
							throw syncError('Conflict', 'Cannot prove snapshot range membership without a sort key');
						}
						rows.set(
							row.key,
							row.rev,
							matched && (!range || row.sortKey === undefined || inRange(row.sortKey, range))
								? row
								: undefined
						);
						break;
					}
					case 'remove':
						rows.set(op.key, op.rev);
						break;
					case 'append': {
						rows.append(op);
						if (filtered) {
							const row = rows.row(op.key);
							if (!row) {
								throw syncError(
									'Conflict',
									'Cannot prove query membership after an append to an unseen row'
								);
							}
							if (!(yield* matches(row.row))) {
								rows.set(op.key, op.rev);
							}
						}
						break;
					}
					case 'attachUpsert':
					case 'attachRemove': {
						let collection = attached.get(op.kind);
						if (!collection) {
							collection = new SnapshotRows([]);
							attached.set(op.kind, collection);
						}
						if (op.op === 'attachUpsert') {
							const { op: _op, kind: _kind, ...row } = op;
							collection.set(row.key, row.rev, row);
						} else {
							collection.set(op.key, op.rev);
						}
						break;
					}
					case 'advance':
						break;
				}
			}
		}
		const cutGrant = grantCut();
		return {
			...snapshot,
			at: replay.head,
			epoch: replay.epoch,
			items: rows.items(true),
			attached:
				attached.size === 0 && snapshot.attached === undefined
					? undefined
					: // oxlint-disable-next-line code-rules/no-array-copy-chains -- PERF: a loop here makes V8 retain more compiled code, with no measured CPU or allocation gain.
						Object.fromEntries([...attached].map(([kind, collection]) => [kind, collection.items()])),
			includedMutations: [...included],
			cutGrant
		};
	}

	#appendCommit(
		log: Pick<SyncLog, 'head' | 'append'>,
		input: PublishCommitInput,
		beforeAppend?: () => void,
		prepareRevisions = false
	) {
		const { events = [], ...delta } = input;
		checkTenant(delta.tenantId);
		const tenantPrefix = `${delta.tenantId}\0`;
		if (
			!delta.sourceScope.startsWith(`${tenantPrefix}${delta.feedName}\0`) ||
			events.some((event) => event.sourceScope !== undefined && !event.sourceScope.startsWith(tenantPrefix))
		) {
			throw syncError('Protocol', 'Commit source scope is outside its tenant or feed');
		}
		beforeAppend?.();
		return { entry: log.append(prepareRevisions ? prepareTxAppend(log, delta) : delta), events };
	}

	appendCommit(input: PublishCommitInput, beforeAppend?: () => void) {
		return this.#appendCommit(this.log, input, beforeAppend, false);
	}

	publishCommit(input: PublishCommitInput): { readonly seq: number; readonly epoch: string } {
		const { entry, events } = this.appendCommit(input);
		this.broadcastCommit(entry, events);
		return { seq: entry.seq, epoch: entry.epoch };
	}

	broadcastCommit(entry: LogEntry, events: readonly CommitEvent[]): void {
		const cache: LensDecodeCache = new Map();
		this.router.broadcastDelta({
			...entry,
			fromExclusive: entry.seq - 1,
			throughInclusive: entry.seq,
			projectLens: (slot, ops) => {
				const lens = this.contract.feedByName.get(slot.feedName)?.feed;
				return lens?._kind === 'lens' ? this.#projectLens(lens, entry.sourceScope, ops, cache) : ops;
			}
		});
		this.broadcastCommitEvents(entry.sourceScope, events);
	}

	broadcastCommitEvents(sourceScope: string, events: readonly CommitEvent[]): void {
		for (const event of events) {
			this.router.broadcastEvent(
				event.sourceScope ?? sourceScope,
				event.eventId ?? crypto.randomUUID(),
				event.payload
			);
		}
	}

	publishEvent(tenantId: string, feedName: string, scopeId: JsonValue, payload: JsonValue) {
		return this.router.broadcastEvent(makeSourceScope(tenantId, feedName, scopeId), crypto.randomUUID(), payload);
	}

	publishActorEvent(tenantId: string, actorId: string, payload: JsonValue) {
		return this.router.broadcastActorEvent(tenantId, actorId, crypto.randomUUID(), payload);
	}

	revokeScope(principalId: string, scopeKey: string, reason?: string): void {
		this.router.revokePrincipalScope(principalId, scopeKey, reason);
	}

	tickHeartbeat(now = Date.now()) {
		this.log.expire?.(now);
		return this.router.tickHeartbeat(now);
	}

	stats() {
		return { router: this.router.stats(), log: this.log.stats() };
	}
}
