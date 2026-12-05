import { ACTOR_FEED_NAME } from '../contract/index.ts';
import type {
	AnyActionSpec,
	AnyCollectionContract,
	AnyFeed,
	CodecAdapter,
	EffectSchemaLike,
	Contract,
	RuntimeCodec
} from '../contract/index.ts';
import { MAX_SAFE_LOG_SEQ, REVISION_STRIDE, txLog } from '../core/log.ts';
import type {
	AppendLogInput,
	DurableJobRecord,
	LogEntry,
	MutationReceiptKey,
	MutationReceiptRecord,
	SyncLogConfig,
	SyncLog,
	TxLog,
	TxLogStorageAdapter
} from '../core/log.ts';
import * as Kernel from '../core/server-kernel.ts';
import type {
	CommitEvent,
	PrincipalContext,
	PublishCommitInput,
	ResolvedSub,
	SnapshotRow
} from '../core/server-kernel.ts';
import {
	fromWireError,
	fnv1aHash,
	isJsonObject,
	isJsonValue,
	isString,
	isSyncError,
	stableJson,
	syncError
} from '../shared/index.ts';
import type {
	ActionReqFrame,
	DeltaOp,
	JsonObject,
	JsonValue,
	ResFrame,
	ResOkFrame,
	SnapshotReqFrame,
	SortKey,
	SubAddSpec
} from '../shared/index.ts';
import type { AppendChange, JobStatus, LensSnapshot } from './index.ts';

type StateFeed = Extract<AnyFeed, { readonly _kind: 'collection' | 'value' }>;
type SnapshotFeed = Exclude<AnyFeed, { readonly _kind: 'events' }>;
type RowOp = Exclude<DeltaOp, { readonly op: 'advance' }>;
type DraftOp = {
	[K in RowOp['op']]: Omit<Extract<RowOp, { readonly op: K }>, 'rev'> & { readonly rev?: number };
}[RowOp['op']];

export interface RuntimeSnapshot extends Omit<LensSnapshot<unknown>, 'items' | 'meta' | 'attached'> {
	readonly items?: readonly unknown[];
	readonly item?: unknown;
	readonly meta?: unknown;
	readonly attached?: Readonly<Record<string, readonly unknown[]>>;
}

interface EncodeStep {
	readonly schema: AnyActionSpec['input'];
	readonly value: unknown;
}

export type EncodePlan<T> = Generator<EncodeStep, T, JsonValue>;

export function protocol(message: string) {
	return syncError('Protocol', message);
}

export function own<T>(record: Readonly<Record<string, T>> | undefined, key: string): T | undefined {
	return record && Object.hasOwn(record, key) ? record[key] : undefined;
}

export function codecCache(adapter: CodecAdapter) {
	const cache = new WeakMap<object, RuntimeCodec<JsonValue, unknown>>();
	return (schema: AnyActionSpec['input']) => {
		let codec = cache.get(schema);
		if (!codec) {
			// SAFETY: Contract lookups pair every erased value with its own codec.
			codec = adapter.compile(schema as EffectSchemaLike<unknown, JsonValue>);
			cache.set(schema, codec);
		}
		return codec;
	};
}

export function wireJson<T>(value: T): JsonValue {
	if (!isJsonValue(value)) {
		throw protocol('Codec produced a non-JSON value');
	}
	return value;
}

function definedJson(fields: Readonly<Record<string, JsonValue | undefined>>): JsonObject {
	return Object.fromEntries(
		Object.entries(fields).filter((entry): entry is [string, JsonValue] => entry[1] !== undefined)
	);
}

export function success(reqId: string, data: JsonValue, at?: number, epoch?: string): ResOkFrame {
	return { t: 'res', reqId, ok: true, data, at, epoch };
}

export function mutationResult(
	reqId: string,
	record: Pick<MutationReceiptRecord, 'output' | 'jobId' | 'at' | 'epoch'>
) {
	const { output = null, jobId, at, epoch } = record;
	return success(reqId, jobId === undefined ? output : { output, jobId }, at, epoch);
}

export function prepareReply(
	reqId: string,
	prep: Exclude<Kernel.MutationPreparation, { readonly kind: 'execute' }>,
	fail: (reqId: string, cause: unknown) => Extract<ResFrame, { readonly ok: false }>
): ResFrame {
	if ('error' in prep) {
		return fail(reqId, prep.error);
	}
	if (prep.kind === 'in_flight') {
		return fail(reqId, syncError('Unavailable', 'Mutation is still in flight'));
	}
	return prep.kind === 'replay_committed'
		? mutationResult(reqId, prep.record)
		: {
				...fail(
					reqId,
					prep.record.error
						? fromWireError(prep.record.error)
						: syncError('OutcomeUnknown', 'Mutation outcome is unknown')
				),
				actionError: prep.record.actionError
			};
}

export function checkNamespace(principal: PrincipalContext, namespace?: string): string | undefined {
	if (namespace !== undefined && principal.clientNamespace !== undefined && namespace !== principal.clientNamespace) {
		throw syncError('Forbidden', 'Client namespace does not match the authenticated session');
	}
	return principal.clientNamespace ?? namespace;
}

export function contractLookup<A, H extends { readonly actions?: Readonly<Record<string, A>> }>(
	contract: Contract<Record<string, AnyFeed>>,
	handlers: Readonly<Record<string, H>>
) {
	function lookup(name: string) {
		const entry = contract.feedByName.get(name);
		if (!entry) {
			throw syncError('NotFound', 'Unknown feed');
		}
		const handler = own(handlers, entry.key);
		if (!handler) {
			throw protocol('Missing feed implementation');
		}
		return { feed: entry.feed, handler };
	}
	return {
		lookup,
		actionFor(this: void, feedName: string, actionName: string) {
			const { feed, handler } = lookup(feedName);
			const action = own(handler.actions, actionName);
			if (feed._kind === 'collection' || feed._kind === 'value') {
				const spec = own(feed.actions, actionName);
				if (spec && action) {
					return { feed, spec, action, handler };
				}
			}
			throw syncError('NotFound', 'Unknown action');
		},
		eventFeed(this: void, name: string) {
			const feed = contract.feedByName.get(name)?.feed;
			if (feed?._kind !== 'events') {
				throw syncError('NotFound', 'Unknown events feed');
			}
			return feed;
		},
		publishFeed(this: void, key: string, scope: string) {
			const feed = own(contract.feeds, key);
			if (feed?._kind !== 'events') {
				throw syncError('NotFound', 'Unknown events feed');
			}
			const tenantEnd = scope.indexOf('\0');
			if (tenantEnd < 0 || !scope.startsWith(`\0${feed.name}\0`, tenantEnd)) {
				throw protocol('Event publishing requires a tenant-qualified source scope');
			}
			return feed;
		}
	};
}

export function checkSubScope(spec: SubAddSpec, revoked: readonly string[]): ResolvedSub | undefined {
	if (revoked.includes(Kernel.makeScopeKey(spec.feed, spec.params))) {
		throw syncError('Revoked', 'Subscription scope was revoked');
	}
	if (spec.feed === ACTOR_FEED_NAME) {
		return { subId: spec.subId, gen: spec.gen, sourceScopes: [] };
	}
	return undefined;
}

export function resolvedSub(
	principal: PrincipalContext,
	spec: SubAddSpec,
	revoked: readonly string[],
	scopes?: readonly string[]
): ResolvedSub {
	const sourceScopes = scopes ?? [Kernel.makeSourceScope(principal.tenantId, spec.feed, spec.params)];
	if (
		sourceScopes.some(
			(scope) => revoked.includes(scope) || revoked.includes(scope.slice(principal.tenantId.length + 1))
		)
	) {
		throw syncError('Revoked', 'Subscription source was revoked');
	}
	return { subId: spec.subId, gen: spec.gen, sourceScopes };
}

function attachment(feed: StateFeed, kind: string): AnyCollectionContract {
	const schema = feed._kind === 'collection' ? own(feed.attached, kind) : undefined;
	if (!schema) {
		throw protocol('Unknown attached collection');
	}
	return schema;
}

function* row<T>(feed: AnyCollectionContract, value: T): EncodePlan<Omit<SnapshotRow, 'rev'>> {
	// SAFETY: Both functions receive the decoded value of this collection.
	const key = feed.key as (item: T) => string;
	const sort = feed.sort as ((item: T) => SortKey) | undefined;
	return { key: key(value), sortKey: sort?.(value), row: yield { schema: feed.item, value } };
}

export function* snapshotPlan(feed: SnapshotFeed, data: RuntimeSnapshot): EncodePlan<Kernel.PositionedSnapshot> {
	const { at, epoch, range, bound, next, includedMutations } = data;
	if (!Number.isSafeInteger(at) || at < 0 || at > MAX_SAFE_LOG_SEQ) {
		throw protocol('Snapshot position is outside the log');
	}
	const snapshotRev = at * REVISION_STRIDE;
	const items: SnapshotRow[] = [];
	const page = { at, epoch, range, bound, next, includedMutations, items };
	if (feed._kind === 'value') {
		items.push({ key: '$value', row: yield { schema: feed.item, value: data.item }, rev: snapshotRev });
		return page;
	}
	if (feed._kind === 'lens') {
		for (const item of data.items ?? []) {
			// SAFETY: Lens snapshot handlers return positioned decoded rows.
			const { row: value, ...position } = item as LensSnapshot<unknown>['items'][number];
			items.push({
				...position,
				rev: snapshotRev,
				row: feed.item === undefined ? wireJson(value) : yield { schema: feed.item, value }
			});
		}
		return page;
	}
	for (const value of data.items ?? []) {
		items.push({ ...(yield* row(feed, value)), rev: snapshotRev });
	}
	const attached: Record<string, SnapshotRow[]> | undefined = data.attached && Object.create(null);
	if (data.attached && attached) {
		for (const [kind, values] of Object.entries(data.attached)) {
			const schema = attachment(feed, kind);
			const rows: SnapshotRow[] = [];
			for (const value of values) {
				rows.push({ ...(yield* row(schema, value)), rev: snapshotRev });
			}
			attached[kind] = rows;
		}
	}
	return {
		...page,
		attached,
		meta:
			feed.meta !== undefined && data.meta !== undefined
				? yield { schema: feed.meta, value: data.meta }
				: undefined
	};
}

export function* snapshotReplyPlan<Query>(
	kernel: Kernel.ServerKernel,
	feed: SnapshotFeed,
	frame: SnapshotReqFrame,
	principal: PrincipalContext,
	page: Kernel.PositionedSnapshot,
	namespace: string | undefined,
	sourceScopes: readonly string[] | undefined,
	query: Query
): Generator<{ readonly schema: AnyActionSpec['input']; readonly wire: JsonValue }, ResOkFrame, unknown> {
	const collection =
		feed._kind === 'collection' && feed.match && (feed.query !== undefined || frame.query !== undefined)
			? feed
			: undefined;
	const match = collection?.match;
	const replay = kernel.snapshotReplayPlan(
		principal.tenantId,
		feed.name,
		Kernel.makeScopeKey(feed.name, frame.params),
		page,
		namespace,
		{
			actorId: principal.actorId,
			sourceScopes,
			query: frame.query
		},
		!!match
	);
	let step = replay.next();
	if (collection && match) {
		while (!step.done) {
			const decoded = yield { schema: collection.item, wire: step.value };
			// SAFETY: The driver decodes both values with this collection's schemas.
			step = replay.next(
				match((collection.query === undefined ? frame.query : query) as never, decoded as never)
			);
		}
	}
	if (!step.done) {
		throw protocol('Snapshot replay requires a collection matcher');
	}
	const snapshot = step.value;
	const rows = (items: readonly SnapshotRow[]) => items.map((item) => definedJson({ ...item }));
	const { items, range, attached, ...rest } = snapshot;
	return success(
		frame.reqId,
		definedJson({
			...rest,
			items: rows(items),
			range: range && definedJson({ ...range }),
			attached:
				attached && Object.fromEntries(Object.entries(attached).map(([kind, values]) => [kind, rows(values)]))
		}),
		snapshot.at,
		snapshot.epoch
	);
}

export function collectEmission(
	feed: StateFeed,
	tenantId: string,
	sourceScope: string,
	eventFeed: (name: string) => Extract<AnyFeed, { readonly _kind: 'events' }>
) {
	const ops: (EncodePlan<DraftOp> | DraftOp)[] = [];
	const events: EncodePlan<CommitEvent>[] = [];
	let open = true;
	function requireOpen() {
		if (!open) {
			throw protocol('Mutation emitter is closed');
		}
	}
	function add(op: EncodePlan<DraftOp> | DraftOp) {
		requireOpen();
		ops.push(op);
	}
	const upsert = <T>(value: T, rev?: number) =>
		add(
			(function* (): EncodePlan<DraftOp> {
				return feed._kind === 'collection'
					? { op: 'upsert', ...(yield* row(feed, value)), rev }
					: { op: 'upsert', key: '$value', row: yield { schema: feed.item, value }, rev };
			})()
		);
	return {
		ops,
		events,
		close() {
			open = false;
		},
		emit: {
			set: upsert,
			upsert,
			remove: (key: string, rev?: number) => add({ op: 'remove', key, rev }),
			append: (change: AppendChange<Record<string, JsonValue>>) => add({ ...change, op: 'append' }),
			attachUpsert: <T>(kind: string, value: T, rev?: number) =>
				add(
					(function* (): EncodePlan<DraftOp> {
						return { op: 'attachUpsert', kind, ...(yield* row(attachment(feed, kind), value)), rev };
					})()
				),
			attachRemove(kind: string, key: string, rev?: number) {
				attachment(feed, kind);
				add({ op: 'attachRemove', kind, key, rev });
			},
			event<T>(nameOrPayload: JsonValue, scope?: string, value?: T) {
				requireOpen();
				events.push(
					(function* (): EncodePlan<CommitEvent> {
						if (scope === undefined) {
							return { sourceScope, payload: nameOrPayload };
						}
						if (!isString(nameOrPayload)) {
							throw protocol('Expected an events feed name');
						}
						const event = eventFeed(nameOrPayload);
						return {
							sourceScope: Kernel.makeSourceScope(tenantId, event.name, scope),
							payload: yield { schema: event.event, value }
						};
					})()
				);
			}
		}
	};
}

export type RuntimeEmit = ReturnType<typeof collectEmission>['emit'];

export function commitValue<T>(durable: boolean, value: T) {
	if (!durable) {
		return { output: value };
	}
	if (!isJsonObject(value) || !isString(value.jobId) || value.jobId.length === 0) {
		throw protocol('Durable commit must return a job ID');
	}
	return { jobId: value.jobId, output: value.output };
}

type JobLog = Pick<SyncLog, 'getJob' | 'putJob'>;
type JobScope = Pick<ActionReqFrame, 'feed' | 'action' | 'params'>;

function jobMatches(job: DurableJobRecord, frame: JobScope) {
	return (
		job.feedName === frame.feed &&
		job.action === frame.action &&
		job.paramsHash === fnv1aHash(stableJson(frame.params))
	);
}

export function verifyJob(log: JobLog, tenantId: string, jobId: string, frame: JobScope) {
	const job = log.getJob?.(tenantId, jobId);
	if (job && !jobMatches(job, frame)) {
		throw syncError('NotFound', 'Unknown job');
	}
}

function recordJob(log: JobLog, tenantId: string, jobId: string | undefined, frame: JobScope, now: number) {
	if (jobId === undefined) {
		return;
	}
	const job = log.getJob?.(tenantId, jobId);
	if (job) {
		if (!jobMatches(job, frame)) {
			throw protocol('Job ID already belongs to another action or scope');
		}
		return;
	}
	log.putJob?.({
		jobId,
		tenantId,
		feedName: frame.feed,
		action: frame.action,
		paramsHash: fnv1aHash(stableJson(frame.params)),
		status: 'pending',
		updatedAt: now
	});
}

export function* jobStatusPlan(schema: AnyActionSpec['input'], status: JobStatus<unknown>): EncodePlan<JsonValue> {
	switch (status.status) {
		case 'done':
			return { status: 'done', outcome: yield { schema, value: status.outcome } };
		case 'failed':
			return {
				status: 'failed',
				error: definedJson({ ...(isSyncError(status.error) ? status.error.toWire() : status.error) })
			};
		case 'pending':
			return { status: 'pending' };
	}
}

function commitInput(
	frame: ActionReqFrame,
	principal: PrincipalContext,
	sourceScope: string,
	drafts: readonly DraftOp[],
	events: readonly CommitEvent[]
): PublishCommitInput {
	return {
		tenantId: principal.tenantId,
		feedName: frame.feed,
		scopeKey: Kernel.makeScopeKey(frame.feed, frame.params),
		sourceScope,
		ops: drafts.map((op) => ({ ...op, rev: op.rev ?? 0 })),
		events,
		writerActorId: principal.actorId,
		writerNamespace: frame.clientNamespace,
		mutationId: frame.mutationId,
		now: Date.now()
	};
}

export function syncCodec<T>(value: T | Promise<T>): T {
	if (value instanceof Promise) {
		value.catch(() => undefined);
		throw syncError('Conflict', 'Replay projection requires a synchronous codec');
	}
	return value;
}

export function transactionRunner(log: SyncLog): TxLogStorageAdapter['withTransaction'] {
	return isTxLog(log) ? log.withTransaction?.bind(log) : undefined;
}

function isTxLog(log: SyncLog): log is TxLog {
	return log._tier === 'transactional';
}

export function transactionKernel(
	kernel: Kernel.ServerKernel,
	tx: TxLogStorageAdapter,
	withTransaction: NonNullable<TxLogStorageAdapter['withTransaction']>
): Kernel.ServerKernel {
	const journal = txLog(tx);
	const session: TxLog = {
		...journal,
		get epoch() {
			return journal.epoch;
		},
		withTransaction
	};
	return new Kernel.ServerKernel(kernel.contract, session, kernel.limits);
}

export function lensProjector(codec: ReturnType<typeof codecCache>): Kernel.LensProjection {
	return (lens, sourceScope, ops) =>
		Kernel.projectLensFromDecoded(
			lens,
			sourceScope,
			ops.map((op) =>
				op.op === 'upsert' ? { ...op, row: syncCodec(codec(lens.from.item).decode(op.row)) } : op
			),
			(value) => wireJson(lens.item === undefined ? value : syncCodec(codec(lens.item).encode(value)))
		);
}

export function commitParts(input: PublishCommitInput): {
	readonly delta: AppendLogInput;
	readonly events: readonly CommitEvent[];
} {
	const { events = [], ...delta } = input;
	const prefix = `${delta.tenantId}\0`;
	if (
		delta.tenantId.includes('\0') ||
		!delta.sourceScope.startsWith(`${prefix}${delta.feedName}\0`) ||
		events.some(({ sourceScope }) => sourceScope !== undefined && !sourceScope.startsWith(prefix))
	) {
		throw protocol('Commit source scope is outside its tenant or feed');
	}
	return { delta, events };
}

export function persistCommit(
	kernel: Kernel.ServerKernel,
	key: MutationReceiptKey,
	frame: ActionReqFrame,
	principal: PrincipalContext,
	sourceScope: string,
	drafts: readonly DraftOp[],
	emitted: readonly CommitEvent[],
	output: JsonValue | undefined,
	jobId: string | undefined
) {
	const { log } = kernel;
	const { delta, events } = commitParts(commitInput(frame, principal, sourceScope, drafts, emitted));
	recordJob(log, principal.tenantId, jobId, frame, delta.now);
	const entry = log.append(delta);
	const receipt = { status: 'committed' as const, output, jobId, at: entry.seq, epoch: entry.epoch, now: delta.now };
	kernel.finishMutation(key, receipt);
	return { response: mutationResult(frame.reqId, receipt), entry, events };
}

const projectors = new WeakMap<Kernel.ServerKernel, Kernel.LensProjection>();

export function createKernel<Feeds extends Record<string, AnyFeed>>(
	contract: Contract<Feeds>,
	log: SyncLogConfig<NoInfer<Feeds>>,
	limits: Kernel.KernelLimits | undefined,
	project: Kernel.LensProjection
): Kernel.ServerKernel<Feeds> {
	const kernel = new Kernel.ServerKernel(contract, log, limits, project);
	projectors.set(kernel, project);
	return kernel;
}

export function broadcastCommit(kernel: Kernel.ServerKernel, entry: LogEntry, events: readonly CommitEvent[]) {
	const project = projectors.get(kernel);
	kernel.router.broadcastDelta({
		...entry,
		fromExclusive: entry.seq - 1,
		throughInclusive: entry.seq,
		projectLens(slot, ops) {
			const lens = kernel.contract.feedByName.get(slot.feedName)?.feed;
			return lens?._kind === 'lens' && project ? project(lens, entry.sourceScope, ops) : ops;
		}
	});
	for (const event of events) {
		kernel.router.broadcastEvent(
			event.sourceScope ?? entry.sourceScope,
			event.eventId ?? crypto.randomUUID(),
			event.payload
		);
	}
}

export const scopeKey = Kernel.makeScopeKey;
export const sourceScopeKey = Kernel.makeSourceScope;
