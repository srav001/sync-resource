import { ACTOR_FEED_NAME } from '../contract/index.ts';
import type {
	AnyActionSpec,
	AnyCollectionContract,
	AnyFeed,
	Contract,
	FeedParams,
	StateFeedKeys
} from '../contract/index.ts';
import { MAX_SAFE_LOG_SEQ, REVISION_STRIDE } from '../core/log.ts';
import type {
	DurableJobRecord,
	MutationReceiptKey,
	MutationReceiptRecord,
	SyncLog,
	TxLog,
	TxLogStorageAdapter
} from '../core/log.ts';
import type { ConnectionRouter, SubSlot } from '../core/router.ts';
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
	JobStatusReqFrame,
	JsonObject,
	JsonValue,
	ResErrFrame,
	ResFrame,
	ResOkFrame,
	SnapshotReqFrame,
	SortKey,
	SortRange,
	SubAddSpec,
	SubFrame
} from '../shared/index.ts';
import { setJsonProp } from '../shared/stableJson.ts';
import type { AppendChange, CommitTarget, FeedEmitter, JobStatus, LensSnapshot, ResetScopeTarget } from './index.ts';

type StateFeed = Extract<AnyFeed, { readonly _kind: 'collection' | 'value' }>;
type SnapshotFeed = Exclude<AnyFeed, { readonly _kind: 'events' }>;
type RowOp = Exclude<DeltaOp, { readonly op: 'advance' }>;
type DraftOp = {
	[K in RowOp['op']]: Omit<Extract<RowOp, { readonly op: K }>, 'rev'> & { readonly rev?: number };
}[RowOp['op']];

export type ActionHandlers<Actions> = keyof Actions extends never
	? { readonly actions?: Readonly<Record<string, never>> }
	: { readonly actions: Actions };

export interface RuntimeSnapshot extends Omit<
	LensSnapshot<unknown>,
	'items' | 'meta' | 'attached' | 'at' | 'range' | 'next'
> {
	readonly at?: number;
	readonly range?: SortRange;
	readonly next?: string;
	readonly items?: readonly unknown[];
	readonly item?: unknown;
	readonly meta?: unknown;
	readonly attached?: Readonly<Record<string, readonly unknown[]>>;
}

export interface EncodeStep {
	readonly schema: AnyActionSpec['input'];
	readonly value: unknown;
}

export interface EmissionPlan<T> {
	readonly steps: readonly EncodeStep[];
	readonly finish: (encoded: readonly JsonValue[]) => T;
}

export type EncodePlan<T> = Generator<EncodeStep, T, JsonValue>;

export const rollbackSentinel = syncError('Conflict', 'Transaction rolled back');

export function protocol(message: string) {
	return syncError('Protocol', message);
}

export function requestError(reqId: string, cause: unknown): ResErrFrame {
	const error = isSyncError(cause) ? cause : syncError('Unavailable', 'Synchronization failed', { cause });
	return {
		t: 'res',
		reqId,
		ok: false,
		error: error.toWire(),
		outcomeUnknown: error._tag === 'OutcomeUnknown' || undefined
	};
}

function own<T>(record: Readonly<Record<string, T>> | undefined, key: string): T | undefined {
	return record && Object.hasOwn(record, key) ? record[key] : undefined;
}

export function wireJson<T>(value: T): JsonValue {
	if (!isJsonValue(value)) {
		throw protocol('Codec produced a non-JSON value');
	}
	return value;
}

function snapshotRowJson(item: SnapshotRow): JsonObject {
	const out: Record<string, JsonValue> = { key: item.key, row: item.row, rev: item.rev };
	if (item.sortKey !== undefined) {
		out.sortKey = item.sortKey;
	}
	if (item.sourceScope !== undefined) {
		out.sourceScope = item.sourceScope;
	}
	if (item.textGenerations !== undefined) {
		out.textGenerations = item.textGenerations;
	}
	return out;
}

function sortRangeJson(range: SortRange): JsonObject {
	const out: Record<string, JsonValue> = {};
	if (range.from !== undefined) {
		out.from = range.from;
	}
	if (range.to !== undefined) {
		out.to = range.to;
	}
	if (range.fromInclusive !== undefined) {
		out.fromInclusive = range.fromInclusive;
	}
	if (range.toInclusive !== undefined) {
		out.toInclusive = range.toInclusive;
	}
	return out;
}

function success(
	reqId: string,
	data: JsonValue,
	at?: number,
	epoch?: string,
	cutGrant?: string,
	snapshotSeq?: number
): ResOkFrame {
	return {
		t: 'res',
		reqId,
		ok: true,
		data,
		at,
		epoch,
		cutGrant,
		snapshotSeq
	};
}

function mutationResult(reqId: string, record: Pick<MutationReceiptRecord, 'output' | 'jobId' | 'at' | 'epoch'>) {
	const { output = null, jobId, at, epoch } = record;
	return success(reqId, jobId === undefined ? output : { output, jobId }, at, epoch);
}

export function prepareReply(
	reqId: string,
	prep: Exclude<Kernel.MutationPreparation, { readonly kind: 'execute' }>
): ResFrame {
	if ('error' in prep) {
		return requestError(reqId, prep.error);
	}
	if (prep.kind === 'in_flight') {
		return requestError(reqId, syncError('Unavailable', 'Mutation is still in flight'));
	}
	if (prep.kind === 'replay_committed') {
		return mutationResult(reqId, prep.record);
	}
	const failure = requestError(
		reqId,
		prep.record.error
			? fromWireError(prep.record.error)
			: syncError('OutcomeUnknown', 'Mutation outcome is unknown')
	);
	return prep.record.actionError === undefined ? failure : { ...failure, actionError: prep.record.actionError };
}

export function validateMutation(principal: PrincipalContext, frame: ActionReqFrame, feedName: string): string {
	if (!frame.mutationId || !frame.clientNamespace) {
		throw syncError('Validation', 'A mutation requires a mutation ID and client namespace');
	}
	checkNamespace(principal, frame.clientNamespace);
	return Kernel.makeSourceScope(principal.tenantId, feedName, frame.params);
}

export function actionRejectedResponse(
	reqId: string,
	committing: boolean,
	cause: unknown,
	encoded?: JsonValue
): ResErrFrame {
	if (isSyncError(cause)) {
		return requestError(reqId, cause);
	}
	if (encoded !== undefined) {
		return {
			...requestError(reqId, syncError(committing ? 'Conflict' : 'Forbidden', 'Action rejected')),
			actionError: encoded
		};
	}
	return requestError(
		reqId,
		committing ? syncError('OutcomeUnknown', 'Mutation outcome could not be recorded', { cause }) : cause
	);
}

export function finishFailedMutation(
	mutations: Kernel.MutationSession,
	key: MutationReceiptKey,
	response: ResErrFrame
): void {
	mutations.finishMutation(key, {
		status: 'failed',
		error: response.error,
		actionError: response.actionError,
		now: Date.now()
	});
}

export function pendingWriteLimiter(limit: number) {
	const active = new Map<string, number>();
	return {
		acquire(principal: PrincipalContext): string | undefined {
			const key = JSON.stringify([principal.tenantId, principal.actorId]);
			const count = active.get(key) ?? 0;
			if (count >= limit) {
				return undefined;
			}
			active.set(key, count + 1);
			return key;
		},
		release(key: string): void {
			const remaining = (active.get(key) ?? 1) - 1;
			if (remaining === 0) {
				active.delete(key);
			} else {
				active.set(key, remaining);
			}
		}
	};
}

export function checkNamespace(principal: PrincipalContext, namespace?: string): string | undefined {
	if (namespace !== undefined && principal.clientNamespace !== undefined && namespace !== principal.clientNamespace) {
		throw Kernel.namespaceMismatch();
	}
	return principal.clientNamespace ?? namespace;
}

function requireEventFeed(feed: AnyFeed | undefined) {
	if (feed?._kind !== 'events') {
		throw syncError('NotFound', 'Unknown events feed');
	}
	return feed;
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
			return requireEventFeed(contract.feedByName.get(name)?.feed);
		},
		publishFeed(this: void, key: string, scope: string) {
			const feed = requireEventFeed(own(contract.feeds, key));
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

export function subscriptionPlan(
	kernel: Kernel.ServerKernel,
	ensureOpen: () => void,
	subscriptions: { stage(connId: string, result: Kernel.SubApplication): Kernel.SubApplication },
	connId: string,
	frame: SubFrame
) {
	ensureOpen();
	const { policyGen } = kernel.validateTerm(connId);
	return {
		add: frame.add ?? [],
		apply(resolved: readonly ResolvedSub[]) {
			return subscriptions.stage(connId, kernel.applySubResults(connId, frame, resolved, Date.now(), policyGen));
		}
	};
}

export interface SnapshotCut {
	readonly at: number;
	readonly snapshotSeq: number;
}

export function snapshotRequestPlan<Read>(
	kernel: Kernel.ServerKernel,
	feed: AnyFeed,
	handler: { readonly snapshot?: Read; readonly speculativeRead?: boolean },
	frame: SnapshotReqFrame,
	principal: PrincipalContext,
	namespace: string | undefined
) {
	const read = handler.snapshot;
	if (!read || feed._kind === 'events') {
		throw syncError('NotFound', 'Feed has no snapshot');
	}
	return {
		read,
		querySchema: feed._kind === 'collection' ? feed.query : undefined,
		lens: feed._kind === 'lens',
		speculative: feed._kind !== 'lens' && handler.speculativeRead,
		cut: (): SnapshotCut => ({
			at: kernel.log.head(principal.tenantId),
			snapshotSeq: kernel.nextSnapshotSeq()
		}),
		encode: (data: RuntimeSnapshot, at: number) => snapshotPlan(feed, data, at),
		reply: <Query>(
			page: Kernel.PositionedSnapshot,
			scopes: readonly string[] | undefined,
			query: Query,
			cut: SnapshotCut
		) => snapshotReplyPlan(kernel, feed, frame, principal, page, namespace, scopes, query, cut.snapshotSeq)
	};
}

function attachment(feed: StateFeed, kind: string): AnyCollectionContract {
	const schema = feed._kind === 'collection' ? own(feed.attached, kind) : undefined;
	if (!schema) {
		throw protocol('Unknown attached collection');
	}
	return schema;
}

function collectionRow<T>(feed: AnyCollectionContract, value: T, wire: JsonValue): Omit<SnapshotRow, 'rev'> {
	// SAFETY: key receives this collection's decoded item T.
	const key = feed.key as (item: T) => string;
	// SAFETY: sort is typed over the same item T as key, so it also receives the decoded value.
	const sort = feed.sort as ((item: T) => SortKey) | undefined;
	return { key: key(value), sortKey: sort?.(value), row: wire };
}

function* row<T>(feed: AnyCollectionContract, value: T): EncodePlan<Omit<SnapshotRow, 'rev'>> {
	return collectionRow(feed, value, yield { schema: feed.item, value });
}

export function* snapshotPlan(
	feed: SnapshotFeed,
	data: RuntimeSnapshot,
	defaultAt: number
): EncodePlan<Kernel.PositionedSnapshot> {
	const { epoch, bound, includedMutations } = data;
	const at = data.at === undefined ? defaultAt : data.at;
	const range =
		data.range !== undefined
			? data.range
			: feed._kind !== 'collection'
				? undefined
				: bound !== undefined
					? { to: bound }
					: data.next === undefined || data.next === 'end'
						? {}
						: undefined;
	const next = data.next ?? (feed._kind === 'collection' ? 'end' : undefined);
	if (feed._kind === 'collection' && next !== 'end' && range === undefined) {
		throw protocol('Partial snapshot requires explicit range or bound');
	}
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

function* snapshotReplyPlan<Query>(
	kernel: Kernel.ServerKernel,
	feed: SnapshotFeed,
	frame: SnapshotReqFrame,
	principal: PrincipalContext,
	page: Kernel.PositionedSnapshot,
	namespace: string | undefined,
	sourceScopes: readonly string[] | undefined,
	query: Query,
	snapshotSeq?: number
): Generator<{ readonly schema: AnyActionSpec['input']; readonly wire: JsonValue }, ResOkFrame, unknown> {
	const collection =
		feed._kind === 'collection' && feed.match && (feed.query !== undefined || frame.query !== undefined)
			? feed
			: undefined;
	const match = collection?.match;
	const grant: Kernel.SnapshotGrantScope | false =
		frame.op === 'snapshot'
			? {
					principalId: principal.principalId,
					actorId: principal.actorId,
					authSession: principal.authSession,
					clientNamespace: namespace,
					browserGroup: principal.browserGroup,
					subId: frame.subId,
					gen: frame.gen,
					cutGrant: frame.cutGrant === true
				}
			: false;
	const replay = kernel.snapshotReplayPlan(
		principal.tenantId,
		feed.name,
		Kernel.makeScopeKey(feed.name, frame.params),
		page,
		namespace,
		{
			actorId: principal.actorId,
			principalId: principal.principalId,
			grant,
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
	const data: Record<string, JsonValue> = {
		at: snapshot.at,
		epoch: snapshot.epoch,
		items: snapshot.items.map(snapshotRowJson),
		includedMutations: snapshot.includedMutations
	};
	if (snapshot.range !== undefined) {
		data.range = sortRangeJson(snapshot.range);
	}
	if (snapshot.bound !== undefined) {
		data.bound = snapshot.bound;
	}
	if (snapshot.next !== undefined) {
		data.next = snapshot.next;
	}
	if (snapshot.meta !== undefined) {
		data.meta = snapshot.meta;
	}
	if (snapshot.attached !== undefined) {
		const attached: Record<string, JsonValue> = {};
		for (const [kind, values] of Object.entries(snapshot.attached)) {
			setJsonProp(attached, kind, values.map(snapshotRowJson));
		}
		data.attached = attached;
	}
	return success(frame.reqId, data, snapshot.at, snapshot.epoch, snapshot.cutGrant, snapshotSeq);
}

interface PendingEncode<T> extends EncodeStep {
	readonly finish: (wire: JsonValue) => T;
}

export function collectEmission(
	feed: StateFeed,
	tenantId: string,
	sourceScope: string,
	eventFeed: (name: string) => Extract<AnyFeed, { readonly _kind: 'events' }>
) {
	const ops: (PendingEncode<DraftOp> | DraftOp)[] = [];
	const events: (PendingEncode<CommitEvent> | CommitEvent)[] = [];
	let open = true;
	function requireOpen() {
		if (!open) {
			throw protocol('Mutation emitter is closed');
		}
	}
	function add(op: PendingEncode<DraftOp> | DraftOp) {
		requireOpen();
		ops.push(op);
	}
	const upsert = <T>(value: T, rev?: number) =>
		add({
			schema: feed.item,
			value,
			finish: (wire) =>
				feed._kind === 'collection'
					? { op: 'upsert', ...collectionRow(feed, value, wire), rev }
					: { op: 'upsert', key: '$value', row: wire, rev }
		});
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
			attachUpsert: <T>(kind: string, value: T, rev?: number) => {
				const target = attachment(feed, kind);
				add({
					schema: target.item,
					value,
					finish: (wire) => ({ op: 'attachUpsert', kind, ...collectionRow(target, value, wire), rev })
				});
			},
			attachRemove(kind: string, key: string, rev?: number) {
				attachment(feed, kind);
				add({ op: 'attachRemove', kind, key, rev });
			},
			event<T>(nameOrPayload: JsonValue, scope?: string, value?: T) {
				requireOpen();
				if (scope === undefined) {
					events.push({ sourceScope, payload: nameOrPayload });
					return;
				}
				if (!isString(nameOrPayload)) {
					throw protocol('Expected an events feed name');
				}
				const event = eventFeed(nameOrPayload);
				events.push({
					schema: event.event,
					value,
					finish: (payload) => ({
						sourceScope: Kernel.makeSourceScope(tenantId, event.name, scope),
						payload
					})
				});
			}
		}
	};
}

export type RuntimeEmit = ReturnType<typeof collectEmission>['emit'];

function commitValue<T>(durable: boolean, value: T) {
	if (!durable) {
		return { output: value };
	}
	if (!isJsonObject(value) || !isString(value.jobId) || value.jobId.length === 0) {
		throw protocol('Durable commit must return a job ID');
	}
	return { jobId: value.jobId, output: value.output };
}

function emissionPlan(
	changes: Pick<ReturnType<typeof collectEmission>, 'ops' | 'events'>,
	outputStep?: EncodeStep
): EmissionPlan<{
	readonly output: JsonValue | undefined;
	readonly drafts: readonly DraftOp[];
	readonly events: readonly CommitEvent[];
}> {
	const steps: EncodeStep[] = outputStep ? [outputStep] : [];
	for (const op of changes.ops) {
		if ('finish' in op) {
			steps.push(op);
		}
	}
	for (const event of changes.events) {
		if ('finish' in event) {
			steps.push(event);
		}
	}
	return {
		steps,
		finish(encoded) {
			let index = 0;
			const output = outputStep ? encoded[index++] : undefined;
			const drafts = changes.ops.map((op) => ('finish' in op ? op.finish(encoded[index++]!) : op));
			const events = changes.events.map((event) => ('finish' in event ? event.finish(encoded[index++]!) : event));
			return { output, drafts, events };
		}
	};
}

export function encodeMutation<T>(
	changes: Pick<ReturnType<typeof collectEmission>, 'ops' | 'events'>,
	spec: AnyActionSpec,
	rawResult: T
): EmissionPlan<{
	readonly output: JsonValue | undefined;
	readonly jobId: string | undefined;
	readonly drafts: readonly DraftOp[];
	readonly events: readonly CommitEvent[];
}> {
	const job = commitValue(spec.outcome !== undefined, rawResult);
	const plan = emissionPlan(
		changes,
		spec.output === undefined ? undefined : { schema: spec.output, value: job.output }
	);
	return {
		steps: plan.steps,
		finish: (encoded) => ({ ...plan.finish(encoded), jobId: job.jobId })
	};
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

export function jobStatusRequestPlan(
	log: JobLog,
	tenantId: string,
	frame: JobStatusReqFrame,
	action: { readonly status?: unknown },
	spec: AnyActionSpec
) {
	const { outcome } = spec;
	if (!action.status || outcome === undefined) {
		throw syncError('NotFound', 'Action has no durable status');
	}
	return {
		verify() {
			const job = log.getJob?.(tenantId, frame.jobId);
			if (job && !jobMatches(job, frame)) {
				throw syncError('NotFound', 'Unknown job');
			}
		},
		*reply(result: JobStatus<unknown>): EncodePlan<ResOkFrame> {
			return success(frame.reqId, yield* jobStatusPlan(outcome, result));
		}
	};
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

function* jobStatusPlan(schema: AnyActionSpec['input'], status: JobStatus<unknown>): EncodePlan<JsonValue> {
	switch (status.status) {
		case 'done':
			return { status: 'done', outcome: yield { schema, value: status.outcome } };
		case 'failed': {
			const { details, ...base } = isSyncError(status.error) ? status.error.toWire() : status.error;
			return { status: 'failed', error: details === undefined ? base : { ...base, details } };
		}
		case 'pending':
			return { status: 'pending' };
	}
}

function revisionedOp(draft: DraftOp): RowOp {
	return { ...draft, rev: draft.rev === undefined ? 0 : draft.rev };
}

export function transactionRunner(log: SyncLog): TxLogStorageAdapter['withTransaction'] {
	return isTxLog(log) ? log.withTransaction?.bind(log) : undefined;
}

function isTxLog(log: SyncLog): log is TxLog {
	return log._tier === 'transactional';
}

export function persistCommit(
	mutations: Kernel.MutationSession,
	key: MutationReceiptKey,
	frame: ActionReqFrame,
	principal: PrincipalContext,
	sourceScope: string,
	drafts: readonly DraftOp[],
	emitted: readonly CommitEvent[],
	output: JsonValue | undefined,
	jobId: string | undefined
) {
	const input: PublishCommitInput = {
		tenantId: principal.tenantId,
		feedName: frame.feed,
		scopeKey: Kernel.makeScopeKey(frame.feed, frame.params),
		sourceScope,
		ops: drafts.map(revisionedOp),
		events: emitted,
		writerActorId: principal.actorId,
		writerNamespace: frame.clientNamespace,
		mutationId: frame.mutationId,
		now: Date.now()
	};
	const { entry, events } = mutations.appendCommit(input, () =>
		recordJob(mutations.log, principal.tenantId, jobId, frame, input.now)
	);
	const receipt = { status: 'committed' as const, output, jobId, at: entry.seq, epoch: entry.epoch, now: input.now };
	mutations.finishMutation(key, receipt);
	return { response: mutationResult(frame.reqId, receipt), entry, events };
}

export type MutationExecution = { readonly response: ResFrame } | ReturnType<typeof persistCommit>;

function stateFeed(contract: Contract<Record<string, AnyFeed>>, key: string): StateFeed {
	const feed = own(contract.feeds, key);
	if (feed?._kind !== 'collection' && feed?._kind !== 'value') {
		throw syncError('NotFound', 'Unknown state feed');
	}
	return feed;
}

function commitTargets(router: ConnectionRouter, feedName: string, params: JsonValue, target: CommitTarget<unknown>) {
	const scopeKey = Kernel.makeScopeKey(feedName, params);
	const tenants = new Set<string>();
	if (target.tenantId !== undefined) {
		tenants.add(target.tenantId);
	}
	for (const tenant of target.tenants ?? []) {
		tenants.add(tenant);
	}
	if (target.broadcastConnected) {
		for (const tenantId of router.activeTenants()) {
			if (tenants.has(tenantId)) {
				continue;
			}
			for (const sub of router.scopeIndex.get(Kernel.makeSourceScope(tenantId, feedName, params)) ?? []) {
				if (
					!sub.conn.closed &&
					sub.state !== 'revoked' &&
					sub.feedName === feedName &&
					sub.scopeKey === scopeKey
				) {
					tenants.add(tenantId);
					break;
				}
			}
		}
	}
	return {
		scopeKey,
		targets: Array.from(tenants, (tenantId) => ({
			tenantId,
			sourceScope: Kernel.makeSourceScope(tenantId, feedName, params)
		}))
	};
}

function applyScopeReset(
	router: ConnectionRouter,
	feed: AnyFeed,
	params: JsonValue,
	target: ResetScopeTarget<unknown>
) {
	const tenants = new Set(target.tenants);
	if (target.tenantId !== undefined) {
		tenants.add(target.tenantId);
	}
	const scopeKey = Kernel.makeScopeKey(feed.name, params);
	const reason = target.reason ?? 'manual';
	function reset(sub: SubSlot) {
		if (
			sub.state !== 'revoked' &&
			sub.feedName === feed.name &&
			sub.scopeKey === scopeKey &&
			(target.actorId === undefined || sub.conn.actorId === target.actorId)
		) {
			router.resetSub(sub, reason);
		}
	}
	if (feed._kind === 'lens' || feed._kind === 'events') {
		// EDGE_CASE: These feeds can subscribe to sources other than their own scope.
		for (const conn of router.connections.values()) {
			if (!conn.closed && tenants.has(conn.tenantId)) {
				for (const sub of conn.subs.values()) {
					reset(sub);
				}
			}
		}
	} else {
		for (const tenantId of tenants) {
			for (const sub of router.scopeIndex.get(Kernel.makeSourceScope(tenantId, feed.name, params)) ?? []) {
				reset(sub);
			}
		}
	}
}

export function* resetScopePlan(
	kernel: Kernel.ServerKernel,
	ensureOpen: () => void,
	key: string,
	target: ResetScopeTarget<unknown>
): EncodePlan<void> {
	ensureOpen();
	const feed = own(kernel.contract.feeds, key);
	if (!feed) {
		throw syncError('NotFound', 'Unknown feed');
	}
	const params = yield { schema: feed.params, value: target.params };
	ensureOpen();
	applyScopeReset(kernel.router, feed, params, target);
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
	return (
		value !== null &&
		(typeof value === 'object' || typeof value === 'function') &&
		// SAFETY: value is a non-null object or function here, so reading its optional then property is valid.
		typeof (value as { readonly then?: unknown }).then === 'function'
	);
}

export function prepareCommit<Feeds extends Record<string, AnyFeed>, K extends StateFeedKeys<Feeds>>(
	kernel: Kernel.ServerKernel<Feeds>,
	ensureOpen: () => void,
	key: K,
	target: CommitTarget<FeedParams<Feeds[K]>>,
	write: (emit: FeedEmitter<Feeds[K], Feeds>) => void
) {
	ensureOpen();
	const { router, log } = kernel;
	const feed = stateFeed(kernel.contract, String(key));
	const primary = target.tenantId;
	const params: EncodeStep = { schema: feed.params, value: target.params };
	return {
		params,
		collect(params: JsonValue): EmissionPlan<number | undefined> {
			const primarySource = primary === undefined ? '' : Kernel.makeSourceScope(primary, feed.name, params);
			ensureOpen();
			const changes = collectEmission(feed, primary ?? '', primarySource, (eventKey) =>
				requireEventFeed(own(kernel.contract.feeds, eventKey))
			);
			try {
				// SAFETY: The runtime emitter encodes against the feed selected by the same typed key.
				const returned: unknown = write(changes.emit as RuntimeEmit & FeedEmitter<Feeds[K], Feeds>);
				if (returned !== undefined) {
					if (isThenable(returned)) {
						// EDGE_CASE: The rejected callback may resume after its emitter is closed.
						Promise.resolve(returned).catch(() => undefined);
					}
					throw protocol('Commit callback must be synchronous and return void');
				}
			} finally {
				changes.close();
			}
			if (changes.events.length > 0 && primary === undefined) {
				throw protocol('Event emission in commit requires a primary tenantId');
			}
			const emission = emissionPlan(changes);
			return {
				steps: emission.steps,
				finish(encoded) {
					const { drafts, events } = emission.finish(encoded);
					ensureOpen();
					const ops = drafts.map(revisionedOp);
					let seq: number | undefined;
					if (ops.length > 0) {
						const { scopeKey, targets } = commitTargets(router, feed.name, params, {
							...target,
							tenantId: primary
						});
						if (targets.length > 1 && ops.some((op) => op.rev !== 0)) {
							throw protocol('Explicit revisions cannot be fanned out across multiple tenants');
						}
						const now = Date.now();
						for (const { tenantId, sourceScope } of targets) {
							const entry = kernel.publishCommit({
								tenantId,
								feedName: feed.name,
								scopeKey,
								sourceScope,
								ops,
								now
							});
							if (tenantId === primary) {
								seq = entry.seq;
							}
						}
					}
					kernel.broadcastCommitEvents(primarySource, events);
					return seq ?? (primary === undefined ? undefined : log.head(primary));
				}
			};
		}
	};
}
