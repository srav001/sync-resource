import { isCallable, isRecord, readString } from '../shared/guards.ts';
import {
	isSyncPosition,
	normalizeSyncError,
	syncError,
	type CostMetric,
	type SyncChange,
	type SyncEnvelope,
	type SyncError,
	type SyncHttpResult,
	type SyncPosition,
	type SyncSignal
} from '../shared/index.ts';
import { runInOrder, waitUnlessAborted } from '../shared/order.ts';
import { err, ok, type SyncResult } from '../shared/result.ts';
import { stableStringify } from '../shared/stableJson.ts';
import { callHook } from './hook.ts';
import {
	combineAbortSignals,
	commitSource,
	isWriteMethodKind,
	mergeParams,
	methodKinds,
	takesOptionsOnly,
	type CommittedSource,
	type InternalOperationOptions,
	type MethodKind
} from './resource.ts';
import {
	errorResponse,
	jsonResponse,
	publishSharedStreamEnvelope,
	registerSharedStreamManager,
	registerSharedStreamSubscription
} from './streamMultiplexer.ts';
import type {
	AuthorizeHook,
	Awaitable,
	ManagerHttpHandlers,
	ManagerMutationRecord,
	ManagerOutbox,
	ManagerOutboxRead,
	ManagerRealtimeBus,
	ManagerSyncPersistence,
	ManagerTelemetry,
	ManagerTelemetryContext,
	MethodType,
	OperationMeta,
	OperationExecution,
	OperationOptions,
	ResourceCommitContext,
	ResourceHandlerOk,
	ScopeHead,
	ScopeValue,
	SyncBatchOutput
} from './types.ts';

// Body decoding never uses streaming state, so one decoder safely avoids per-request allocation.
const textDecoder = new TextDecoder();
const textEncoder = new TextEncoder();
const MAX_MEMORY_MUTATION_RECORDS = 10_000;
const MAX_MEMORY_OUTBOX_SCOPES = 4096;
const MEMORY_MUTATION_RECORD_TTL_MS = 60 * 60_000;
const unboundedExecution: OperationExecution = { signal: new AbortController().signal };

type ResourceParams<TResource> = TResource extends { readonly type: { readonly params: infer TParams extends object } }
	? TParams
	: never;
type ResourceMethodTypes<TResource> = TResource extends { readonly type: { readonly methods: infer TMethods } }
	? TMethods
	: never;

type ManagerMethods<TMethods> = {
	readonly [Key in keyof TMethods]: TMethods[Key] extends MethodType<infer TQuery, infer TInput, infer TOutput>
		? ManagerMethod<TQuery, TInput, TOutput>
		: never;
};

type ManagerMethod<TQuery, TInput, TOutput> = [TQuery] extends [never]
	? [TInput] extends [never]
		? (options?: OperationOptions) => Promise<SyncResult<TOutput, SyncError>>
		: ManagerWriteMethod<{ readonly input: TInput }, TOutput>
	: [TInput] extends [never]
		? (args: { readonly query: TQuery }, options?: OperationOptions) => Promise<SyncResult<TOutput, SyncError>>
		: ManagerWriteMethod<{ readonly query: TQuery; readonly input: TInput }, TOutput>;

export interface ManagerWriteMethod<TArgs, TOutput> {
	(args: TArgs, options?: OperationOptions): Promise<SyncResult<TOutput, SyncError>>;
	(args: readonly TArgs[], options?: OperationOptions): Promise<SyncResult<SyncBatchOutput<TOutput>, SyncError>>;
}

export type ManagerTypeFromResource<TKey extends string, TResource> = {
	readonly key: TKey;
	readonly params: ResourceParams<TResource>;
	readonly methods: ResourceMethodTypes<TResource>;
};

export type BoundManager<TKey extends string, TResource> = ManagerMethods<ResourceMethodTypes<TResource>> & {
	readonly key: TKey;
	readonly params: ResourceParams<TResource>;
	readonly scope: string;
};

export interface Manager<TKey extends string, TResource, TContext = undefined, TParams = ResourceParams<TResource>> {
	readonly key: TKey;
	readonly type: ManagerTypeFromResource<TKey, TResource>;
	readonly http: ManagerHttpHandlers<TContext, TParams, ResourceMethodTypes<TResource>>;
	bind(params: TParams, context?: TContext): BoundManager<TKey, TResource>;
}

export interface ManagerWriteArgs {
	readonly query?: unknown;
	readonly input?: unknown;
}

export interface CreateManagerOptions<TKey extends string, TParams extends object, TResource, TContext> {
	readonly key: TKey;
	readonly resource: TResource;
	readonly authorize: AuthorizeHook<TContext | undefined, TParams>;
	scope(params: TParams): ScopeValue;
	readonly maxPayloadBytes?: number;
	readonly replayLimit?: number;
	orderKeys?(params: TParams, args: ManagerWriteArgs): readonly string[];
	readonly outbox?: ManagerOutbox;
	readonly persistence?: ManagerSyncPersistence;
	readonly realtimeBus?: ManagerRealtimeBus;
	readonly telemetry?: ManagerTelemetry;
	readonly stream?: {
		readonly heartbeatMs?: number;
		readonly idleTtlMs?: number;
		readonly maxConnectionsPerIp?: number;
		readonly maxEventBytes?: number;
		onScopeIdle?(scope: string): void;
	};
	handleError?(error: SyncError, context: ManagerTelemetryContext): Promise<void> | void;
}

interface RuntimeMethodDefinition {
	readonly kind: MethodKind;
	readonly query?: object;
}

interface ResourceLike {
	readonly definition: {
		readonly methods: Partial<Record<MethodKind, RuntimeMethodDefinition>>;
	};
	readonly type: {
		readonly params: object;
		readonly methods: object;
	};
}

interface RuntimeResource extends ResourceLike {
	readonly get?: RuntimeResourceMethod;
	readonly list?: RuntimeResourceMethod;
	readonly add?: RuntimeResourceMethod;
	readonly mutate?: RuntimeResourceMethod;
	readonly delete?: RuntimeResourceMethod;
}

type RuntimeResourceMethod = <TArgs>(
	args: TArgs,
	options?: OperationOptions
) => Promise<SyncResult<ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>, SyncError>>;
type BoundRuntimeMethod = <TArgs>(args: TArgs, options?: OperationOptions) => Promise<SyncResult<unknown, SyncError>>;

interface ManagerExecutionSuccess {
	readonly output: unknown;
	readonly metrics: readonly CostMetric[];
	readonly envelope?: SyncEnvelope;
}

type PublishEnvelope = (envelope: SyncEnvelope) => void;

interface MutationIdentity {
	readonly id: string;
	readonly argsHash: string;
}

// One write shared by every caller that sent this mutation id: it keeps its turn while any caller still waits.
interface InFlightManagerMutation {
	readonly method: string;
	readonly args: string;
	readonly promise: Promise<SyncResult<ManagerExecutionSuccess, SyncError>>;
	readonly abort: AbortController;
	callers: number;
}

interface BusSubscriptionEntry {
	readonly controller: AbortController;
	owners: number;
	readonly ready: Promise<(() => Awaitable<void>) | undefined>;
	closing?: Promise<void>;
}

interface RuntimeManagerOptions<TContext, TParams extends object> extends Omit<
	CreateManagerOptions<string, TParams, unknown, TContext>,
	'persistence'
> {
	readonly persistence: ManagerSyncPersistence;
	readonly inFlightMutations: Map<string, InFlightManagerMutation>;
	readonly orderedWrites: Map<string, Promise<unknown>>;
	readonly scopeTails: Map<string, Promise<unknown>>;
}

export function manager<TKey extends string, TResource extends ResourceLike, TContext = undefined>(
	options: CreateManagerOptions<TKey, ResourceParams<TResource>, TResource, TContext>
): Manager<TKey, TResource, TContext, ResourceParams<TResource>> {
	const runtimeResource: RuntimeResource = options.resource as never;
	const runtimeMethods = runtimeResource.definition.methods;
	const persistence = resolveManagerPersistence(options.persistence, options.outbox);
	const inFlightMutations = new Map<string, InFlightManagerMutation>();
	const cursorSeed = createCursorSeed();
	const managerOptions = {
		...options,
		persistence,
		inFlightMutations,
		orderedWrites: new Map<string, Promise<unknown>>(),
		scopeTails: new Map<string, Promise<unknown>>()
	};
	let cursorIndex = 0;
	const busSubscriptions = new Map<string, BusSubscriptionEntry>();
	const sharedBusLeases = new Map<string, () => void>();

	const hasIdleWork =
		options.realtimeBus !== undefined || hasPruneScope(persistence) || options.stream?.onScopeIdle !== undefined;
	registerSharedStreamManager({
		key: options.key,
		...options.stream,
		onScopeIdle: hasIdleWork
			? (scope) => {
					releaseSharedBusSubscription(scope);
					prunePersistenceScope(persistence, scope);
					options.stream?.onScopeIdle?.(scope);
				}
			: undefined,
		handleError(errorValue, context) {
			return reportManagerError(managerOptions, { ...context, ...unboundedExecution }, errorValue);
		}
	});

	return {
		key: options.key,
		type: {
			key: options.key,
			params: undefined as never,
			methods: undefined as never
		},
		http: createHttpHandlers(managerOptions),
		bind(params: ResourceParams<TResource>, context?: TContext) {
			return createBoundManager(managerOptions, params, context);
		}
	};

	function nextCursor(): string {
		cursorIndex += 1;
		return `${options.key}:${cursorSeed}:${Date.now()}:${cursorIndex}`;
	}

	function createBoundManager(
		managerOptions: RuntimeManagerOptions<TContext, ResourceParams<TResource>>,
		params: ResourceParams<TResource>,
		context?: TContext
	): BoundManager<TKey, TResource> {
		const scope = encodeScope(options.key, options.scope(params));
		const methods: Partial<Record<MethodKind, BoundRuntimeMethod>> = {};
		for (const kind of methodKinds(runtimeMethods)) {
			const optionsOnly = takesOptionsOnly(kind, runtimeMethods[kind]);
			methods[kind] = async <TArgs>(argsOrOptions?: TArgs, callOptions?: OperationOptions) => {
				const result = await executeManagerResourceMethod(
					managerOptions,
					runtimeResource,
					kind,
					params,
					context,
					optionsOnly ? undefined : argsOrOptions,
					optionsOnly ? (argsOrOptions as OperationOptions | undefined) : callOptions,
					nextCursor,
					publishEnvelope
				);
				return result.isErr() ? result : ok(result.value.output);
			};
		}

		return {
			...methods,
			key: options.key,
			params,
			scope
		} as BoundManager<TKey, TResource>;
	}

	function createHttpHandlers(
		managerOptions: RuntimeManagerOptions<TContext, ResourceParams<TResource>>
	): Manager<TKey, TResource, TContext>['http'] {
		const handlers: Partial<ManagerHttpHandlers<TContext, ResourceParams<TResource>>> = {};

		for (const kind of methodKinds(runtimeMethods)) {
			handlers[kind] = (args) =>
				executeHttpMethod(managerOptions, runtimeResource, kind, args, nextCursor, publishEnvelope);
		}

		handlers.connect = async (args) => {
			const scope = encodeScope(managerOptions.key, managerOptions.scope(args.params));
			const execution = operationExecution(
				mergeOperationOptions(operationOptionsFromRequest(args.request), args.options)
			);
			const telemetryContext = {
				manager: managerOptions.key,
				method: 'connect',
				scope,
				...execution
			};
			const authResult = await authorize(managerOptions, args.context, args.params, telemetryContext);
			if (authResult.isErr()) {
				return errorResponse(authResult.error);
			}

			const releaseBus = await acquireBusSubscription(managerOptions, scope, execution.signal);
			if (execution.signal.aborted) {
				releaseBus?.();
				return errorResponse(syncError('aborted', 'Sync operation was aborted.'));
			}
			const subscriptionResult = registerSharedStreamSubscription({
				request: args.request,
				managerKey: managerOptions.key,
				scope,
				afterCursor: new URL(args.request.url).searchParams.get('after') ?? undefined,
				replayLimit: managerOptions.replayLimit ?? 1000,
				persistence,
				nextCursor
			});
			if (subscriptionResult.isErr()) {
				releaseBus?.();
				return errorResponse(subscriptionResult.error);
			}
			retainSharedBusSubscription(scope, releaseBus);

			return jsonResponse({
				isOk: true,
				isError: false,
				value: {
					subscribed: true,
					managerKey: managerOptions.key,
					scope
				}
			});
		};

		return handlers as Manager<TKey, TResource, TContext>['http'];
	}

	// Writes persist their envelope with the mutation record before publishing, and signals are never persisted.
	function publishEnvelope(envelope: SyncEnvelope): void {
		publishSharedStreamEnvelope(envelope);
		publishToRealtimeBusBestEffort(envelope);
	}

	async function publishToRealtimeBusBestEffort(envelope: SyncEnvelope): Promise<void> {
		const result = await callHook(() => managerOptions.realtimeBus?.publish(envelope));
		if (result.isErr()) {
			await reportRealtimeError('realtimeBus.publish', envelope.scope, result.error);
		}
	}

	function reportRealtimeError(method: string, scope: string, errorValue: SyncError): Promise<void> {
		return reportManagerError(
			managerOptions,
			{ manager: options.key, method, scope, ...unboundedExecution },
			errorValue
		);
	}

	async function acquireBusSubscription(
		managerOptions: RuntimeManagerOptions<TContext, ResourceParams<TResource>>,
		scope: string,
		signal: AbortSignal
	): Promise<(() => void) | undefined> {
		const bus = managerOptions.realtimeBus;
		if (!bus || signal.aborted) {
			return undefined;
		}
		let entry = busSubscriptions.get(scope);
		if (entry?.closing) {
			await waitUnlessAborted(entry.closing, signal);
			return signal.aborted ? undefined : acquireBusSubscription(managerOptions, scope, signal);
		}
		if (!entry) {
			const controller = new AbortController();
			let created!: BusSubscriptionEntry;
			const ready = Promise.resolve()
				.then(() => bus.subscribe(scope, () => {}, { signal: controller.signal }))
				.catch(async (cause: unknown) => {
					if (controller.signal.aborted) {
						return undefined;
					}
					if (busSubscriptions.get(scope) === created) {
						busSubscriptions.delete(scope);
					}
					await reportRealtimeError('realtimeBus.subscribe', scope, normalizeSyncError(cause));
					return undefined;
				});
			created = { controller, owners: 0, ready };
			entry = created;
			busSubscriptions.set(scope, entry);
		}
		entry.owners += 1;
		const unsubscribe = await waitUnlessAborted(entry.ready, signal);
		if (!unsubscribe || signal.aborted) {
			releaseBusOwner(scope, entry);
			return undefined;
		}
		let released = false;
		return () => {
			if (released) {
				return;
			}
			released = true;
			releaseBusOwner(scope, entry);
		};
	}

	function retainSharedBusSubscription(scope: string, release: (() => void) | undefined): void {
		if (!release) {
			return;
		}
		if (sharedBusLeases.has(scope)) {
			release();
			return;
		}
		sharedBusLeases.set(scope, release);
	}

	function releaseSharedBusSubscription(scope: string): void {
		const release = sharedBusLeases.get(scope);
		if (!release) {
			return;
		}
		sharedBusLeases.delete(scope);
		release();
	}

	function releaseBusOwner(scope: string, entry: BusSubscriptionEntry): void {
		entry.owners -= 1;
		if (entry.owners > 0 || entry.closing) {
			return;
		}
		entry.controller.abort();
		entry.closing = entry.ready
			.then(async (unsubscribe) => {
				if (!unsubscribe) {
					return;
				}
				const result = await callHook(unsubscribe);
				if (result.isErr()) {
					await reportRealtimeError('realtimeBus.unsubscribe', scope, result.error);
				}
			})
			.finally(() => {
				if (busSubscriptions.get(scope) === entry) {
					busSubscriptions.delete(scope);
				}
			});
	}
}

// Envelope n of a scope sits in slot n % capacity, so the newest `capacity` envelopes stay without shifting any array.
// `head` is the checkpoint every append moves, also when nothing is retained; `start` is the checkpoint the retained
// window follows: the origin of a new scope, or the head at the last idle prune. Positions are absolute within `epoch`.
interface ScopeLog {
	readonly ring: SyncEnvelope[];
	head: ScopeHead;
	start: ScopeHead;
}

function newOriginCheckpoint(): ScopeHead {
	const generation = crypto.randomUUID();
	return { cursor: `origin:${generation}`, pos: [generation, 0] };
}

export class MemoryManagerOutbox implements ManagerSyncPersistence {
	// The checkpoint an unknown scope starts from. Its generation names the sequence numbering of the scopes created
	// under it. Dropping a scope that began under this generation replaces the checkpoint, so that origin never again
	// names a start.
	private origin = newOriginCheckpoint();
	// Ordered by last append, so the first scope is the least recently written.
	private readonly scopes = new Map<string, ScopeLog>();
	private readonly mutations = new MemoryMutationRecordStore();
	private readonly maxEnvelopesPerScope: number;

	constructor(maxEnvelopesPerScope = 1000) {
		if (!Number.isSafeInteger(maxEnvelopesPerScope) || maxEnvelopesPerScope < 0) {
			throw new RangeError('maxEnvelopesPerScope must be a nonnegative safe integer.');
		}
		this.maxEnvelopesPerScope = maxEnvelopesPerScope;
	}

	append(envelope: SyncEnvelope): SyncPosition {
		return this.appendStamped(envelope).pos;
	}

	// An unknown scope reports the origin and epoch a new scope would start with.
	head(scope: string): ScopeHead {
		return this.scopes.get(scope)?.head ?? this.origin;
	}

	latestCursor(scope: string): string {
		return this.head(scope).cursor;
	}

	// A cursor is found when it is the head, the start while nothing it precedes was evicted, or a retained envelope.
	readAfter(scope: string, cursor: string, limit: number): ManagerOutboxRead {
		const log = this.scopes.get(scope);
		if (!log) {
			// An unknown scope holds no envelopes, so its only findable cursor is the origin checkpoint.
			return { envelopes: [], cursorFound: cursor === this.origin.cursor, retainedEnvelopeCount: 0 };
		}
		const { ring, head, start } = log;
		const headSeq = head.pos[1];
		const startSeq = start.pos[1];
		const retainedFrom = Math.max(startSeq, headSeq - this.maxEnvelopesPerScope);
		const retainedEnvelopeCount = headSeq - retainedFrom;
		let after = cursor === start.cursor && retainedFrom === startSeq ? startSeq : undefined;
		for (let seq = retainedFrom + 1; after === undefined && seq <= headSeq; seq += 1) {
			after = ring[seq % this.maxEnvelopesPerScope]?.cursor === cursor ? seq : undefined;
		}
		after ??= cursor === head.cursor ? headSeq : undefined;
		if (after === undefined) {
			return { envelopes: [], cursorFound: false, retainedEnvelopeCount };
		}
		const envelopes: SyncEnvelope[] = [];
		for (let seq = after + 1; seq <= headSeq && envelopes.length < limit; seq += 1) {
			envelopes.push(ring[seq % this.maxEnvelopesPerScope] as SyncEnvelope);
		}
		return { envelopes, cursorFound: true, retainedEnvelopeCount };
	}

	private appendStamped(envelope: SyncEnvelope): SyncEnvelope & { readonly pos: SyncPosition } {
		const log = this.scopes.get(envelope.scope) ?? this.emptyLog();
		this.scopes.delete(envelope.scope);
		this.scopes.set(envelope.scope, log);
		const pos: SyncPosition = [log.head.pos[0], log.head.pos[1] + 1];
		const stamped = { ...envelope, pos };
		if (this.maxEnvelopesPerScope > 0) {
			log.ring[pos[1] % this.maxEnvelopesPerScope] = stamped;
		}
		log.head = { cursor: envelope.cursor, pos };
		if (this.scopes.size > MAX_MEMORY_OUTBOX_SCOPES) {
			const oldest = this.scopes.entries().next();
			if (!oldest.done) {
				const [leastRecentScope, dropped] = oldest.value;
				this.scopes.delete(leastRecentScope);
				if (dropped.head.pos[0] === this.origin.pos[0]) {
					this.origin = newOriginCheckpoint();
				}
			}
		}
		return stamped;
	}

	private emptyLog(): ScopeLog {
		return { ring: [], head: this.origin, start: this.origin };
	}

	readMutation(scope: string, mutationId: string): ManagerMutationRecord | undefined {
		return this.mutations.read(scope, mutationId);
	}

	recordMutation(record: ManagerMutationRecord): SyncPosition | undefined {
		const stamped = record.envelope && this.appendStamped(record.envelope);
		this.mutations.record(stamped ? { ...record, envelope: stamped } : record);
		return stamped?.pos;
	}

	// An idle scope keeps only its head: a client exactly at it replays nothing, and an older cursor resets.
	pruneScope(scope: string): void {
		this.mutations.pruneScope(scope);
		const log = this.scopes.get(scope);
		if (log) {
			this.scopes.set(scope, { ring: [], head: log.head, start: log.head });
		}
	}
}

class MemoryMutationRecordStore {
	private readonly records = new Map<string, ManagerMutationRecord>();
	private readonly recordKeys: string[] = [];
	private recordKeyStart = 0;

	read(scope: string, mutationId: string): ManagerMutationRecord | undefined {
		this.prune(Date.now());
		return this.records.get(mutationKey(scope, mutationId));
	}

	record(record: ManagerMutationRecord): void {
		// A generated id carries no arguments hash and is never looked up, so its record is not kept.
		if (record.argsHash === '') {
			return;
		}
		const key = mutationKey(record.scope, record.mutationId);
		if (!this.records.has(key)) {
			this.recordKeys.push(key);
		}
		this.records.set(key, record);
		this.prune(Date.now());
	}

	pruneScope(scope: string): void {
		let nextIndex = 0;
		for (let index = this.recordKeyStart; index < this.recordKeys.length; index += 1) {
			const key = this.recordKeys[index];
			if (!key) {
				continue;
			}
			const record = this.records.get(key);
			if (record?.scope === scope) {
				this.records.delete(key);
				continue;
			}
			this.recordKeys[nextIndex] = key;
			nextIndex += 1;
		}
		this.recordKeys.length = nextIndex;
		this.recordKeyStart = 0;
	}

	private prune(now: number): void {
		const expiresBefore = now - MEMORY_MUTATION_RECORD_TTL_MS;
		while (this.recordKeyStart < this.recordKeys.length) {
			const key = this.recordKeys[this.recordKeyStart];
			if (!key) {
				this.recordKeyStart += 1;
				continue;
			}
			const record = this.records.get(key);
			if (record && record.createdAt >= expiresBefore && this.records.size <= MAX_MEMORY_MUTATION_RECORDS) {
				break;
			}
			if (record) {
				this.records.delete(key);
			}
			this.recordKeyStart += 1;
		}
		this.compactRecordKeys();
	}

	private compactRecordKeys(): void {
		if (this.recordKeyStart > 1024 && this.recordKeyStart * 2 > this.recordKeys.length) {
			this.recordKeys.splice(0, this.recordKeyStart);
			this.recordKeyStart = 0;
		}
	}
}

export class MemoryManagerRealtimeBus implements ManagerRealtimeBus {
	private readonly subscribers = new Map<string, Set<(envelope: SyncEnvelope) => void>>();

	publish(envelope: SyncEnvelope): void {
		const scopeSubscribers = this.subscribers.get(envelope.scope);
		if (!scopeSubscribers) {
			return;
		}
		for (const subscriber of scopeSubscribers) {
			subscriber(envelope);
		}
	}

	subscribe(scope: string, onEnvelope: (envelope: SyncEnvelope) => void): () => void {
		let scopeSubscribers = this.subscribers.get(scope);
		if (!scopeSubscribers) {
			scopeSubscribers = new Set();
			this.subscribers.set(scope, scopeSubscribers);
		}
		scopeSubscribers.add(onEnvelope);
		return () => {
			scopeSubscribers?.delete(onEnvelope);
			if (scopeSubscribers?.size === 0) {
				this.subscribers.delete(scope);
			}
		};
	}
}

class OutboxBackedManagerPersistence implements ManagerSyncPersistence {
	private readonly mutations = new MemoryMutationRecordStore();
	private readonly outbox: ManagerOutbox;
	// Present only when the outbox names heads: its presence tells a read to claim exact positions.
	readonly head: ManagerOutbox['head'];

	constructor(outbox: ManagerOutbox) {
		this.outbox = outbox;
		this.head = outbox.head?.bind(outbox);
	}

	readAfter(
		scope: string,
		cursor: string,
		limit: number,
		execution?: OperationExecution
	): Promise<ManagerOutboxRead> | ManagerOutboxRead {
		return this.outbox.readAfter(scope, cursor, limit, execution);
	}

	latestCursor(scope: string, execution?: OperationExecution): Awaitable<string | undefined> {
		return this.outbox.latestCursor?.(scope, execution);
	}

	readMutation(scope: string, mutationId: string): ManagerMutationRecord | undefined {
		return this.mutations.read(scope, mutationId);
	}

	async recordMutation(record: ManagerMutationRecord, execution?: OperationExecution): Promise<SyncPosition | void> {
		const envelope = record.envelope;
		// An outbox written before positions existed may return any value from its append.
		const assigned = envelope && (await this.outbox.append(envelope, execution));
		const pos = isSyncPosition(assigned) ? assigned : undefined;
		this.mutations.record(envelope && pos ? { ...record, envelope: { ...envelope, pos } } : record);
		return pos;
	}

	pruneScope(scope: string): void {
		this.mutations.pruneScope(scope);
	}
}

function resolveManagerPersistence(
	persistence: ManagerSyncPersistence | undefined,
	outbox: ManagerOutbox | undefined
): ManagerSyncPersistence {
	if (persistence) {
		return persistence;
	}
	const resolved = outbox ?? new MemoryManagerOutbox();
	return isManagerSyncPersistence(resolved) ? resolved : new OutboxBackedManagerPersistence(resolved);
}

function isManagerSyncPersistence(value: ManagerOutbox | undefined): value is ManagerOutbox & ManagerSyncPersistence {
	return (
		value !== undefined &&
		'readMutation' in value &&
		isCallable(value.readMutation) &&
		'recordMutation' in value &&
		isCallable(value.recordMutation)
	);
}

function mutationKey(scope: string, mutationId: string): string {
	return `${scope}:${mutationId}`;
}

async function sha256Hex(text: string): Promise<string> {
	const digest = await crypto.subtle.digest('SHA-256', textEncoder.encode(text));
	return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, '0')).join('');
}

// What a read knows of its scope's replay position before its handler runs: the head when the persistence assigns
// positions, else only its latest cursor. The value reflects every envelope up to that position and may reflect later ones.
type CapturedHead = ScopeHead | { readonly cursor: string; readonly pos?: undefined } | undefined;

async function captureHead(
	persistence: ManagerSyncPersistence,
	scope: string,
	execution: OperationExecution
): Promise<CapturedHead> {
	const head = await persistence.head?.(scope, execution);
	if (head) {
		return head;
	}
	const cursor = await persistence.latestCursor?.(scope, execution);
	return cursor === undefined ? undefined : { cursor };
}

function createCursorSeed(): string {
	return crypto.randomUUID();
}

function withGeneratedMutationId(
	managerKey: string,
	method: MethodKind,
	options: OperationOptions | undefined
): OperationOptions | undefined {
	if (!isWriteMethodKind(method)) {
		return options;
	}
	if (options?.mutationId) {
		return options;
	}
	return {
		...options,
		mutationId: `${managerKey}:mutation:${Date.now()}:${Math.random().toString(36).slice(2)}`
	};
}

async function executeManagerResourceMethod<TContext, TParams extends object, TArgs>(
	options: RuntimeManagerOptions<TContext, TParams>,
	resource: RuntimeResource,
	method: MethodKind,
	params: TParams,
	context: TContext | undefined,
	args: TArgs,
	callOptions: OperationOptions | undefined,
	nextCursor: () => string,
	publish: PublishEnvelope
): Promise<SyncResult<ManagerExecutionSuccess, SyncError>> {
	const scope = encodeScope(options.key, options.scope(params));
	const effectiveCallOptions = withGeneratedMutationId(options.key, method, callOptions);
	const execution = operationExecution(effectiveCallOptions);
	const telemetryContext = {
		manager: options.key,
		method,
		scope,
		mutationId: effectiveCallOptions?.mutationId,
		...execution
	};

	const fail = async (errorValue: SyncError) => {
		await reportManagerError(options, telemetryContext, errorValue);
		return err(errorValue);
	};

	await callHook(() => options.telemetry?.start?.(telemetryContext));

	const authResult = await authorize(options, context, params, telemetryContext);
	if (authResult.isErr()) {
		return authResult;
	}

	try {
		const executeResource = resource[method]!;
		const writes: readonly ManagerWriteArgs[] = isWriteMethodKind(method)
			? Array.isArray(args)
				? args
				: [args ?? {}]
			: [];
		// Application keys and mutation ids share one chain map, so each kind has its own prefix and no key of one kind can
		// equal a key of the other.
		const orderKeys = writes.flatMap((write) =>
			(options.orderKeys?.(params, write) ?? []).map((key) => `key:${key}`)
		);
		// Only a caller-supplied id is looked up, so only its arguments are serialized.
		const suppliedId = isWriteMethodKind(method) ? callOptions?.mutationId : undefined;
		const id = isWriteMethodKind(method) ? effectiveCallOptions?.mutationId : undefined;
		const stableArgs = suppliedId ? stableStringify(args) : '';
		const abortWrite = () => fail(syncError('aborted', 'Sync operation was aborted.'));
		const runWrite = async (
			writeExecution: OperationExecution
		): Promise<SyncResult<ManagerExecutionSuccess, SyncError>> => {
			// A generated id has no stored record, so only a caller-supplied id is checked.
			if (!suppliedId) {
				return executeResourceAndPersist(id ? { id, argsHash: '' } : undefined, writeExecution);
			}
			const mutationIdentity = { id: suppliedId, argsHash: await sha256Hex(stableArgs) };
			const existing = await options.persistence.readMutation(scope, suppliedId, writeExecution);
			if (!existing) {
				return executeResourceAndPersist(mutationIdentity, writeExecution);
			}
			// 2.2.0 stored the stable JSON of the arguments itself; such a record still answers its retry.
			if (
				existing.method !== method ||
				(existing.argsHash !== mutationIdentity.argsHash && existing.argsHash !== stableArgs)
			) {
				return fail(
					syncError('conflict', 'Mutation id was already used with different arguments.', {
						details: { mutationId: suppliedId, method }
					})
				);
			}

			const metrics = existing.metrics ?? [];
			await callHook(() => options.telemetry?.success?.(telemetryContext, metrics));
			return ok({ output: existing.output, metrics, envelope: existing.envelope });
		};
		// Takes its turn as soon as the call is authorized, so writes that share a key run in call order.
		// A failure inside the turn, such as a failed lookup, is answered here once, for every caller of the write.
		const runInTurn = (writeExecution: OperationExecution, keys: readonly string[]) =>
			runInOrder(
				options.orderedWrites,
				keys,
				() =>
					runWrite(writeExecution).catch((cause) =>
						writeExecution.signal.aborted ? abortWrite() : fail(normalizeSyncError(cause))
					),
				{ signal: writeExecution.signal, aborted: abortWrite }
			);

		if (!suppliedId) {
			return await runInTurn(execution, orderKeys);
		}

		if (execution.signal.aborted) {
			return abortWrite();
		}
		const inFlightKey = mutationKey(scope, suppliedId);
		const current = options.inFlightMutations.get(inFlightKey);
		// A cancelled write keeps its turn on the id's key until it settles, so a retry runs after it.
		const live = current?.abort.signal.aborted ? undefined : current;
		if (live && (live.method !== method || live.args !== stableArgs)) {
			return fail(
				syncError('conflict', 'Mutation id is already in flight with different arguments.', {
					details: { mutationId: suppliedId, method }
				})
			);
		}
		let attempt = live;
		if (!attempt) {
			// Registered in the same tick as the turn is reserved, so no other call can slip between the two. The id's key
			// puts every attempt of one id behind all earlier attempts of it, which an aborted retry cannot skip.
			const abort = new AbortController();
			const idKey = `mutation:${inFlightKey}`;
			const promise = runInTurn({ ...execution, signal: abort.signal }, [...orderKeys, idKey]).finally(() => {
				// A retry of a cancelled write may already hold the entry.
				if (options.inFlightMutations.get(inFlightKey) === attempt) {
					options.inFlightMutations.delete(inFlightKey);
				}
			});
			attempt = { method, args: stableArgs, promise, abort, callers: 0 };
			options.inFlightMutations.set(inFlightKey, attempt);
		}

		attempt.callers += 1;
		let result = await waitUnlessAborted(attempt.promise, execution.signal);
		if (!result) {
			attempt.callers -= 1;
			if (attempt.callers > 0) {
				return abortWrite();
			}
			// The last caller left: the write is cancelled. Its id stays reserved, and this caller still answers with how
			// the write ended, since a commit already underway must finish.
			attempt.abort.abort();
			result = await attempt.promise;
		}
		if (live && result.isOk()) {
			await callHook(() => options.telemetry?.success?.(telemetryContext, result.value.metrics));
		}
		return result;

		async function executeResourceAndPersist(
			mutationIdentity: MutationIdentity | undefined,
			writeExecution: OperationExecution
		): Promise<SyncResult<ManagerExecutionSuccess, SyncError>> {
			const head = isWriteMethodKind(method)
				? undefined
				: await captureHead(options.persistence, scope, writeExecution);
			const result = await executeResource(
				mergeParams(params, args),
				withDeferredSourceCommit(method, { ...effectiveCallOptions, signal: writeExecution.signal })
			);
			if (result.isErr()) {
				return fail(result.error);
			}

			const output = unwrapResourceValue(result.value);
			const envelope = buildEnvelope(
				options.key,
				scope,
				method,
				args,
				effectiveCallOptions,
				result.value,
				nextCursor,
				head
			);
			const mutationRecord = mutationIdentity
				? buildMutationRecord({
						scope,
						method,
						mutationIdentity,
						output,
						envelope,
						metrics: collectMetrics(result.value)
					})
				: undefined;
			const commitResult = await commitDeferredSourceWrite(
				result.value,
				{ mutationRecord, envelope },
				writeExecution
			);
			if (commitResult.isErr()) {
				return fail(commitResult.error);
			}
			const raw = commitResult.value.value;
			const metrics = collectMetrics(raw);
			// One tail per scope: the append and the publish of a scope's envelopes happen in the same order.
			// Only this tail is serialized, never the resource handler or the source commit.
			const stamped = isWriteMethodKind(method)
				? await runInOrder(options.scopeTails, [scope], async () => {
						const { sync } = commitResult.value;
						// The source write is committed: finality must finish even if every caller has aborted.
						const assigned =
							sync.tag === 'recorded'
								? sync.pos
								: mutationRecord &&
									(await options.persistence.recordMutation(
										{ ...mutationRecord, metrics },
										{ ...writeExecution, signal: unboundedExecution.signal }
									));
						// A persistence written before positions existed may return any value from its append.
						const positioned =
							envelope && isSyncPosition(assigned) ? { ...envelope, pos: assigned } : envelope;
						if (positioned) {
							publish(positioned);
						}
						return positioned;
					})
				: envelope;
			const signalEnvelope = buildSignalEnvelope(options.key, scope, raw, nextCursor);
			if (signalEnvelope) {
				publish(signalEnvelope);
			}

			await callHook(() => options.telemetry?.success?.(telemetryContext, metrics));
			return ok({ output, metrics, envelope: stamped });
		}
	} catch (cause) {
		return fail(
			execution.signal.aborted ? syncError('aborted', 'Sync operation was aborted.') : normalizeSyncError(cause)
		);
	}
}

async function executeHttpMethod<TContext, TParams extends object>(
	options: RuntimeManagerOptions<TContext, TParams>,
	resource: RuntimeResource,
	method: MethodKind,
	args: {
		readonly request: Request;
		readonly params: TParams;
		readonly context?: TContext;
		readonly options?: OperationOptions;
	},
	nextCursor: () => string,
	publish: PublishEnvelope
): Promise<Response> {
	const definition = resource.definition.methods[method];
	const parsedArgs = await parseHttpArgs(method, definition, args.request, options.maxPayloadBytes ?? 1024 * 1024);
	if (parsedArgs.isErr()) {
		return errorResponse(parsedArgs.error);
	}

	const operationOptions = mergeOperationOptions(operationOptionsFromRequest(args.request), args.options);
	const result = await executeManagerResourceMethod(
		options,
		resource,
		method,
		args.params,
		args.context,
		parsedArgs.value,
		operationOptions,
		nextCursor,
		publish
	);

	if (result.isErr()) {
		return errorResponse(result.error);
	}

	const body: SyncHttpResult<unknown> = {
		isOk: true,
		isError: false,
		value: result.value.output,
		envelope: result.value.envelope
	};
	return jsonResponse(body);
}

function mergeOperationOptions(base: OperationOptions, next: OperationOptions | undefined): OperationOptions {
	if (!next) {
		return base;
	}

	return {
		...base,
		...next,
		signal: base.signal ? combineAbortSignals(base.signal, next.signal) : next.signal,
		meta:
			base.meta || next.meta
				? {
						...base.meta,
						...next.meta
					}
				: undefined
	};
}

async function parseHttpArgs(
	method: MethodKind,
	definition: RuntimeMethodDefinition | undefined,
	request: Request,
	maxPayloadBytes: number
): Promise<SyncResult<unknown, SyncError>> {
	if (method === 'get' || method === 'list') {
		if (!methodHasQuery(definition)) {
			return ok(undefined);
		}
		return ok({
			query: parseQuery(request)
		});
	}

	const bodyResult = await readJsonBody(request, maxPayloadBytes);
	if (bodyResult.isErr()) {
		if (method === 'delete') {
			if (!methodHasQuery(definition)) {
				return ok(undefined);
			}
			return ok({
				query: parseQuery(request)
			});
		}
		return bodyResult;
	}

	return ok(bodyResult.value);
}

function parseQuery(request: Request): unknown {
	const url = new URL(request.url);
	const rawQuery = url.searchParams.get('query');
	if (rawQuery) {
		try {
			const value: unknown = JSON.parse(rawQuery);
			return value;
		} catch {
			return rawQuery;
		}
	}

	const query: Record<string, string> = {};
	for (const [key, value] of url.searchParams) {
		if (key === 'clientId' || key === 'mutationId') {
			continue;
		}
		query[key] = value;
	}
	return query;
}

async function readJsonBody(request: Request, maxPayloadBytes: number): Promise<SyncResult<unknown, SyncError>> {
	const contentLength = Number(request.headers.get('content-length') ?? '0');
	if (contentLength > maxPayloadBytes) {
		return err('payload_too_large', `Payload too large (>${maxPayloadBytes} bytes).`);
	}

	const body = request.body;
	if (!body) {
		return err('bad_request', 'Missing request body.');
	}

	try {
		const reader = body.getReader();
		const chunks: Uint8Array[] = [];
		let total = 0;
		try {
			while (true) {
				const chunk = await reader.read();
				if (chunk.done) {
					break;
				}
				if (!chunk.value || chunk.value.byteLength === 0) {
					continue;
				}
				// Count bytes while streaming so oversized bodies are rejected before building a full string.
				total += chunk.value.byteLength;
				if (total > maxPayloadBytes) {
					const cancelResult = await cancelReader(reader);
					return err('payload_too_large', `Payload too large (>${maxPayloadBytes} bytes).`, {
						details: cancelResult.isErr()
							? {
									cancelError: cancelResult.error.message
								}
							: undefined
					});
				}
				chunks.push(chunk.value);
			}
		} finally {
			reader.releaseLock();
		}

		if (total === 0) {
			return err('bad_request', 'Missing request body.');
		}

		const bytes = new Uint8Array(total);
		let offset = 0;
		for (const chunk of chunks) {
			bytes.set(chunk, offset);
			offset += chunk.byteLength;
		}

		const text = textDecoder.decode(bytes);
		const value: unknown = JSON.parse(text);
		return ok(value);
	} catch (cause) {
		return err('bad_request', 'Invalid JSON body.', { cause });
	}
}

async function cancelReader(reader: ReadableStreamDefaultReader<Uint8Array>): Promise<SyncResult<void, SyncError>> {
	try {
		await reader.cancel();
		return ok();
	} catch (cause) {
		return err(normalizeSyncError(cause));
	}
}

function operationOptionsFromRequest(request: Request): OperationOptions {
	const url = new URL(request.url);
	const mutationId = request.headers.get('x-mutation-id') ?? url.searchParams.get('mutationId') ?? undefined;
	const clientId = request.headers.get('x-client-id') ?? url.searchParams.get('clientId') ?? undefined;
	const meta = readRequestMeta(request);
	if (!clientId && !meta) {
		return { mutationId, signal: request.signal };
	}

	const requestMeta = clientId ? { ...meta, clientId } : meta;
	return {
		mutationId,
		signal: request.signal,
		meta: requestMeta
	};
}

function readRequestMeta(request: Request): OperationMeta | undefined {
	const raw = request.headers.get('x-sync-meta');
	if (!raw) {
		return undefined;
	}

	try {
		const value = JSON.parse(raw);
		if (isRecord(value)) {
			return value;
		}
	} catch {}

	return undefined;
}

async function authorize<TContext, TParams extends object>(
	options: RuntimeManagerOptions<TContext, TParams>,
	context: TContext | undefined,
	params: TParams,
	telemetryContext: ManagerTelemetryContext
): Promise<SyncResult<void, SyncError>> {
	let failure: SyncError | undefined;
	try {
		const result = await options.authorize(context, params, telemetryContext);
		if (result === false) {
			failure = syncError('forbidden', 'Forbidden.');
		} else if (result && result !== true && result.isErr()) {
			failure = result.error;
		}
	} catch (cause) {
		failure = telemetryContext.signal.aborted
			? syncError('aborted', 'Sync operation was aborted.')
			: normalizeSyncError(cause);
	}
	if (!failure) {
		return ok();
	}
	await reportManagerError(options, telemetryContext, failure);
	return err(failure);
}

function unwrapResourceValue<TValue>(value: ResourceHandlerOk<TValue> | SyncBatchOutput<ResourceHandlerOk<TValue>>) {
	if (!isBatchOutput(value)) {
		return 'output' in value ? value.output : undefined;
	}

	const items = value.items.map((item) => {
		if (item.status === 'error') {
			return item;
		}

		return {
			index: item.index,
			status: item.status,
			value: 'output' in item.value ? item.value.output : undefined
		};
	});

	return {
		items,
		execution: value.execution
	};
}

function collectMetrics(
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>
): readonly CostMetric[] {
	if (!isBatchOutput(value)) {
		return value.metrics ?? [];
	}

	const metrics: CostMetric[] = [...(value.metrics ?? [])];
	for (const item of value.items) {
		if (item.status === 'ok' && item.value.metrics) {
			metrics.push(...item.value.metrics);
		}
	}
	return metrics;
}

function collectSignals(
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>
): readonly SyncSignal[] {
	if (!isBatchOutput(value)) {
		return value.signals ?? [];
	}

	const signals: SyncSignal[] = [];
	for (const item of value.items) {
		if (item.status === 'ok' && item.value.signals) {
			signals.push(...item.value.signals);
		}
	}
	return signals;
}

function buildMutationRecord(input: {
	readonly scope: string;
	readonly method: string;
	readonly mutationIdentity: MutationIdentity;
	readonly output: unknown;
	readonly envelope?: SyncEnvelope;
	readonly metrics: readonly CostMetric[];
}): ManagerMutationRecord {
	const now = Date.now();
	return {
		scope: input.scope,
		mutationId: input.mutationIdentity.id,
		method: input.method,
		argsHash: input.mutationIdentity.argsHash,
		output: input.output,
		envelope: input.envelope,
		metrics: input.metrics,
		status: input.envelope ? 'finalized' : 'acknowledged',
		createdAt: now,
		finalizedAt: input.envelope ? now : undefined
	};
}

function withDeferredSourceCommit(
	method: MethodKind,
	options: OperationOptions | undefined
): InternalOperationOptions | undefined {
	if (!isWriteMethodKind(method)) {
		return options;
	}

	return {
		...options,
		deferSourceCommit: true
	};
}

async function commitDeferredSourceWrite(
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>,
	context: ResourceCommitContext,
	execution: OperationExecution
): Promise<
	SyncResult<CommittedSource<ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>>, SyncError>
> {
	if (!value.sourceCommit && isBatchOutput(value) && batchHasSourceCommit(value)) {
		return err(
			syncError(
				'bad_request',
				'Deferred source commits are not supported for looped batch writes. Use a resource-level atomic batch handler.'
			)
		);
	}
	return commitSource(value, context, execution);
}

function batchHasSourceCommit(value: SyncBatchOutput<ResourceHandlerOk<unknown>>): boolean {
	for (const item of value.items) {
		if (item.status === 'ok' && item.value.sourceCommit) {
			return true;
		}
	}
	return false;
}

function buildEnvelope<TArgs>(
	managerKey: string,
	scope: string,
	method: MethodKind,
	args: TArgs,
	options: OperationOptions | undefined,
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>,
	nextCursor: () => string,
	captured: CapturedHead
): SyncEnvelope | undefined {
	const changes = collectChanges(method, args, value);
	const isWrite = isWriteMethodKind(method);
	// A write that changes no state has nothing to replay, whatever cursor its resource supplies.
	if (isWrite && changes.length === 0) {
		return undefined;
	}
	// A cursor the resource supplies always wins over the head captured before a read, which wins over a generated one.
	const replayCursor = resourceCursor(method, value, changes) ?? captured?.cursor;
	const cursor = replayCursor ?? (isWrite ? nextCursor() : undefined);
	if (!cursor) {
		return undefined;
	}
	// The captured position names the captured head only.
	const position = captured?.pos && captured.cursor === cursor ? { pos: captured.pos } : undefined;
	// A read envelope only carries its replay cursor; the page itself travels in the response value.
	if (changes.length === 0) {
		return { managerKey, scope, cursor, changes, ...position };
	}
	const metrics = collectMetrics(value);
	return {
		managerKey,
		scope,
		cursor,
		sourceMutationId: options?.mutationId,
		sourceClientId: readStringField(options?.meta, 'clientId'),
		changes: replayCursor ? withPageSyncCursor(changes, replayCursor) : changes,
		reset: getResetManifest(changes),
		metrics: metrics.length > 0 ? metrics : undefined,
		...position
	};
}

function buildSignalEnvelope(
	managerKey: string,
	scope: string,
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>,
	nextCursor: () => string
): SyncEnvelope | undefined {
	const signals = collectSignals(value);
	if (signals.length === 0) {
		return undefined;
	}

	return {
		managerKey,
		scope,
		cursor: nextCursor(),
		changes: [],
		signals
	};
}

function collectChanges<TArgs>(
	method: string,
	args: TArgs,
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>
): readonly SyncChange[] {
	if (!isBatchOutput(value)) {
		if (!('output' in value)) {
			return [];
		}
		return value.changes ?? inferChanges(method, args, value.output);
	}

	const changes: SyncChange[] = [];
	for (const item of value.items) {
		if (item.status !== 'ok' || !('output' in item.value)) {
			continue;
		}
		if (item.value.changes) {
			changes.push(...item.value.changes);
		} else {
			changes.push(
				...inferChanges(method, Array.isArray(args) ? args[item.index] : undefined, item.value.output)
			);
		}
	}
	return changes;
}

function inferChanges<TArgs, TOutput>(method: string, args: TArgs, output: TOutput): readonly SyncChange[] {
	switch (method) {
		case 'add': {
			const id = readStringField(output, 'id');
			if (!id) {
				return [];
			}
			return [
				{
					type: 'itemAdded',
					id,
					value: output
				}
			];
		}
		case 'mutate': {
			const id = readStringField(readRecordField(args, 'query'), 'id') ?? readStringField(output, 'id');
			if (!id) {
				return [];
			}
			return [
				{
					type: 'itemUpdated',
					id,
					patch: readRecordField(args, 'input'),
					value: output
				}
			];
		}
		case 'delete': {
			const id = readStringField(readRecordField(args, 'query'), 'id') ?? readStringField(output, 'id');
			if (!id) {
				return [];
			}
			return [
				{
					type: 'itemDeleted',
					id,
					tombstone: output
				}
			];
		}
		default:
			return [];
	}
}

function readRecordField<TValue>(value: TValue, key: string) {
	return isRecord(value) ? value[key] : undefined;
}

function readStringField<TValue>(value: TValue, key: string): string | undefined {
	return isRecord(value) ? readString(value[key]) : undefined;
}

// The cursor the resource supplied: at call level, in the output of a list, or on a page of its changes.
function resourceCursor(
	method: string,
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>,
	changes: readonly SyncChange[]
): string | undefined {
	const outputCursor = method === 'list' ? readStringField(unwrapResourceValue(value), 'syncCursor') : undefined;
	return getSyncCursor(value) || outputCursor || getChangesSyncCursor(changes) || undefined;
}

function getSyncCursor(
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>
): string | undefined {
	if (!isBatchOutput(value)) {
		return value.syncCursor;
	}

	for (let index = value.items.length - 1; index >= 0; index -= 1) {
		const item = value.items[index];
		if (item?.status === 'ok' && item.value.syncCursor) {
			return item.value.syncCursor;
		}
	}
	return undefined;
}

function getChangesSyncCursor(changes: readonly SyncChange[]): string | undefined {
	for (const syncChange of changes) {
		if (syncChange.type === 'pageLoaded' && syncChange.syncCursor) {
			return syncChange.syncCursor;
		}
	}
	return undefined;
}

function withPageSyncCursor(changes: readonly SyncChange[], cursor: string): readonly SyncChange[] {
	let needsCursor = false;
	for (const syncChange of changes) {
		if (syncChange.type === 'pageLoaded' && !syncChange.syncCursor) {
			needsCursor = true;
			break;
		}
	}
	if (!needsCursor) {
		return changes;
	}
	return changes.map((syncChange) => {
		if (syncChange.type !== 'pageLoaded' || syncChange.syncCursor) {
			return syncChange;
		}
		return {
			...syncChange,
			syncCursor: cursor
		};
	});
}

function getResetManifest(changes: readonly SyncChange[]): SyncEnvelope['reset'] {
	for (const syncChange of changes) {
		if (syncChange.type === 'reset') {
			return syncChange.manifest;
		}
	}
	return undefined;
}

function methodHasQuery(method: RuntimeMethodDefinition | undefined): boolean {
	return method?.query !== undefined;
}

function isBatchOutput(
	value: ResourceHandlerOk<unknown> | SyncBatchOutput<ResourceHandlerOk<unknown>>
): value is SyncBatchOutput<ResourceHandlerOk<unknown>> {
	return isRecord(value) && Array.isArray(value.items);
}

export function encodeScope(key: string, scope: ScopeValue): string {
	const values = Array.isArray(scope) ? scope : [scope];
	return `${key}:${values.map((value) => encodeURIComponent(String(value))).join('/')}`;
}

async function reportManagerError<TContext, TParams extends object>(
	options: RuntimeManagerOptions<TContext, TParams>,
	context: ManagerTelemetryContext,
	errorValue: SyncError
): Promise<void> {
	await callHook(() => options.telemetry?.error?.(context, errorValue));
	await callHook(() => options.handleError?.(errorValue, context));
}

function operationExecution(options: OperationOptions | undefined): OperationExecution {
	return {
		signal: options?.signal ?? unboundedExecution.signal,
		environment: options?.environment
	};
}

function hasPruneScope(
	persistence: ManagerSyncPersistence
): persistence is ManagerSyncPersistence & { pruneScope(scope: string): void } {
	return 'pruneScope' in persistence && isCallable(persistence.pruneScope);
}

function prunePersistenceScope(persistence: ManagerSyncPersistence, scope: string): void {
	if (hasPruneScope(persistence)) {
		persistence.pruneScope(scope);
	}
}
