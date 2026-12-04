import type {
	CostMetric,
	SyncChange,
	SyncEnvelope,
	SyncError,
	SyncErrorCode,
	SyncErrorOptions,
	SyncPosition,
	SyncSignal
} from '../shared/index.ts';
import type { SyncErr, SyncOk, SyncResult } from '../shared/result.ts';
import type { ResourceMethodMap } from './resource.ts';

export type Awaitable<TValue> = TValue | Promise<TValue>;

export interface OperationMeta<TValue = unknown> {
	readonly [key: string]: TValue;
}

export interface SyncActor {
	readonly id: string;
	readonly type?: string;
}

export interface OperationOptions {
	readonly signal?: AbortSignal;
	readonly timeoutMs?: number;
	readonly mutationId?: string;
	readonly meta?: OperationMeta;
	readonly actor?: SyncActor;
	/** Opaque server-owned execution state. Request metadata must never populate this field. */
	readonly environment?: unknown;
}

export interface OperationExecution {
	readonly signal: AbortSignal;
	readonly environment?: unknown;
}

export interface ResourceExecution extends OperationExecution {
	readonly deadline?: number;
	readonly mutationId?: string;
	readonly meta?: OperationMeta;
	readonly actor?: SyncActor;
}

export interface ResourceHandlerContext extends ResourceExecution {
	ok(): SyncOk<void>;
	ok<TValue>(value: TValue): SyncOk<TValue>;
	error(errorValue: SyncError): SyncErr<never, SyncError>;
	syncError(code: SyncErrorCode, message: string, options?: SyncErrorOptions): SyncError;
}

export interface ResourceCommitContext {
	readonly mutationRecord?: ManagerMutationRecord;
	readonly envelope?: SyncEnvelope;
}

export interface ResourceCommitResult {
	readonly metrics?: readonly CostMetric[];
	readonly syncPersisted?: boolean;
	/** With `syncPersisted`: the position the adapter assigned to the envelope it stored in its own transaction. */
	readonly syncPosition?: SyncPosition;
}

export interface ResourceCommit {
	commit(context: ResourceCommitContext): Awaitable<SyncResult<ResourceCommitResult | void, SyncError>>;
}

export interface ResourceStateOk<TOutput> {
	readonly output: TOutput;
	readonly changes?: readonly SyncChange[];
	readonly signals?: never;
	readonly pageCursor?: string;
	readonly syncCursor?: string;
	readonly metrics?: readonly CostMetric[];
	readonly sourceCommit?: ResourceCommit;
}

export interface ResourceSignalOk {
	readonly signals: readonly SyncSignal[];
	readonly output?: never;
	readonly changes?: never;
	readonly pageCursor?: never;
	readonly syncCursor?: never;
	readonly metrics?: never;
	readonly sourceCommit?: never;
}

export type ResourceOk<TOutput> = ResourceStateOk<TOutput>;
export type ResourceHandlerOk<TOutput> = ResourceStateOk<TOutput> | ResourceSignalOk;

export interface SyncBatchOkItem<TValue> {
	readonly index: number;
	readonly status: 'ok';
	readonly value: TValue;
}

export interface SyncBatchErrorItem {
	readonly index: number;
	readonly status: 'error';
	readonly error: SyncError;
}

export type SyncBatchItem<TValue> = SyncBatchOkItem<TValue> | SyncBatchErrorItem;

export interface SyncBatchExecution {
	readonly mode: 'transaction' | 'bulk' | 'loop';
	readonly atomic: boolean;
	readonly okCount: number;
	readonly errorCount: number;
}

export interface SyncBatchOutput<TValue> {
	readonly items: readonly SyncBatchItem<TValue>[];
	readonly execution: SyncBatchExecution;
	readonly metrics?: readonly CostMetric[];
	readonly sourceCommit?: ResourceCommit;
}

/** A scope's newest cursor and its position, read in one step. */
export interface ScopeHead {
	readonly cursor: string;
	readonly pos: SyncPosition;
}

export interface ManagerOutbox {
	/**
	 * Returns the position the log assigned to the appended envelope, or nothing when it assigns none. A log that
	 * returns a position stores the envelope with that same `pos`, so a replay of it carries the position the live and
	 * HTTP copies carry. Positions of one scope rise by one per append within an epoch.
	 */
	append(envelope: SyncEnvelope, execution?: OperationExecution): Awaitable<SyncPosition | void>;
	/**
	 * Replays the envelopes after `cursor`. `cursorFound` is true for the cursor `head` and `latestCursor` return, with
	 * no envelopes while nothing was appended since, and for the cursor of any retained envelope. It is false for a
	 * cursor the log cannot continue from, which resets the subscriber.
	 */
	readAfter(
		scope: string,
		cursor: string,
		limit: number,
		execution?: OperationExecution
	): Awaitable<ManagerOutboxRead>;
	latestCursor?(scope: string, execution?: OperationExecution): Awaitable<string | undefined>;
	/**
	 * The newest cursor of a scope and its position, read in one step. The cursor and the position name the same
	 * envelope, and `readAfter` accepts the cursor, also when the log retains no envelopes.
	 */
	head?(scope: string, execution?: OperationExecution): Awaitable<ScopeHead | undefined>;
}

export interface ManagerOutboxRead {
	readonly envelopes: readonly SyncEnvelope[];
	readonly cursorFound: boolean;
	readonly retainedEnvelopeCount: number;
}

export interface ManagerRealtimeBus {
	publish(envelope: SyncEnvelope): Awaitable<void>;
	subscribe(
		scope: string,
		onEnvelope: (envelope: SyncEnvelope) => void,
		execution?: OperationExecution
	): Awaitable<() => Awaitable<void>>;
}

export type ManagerMutationStatus = 'acknowledged' | 'finalized';

export interface ManagerMutationRecord {
	readonly scope: string;
	readonly mutationId: string;
	readonly method: string;
	readonly argsHash: string;
	readonly output: unknown;
	readonly envelope?: SyncEnvelope;
	readonly metrics?: readonly CostMetric[];
	readonly status: ManagerMutationStatus;
	readonly createdAt: number;
	readonly finalizedAt?: number;
}

export interface ManagerSyncPersistence extends Omit<ManagerOutbox, 'append'> {
	readMutation(
		scope: string,
		mutationId: string,
		execution?: OperationExecution
	): Awaitable<ManagerMutationRecord | undefined>;
	/**
	 * Stores the record and appends its envelope as `ManagerOutbox.append` does, then returns the position assigned to
	 * the envelope, or nothing when it assigns none. The stored envelope carries that position, so the retry of the
	 * mutation answers with the position of the first answer.
	 */
	recordMutation(record: ManagerMutationRecord, execution?: OperationExecution): Awaitable<SyncPosition | void>;
}

export interface ManagerHttpHandlerArgs<TContext, TParams> {
	readonly request: Request;
	readonly params: TParams;
	readonly context?: TContext;
	readonly options?: OperationOptions;
}

type ManagerHttpHandler<TContext, TParams> = (args: ManagerHttpHandlerArgs<TContext, TParams>) => Promise<Response>;

export type ManagerHttpHandlers<TContext, TParams, TMethods = ResourceMethodMap> = {
	-readonly [Kind in keyof TMethods]: ManagerHttpHandler<TContext, TParams>;
} & { connect: ManagerHttpHandler<TContext, TParams> };

export interface MethodType<TQuery, TInput, TOutput> {
	readonly query: TQuery;
	readonly input: TInput;
	readonly output: TOutput;
}

export type ResourceHandlerResult<TOutput> = Awaitable<SyncResult<ResourceHandlerOk<TOutput> | TOutput, SyncError>>;

export interface ResourceTelemetryContext extends OperationExecution {
	readonly resource: string;
	readonly method: string;
	readonly mutationId?: string;
}

export interface ResourceTelemetry {
	start?(context: ResourceTelemetryContext): Awaitable<void>;
	success?(context: ResourceTelemetryContext, metrics: readonly CostMetric[]): Awaitable<void>;
	error?(context: ResourceTelemetryContext, error: SyncError): Awaitable<void>;
}

export interface ResourceOptions {
	readonly name?: string;
	readonly telemetry?: ResourceTelemetry;
	handleError?(error: SyncError, context: ResourceTelemetryContext): Awaitable<void>;
}

export interface ManagerTelemetryContext extends OperationExecution {
	readonly manager: string;
	readonly method: string;
	readonly scope: string;
	readonly mutationId?: string;
}

export interface ManagerTelemetry {
	start?(context: ManagerTelemetryContext): Awaitable<void>;
	success?(context: ManagerTelemetryContext, metrics: readonly CostMetric[]): Awaitable<void>;
	error?(context: ManagerTelemetryContext, error: SyncError): Awaitable<void>;
}

export type ScopeValue = string | number | boolean | readonly (string | number | boolean)[];

export type AuthorizeResult = void | boolean | SyncResult<void, SyncError>;

export type AuthorizeHook<TContext, TParams> = (
	context: TContext,
	params: TParams,
	execution: OperationExecution
) => Awaitable<AuthorizeResult>;
