import type { Tx } from '../contract/index.ts';
import { isJsonObject, normalizeSyncError, syncError } from '../shared/index.ts';
import type { JsonObject, JsonValue, SyncError } from '../shared/index.ts';
import { authoritativeRow, bumpRow, flattenRow, VALUE_KEY, windowMembers } from './replica.ts';
import type { RowRecord, ScopeReplica, WindowState } from './replica.ts';

export type RecordedPatchOp =
	| { readonly kind: 'put'; readonly key: string; readonly row: JsonValue }
	| { readonly kind: 'patch'; readonly key: string; readonly fields: JsonObject }
	| { readonly kind: 'remove'; readonly key: string };

function intersects(ids: readonly string[], keys: ReadonlySet<string>): boolean {
	if (!ids.length || !keys.size) {
		return false;
	}
	const members = windowMembers(ids);
	for (const key of keys) {
		if (members.has(key)) {
			return true;
		}
	}
	return false;
}

export type PendingMutationState = 'queued' | 'in_flight' | 'acked_waiting_coverage' | 'settled' | 'failed';

export interface PendingMutation {
	readonly mutationId: string;
	readonly clientNamespace: string;
	readonly feedName: string;
	readonly scopeKey: string;
	readonly actionName: string;
	readonly params: JsonValue;
	readonly input: JsonValue;
	readonly retry: 'safe' | 'unsafe';
	attempt: number;
	state: PendingMutationState;
	ackAt?: number;
	ackEpoch?: string;
	readonly conflictKeys: readonly string[];
	createdKeys: Set<string>;
	readKeys: Set<string>;
	writtenKeys: Set<string>;
	patchOps: RecordedPatchOp[];
	readonly applyFn?: (tx: Tx<JsonValue>, input: JsonValue, ctx: { readonly now: number }) => void;
	readonly keyFn?: (row: JsonValue) => string;
	readonly isValue: boolean;
	readonly createdAt: number;
}

export interface MutationSpec extends Omit<
	PendingMutation,
	| 'attempt'
	| 'state'
	| 'ackAt'
	| 'ackEpoch'
	| 'createdKeys'
	| 'readKeys'
	| 'writtenKeys'
	| 'patchOps'
	| 'conflictKeys'
> {
	readonly conflictKeys?: readonly string[];
}

export type MutationReceipt =
	| { readonly ok: true; readonly at?: number; readonly epoch?: string }
	| { readonly ok: false };

export interface MutationFailure {
	readonly mutationId: string;
	readonly error: SyncError;
}

export interface LedgerChanges {
	readonly affectedKeys: ReadonlySet<string>;
	readonly cancelled: readonly MutationFailure[];
}

interface SnapshotPosition {
	readonly at: number;
	readonly epoch: string;
}

interface Entry {
	readonly mutation: PendingMutation;
	readonly order: number;
	writes: Map<string, RowRecord | null>;
	covered: boolean;
	snapshotOverlap?: SnapshotPosition;
}

interface ScopeEntries {
	readonly entries: Set<Entry>;
	readonly dependencies: Map<string, Set<Entry>>;
	readonly writers: Map<string, Set<Entry>>;
	readonly conflicts: Map<string, Set<Entry>>;
}

function index(indexed: Map<string, Set<Entry>>, keys: Iterable<string>, entry: Entry, add: boolean): void {
	for (const key of keys) {
		let entries = indexed.get(key);
		if (add) {
			if (!entries) {
				entries = new Set();
				indexed.set(key, entries);
			}
			entries.add(entry);
		} else if (entries?.delete(entry) && !entries.size) {
			indexed.delete(key);
		}
	}
}

function pushOrdered(queue: Entry[], entry: Entry): void {
	let child = queue.length;
	while (child > 0) {
		const parent = (child - 1) >> 1;
		if (queue[parent]!.order <= entry.order) {
			break;
		}
		queue[child] = queue[parent]!;
		child = parent;
	}
	queue[child] = entry;
}

function shiftOrdered(queue: Entry[]): Entry {
	const first = queue[0]!;
	const last = queue.pop()!;
	if (queue.length) {
		let parent = 0;
		for (let child = 1; child < queue.length; child = parent * 2 + 1) {
			if (queue[child + 1] && queue[child + 1]!.order < queue[child]!.order) {
				child++;
			}
			if (last.order <= queue[child]!.order) {
				break;
			}
			queue[parent] = queue[child]!;
			parent = child;
		}
		queue[parent] = last;
	}
	return first;
}

function executeApply(entry: Entry, read: (key: string) => RowRecord | null | undefined): void {
	const mutation = entry.mutation;
	const writes = new Map<string, RowRecord | null>();
	const replay = entry.snapshotOverlap ? mutation.patchOps : undefined;
	const reads = new Set<string>();
	const callerReadKeys = new Set<string>();
	const created: string[] = [];
	const ops: RecordedPatchOp[] = [];
	let open = true;
	const get = (key: string) => {
		if (!open) {
			throw syncError('Protocol', 'Optimistic transaction is closed.');
		}
		reads.add(key);
		return writes.has(key) ? writes.get(key) : read(key);
	};
	const tx: Tx<JsonValue> = {
		get(key) {
			const row = get(key);
			callerReadKeys.add(key);
			return row ? flattenRow(row) : undefined;
		},
		put(row) {
			const key = mutation.isValue ? VALUE_KEY : mutation.keyFn?.(row);
			if (key === undefined) {
				throw syncError('Protocol', 'Optimistic put requires a row key.');
			}
			const previous = get(key);
			if (!replay && (!previous || !callerReadKeys.has(key))) {
				created.push(key);
			}
			writes.set(key, { key, row, rev: previous?.rev ?? 0, sourceScope: previous?.sourceScope });
			ops.push({ kind: 'put', key, row });
		},
		patch(key, fields) {
			const previous = get(key) ?? (replay ? entry.writes.get(key) : undefined);
			if (previous && isJsonObject(previous.row) && isJsonObject(fields)) {
				const ropes = previous.ropes && new Map(previous.ropes);
				const textGenerations = new Map(
					previous.textGenerations instanceof Map
						? previous.textGenerations
						: Object.entries(previous.textGenerations ?? {})
				);
				for (const field of Object.keys(fields)) {
					ropes?.delete(field);
					textGenerations.delete(field);
				}
				writes.set(key, { ...previous, row: { ...previous.row, ...fields }, ropes, textGenerations });
				ops.push({ kind: 'patch', key, fields });
			}
		},
		remove(key) {
			get(key);
			writes.set(key, null);
			ops.push({ kind: 'remove', key });
		}
	};
	try {
		if (replay) {
			// EDGE_CASE: An unnamed snapshot may already include this write; replay its concrete effect until the receipt disambiguates it.
			for (const op of replay) {
				switch (op.kind) {
					case 'patch':
						tx.patch(op.key, op.fields);
						break;
					case 'remove':
						tx.remove(op.key);
						break;
					case 'put':
						tx.put(op.row);
						break;
				}
			}
		} else {
			mutation.applyFn?.(tx, mutation.input, { now: mutation.createdAt });
		}
	} finally {
		open = false;
	}
	entry.writes = writes;
	if (replay) {
		return;
	}
	for (const key of created) {
		mutation.createdKeys.add(key);
	}
	mutation.readKeys = reads;
	mutation.writtenKeys = new Set(writes.keys());
	mutation.patchOps = ops;
}

function setOverlay(
	replica: ScopeReplica,
	key: string,
	row: RowRecord | null | undefined,
	affected: Set<string>
): void {
	if (replica.overlayRows.get(key) !== row) {
		if (row === undefined) {
			replica.overlayRows.delete(key);
		} else {
			replica.overlayRows.set(key, row);
		}
		affected.add(key);
		bumpRow(replica, key);
	}
}

export function projectPickRow(
	row: JsonValue | undefined,
	key: string,
	pickFields: readonly PropertyKey[],
	patchOps: readonly RecordedPatchOp[],
	missingFields?: JsonObject
): JsonValue | undefined {
	const pick = (source: JsonValue): JsonObject =>
		Object.fromEntries(
			isJsonObject(source)
				? pickFields.flatMap((field) => {
						const name = String(field);
						return Object.hasOwn(source, name) ? [[name, source[name]!]] : [];
					})
				: []
		);
	const mergePicked = (current: JsonValue | undefined, fields: JsonValue): JsonValue | undefined => {
		if (!isJsonObject(current)) {
			return current;
		}
		const selected = pick(fields);
		return Object.keys(selected).length ? { ...current, ...selected } : current;
	};
	for (const op of patchOps) {
		if (op.key !== key) {
			continue;
		}
		if (op.kind === 'put') {
			row = pick(op.row);
		} else if (op.kind === 'remove') {
			row = undefined;
		} else {
			row = mergePicked(row, op.fields);
		}
	}
	return missingFields ? mergePicked(row, missingFields) : row;
}

export class PendingLedger {
	readonly #entries = new Map<string, Entry>();
	readonly #scopes = new Map<string, ScopeEntries>();
	#order = 0;

	readonly maxPendingWrites: number;

	constructor(maxPendingWrites = 256) {
		this.maxPendingWrites = maxPendingWrites;
	}

	enqueue(
		spec: MutationSpec,
		replica: ScopeReplica
	): { readonly mutation: PendingMutation; readonly affectedKeys: ReadonlySet<string> } {
		if (this.#entries.size >= this.maxPendingWrites) {
			throw syncError('RateLimited', 'Too many pending writes.');
		}
		if (this.#entries.has(spec.mutationId)) {
			throw syncError('Conflict', 'Mutation already pending.');
		}
		const mutation: PendingMutation = {
			...spec,
			conflictKeys: [...new Set(spec.conflictKeys)],
			state: 'queued',
			attempt: 0,
			createdKeys: new Set(),
			readKeys: new Set(),
			writtenKeys: new Set(),
			patchOps: []
		};
		const entry: Entry = { mutation, order: ++this.#order, writes: new Map(), covered: false };
		executeApply(entry, (key) =>
			replica.overlayRows.has(key) ? replica.overlayRows.get(key) : authoritativeRow(replica, key)
		);
		let scope = this.#scopes.get(mutation.scopeKey);
		if (!scope) {
			scope = { entries: new Set(), dependencies: new Map(), writers: new Map(), conflicts: new Map() };
			this.#scopes.set(mutation.scopeKey, scope);
		}
		this.#entries.set(mutation.mutationId, entry);
		scope.entries.add(entry);
		this.#index(scope, entry, true);
		const affectedKeys = new Set<string>();
		for (const [key, row] of entry.writes) {
			setOverlay(replica, key, row, affectedKeys);
		}
		return { mutation, affectedKeys };
	}

	nextDispatchable(): readonly PendingMutation[] {
		const explicit = new Set<string>();
		const exclusiveScopes = new Set<string>();
		const occupiedScopes = new Set<string>();
		const ready: PendingMutation[] = [];
		const tentative = new Map<string, Set<string>>();
		const lock = (mutation: PendingMutation) => {
			occupiedScopes.add(mutation.scopeKey);
			if (mutation.createdKeys.size) {
				const keys = tentative.get(mutation.scopeKey) ?? new Set<string>();
				for (const key of mutation.createdKeys) {
					keys.add(key);
				}
				tentative.set(mutation.scopeKey, keys);
			}
			if (!mutation.conflictKeys.length) {
				exclusiveScopes.add(mutation.scopeKey);
			}
			for (const key of mutation.conflictKeys) {
				explicit.add(key);
			}
		};
		for (const { mutation } of this.#entries.values()) {
			if (mutation.state === 'in_flight' || mutation.state === 'settled') {
				lock(mutation);
			}
		}
		for (const { mutation } of this.#entries.values()) {
			if (mutation.state !== 'queued') {
				continue;
			}
			if (
				!exclusiveScopes.has(mutation.scopeKey) &&
				(mutation.conflictKeys.length
					? !mutation.conflictKeys.some((key) => explicit.has(key))
					: !occupiedScopes.has(mutation.scopeKey))
			) {
				const creates = tentative.get(mutation.scopeKey);
				let blocked = false;
				if (creates) {
					for (const key of mutation.readKeys) {
						if (creates.has(key)) {
							blocked = true;
							break;
						}
					}
				}
				if (!blocked) {
					ready.push(mutation);
				}
			}
			lock(mutation);
		}
		return ready;
	}

	markInFlight(mutationId: string): number {
		const mutation = this.#entries.get(mutationId)?.mutation;
		if (mutation?.state !== 'queued') {
			throw syncError('Conflict', 'Mutation is not queued.');
		}
		mutation.state = 'in_flight';
		return ++mutation.attempt;
	}

	markRetryAfterReconnect(): void {
		for (const { mutation } of this.#entries.values()) {
			if (mutation.state === 'in_flight' || mutation.state === 'settled') {
				mutation.state = 'queued';
			}
		}
	}

	onReceipt(mutationId: string, receipt: MutationReceipt, replica: ScopeReplica): LedgerChanges {
		const entry = this.#entries.get(mutationId);
		const scope = this.#scopes.get(replica.scopeKey);
		const dirty = new Map<string, number>();
		const cancelled: MutationFailure[] = [];
		if (
			!scope ||
			!entry ||
			entry.mutation.scopeKey !== replica.scopeKey ||
			entry.mutation.attempt === 0 ||
			entry.mutation.state === 'acked_waiting_coverage'
		) {
			return { affectedKeys: new Set(), cancelled };
		}
		const { mutation } = entry;
		if (receipt.ok) {
			mutation.ackAt = receipt.at;
			mutation.ackEpoch = receipt.epoch;
			if (
				!entry.covered &&
				mutation.writtenKeys.size > 0 &&
				receipt.at !== undefined &&
				!this.#hasCoverage(replica, mutation)
			) {
				mutation.state = 'acked_waiting_coverage';
				const overlap = entry.snapshotOverlap;
				if (
					overlap &&
					(receipt.at > overlap.at || (receipt.epoch !== undefined && receipt.epoch !== overlap.epoch))
				) {
					entry.snapshotOverlap = undefined;
					for (const key of mutation.writtenKeys) {
						dirty.set(key, entry.order - 1);
					}
				}
			} else {
				this.#remove(scope, entry, 'settled', dirty);
			}
		} else {
			this.#remove(scope, entry, 'failed', dirty);
			const failed = [entry];
			for (const creator of failed) {
				for (const key of creator.mutation.createdKeys) {
					for (const candidates of [scope.dependencies.get(key), scope.conflicts.get(key)]) {
						for (const dependent of candidates ?? []) {
							const pending = dependent.mutation;
							if (
								dependent.order > creator.order &&
								pending.state === 'queued' &&
								pending.attempt === 0
							) {
								this.#remove(scope, dependent, 'failed', dirty);
								failed.push(dependent);
								cancelled.push({
									mutationId: pending.mutationId,
									error: syncError('Conflict', 'Dependent create failed')
								});
							}
						}
					}
				}
			}
		}
		return this.#rebase(replica, scope, dirty, cancelled);
	}

	reconcileCoverage(
		replica: ScopeReplica,
		changedRows: Iterable<string> = [],
		includedMutations: readonly string[] = [],
		snapshot?: SnapshotPosition
	): LedgerChanges {
		const scope = this.#scopes.get(replica.scopeKey);
		if (!scope) {
			return { affectedKeys: new Set(), cancelled: [] };
		}
		const dirty = new Map<string, number>();
		for (const key of changedRows) {
			dirty.set(key, 0);
		}

		const included = new Set(includedMutations);
		for (const entry of scope.entries) {
			const { mutation } = entry;
			if (entry.covered || mutation.attempt === 0) {
				continue;
			}
			const acked = mutation.state === 'acked_waiting_coverage';
			if (included.has(mutation.mutationId) || (acked && this.#hasCoverage(replica, mutation))) {
				this.#remove(scope, entry, 'settled', dirty, acked);
			} else if (snapshot) {
				this.#markSnapshotOverlap(entry, dirty, snapshot);
			}
		}
		return this.#rebase(replica, scope, dirty, []);
	}

	rebaseRows(replica: ScopeReplica, changedRows: ReadonlySet<string>, snapshot?: SnapshotPosition): LedgerChanges {
		const scope = this.#scopes.get(replica.scopeKey);
		if (!scope) {
			return { affectedKeys: new Set(), cancelled: [] };
		}
		const dirty = new Map<string, number>();
		for (const key of changedRows) {
			dirty.set(key, 0);
		}
		if (snapshot) {
			for (const entry of scope.entries) {
				if (!entry.covered && entry.mutation.attempt > 0) {
					this.#markSnapshotOverlap(entry, dirty, snapshot);
				}
			}
		}
		return this.#rebase(replica, scope, dirty, []);
	}

	purgeScope(scopeKey: string, replica: ScopeReplica): LedgerChanges {
		const scope = this.#scopes.get(scopeKey);
		const cancelled: MutationFailure[] = [];
		for (const entry of scope?.entries ?? []) {
			entry.mutation.state = 'failed';
			this.#entries.delete(entry.mutation.mutationId);
			cancelled.push({
				mutationId: entry.mutation.mutationId,
				error: syncError('Revoked', 'Scope access revoked.')
			});
		}
		this.#scopes.delete(scopeKey);
		const affectedKeys = new Set(replica.overlayRows.keys());
		replica.overlayRows.clear();
		for (const key of affectedKeys) {
			bumpRow(replica, key);
		}
		return { affectedKeys, cancelled };
	}

	#markSnapshotOverlap(entry: Entry, dirty: ReadonlyMap<string, number>, snapshot: SnapshotPosition): void {
		const { mutation } = entry;
		if (
			mutation.state !== 'acked_waiting_coverage' ||
			(mutation.ackAt! <= snapshot.at && (!mutation.ackEpoch || mutation.ackEpoch === snapshot.epoch))
		) {
			for (const key of mutation.writtenKeys) {
				if (dirty.get(key) === 0) {
					entry.snapshotOverlap = snapshot;
					break;
				}
			}
		}
	}

	#hasCoverage(replica: ScopeReplica, mutation: PendingMutation): boolean {
		const { ackAt, ackEpoch } = mutation;
		if (ackAt === undefined) {
			return false;
		}
		// EDGE_CASE: An epoch transition wipes replica rows and sibling window data, so a retired epoch has no pre-write state left to overlay.
		if (ackEpoch !== undefined && replica.pastEpochs.has(ackEpoch)) {
			return true;
		}
		const windows: WindowState[] = [];
		for (const window of replica.windows.values()) {
			if (window.status !== 'revoked') {
				windows.push(window);
			}
		}
		if (!windows.length) {
			return true;
		}
		const affected = windows.filter((window) => window.isValue || intersects(window.ids, mutation.writtenKeys));
		return (affected.length ? affected : windows).every(
			(window) =>
				window.status === 'live' &&
				window.epoch === replica.epoch &&
				(!ackEpoch || ackEpoch === window.epoch) &&
				window.at >= ackAt
		);
	}

	#index(scope: ScopeEntries, entry: Entry, add: boolean): void {
		index(scope.dependencies, entry.mutation.readKeys, entry, add);
		index(scope.writers, entry.mutation.writtenKeys, entry, add);
		index(scope.conflicts, entry.mutation.conflictKeys, entry, add);
	}

	#remove(
		scope: ScopeEntries,
		entry: Entry,
		state: 'failed' | 'settled',
		dirty: Map<string, number>,
		forget = true
	): void {
		if (!entry.covered) {
			this.#index(scope, entry, false);
			for (const key of entry.writes.keys()) {
				dirty.set(key, Math.min(dirty.get(key) ?? Infinity, entry.order));
			}
			entry.covered = true;
			entry.writes.clear();
		}
		entry.mutation.state = state;
		if (forget) {
			this.#entries.delete(entry.mutation.mutationId);
			scope.entries.delete(entry);
			if (!scope.entries.size) {
				this.#scopes.delete(entry.mutation.scopeKey);
			}
		}
	}

	#latest(scope: ScopeEntries, key: string): Entry | undefined {
		let latest: Entry | undefined;
		for (const entry of scope.writers.get(key) ?? []) {
			if (!latest || entry.order > latest.order) {
				latest = entry;
			}
		}
		return latest;
	}

	#refresh(replica: ScopeReplica, scope: ScopeEntries, keys: Iterable<string>): ReadonlySet<string> {
		const affected = new Set<string>();
		for (const key of keys) {
			setOverlay(replica, key, this.#latest(scope, key)?.writes.get(key), affected);
		}
		return affected;
	}

	#rebase(
		replica: ScopeReplica,
		scope: ScopeEntries,
		dirty: Map<string, number>,
		cancelled: MutationFailure[]
	): LedgerChanges {
		const pending: Entry[] = [];
		const scheduled = new Set<Entry>();
		const frontiers = new Map<string, number>();
		const cursors = new Map<string, { remaining: Entry[]; latest?: Entry }>();
		const rebased = new Map<string, Entry>();
		const read = (key: string, before: number) => {
			let cursor = cursors.get(key);
			if (!cursor) {
				cursor = { remaining: [...(scope.writers.get(key) ?? [])].sort((a, b) => b.order - a.order) };
				cursors.set(key, cursor);
			}
			while ((cursor.remaining.at(-1)?.order ?? Infinity) < before) {
				const writer = cursor.remaining.pop()!;
				if (writer.writes.has(key)) {
					cursor.latest = writer;
				}
			}
			const updated = rebased.get(key);
			const latest = updated && updated.order > (cursor.latest?.order ?? 0) ? updated : cursor.latest;
			return latest ? latest.writes.get(key) : authoritativeRow(replica, key);
		};
		const schedule = (key: string, after: number) => {
			if (after >= (frontiers.get(key) ?? Infinity)) {
				return;
			}
			frontiers.set(key, after);
			if (after < (dirty.get(key) ?? Infinity)) {
				dirty.set(key, after);
			}
			for (const dependent of scope.dependencies.get(key) ?? []) {
				if (dependent.order > after && !scheduled.has(dependent)) {
					scheduled.add(dependent);
					pushOrdered(pending, dependent);
				}
			}
		};
		for (const [key, after] of dirty) {
			schedule(key, after);
		}
		while (pending.length) {
			const entry = shiftOrdered(pending);
			const oldKeys = entry.mutation.writtenKeys;
			this.#index(scope, entry, false);
			try {
				executeApply(entry, (key) => read(key, entry.order));
				this.#index(scope, entry, true);
			} catch (cause) {
				entry.writes.clear();
				entry.mutation.writtenKeys = new Set();
				entry.mutation.patchOps = [];
				this.#index(scope, entry, true);
				if (entry.mutation.state === 'queued' && entry.mutation.attempt === 0) {
					this.#remove(scope, entry, 'failed', dirty);
					cancelled.push({
						mutationId: entry.mutation.mutationId,
						error: normalizeSyncError(cause, 'Conflict')
					});
				}
			}
			for (const key of oldKeys) {
				schedule(key, entry.order);
			}
			for (const key of entry.mutation.writtenKeys) {
				rebased.set(key, entry);
				schedule(key, entry.order);
			}
		}
		return { affectedKeys: this.#refresh(replica, scope, dirty.keys()), cancelled };
	}
}
