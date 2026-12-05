import { Schema } from 'effect';
import { describe, expect, it, vi } from 'vite-plus/test';

import { collection, contract, events, lens, value } from '../../src/contract/index.ts';
import { ClientKernel } from '../../src/core/client-kernel.ts';
import { TransportLeader } from '../../src/core/leader.ts';
import type { LockAdapter } from '../../src/core/leader.ts';
import type { MutationSpec } from '../../src/core/ledger.ts';
import type { RowRecord, Snapshot, WindowState } from '../../src/core/replica.ts';
import {
	DEFAULT_MAX_FRAME_BYTES,
	DEFAULT_ROPE_MAX_BYTES,
	encodeWireFrame,
	isJsonObject,
	PROTOCOL_VERSION,
	syncError
} from '../../src/shared/index.ts';
import type { DeltaOp, Port } from '../../src/shared/index.ts';

const params = { board: 'main' };
const paramsSchema = Schema.Struct({ board: Schema.String });
const tasks = collection('tasks', {
	params: paramsSchema,
	item: Schema.Struct({ id: Schema.String, count: Schema.Number, active: Schema.Boolean }),
	key: (row) => row.id
});
const picked = lens('picked', { from: tasks, params: paramsSchema, pick: ['id', 'count'] });
const total = value('total', { params: paramsSchema, item: Schema.Number });
const notices = events('notices', { params: paramsSchema, event: Schema.String });
const definition = contract({ tasks, picked, total, notices });
const scopeKey = 'main-tasks';
const epoch = 'epoch';

function client(hasCache = true) {
	return new ClientKernel(definition, { tabId: 't1', principalKey: 'reader', hasCache });
}

function open(kernel: ClientKernel, query = 'all') {
	return kernel.openWindow({
		feedName: 'tasks',
		params,
		query,
		scopeKey,
		config: { match: (query, row) => query !== 'active' || (isJsonObject(row) && row.active === true) }
	});
}

function task(key: string, count = 0, rev = 1, active = true) {
	return { key, rev, row: { id: key, count, active } };
}

function snapshot(kernel: ClientKernel, window: WindowState, items: readonly RowRecord[], page?: Partial<Snapshot>) {
	expect(kernel.applySnapshot(window.subId, window.gen, { at: 1, epoch, items, ...page })).toBe(true);
}

function delta(
	kernel: ClientKernel,
	window: WindowState,
	throughInclusive: number,
	ops: readonly DeltaOp[],
	includedMutations?: readonly string[]
) {
	kernel.handleFrame({
		t: 'delta',
		subId: window.subId,
		gen: window.gen,
		epoch,
		fromExclusive: window.at,
		throughInclusive,
		ops,
		includedMutations
	});
}

const welcomeFrame = {
	t: 'welcome',
	v: PROTOCOL_VERSION,
	contractVersion: definition.version,
	sessionId: 'session',
	sessionGen: 1,
	term: 1,
	maxFrameBytes: DEFAULT_MAX_FRAME_BYTES,
	defaultCredit: 16,
	heartbeatMs: 1000
} as const;

function welcome(kernel: ClientKernel) {
	kernel.handleFrame(welcomeFrame);
}

function mutation(mutationId: string, keys: readonly string[], applyFn: MutationSpec['applyFn']): MutationSpec {
	return {
		mutationId,
		feedName: 'tasks',
		scopeKey,
		conflictKeys: keys,
		clientNamespace: 'client',
		actionName: 'change',
		params,
		input: null,
		applyFn,
		keyFn: (row) => {
			if (isJsonObject(row) && typeof row.id === 'string') {
				return row.id;
			}
			throw new Error('Missing task id');
		},
		retry: 'safe',
		isValue: false,
		createdAt: 0
	};
}

function increment(kernel: ClientKernel) {
	return kernel.enqueueMutation(
		mutation('increment', ['t1'], (tx) => {
			const row = tx.get('t1');
			if (isJsonObject(row) && typeof row.count === 'number') {
				tx.patch('t1', { count: row.count + 1 });
			}
		})
	);
}

function requests(kernel: ClientKernel) {
	return kernel
		.drainCommands()
		.flatMap((command) =>
			command.type === 'send' && command.frame.t === 'req' && command.frame.op === 'action' ? [command.frame] : []
		);
}

function reject(kernel: ClientKernel, reqId: string) {
	kernel.handleFrame({ t: 'res', ok: false, reqId, error: syncError('Conflict', 'Write rejected').toWire() });
}

describe('client kernel windows', () => {
	it('keeps reset debt through deltas, overlays, sibling snapshots and stale generations', () => {
		const kernel = client();
		const a = open(kernel, 'active');
		const b = open(kernel);
		snapshot(kernel, a, [task('t1')]);
		snapshot(kernel, b, [task('t1')]);
		kernel.drainCommands();
		const readRepairGen = a.repairGen;
		kernel.handleFrame({ t: 'reset', subId: a.subId, gen: a.gen, reason: 'gap' });
		const repairing = () => expect(a).toMatchObject({ debt: true, status: 'repairing', at: 1 });
		repairing();
		expect(kernel.drainCommands()).toEqual([
			{ type: 'needSnapshot', subId: a.subId, gen: a.gen, repairGen: a.repairGen }
		]);
		delta(kernel, a, 2, [{ op: 'upsert', ...task('t1', 9, 2) }]);
		repairing();
		increment(kernel);
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 1 });
		repairing();
		snapshot(kernel, b, [task('t1')], { at: 2 });
		repairing();
		const page = { at: 2, epoch, items: [task('t1')] };
		expect(kernel.applySnapshot(a.subId, a.gen + 1, page)).toBe(false);
		expect(kernel.applySnapshot(a.subId, a.gen, page, readRepairGen)).toBe(false);
		const repairGen = a.repairGen;
		kernel.handleFrame({ t: 'reset', subId: a.subId, gen: a.gen, reason: 'gap' });
		expect(kernel.applySnapshot(a.subId, a.gen, page, repairGen)).toBe(false);
		expect(kernel.applyExtend(a.subId, a.gen, page)).toBe(false);
		repairing();
		expect(kernel.applySnapshot(a.subId, a.gen, page, a.repairGen)).toBe(true);
		expect(a).toMatchObject({ debt: false, status: 'live', at: 2 });
	});

	const orders = [
		['receipt', 'a', 'b'],
		['receipt', 'b', 'a'],
		['a', 'receipt', 'b'],
		['a', 'b', 'receipt'],
		['b', 'receipt', 'a'],
		['b', 'a', 'receipt']
	] as const;

	it.each(orders)('keeps both windows at exactly +1 in arrival order %s → %s → %s', (...order) => {
		const kernel = client();
		const a = open(kernel, 'active');
		const b = open(kernel);
		snapshot(kernel, a, [task('t1')]);
		snapshot(kernel, b, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		expect(request).toMatchObject({ mutationId: pending.mutationId, attempt: 1 });
		const replica = kernel.replica.replicas.get(scopeKey)!;
		const observed: unknown[] = [];
		kernel.subscribeRow(scopeKey, 't1', () => observed.push(kernel.replica.readRow(b.scopeKey, 't1')));
		let covered = false;
		for (const step of order) {
			if (step === 'receipt') {
				kernel.handleFrame({ t: 'res', ok: true, reqId: request!.reqId, data: null, at: 2, epoch });
			} else if (step === 'a') {
				delta(kernel, a, 2, [{ op: 'upsert', ...task('t1', 1, 2) }], [pending.mutationId]);
				covered = true;
			} else {
				snapshot(kernel, b, [task('t1', 1, 2)], { at: 2, includedMutations: [pending.mutationId] });
				covered = true;
			}
			expect(pending.state).toBe(covered ? 'settled' : 'acked_waiting_coverage');
			expect(replica.overlayRows.has('t1')).toBe(!covered);
			for (const window of [a, b]) {
				expect(kernel.replica.readWindowIds(window.subId)).toEqual(['t1']);
				expect(kernel.replica.readRow(window.scopeKey, 't1')).toMatchObject({ count: 1 });
			}
		}
		expect(observed.length).toBeGreaterThan(0);
		expect(observed).toEqual(observed.map(() => task('t1', 1).row));
		expect([a.at, b.at]).toEqual([2, 2]);
	});

	it.each(orders)('settles unnamed snapshots and receipts in order %s → %s → %s', (...order) => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		const receipt = { t: 'res', ok: true, reqId: request!.reqId, data: null, at: 2, epoch } as const;
		for (const step of order) {
			if (step === 'receipt') {
				kernel.handleFrame(receipt);
			} else if (step === 'a') {
				delta(kernel, window, 2, [{ op: 'upsert', ...task('t1', 1, 2) }], [pending.mutationId]);
			} else {
				snapshot(kernel, window, [task('t1', 1, 2)], { at: 2 });
			}
			expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 1 });
		}
		expect(pending.state).toBe('settled');
		expect(kernel.replica.replicas.get(scopeKey)?.overlayRows.has('t1')).toBe(false);
	});

	it('rebases an optimistic increment when its receipt proves an unnamed snapshot was earlier', () => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		snapshot(kernel, window, [task('t1', 7, 2)], { at: 2 });
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 1 });
		kernel.handleFrame({ t: 'res', ok: true, reqId: request!.reqId, data: null, at: 3, epoch });
		expect(pending.state).toBe('acked_waiting_coverage');
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 8 });
		delta(kernel, window, 3, [{ op: 'upsert', ...task('t1', 8, 3) }]);
		expect(pending.state).toBe('settled');
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 8 });
	});

	it('waits for affected windows, not an unrelated window at the receipt cut', () => {
		const kernel = client(false);
		const affected = open(kernel);
		const sibling = open(kernel, 'active');
		const unrelated = open(kernel, 'unrelated');
		for (const window of [affected, sibling]) {
			snapshot(kernel, window, [task('t1')]);
		}
		snapshot(kernel, unrelated, [task('t2')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		kernel.handleFrame({ t: 'res', ok: true, reqId: request!.reqId, data: null, at: 2, epoch });
		delta(kernel, unrelated, 2, []);
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 1 });
		delta(kernel, affected, 2, [{ op: 'upsert', ...task('t1', 1, 2) }]);
		expect(pending.state).toBe('acked_waiting_coverage');
		kernel.closeWindow(sibling.subId);
		expect(pending.state).toBe('settled');
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 1 });
	});

	it('reuses a one-entry write ledger without an open window', () => {
		const kernel = new ClientKernel(definition, { tabId: 't1', maxPendingWrites: 1 });
		welcome(kernel);
		for (const id of ['one', 'two']) {
			const pending = kernel.enqueueMutation(mutation(id, [], (tx) => tx.put(task('t1').row)));
			const [request] = requests(kernel);
			kernel.handleFrame({ t: 'res', ok: true, reqId: request!.reqId, data: null, at: 2, epoch });
			expect(pending.state).toBe('settled');
			expect(kernel.replica.replicas.has(scopeKey)).toBe(false);
		}
	});

	it('uses acknowledged position as coverage without an included mutation ID', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		kernel.handleFrame({ t: 'res', ok: true, reqId: request!.reqId, data: null, at: 3, epoch });
		delta(kernel, window, 2, []);
		expect(pending.state).toBe('acked_waiting_coverage');
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 1 });
		delta(kernel, window, 3, [{ op: 'upsert', ...task('t1', 1, 2) }]);
		expect(pending.state).toBe('settled');
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 1 });
	});

	it('isolates query exits and shrinks a page without moving its bound or requesting a refill', () => {
		const kernel = client();
		const a = open(kernel, 'active');
		const b = open(kernel);
		const bound = [3];
		const rows = [task('t1'), task('t2'), task('t3')];
		snapshot(kernel, a, rows, { bound, next: 'tail' });
		snapshot(kernel, b, [...rows, task('outside')]);
		kernel.drainCommands();
		delta(kernel, a, 2, [{ op: 'upsert', ...task('t1', 0, 2, false) }]);
		expect(a.ids).toEqual(['t2', 't3']);
		expect(b.ids).toEqual(['t1', 't2', 't3', 'outside']);
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ active: false });
		delta(kernel, a, 3, [{ op: 'remove', key: 't2', rev: 2 }]);
		expect(a.ids).toEqual(['t3']);
		expect(b.ids).toEqual(['t1', 't3', 'outside']);
		expect(kernel.replica.readRow(scopeKey, 't2')).toBeUndefined();
		expect(a.bound).toBe(bound);
		expect(a.next).toBe('tail');
		expect(kernel.drainCommands().map(({ type }) => type)).toEqual(['saveCache', 'saveCache']);
	});

	it('stores a value in one slot without using list sorting or pagination', () => {
		const kernel = client();
		const sort = vi.fn(() => [0]);
		const window = kernel.openWindow({ feedName: 'total', params, config: { sort } });
		snapshot(kernel, window, [{ key: 'ignored', rev: 1, row: 7 }]);
		const ids = kernel.replica.readWindowIds(window.subId);
		delta(kernel, window, 2, [{ op: 'upsert', key: 'also ignored', rev: 2, row: 8 }]);
		expect(kernel.replica.readValue(window.scopeKey)).toBe(8);
		expect(kernel.replica.readWindowIds(window.subId)).toBe(ids);
		expect(ids).toEqual([]);
		expect(kernel.replica.replicas.get(window.scopeKey)?.rows.size).toBe(0);
		expect(kernel.manifest()[0]?.window).toBeUndefined();
		expect(sort).not.toHaveBeenCalled();
		delta(kernel, window, 3, [{ op: 'remove', key: 'ignored', rev: 3 }]);
		expect(kernel.replica.readValue(window.scopeKey)).toBeUndefined();
	});

	it('revokes both windows immediately, purging attached refs, overlays and cache', () => {
		const kernel = client();
		const a = open(kernel, 'active');
		const b = open(kernel);
		const attached = { turnHeads: [task('h1')] };
		for (const window of [a, b]) {
			snapshot(kernel, window, [task('t1')], { attached, meta: { total: 1 } });
		}
		welcome(kernel);
		const pending = increment(kernel);
		kernel.drainCommands();
		const replica = kernel.replica.replicas.get(scopeKey)!;
		const head = replica.attached.get('turnHeads')!.get('h1')!;
		expect(head.refs).toBe(2);
		kernel.handleFrame({ t: 'revoked', subId: a.subId, gen: a.gen, scope: scopeKey, reason: 'access removed' });
		for (const window of [a, b]) {
			expect(window).toMatchObject({ ids: [], debt: false, status: 'revoked', meta: undefined });
			expect(window.attachedRefs.size).toBe(0);
			expect(kernel.applySnapshot(window.subId, window.gen, { at: 2, epoch, items: [task('t1')] })).toBe(false);
		}
		expect(head.refs).toBe(0);
		expect(kernel.replica.readAttached(scopeKey, 'turnHeads', 'h1')).toBeUndefined();
		expect(kernel.replica.readRow(scopeKey, 't1')).toBeUndefined();
		expect(replica.overlayRows.size).toBe(0);
		expect(pending.state).toBe('failed');
		expect(kernel.manifest()).toEqual([]);
		const commands = kernel.drainCommands();
		expect(commands).toContainEqual(
			expect.objectContaining({
				type: 'evictCache',
				scopeKey,
				contractVersion: definition.version,
				principalKey: 'reader',
				accessGen: 1
			})
		);
		expect(commands).toContainEqual({
			type: 'mutationFailed',
			mutationId: pending.mutationId,
			error: expect.objectContaining({ _tag: 'Revoked' })
		});
		expect(commands.some(({ type }) => type === 'needSnapshot')).toBe(false);
	});
});

describe('pending writes', () => {
	function rejectedCreate(authoritativeInsert: boolean, loaded = false) {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, loaded ? [task('t1', 7), task('t2')] : [task('t2')]);
		const create = kernel.enqueueMutation(mutation('create', ['t1'], (tx) => tx.put(task('t1').row)));
		const rename = (id: string, key: string, title: string) =>
			kernel.enqueueMutation(mutation(id, [id], (tx) => tx.patch(key, { title })));
		const a = rename('rename-a', 't1', 'A');
		const b = rename('rename-b', 't1', 'B');
		const x = rename('rename-x', 't2', 'X');
		expect(kernel.ledger.nextDispatchable()).toEqual([create, x]);
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ title: 'B' });
		welcome(kernel);
		const dispatched = requests(kernel);
		expect(dispatched.map(({ mutationId }) => mutationId)).toEqual(['create', 'rename-x']);
		if (authoritativeInsert) {
			delta(kernel, window, 2, [{ op: 'upsert', ...task('t1', 42, 2) }]);
		}
		kernel.drainCommands();
		reject(kernel, dispatched[0]!.reqId);
		expect([create.state, a.state, b.state, x.state]).toEqual(['failed', 'failed', 'failed', 'in_flight']);
		expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(
			authoritativeInsert ? task('t1', 42).row : loaded ? task('t1', 7).row : undefined
		);
		expect(kernel.replica.readRow(scopeKey, 't2')).toMatchObject({ title: 'X' });
		const commands = kernel.drainCommands();
		expect(
			commands.flatMap((command) =>
				command.type === 'mutationFailed' ? [[command.mutationId, command.error._tag]] : []
			)
		).toEqual([
			['rename-a', 'Conflict'],
			['rename-b', 'Conflict']
		]);
		expect(commands.some(({ type }) => type === 'send')).toBe(false);
	}

	it('gates successive renames and cancels both when their create fails', () => {
		rejectedCreate(false);
	});

	// EDGE_CASE: Rebasing a pending create currently forgets that it created the key.
	it('cancels dependent renames when an authoritative insert precedes the failed create receipt', () => {
		rejectedCreate(true);
	});

	it('cancels dependents of a failed put that collided with an already loaded row', () => {
		rejectedCreate(false, true);
	});

	it('does not treat a read-then-put update as a tentative create', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		kernel.enqueueMutation(
			mutation('update', ['first'], (tx) => {
				const row = tx.get('t1');
				if (isJsonObject(row)) {
					tx.put({ ...row, count: 8 });
				}
			})
		);
		kernel.enqueueMutation(mutation('independent', ['second'], (tx) => tx.patch('t1', { count: 9 })));
		welcome(kernel);
		expect(requests(kernel).map(({ mutationId }) => mutationId)).toEqual(['update', 'independent']);
	});

	it('rebases only the transitive read-miss chain among 100 pending writes', () => {
		const kernel = client();
		const window = open(kernel);
		const ids = Array.from({ length: 99 }, (_, i) => `row-${i}`);
		snapshot(kernel, window, [task('missing', 5), ...ids.map((key) => task(key))]);
		welcome(kernel);
		kernel.enqueueMutation(mutation('first', ['missing'], (tx) => tx.remove('missing')));
		const [request] = requests(kernel);
		const applies = ids.map((key, i) => {
			const apply = vi.fn<NonNullable<MutationSpec['applyFn']>>((tx) => {
				const previous = i === 0 ? 'missing' : i === 4 ? key : ids[i - 1]!;
				const row = tx.get(previous);
				tx.patch(key, { count: isJsonObject(row) && typeof row.count === 'number' ? row.count + 1 : -1 });
			});
			kernel.enqueueMutation(mutation(key, ['missing'], apply));
			return apply;
		});
		expect(kernel.replica.readRow(scopeKey, 'row-3')).toMatchObject({ count: 2 });
		delta(kernel, window, 2, [{ op: 'upsert', ...task('missing', 10, 2) }]);
		requests(kernel);
		for (const apply of applies) {
			apply.mockClear();
		}
		const unrelated = kernel.replica.readRow(scopeKey, 'row-98');
		reject(kernel, request!.reqId);
		expect(applies.map((apply) => apply.mock.calls.length)).toEqual([1, 1, 1, 1, ...Array<number>(95).fill(0)]);
		expect(kernel.replica.readRow(scopeKey, 'row-0')).toMatchObject({ count: 11 });
		expect(kernel.replica.readRow(scopeKey, 'row-3')).toMatchObject({ count: 14 });
		expect(kernel.replica.readRow(scopeKey, 'row-98')).toBe(unrelated);
	});

	it('projects recorded pick-lens patches without opening the source collection', () => {
		const kernel = client();
		const window = kernel.openWindow({ feedName: picked.name, params });
		snapshot(kernel, window, [{ key: 't1', rev: 1, row: { id: 't1', count: 0 } }]);
		kernel.enqueueMutation(mutation('create', ['t1'], (tx) => tx.put(task('t1').row)));
		const pending = kernel.enqueueMutation(
			mutation('patch', ['t1'], (tx) => tx.patch('t1', { count: 4, active: false }))
		);
		expect(pending.patchOps).toEqual([{ kind: 'patch', key: 't1', fields: { count: 4, active: false } }]);
		expect(kernel.replica.replicas.get(scopeKey)?.windows.size).toBe(0);
		expect(kernel.ledger.projectPickLens(scopeKey, picked.pick ?? [])).toEqual([
			{ kind: 'put', key: 't1', row: { id: 't1', count: 0 } },
			{ kind: 'patch', key: 't1', fields: { count: 4 } }
		]);
	});
});

describe('streaming append', () => {
	const append = (baseOffset: number, chunk: string, rev: number): Extract<DeltaOp, { op: 'append' }> => ({
		op: 'append',
		key: 'r1',
		field: 'text',
		textGen: 1,
		baseOffset,
		chunk,
		rev
	});

	it('notifies only the changed row for 100 chunks, preserving the window IDs', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [{ key: 'r1', row: { text: '' }, rev: 1 }, task('r2')]);
		const ids = kernel.replica.readWindowIds(window.subId);
		const row = vi.fn();
		const other = vi.fn();
		const list = vi.fn();
		const unsubscribe = kernel.subscribeRow(scopeKey, 'r1', row);
		kernel.subscribeRow(scopeKey, 'r2', other);
		kernel.subscribeWindowIds(window.subId, list);
		for (let i = 0; i < 100; i++) {
			delta(kernel, window, i + 2, [append(i, 'x', i + 2)]);
		}
		expect(kernel.replica.readRow(scopeKey, 'r1')).toEqual({ text: 'x'.repeat(100) });
		expect(row).toHaveBeenCalledTimes(100);
		expect(other).not.toHaveBeenCalled();
		expect(list).not.toHaveBeenCalled();
		expect(kernel.replica.readWindowIds(window.subId)).toBe(ids);
		unsubscribe();
		delta(kernel, window, 102, [append(100, '!', 102)]);
		expect(row).toHaveBeenCalledTimes(100);
	});

	it('ignores an out-of-range append and replaces snapshot text at a new generation', () => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [{ key: 'r1', row: { id: 'r1', text: 'old' }, rev: 1 }]);
		delta(kernel, window, 2, [{ ...append(9, '!', 2), key: 'unloaded' }]);
		expect(window).toMatchObject({ at: 2, debt: false });
		delta(kernel, window, 3, [append(0, 'new', 3)]);
		expect(kernel.replica.readRow(scopeKey, 'r1')).toEqual({ id: 'r1', text: 'new' });
		const rope = kernel.replica.replicas.get(scopeKey)?.rows.get('r1')?.ropes?.get('text');
		kernel.enqueueMutation(mutation('patch', [], (tx) => tx.patch('r1', { count: 1 })));
		expect(kernel.replica.replicas.get(scopeKey)?.overlayRows.get('r1')?.ropes?.get('text')).toBe(rope);
		expect(kernel.replica.readRow(scopeKey, 'r1')).toEqual({ id: 'r1', text: 'new', count: 1 });
		expect(kernel.drainCommands()).toEqual([]);
		expect(kernel.exportCacheRecord(window.subId, 'reader')).toBeUndefined();
	});

	it('resumes appended text from a cached generation without changing the baseline', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [{ key: 'r1', row: { text: 'old' }, rev: 1 }]);
		delta(kernel, window, 2, [append(0, 'new', 2)]);
		const record = kernel.exportCacheRecord(window.subId, 'reader')!;
		expect(record.rows.r1?.textGenerations).toEqual({ text: 1 });
		const reloaded = client();
		const resumed = open(reloaded);
		expect(reloaded.hydrateFromCache(resumed.subId, record)).toEqual({ accepted: true });
		delta(reloaded, resumed, 3, [append(3, '!', 3)]);
		expect(reloaded.replica.readRow(scopeKey, 'r1')).toEqual({ text: 'new!' });
	});

	it.each([
		['gap', 2, '!'],
		['overflow', 1, 'x'.repeat(DEFAULT_ROPE_MAX_BYTES)]
	] as const)('opens repair debt on an append %s without advancing the window', (_, offset, chunk) => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [{ key: 'r1', row: { text: 'a' }, rev: 1, textGenerations: { text: 1 } }]);
		kernel.drainCommands();
		delta(kernel, window, 2, [append(offset, chunk, 2)]);
		expect(window).toMatchObject({ status: 'repairing', debt: true, at: 1 });
		expect(kernel.replica.readRow(scopeKey, 'r1')).toEqual({ text: 'a' });
		expect(kernel.drainCommands()).toEqual([
			{ type: 'needSnapshot', subId: window.subId, gen: window.gen, repairGen: window.repairGen }
		]);
	});
});

describe('cached windows', () => {
	it('round-trips two pages with attached rows and stays loading until server confirmation', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')], {
			range: { from: [0], to: [1] },
			bound: [1],
			next: 'page-2',
			meta: { total: 2 },
			attached: { turnHeads: [task('h1')] }
		});
		expect(
			kernel.applyExtend(window.subId, window.gen, {
				at: 1,
				epoch,
				items: [task('t2')],
				range: { from: [1], to: [2] },
				bound: [2],
				next: 'end',
				attached: { turnHeads: [task('h2')] }
			})
		).toBe(true);
		const cached = kernel.exportCacheRecord(window.subId, 'reader')!;
		expect(cached).toBeDefined();
		const reloaded = client();
		const target = open(reloaded);
		expect(reloaded.hydrateFromCache(target.subId, { ...cached, contractVersion: 'stale' })).toEqual({
			accepted: false,
			reason: 'version_mismatch'
		});
		expect(target.ids).toEqual([]);
		expect(reloaded.hydrateFromCache(target.subId, { ...cached, principalKey: 'other' })).toEqual({
			accepted: false,
			reason: 'identity_mismatch'
		});
		expect(reloaded.hydrateFromCache(target.subId, cached)).toEqual({ accepted: true });
		expect(target).toMatchObject({
			ids: ['t1', 't2'],
			at: 1,
			epoch,
			range: { from: [0], to: [2] },
			bound: [2],
			next: 'end',
			meta: { total: 2 },
			status: 'loading'
		});
		expect([...target.attachedRefs.get('turnHeads')!]).toEqual(['h1', 'h2']);
		for (const id of ['h1', 'h2']) {
			expect(reloaded.replica.readAttached(scopeKey, 'turnHeads', id)).toEqual(task(id).row);
		}
		for (const id of ['t1', 't2']) {
			expect(reloaded.replica.readRow(scopeKey, id)).toEqual(task(id).row);
		}
		expect(reloaded.exportCacheRecord(target.subId, 'reader')).toBeUndefined();
		welcome(reloaded);
		reloaded.drainCommands();
		delta(reloaded, target, 2, [{ op: 'upsert', ...task('t2', 7, 2) }]);
		expect(target).toMatchObject({ status: 'loading', authorized: false, at: 2 });
		expect(reloaded.drainCommands()).toEqual([]);
		reloaded.handleFrame({
			t: 'subResult',
			results: [{ subId: target.subId, gen: target.gen, status: 'resumed', at: 1, epoch }]
		});
		expect(target.status).toBe('live');
		expect(reloaded.drainCommands()).toEqual([
			{ type: 'saveCache', subId: target.subId, gen: target.gen, epoch, accessGen: 0 }
		]);
		expect(reloaded.exportCacheRecord(target.subId, 'reader')).toEqual({
			...cached,
			checkpoint: 2,
			rows: { ...cached.rows, t2: { ...cached.rows.t2, row: task('t2', 7, 2).row, rev: 2 } }
		});
	});

	it('extends a newer cut without regressing overlapping rows and notifies a next-only snapshot', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [task('t1', 9, 3)], { next: 'page-2' });
		expect(
			kernel.applyExtend(window.subId, window.gen, {
				at: 2,
				epoch,
				items: [task('t1', 5, 2), task('t2')],
				next: 'page-3'
			})
		).toBe(true);
		expect(window).toMatchObject({ ids: ['t1', 't2'], at: 1, next: 'page-3' });
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 9 });
		delta(kernel, window, 2, [{ op: 'upsert', ...task('t1', 10, 4) }]);
		expect(kernel.replica.readRow(scopeKey, 't1')).toMatchObject({ count: 10 });
		const listener = vi.fn();
		kernel.subscribeWindowIds(window.subId, listener);
		snapshot(kernel, window, [task('t1', 9, 3), task('t2')], { at: 2, next: 'end' });
		expect(listener).toHaveBeenCalledTimes(1);
	});

	it('fences a delayed cache load and save after revocation', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		const save = kernel.drainCommands().find((command) => command.type === 'saveCache')!;
		const record = kernel.exportCacheRecord(window.subId, 'reader', save)!;
		expect(record.accessGen).toBe(0);
		kernel.handleFrame({ t: 'revoked', subId: window.subId, gen: window.gen, scope: scopeKey });
		expect(kernel.exportCacheRecord(window.subId, 'reader', save)).toBeUndefined();
		const reopened = open(kernel);
		expect(kernel.hydrateFromCache(reopened.subId, record)).toEqual({ accepted: false, reason: 'obsolete' });
		snapshot(kernel, reopened, [task('t1', 1, 2)]);
		expect(kernel.exportCacheRecord(reopened.subId, 'reader', save)).toBeUndefined();
		expect(kernel.exportCacheRecord(reopened.subId, 'reader')?.accessGen).toBe(1);
	});

	it('keeps event subscriptions out of the paged replica and revokes their delivery', () => {
		const kernel = client();
		const window = kernel.openWindow({ feedName: notices.name, params });
		expect(kernel.replica.replicas.size).toBe(0);
		expect(kernel.manifest()[0]?.window).toBeUndefined();
		const event = {
			t: 'event',
			subId: window.subId,
			gen: window.gen,
			eventId: 'notice',
			payload: 'hello'
		} as const;
		const listener = vi.fn();
		kernel.subscribeEvents(window.subId, listener);
		kernel.handleFrame({ t: 'subResult', results: [{ ...event, status: 'resumed' }] });
		expect(window.status).toBe('live');
		kernel.handleFrame(event);
		kernel.handleFrame({ t: 'revoked', subId: window.subId, gen: window.gen, scope: window.scopeKey });
		kernel.handleFrame({ ...event, eventId: 'after' });
		expect(window.status).toBe('revoked');
		expect(listener).toHaveBeenCalledExactlyOnceWith('hello', event);
	});

	it('prunes tombstones without re-admitting a cache older than the deletion', () => {
		const kernel = client();
		const window = open(kernel);
		const sibling = open(kernel, 'sibling');
		snapshot(kernel, window, [task('t1')]);
		snapshot(kernel, sibling, [task('t1')]);
		const cached = kernel.exportCacheRecord(window.subId, 'reader')!;
		delta(kernel, sibling, 2, [{ op: 'remove', key: 't1', rev: 2 }]);
		const replica = kernel.replica.replicas.get(scopeKey)!;
		expect(replica.tombstones.has('t1')).toBe(true);
		kernel.closeWindow(window.subId);
		expect(replica.tombstones.has('t1')).toBe(false);
		expect(kernel.hydrateFromCache(open(kernel).subId, cached)).toEqual({ accepted: false, reason: 'obsolete' });
	});

	it('releases shared and unique attached rows on close, then removes the empty scope', () => {
		const kernel = client();
		const a = open(kernel, 'active');
		const b = open(kernel);
		snapshot(kernel, a, [task('t1'), task('unique')], {
			attached: { turnHeads: [task('shared'), task('unique')] }
		});
		snapshot(kernel, b, [task('t1')], { attached: { turnHeads: [task('shared')] } });
		const replica = kernel.replica.replicas.get(scopeKey)!;
		const heads = replica.attached.get('turnHeads')!;
		const shared = heads.get('shared')!;
		const unique = heads.get('unique')!;
		expect([shared.refs, unique.refs]).toEqual([2, 1]);
		kernel.closeWindow(a.subId);
		expect([shared.refs, unique.refs]).toEqual([1, 0]);
		expect(a.attachedRefs.size).toBe(0);
		expect(replica.rows.has('unique')).toBe(false);
		expect(replica.rowRevisions.has('unique')).toBe(false);
		expect(kernel.replica.windowsBySubId.has(a.subId)).toBe(false);
		expect(kernel.replica.readAttached(scopeKey, 'turnHeads', 'shared')).toEqual(task('shared').row);
		expect(kernel.replica.readAttached(scopeKey, 'turnHeads', 'unique')).toBeUndefined();
		kernel.closeWindow(b.subId);
		expect(shared.refs).toBe(0);
		expect(b.attachedRefs.size).toBe(0);
		expect(replica.attached.size).toBe(0);
		expect(kernel.replica.windowsBySubId.size).toBe(0);
		expect(kernel.replica.replicas.size).toBe(0);
		expect(kernel.manifest()).toEqual([]);
	});
});

function transportPair() {
	const listeners = new Map<string, (message: string) => void>();
	const frozen = new Set<string>();
	const port = (tab: string): Port => ({
		send(message) {
			if (!frozen.has(tab)) {
				for (const [other, receive] of listeners) {
					if (other !== tab && !frozen.has(other)) {
						receive(message);
					}
				}
			}
		},
		onMessage(listener) {
			listeners.set(tab, listener);
			return () => listeners.delete(tab);
		},
		dispose: () => listeners.delete(tab)
	});
	let held: Promise<void> | undefined;
	const request = vi.fn<LockAdapter['request']>(async (_, options, acquire) => {
		if (held && options.ifAvailable) {
			await acquire(false);
			return;
		}
		if (!options.steal) {
			while (held && !options.signal?.aborted) {
				if (options.signal) {
					await Promise.race([
						held,
						new Promise((resolve) => options.signal?.addEventListener('abort', resolve, { once: true }))
					]);
				} else {
					await held;
				}
			}
			if (options.signal?.aborted) {
				throw options.signal.reason;
			}
		}
		const current = Promise.resolve().then(() => acquire(true));
		held = current;
		try {
			await current;
		} finally {
			if (held === current) {
				held = undefined;
			}
		}
	});
	const options = {
		channelName: 'tasks-transport',
		locks: { request },
		heartbeatIntervalMs: 10,
		staleLeaderTimeoutMs: 30,
		toastLruSize: 2
	};
	const first = new TransportLeader({ ...options, tabId: 't1', port: port('t1') });
	const second = new TransportLeader({ ...options, tabId: 't2', port: port('t2') });
	return { first, second, request, frozen, inject: (tab: string, message: string) => listeners.get(tab)?.(message) };
}

describe('transport leader', () => {
	it.each(['pagehide', 'freeze'])('hands off the lock cleanly on %s', async (event) => {
		vi.useFakeTimers();
		const page = new EventTarget();
		const document = new EventTarget();
		const otherPage = new EventTarget();
		const otherDocument = new EventTarget();
		const selectTab = (page: EventTarget, document: EventTarget) => {
			vi.stubGlobal('addEventListener', page.addEventListener.bind(page));
			vi.stubGlobal('removeEventListener', page.removeEventListener.bind(page));
			vi.stubGlobal('document', document);
		};
		const { first, second, request } = transportPair();
		try {
			selectTab(page, document);
			first.start();
			await vi.advanceTimersByTimeAsync(0);
			selectTab(otherPage, otherDocument);
			second.start();
			await vi.advanceTimersByTimeAsync(0);
			expect([first.role, second.role, second.term]).toEqual(['leader', 'follower', first.term]);
			const term = first.term;
			(event === 'pagehide' ? page : document).dispatchEvent(new Event(event));
			await vi.advanceTimersByTimeAsync(0);
			expect([first.role, second.role, second.term]).toEqual(['follower', 'leader', term + 1]);
			expect(request.mock.calls.map(([, options]) => options)).toEqual([
				{ ifAvailable: true },
				{ ifAvailable: true },
				{ signal: expect.any(AbortSignal) }
			]);
		} finally {
			second.dispose();
			selectTab(page, document);
			first.dispose();
			vi.unstubAllGlobals();
			vi.useRealTimers();
		}
	});

	it('steals a frozen leader lock after timeout and ignores delayed old-term traffic', async () => {
		vi.useFakeTimers();
		const { first, second, frozen, request, inject } = transportPair();
		try {
			first.start();
			await vi.advanceTimersByTimeAsync(0);
			second.start();
			await vi.advanceTimersByTimeAsync(0);
			const oldTerm = first.term;
			expect(second.term).toBe(oldTerm);
			frozen.add('t1');
			await vi.advanceTimersByTimeAsync(29);
			expect(second.role).toBe('follower');
			await vi.advanceTimersByTimeAsync(1);
			expect(second.role).toBe('leader');
			expect(second.term).toBe(oldTerm + 1);
			expect(request).toHaveBeenLastCalledWith('tasks-transport', { steal: true }, expect.any(Function));
			const line = vi.fn();
			second.onLine(line);
			inject('t2', `C\t${JSON.stringify({ type: 'become_leader', tab: 't1', term: oldTerm })}`);
			inject('t2', `L\t${oldTerm}\tt2.1@1\t{}`);
			expect(line).not.toHaveBeenCalled();
			expect(second.role).toBe('leader');
			expect(second.term).toBe(oldTerm + 1);
		} finally {
			second.dispose();
			first.dispose();
			vi.useRealTimers();
		}
	});

	it('aborts a queued handoff before stealing a frozen leader lock', async () => {
		vi.useFakeTimers();
		const { first, second, frozen, request, inject } = transportPair();
		try {
			first.start();
			await vi.advanceTimersByTimeAsync(0);
			second.start();
			await vi.advanceTimersByTimeAsync(0);
			frozen.add('t1');
			inject('t2', `C\t${JSON.stringify({ type: 'abdicate', tab: 't1', term: first.term })}`);
			const signal = request.mock.lastCall?.[1].signal;
			expect(signal?.aborted).toBe(false);
			expect(second.role).toBe('electing');
			await vi.advanceTimersByTimeAsync(30);
			expect(signal?.aborted).toBe(true);
			expect(request).toHaveBeenLastCalledWith('tasks-transport', { steal: true }, expect.any(Function));
			expect(second.role).toBe('leader');
		} finally {
			second.dispose();
			first.dispose();
			vi.useRealTimers();
		}
	});

	it('broadcasts welcome, relays intact subscription results and routes receipts to their owner', async () => {
		vi.useFakeTimers();
		const { first, second } = transportPair();
		try {
			first.start();
			await vi.advanceTimersByTimeAsync(0);
			second.start();
			await vi.advanceTimersByTimeAsync(0);
			const a = vi.fn();
			const b = vi.fn();
			const outbound = vi.fn();
			first.onLine(a);
			second.onLine(b);
			first.onSend(outbound);
			const rawRelay = vi.fn();
			const unsubRaw = first.onSendLine(rawRelay);
			second.send({ t: 'ack', items: [{ subId: 't2.1', gen: 1, seq: 17 }] });
			expect(rawRelay).toHaveBeenCalledExactlyOnceWith(
				encodeWireFrame({ t: 'ack', items: [{ subId: 't2.1', gen: 1, seq: 17 }] })
			);
			unsubRaw();
			outbound.mockClear();
			const greeting = encodeWireFrame({ ...welcomeFrame, term: first.term });
			first.routeServerLine(greeting);
			expect(a.mock.calls).toEqual([[greeting]]);
			expect(b.mock.calls).toEqual([[greeting]]);
			const denied = { subId: 't1.1', gen: 1, status: 'denied' } as const;
			const resumed = { subId: 't2.1', gen: 1, status: 'resumed' } as const;
			const result = encodeWireFrame({ t: 'subResult', results: [denied, resumed] });
			first.routeServerLine(result);
			expect(a).toHaveBeenLastCalledWith(result);
			expect(b).toHaveBeenLastCalledWith(result);
			const receipt = encodeWireFrame({ t: 'res', reqId: 't2.r1', ok: true, data: null });
			first.routeServerLine(receipt);
			expect(a).toHaveBeenCalledTimes(2);
			expect(b).toHaveBeenLastCalledWith(receipt);
			first.routeServerLine(encodeWireFrame({ t: 'ping', ts: 3 }));
			expect(outbound).toHaveBeenCalledExactlyOnceWith({ t: 'pong', ts: 3 });
		} finally {
			second.dispose();
			first.dispose();
			vi.useRealTimers();
		}
	});

	it('routes coalesced lines without parsing the body and presents a bounded event history on the focused tab', async () => {
		vi.useFakeTimers();
		const { first, second } = transportPair();
		try {
			first.start();
			await vi.advanceTimersByTimeAsync(0);
			second.start();
			await vi.advanceTimersByTimeAsync(0);
			const a = vi.fn();
			const b = vi.fn();
			first.onLine(a);
			second.onLine(b);
			const body = JSON.stringify({ epoch, fromExclusive: 1, throughInclusive: 2, ops: [] });
			const parse = vi.spyOn(JSON, 'parse');
			const parseCalls = (() => {
				try {
					first.routeServerLine(`t1.1@1,t2.1@1\t${body}`);
					return parse.mock.calls.length;
				} finally {
					parse.mockRestore();
				}
			})();
			expect(parseCalls).toBe(0);
			expect(a.mock.calls).toEqual([[`t1.1@1\t${body}`]]);
			expect(b.mock.calls).toEqual([[`t2.1@1\t${body}`]]);
			first.notifyFocus(10);
			second.notifyFocus(20);
			const presented: string[] = [];
			for (const [leader, subId] of [
				[first, 't1.1'],
				[second, 't2.1']
			] as const) {
				const kernel = new ClientKernel(definition, { tabId: leader.options.tabId, presenter: leader });
				const window = kernel.openWindow({ feedName: notices.name, params, tabs: 'one' });
				expect(window.subId).toBe(subId);
				leader.onLine((line) => kernel.handleLine(line));
				kernel.subscribeEvents(subId, (_, event) => presented.push(`${leader.options.tabId}:${event.eventId}`));
			}
			for (const eventId of ['one', 'two', 'one', 'three', 'one', 'two']) {
				for (const subId of ['t1.1', 't2.1']) {
					first.routeServerLine(encodeWireFrame({ t: 'event', subId, gen: 1, eventId, payload: eventId }), {
						tabs: [subId.slice(0, 2)],
						eventId,
						eventEligibleTabs: ['t1', 't2']
					});
				}
			}
			expect(presented).toEqual(['t2:one', 't2:two', 't2:three', 't2:two']);
			const closed = vi.fn();
			first.onTabClose(closed);
			second.dispose();
			expect(closed).toHaveBeenCalledExactlyOnceWith('t2');
			first.routeServerLine(
				encodeWireFrame({ t: 'event', subId: 't1.1', gen: 1, eventId: 'four', payload: 'four' }),
				{
					tabs: ['t1'],
					eventId: 'four',
					eventEligibleTabs: ['t1', 't2']
				}
			);
			expect(presented.at(-1)).toBe('t1:four');
		} finally {
			second.dispose();
			first.dispose();
			vi.useRealTimers();
		}
	});
});

describe('replay and repair', () => {
	it('retires an old epoch across sibling windows and repairs only from the new epoch', () => {
		const kernel = client();
		const a = open(kernel, 'active');
		const b = open(kernel);
		const row = task('old');
		snapshot(kernel, a, [row], { attached: { turnHeads: [task('head')] } });
		snapshot(kernel, b, [row], { meta: { total: 1 } });
		kernel.drainCommands();
		snapshot(kernel, a, [task('new')], { epoch: 'new-epoch', at: 0 });
		expect(b).toMatchObject({ status: 'repairing', debt: true, ids: [], meta: undefined });
		expect(kernel.replica.readRow(scopeKey, 'old')).toBeUndefined();
		expect(kernel.replica.readAttached(scopeKey, 'turnHeads', 'head')).toBeUndefined();
		expect(kernel.drainCommands()).toEqual([
			expect.objectContaining({ type: 'evictCache', scopeKey, retiredEpoch: epoch, accessGen: 1 }),
			{ type: 'needSnapshot', subId: b.subId, gen: b.gen, repairGen: b.repairGen },
			{ type: 'saveCache', subId: a.subId, gen: a.gen, epoch: 'new-epoch', accessGen: 1 }
		]);
		expect(kernel.applySnapshot(b.subId, b.gen, { epoch, at: 2, items: [row] })).toBe(false);
		snapshot(kernel, b, [task('new')], { epoch: 'new-epoch', at: 0 });
		expect(b).toMatchObject({ status: 'live', debt: false, ids: ['new'] });
	});

	it('sorts bounded IDs, batches coalesced notifications and ignores duplicates', () => {
		const kernel = client();
		const sort = (row: unknown) => [isJsonObject(row) && typeof row.count === 'number' ? row.count : 0];
		const a = kernel.openWindow({ feedName: 'tasks', params, scopeKey, config: { sort } });
		const b = kernel.openWindow({ feedName: 'tasks', params, scopeKey, query: 'all', config: { sort } });
		for (const window of [a, b]) {
			snapshot(kernel, window, [task('t1', 1)], { range: { to: [4] } });
		}
		const row = vi.fn();
		const attached = vi.fn();
		kernel.subscribeRow(scopeKey, 't2', row);
		const unsubscribe = kernel.subscribeAttached(scopeKey, 'turnHeads', 'head', attached);
		const targets = [a, b].map(({ subId, gen }) => `${subId}@${gen}`);
		const line = `${[...targets, targets[0]].join(',')}\t${JSON.stringify({
			epoch,
			fromExclusive: 1,
			throughInclusive: 2,
			ops: [
				{ op: 'upsert', ...task('t2') },
				{ op: 'upsert', ...task('outside', 9) },
				{ op: 'attachUpsert', kind: 'turnHeads', ...task('head') }
			]
		})}`;
		kernel.handleLine(line);
		kernel.handleLine(line);
		expect([a.ids, b.ids]).toEqual([
			['t2', 't1'],
			['t2', 't1']
		]);
		expect(row).toHaveBeenCalledTimes(1);
		expect(attached).toHaveBeenCalledTimes(1);
		delta(kernel, a, 3, [{ op: 'attachRemove', kind: 'turnHeads', key: 'head', rev: 1 }]);
		expect(attached).toHaveBeenCalledTimes(1);
		unsubscribe();
		delta(kernel, b, 3, [{ op: 'attachRemove', kind: 'turnHeads', key: 'head', rev: 1 }]);
		expect(attached).toHaveBeenCalledTimes(1);
		expect(kernel.replica.readAttached(scopeKey, 'turnHeads', 'head')).toBeUndefined();
	});

	it('resends one pending write after reconnect and requests repair for a replay gap', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [first] = requests(kernel);
		kernel.disconnected();
		expect(pending.state).toBe('queued');
		welcome(kernel);
		const [retry] = requests(kernel);
		expect(retry).toMatchObject({ mutationId: first?.mutationId, attempt: 2 });
		expect(retry?.reqId).not.toBe(first?.reqId);
		reject(kernel, first!.reqId);
		expect(pending.state).toBe('in_flight');
		kernel.handleFrame({
			t: 'delta',
			subId: window.subId,
			gen: window.gen,
			epoch,
			fromExclusive: 2,
			throughInclusive: 3,
			ops: []
		});
		expect(window).toMatchObject({ at: 1, status: 'repairing', debt: true });
		expect(kernel.drainCommands()).toEqual([
			{ type: 'needSnapshot', subId: window.subId, gen: window.gen, repairGen: window.repairGen }
		]);
	});
});
