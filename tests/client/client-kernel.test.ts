import { Schema } from 'effect';
import { describe, expect, expectTypeOf, it, vi } from 'vite-plus/test';

import {
	connect,
	httpSseTransport,
	memoryCacheAdapter,
	transactionalCacheAdapter,
	wsTransport
} from '../../src/client/core.ts';
import type {
	CacheEntry,
	CacheTransaction,
	CacheTransactionMode,
	CacheWork,
	LockAdapter
} from '../../src/client/core.ts';
import { effectClientCodecAdapter } from '../../src/client/effect.ts';
import { collection, contract, events, value } from '../../src/contract/index.ts';
import { ClientKernel } from '../../src/core/client-kernel.ts';
import { TransportLeader } from '../../src/core/leader.ts';
import type { MutationSpec } from '../../src/core/ledger.ts';
import { VALUE_KEY } from '../../src/core/replica.ts';
import type { RowRecord, Snapshot, WindowState } from '../../src/core/replica.ts';
import {
	DEFAULT_MAX_FRAME_BYTES,
	DEFAULT_ROPE_MAX_BYTES,
	encodeWireFrame,
	isJsonObject,
	PROTOCOL_VERSION,
	stableJson,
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
const total = value('total', { params: paramsSchema, item: Schema.Number });
const notices = events('notices', { params: paramsSchema, event: Schema.String });
const definition = contract({ tasks, total, notices });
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

function registerRepair(window: WindowState) {
	return {
		type: 'needSnapshot' as const,
		subId: window.subId,
		gen: window.gen,
		repairGen: window.repairGen
	};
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

function required<T>(fixture: T | undefined): T {
	if (fixture === undefined) {
		throw new Error('Missing test fixture');
	}
	return fixture;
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
		const repairing = () => expect(a).toMatchObject({ status: 'repairing', at: 1 });
		repairing();
		expect(kernel.drainCommands()).toEqual([registerRepair(a)]);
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
		expect(a).toMatchObject({ status: 'live', at: 2 });
	});

	it('retires repair retry budget on confirmed cuts while keeping consecutive unconfirmed repairs bounded', () => {
		const kernel = client();
		welcome(kernel);
		const window = open(kernel);
		kernel.registerWindow(window.subId);
		kernel.drainCommands();

		for (let cycle = 1; cycle <= 4; cycle++) {
			if (cycle > 1) {
				// EDGE_CASE: a manual refresh falls back to gen++ registration (not cutOffered); the server then offers the cut.
				expect(
					kernel.applySnapshot(window.subId, window.gen, { at: cycle, epoch, items: [task('t1', cycle)] })
				).toBe(true);
				expect(
					kernel
						.drainCommands()
						.some((c) => c.type === 'send' && c.frame.t === 'sub' && c.frame.add?.[0]?.gen === window.gen)
				).toBe(true);
			}
			kernel.handleFrame({
				t: 'subResult',
				results: [{ subId: window.subId, gen: window.gen, status: 'snapshot_required', epoch, at: cycle }]
			});
			const repairCmd = kernel.drainCommands().find((c) => c.type === 'needSnapshot');
			expect(repairCmd).toBeDefined();
			expect(
				kernel.applySnapshot(
					window.subId,
					window.gen,
					{ at: cycle, epoch, items: [task('t1', cycle)] },
					window.repairGen,
					true
				)
			).toBe(true);
			const ackCmd = kernel.drainCommands().find((c) => c.type === 'send' && c.frame.t === 'ack');
			expect(ackCmd).toBeDefined();
			expect(window).toMatchObject({ status: 'live', error: undefined });
		}

		// EDGE_CASE: refreshes sent before registration confirms do not consume the repair retry budget.
		for (let refresh = 1; refresh <= 2; refresh++) {
			expect(
				kernel.applySnapshot(
					window.subId,
					window.gen,
					{ at: 4, epoch, items: [task('t1', 4)] },
					undefined,
					false,
					false
				)
			).toBe(true);
			expect(
				kernel
					.drainCommands()
					.some((c) => c.type === 'send' && c.frame.t === 'sub' && c.frame.add?.[0]?.gen === window.gen)
			).toBe(true);
		}
		kernel.handleFrame({
			t: 'subResult',
			results: [{ subId: window.subId, gen: window.gen, status: 'snapshot_required', epoch, at: 4 }]
		});
		const afterRefreshCommands = kernel.drainCommands();
		expect(afterRefreshCommands.some((c) => c.type === 'needSnapshot')).toBe(true);
		expect(window.error).toBeUndefined();
		expect(
			kernel.applySnapshot(
				window.subId,
				window.gen,
				{ at: 4, epoch, items: [task('t1', 4)] },
				window.repairGen,
				true,
				true
			)
		).toBe(true);
		expect(kernel.drainCommands().some((c) => c.type === 'send' && c.frame.t === 'ack')).toBe(true);
		expect(window).toMatchObject({ status: 'live', error: undefined });

		// EDGE_CASE: with no reconnect in between, these attempts share one lifecycle budget.
		kernel.handleFrame({
			t: 'subResult',
			results: [{ subId: window.subId, gen: window.gen, status: 'snapshot_required', epoch, at: 5 }]
		});
		kernel.drainCommands();
		for (let attempt = 1; attempt <= 2; attempt++) {
			expect(
				kernel.applySnapshot(
					window.subId,
					window.gen,
					{ at: 5, epoch, items: [task('t1', 5)] },
					window.repairGen,
					false,
					true
				)
			).toBe(true);
			kernel.drainCommands();
			kernel.handleFrame({
				t: 'subResult',
				results: [{ subId: window.subId, gen: window.gen, status: 'snapshot_required', epoch, at: 5 }]
			});
			const commands = kernel.drainCommands();
			if (attempt < 2) {
				expect(commands.some((c) => c.type === 'needSnapshot')).toBe(true);
			} else {
				expect(commands).toContainEqual({
					type: 'error',
					error: expect.objectContaining({ _tag: 'Unavailable' })
				});
				expect(window.error?._tag).toBe('Unavailable');
			}
		}
	});

	it('clears released repair adoption state once subResult resumes the window', () => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		kernel.holdRepair(window.subId);
		expect(kernel.isHeld(window.subId)).toBe(true);
		kernel.releaseRepair(window.subId);
		expect(kernel.isHeld(window.subId)).toBe(false);
		// EDGE_CASE: an offline snapshot restores status='live' at the released gen before the first welcome/subResult.
		snapshot(kernel, window, [task('t1', 2, 2)], { at: 2 });
		welcome(kernel);
		kernel.drainCommands();
		kernel.handleFrame({
			t: 'subResult',
			results: [{ subId: window.subId, gen: window.gen, status: 'resumed', epoch, at: 2 }]
		});
		expect(window.status).toBe('live');
		kernel.drainCommands();
		kernel.handleFrame({
			t: 'subResult',
			results: [{ subId: window.subId, gen: window.gen, status: 'snapshot_required', epoch, at: 3 }]
		});
		const cmd = kernel.drainCommands().find((c) => c.type === 'needSnapshot');
		expect(cmd).toEqual({
			type: 'needSnapshot',
			subId: window.subId,
			gen: window.gen,
			repairGen: window.repairGen
		});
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
		const replica = required(kernel.replica.replicas.get(scopeKey));
		const observed: unknown[] = [];
		kernel.subscribeRow(scopeKey, 't1', () => observed.push(kernel.replica.readRow(b.scopeKey, 't1')));
		let covered = false;
		for (const step of order) {
			if (step === 'receipt') {
				kernel.handleFrame({ t: 'res', ok: true, reqId: required(request).reqId, data: null, at: 2, epoch });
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

	it.each([
		['receipt', 'snapshot'],
		['snapshot', 'receipt']
	] as const)('settles an unnamed snapshot only after both inputs: %s → %s', (first, second) => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		const receipt = { t: 'res', ok: true, reqId: required(request).reqId, data: null, at: 2, epoch } as const;
		const apply = (step: 'receipt' | 'snapshot') => {
			if (step === 'receipt') {
				kernel.handleFrame(receipt);
			} else {
				snapshot(kernel, window, [task('t1', 1, 2)], { at: 2 });
			}
			expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 1).row);
		};
		apply(first);
		expect(pending.state).not.toBe('settled');
		apply(second);
		expect(pending.state).toBe('settled');
		expect(kernel.replica.replicas.get(scopeKey)?.overlayRows.has('t1')).toBe(false);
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
		kernel.handleFrame({ t: 'res', ok: true, reqId: required(request).reqId, data: null, at: 2, epoch });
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
			kernel.handleFrame({ t: 'res', ok: true, reqId: required(request).reqId, data: null, at: 2, epoch });
			expect(pending.state).toBe('settled');
			expect(kernel.replica.replicas.has(scopeKey)).toBe(false);
		}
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

	it('uses one unpaged value slot and fences stale sibling values after an empty snapshot', () => {
		const kernel = client();
		const sort = vi.fn(() => [0]);
		const a = kernel.openWindow({ feedName: total.name, params, query: 'a', config: { sort } });
		const b = kernel.openWindow({ feedName: total.name, params, query: 'b' });
		expect(b.scopeKey).toBe(a.scopeKey);
		const row = { key: 'ignored', rev: 1, row: 7 };
		for (const window of [a, b]) {
			snapshot(kernel, window, [row]);
		}
		const read = () => kernel.replica.readValue(a.scopeKey);
		const ids = kernel.replica.readWindowIds(a.subId);
		delta(kernel, a, 2, [{ op: 'upsert', key: 'also ignored', rev: 2, row: 8 }]);
		expect(read()).toBe(8);
		expect(kernel.replica.readWindowIds(a.subId)).toBe(ids);
		expect(ids).toEqual([]);
		expect(kernel.replica.replicas.get(a.scopeKey)?.rows.size).toBe(0);
		expect(kernel.manifest().map((entry) => entry.window)).toEqual([undefined, undefined]);
		expect(sort).not.toHaveBeenCalled();
		delta(kernel, a, 3, [{ op: 'remove', key: 'ignored', rev: 3 }]);
		expect(read()).toBeUndefined();

		delta(kernel, a, 4, [{ op: 'upsert', ...row, rev: 4, row: 9 }]);
		expect(read()).toBe(9);
		const observed: unknown[] = [];
		kernel.subscribeRow(a.scopeKey, VALUE_KEY, () => observed.push(read()));
		snapshot(kernel, a, [], { at: 5 });
		expect(read()).toBeUndefined();
		delta(kernel, b, 2, [{ op: 'upsert', ...row, rev: 2, row: 8 }]);
		expect(read()).toBeUndefined();
		snapshot(kernel, b, [{ ...row, rev: 3, row: 9 }], { at: 3 });
		expect(read()).toBeUndefined();
		expect(observed).toEqual([undefined]);
		delta(kernel, b, 6, [{ op: 'upsert', ...row, rev: 6, row: 10 }]);
		expect(observed).toEqual([undefined, 10]);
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
		const replica = required(kernel.replica.replicas.get(scopeKey));
		const head = required(replica.attached.get('turnHeads')?.get('h1'));
		expect(head.refs).toBe(2);
		kernel.handleFrame({ t: 'revoked', subId: a.subId, gen: a.gen, scope: scopeKey, reason: 'access removed' });
		for (const window of [a, b]) {
			expect(window).toMatchObject({ ids: [], status: 'revoked', meta: undefined });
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
	it.each([
		{ scenario: 'absent row', authoritativeInsert: false, loaded: false },
		{ scenario: 'later authoritative insert', authoritativeInsert: true, loaded: false },
		{ scenario: 'initially loaded row', authoritativeInsert: false, loaded: true }
	])('gates and cancels dependent renames after a failed put: $scenario', ({ authoritativeInsert, loaded }) => {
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
		const [request] = dispatched;
		if (!request) {
			throw new Error('Expected create request');
		}
		reject(kernel, request.reqId);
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
	});

	it('drops a queued overlay if reapplying it after rollback throws', () => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [task('t1'), task('t2'), task('t3')]);
		welcome(kernel);
		const first = increment(kernel);
		const [request] = requests(kernel);
		if (!request) {
			throw new Error('Expected increment request');
		}
		const dependent = kernel.enqueueMutation(
			mutation('dependent', ['t1'], (tx) => {
				const row = tx.get('t1');
				if (!isJsonObject(row) || row.count !== 1) {
					throw new Error('Increment required');
				}
				tx.patch('t2', { count: 2 });
			})
		);
		const independent = kernel.enqueueMutation(
			mutation('independent', ['t3'], (tx) => tx.patch('t3', { count: 3 }))
		);
		expect(requests(kernel).map(({ mutationId }) => mutationId)).toEqual(['independent']);
		expect(dependent.state).toBe('queued');
		const read = (key: string) => kernel.replica.readRow(scopeKey, key);
		expect(read('t2')).toEqual(task('t2', 2).row);
		const unaffected = read('t3');
		reject(kernel, request.reqId);
		expect([first.state, dependent.state, independent.state]).toEqual(['failed', 'failed', 'in_flight']);
		expect(read('t2')).toEqual(task('t2').row);
		expect(read('t3')).toBe(unaffected);
		expect(read('t3')).toEqual(task('t3', 3).row);
		expect(kernel.drainCommands()).toContainEqual({
			type: 'mutationFailed',
			mutationId: dependent.mutationId,
			error: expect.objectContaining({ message: 'Increment required' })
		});
	});

	it.each(['patch', 'put', 'remove'] as const)(
		'rebases an ambiguous %s only once its receipt establishes order',
		(op) => {
			const kernel = client(false);
			const window = open(kernel);
			snapshot(kernel, window, [task('t1')]);
			welcome(kernel);
			const apply = vi.fn<NonNullable<MutationSpec['applyFn']>>((tx) => {
				const row = tx.get('t1');
				if (!isJsonObject(row) || typeof row.count !== 'number') {
					return;
				}
				if (op === 'patch') {
					tx.patch('t1', { count: row.count + 1 });
				} else if (op === 'put') {
					tx.put(task('t1', row.count + 1).row);
				} else if (row.count === 0) {
					tx.remove('t1');
				}
			});
			const pending = kernel.enqueueMutation(mutation(op, ['t1'], apply));
			const [request] = requests(kernel);
			if (!request) {
				throw new Error('Expected action request');
			}
			const read = () => kernel.replica.readRow(scopeKey, 't1');
			const optimistic = op === 'remove' ? undefined : task('t1', 1).row;
			expect(read()).toEqual(optimistic);
			snapshot(kernel, window, [task('t1', 7, 2)], { at: 2 });
			expect(read()).toEqual(optimistic);
			expect(apply).toHaveBeenCalledTimes(1);
			kernel.handleFrame({ t: 'res', ok: true, reqId: request.reqId, data: null, at: 4, epoch });
			expect(apply).toHaveBeenCalledTimes(2);
			const rebased = task('t1', op === 'remove' ? 7 : 8).row;
			expect(read()).toEqual(rebased);
			delta(kernel, window, 3, []);
			expect(pending.state).toBe('acked_waiting_coverage');
			expect(read()).toEqual(rebased);
			const authoritative = task('t1', op === 'patch' ? 8 : 9, 4);
			delta(kernel, window, 4, [{ op: 'upsert', ...authoritative }]);
			expect(pending.state).toBe('settled');
			expect(read()).toEqual(authoritative.row);
			expect(kernel.replica.replicas.get(scopeKey)?.overlayRows.size).toBe(0);
		}
	);

	it('rejects a write once every window of its scope is revoked', () => {
		const kernel = client();
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		kernel.handleFrame({ t: 'revoked', subId: window.subId, gen: window.gen, scope: scopeKey });
		expect(() => increment(kernel)).toThrow(expect.objectContaining({ _tag: 'Revoked' }));
		expect(kernel.ledger.nextDispatchable()).toEqual([]);
		expect(requests(kernel)).toEqual([]);
		expect(kernel.replica.replicas.get(scopeKey)?.overlayRows.size).toBe(0);
	});

	it('reapplies a write made before its cached rows arrive', () => {
		const kernel = client();
		increment(kernel);
		const window = open(kernel);
		expect(kernel.hydrateFromCache(window.subId, cacheRecord())).toEqual({ accepted: true });
		expect(window.status).toBe('loading');
		expect(kernel.replica.readWindowIds(window.subId)).toEqual(['t1']);
		expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 1).row);
	});

	it('replays the recorded effect of an acked write over a snapshot while a sibling window lags', () => {
		const kernel = client(false);
		const fresh = open(kernel);
		const lagging = open(kernel, 'lagging');
		snapshot(kernel, fresh, [task('t1')]);
		snapshot(kernel, lagging, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		kernel.handleFrame({ t: 'res', ok: true, reqId: required(request).reqId, data: null, at: 2, epoch });
		snapshot(kernel, fresh, [task('t1', 1, 2)], { at: 2 });
		expect(pending.state).toBe('acked_waiting_coverage');
		expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 1).row);
		delta(kernel, lagging, 2, [{ op: 'upsert', ...task('t1', 1, 2) }]);
		expect(pending.state).toBe('settled');
		expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 1).row);
	});

	it('reapplies an acked action over a snapshot from an epoch other than its receipt', () => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		const { reqId } = required(request);
		kernel.handleFrame({ t: 'res', ok: true, reqId, data: null, at: 2, epoch: 'next-epoch' });
		snapshot(kernel, window, [task('t1', 5, 2)], { at: 3 });
		expect(pending.state).toBe('acked_waiting_coverage');
		expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 6).row);
	});

	it.each(['receipt-first', 'snapshot-first', 'reset-before-receipt'] as const)(
		'settles a retired-epoch write without double-applying while a sibling window repairs (%s)',
		(order) => {
			const kernel = client(false);
			const a = open(kernel);
			const b = open(kernel, 'lagging');
			snapshot(kernel, a, [task('t1')]);
			snapshot(kernel, b, [task('t1')]);
			welcome(kernel);
			const pending = increment(kernel);
			const [request] = requests(kernel);
			const receipt = { t: 'res', ok: true, reqId: required(request).reqId, data: null, at: 2, epoch } as const;
			const expectedCount = order === 'receipt-first' ? 10 : 1;
			if (order === 'receipt-first') {
				kernel.handleFrame(receipt);
			}
			snapshot(kernel, a, [task('t1', expectedCount, 5)], { epoch: 'restarted', at: 0 });
			if (order === 'reset-before-receipt') {
				kernel.handleFrame({ t: 'reset', subId: a.subId, gen: a.gen, reason: 'gap' });
			}
			if (order !== 'receipt-first') {
				expect(pending.state).toBe('in_flight');
				expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 1).row);
				kernel.handleFrame(receipt);
			}
			expect(pending.state).toBe('settled');
			expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', expectedCount).row);
			expect(b).toMatchObject({ status: 'repairing', dataState: 'none', ids: [] });
			snapshot(kernel, b, [task('t1', expectedCount, 5)], { epoch: 'restarted', at: 0 });
			expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', expectedCount).row);
		}
	);

	it.each(['receipt-first', 'snapshot-first'] as const)(
		'settles a retired-epoch value write across sibling windows without double-applying (%s)',
		(order) => {
			const kernel = client(false);
			const a = kernel.openWindow({ feedName: total.name, params, query: 'a' });
			const b = kernel.openWindow({ feedName: total.name, params, query: 'b' });
			const valueRow = (value: number, rev: number) => ({ key: VALUE_KEY, rev, row: value });
			snapshot(kernel, a, [valueRow(0, 1)]);
			snapshot(kernel, b, [valueRow(0, 1)]);
			welcome(kernel);
			const pending = kernel.enqueueMutation({
				...mutation('increment-total', [], (tx) => {
					const current = tx.get(VALUE_KEY);
					if (typeof current === 'number') {
						tx.put(current + 1);
					}
				}),
				feedName: total.name,
				scopeKey: a.scopeKey,
				isValue: true
			});
			const [request] = requests(kernel);
			const receipt = { t: 'res', ok: true, reqId: required(request).reqId, data: null, at: 2, epoch } as const;
			if (order === 'receipt-first') {
				kernel.handleFrame(receipt);
				snapshot(kernel, a, [valueRow(1, 2)], { epoch: 'restarted', at: 0 });
			} else {
				snapshot(kernel, a, [valueRow(1, 2)], { epoch: 'restarted', at: 0 });
				expect(kernel.replica.readValue(a.scopeKey)).toBe(1);
				kernel.handleFrame(receipt);
			}
			expect(pending.state).toBe('settled');
			expect(kernel.replica.readValue(a.scopeKey)).toBe(1);
			snapshot(kernel, b, [valueRow(1, 2)], { epoch: 'restarted', at: 0 });
			expect(kernel.replica.readValue(a.scopeKey)).toBe(1);
		}
	);

	it('reapplies a post-restart write over an earlier snapshot in the new epoch across sibling windows', () => {
		const kernel = client(false);
		const a = open(kernel);
		const b = open(kernel, 'lagging');
		snapshot(kernel, a, [task('t1')]);
		snapshot(kernel, b, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const [request] = requests(kernel);
		kernel.handleFrame({
			t: 'res',
			ok: true,
			reqId: required(request).reqId,
			data: null,
			at: 1,
			epoch: 'restarted'
		});
		snapshot(kernel, a, [task('t1', 5, 2)], { epoch: 'restarted', at: 0 });
		expect(pending.state).toBe('acked_waiting_coverage');
		expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 6).row);
	});

	it('settles a replayed receipt from an epoch the scope has retired', () => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		expect(requests(kernel)).toHaveLength(1);
		kernel.disconnected();
		snapshot(kernel, window, [task('t1', 1, 2)], { epoch: 'restarted', at: 0 });
		welcome(kernel);
		const [retry] = requests(kernel);
		kernel.handleFrame({ t: 'res', ok: true, reqId: required(retry).reqId, data: null, at: 2, epoch });
		expect(pending.state).toBe('settled');
		expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 1).row);
	});

	it.each(['acked', 'in_flight'] as const)(
		'avoids double-applying a %s write when a sibling window hydrates from a newer cached cut',
		(mode) => {
			const source = client();
			const cachedWindow = open(source, 'cached');
			snapshot(source, cachedWindow, [task('t1', 1, 2)], { at: 2, epoch });
			const record = required(source.exportCacheRecord(cachedWindow.subId, 'reader'));
			const kernel = client();
			const a = open(kernel);
			snapshot(kernel, a, [task('t1')]);
			welcome(kernel);
			const pending = increment(kernel);
			const [request] = requests(kernel);
			const { reqId } = required(request);
			if (mode === 'acked') {
				kernel.handleFrame({ t: 'res', ok: true, reqId, data: null, at: 2, epoch });
			}
			const b = open(kernel, 'cached');
			expect(kernel.hydrateFromCache(b.subId, record)).toEqual({ accepted: true });
			expect(pending.state).toBe(mode === 'acked' ? 'acked_waiting_coverage' : 'in_flight');
			expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 1).row);
			if (mode === 'in_flight') {
				// EDGE_CASE: A receipt after the cached cut proves the cached row did not include this write.
				kernel.handleFrame({ t: 'res', ok: true, reqId, data: null, at: 4, epoch });
				expect(pending.state).toBe('acked_waiting_coverage');
				expect(kernel.replica.readRow(scopeKey, 't1')).toEqual(task('t1', 2).row);
			}
		}
	);

	it('lets the live window alone cover a write after a sibling window was revoked', () => {
		const kernel = client();
		const openTotal = () => kernel.openWindow({ feedName: total.name, params });
		const row = (rev: number, value: number) => ({ key: VALUE_KEY, rev, row: value });
		const revoked = openTotal();
		const { subId, gen, scopeKey } = revoked;
		snapshot(kernel, revoked, [row(1, 7)]);
		kernel.handleFrame({ t: 'revoked', subId, gen, scope: scopeKey });
		const live = openTotal();
		snapshot(kernel, live, [row(1, 7)]);
		welcome(kernel);
		const pending = kernel.enqueueMutation({
			...mutation('set', [], (tx) => tx.put(8)),
			feedName: total.name,
			scopeKey,
			isValue: true
		});
		const [request] = requests(kernel);
		kernel.handleFrame({ t: 'res', ok: true, reqId: required(request).reqId, data: null, at: 2, epoch });
		expect(pending.state).toBe('acked_waiting_coverage');
		delta(kernel, live, 2, [{ op: 'upsert', ...row(2, 9) }]);
		expect(pending.state).toBe('settled');
		expect(kernel.replica.readValue(scopeKey)).toBe(9);
		expect(revoked.status).toBe('revoked');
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
		const rows = [task('missing', 5)];
		for (const key of ids) {
			rows.push(task(key));
		}
		snapshot(kernel, window, rows);
		welcome(kernel);
		kernel.enqueueMutation(mutation('first', ['missing'], (tx) => tx.remove('missing')));
		const [request] = requests(kernel);
		const applies = ids.map((key, i) => {
			const apply = vi.fn<NonNullable<MutationSpec['applyFn']>>((tx) => {
				const previous = i === 0 ? 'missing' : i === 4 ? key : required(ids[i - 1]);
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
		reject(kernel, required(request).reqId);
		expect(applies.map((apply) => apply.mock.calls.length)).toEqual([1, 1, 1, 1, ...Array<number>(95).fill(0)]);
		expect(kernel.replica.readRow(scopeKey, 'row-0')).toMatchObject({ count: 11 });
		expect(kernel.replica.readRow(scopeKey, 'row-3')).toMatchObject({ count: 14 });
		expect(kernel.replica.readRow(scopeKey, 'row-98')).toBe(unrelated);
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
		expect(window).toMatchObject({ at: 2, status: 'live' });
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
		const record = required(kernel.exportCacheRecord(window.subId, 'reader'));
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
		expect(window).toMatchObject({ status: 'repairing', at: 1 });
		expect(kernel.replica.readRow(scopeKey, 'r1')).toEqual({ text: 'a' });
		expect(kernel.drainCommands()).toEqual([registerRepair(window)]);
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
		const cached = required(kernel.exportCacheRecord(window.subId, 'reader'));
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
		expect([...required(target.attachedRefs.get('turnHeads'))]).toEqual(['h1', 'h2']);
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
		expect(target).toMatchObject({ status: 'loading', at: 2 });
		expect(reloaded.drainCommands()).toEqual([]);
		reloaded.handleFrame({
			t: 'subResult',
			results: [{ subId: target.subId, gen: target.gen, status: 'resumed', at: 1, epoch }]
		});
		expect(target.status).toBe('live');
		expect(reloaded.drainCommands()).toEqual([
			{
				type: 'saveCache',
				subId: target.subId,
				gen: target.gen,
				scopeKey,
				epoch,
				accessGen: 0,
				immediate: false
			}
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
		const save = required(kernel.drainCommands().find((command) => command.type === 'saveCache'));
		const record = required(kernel.exportCacheRecord(window.subId, 'reader', save));
		expect(record.accessGen).toBe(0);
		kernel.handleFrame({ t: 'revoked', subId: window.subId, gen: window.gen, scope: scopeKey });
		expect(kernel.exportCacheRecord(window.subId, 'reader', save)).toBeUndefined();
		const reopened = open(kernel);
		expect(kernel.hydrateFromCache(reopened.subId, record)).toEqual({ accepted: false, reason: 'obsolete' });
		snapshot(kernel, reopened, [task('t1', 1, 2)]);
		expect(kernel.exportCacheRecord(reopened.subId, 'reader', save)).toBeUndefined();
		expect(kernel.exportCacheRecord(reopened.subId, 'reader')?.accessGen).toBe(1);
	});

	it('denies both hydrated windows in a scope, fences the cache, and reports the error', async () => {
		const source = client();
		const cache = memoryCacheAdapter();
		const saved = await Promise.all(
			[1, 2].map(async (limit) => {
				const window = source.openWindow({ feedName: tasks.name, params, limit });
				snapshot(source, window, [task('t1')]);
				const record = source.exportCacheRecord(window.subId, 'reader');
				if (!record) {
					throw new Error('Expected cached window');
				}
				const key = stableJson(['reader', record.scopeKey, record.queryKey]);
				expect(await cache.saveAtomic(key, record, definition.version)).toBe(true);
				return { key, record, permit: (await cache.readForOpen?.(key, record))?.permit };
			})
		);
		const socket = Object.assign(new EventTarget(), { send: vi.fn(), close: vi.fn() });
		const transport = wsTransport('wss://test.invalid', { createWebSocket: () => socket });
		const app = connect(definition, {
			cache,
			transport,
			codecs: effectClientCodecAdapter,
			tabId: 'test',
			multiTab: false,
			principalKey: 'reader'
		});
		using session = app.$client;
		using a = app.tasks(params).window({ limit: 1 });
		using b = app.tasks(params).window({ limit: 2 });
		await expect.poll(() => [a.ids(), b.ids()]).toEqual([['t1'], ['t1']]);
		expect([a.status(), b.status()]).toEqual(['loading', 'loading']);
		const deliver = (frame: Parameters<typeof encodeWireFrame>[0]) =>
			socket.dispatchEvent(new MessageEvent('message', { data: encodeWireFrame(frame) }));
		socket.dispatchEvent(new Event('open'));
		deliver({ ...welcomeFrame, term: session.term() });
		await expect
			.poll(() => socket.send.mock.calls.some(([raw]) => typeof raw === 'string' && raw.includes('"t":"sub"')))
			.toBe(true);
		const error = syncError('Forbidden', 'Board access denied');
		deliver({ t: 'subResult', results: [{ subId: 'test.1', gen: 1, status: 'denied', error: error.toWire() }] });
		await expect.poll(() => [a.status(), b.status()]).toEqual(['revoked', 'revoked']);
		expect([a.ids(), b.ids()]).toEqual([[], []]);
		expect([a.row('t1'), b.row('t1')]).toEqual([undefined, undefined]);
		expect(session.stats().lastError).toMatchObject({ _tag: error._tag, message: error.message });
		for (const { key, record, permit } of saved) {
			await expect.poll(() => cache.load(key)).toBeUndefined();
			expect(await cache.saveAtomic(key, record, definition.version, permit)).toBe(false);
		}
	});

	it('keeps events outside the paged replica, resubscribes after reset, and stops delivery on revoke', () => {
		const kernel = client();
		const window = kernel.openWindow({ feedName: notices.name, params });
		expect(kernel.replica.replicas.size).toBe(0);
		expect(kernel.manifest()[0]?.window).toBeUndefined();
		const { subId, gen } = window;
		welcome(kernel);
		kernel.handleFrame({ t: 'subResult', results: [{ subId, gen, status: 'resumed' }] });
		expect(window.status).toBe('live');
		const listener = vi.fn();
		kernel.subscribeEvents(subId, listener);
		kernel.drainCommands();
		kernel.handleFrame({ t: 'reset', subId, gen, reason: 'gap' });
		expect(window).toMatchObject({ gen: gen + 1, status: 'loading' });
		expect(kernel.drainCommands()).toEqual([
			{
				type: 'send',
				frame: { t: 'sub', add: [expect.objectContaining({ subId, gen: gen + 1, feed: notices.name })] }
			}
		]);
		kernel.handleFrame({ t: 'subResult', results: [{ subId, gen: gen + 1, status: 'resumed' }] });
		expect(window.status).toBe('live');
		kernel.handleFrame({ t: 'event', subId, gen, eventId: 'old', payload: 'old' });
		const current = { t: 'event', subId, gen: gen + 1, eventId: 'new', payload: 'new' } as const;
		kernel.handleFrame(current);
		expect(listener).toHaveBeenCalledExactlyOnceWith('new', current);
		kernel.handleFrame({ t: 'revoked', subId, gen: gen + 1, scope: window.scopeKey });
		kernel.handleFrame({ ...current, eventId: 'after' });
		expect(window.status).toBe('revoked');
		expect(listener).toHaveBeenCalledTimes(1);
	});

	it('prunes tombstones without re-admitting a cache older than the deletion', () => {
		const kernel = client();
		const window = open(kernel);
		const sibling = open(kernel, 'sibling');
		snapshot(kernel, window, [task('t1')]);
		snapshot(kernel, sibling, [task('t1')]);
		const cached = required(kernel.exportCacheRecord(window.subId, 'reader'));
		delta(kernel, sibling, 2, [{ op: 'remove', key: 't1', rev: 2 }]);
		const replica = required(kernel.replica.replicas.get(scopeKey));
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
		const replica = required(kernel.replica.replicas.get(scopeKey));
		const heads = required(replica.attached.get('turnHeads'));
		const shared = required(heads.get('shared'));
		const unique = required(heads.get('unique'));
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
	const tab = (tabId: string) => new TransportLeader({ ...options, tabId, port: port(tabId) });
	return {
		first: tab('t1'),
		second: tab('t2'),
		tab,
		request,
		frozen,
		inject: (id: string, message: string) => listeners.get(id)?.(message)
	};
}

function createTabGlobals() {
	const page = new EventTarget();
	const document = new EventTarget();
	return {
		page,
		document,
		select() {
			vi.stubGlobal('addEventListener', page.addEventListener.bind(page));
			vi.stubGlobal('removeEventListener', page.removeEventListener.bind(page));
			vi.stubGlobal('document', document);
		},
		dispatch(event: 'pagehide' | 'pageshow' | 'freeze' | 'resume') {
			this.select();
			(event === 'pagehide' || event === 'pageshow' ? page : document).dispatchEvent(new Event(event));
		}
	};
}

async function withStartedPair(run: (pair: ReturnType<typeof transportPair>) => Promise<void> | void) {
	vi.useFakeTimers();
	const pair = transportPair();
	try {
		pair.first.start();
		await vi.advanceTimersByTimeAsync(0);
		pair.second.start();
		await vi.advanceTimersByTimeAsync(0);
		await run(pair);
	} finally {
		pair.second.dispose();
		pair.first.dispose();
		vi.useRealTimers();
	}
}

describe('transport leader', () => {
	it.each([
		['pagehide', 'pageshow'],
		['freeze', 'resume']
	] as const)('hands off on %s and rejoins on %s', async (event, resume) => {
		vi.useFakeTimers();
		const firstTab = createTabGlobals();
		const otherTab = createTabGlobals();
		const { first, second, tab, request } = transportPair();
		const late = tab('t3');
		try {
			vi.stubGlobal('localStorage', undefined);
			firstTab.select();
			first.start();
			await vi.advanceTimersByTimeAsync(0);
			otherTab.select();
			second.start();
			await vi.advanceTimersByTimeAsync(0);
			expect([first.role, second.role, second.term]).toEqual(['leader', 'follower', first.term]);
			const term = first.term;
			firstTab.dispatch(event);
			await vi.advanceTimersByTimeAsync(0);
			expect([first.role, first.paused, second.role, second.term]).toEqual([
				'follower',
				true,
				'leader',
				term + 1
			]);
			expect(request.mock.calls.map(([, options]) => options)).toEqual([
				{ ifAvailable: true },
				{ ifAvailable: true },
				{ signal: expect.any(AbortSignal) }
			]);
			const current = encodeWireFrame({ ...welcomeFrame, term: second.term });
			const resumed = vi.fn();
			first.onLine(resumed);
			second.routeServerLine(current);
			expect(resumed).not.toHaveBeenCalled();
			firstTab.dispatch(resume);
			await vi.advanceTimersByTimeAsync(0);
			expect([first.role, first.paused, first.term, second.role]).toEqual([
				'follower',
				false,
				term + 1,
				'leader'
			]);
			expect(resumed).toHaveBeenCalledExactlyOnceWith(current);
			otherTab.select();
			const lateLine = vi.fn();
			late.onLine(lateLine);
			late.start();
			await vi.advanceTimersByTimeAsync(0);
			expect([late.role, late.term]).toEqual(['follower', term + 1]);
			expect(lateLine).toHaveBeenCalledExactlyOnceWith(current);
		} finally {
			otherTab.select();
			late.dispose();
			second.dispose();
			firstTab.select();
			first.dispose();
			vi.unstubAllGlobals();
			vi.useRealTimers();
		}
	});

	it.each([
		['pagehide', 'pageshow'],
		['freeze', 'resume']
	] as const)(
		'keeps manual abdicate() paused across %s/%s so another tab takes leadership, until explicit start()',
		async (hide, resume) => {
			vi.useFakeTimers();
			const firstTab = createTabGlobals();
			const otherTab = createTabGlobals();
			const { first, second } = transportPair();
			try {
				vi.stubGlobal('localStorage', undefined);
				firstTab.select();
				first.start();
				await vi.advanceTimersByTimeAsync(0);
				expect(first.role).toBe('leader');

				first.abdicate();
				expect([first.role, first.paused]).toEqual(['follower', true]);

				// EDGE_CASE: browser restore or a subsequent hide/resume cycle must never restart a manually abdicated leader.
				firstTab.dispatch(resume);
				await vi.advanceTimersByTimeAsync(0);
				firstTab.dispatch(hide);
				firstTab.dispatch(resume);
				await vi.advanceTimersByTimeAsync(0);
				expect([first.role, first.paused]).toEqual(['follower', true]);

				otherTab.select();
				second.start();
				await vi.advanceTimersByTimeAsync(0);
				expect([first.role, first.paused, second.role]).toEqual(['follower', true, 'leader']);

				const current = encodeWireFrame({ ...welcomeFrame, term: second.term });
				const resumed = vi.fn();
				first.onLine(resumed);
				second.routeServerLine(current);
				expect(resumed).not.toHaveBeenCalled();

				firstTab.select();
				first.start();
				await vi.advanceTimersByTimeAsync(0);
				expect([first.role, first.paused, first.term, second.role]).toEqual([
					'follower',
					false,
					second.term,
					'leader'
				]);
				expect(resumed).toHaveBeenCalledExactlyOnceWith(current);
			} finally {
				otherTab.select();
				second.dispose();
				firstTab.select();
				first.dispose();
				vi.unstubAllGlobals();
				vi.useRealTimers();
			}
		}
	);

	it.each([
		['pagehide', 'pageshow'],
		['freeze', 'resume']
	] as const)(
		'upgrades %s auto-suspend to manual pause on abdicate() so %s does not auto-resume',
		async (hide, resume) => {
			vi.useFakeTimers();
			const firstTab = createTabGlobals();
			const otherTab = createTabGlobals();
			const { first, second } = transportPair();
			try {
				vi.stubGlobal('localStorage', undefined);
				firstTab.select();
				first.start();
				await vi.advanceTimersByTimeAsync(0);
				otherTab.select();
				second.start();
				await vi.advanceTimersByTimeAsync(0);

				const roles = vi.fn();
				first.onRoleChange(roles);
				firstTab.dispatch(hide);
				await vi.advanceTimersByTimeAsync(0);
				expect([first.role, first.paused, second.role]).toEqual(['follower', true, 'leader']);
				expect(roles).toHaveBeenCalledTimes(1);

				first.abdicate();
				expect(roles).toHaveBeenCalledTimes(1);

				const current = encodeWireFrame({ ...welcomeFrame, term: second.term });
				const line = vi.fn();
				first.onLine(line);
				second.routeServerLine(current);
				firstTab.dispatch(resume);
				await vi.advanceTimersByTimeAsync(0);
				expect([first.role, first.paused, second.role]).toEqual(['follower', true, 'leader']);
				expect(line).not.toHaveBeenCalled();

				firstTab.select();
				first.start();
				await vi.advanceTimersByTimeAsync(0);
				expect([first.role, first.paused, first.term]).toEqual(['follower', false, second.term]);
				expect(line).toHaveBeenCalledExactlyOnceWith(current);
			} finally {
				otherTab.select();
				second.dispose();
				firstTab.select();
				first.dispose();
				vi.unstubAllGlobals();
				vi.useRealTimers();
			}
		}
	);

	it.each([{ handoffQueued: false }, { handoffQueued: true }])(
		'steals a frozen leader lock and ignores old-term traffic (queued handoff: $handoffQueued)',
		async ({ handoffQueued }) => {
			await withStartedPair(async ({ first, second, frozen, request, inject }) => {
				const oldTerm = first.term;
				expect(second.term).toBe(oldTerm);
				frozen.add('t1');
				let signal: AbortSignal | undefined;
				if (handoffQueued) {
					inject('t2', `C	${JSON.stringify({ type: 'abdicate', tab: 't1', term: oldTerm })}`);
					signal = request.mock.lastCall?.[1].signal;
					expect(signal?.aborted).toBe(false);
				}
				await vi.advanceTimersByTimeAsync(29);
				expect(second.role).toBe(handoffQueued ? 'electing' : 'follower');
				await vi.advanceTimersByTimeAsync(1);
				if (handoffQueued) {
					expect(signal?.aborted).toBe(true);
				}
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
			});
		}
	);

	it('broadcasts welcome, relays intact subscription results and routes receipts to their owner', async () => {
		await withStartedPair(({ first, second }) => {
			const a = vi.fn();
			const b = vi.fn();
			const outbound = vi.fn();
			first.onLine(a);
			second.onLine(b);
			first.onSend(outbound);
			second.send({ t: 'ack', items: [{ subId: 't2.1', gen: 1, seq: 17 }] });
			expect(outbound).toHaveBeenCalledExactlyOnceWith({ t: 'ack', items: [{ subId: 't2.1', gen: 1, seq: 17 }] });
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
		});
	});

	it('routes coalesced lines without parsing the body and presents a bounded event history on the focused tab', async () => {
		await withStartedPair(({ first, second }) => {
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
		});
	});

	it('preserves a re-entrant start() triggered inside abdicate() role notification', async () => {
		vi.useFakeTimers();
		let locked = false;
		const locks: LockAdapter = {
			request: async (_name, options, acquire) => {
				if (locked && options.ifAvailable) {
					await acquire(false);
					return;
				}
				locked = true;
				try {
					await acquire(true);
				} finally {
					locked = false;
				}
			}
		};
		const port: Port = { send: () => {}, onMessage: () => () => {}, dispose: () => {} };
		const leader = new TransportLeader({
			tabId: 't1',
			channelName: 'reentrant-abdicate',
			port,
			locks,
			heartbeatIntervalMs: 10,
			staleLeaderTimeoutMs: 30
		});
		try {
			locked = true;
			leader.start();
			await vi.advanceTimersByTimeAsync(0);
			expect(leader.role).toBe('follower');
			locked = false;
			// EDGE_CASE: when the lock is free, a re-entrant start() inside abdicate() must not have its election aborted.
			let restarted = false;
			leader.onRoleChange((role) => {
				if (!restarted && role === 'follower') {
					restarted = true;
					leader.start();
				}
			});
			leader.abdicate();
			expect(restarted).toBe(true);
			expect(leader.paused).toBe(false);
			await vi.advanceTimersByTimeAsync(0);
			expect(leader.role).toBe('leader');
		} finally {
			leader.dispose();
			vi.useRealTimers();
		}
	});

	it('does not emit role callbacks or port close broadcasts when disposing a standalone leader', () => {
		vi.stubGlobal('navigator', undefined);
		const send = vi.fn();
		const dispose = vi.fn();
		const port: Port = { send, onMessage: () => () => {}, dispose };
		const standalone = new TransportLeader({ tabId: 'solo', channelName: 'solo-channel', port });
		try {
			const roles = vi.fn();
			standalone.onRoleChange(roles);
			standalone.start();
			expect(roles).toHaveBeenCalledExactlyOnceWith('standalone', 0);
			roles.mockClear();
			standalone.dispose();
			expect(roles).not.toHaveBeenCalled();
			expect(send).not.toHaveBeenCalled();
			expect(dispose).toHaveBeenCalledOnce();
		} finally {
			vi.unstubAllGlobals();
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
		expect(b).toMatchObject({ status: 'repairing', ids: [], meta: undefined });
		expect(kernel.replica.readRow(scopeKey, 'old')).toBeUndefined();
		expect(kernel.replica.readAttached(scopeKey, 'turnHeads', 'head')).toBeUndefined();
		expect(kernel.drainCommands()).toEqual([
			expect.objectContaining({ type: 'evictCache', scopeKey, retiredEpoch: epoch, accessGen: 1 }),
			registerRepair(b),
			{
				type: 'saveCache',
				subId: a.subId,
				gen: a.gen,
				scopeKey,
				epoch: 'new-epoch',
				accessGen: 1,
				immediate: true
			}
		]);
		expect(kernel.applySnapshot(b.subId, b.gen, { epoch, at: 2, items: [row] })).toBe(false);
		snapshot(kernel, b, [task('new')], { epoch: 'new-epoch', at: 0 });
		expect(b).toMatchObject({ status: 'live', ids: ['new'] });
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
		const line = `${targets.join(',')},${targets[0]}\t${JSON.stringify({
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
		const first = required(requests(kernel)[0]);
		kernel.disconnected();
		expect(pending.state).toBe('queued');
		welcome(kernel);
		const retries = requests(kernel);
		expect(retries).toHaveLength(1);
		const retry = required(retries[0]);
		expect(retry).toMatchObject({ mutationId: first.mutationId, attempt: 2 });
		expect(retry.reqId).not.toBe(first.reqId);
		reject(kernel, first.reqId);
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
		expect(window).toMatchObject({ at: 1, status: 'repairing' });
		expect(kernel.drainCommands()).toEqual([registerRepair(window)]);
	});

	it('keeps a mutation settled across disconnect and retry when authoritative coverage precedes the receipt', () => {
		const kernel = client(false);
		const window = open(kernel);
		snapshot(kernel, window, [task('t1')]);
		welcome(kernel);
		const pending = increment(kernel);
		const first = required(requests(kernel)[0]);
		delta(kernel, window, 2, [{ op: 'upsert', ...task('t1', 1, 2) }], [pending.mutationId]);
		expect(pending.state).toBe('settled');
		kernel.disconnected();
		expect(pending.state).toBe('settled');
		welcome(kernel);
		const retry = required(requests(kernel)[0]);
		expect(retry).toMatchObject({ mutationId: first.mutationId, attempt: 2 });
		expect(pending.state).toBe('settled');
		kernel.handleFrame({ t: 'res', ok: true, reqId: retry.reqId, data: null, at: 2, epoch });
		expect(pending.state).toBe('settled');
		expect(kernel.ledger.nextDispatchable()).toEqual([]);
	});
});

function cacheRecord() {
	const kernel = client();
	const window = open(kernel);
	snapshot(kernel, window, [task('t1')]);
	const record = kernel.exportCacheRecord(window.subId, 'reader');
	if (!record) {
		throw new Error('Expected cached window');
	}
	return record;
}

function indexedDbStub(initial: readonly (readonly [IDBValidKey, unknown])[] = []) {
	const stores = new Map<string, Map<IDBValidKey, unknown>>([['other', new Map()]]);
	const gate = () => {
		let release: (() => void) | undefined;
		const wait = new Promise<void>((resolve) => {
			release = resolve;
		});
		return { wait, release: required(release) };
	};
	const tails = new Map<string, Promise<void>>();
	let active = 0;
	let beforeCommit: (() => Promise<void>) | undefined;
	let version = 1;
	const open = vi.fn((_name: string, requested = version) => {
		const db = {
			version: requested,
			objectStoreNames: { contains: (name: string) => stores.has(name) },
			createObjectStore: (name: string) => stores.set(name, new Map(initial)),
			transaction(name: string, mode: IDBTransactionMode) {
				const committed = required(stores.get(name));
				let entries: Map<IDBValidKey, unknown>;
				const pause = beforeCommit;
				beforeCommit = undefined;
				active++;
				const jobs: (() => void)[] = [];
				const enqueue = <T>(read: () => T) => {
					const request: { onsuccess: () => void; result?: T } = { onsuccess: () => {} };
					jobs.push(() => {
						request.result = read();
						request.onsuccess();
					});
					return request;
				};
				const tx = {
					oncomplete: () => {},
					onabort: (_error: unknown) => {},
					objectStore: () => ({
						get: (key: IDBValidKey) => enqueue(() => structuredClone(entries.get(key))),
						put: (value: unknown, key: IDBValidKey) => {
							if (mode === 'readonly') {
								throw new Error('Readonly transaction');
							}
							enqueue(() => entries.set(key, structuredClone(value)));
						},
						openCursor() {
							let keys: ReturnType<typeof entries.keys> | undefined;
							const next = () => {
								const { value: key, done } = (keys ??= entries.keys()).next();
								return done
									? null
									: {
											key,
											value: structuredClone(entries.get(key)),
											continue: () =>
												jobs.push(() => {
													request.result = next();
													request.onsuccess();
												})
										};
							};
							const request = enqueue(next);
							return request;
						}
					})
				};
				// EDGE_CASE: Conflicting transactions share a queue across connections to the same store.
				const run = async () => {
					try {
						entries = new Map(committed);
						while (jobs.length) {
							jobs.shift()?.();
						}
						await pause?.();
						if (mode === 'readwrite') {
							for (const [key, value] of entries) {
								committed.set(key, value);
							}
						}
						tx.oncomplete();
					} catch (error) {
						tx.onabort(error);
					} finally {
						active--;
					}
				};
				tails.set(name, (tails.get(name) ?? Promise.resolve()).then(run));
				return tx;
			}
		};
		const request = { result: db, onupgradeneeded: () => {}, onsuccess: () => {} };
		queueMicrotask(() => {
			if (requested > version) {
				version = requested;
				request.onupgradeneeded();
			}
			request.onsuccess();
		});
		return request;
	});
	function openDatabase(version?: number) {
		const request = open('sync-cache', version);
		request.onupgradeneeded = () => request.result.createObjectStore('windows');
		return new Promise<typeof request.result>((resolve) => {
			request.onsuccess = () => resolve(request.result);
		});
	}

	function connectStore(): CacheTransaction {
		let opening: ReturnType<typeof openDatabase> | undefined;
		return async <T>(mode: CacheTransactionMode, work: CacheWork<T>) => {
			const db = await (opening ??= openDatabase().then((db) =>
				db.objectStoreNames.contains('windows') ? db : openDatabase(db.version + 1)
			));
			return new Promise<T>((resolve, reject) => {
				const tx = db.transaction('windows', mode);
				const store = tx.objectStore();
				let result: T;
				tx.oncomplete = () => resolve(result);
				tx.onabort = reject;
				work(
					{
						get(key, use) {
							const request = store.get(key);
							request.onsuccess = () =>
								// SAFETY: IndexedDB returns untyped values; this cast only types the boundary, and the adapter tolerates foreign stored values (see clearAll and revokeScope).
								use(request.result as CacheEntry | undefined);
						},
						put: (key, value) => store.put(value, key),
						each(use) {
							const request = store.openCursor();
							request.onsuccess = () => {
								const cursor = request.result;
								if (cursor) {
									// SAFETY: IndexedDB returns untyped values; this cast only types the boundary, and the adapter tolerates foreign stored values (see clearAll and revokeScope).
									use(cursor.key, cursor.value as CacheEntry);
									cursor.continue();
								}
							};
						}
					},
					(value) => {
						result = value;
					}
				);
			});
		};
	}

	return {
		open,
		connectStore,
		stored: (key: IDBValidKey) => required(stores.get('windows')).get(key),
		get active() {
			return active;
		},
		pauseNextCommit() {
			const reached = gate();
			const resume = gate();
			beforeCommit = () => {
				reached.release();
				return resume.wait;
			};
			return { reached: reached.wait, resume: resume.release };
		}
	};
}

describe('cache adapters', () => {
	it('accepts keyval-db v3 transactions without a wrapper', () => {
		interface TxStore {
			get<T = unknown>(key: IDBValidKey, onValue: (value: T | undefined) => void): void;
			put(key: IDBValidKey, value: unknown): void;
			del(key: IDBValidKey): void;
			each<T = unknown>(onEntry: (key: IDBValidKey, value: T) => void): void;
		}
		type TxWork<T> = (store: TxStore, set: (value: T) => void) => void;
		interface Db {
			transact<T>(mode: IDBTransactionMode, work: TxWork<T>): Promise<T>;
		}
		expectTypeOf<Db['transact']>().toExtend<Parameters<typeof transactionalCacheAdapter>[0]>();
	});

	it('enforces version, epoch, key and scope fences in memory', async () => {
		const cache = memoryCacheAdapter();
		const record = cacheRecord();
		const version = record.contractVersion;
		const key = 'window';
		expect(await cache.saveAtomic(key, record, 'wrong')).toBe(false);
		expect(await cache.load(key)).toBeUndefined();
		expect(await cache.saveAtomic(key, record, version)).toBe(true);
		const permit = async () => required(await cache.readForOpen?.(key, record)).permit;
		const stale = await permit();
		await cache.clearAll();
		expect(await cache.load(key)).toBeUndefined();
		expect(await cache.saveAtomic(key, record, version, stale)).toBe(false);
		const fresh = await permit();
		const newer = { ...record, epoch: 'new', accessGen: 1 };
		expect(await cache.saveAtomic(key, newer, version, fresh)).toBe(true);
		await cache.fence?.(key, { ...record, retiredEpoch: epoch, accessGen: 1 });
		expect(await cache.load(key)).toEqual(newer);
		expect(await cache.saveAtomic(key, { ...record, accessGen: 1 }, version)).toBe(false);
		const beforeDelete = await permit();
		await cache.delete(key);
		expect(await cache.load(key)).toBeUndefined();
		const deletedWrite = { ...newer, accessGen: 10 };
		expect(await cache.saveAtomic(key, deletedWrite, version)).toBe(false);
		expect(await cache.saveAtomic(key, deletedWrite, version, beforeDelete)).toBe(false);

		await cache.revokeScope?.(record);
		expect(await cache.saveAtomic('unseen window', newer, version)).toBe(false);
		expect(await cache.saveAtomic(key, newer, version, await permit())).toBe(true);
		expect(await cache.load(key)).toMatchObject({ epoch: 'new', checkpoint: newer.checkpoint });
	});

	it('leaves non-string keys with primitive values untouched during revokeScope and clearAll', async () => {
		const record = cacheRecord();
		const factory = indexedDbStub([[1, 123]]);
		const cache = transactionalCacheAdapter(factory.connectStore());
		expect(await cache.saveAtomic('window', record, record.contractVersion)).toBe(true);
		const stale = required(await cache.readForOpen?.('window', record)).permit;
		await cache.revokeScope?.(record);
		expect(factory.stored(1)).toBe(123);
		expect(await cache.load('window')).toBeUndefined();
		expect(await cache.saveAtomic('window', { ...record, checkpoint: 2 }, record.contractVersion, stale)).toBe(
			false
		);
		await cache.clearAll();
		expect(factory.stored(1)).toBe(123);
	});

	it.each(['save', 'revoke'] as const)('persists IndexedDB scope fences when %s starts first', async (first) => {
		const factory = indexedDbStub();
		const reopen = () => transactionalCacheAdapter(factory.connectStore());
		const record = cacheRecord();
		const version = record.contractVersion;
		const key = 'window';
		const writer = reopen();
		expect(await writer.saveAtomic(key, record, version)).toBe(true);
		expect(factory.open.mock.calls).toEqual([
			['sync-cache', undefined],
			['sync-cache', 2]
		]);
		const revoker = reopen();
		expect(await revoker.load(key)).toEqual(record);
		const stale = required(await writer.readForOpen?.(key, record)).permit;
		const staleRecord = { ...record, checkpoint: 2 };
		const save = () => writer.saveAtomic(key, staleRecord, version, stale);
		const revoke = () => required(revoker.revokeScope?.(record));
		const pause = factory.pauseNextCommit();
		const leading = first === 'save' ? save() : revoke();
		await Promise.race([
			pause.reached,
			leading.then(() => {
				throw new Error('Leading transaction completed without pausing');
			})
		]);
		const trailing = first === 'save' ? revoke() : save();
		try {
			await expect.poll(() => factory.active).toBe(2);
		} finally {
			pause.resume();
			await Promise.allSettled([leading, trailing]);
		}
		const [leadingResult, trailingResult] = await Promise.all([leading, trailing]);
		expect([leadingResult, trailingResult]).toEqual(first === 'save' ? [true, undefined] : [undefined, false]);

		const reopened = reopen();
		expect(await reopened.load(key)).toBeUndefined();
		expect(await reopened.saveAtomic(key, staleRecord, version, stale)).toBe(false);
		expect(await reopened.saveAtomic('unseen window', staleRecord, version, stale)).toBe(false);
		const fresh = required(await reopened.readForOpen?.(key, record)).permit;
		const newer = { ...record, checkpoint: 3, accessGen: 1 };
		expect(await reopened.saveAtomic(key, newer, version, fresh)).toBe(true);
		expect(await reopen().load(key)).toEqual(newer);
	});
});

describe('transport handshake', () => {
	const hello = {
		t: 'hello',
		v: PROTOCOL_VERSION,
		clientId: 'test',
		contractVersion: definition.version,
		term: 1
	} as const;
	const firstFrame = encodeWireFrame({ t: 'ping', ts: 1 });

	it('closes SSE on a non-welcome first frame and rejects queued stream requests', async () => {
		const cancel = vi.fn();
		const stream = new ReadableStream<Uint8Array>(
			{
				pull(controller) {
					controller.enqueue(
						new TextEncoder().encode(`data: ${firstFrame}\n\ndata: ${encodeWireFrame(welcomeFrame)}\n\n`)
					);
				},
				cancel
			},
			{ highWaterMark: 0 }
		);
		const fetch = vi.fn<typeof globalThis.fetch>(async () => new Response(stream));
		const transport = httpSseTransport('https://test.invalid', { fetch });
		const onLine = vi.fn();
		const onClose = vi.fn();
		const connection = transport.connectStream(hello, { onLine, onOpen() {}, onClose });
		try {
			// EDGE_CASE: SSE snapshots use separate HTTP requests; only stream control depends on welcome.
			const pending = expect(connection.sendControl([{ t: 'sub', add: [] }])).rejects.toMatchObject({
				_tag: 'Transport',
				message: 'SSE session is not connected.'
			});
			await expect.poll(() => onClose.mock.calls).toEqual([['Expected SSE welcome.']]);
			await pending;
			expect(fetch).toHaveBeenCalledTimes(1);
			expect(fetch.mock.lastCall?.[1]?.signal?.aborted).toBe(true);
			expect(cancel).toHaveBeenCalledOnce();
			expect(onLine).not.toHaveBeenCalled();
		} finally {
			connection.close();
		}
	});

	it('closes WebSocket on a non-welcome first frame and rejects pending reads', async () => {
		const socket = Object.assign(new EventTarget(), { send: vi.fn(), close: vi.fn() });
		const transport = wsTransport('wss://test.invalid', { createWebSocket: () => socket });
		const onLine = vi.fn();
		const onClose = vi.fn();
		const connection = transport.connectStream(hello, { onLine, onOpen() {}, onClose });
		try {
			socket.dispatchEvent(new Event('open'));
			const pending = expect(
				transport.snapshot({ t: 'req', op: 'snapshot', reqId: 'read', feed: tasks.name, params })
			).rejects.toMatchObject({ _tag: 'Transport', message: 'Expected WebSocket welcome.' });
			socket.dispatchEvent(new MessageEvent('message', { data: firstFrame }));
			socket.dispatchEvent(new MessageEvent('message', { data: encodeWireFrame(welcomeFrame) }));
			await pending;
			expect(onClose).toHaveBeenCalledExactlyOnceWith('Expected WebSocket welcome.');
			expect(socket.close).toHaveBeenCalledOnce();
			expect(socket.send).toHaveBeenCalledExactlyOnceWith(encodeWireFrame(hello));
			expect(onLine).not.toHaveBeenCalled();
		} finally {
			connection.close();
		}
	});
});
