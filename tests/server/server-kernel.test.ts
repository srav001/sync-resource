import { Schema } from 'effect';
import { describe, expect, it, vi } from 'vite-plus/test';

import { ACTOR_FEED_NAME, collection, contract, defineCodec, events, lens } from '../../src/contract/index.ts';
import type { AnyFeed, Contract } from '../../src/contract/index.ts';
import { createMemoryTxLogAdapter, MAX_SAFE_LOG_SEQ, memoryLog, REVISION_STRIDE, txLog } from '../../src/core/log.ts';
import type { AppendLogInput, DurableJobRecord } from '../../src/core/log.ts';
import type { ConnectionSink } from '../../src/core/router.ts';
import { makeScopeKey, makeSourceScope, projectLensFromDecoded, ServerKernel } from '../../src/core/server-kernel.ts';
import type { PositionedSnapshot, PrincipalContext } from '../../src/core/server-kernel.ts';
import { decodeDeltaBody, decodeServerFrame, PROTOCOL_VERSION } from '../../src/shared/index.ts';
import type { ActionReqFrame, DeltaOp, ServerWireFrame, SubAddSpec } from '../../src/shared/index.ts';

const tenantId = 'tenant';
const params = { board: 'main' };
const paramsSchema = Schema.Struct({ board: Schema.String });
function standard<S extends Parameters<typeof Schema.toStandardSchemaV1>[0]>(schema: S) {
	return { '~standard': Schema.toStandardSchemaV1(schema)['~standard'] };
}
const item = standard(Schema.Struct({ id: Schema.String, visible: Schema.Boolean, title: Schema.String }));
const base = { params: paramsSchema, item, key: (row: { id: string }) => row.id };
const notes = collection('notes', {
	...base,
	query: standard(Schema.Struct({ visible: Schema.Boolean })),
	match: (query, data) => query.visible === data.visible,
	actions: (action) => ({
		unsafe: action({ input: item, retry: 'unsafe', apply: (tx, row) => tx.put(row) }),
		safe: action({ input: item, retry: 'safe', apply: (tx, row) => tx.put(row) })
	})
});
const picked = lens('picked', { from: notes, params: paramsSchema, pick: ['title'] });
const mapped = lens('mapped', {
	from: notes,
	params: paramsSchema,
	where: { visible: true },
	globallyUniqueKeys: true,
	item: standard(Schema.String),
	map: (row) => row.title.toUpperCase()
});
const notices = events('notices', { params: paramsSchema, event: Schema.String });
const definition = contract({ notes, picked, mapped, notices });
const scopeKey = makeScopeKey('notes', params);
const sourceScope = makeSourceScope(tenantId, 'notes', params);
const eventScope = makeSourceScope(tenantId, 'notices', params);
const row = { id: 'a', visible: true, title: 'hello' };
const upsert = { op: 'upsert', key: row.id, row, rev: 1 } satisfies DeltaOp;
const writer = {
	tenantId,
	actorId: 'writer',
	principalId: 'writer',
	authSession: 'session',
	clientNamespace: 'client'
} satisfies PrincipalContext;
const commit = { tenantId, feedName: 'notes', scopeKey, sourceScope, ops: [upsert], now: 0 } satisfies AppendLogInput;
const request = {
	t: 'req',
	op: 'action',
	reqId: 'request',
	feed: 'notes',
	action: 'unsafe',
	params,
	input: row,
	mutationId: 'mutation',
	attempt: 1,
	clientNamespace: writer.clientNamespace
} satisfies ActionReqFrame;

function connect<Feeds extends Record<string, AnyFeed>>(
	kernel: ServerKernel<Feeds>,
	id: string,
	principal: PrincipalContext,
	term = 1,
	maxFrameBytes?: number
) {
	const lines: string[] = [];
	const frames: ServerWireFrame[] = [];
	const close = vi.fn();
	const writeHeartbeat = vi.fn(() => true);
	const bufferedBytes = vi.fn(() => 0);
	const clearPending = vi.fn(() => bufferedBytes.mockReturnValue(0));
	const sink: ConnectionSink = {
		clearPending,
		writeFrame(json) {
			const decoded = decodeServerFrame(json);
			if (!decoded.ok) {
				throw decoded.error;
			}
			frames.push(decoded.value);
			return true;
		},
		writeCoalescedDelta(header, bytes) {
			lines.push(header + '\t' + new TextDecoder().decode(bytes));
			return true;
		},
		close,
		writeHeartbeat,
		bufferedBytes
	};
	kernel.handleHello(
		id,
		principal,
		{
			t: 'hello',
			v: PROTOCOL_VERSION,
			contractVersion: kernel.contract.version,
			clientId: principal.clientNamespace ?? id,
			term,
			maxFrameBytes
		},
		sink
	);
	return { conn: kernel.validateTerm(id), frames, lines, close, bufferedBytes, writeHeartbeat, clearPending };
}

function sub(subId: string, feed = 'notes', limit = 40): SubAddSpec {
	return { subId, gen: 1, feed, params, window: { limit } };
}

function subscribe(kernel: ServerKernel<typeof definition.feeds>, id: string, ...specs: SubAddSpec[]) {
	const result = kernel.handleSub(
		id,
		{ t: 'sub', add: specs },
		specs.map(({ subId, gen, feed }) => ({
			subId,
			gen,
			sourceScopes: feed === ACTOR_FEED_NAME ? [] : [feed === 'notices' ? eventScope : sourceScope]
		})),
		0
	);
	expect(result.frame.results.map(({ status }) => status)).toEqual(
		specs.map(({ feed }) => (feed === ACTOR_FEED_NAME || feed === 'notices' ? 'resumed' : 'snapshot_required'))
	);
	for (const entry of result.frame.results) {
		if (entry.status === 'snapshot_required') {
			expect(kernel.confirmSnapshotCut(id, entry.subId, entry.gen, entry.epoch!, entry.at!, 0)).toBe(true);
		}
	}
}

function unpack(line: string) {
	const [header, json = ''] = line.split('\t');
	const decoded = decodeDeltaBody(json);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return { header, body: decoded.value };
}

describe('memory log', () => {
	it.each([
		['maxGlobalBytes', { tenantId: 'reader' }],
		['maxTenantBytes', { feedName: 'other' }],
		['maxPerFeedBytes', { scopeKey: 'other', sourceScope: 'other' }]
	] as const)('enforces %s across its bucket without losing replay gap information', (bound, override) => {
		const next = {
			...commit,
			...override,
			sourceScope: `${'tenantId' in override ? override.tenantId : tenantId}\0${'scopeKey' in override ? override.scopeKey : scopeKey}`
		};
		const sizing = memoryLog();
		const cap = Math.max(sizing.append(commit).bytes, sizing.append(next).bytes);
		const log = memoryLog({ [bound]: cap, epoch: 'current' });
		log.append(commit);
		const retained = log.append(next);
		expect(log.stats()).toEqual({ globalBytes: retained.bytes, entryCount: 1, receiptCount: 0 });
		expect(log.replay(tenantId, 'notes', scopeKey, 'current', 0, 0)).toMatchObject({ ok: false, reason: 'gap' });
		expect(
			log.replay(retained.tenantId, retained.feedName, retained.scopeKey, 'current', retained.seq - 1, 0)
		).toEqual({ ok: true, epoch: 'current', head: retained.seq, entries: [retained] });
	});

	it('replays the exact exclusive suffix until entries age out, and fences old epochs', () => {
		const log = memoryLog({ maxAgeMs: 10, epoch: 'current' });
		const entries = [0, 1, 2].map((now) => log.append({ ...commit, now }));
		expect(log.replay(tenantId, 'notes', scopeKey, 'current', 1, 9)).toEqual({
			ok: true,
			epoch: 'current',
			head: 3,
			entries: entries.slice(1)
		});
		expect(log.replay(tenantId, 'notes', scopeKey, 'previous', 1, 9)).toEqual({
			ok: false,
			reason: 'restart',
			epoch: 'current',
			head: 3
		});
		expect(log.replay(tenantId, 'notes', scopeKey, 'current', 0, 10)).toMatchObject({ ok: false, reason: 'gap' });
		expect(log.replay(tenantId, 'notes', scopeKey, 'current', 1, 10)).toEqual({
			ok: true,
			epoch: 'current',
			head: 3,
			entries: entries.slice(1)
		});
		log.append({ ...commit, now: 12 });
		expect(log.stats().entryCount).toBe(1);
	});

	it('reclaims expired tenant journals without restarting an active tenant or reusing a cursor', () => {
		const log = memoryLog({ epoch: 'stable', maxAgeMs: 10 });
		const append = (id: string, now: number) =>
			log.append({ ...commit, tenantId: id, sourceScope: `${id}\0${scopeKey}`, now });
		for (let i = 0; i < 49_999; i++) {
			append(`expired-${i}`, 0);
		}
		append(tenantId, 9);
		append('new-tenant', 10);
		expect(log.epoch).toBe('stable');
		expect(log.replay(tenantId, 'notes', scopeKey, 'stable', 0, 10)).toMatchObject({
			ok: true,
			head: 1,
			entries: [{ seq: 1, epoch: 'stable' }]
		});
		expect(log.replay('expired-0', 'notes', scopeKey, 'stable', 0, 10)).toMatchObject({
			ok: false,
			reason: 'gap'
		});
		expect(append('expired-0', 10)).toMatchObject({ seq: 2, epoch: 'stable' });
	});

	it('deduplicates in-flight and committed receipts, rejects identity changes, and bounds receipt count', () => {
		const log = memoryLog({ maxReceipts: 1 });
		const key = { tenantId, actorId: writer.actorId, clientNamespace: writer.clientNamespace, mutationId: 'm' };
		const meta = { contractVersion: 'v1', action: 'write', paramsHash: 'p', inputHash: 'i', now: 0 };
		expect(log.beginReceipt(key, meta)).toEqual({ kind: 'started' });
		expect(log.beginReceipt(key, meta)).toMatchObject({ kind: 'existing', record: { status: 'in_flight' } });
		log.finishReceipt(key, { status: 'committed', output: 'done', now: 1 });
		expect(log.beginReceipt(key, { ...meta, now: 2 })).toMatchObject({
			kind: 'existing',
			record: { status: 'committed', output: 'done' }
		});
		for (const field of ['contractVersion', 'action', 'paramsHash', 'inputHash'] as const) {
			expect(log.beginReceipt(key, { ...meta, [field]: 'different' })).toMatchObject({ kind: 'conflict' });
		}
		expect(log.beginReceipt({ ...key, mutationId: 'second' }, meta)).toEqual({ kind: 'started' });
		expect(log.getReceipt(key)).toBeUndefined();
		expect(log.stats().receiptCount).toBe(1);
	});
});

describe('kernel mutation preparation', () => {
	it('enforces the durable-outcome requirement even with a dynamically typed contract', () => {
		const jobs = collection('jobs', {
			...base,
			actions: (action) => ({
				start: action({ input: item, outcome: Schema.String, apply: (tx, data) => tx.put(data) })
			})
		});
		const mixed = contract({ notes, jobs });
		const dynamic: Contract<Record<string, AnyFeed>> = mixed;
		expect(() => new ServerKernel(dynamic, memoryLog())).toThrow(expect.objectContaining({ _tag: 'Protocol' }));
		expect(new ServerKernel(mixed, txLog()).log._tier).toBe('transactional');
	});

	it('reopens job and receipt state through the same storage adapter and fences retired namespaces', () => {
		const adapter = createMemoryTxLogAdapter();
		const first = txLog(adapter);
		const kernel = new ServerKernel(definition, first);
		const job: DurableJobRecord = {
			jobId: 'job',
			tenantId,
			feedName: 'notes',
			action: 'unsafe',
			paramsHash: 'p',
			status: 'pending',
			updatedAt: 0
		};
		first.putJob(job);
		const accepted = kernel.prepareMutation(writer, request, notes.actions.unsafe, 0);
		expect(accepted.kind).toBe('execute');
		if (accepted.kind !== 'execute') {
			throw new Error('Expected a new receipt');
		}
		kernel.finishMutation(accepted.key, { status: 'committed', jobId: job.jobId, now: 1 });
		const done = { ...job, status: 'done', outcome: 'ready', updatedAt: 2 } as const;
		first.putJob(done);
		const reopened = txLog(adapter);
		const restarted = new ServerKernel(definition, reopened);
		expect(reopened.getJob(tenantId, job.jobId)).toEqual(done);
		expect(reopened.getJob('another-tenant', job.jobId)).toBeUndefined();
		expect(restarted.prepareMutation(writer, { ...request, attempt: 2 }, notes.actions.unsafe, 3)).toMatchObject({
			kind: 'replay_committed',
			record: { jobId: job.jobId }
		});
		reopened.retireNamespace(tenantId, writer.clientNamespace);
		expect(reopened.isNamespaceRetired(tenantId, writer.clientNamespace)).toBe(true);
		expect(reopened.getReceipt(accepted.key)).toBeUndefined();
		expect(
			restarted.prepareMutation(writer, { ...request, mutationId: 'new' }, notes.actions.unsafe, 4)
		).toMatchObject({
			kind: 'reject',
			error: { _tag: 'Conflict', message: 'Retry horizon expired' }
		});
	});

	it('does not dispatch unsafe retries after a memory restart but allows safe ones', () => {
		const before = new ServerKernel(definition, memoryLog());
		const safe = { ...request, action: 'safe', mutationId: 'safe' };
		expect(before.prepareMutation(writer, request, notes.actions.unsafe, 0).kind).toBe('execute');
		expect(before.prepareMutation(writer, request, notes.actions.unsafe, 0).kind).toBe('in_flight');
		expect(before.prepareMutation(writer, safe, notes.actions.safe, 0).kind).toBe('execute');

		const after = new ServerKernel(definition, memoryLog());
		expect(after.prepareMutation(writer, { ...request, attempt: 2 }, notes.actions.unsafe, 1)).toMatchObject({
			kind: 'outcome_unknown',
			error: { _tag: 'OutcomeUnknown', retryable: false }
		});
		expect(after.prepareMutation(writer, { ...request, attempt: 3 }, notes.actions.unsafe, 2).kind).toBe(
			'outcome_unknown'
		);
		expect(after.prepareMutation(writer, { ...safe, attempt: 2 }, notes.actions.safe, 1).kind).toBe('execute');
	});
});

describe('kernel routing', () => {
	it('encodes one payload per window class, and sends mutation-only advances only to the writer', () => {
		const kernel = new ServerKernel(definition, memoryLog({ epoch: 'live' }));
		const first = connect(kernel, 'first', writer);
		const second = connect(kernel, 'second', { ...writer, actorId: 'reader', principalId: 'reader' });
		subscribe(kernel, 'first', sub('t1.1'), sub('t2.1'), sub('t3.1'), sub('t4.1', 'notes', 100));
		subscribe(kernel, 'second', sub('t5.1'));
		const broadcast = vi.spyOn(kernel.router, 'broadcastDelta');
		expect(kernel.publishCommit(commit)).toEqual({ seq: 1, epoch: 'live' });
		expect(broadcast).toHaveReturnedWith({ encodedPayloads: 2, connectionsWritten: 2, delivered: 5, evicted: 0 });
		const body = { epoch: 'live', fromExclusive: 0, throughInclusive: 1, ops: [upsert] };
		expect(first.lines.map(unpack)).toEqual([
			{ header: 't1.1@1,t2.1@1,t3.1@1', body },
			{ header: 't4.1@1', body }
		]);
		expect(second.lines.map(unpack)).toEqual([{ header: 't5.1@1', body }]);

		const otherNamespace = connect(kernel, 'other', { ...writer, clientNamespace: 'other' });
		subscribe(kernel, 'other', sub('t6.1'));
		kernel.publishCommit({
			...commit,
			ops: [{ op: 'advance', through: 2 }],
			writerNamespace: writer.clientNamespace,
			writerActorId: writer.actorId,
			mutationId: request.mutationId
		});
		expect(first.lines.slice(2).map(unpack)).toEqual(
			['t1.1@1,t2.1@1,t3.1@1', 't4.1@1'].map((header) => ({
				header,
				body: {
					epoch: 'live',
					fromExclusive: 1,
					throughInclusive: 2,
					ops: [{ op: 'advance', through: 2 }],
					includedMutations: [request.mutationId]
				}
			}))
		);
		expect(second.lines).toHaveLength(1);
		expect(otherNamespace.lines).toEqual([]);
	});

	it('delivers 8 KiB and 70 KiB broadcasts to 50,000 empty sockets with one encoding each', () => {
		const kernel = new ServerKernel(definition, memoryLog({ epoch: 'e' }));
		const count = 50_000;
		let writes = 0;
		let closed = 0;
		const sink: ConnectionSink = {
			writeCoalescedDelta() {
				writes++;
				return true;
			},
			writeFrame: () => true,
			writeHeartbeat: () => true,
			bufferedBytes: () => 0,
			close() {
				closed++;
			}
		};
		const spec = { ...sub('tab'), at: 0, epoch: 'e' };
		for (let i = 0; i < count; i++) {
			const id = String(i);
			kernel.handleHello(
				id,
				{ ...writer, principalId: id, clientNamespace: id },
				{ t: 'hello', v: PROTOCOL_VERSION, contractVersion: definition.version, term: 1, clientId: id },
				sink
			);
			kernel.handleSub(id, { t: 'sub', add: [spec] }, [{ ...spec, sourceScopes: [sourceScope] }], 0);
		}
		for (const [index, size] of [8 * 1024, 70 * 1024].entries()) {
			expect(
				kernel.router.broadcastDelta({
					sourceScope,
					epoch: 'e',
					fromExclusive: index,
					throughInclusive: index + 1,
					ops: [{ ...upsert, row: { ...row, title: 'x'.repeat(size) } }]
				})
			).toEqual({ delivered: count, connectionsWritten: count, encodedPayloads: 1, evicted: 0 });
		}
		expect(writes).toBe(count * 2);
		expect(closed).toBe(0);
	});

	it('reuses pre-encoded SSE bytes for matching targets while retaining multi-tab coalescing and legacy writes', () => {
		const kernel = new ServerKernel(definition, memoryLog({ epoch: 'live' }));
		const peers = ['first', 'second', 'multi', 'legacy'].map((id) =>
			connect(kernel, id, { ...writer, principalId: id })
		);
		const [first, second, multi, legacy] = peers.map((peer, index) => {
			const writes: Uint8Array[] = [];
			if (index < 3) {
				peer.conn.sink.writePreEncodedSse = (bytes) => {
					writes.push(bytes);
					return true;
				};
			}
			subscribe(kernel, peer.conn.connId, sub('tab'), ...(index === 2 ? [sub('other')] : []));
			return { ...peer, writes };
		});
		expect(
			kernel.router.broadcastDelta({
				sourceScope,
				epoch: 'live',
				fromExclusive: 0,
				throughInclusive: 1,
				ops: [upsert]
			})
		).toEqual({ delivered: 5, connectionsWritten: 4, encodedPayloads: 1, evicted: 0 });
		expect(first?.writes).toHaveLength(1);
		expect(first?.writes[0]).toBe(second?.writes[0]);
		const decoder = new TextDecoder();
		expect(decoder.decode(first?.writes[0])).toBe(`data: ${legacy?.lines[0]}\n\n`);
		expect(multi?.writes.map((bytes) => decoder.decode(bytes))).toEqual([
			`data: ${legacy?.lines[0]?.replace('tab@1', 'tab@1,other@1')}\n\n`
		]);

		for (const peer of peers) {
			subscribe(kernel, peer.conn.connId, sub('events', 'notices'));
		}
		expect(kernel.router.broadcastEvent(eventScope, 'live-event', 'café')).toEqual({ delivered: 4, evicted: 0 });
		expect(first?.writes).toHaveLength(2);
		expect(first?.writes[1]).toBe(second?.writes[1]);
		expect(first?.writes[1]).toBe(multi?.writes[1]);
		expect(JSON.parse(decoder.decode(first?.writes[1]).slice(6))).toEqual(legacy?.frames[0]);
	});

	it('encodes each SSE delta body once even after exhausting the frame cache', () => {
		const kernel = new ServerKernel(definition, memoryLog({ epoch: 'e' }));
		const write = vi.fn(() => true);
		for (let window = 1; window <= 8; window++) {
			for (let i = 0; i < 12; i++) {
				const id = `${window}-${i}`;
				const { conn } = connect(kernel, id, { ...writer, principalId: id });
				conn.sink.writePreEncodedSse = write;
				subscribe(kernel, id, sub(id, 'notes', window), ...(i % 2 ? [sub('events', 'notices')] : []));
			}
		}

		const encode = vi.spyOn(TextEncoder.prototype, 'encode');
		try {
			expect(
				kernel.router.broadcastDelta({
					sourceScope,
					epoch: 'e',
					fromExclusive: 0,
					throughInclusive: 1,
					ops: [{ ...upsert, row: { ...row, title: 'é'.repeat(70 * 1024) } }]
				})
			).toEqual({ delivered: 96, connectionsWritten: 96, encodedPayloads: 8, evicted: 0 });
			expect(encode.mock.calls.filter(([text]) => text?.startsWith('{"epoch":'))).toHaveLength(8);
			expect(write).toHaveBeenCalledTimes(96);
		} finally {
			encode.mockRestore();
		}
	});

	it.each([55, 101])('drops live events at %i queued bytes without evicting state subscriptions', (queued) => {
		const kernel = new ServerKernel(definition, memoryLog(), { maxPendingBytesPerConn: 100 });
		const peer = connect(kernel, 'peer', writer);
		subscribe(kernel, 'peer', sub('state'), sub('events', 'notices'));
		peer.bufferedBytes.mockReturnValue(queued);

		expect(kernel.router.broadcastEvent(eventScope, 'event', 'payload')).toEqual({ delivered: 0, evicted: 0 });
		expect(peer.frames).toEqual([]);
		expect(peer.close).not.toHaveBeenCalled();

		peer.bufferedBytes.mockReturnValue(0);
		kernel.publishCommit(commit);
		expect(peer.lines.map((line) => unpack(line).header)).toEqual(['state@1']);
		expect(kernel.router.broadcastEvent(eventScope, 'event', 'payload')).toEqual({ delivered: 1, evicted: 0 });
	});

	it('drops events that exceed the shared backlog budget or lose eligibility during sampling', () => {
		const kernel = new ServerKernel(definition, memoryLog(), { maxGlobalPendingBytes: 150 });
		const busy = connect(kernel, 'busy', { ...writer, clientNamespace: 'busy' });
		const peer = connect(kernel, 'peer', writer);
		subscribe(kernel, 'peer', sub('state'), sub('events', 'notices'));

		busy.bufferedBytes.mockReturnValue(120);
		expect(kernel.tickHeartbeat()).toEqual({ sent: 2, evicted: 0 });
		expect(kernel.router.broadcastEvent(eventScope, 'event', 'payload')).toEqual({ delivered: 0, evicted: 0 });

		busy.bufferedBytes.mockReturnValue(0);
		kernel.tickHeartbeat();
		peer.bufferedBytes.mockImplementationOnce(() => {
			kernel.router.removeSub('peer', 'events', 1);
			return 0;
		});
		expect(kernel.router.broadcastEvent(eventScope, 'event', 'payload')).toEqual({ delivered: 0, evicted: 0 });
		expect(peer.frames).toEqual([]);
		expect(peer.close).not.toHaveBeenCalled();
		kernel.publishCommit(commit);
		expect(peer.lines.map((line) => unpack(line).header)).toEqual(['state@1']);
	});

	it.each([false, true])('rechecks delta recipients after the queue callback (coalesced: %s)', (coalesced) => {
		const kernel = new ServerKernel(definition, memoryLog());
		const peer = connect(kernel, 'peer', writer);
		subscribe(kernel, 'peer', sub('removed'), ...(coalesced ? [sub('remaining')] : []));
		peer.bufferedBytes.mockImplementationOnce(() => {
			kernel.router.removeSub('peer', 'removed', 1);
			return 0;
		});

		kernel.publishCommit(commit);
		expect(peer.lines.map((line) => unpack(line).header)).toEqual(coalesced ? ['remaining@1'] : []);
		expect(peer.close).not.toHaveBeenCalled();
	});

	it('omits exhausted tabs, recovers their journal suffix on credit, and evicts slow transports', () => {
		const kernel = new ServerKernel(definition, memoryLog(), { defaultCredit: 1, maxPendingBytesPerConn: 1024 });
		const good = connect(kernel, 'good', writer);
		const slow = connect(kernel, 'slow', { ...writer, principalId: 'slow', clientNamespace: 'slow' });
		subscribe(kernel, 'good', sub('exhausted'), sub('healthy'));
		subscribe(kernel, 'slow', sub('lagging'), sub('actor', ACTOR_FEED_NAME));
		kernel.publishCommit(commit);
		kernel.handleCredit('good', { t: 'credit', items: [{ subId: 'healthy', gen: 1, add: 1 }] }, 0);
		slow.bufferedBytes.mockReturnValue(1025);
		kernel.publishCommit({ ...commit, ops: [{ ...upsert, rev: 2 }] });
		expect(good.lines.map((line) => unpack(line).header)).toEqual(['exhausted@1,healthy@1', 'healthy@1']);
		expect(good.conn.subs.get('exhausted')).toMatchObject({ credit: 0, lastSeq: 1, pendingThrough: 2 });
		expect(slow.close).toHaveBeenCalledExactlyOnceWith('slow_reader');
		expect(slow.lines).toHaveLength(1);
		expect(slow.conn.subs.size).toBe(0);
		expect(kernel.router.stats()).toEqual({
			connections: 1,
			subscriptions: 2,
			scopeKeys: 1,
			principalKeys: 1,
			actorKeys: 0
		});
		expect(kernel.router.winningTerms.size).toBe(2);
		expect([...(kernel.router.scopeIndex.get(sourceScope) ?? [])]).toEqual([...good.conn.subs.values()]);

		kernel.handleCredit('good', { t: 'credit', items: [{ subId: 'exhausted', gen: 1, add: 1 }] }, 0);
		expect(good.lines.slice(2).map(unpack)).toEqual([
			{
				header: 'exhausted@1',
				body: {
					epoch: kernel.log.epoch,
					fromExclusive: 1,
					throughInclusive: 2,
					ops: [{ ...upsert, rev: REVISION_STRIDE + 1 }]
				}
			}
		]);
	});

	it('revokes the scoped subscriptions immediately without stopping other principals', () => {
		const kernel = new ServerKernel(definition, memoryLog());
		const revoked = connect(kernel, 'revoked', writer);
		const other = connect(kernel, 'other', { ...writer, principalId: 'other' });
		subscribe(kernel, 'revoked', sub('private'), sub('projection', 'picked'), sub('notices', 'notices'));
		subscribe(kernel, 'other', sub('still-live'));
		kernel.revokeScope(writer.principalId, sourceScope, 'access removed');
		expect(revoked.frames).toEqual(
			['private', 'projection'].map((subId) => ({
				t: 'revoked',
				subId,
				gen: 1,
				scope: sourceScope,
				reason: 'access removed'
			}))
		);
		expect([...revoked.conn.subs.keys()]).toEqual(['notices']);
		expect([...(kernel.router.scopeIndex.get(sourceScope) ?? [])]).toEqual([...other.conn.subs.values()]);
		expect(() => kernel.handleSub('revoked', { t: 'sub' }, [], 0, 0)).toThrow(
			expect.objectContaining({ _tag: 'Revoked' })
		);
		kernel.publishCommit(commit);
		expect(revoked.lines).toEqual([]);
		expect(other.lines.map((line) => unpack(line).header)).toEqual(['still-live@1']);
	});

	it('fences the old leader when a higher term registers for the same browser session', () => {
		const kernel = new ServerKernel(definition, memoryLog());
		const first = connect(kernel, 'first', writer);
		subscribe(kernel, 'first', sub('stale'));
		const second = connect(kernel, 'second', writer, 2);
		expect(first.close).toHaveBeenCalledExactlyOnceWith('stale_leader');
		expect(kernel.router.isTermValid(first.conn)).toBe(false);
		expect(() => kernel.validateTerm('first')).toThrow(expect.objectContaining({ _tag: 'Conflict' }));
		expect(() => kernel.handleAck('first', { t: 'ack', items: [] })).toThrow(
			expect.objectContaining({ _tag: 'Conflict' })
		);
		expect(() => connect(kernel, 'late', writer, 1)).toThrow(expect.objectContaining({ _tag: 'Conflict' }));
		expect(kernel.validateTerm('second')).toBe(second.conn);
		subscribe(kernel, 'second', sub('current'));
		kernel.publishCommit(commit);
		expect(first.lines).toEqual([]);
		expect(second.lines.map((line) => unpack(line).header)).toEqual(['current@1']);
	});

	it('reverse-routes picked and filtered mapped rows, plus credit-free domain and actor events', () => {
		const kernel = new ServerKernel(definition, memoryLog());
		const first = connect(kernel, 'first', writer);
		const other = connect(kernel, 'other', { ...writer, actorId: 'other', principalId: 'other' });
		subscribe(
			kernel,
			'first',
			sub('pick', 'picked'),
			sub('map', 'mapped'),
			sub('event', 'notices'),
			sub('actor', ACTOR_FEED_NAME)
		);
		subscribe(kernel, 'other', sub('actor', ACTOR_FEED_NAME));
		const event = first.conn.subs.get('event');
		const actor = first.conn.subs.get('actor');
		expect(event?.credit).toBeGreaterThan(0);
		expect(actor?.credit).toBeGreaterThan(0);
		const credit = kernel.limits.defaultCredit;
		const hidden = { ...upsert, key: 'b', row: { ...row, id: 'b', visible: false } };
		kernel.publishCommit({
			...commit,
			ops: [upsert, hidden],
			events: [{ sourceScope: eventScope, eventId: 'created', payload: 'note created' }]
		});
		expect(kernel.publishActorEvent(tenantId, writer.actorId, 'private')).toEqual({ delivered: 1, evicted: 0 });
		const keyFor = (key: string) => JSON.stringify([sourceScope, key]);
		expect(first.lines.map(unpack)).toMatchObject([
			{
				header: 'pick@1',
				body: {
					ops: [
						{ op: 'upsert', key: keyFor('a'), row: { title: 'hello' }, rev: 1, sourceScope },
						{ op: 'upsert', key: keyFor('b'), row: { title: 'hello' }, rev: 1, sourceScope }
					]
				}
			},
			{
				header: 'map@1',
				body: {
					ops: [
						{ op: 'upsert', key: 'a', row: 'HELLO', rev: 1, sourceScope },
						{ op: 'remove', key: 'b', rev: 1, sourceScope }
					]
				}
			}
		]);
		expect(first.frames).toEqual([
			{ t: 'event', subId: 'event', gen: 1, eventId: 'created', payload: 'note created' },
			{ t: 'event', subId: 'actor', gen: 1, eventId: expect.any(String), payload: 'private' }
		]);
		expect(event?.credit).toBe(credit);
		expect(actor?.credit).toBe(credit);
		expect(other.frames).toEqual([]);
		expect(other.lines).toEqual([]);
	});

	it('reclaims all connection and subscription indexes after 2,000 disconnects', () => {
		const count = 2000;
		const kernel = new ServerKernel(definition, memoryLog(), { maxConnectionsPerPrincipal: count });
		const peers = Array.from({ length: count }, (_, i) => {
			const id = String(i);
			const peer = connect(kernel, id, { ...writer, clientNamespace: id });
			subscribe(kernel, id, sub('notes'), sub('actor', ACTOR_FEED_NAME));
			return peer;
		});
		expect(kernel.router.stats()).toEqual({
			connections: count,
			subscriptions: 2 * count,
			scopeKeys: 1,
			principalKeys: 1,
			actorKeys: 1
		});
		const broadcast = vi.spyOn(kernel.router, 'broadcastDelta');
		kernel.publishCommit(commit);
		expect(broadcast).toHaveReturnedWith({
			delivered: count,
			connectionsWritten: count,
			encodedPayloads: 1,
			evicted: 0
		});
		expect(kernel.tickHeartbeat(0)).toEqual({ sent: count, evicted: 0 });
		for (const peer of peers) {
			expect(peer.lines).toHaveLength(1);
			expect(peer.writeHeartbeat).toHaveBeenCalledOnce();
			kernel.router.removeConnection(peer.conn.connId);
			expect(peer.conn.subs.size).toBe(0);
		}
		expect(kernel.router.stats()).toEqual({
			connections: 0,
			subscriptions: 0,
			scopeKeys: 0,
			principalKeys: 0,
			actorKeys: 0
		});
		expect(kernel.router.winningTerms.size).toBe(count);
		expect(kernel.publishActorEvent(tenantId, writer.actorId, 'after disconnect').delivered).toBe(0);
		expect(kernel.tickHeartbeat(0)).toEqual({ sent: 0, evicted: 0 });
	});
});

describe('snapshot cut', () => {
	it.each([
		['memory', () => memoryLog()],
		['transactional', () => txLog()]
	] as const)('replays %s direct commits over a positioned snapshot', (_tier, makeLog) => {
		const kernel = new ServerKernel(definition, makeLog());
		kernel.publishCommit(commit);
		const updated = { ...row, title: 'updated' };
		kernel.publishCommit({ ...commit, ops: [{ ...upsert, rev: 2, row: updated }] });

		expect(
			kernel.finalizeSnapshot(
				tenantId,
				'notes',
				scopeKey,
				{
					at: 1,
					items: [{ key: row.id, rev: REVISION_STRIDE, row }]
				},
				undefined,
				{ now: 0 }
			)
		).toMatchObject({
			at: 2,
			items: [{ key: row.id, rev: REVISION_STRIDE + 1, row: updated }]
		});
	});

	it('applies all 40 commits after the snapshot cut, preserving revisions and writer-only finality', () => {
		const kernel = new ServerKernel(definition, memoryLog({ epoch: 'journal' }));
		for (let at = 1; at <= 10; at++) {
			kernel.publishCommit({ ...commit, ops: [{ op: 'advance', through: at }], now: at });
		}
		const groups = [0, 1, 2, 3, 4];
		const snapshot: PositionedSnapshot = {
			at: 10,
			epoch: 'journal',
			items: groups.flatMap((i) => [
				{ key: `text-${i}`, row: { body: 'a' }, rev: 10 * REVISION_STRIDE, textGenerations: { body: 1 } },
				{ key: `remove-${i}`, row: null, rev: 10 * REVISION_STRIDE }
			]),
			attached: { labels: groups.map((i) => ({ key: `remove-${i}`, row: null, rev: 10 * REVISION_STRIDE })) },
			includedMutations: ['already-in-cut']
		};
		for (const i of groups) {
			const rev = 11 + i * 8;
			const ops: DeltaOp[] = [
				{ op: 'upsert', key: `new-${i}`, row: i, rev },
				{ op: 'remove', key: `remove-${i}`, rev: rev + 1 },
				{ op: 'append', key: `text-${i}`, field: 'body', textGen: 1, baseOffset: 1, chunk: 'b', rev: rev + 2 },
				{ op: 'attachUpsert', kind: 'labels', key: `new-${i}`, row: i, rev: rev + 3 },
				{ op: 'attachRemove', kind: 'labels', key: `remove-${i}`, rev: rev + 4 },
				{
					op: 'append',
					key: `text-${i}`,
					field: 'body',
					textGen: 1,
					baseOffset: 2,
					chunk: String(i),
					rev: rev + 5
				},
				{ op: 'upsert', key: `tail-${i}`, row: i, rev: rev + 6 },
				{ op: 'upsert', key: `tail-${i}`, row: 'latest', rev: rev + 5 }
			];
			for (const [offset, op] of ops.entries()) {
				const seq = rev + offset;
				expect(
					kernel.publishCommit({
						...commit,
						ops: [op],
						now: seq,
						mutationId: `m-${seq}`,
						writerNamespace: offset === 1 ? 'other' : writer.clientNamespace,
						writerActorId: offset === 2 ? 'other' : offset === 3 ? undefined : writer.actorId
					})
				).toEqual({ epoch: 'journal', seq });
			}
		}
		const result = kernel.finalizeSnapshot(tenantId, 'notes', scopeKey, snapshot, writer.clientNamespace, {
			actorId: writer.actorId,
			now: 50
		});
		expect(result).toEqual({
			at: 50,
			epoch: 'journal',
			items: [
				...groups.map((i) => ({
					key: `text-${i}`,
					row: { body: `ab${i}` },
					rev: (15 + i * 8) * REVISION_STRIDE + 1,
					textGenerations: { body: 1 }
				})),
				...groups.flatMap((i) => [
					{ key: `new-${i}`, row: i, rev: (10 + i * 8) * REVISION_STRIDE + 1 },
					{ key: `tail-${i}`, row: 'latest', rev: (17 + i * 8) * REVISION_STRIDE + 1 }
				])
			],
			attached: {
				labels: groups.map((i) => ({ key: `new-${i}`, row: i, rev: (13 + i * 8) * REVISION_STRIDE + 1 }))
			},
			includedMutations: groups.flatMap((i) => [11, 15, 16, 17, 18].map((seq) => `m-${seq + i * 8}`))
		});
		expect(() => kernel.finalizeSnapshot(tenantId, 'notes', scopeKey, { ...snapshot, at: 51 })).toThrow(
			expect.objectContaining({ _tag: 'Protocol' })
		);
	});
});

describe('server kernel fences', () => {
	it('orders catch-up after the result, separates ACK from sent progress, and ignores duplicate grants', () => {
		const kernel = new ServerKernel(definition, memoryLog(), { defaultCredit: 1 });
		const { conn, lines } = connect(kernel, 'conn', writer);
		const apply = (spec: SubAddSpec) =>
			kernel.handleSub('conn', { t: 'sub', add: [spec] }, [{ ...spec, sourceScopes: [sourceScope] }], 0);
		const spec = sub('tab');
		expect(apply(spec).frame.results[0]?.status).toBe('snapshot_required');
		kernel.publishCommit(commit);
		expect(lines).toEqual([]);
		expect(kernel.confirmSnapshotCut('conn', 'tab', 1, 'stale', 0, 0)).toBe(false);
		expect(kernel.confirmSnapshotCut('conn', 'tab', 1, kernel.log.epoch, 0, 0)).toBe(true);
		expect(lines.map((line) => unpack(line).body.throughInclusive)).toEqual([1]);
		kernel.publishCommit({ ...commit, ops: [{ ...upsert, rev: 2 }] });
		kernel.publishCommit({ ...commit, ops: [{ ...upsert, rev: 3 }] });

		const { catchUp, frame } = apply({ ...spec, gen: 2, at: 1, epoch: kernel.log.epoch });
		expect(frame.results[0]?.status).toBe('resumed');
		const credit = { t: 'credit', items: [{ subId: 'tab', gen: 2, add: 1, grantSeq: 1 }] } as const;
		kernel.handleCredit('conn', credit, 0);
		kernel.handleCredit('conn', credit, 0);
		expect(lines).toHaveLength(1);
		kernel.flushCatchUp('conn', catchUp, 0);
		kernel.handleAck('conn', { t: 'ack', items: [{ subId: 'tab', gen: 2, seq: 2 }] });
		expect(lines.map((line) => unpack(line).body.throughInclusive)).toEqual([1, 2, 3]);
		expect(conn.subs.get('tab')).toMatchObject({ sentSeq: 3, ackSeq: 2, credit: 0, state: 'live' });
	});

	it('keeps leader and subscription generation fences through removal', () => {
		const kernel = new ServerKernel(definition, memoryLog());
		connect(kernel, 'winner', writer, 3);
		expect(() => connect(kernel, 'equal', writer, 3)).toThrow();
		kernel.router.removeConnection('winner');
		expect(kernel.router.stats().connections).toBe(0);
		expect(() => connect(kernel, 'old', writer, 2)).toThrow();
		connect(kernel, 'resumed', writer, 3);
		const target = sub('tab');
		kernel.handleSub('resumed', { t: 'sub', remove: [target] }, [], 0);
		const late = kernel.handleSub(
			'resumed',
			{ t: 'sub', add: [target] },
			[{ ...target, sourceScopes: [sourceScope] }],
			0
		);
		expect(late.frame.results[0]?.status).toBe('denied');
	});

	it('clears queued data before revocation and resets remaining subscriptions after a queue purge', () => {
		const kernel = new ServerKernel(definition, memoryLog());
		const peer = connect(kernel, 'peer', writer);
		subscribe(kernel, 'peer', sub('private'), sub('events', 'notices'));
		peer.bufferedBytes.mockReturnValue(100);
		kernel.revokeScope(writer.principalId, sourceScope);
		expect(peer.clearPending).toHaveBeenCalledOnce();
		expect(peer.frames.map(({ t }) => t)).toEqual(['revoked', 'reset']);
		expect(peer.conn.subs.size).toBe(0);
	});

	it('splits oversized recipient headers without charging drained frames', () => {
		const kernel = new ServerKernel(definition, memoryLog({ epoch: 'e' }));
		const bodyBytes = JSON.stringify({ epoch: 'e', fromExclusive: 0, throughInclusive: 1, ops: [upsert] }).length;
		const peer = connect(kernel, 'peer', writer, 1, bodyBytes + 10);
		subscribe(kernel, 'peer', sub('aaaa'), sub('bbbb'), sub('cccc'));
		kernel.publishCommit(commit);
		expect(peer.lines.map((line) => unpack(line).header)).toEqual(['aaaa@1', 'bbbb@1', 'cccc@1']);
		expect(peer.bufferedBytes).toHaveBeenCalledTimes(6);
		expect(peer.frames).toEqual([]);
	});

	it('enforces actual aggregate backlog, including bytes queued by a write, without evicting empty sockets', () => {
		const kernel = new ServerKernel(definition, memoryLog({ epoch: 'e' }), { maxGlobalPendingBytes: 250 });
		const peers = ['one', 'two', 'three'].map((clientNamespace) => {
			const peer = connect(kernel, clientNamespace, { ...writer, clientNamespace });
			subscribe(kernel, clientNamespace, sub('tab'));
			return peer;
		});
		peers[0]!.bufferedBytes.mockReturnValueOnce(0).mockReturnValue(200);
		peers[1]!.bufferedBytes.mockReturnValue(100);
		kernel.publishCommit(commit);
		expect(peers.map((peer) => peer.lines.length)).toEqual([1, 0, 1]);
		expect(peers[1]?.close).toHaveBeenCalledExactlyOnceWith('slow_reader');
	});

	it('bounds source replay and applies each wake once through a reopened adapter', () => {
		const adapter = createMemoryTxLogAdapter({ epoch: 'e', maxReceipts: 2 });
		const log = txLog(adapter);
		log.append(commit);
		expect(log.applyWake?.('wake', commit)).toMatchObject({
			applied: true,
			entry: { seq: 2, ops: [{ rev: REVISION_STRIDE + 1 }] }
		});
		expect(txLog(adapter).applyWake?.('wake', commit)).toEqual({ applied: false });
		const otherSource = makeSourceScope(tenantId, 'notes', { board: 'another' });
		log.append({ ...commit, sourceScope: otherSource, scopeKey: makeScopeKey('notes', { board: 'another' }) });
		log.append(commit);
		expect(log.replaySources?.(tenantId, [otherSource, sourceScope], 'e', 0, 0, 2)).toMatchObject({
			ok: true,
			head: 4,
			entries: [{ seq: 1 }, { seq: 2 }]
		});
	});

	it('prioritizes unsafe retry safety and releases write slots after a receipt failure', () => {
		const log = memoryLog({ maxAgeMs: 10, maxReceipts: 1 });
		const kernel = new ServerKernel(definition, log, { maxPendingWritesPerPrincipal: 1 });
		const accepted = kernel.prepareMutation(writer, request, notes.actions.unsafe, 0);
		expect(accepted.kind).toBe('execute');
		if (accepted.kind !== 'execute') {
			throw new Error('Expected a write slot');
		}
		const next = { ...request, mutationId: 'another' };
		expect(kernel.prepareMutation(writer, { ...next, attempt: 2 }, notes.actions.unsafe, 1).kind).toBe(
			'outcome_unknown'
		);
		expect(() =>
			kernel.finishMutation(accepted.key, { status: 'committed', output: 'x'.repeat(17 * 1024 * 1024), now: 1 })
		).toThrow(expect.objectContaining({ _tag: 'OutcomeUnknown' }));
		expect(log.getReceipt(accepted.key)).toMatchObject({ status: 'failed', error: { _tag: 'OutcomeUnknown' } });
		expect(kernel.prepareMutation(writer, next, notes.actions.unsafe, 11).kind).toBe('execute');
		expect(log.getReceipt(accepted.key)).toBeUndefined();
	});

	it('rejects fractional revisions and refuses to append beyond the safe log cut', () => {
		const log = memoryLog();
		expect(() => log.append({ ...commit, ops: [{ ...upsert, rev: 0.5 }] })).toThrow(
			expect.objectContaining({ _tag: 'Protocol' })
		);
		expect(log.head(tenantId)).toBe(0);

		let head = MAX_SAFE_LOG_SEQ - 1;
		const append = vi.fn((input: AppendLogInput) => ({ ...input, seq: ++head, epoch: log.epoch, ts: 0, bytes: 0 }));
		const wake = vi.fn((_id: string, input: AppendLogInput) => ({ applied: true, entry: append(input) }));
		const durable = txLog({ ...createMemoryTxLogAdapter(), head: () => head, append, applyWake: wake });
		expect(durable.applyWake?.('last', commit)).toMatchObject({
			applied: true,
			entry: { seq: MAX_SAFE_LOG_SEQ, ops: [{ rev: (MAX_SAFE_LOG_SEQ - 1) * REVISION_STRIDE + 1 }] }
		});
		expect(() => durable.applyWake?.('overflow', commit)).toThrow(
			expect.objectContaining({ _tag: 'Unavailable', message: 'Log sequence limit reached' })
		);
		expect(() => durable.append(commit)).toThrow(
			expect.objectContaining({ _tag: 'Unavailable', message: 'Log sequence limit reached' })
		);
		expect(append).toHaveBeenCalledOnce();
		expect(wake).toHaveBeenCalledOnce();
	});

	it('keeps text generation metadata across a journal upsert and rejects ambiguous bounded cuts', () => {
		const kernel = new ServerKernel(definition, memoryLog());
		kernel.publishCommit({
			...commit,
			ops: [
				{
					...upsert,
					row: { title: 'first' },
					rev: 1,
					textGenerations: { title: 2 }
				}
			]
		});
		kernel.publishCommit({
			...commit,
			ops: [
				{ op: 'append', key: 'a', field: 'title', textGen: 1, baseOffset: 0, chunk: 'stale', rev: 2 },
				{ op: 'append', key: 'a', field: 'title', textGen: 2, baseOffset: 5, chunk: ' text', rev: 3 }
			]
		});
		expect(
			kernel.finalizeSnapshot(tenantId, 'notes', scopeKey, { at: 0, items: [] }, undefined, { now: 0 }).items
		).toEqual([
			{ key: 'a', row: { title: 'first text' }, rev: REVISION_STRIDE + 2, textGenerations: { title: 2 } }
		]);
		expect(() =>
			kernel.finalizeSnapshot(
				tenantId,
				'notes',
				scopeKey,
				{ at: 0, items: [], range: { from: ['a'] } },
				undefined,
				{ now: 0 }
			)
		).toThrow(expect.objectContaining({ _tag: 'Conflict' }));
		expect(kernel.log.replay(tenantId, 'notes', scopeKey, kernel.log.epoch, 0, 0, 1)).toMatchObject({
			entries: [{ ops: [{ rev: 1 }] }]
		});
	});

	it('projects transformed decoded values and replays only rows matching the snapshot query and range', async () => {
		const value = defineCodec<string, { title: string }>({
			decode: (title) => ({ title }),
			encode: ({ title }) => title
		});
		const source = collection('source', { params: paramsSchema, item: value, key: (item) => item.title });
		const view = lens('view', { from: source, params: paramsSchema, pick: ['title'] });
		const encode = vi.fn(async (decoded: { title: string }) => decoded.title);
		const output = await projectLensFromDecoded(view, sourceScope, [upsert], encode);
		expect(output).toMatchObject([{ row: 'hello' }]);
		expect(encode).toHaveBeenCalledExactlyOnceWith({ title: 'hello' });

		const kernel = new ServerKernel(definition, memoryLog());
		kernel.publishCommit({
			...commit,
			ops: [
				{ ...upsert, sortKey: ['b'] },
				{ ...upsert, key: 'hidden', row: { ...row, visible: false }, sortKey: ['b'] },
				{ ...upsert, key: 'outside', sortKey: ['z'] }
			]
		});
		const result = kernel.finalizeSnapshot(
			tenantId,
			'notes',
			scopeKey,
			{ at: 0, items: [], range: { to: ['b'] } },
			undefined,
			{ query: { visible: true }, now: 0 }
		);
		expect(result.items.map(({ key }) => key)).toEqual(['a']);
	});
});
