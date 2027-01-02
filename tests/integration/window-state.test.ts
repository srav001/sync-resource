import { Schema } from 'effect';
import { createMemo, createRoot } from 'solid-js';
import { expect, expectTypeOf, it, vi } from 'vite-plus/test';

import { isValidCachedWindowRecord, recordFingerprint } from '../../src/client/cache-scheduler.ts';
import { connect, createMemoryMultiTabBus, DecodedActionError, memoryCacheAdapter } from '../../src/client/core.ts';
import type {
	CacheAdapter,
	CachedWindowRecord,
	ConnectOptions,
	StreamHandlers,
	SyncTransport
} from '../../src/client/core.ts';
import { effectClientCodecAdapter } from '../../src/client/effect.ts';
import type { WindowDataState as EffectDataState } from '../../src/client/effect.ts';
import { useValue, useWindow } from '../../src/client/solid.ts';
import type { SolidLensWindow, SolidWindow, WindowDataState } from '../../src/client/solid.ts';
import { collection, contract, lens, value } from '../../src/contract/index.ts';
import {
	DEFAULT_MAX_FRAME_BYTES,
	encodeWireFrame,
	PROTOCOL_VERSION,
	stableJson,
	syncError
} from '../../src/shared/index.ts';
import type { JsonValue, ResFrame, ServerWireFrame, SnapshotReqFrame, SubAddSpec } from '../../src/shared/index.ts';

// EDGE_CASE: Use the reactive Solid entry in Node instead of the SSR entry.
vi.mock('solid-js', () => vi.importActual('solid-js/dist/solid.js'));

const params = { board: 'main' };
const board = Schema.Struct({ board: Schema.String });
const items = collection('items', {
	params: board,
	item: Schema.Struct({ id: Schema.String }),
	key: (row) => row.id,
	meta: Schema.Number
});
const index = lens('index', { from: items, params: board, pick: ['id'] });
const setting = value('setting', { params: board, item: Schema.NullOr(Schema.String) });
const definition = contract({ items, index, setting });
const epoch = 'first';
const row = { key: 'a', rev: 0, row: { id: 'a' } };
const reader = 'reader';

function deferred<T>() {
	let resolve!: (value: T) => void;
	const promise = new Promise<T>((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

function wire(contractVersion = definition.version) {
	let stream: StreamHandlers | undefined;
	const send = (frame: ServerWireFrame) => stream?.onLine(encodeWireFrame(frame));
	const adds: SubAddSpec[] = [];
	const reads: { req: SnapshotReqFrame; signal?: AbortSignal; resolve: (frame: ResFrame) => void }[] = [];
	const transport = {
		kind: 'httpSse',
		connectStream: vi.fn<SyncTransport['connectStream']>((hello, handlers) => {
			stream = handlers;
			send({
				t: 'welcome',
				v: PROTOCOL_VERSION,
				term: hello.term ?? 0,
				sessionGen: hello.sessionGen ?? 0,
				sessionId: 'test',
				contractVersion,
				defaultCredit: 16,
				maxFrameBytes: DEFAULT_MAX_FRAME_BYTES,
				heartbeatMs: 1000
			});
			return {
				async sendControl(frames) {
					for (const frame of frames) {
						if (frame.t === 'sub') {
							adds.push(...(frame.add ?? []));
						}
					}
					return [];
				},
				close() {
					stream = undefined;
				}
			};
		}),
		snapshot(req, signal) {
			const { promise, resolve } = deferred<ResFrame>();
			reads.push({ req, signal, resolve });
			return promise;
		},
		async action() {
			throw new Error('Unexpected action');
		},
		async jobStatus() {
			throw new Error('Unexpected job lookup');
		}
	} satisfies SyncTransport;
	const result = (sub: SubAddSpec, status: 'snapshot_required' | 'resumed', position = epoch) =>
		send({ t: 'subResult', results: [{ subId: sub.subId, gen: sub.gen, status, epoch: position, at: 0 }] });
	const advance = ({ subId, gen }: SubAddSpec, from: number, to: number) =>
		send({
			t: 'delta',
			subId,
			gen,
			epoch,
			fromExclusive: from,
			throughInclusive: to,
			ops: [{ op: 'advance', through: to }]
		});
	const revoke = ({ subId, gen, feed }: SubAddSpec) => send({ t: 'revoked', subId, gen, scope: feed });
	const reset = (sub: SubAddSpec) => send({ t: 'reset', subId: sub.subId, gen: sub.gen, reason: 'manual' });
	const snapshot = (req: number, data: JsonValue = { items: [row] }, at = 0, position = epoch) => {
		const read = reads[req]!;
		read.resolve({ t: 'res', ok: true, reqId: read.req.reqId, epoch: position, at, data });
	};
	const fail = (req: number, error: ReturnType<typeof syncError>) => {
		const read = reads[req]!;
		read.resolve({ t: 'res', ok: false, reqId: read.req.reqId, error: error.toWire() });
	};
	return { transport, send, adds, reads, result, advance, revoke, reset, snapshot, fail };
}

function app(w: ReturnType<typeof wire>, options?: Partial<ConnectOptions>) {
	return connect(definition, {
		transport: w.transport,
		codecs: effectClientCodecAdapter,
		principalKey: reader,
		multiTab: false,
		...options
	});
}

function lastAdd(adds: readonly SubAddSpec[], match: (add: SubAddSpec) => boolean): SubAddSpec {
	for (let i = adds.length - 1; i >= 0; i--) {
		if (match(adds[i]!)) {
			return adds[i]!;
		}
	}
	throw new Error('Expected matching sub add');
}

async function seed(
	cache: CacheAdapter,
	feedName: string,
	rows: readonly { key: string; rev: number; row: JsonValue }[],
	limit?: number,
	checkpoint = 0,
	accessGen = 0
) {
	const scopeKey = feedName + '\0' + stableJson(params);
	const queryKey = stableJson([null, limit ?? null, null]);
	const key = stableJson([reader, scopeKey, queryKey]);
	const byKey: Record<string, Omit<(typeof rows)[number], 'key'>> = {};
	for (const { key, ...entry } of rows) {
		byKey[key] = entry;
	}
	const record: CachedWindowRecord = {
		contractVersion: definition.version,
		principalKey: reader,
		feedName,
		scopeKey,
		queryKey,
		epoch,
		checkpoint,
		accessGen,
		ids: rows.map(({ key }) => key),
		rows: byKey,
		range: {},
		next: 'end'
	};
	const permit = (await cache.readForOpen?.(key, record))?.permit;
	expect(await cache.saveAtomic(key, record, definition.version, permit)).toBe(true);
	return { key, record };
}

it.each([
	{ rows: [row], resume: false },
	{ rows: [], resume: false },
	{ rows: [], resume: true }
])('reports cached collection coverage at checkpoint zero ($rows, resume: $resume)', async ({ rows, resume }) => {
	const cache = memoryCacheAdapter();
	await seed(cache, 'items', rows);
	const w = wire();
	const client = app(w, { cache });
	using _control = client.$client;
	using window = client.items(params).window();
	const seen = vi.fn(() => [window.dataState(), window.status()]);
	window.subscribeIds(seen);
	expect([window.ids(), window.dataState(), window.status()]).toEqual([[], 'none', 'loading']);
	await expect.poll(() => w.adds[0]).toMatchObject({ at: 0, epoch });
	expect([window.ids(), window.dataState(), window.status()]).toEqual([
		rows.map(({ key }) => key),
		'cached',
		'loading'
	]);
	w.result(w.adds[0]!, resume ? 'resumed' : 'snapshot_required');
	if (!resume) {
		await expect.poll(() => w.reads.length).toBe(1);
		expect([window.ids(), window.dataState(), window.status()]).toEqual([
			rows.map(({ key }) => key),
			'cached',
			'repairing'
		]);
		w.snapshot(0, { items: rows });
	}
	await expect.poll(() => seen.mock.results.at(-1)?.value).toEqual(['live', 'live']);
	expect(seen.mock.results.map(({ value }) => value)).toEqual(
		resume
			? [
					['cached', 'loading'],
					['live', 'live']
				]
			: [
					['cached', 'loading'],
					['cached', 'repairing'],
					['live', 'live']
				]
	);
	expect(w.reads).toHaveLength(resume ? 0 : 1);
});

it.each(['saved', null, undefined])('hydrates a value of %s and notifies on view-only transitions', async (data) => {
	const cache = memoryCacheAdapter();
	await seed(cache, 'setting', data === undefined ? [] : [{ key: '$value', rev: 0, row: data }]);
	const w = wire();
	const client = app(w, { cache });
	using _control = client.$client;
	using handle = client.setting(params).open();
	const seen = vi.fn(() => [handle.value(), handle.dataState(), handle.status(), handle.error()?._tag]);
	handle.subscribe(seen);
	expect(handle.value()).toBeUndefined();
	expect(handle.dataState()).toBe('none');
	await expect.poll(() => w.adds[0]?.at).toBe(0);
	expect(seen.mock.results.at(-1)?.value).toEqual([data, 'cached', 'loading', undefined]);
	w.result(w.adds[0]!, 'resumed');
	await expect.poll(() => seen.mock.results.at(-1)?.value).toEqual([data, 'live', 'live', undefined]);
	const failure = syncError('Unavailable', 'Value read failed');
	const refresh = handle.refresh();
	const reject = expect(refresh).rejects.toMatchObject({ _tag: 'Unavailable' });
	await expect.poll(() => w.reads.length).toBe(1);
	w.fail(0, failure);
	await reject;
	expect(seen.mock.results.at(-1)?.value).toEqual([data, 'live', 'live', 'Unavailable']);
	w.send({ t: 'revoked', subId: w.adds[0]!.subId, gen: w.adds[0]!.gen, scope: 'setting', reason: 'Session ended' });
	await expect.poll(() => seen.mock.results.at(-1)?.value).toEqual([undefined, 'none', 'revoked', 'Revoked']);
	expect(handle.error()?.message).toBe('Session ended');
	handle.dispose();
	expect([handle.dataState(), handle.error()]).toEqual(['none', undefined]);
});

it('adopts the initial refresh, but a later reset cancels the old read and keeps live data visible', async () => {
	const w = wire();
	const client = app(w);
	using _control = client.$client;
	using window = client.items(params).window();
	expect([window.dataState(), window.status()]).toEqual(['none', 'loading']);
	const initial = window.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.result(w.adds[0]!, 'snapshot_required');
	await expect.poll(() => window.status()).toBe('repairing');
	expect(window.dataState()).toBe('none');
	expect(w.reads).toHaveLength(1);
	expect(w.reads[0]?.signal?.aborted).toBe(false);
	w.snapshot(0);
	await initial;
	expect([window.dataState(), window.status(), window.ids()]).toEqual(['live', 'live', ['a']]);

	const older = window.refresh();
	const rejection = expect(older).rejects.toMatchObject({ _tag: 'Cancelled' });
	await expect.poll(() => w.reads.length).toBe(2);
	w.reset(w.adds.at(-1)!);
	await rejection;
	await expect.poll(() => w.reads.length).toBe(3);
	expect(w.reads[1]?.signal?.aborted).toBe(true);
	expect([window.dataState(), window.status(), window.ids(), window.error()]).toEqual([
		'live',
		'repairing',
		['a'],
		undefined
	]);
	w.snapshot(1, { items: [] }, 5);
	w.snapshot(2, { items: [row] }, 1);
	await expect.poll(() => window.status()).toBe('live');
	expect(window.ids()).toEqual(['a']);
});

it.each(['one frame', 'separate frames'])(
	'discards epoch-wiped sibling data and keeps denials sent in %s specific',
	async (delivery) => {
		const w = wire();
		const client = app(w);
		using _control = client.$client;
		using first = client.items(params).window({ limit: 1 });
		using sibling = client.items(params).window({ limit: 2 });
		const prior = first.refresh();
		await expect.poll(() => w.reads.length).toBe(1);
		w.snapshot(0);
		await prior;
		const original = sibling.refresh();
		await expect.poll(() => w.reads.length).toBe(2);
		w.snapshot(1, { items: [row], bound: ['a'], next: 'retired cursor' });
		await original;
		expect(sibling.hasMore()).toBe(true);
		expect(sibling.row('a')).toEqual(row.row);
		const observed = vi.fn(() => sibling.row('a'));
		sibling.subscribeRow('a', observed);
		const replacement = first.refresh();
		await expect.poll(() => w.reads.length).toBe(3);
		w.snapshot(2, { items: [row] }, 0, 'new epoch');
		await replacement;
		await expect.poll(() => w.reads.length).toBe(4);
		expect([sibling.ids(), sibling.dataState(), sibling.status(), sibling.hasMore(), sibling.row('a')]).toEqual([
			[],
			'none',
			'repairing',
			false,
			undefined
		]);
		expect(observed.mock.results.at(-1)?.value).toBeUndefined();
		w.snapshot(3, { items: [row] }, 0, 'new epoch');
		await expect.poll(() => observed.mock.results.at(-1)?.value).toEqual(row.row);
		const sub = lastAdd(w.adds, (add) => add.window?.limit === 1);
		const denied = syncError('Forbidden', 'Board is private', { details: { board: 'main' } });
		const siblingSub = lastAdd(w.adds, (add) => add.window?.limit === 2);
		const siblingError = syncError('Unauthorized', 'Sign in to read this page');
		const firstDenial = { ...sub, status: 'denied', error: denied.toWire() } as const;
		const ownDenial = { ...siblingSub, status: 'denied', error: siblingError.toWire() } as const;
		const errors = vi.fn(() => sibling.error()?.message);
		sibling.subscribeIds(errors);
		if (delivery === 'one frame') {
			w.send({ t: 'subResult', results: [firstDenial, ownDenial] });
		} else {
			w.send({ t: 'subResult', results: [firstDenial] });
			await expect.poll(() => errors.mock.results.at(-1)?.value).toBe(denied.message);
			w.send({ t: 'subResult', results: [ownDenial] });
		}
		await expect.poll(() => [first.status(), sibling.status()]).toEqual(['revoked', 'revoked']);
		await expect.poll(() => errors.mock.results.at(-1)?.value).toBe(siblingError.message);
		w.send({ t: 'revoked', subId: sub.subId, gen: sub.gen, scope: 'items', reason: 'Generic reason' });
		await Promise.resolve();
		for (const window of [first, sibling]) {
			expect([window.ids(), window.row('a'), window.dataState()]).toEqual([[], undefined, 'none']);
		}
		expect(first.error()).toMatchObject({ _tag: 'Forbidden', message: denied.message, details: denied.details });
		expect(sibling.error()).toMatchObject({ _tag: 'Unauthorized', message: siblingError.message });
	}
);

it('reactively exposes automatic repair failures, ignores cancellation, and clears the error on recovery', async () => {
	const w = wire();
	const client = app(w);
	using _control = client.$client;
	using window = client.items(params).window();
	const errors = vi.fn(() => window.error()?._tag);
	window.subscribeIds(errors);
	await expect.poll(() => w.adds.length).toBe(1);
	w.result(w.adds[0]!, 'snapshot_required');
	await expect.poll(() => w.reads.length).toBe(1);
	w.fail(0, syncError('Unavailable', 'Repair failed'));
	await expect.poll(() => errors.mock.results.at(-1)?.value).toBe('Unavailable');
	expect(window.error()?.message).toBe('Repair failed');
	await expect.poll(() => w.reads.length).toBe(2);
	w.fail(1, syncError('Cancelled', 'Repair cancelled'));
	await expect.poll(() => w.reads.length).toBe(3);
	expect(window.error()?.message).toBe('Repair failed');
	w.snapshot(2);
	await expect.poll(() => window.status()).toBe('live');
	expect(errors.mock.results.map(({ value }) => value)).toEqual([undefined, undefined, 'Unavailable', undefined]);
});

it.each(['reads', 'writes'] as const)('orders cache work across scope eviction when %s finish first', async (first) => {
	const storage = memoryCacheAdapter();
	const stale = await seed(storage, 'items', [row], 2);
	const readGate = deferred<void>();
	const saveGate = deferred<void>();
	const evictionGate = deferred<void>();
	const finishedReads = vi.fn();
	const readForOpen = vi.fn<NonNullable<CacheAdapter['readForOpen']>>(async (key, identity) => {
		const loaded = await storage.readForOpen!(key, identity);
		if (key === stale.key || identity.scopeKey.endsWith('"parallel"}')) {
			await readGate.promise;
			finishedReads();
		}
		return loaded;
	});
	const saveAtomic = vi.fn<CacheAdapter['saveAtomic']>(async (...args) => {
		if (args[1].checkpoint === 0) {
			await saveGate.promise;
		}
		return storage.saveAtomic(...args);
	});
	const revokeScope = vi.fn<NonNullable<CacheAdapter['revokeScope']>>(async (identity) => {
		await evictionGate.promise;
		await storage.revokeScope!(identity);
	});
	const w = wire();
	const client = app(w, { cache: { ...storage, readForOpen, saveAtomic, revokeScope } });
	using _control = client.$client;
	using main = client.items(params).window({ limit: 1 });
	using writer = client.items({ board: 'writer' }).window();
	try {
		await expect.poll(() => w.adds.length).toBe(2);
		const refresh = writer.refresh();
		await expect.poll(() => w.reads.length).toBe(1);
		w.snapshot(0);
		await refresh;
		await expect.poll(() => saveAtomic.mock.calls.length).toBe(1);
		const writerSub = lastAdd(w.adds, (sub) => sub.subId === w.reads[0]?.req.subId);
		w.advance(writerSub, 0, 1);
		w.advance(writerSub, 1, 2);
		using pending = client.items(params).window({ limit: 2 });
		using parallel = client.items({ board: 'parallel' }).window();
		const observed = vi.fn(() => pending.dataState());
		pending.subscribeIds(observed);
		await expect.poll(() => readForOpen.mock.calls.length).toBe(4);
		expect([pending.dataState(), parallel.dataState()]).toEqual(['none', 'none']);
		expect(saveAtomic).toHaveBeenCalledOnce();
		const mainSub = w.adds.find((sub) => sub.window?.limit === 1)!;
		w.send({ t: 'revoked', subId: mainSub.subId, gen: mainSub.gen, scope: 'items' });
		await expect.poll(() => main.status()).toBe('revoked');
		using late = client.items(params).window({ limit: 4 });
		if (first === 'reads') {
			readGate.resolve();
			await expect.poll(() => finishedReads.mock.calls.length).toBe(2);
		} else {
			saveGate.resolve();
			await expect.poll(() => saveAtomic.mock.calls.map(([, record]) => record.checkpoint)).toEqual([0, 2]);
		}
		expect(revokeScope).not.toHaveBeenCalled();
		expect(readForOpen).toHaveBeenCalledTimes(4);
		readGate.resolve();
		saveGate.resolve();
		await expect.poll(() => revokeScope.mock.calls.length).toBe(1);
		expect(saveAtomic.mock.calls.map(([, record]) => record.checkpoint)).toEqual([0, 2]);
		expect(readForOpen).toHaveBeenCalledTimes(4);

		w.advance(writerSub, 2, 3);
		await Promise.resolve();
		expect(saveAtomic).toHaveBeenCalledTimes(2);
		evictionGate.resolve();
		await expect.poll(() => readForOpen.mock.calls.length).toBe(7);
		await expect.poll(() => w.adds.some((sub) => sub.window?.limit === 4)).toBe(true);
		await expect.poll(() => saveAtomic.mock.calls.map(([, record]) => record.checkpoint)).toEqual([0, 2, 3]);
		expect(pending.dataState()).toBe('none');
		expect(observed.mock.results.map(({ value }) => value)).not.toContain('cached');
		expect(late.dataState()).toBe('none');
		expect(await storage.load(stale.key)).toBeUndefined();
	} finally {
		readGate.resolve();
		saveGate.resolve();
		evictionGate.resolve();
	}
});

it('exposes errors that prevent a window from opening', async () => {
	const constrained = collection('validated', {
		params: Schema.Struct({ board: Schema.String.check(Schema.isMinLength(1)) }),
		item: Schema.Struct({ id: Schema.String }),
		key: (row) => row.id
	});
	const definition = contract({ constrained });
	const w = wire(definition.version);
	const client = connect(definition, {
		transport: w.transport,
		codecs: effectClientCodecAdapter,
		multiTab: false
	});
	using _control = client.$client;
	using window = client.constrained({ board: '' }).window();
	const seen = vi.fn(() => window.error()?._tag);
	window.subscribeIds(seen);
	await expect(window.refresh()).rejects.toMatchObject({ _tag: 'Validation' });
	expect(seen.mock.results.at(-1)?.value).toBe('Validation');
	expect([window.status(), window.dataState()]).toEqual(['idle', 'none']);
	expect(w.reads).toHaveLength(0);
});

it('sets and clears errors on explicit pagination and refresh', async () => {
	const w = wire();
	const client = app(w);
	using _control = client.$client;
	using window = client.items(params).window();
	const load = window.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.snapshot(0, { items: [row], bound: ['a'], next: 'next' });
	await load;
	for (const [index, method] of (['extend', 'refresh'] as const).entries()) {
		const operation = window[method]();
		const rejected = expect(operation).rejects.toMatchObject({ _tag: 'Unavailable' });
		await expect.poll(() => w.reads.length).toBe(2 + index * 2);
		w.fail(1 + index * 2, syncError('Unavailable', 'Try again'));
		await rejected;
		expect(window.error()?.message).toBe('Try again');
		const retry = window[method]();
		await expect.poll(() => w.reads.length).toBe(3 + index * 2);
		w.snapshot(2 + index * 2, { items: method === 'extend' ? [] : [row] });
		await retry;
		expect(window.error()).toBeUndefined();
	}
});

it('exposes reactive Solid data state and errors for collections, lenses, and values', async () => {
	const w = wire();
	const client = app(w);
	using _control = client.$client;
	const root = createRoot((dispose) => {
		const collection = useWindow(() => client.items(params).window());
		const lens = useWindow(() => client.index(params).window());
		const value = useValue(() => client.setting(params).open());
		expectTypeOf<EffectDataState>().toEqualTypeOf<WindowDataState>();
		expectTypeOf(collection).toExtend<SolidWindow<{ readonly id: string }, number, {}>>();
		expectTypeOf(lens).toEqualTypeOf<SolidLensWindow<{ readonly id: string }>>();
		expectTypeOf(collection.meta).returns.toEqualTypeOf<number | undefined>();
		expectTypeOf<typeof lens.row>().returns.returns.toEqualTypeOf<{ readonly id: string } | undefined>();
		expectTypeOf(lens).not.toHaveProperty('meta');
		expectTypeOf(lens).not.toHaveProperty('attached');
		const seen = vi.fn();
		createMemo(() => seen([collection, lens, value].map((handle) => [handle.dataState(), handle.error()?._tag])));
		return { collection, lens, value, seen, dispose };
	});
	try {
		expect(root.collection).toHaveProperty('attached');
		expect(root.lens).not.toHaveProperty('meta');
		expect(root.lens).not.toHaveProperty('attached');
		expect(root.seen).toHaveBeenLastCalledWith(Array.from({ length: 3 }, () => ['none', undefined]));
		await expect.poll(() => w.adds.length).toBe(3);
		const initial = [root.collection, root.lens, root.value].map((handle) => handle.refresh());
		await expect.poll(() => w.reads.length).toBe(3);
		for (const [i, { req }] of w.reads.entries()) {
			w.snapshot(i, { items: req.feed === 'setting' ? [{ key: '$value', row: null, rev: 0 }] : [row], meta: 42 });
		}
		await Promise.all(initial);
		expect(root.seen).toHaveBeenLastCalledWith(Array.from({ length: 3 }, () => ['live', undefined]));
		expect(root.collection.meta()).toBe(42);
		expect(root.lens.row('a')()?.id).toBe('a');
		expect(root.value.value()).toBeNull();

		w.send({
			t: 'subResult',
			results: ['items', 'index', 'setting'].map((feed) => {
				const { subId, gen } = lastAdd(w.adds, (sub) => sub.feed === feed);
				return { subId, gen, status: 'denied' };
			})
		});
		await expect
			.poll(() => root.seen.mock.lastCall?.[0])
			.toEqual(Array.from({ length: 3 }, () => ['none', 'Revoked']));
	} finally {
		root.dispose();
	}
});

it('keeps follower-tab hydration cached until the leader relays a resume', async () => {
	const w = wire();
	const cache = memoryCacheAdapter();
	await seed(cache, 'items', [row]);
	const bus = createMemoryMultiTabBus();
	const leader = app(w, {
		tabId: 'leader',
		cache,
		multiTab: { locks: bus.locks, port: bus.createTabPort('leader') }
	});
	using lead = leader.$client;
	await expect.poll(() => lead.role()).toBe('leader');
	const follower = app(w, {
		tabId: 'follower',
		cache,
		multiTab: { locks: bus.locks, port: bus.createTabPort('follower') }
	});
	using follow = follower.$client;
	await expect.poll(() => follow.role()).toBe('follower');
	using window = follower.items(params).window();
	await expect.poll(() => w.adds[0]?.subId).toMatch(/^follower\./u);
	expect([window.ids(), window.dataState(), window.status()]).toEqual([['a'], 'cached', 'loading']);
	w.result(w.adds[0]!, 'resumed');
	await expect.poll(() => window.dataState()).toBe('live');
	expect(window.status()).toBe('live');
	expect(w.transport.connectStream).toHaveBeenCalledOnce();
	expect(w.reads).toHaveLength(0);
});

it('rejects an adopted snapshot from a different epoch before fetching a replacement', async () => {
	const w = wire();
	const client = app(w);
	using _control = client.$client;
	using window = client.items(params).window();
	const seen = vi.fn(() => window.dataState());
	window.subscribeIds(seen);
	const initial = window.refresh();
	const cancelled = expect(initial).rejects.toMatchObject({ _tag: 'Cancelled' });
	await expect.poll(() => w.reads.length).toBe(1);
	w.result(w.adds[0]!, 'snapshot_required', 'announced');
	await expect.poll(() => window.status()).toBe('repairing');
	expect(w.reads[0]?.signal?.aborted).toBe(false);
	w.snapshot(0);
	await cancelled;
	expect([window.dataState(), window.row('a'), window.error()]).toEqual(['none', undefined, undefined]);
	await expect.poll(() => w.reads.length).toBe(2);
	w.snapshot(1, { items: [] }, 0, 'announced');
	await expect.poll(() => window.status()).toBe('live');
	expect(window.ids()).toEqual([]);
	expect(seen.mock.results.map(({ value }) => value)).toEqual(['none', 'none', 'live']);
});

it('refreshes the fallback eviction permit for a currently open window', async () => {
	const storage = memoryCacheAdapter();
	const { key } = await seed(storage, 'items', [row]);
	const cache = {
		...storage,
		fence: undefined,
		fenceScope: undefined,
		clearAll: vi.fn(() => storage.clearAll())
	};
	const w = wire();
	const client = app(w, { cache });
	using _control = client.$client;
	using window = client.items(params).window();
	await expect.poll(() => w.adds.length).toBe(1);
	expect(window.dataState()).toBe('cached');
	const refresh = window.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.snapshot(0, { items: [] }, 0, 'replacement');
	await refresh;
	await expect.poll(() => storage.load(key)).toMatchObject({ epoch: 'replacement', ids: [] });
	expect(cache.clearAll).toHaveBeenCalledOnce();
});

it('skips a queued checkpoint superseded across an eviction barrier', async () => {
	const storage = memoryCacheAdapter();
	const saveGate = deferred<void>();
	const evictGate = deferred<void>();
	const saveAtomic = vi.fn<CacheAdapter['saveAtomic']>(async (...args) => {
		if (args[1].checkpoint === 0) {
			await saveGate.promise;
		}
		return storage.saveAtomic(...args);
	});
	const revokeScope = vi.fn(async () => evictGate.promise);
	const w = wire();
	const client = app(w, { cache: { ...storage, saveAtomic, revokeScope } });
	using _control = client.$client;
	using revoked = client.items(params).window({ limit: 1 });
	using writer = client.items({ board: 'writer' }).window();
	try {
		await expect.poll(() => w.adds.length).toBe(2);
		const refresh = writer.refresh();
		await expect.poll(() => w.reads.length).toBe(1);
		w.snapshot(0);
		await refresh;
		await expect.poll(() => saveAtomic.mock.calls.length).toBe(1);
		const writerSub = w.adds.at(-1)!;
		w.advance(writerSub, 0, 1);
		w.revoke(w.adds.find((sub) => sub.window?.limit === 1)!);
		await expect.poll(() => revoked.status()).toBe('revoked');
		w.advance(writerSub, 1, 2);
		await Promise.resolve();
		saveGate.resolve();
		await expect.poll(() => revokeScope.mock.calls.length).toBe(1);
		expect(saveAtomic.mock.calls.map(([, record]) => record.checkpoint)).toEqual([0]);
		evictGate.resolve();
		await expect.poll(() => saveAtomic.mock.calls.map(([, record]) => record.checkpoint)).toEqual([0, 2]);
	} finally {
		saveGate.resolve();
		evictGate.resolve();
	}
});

it('leaves errors on no-op extend and clears a live window error on resume', async () => {
	const w = wire();
	const client = app(w);
	using _control = client.$client;
	using window = client.items(params).window();
	const load = window.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.snapshot(0);
	await load;
	const failed = expect(window.refresh()).rejects.toMatchObject({ _tag: 'Unavailable' });
	await expect.poll(() => w.reads.length).toBe(2);
	w.fail(1, syncError('Unavailable', 'Keep this on a no-op'));
	await failed;
	const error = window.error();
	await window.extend();
	expect(window.error()).toBe(error);
	expect(w.reads).toHaveLength(2);
	const seen = vi.fn(() => [window.status(), window.error()]);
	window.subscribeIds(seen);
	w.result(w.adds.at(-1)!, 'resumed');
	await expect.poll(() => seen.mock.results.at(-1)?.value).toEqual(['live', undefined]);
});

it.each([0, 1])('does not hydrate a cached absent value over a live value at checkpoint %s', async (checkpoint) => {
	const cache = memoryCacheAdapter();
	await seed(cache, 'setting', [], undefined, checkpoint);
	const w = wire();
	const client = app(w, { cache: { ...cache, saveAtomic: async () => false } });
	using _control = client.$client;
	using first = client.setting(params).open();
	const live = first.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.snapshot(0, { items: [{ key: '$value', row: 'live value', rev: 1 }] }, 1);
	await live;
	using sibling = client.setting(params).open();
	await expect.poll(() => w.adds.length).toBe(3);
	expect(first.value()).toBe('live value');
	expect([sibling.status(), sibling.dataState(), sibling.value(), w.adds.at(-1)?.at]).toEqual([
		'loading',
		'none',
		undefined,
		undefined
	]);
});

it('updates mounted Solid views, rows and pending handles when the client is disposed', async () => {
	const w = wire();
	const client = app(w);
	using control = client.$client;
	const root = createRoot((dispose) => {
		const window = useWindow(() => client.items(params).window());
		const value = useValue(() => client.setting(params).open());
		return { dispose, window, value, row: window.row('a') };
	});
	try {
		const requests = [root.window.refresh(), root.value.refresh()];
		await expect.poll(() => w.reads.length).toBe(2);
		for (const [i, { req }] of w.reads.entries()) {
			w.snapshot(i, { items: req.feed === 'setting' ? [{ key: '$value', row: 'shown', rev: 0 }] : [row] });
		}
		await Promise.all(requests);
		const failed = expect(root.value.refresh()).rejects.toMatchObject({ _tag: 'Unavailable' });
		await expect.poll(() => w.reads.length).toBe(3);
		w.fail(2, syncError('Unavailable', 'Refresh failed'));
		await failed;
		expect(root.row()).toEqual(row.row);
		expect(root.value.value()).toBe('shown');
		expect(root.value.error()?._tag).toBe('Unavailable');
		const pending = createRoot((dispose) => ({
			dispose,
			window: useWindow(() => client.index(params).window())
		}));
		try {
			expect(pending.window.status()).toBe('loading');
			control.dispose();
			expect(pending.window.status()).toBe('idle');
			for (const handle of [root.window, root.value]) {
				expect([handle.status(), handle.dataState(), handle.error()]).toEqual(['idle', 'none', undefined]);
			}
			expect([root.window.ids(), root.row(), root.value.value()]).toEqual([[], undefined, undefined]);
		} finally {
			pending.dispose();
		}
	} finally {
		root.dispose();
	}
});

it.each([false, true])(
	'does not restore stale follower data during a revocation race (eviction fails: %s)',
	async (fails) => {
		const storage = memoryCacheAdapter();
		const stale = await seed(storage, 'items', [row], 2, 0, 50);
		const readGate = deferred<void>();
		let arm = true;
		let fail = fails;
		const readForOpen = vi.fn<NonNullable<CacheAdapter['readForOpen']>>(async (key, identity) => {
			const result = await storage.readForOpen!(key, identity);
			if (key === stale.key && arm) {
				arm = false;
				await readGate.promise;
			}
			return result;
		});
		const revokeScope = vi.fn<NonNullable<CacheAdapter['revokeScope']>>(async (identity) => {
			if (fail) {
				throw new Error('Cache eviction failed');
			}
			await storage.revokeScope!(identity);
		});
		const cache = { ...storage, readForOpen, revokeScope };
		const w = wire();
		const bus = createMemoryMultiTabBus();
		using lead = app(w, {
			tabId: 'leader',
			multiTab: { locks: bus.locks, port: bus.createTabPort('leader') }
		}).$client;
		await expect.poll(() => lead.role()).toBe('leader');
		const follower = app(w, {
			tabId: 'follower',
			cache,
			multiTab: { locks: bus.locks, port: bus.createTabPort('follower') }
		});
		using follow = follower.$client;
		await expect.poll(() => follow.role()).toBe('follower');
		using first = follower.items(params).window({ limit: 1 });
		try {
			await expect.poll(() => w.adds.length).toBe(1);
			using pending = follower.items(params).window({ limit: 2 });
			const seen = vi.fn(() => pending.dataState());
			pending.subscribeIds(seen);
			await expect.poll(() => readForOpen.mock.calls.length).toBe(2);
			w.revoke(w.adds[0]!);
			await expect.poll(() => first.status()).toBe('revoked');
			expect(revokeScope).not.toHaveBeenCalled();
			readGate.resolve();
			await expect.poll(() => w.adds.length).toBe(2);
			expect(revokeScope).toHaveBeenCalledOnce();
			expect([pending.dataState(), pending.row('a'), w.adds[1]?.at]).toEqual(['none', undefined, undefined]);
			expect(seen.mock.results.map(({ value }) => value)).not.toContain('cached');

			if (fails) {
				expect((await storage.load(stale.key))?.ids).toEqual(['a']);
				expect(follow.stats().lastError?.message).toBe('Cache eviction failed');
				using reopened = follower.items(params).window({ limit: 2 });
				await expect.poll(() => w.adds.length).toBe(3);
				expect(reopened.dataState()).toBe('none');
				expect(w.adds[2]?.at).toBeUndefined();

				fail = false;
				w.revoke(w.adds[2]!);
				await expect.poll(() => storage.load(stale.key)).toBeUndefined();
				await seed(storage, 'items', [{ key: 'new', rev: 1, row: { id: 'new' } }], 2, 1, 50);
				using restored = follower.items(params).window({ limit: 2 });
				await expect.poll(() => restored.dataState()).toBe('cached');
				expect(restored.ids()).toEqual(['new']);
			} else {
				expect(await storage.load(stale.key)).toBeUndefined();
			}
		} finally {
			readGate.resolve();
		}
	}
);

it('keeps cache restores blocked after a failed scope revocation even if a later epoch fence succeeds', async () => {
	const storage = memoryCacheAdapter();
	const stale = await seed(storage, 'items', [row], 2, 0, 50);
	const cache = {
		...storage,
		async revokeScope() {
			throw new Error('Scope eviction failed');
		}
	};
	const w = wire();
	const client = app(w, { cache });
	using control = client.$client;
	using first = client.items(params).window({ limit: 1 });
	await expect.poll(() => w.adds.length).toBe(1);
	w.revoke(w.adds[0]!);
	await expect.poll(() => control.stats().lastError?.message).toBe('Scope eviction failed');
	expect(first.status()).toBe('revoked');

	using replacement = client.items(params).window({ limit: 1 });
	const initial = replacement.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.snapshot(0, { items: [] }, 0, 'retired');
	await initial;
	const activeKey = stableJson([reader, stale.record.scopeKey, stableJson([null, 1, null])]);
	await expect.poll(() => storage.load(activeKey)).toMatchObject({ epoch: 'retired' });

	const refresh = replacement.refresh();
	await expect.poll(() => w.reads.length).toBe(2);
	w.snapshot(1, { items: [] });
	await refresh;
	await expect.poll(() => storage.load(activeKey)).toMatchObject({ epoch });
	expect(await storage.load(stale.key)).toEqual(stale.record);

	using reopened = client.items(params).window({ limit: 2 });
	await expect.poll(() => w.adds.at(-1)?.window?.limit).toBe(2);
	expect([reopened.dataState(), reopened.ids(), w.adds.at(-1)?.at]).toEqual(['none', [], undefined]);
});

it('does not adopt a peer scope revocation token across clearAll() fallback eviction', async () => {
	const storage = memoryCacheAdapter();
	const { key, record } = await seed(storage, 'items', [row]);
	const saveAtomic = vi.fn<CacheAdapter['saveAtomic']>((...args) => storage.saveAtomic(...args));
	const clearAll = vi.fn(() => storage.clearAll());
	const w = wire();
	const client = app(w, { cache: { ...storage, fence: undefined, fenceScope: undefined, clearAll, saveAtomic } });
	using _control = client.$client;
	using window = client.items(params).window();
	await expect.poll(() => w.adds[0]?.epoch).toBe(epoch);

	const peerWire = wire();
	const peer = app(peerWire, { cache: storage });
	using _peerControl = peer.$client;
	using peerWindow = peer.items(params).window();
	await expect.poll(() => peerWire.adds.length).toBe(1);

	const refresh = window.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	peerWire.revoke(peerWire.adds[0]!);
	await expect.poll(() => peerWindow.status()).toBe('revoked');
	await expect
		.poll(async () => (await storage.readForOpen!(key, record)).permit.scopeToken)
		.toEqual(expect.any(String));

	w.snapshot(0, { items: [row] }, 0, 'replacement');
	await refresh;
	await expect.poll(() => saveAtomic.mock.calls.length).toBe(1);
	expect(clearAll).toHaveBeenCalledOnce();
	await expect(saveAtomic.mock.results[0]?.value).resolves.toBe(false);
	expect(await storage.load(key)).toBeUndefined();
});

function basicCacheAdapter(): CacheAdapter {
	const records = new Map<string, CachedWindowRecord>();
	return {
		load: async (key) => structuredClone(records.get(key)),
		saveAtomic: async (key, record, expected) => {
			if (record.contractVersion !== expected) {
				return false;
			}
			records.set(key, structuredClone(record));
			return true;
		},
		delete: async (key) => {
			records.delete(key);
		},
		clearAll: async () => {
			records.clear();
		}
	};
}

async function seedAndChurn(storage: CacheAdapter, initialEpoch: string, churnCount = 70) {
	const w = wire();
	const client = app(w, { cache: storage, cacheSaveDebounceMs: 0 });
	using first = client.items(params).window({ limit: 1 });
	await expect.poll(() => w.adds.length).toBe(1);
	const init = first.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.snapshot(0, { items: [row] }, 1, initialEpoch);
	await init;
	const firstKey = stableJson([reader, 'items\0' + stableJson(params), stableJson([null, 1, null])]);
	await expect.poll(() => storage.load(firstKey)).toMatchObject({ ids: ['a'], epoch: initialEpoch });
	first.dispose();

	if (churnCount > 0) {
		const addsBefore = w.adds.length;
		const churn = Array.from({ length: churnCount }, (_, i) => client.items(params).window({ limit: i + 2 }));
		await expect.poll(() => w.adds.length).toBe(addsBefore + churnCount);
		for (const win of churn) {
			win.dispose();
		}
	}
	return { w, client, firstKey };
}

async function assertCleanReopen(storage: CacheAdapter) {
	const w = wire();
	const client = app(w, { cache: storage });
	using _control = client.$client;
	using reopened = client.items(params).window({ limit: 1 });
	await expect.poll(() => w.adds.length).toBe(1);
	expect([reopened.dataState(), reopened.row('a'), w.adds[0]?.at]).toEqual(['none', undefined, undefined]);
}

it.each(['memory', 'basic'] as const)(
	'revocation and retired-epoch eviction clear pruned records across same client, recreated client, and disposal inside revoked (%s adapter)',
	async (kind) => {
		const makeStorage = () => (kind === 'basic' ? basicCacheAdapter() : memoryCacheAdapter());

		for (const recreateBefore of [false, true] as const) {
			// EDGE_CASE: Revocation after >64 closed windows must not let the first persisted record reappear, even after client recreation.
			{
				const storage = makeStorage();
				const seeded = await seedAndChurn(storage, 'epoch-rev');
				let w = seeded.w;
				let client = seeded.client;
				if (recreateBefore) {
					client.$client.dispose();
					w = wire();
					client = app(w, { cache: storage, cacheSaveDebounceMs: 0 });
				}
				try {
					using active = client.items(params).window({ limit: 100 });
					await expect.poll(() => w.adds.at(-1)?.window?.limit).toBe(100);
					w.revoke(w.adds.at(-1)!);
					await expect.poll(() => active.status()).toBe('revoked');
					await expect.poll(() => storage.load(seeded.firstKey)).toBeUndefined();
				} finally {
					client.$client.dispose();
				}
				await assertCleanReopen(storage);
			}

			// EDGE_CASE: Retired-epoch transition (e1 -> e2) after >64 closed windows must not let e1 reappear, even after client recreation.
			{
				const storage = makeStorage();
				const seeded = await seedAndChurn(storage, 'e1');
				let w = seeded.w;
				let client = seeded.client;
				if (recreateBefore) {
					client.$client.dispose();
					w = wire();
					client = app(w, { cache: storage, cacheSaveDebounceMs: 0 });
				}
				try {
					using active = client.items(params).window({ limit: 100 });
					await expect.poll(() => w.adds.at(-1)?.window?.limit).toBe(100);
					const readIndex1 = w.reads.length;
					const r1 = active.refresh();
					await expect.poll(() => w.reads.length).toBe(readIndex1 + 1);
					w.snapshot(readIndex1, { items: [row] }, 1, 'e1');
					await r1;

					const readIndex2 = w.reads.length;
					const r2 = active.refresh();
					await expect.poll(() => w.reads.length).toBe(readIndex2 + 1);
					w.snapshot(readIndex2, { items: [row] }, 2, 'e2');
					await r2;
					await expect.poll(() => storage.load(seeded.firstKey)).toBeUndefined();
				} finally {
					client.$client.dispose();
				}
				await assertCleanReopen(storage);
			}
		}

		// EDGE_CASE: Disposing the client synchronously inside a revocation notification must still complete eviction.
		{
			const storage = makeStorage();
			const { w, client, firstKey } = await seedAndChurn(storage, 'epoch-dispose-rev', 70);
			using active = client.items(params).window({ limit: 100 });
			await expect.poll(() => w.adds.at(-1)?.window?.limit).toBe(100);
			active.subscribeIds(() => {
				if (active.status() === 'revoked') {
					client.$client.dispose();
				}
			});
			w.revoke(w.adds.at(-1)!);
			await expect.poll(() => storage.load(firstKey)).toBeUndefined();
			await assertCleanReopen(storage);
		}
	}
);

it('rejects a delayed original-epoch write after 20 epoch retirements on memoryCacheAdapter', async () => {
	const storage = memoryCacheAdapter();
	const wA = wire();
	const clientA = app(wA, { cache: storage, cacheSaveDebounceMs: 0 });
	const wB = wire();
	const clientB = app(wB, { cache: storage, cacheSaveDebounceMs: 0 });
	try {
		// EDGE_CASE: Client A opens a previously unseen window and starts a delayed e1 snapshot before 20 epoch retirements.
		using winA = clientA.items(params).window({ limit: 99 });
		await expect.poll(() => wA.adds.length).toBe(1);
		const delayedA = winA.refresh();
		await expect.poll(() => wA.reads.length).toBe(1);

		using winB = clientB.items(params).window({ limit: 100 });
		await expect.poll(() => wB.adds.length).toBe(1);
		for (let i = 1; i <= 21; i++) {
			const idx = wB.reads.length;
			const refresh = winB.refresh();
			await expect.poll(() => wB.reads.length).toBe(idx + 1);
			wB.snapshot(idx, { items: [row] }, i, `e${i}`);
			await refresh;
		}
		const keyB = stableJson([reader, 'items\0' + stableJson(params), stableJson([null, 100, null])]);
		await expect.poll(() => storage.load(keyB)).toMatchObject({ epoch: 'e21', checkpoint: 21 });

		// EDGE_CASE: Client A's delayed e1 snapshot arrives after 20 retirements and must be rejected by durable epochToken fencing.
		wA.snapshot(0, { items: [row] }, 1, 'e1');
		await delayedA;
		const keyA = stableJson([reader, 'items\0' + stableJson(params), stableJson([null, 99, null])]);
		await new Promise((resolve) => setTimeout(resolve, 10));
		expect(await storage.load(keyA)).toBeUndefined();
	} finally {
		clientA.$client.dispose();
		clientB.$client.dispose();
	}

	const wC = wire();
	const clientC = app(wC, { cache: storage });
	using _c = clientC.$client;
	using reopenedA = clientC.items(params).window({ limit: 99 });
	await expect.poll(() => wC.adds.length).toBe(1);
	expect([reopenedA.dataState(), reopenedA.row('a'), wC.adds[0]?.at]).toEqual(['none', undefined, undefined]);
});

it('keeps eviction O(1) without closed-key inventory when 90 pending readForOpen opens are canceled', async () => {
	for (const withFenceScope of [true, false] as const) {
		const storage = memoryCacheAdapter();
		const gate = deferred<void>();
		let entered = 0;
		let holdReads = true;
		const fence = vi.fn<NonNullable<CacheAdapter['fence']>>((...args) => storage.fence!(...args));
		const fenceScope = vi.fn<NonNullable<CacheAdapter['fenceScope']>>((...args) => storage.fenceScope!(...args));
		const clearAll = vi.fn<CacheAdapter['clearAll']>(() => storage.clearAll());
		const cache: CacheAdapter = {
			...storage,
			fence,
			fenceScope: withFenceScope ? fenceScope : undefined,
			clearAll,
			async readForOpen(key, identity) {
				if (holdReads) {
					entered++;
					await gate.promise;
				}
				return storage.readForOpen!(key, identity);
			}
		};
		const w = wire();
		const client = app(w, { cache });
		using _control = client.$client;
		const canceled = Array.from({ length: 90 }, (_, i) => client.items(params).window({ limit: i + 1 }));
		await expect.poll(() => entered).toBe(90);
		for (const win of canceled) {
			win.dispose();
		}
		holdReads = false;
		gate.resolve();

		using active = client.items(params).window({ limit: 200 });
		await expect.poll(() => w.adds.at(-1)?.window?.limit).toBe(200);
		const r1 = active.refresh();
		await expect.poll(() => w.reads.length).toBe(1);
		w.snapshot(0, { items: [row] }, 0, 'epoch-1');
		await r1;
		const r2 = active.refresh();
		await expect.poll(() => w.reads.length).toBe(2);
		w.snapshot(1, { items: [row] }, 0, 'epoch-2');
		await r2;
		const activeKey = stableJson([reader, 'items\0' + stableJson(params), stableJson([null, 200, null])]);
		await expect.poll(() => storage.load(activeKey)).toMatchObject({ epoch: 'epoch-2' });
		expect(fence).not.toHaveBeenCalled();
		if (withFenceScope) {
			expect(fenceScope).toHaveBeenCalledOnce();
			expect(clearAll).not.toHaveBeenCalled();
		} else {
			expect(clearAll).toHaveBeenCalledOnce();
		}
	}
});

it('recovers open windows after abdicate() aborts an in-flight permit renewal and reconnect() is called', async () => {
	const storage = memoryCacheAdapter();
	const renewEntered = deferred<void>();
	const renewGate = deferred<void>();
	let holdRenew = false;
	const cache: CacheAdapter = {
		...storage,
		async readForOpen(key, identity) {
			if (holdRenew) {
				holdRenew = false;
				renewEntered.resolve();
				await renewGate.promise;
			}
			return storage.readForOpen!(key, identity);
		}
	};
	const w = wire();
	const bus = createMemoryMultiTabBus();
	const client = app(w, {
		tabId: 'leader',
		cache,
		multiTab: { locks: bus.locks, port: bus.createTabPort('leader') }
	});
	using control = client.$client;
	await expect.poll(() => control.role()).toBe('leader');
	using win = client.items(params).window();
	await expect.poll(() => w.adds.length).toBe(1);
	const init = win.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.snapshot(0, { items: [row] }, 0);
	await init;
	await expect.poll(() => w.adds.length).toBe(2);
	w.result(w.adds.at(-1)!, 'resumed');
	await expect.poll(() => win.status()).toBe('live');

	// EDGE_CASE: Aborting an in-flight permit renewal with abdicate() must not leave windows stuck in phase 'held' after reconnect().
	const addsBefore = w.adds.length;
	control.abdicate();
	await new Promise((resolve) => setTimeout(resolve, 0));
	holdRenew = true;
	control.reconnect();
	await renewEntered.promise;
	control.abdicate();
	renewGate.resolve();
	await new Promise((resolve) => setTimeout(resolve, 0));

	control.reconnect();
	await expect.poll(() => control.role()).toBe('leader');
	await expect.poll(() => w.adds.length).toBeGreaterThan(addsBefore);
	const readsBefore = w.reads.length;
	const addsBeforeSnap = w.adds.length;
	w.result(w.adds.at(-1)!, 'snapshot_required');
	await expect.poll(() => w.reads.length).toBeGreaterThan(readsBefore);
	w.snapshot(w.reads.length - 1, { items: [row] }, 1);
	await expect.poll(() => w.adds.length).toBeGreaterThan(addsBeforeSnap);
	w.result(w.adds.at(-1)!, 'resumed');
	await expect.poll(() => win.status()).toBe('live');
	expect(win.row('a')).toEqual({ id: 'a' });
});

it('reads absent rows without decoding, keeps meta zero-arg safe, exports DecodedActionError, and enforces JSON validity on cache hydration', async () => {
	expect(new DecodedActionError({ code: 'E' }).value).toEqual({ code: 'E' });

	let decodes = 0;
	const w = wire();
	const client = app(w, {
		codecs: {
			compile(schema) {
				const compiled = effectClientCodecAdapter.compile(schema);
				if (schema === items.item) {
					return {
						decode(value) {
							decodes++;
							return compiled.decode(value);
						},
						encode: (value) => compiled.encode(value)
					};
				}
				return compiled;
			}
		}
	});
	using _control = client.$client;
	using win = client.items(params).window();
	await expect.poll(() => w.adds.length).toBe(1);
	const load = win.refresh();
	await expect.poll(() => w.reads.length).toBe(1);
	w.snapshot(0, { items: [row], meta: 7 }, 1);
	await load;

	expect(win.row('missing-1')).toBeUndefined();
	expect(win.row('missing-2')).toBeUndefined();
	expect(decodes).toBe(0);
	expect(win.row('a')).toEqual({ id: 'a' });
	expect(decodes).toBe(1);
	expect(win.row('a')).toEqual({ id: 'a' });
	expect(decodes).toBe(1);

	const secondLoad = Promise.all([win.refresh(), Promise.resolve('extra')]).then(win.meta);
	await expect.poll(() => w.reads.length).toBe(2);
	w.snapshot(1, { items: [row], meta: 42 }, 2);
	expect(await secondLoad).toBe(42);

	const makeRecord = (overrides: Partial<CachedWindowRecord> = {}): CachedWindowRecord => ({
		contractVersion: definition.version,
		principalKey: reader,
		feedName: 'items',
		scopeKey: 'items\0{"board":"main"}',
		queryKey: '[null,null,null]',
		epoch: 'e1',
		checkpoint: 3,
		accessGen: 1,
		savedAt: 100,
		ids: ['a'],
		rows: { a: { row: { id: 'a', nested: { b: 2, a: 1, zero: 0 } }, rev: 1 } },
		range: {},
		next: 'end',
		...overrides
	});
	const fpBase = recordFingerprint(makeRecord());
	const fpReordered = recordFingerprint(
		makeRecord({
			savedAt: 999,
			rows: { a: { row: { nested: { zero: -0, a: 1, b: 2 }, id: 'a' }, rev: 1 } }
		})
	);
	expect(fpReordered).toBe(fpBase);
	expect(recordFingerprint(makeRecord({ meta: null }))).not.toBe(fpBase);
	expect(recordFingerprint(makeRecord({ meta: { x: 1 } }))).not.toBe(recordFingerprint(makeRecord({ meta: null })));

	const cyclic: Record<string, JsonValue> = {};
	cyclic.self = cyclic;
	expect(() => recordFingerprint(makeRecord({ meta: cyclic }))).toThrow(TypeError);
	expect(() => recordFingerprint(makeRecord({ meta: Number.NaN }))).toThrow(TypeError);
	const corruptRecord = (badMeta: object) => {
		const record = makeRecord();
		// SAFETY: Deliberately inject a non-JSON value to verify corrupted custom CacheAdapter records throw.
		return { ...record, meta: badMeta as JsonValue };
	};
	expect(() => recordFingerprint(corruptRecord(new Date()))).toThrow(TypeError);
	expect(() => recordFingerprint(corruptRecord({ toJSON: () => 1 }))).toThrow(TypeError);

	let depth128: JsonValue = 0;
	for (let i = 0; i < 128; i++) {
		depth128 = [depth128];
	}
	expect(recordFingerprint(makeRecord({ meta: depth128 }))).toEqual(expect.any(String));
	expect(() => recordFingerprint(makeRecord({ meta: [depth128] }))).toThrow(TypeError);
	expect(isValidCachedWindowRecord(makeRecord({ meta: depth128 }))).toBe(true);
	expect(isValidCachedWindowRecord(makeRecord({ meta: [depth128] }))).toBe(false);

	// EDGE_CASE: Getters on meta, nested meta, rows.a, and rows.a.row must be rejected without ever being invoked.
	const getterSpy = vi.fn(() => ({ id: 'a' }));
	const withMetaGetter = { ...makeRecord() };
	Object.defineProperty(withMetaGetter, 'meta', { enumerable: true, get: getterSpy });
	const withNestedMetaGetter = makeRecord();
	const nestedMeta = {};
	Object.defineProperty(nestedMeta, 'x', { enumerable: true, get: getterSpy });
	const withRowsEntryGetter = { ...makeRecord(), rows: {} };
	Object.defineProperty(withRowsEntryGetter.rows, 'a', { enumerable: true, get: getterSpy });
	const rowWithGetter = { rev: 1 };
	Object.defineProperty(rowWithGetter, 'row', { enumerable: true, get: getterSpy });
	const withRowFieldGetter = { ...makeRecord(), rows: { a: rowWithGetter } };
	const missingIds = { ...makeRecord(), ids: undefined };
	const missingRowForId = makeRecord({ ids: ['a'], rows: {}, savedAt: 999_999 });
	const nonEnumerableRows: Record<string, unknown> = {};
	Object.defineProperty(nonEnumerableRows, 'a', { value: 123, enumerable: false });
	const withNonEnumerableRow = { ...makeRecord(), rows: nonEnumerableRows };
	const withToJsonRecord = { ...makeRecord(), toJSON: () => ({}) };

	for (const corrupt of [
		makeRecord({ meta: Number.NaN }),
		missingIds,
		missingRowForId,
		withNonEnumerableRow,
		withToJsonRecord,
		withMetaGetter,
		// SAFETY: Deliberately inject getter objects to verify untrusted CacheAdapter records are rejected without invoking accessors.
		{ ...withNestedMetaGetter, meta: nestedMeta as JsonValue },
		withRowsEntryGetter,
		withRowFieldGetter
	]) {
		expect(isValidCachedWindowRecord(corrupt)).toBe(false);
		const badCache: CacheAdapter = {
			// SAFETY: Deliberately return a corrupt record from a custom CacheAdapter to verify clean cache-miss recovery.
			load: async () => corrupt as CachedWindowRecord,
			saveAtomic: async () => true,
			delete: async () => {},
			clearAll: async () => {}
		};
		const wBad = wire();
		const badClient = app(wBad, { cache: badCache });
		using badControl = badClient.$client;
		const badWin = badClient.items(params).window();
		await expect.poll(() => wBad.adds.length).toBe(1);
		expect([badWin.dataState(), badWin.row('a'), wBad.adds[0]?.at]).toEqual(['none', undefined, undefined]);
		expect(badControl.stats().lastError).toBeDefined();
		badWin.dispose();
		expect(badControl.stats().windows).toBe(0);
	}
	expect(getterSpy).not.toHaveBeenCalled();
});

it('refreshes sibling window epochToken permits after an epoch transition so sibling repairs and deltas persist', async () => {
	const storage = memoryCacheAdapter();
	const w = wire();
	const client = app(w, { cache: storage });
	using _control = client.$client;

	using win1 = client.items(params).window({ limit: 1 });
	using win2 = client.items(params).window({ limit: 2 });
	await expect.poll(() => w.adds.length).toBe(2);

	const init1 = win1.refresh();
	const init2 = win2.refresh();
	await expect.poll(() => w.reads.length).toBe(2);
	w.snapshot(0, { items: [row] }, 1, 'e1');
	w.snapshot(1, { items: [row] }, 1, 'e1');
	await Promise.all([init1, init2]);

	const key2 = stableJson([reader, 'items\0' + stableJson(params), stableJson([null, 2, null])]);
	await expect.poll(async () => (await storage.load(key2))?.epoch).toBe('e1');

	// EDGE_CASE: win1 bumps the scope to e2 while sibling win2 is still on e1 (entering repairing); win2's permit must still refresh.
	const bump = win1.refresh();
	await expect.poll(() => w.reads.length).toBe(3);
	w.snapshot(2, { items: [{ key: 'a', row: { id: 'a', text: 'e2' }, rev: 2 }] }, 2, 'e2');
	await bump;

	await expect.poll(() => w.reads.length).toBe(4);
	w.snapshot(
		3,
		{
			items: [
				{ key: 'a', row: { id: 'a', text: 'e2' }, rev: 2 },
				{ key: 'b', row: { id: 'b', text: 'e2-sibling' }, rev: 3 }
			]
		},
		2,
		'e2'
	);
	await expect
		.poll(async () => await storage.load(key2))
		.toMatchObject({
			epoch: 'e2',
			checkpoint: 2,
			ids: ['a', 'b'],
			rows: { b: { row: { id: 'b', text: 'e2-sibling' } } }
		});
});

it('synchronously invalidates an opening window when revocation defers eviction behind a Web Lock', async () => {
	const storage = memoryCacheAdapter();
	await seed(storage, 'items', [row], 1);
	await seed(storage, 'items', [row], 2);
	const bus = createMemoryMultiTabBus();
	const channel = `sync-evict-open-${crypto.randomUUID()}`;
	const lockRelease = deferred<void>();
	const scopeKey = 'items\0' + stableJson(params);
	const w = wire();
	let gatedFirstOpen = false;
	const openReadRelease = deferred<void>();
	const openReadEntered = deferred<void>();
	const gatedCache: CacheAdapter = {
		...storage,
		readForOpen: async (key, identity) => {
			const res = await storage.readForOpen!(key, identity);
			if (!gatedFirstOpen && key.includes(',2,')) {
				gatedFirstOpen = true;
				openReadEntered.resolve();
				await openReadRelease.promise;
			}
			return res;
		}
	};
	const client = app(w, {
		cache: gatedCache,
		tabId: 'tab-a',
		multiTab: { channelName: channel, port: bus.createTabPort('tab-a'), locks: bus.locks },
		cacheSaveDebounceMs: 0
	});
	using _control = client.$client;

	using first = client.items(params).window({ limit: 1 });
	await expect.poll(() => w.adds.length).toBe(1);

	using second = client.items(params).window({ limit: 2 });
	await openReadEntered.promise;
	// EDGE_CASE: Hold the scope eviction lock so #evictCache defers runEvict() behind the lock while second finishes readForOpen.
	const heldLock = bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, () => lockRelease.promise);
	await new Promise((resolve) => setTimeout(resolve, 10));

	w.revoke(w.adds[0]!);
	await expect.poll(() => first.status()).toBe('revoked');
	openReadRelease.resolve();
	await new Promise((resolve) => setTimeout(resolve, 25));
	expect([second.dataState(), second.row('a')]).toEqual(['none', undefined]);
	lockRelease.resolve();
	await heldLock;
	await expect.poll(() => w.adds.length).toBe(2);
	expect([second.dataState(), second.row('a')]).toEqual(['none', undefined]);
});
