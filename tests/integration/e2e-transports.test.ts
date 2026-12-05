import { Schema } from 'effect';
import { describe, expect, it, vi } from 'vite-plus/test';

import {
	connect,
	createMemoryMultiTabBus,
	httpSseTransport,
	memoryCacheAdapter,
	wsTransport
} from '../../src/client/core.ts';
import type { ClientWebSocketLike, ConnectOptions, StreamHandlers, SyncTransport } from '../../src/client/core.ts';
import { effectClientCodecAdapter } from '../../src/client/effect.ts';
import { collection, contract, events, lens } from '../../src/contract/index.ts';
import {
	createNodeSseSink,
	makeScopeKey,
	makeSourceScope,
	memoryLog,
	REVISION_STRIDE,
	serve,
	txLog
} from '../../src/server/index.ts';
import type {
	NodeRawSocketLike,
	NodeSseResponseLike,
	ServeOptions,
	ServerImpl,
	WebSocketLike
} from '../../src/server/index.ts';
import {
	decodeClientFrame,
	decodeDeltaBody,
	decodeServerFrame,
	encodeWireFrame,
	parseWireLine,
	PROTOCOL_VERSION,
	syncError
} from '../../src/shared/index.ts';
import type { ClientWireFrame, ResFrame, SnapshotReqFrame, SubFrame, WelcomeFrame } from '../../src/shared/index.ts';

const params = { board: 'main' };
const principal = { tenantId: 'tenant', principalId: 'reader', actorId: 'reader', authSession: 'session' };
const base = 'http://sync.test/sync';
const paramsSchema = Schema.Struct({ board: Schema.String });
const note = Schema.Struct({ id: Schema.String, title: Schema.String });
type Note = typeof note.Type;

const head = collection('turnHeads', { params: paramsSchema, item: note, key: (row) => row.id });
const notes = collection('notes', {
	params: paramsSchema,
	item: note,
	key: (row) => row.id,
	sort: (row) => [row.id],
	attached: { head },
	actions: (action) => ({
		create: action({
			input: note,
			output: note,
			keys: (_, row) => [row.id],
			apply: (tx, row) => tx.put(row)
		}),
		rename: action({
			input: note,
			output: note,
			retry: 'safe',
			keys: (_, row) => [row.id],
			apply: (tx, row) => tx.patch(row.id, { title: row.title })
		}),
		remove: action({
			input: Schema.String,
			keys: (_, id) => [id],
			apply: (tx, id) => tx.remove(id)
		})
	})
});
const notices = events('notices', { params: paramsSchema, event: Schema.String });
const definition = contract({ notes, notices }, { version: 'v1' });
const scope = makeScopeKey('notes', params);

function row(id: string, title = id): Note {
	return { id, title };
}

function seed(count: number): Note[] {
	return Array.from({ length: count }, (_, i) => row(String(i).padStart(3, '0')));
}

function gate() {
	let resolve!: () => void;
	const promise = new Promise<void>((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

function database(initial: readonly Note[] = []) {
	const rows = new Map(initial.map((item) => [item.id, item]));
	const headFor = (item: Note) => row('head-' + item.id, item.title);
	const commits: string[] = [];
	let beforeCommit: (item: Note) => Promise<void> = async () => {};
	let beforeRead: (after: string | undefined, signal: AbortSignal | undefined) => Promise<void> = async () => {};
	function server(
		log: ReturnType<typeof memoryLog> | ReturnType<typeof txLog> = txLog(),
		options?: { readonly version?: string; readonly limits?: ServeOptions<typeof definition.feeds>['limits'] }
	) {
		const impl: ServerImpl<typeof definition.feeds> = {
			notes: {
				check() {},
				async snapshot({ after, limit, signal }) {
					await beforeRead(after, signal);
					const eligible = Array.from(rows.values()).filter(({ id }) => after === undefined || id > after);
					eligible.sort((left, right) => left.id.localeCompare(right.id));
					const items = eligible.slice(0, limit);
					const last = items.at(-1)?.id;
					const next = eligible.length > limit ? last : undefined;
					return {
						at: log.head(principal.tenantId),
						epoch: log.epoch,
						items,
						attached: { head: items.map(headFor) },
						next: next ?? 'end',
						range: {
							from: after === undefined ? undefined : [after],
							to: next === undefined ? undefined : [next],
							fromInclusive: false
						},
						bound: next === undefined ? undefined : [next]
					};
				},
				actions: {
					create: {
						check() {},
						async commit({ input, emit }) {
							commits.push('create:' + input.title);
							await beforeCommit(input);
							if (rows.has(input.id)) {
								throw syncError('Conflict', 'Note already exists');
							}
							rows.set(input.id, input);
							emit.upsert(input);
							emit.attachUpsert('head', headFor(input));
							return input;
						}
					},
					rename: {
						check() {},
						async commit({ input, emit }) {
							commits.push('rename:' + input.title);
							await beforeCommit(input);
							if (!rows.has(input.id)) {
								throw syncError('NotFound', 'Note missing');
							}
							rows.set(input.id, input);
							emit.upsert(input);
							emit.attachUpsert('head', headFor(input));
							return input;
						}
					},
					remove: {
						check() {},
						commit({ input, emit }) {
							rows.delete(input);
							emit.remove(input);
							emit.attachRemove('head', 'head-' + input);
						}
					}
				}
			},
			notices: { check() {} }
		};
		return serve(options?.version ? contract(definition.feeds, { version: options.version }) : definition, impl, {
			log,
			limits: options?.limits,
			codecs: effectClientCodecAdapter,
			authenticate: () => principal
		});
	}
	return {
		server,
		rows,
		commits,
		onCommit(hook: typeof beforeCommit) {
			beforeCommit = hook;
		},
		onRead(hook: typeof beforeRead) {
			beforeRead = hook;
		}
	};
}

type Server = ReturnType<ReturnType<typeof database>['server']>;
type TransportKind = 'httpSse' | 'ws';

function decodeClient(raw: string): ClientWireFrame {
	const decoded = decodeClientFrame(raw);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

function parseControl(raw: string): ClientWireFrame[] {
	const frames: unknown = JSON.parse(raw);
	if (!Array.isArray(frames)) {
		throw new Error('Expected a control batch');
	}
	return frames.map((frame: unknown) => decodeClient(JSON.stringify(frame)));
}

function network(kind: TransportKind, server: Pick<Server, 'fetch' | 'attachWebSocket'>) {
	const incoming: string[] = [];
	const outgoing: string[] = [];
	const sent: ClientWireFrame[] = [];
	const sockets: ReturnType<Server['attachWebSocket']>[] = [];
	let opens = 0;
	let bufferedAmount = 0;
	let acceptLine = (_line: string) => true;
	let beforeResponse: (frame: ResFrame) => Promise<void> = async () => {};
	let beforeRequest: (frame: ClientWireFrame) => Promise<void> = async () => {};
	const controls: Request[] = [];

	async function forward(raw: string, deliver: () => void) {
		const frame = decodeServerFrame(raw);
		if (frame.ok && frame.value.t === 'res') {
			await beforeResponse(frame.value);
		}
		deliver();
	}

	function transport(): SyncTransport {
		const wire =
			kind === 'httpSse'
				? httpSseTransport(base, {
						async fetch(input, init) {
							const request = new Request(input, init);
							const { pathname } = new URL(request.url);
							if (pathname.endsWith('/control')) {
								controls.push(request.clone());
								sent.push(...parseControl(await request.clone().text()));
							} else if (request.method === 'POST') {
								const frame = decodeClient(await request.clone().text());
								sent.push(frame);
								await beforeRequest(frame);
							}
							const response = await server.fetch(request);
							if (pathname.includes('/actions/')) {
								await forward(await response.clone().text(), () => {});
							}
							return response;
						}
					})
				: wsTransport(base.replace('http:', 'ws:'), {
						createWebSocket() {
							const events = new EventTarget();
							let closed = false;
							function close() {
								if (!closed) {
									closed = true;
									session.onClose();
									const event = Object.assign(new Event('close'), { reason: 'Socket closed' });
									queueMicrotask(() => events.dispatchEvent(event));
								}
							}
							const peer: WebSocketLike = {
								get bufferedAmount() {
									return bufferedAmount;
								},
								send(data) {
									const raw = typeof data === 'string' ? data : new TextDecoder().decode(data);
									outgoing.push(raw);
									forward(raw, () => {
										if (!closed) {
											events.dispatchEvent(new MessageEvent('message', { data: raw }));
										}
									}).catch(close);
								},
								close
							};
							const session = server.attachWebSocket(peer, principal);
							sockets.push(session);
							const client: ClientWebSocketLike = {
								addEventListener: events.addEventListener.bind(events),
								removeEventListener: events.removeEventListener.bind(events),
								send(data) {
									if (typeof data !== 'string') {
										throw new Error('Expected a text frame');
									}
									const frame = decodeClient(data);
									sent.push(frame);
									beforeRequest(frame)
										.then(() => session.onMessage(data))
										.catch(close);
								},
								close
							};
							queueMicrotask(() => events.dispatchEvent(new Event('open')));
							return client;
						}
					});
		return {
			...wire,
			connectStream(hello, handlers) {
				opens++;
				if (kind === 'httpSse') {
					sent.push(hello);
				}
				return wire.connectStream(hello, {
					...handlers,
					onLine(line) {
						incoming.push(line);
						if (acceptLine(line)) {
							handlers.onLine(line);
						}
					}
				});
			}
		};
	}
	return {
		transport,
		incoming,
		controls,
		sockets,
		sent,
		opens: () => opens,
		actions: () => sent.filter((frame) => frame.t === 'req' && frame.op === 'action'),
		setBufferedAmount(bytes: number) {
			bufferedAmount = bytes;
		},
		snapshotChunks() {
			return outgoing.flatMap((line) => {
				const frame = decodeServerFrame(line);
				return frame.ok && frame.value.t === 'res' && frame.value.ok && frame.value.chunkId !== undefined
					? [frame.value]
					: [];
			});
		},
		filterLines(accept: typeof acceptLine) {
			acceptLine = accept;
		},
		beforeResponse(hook: typeof beforeResponse) {
			beforeResponse = hook;
		},
		beforeRequest(hook: typeof beforeRequest) {
			beforeRequest = hook;
		}
	};
}

function client(wire: ReturnType<typeof network>, options?: Partial<ConnectOptions>, version = definition.version) {
	return connect(contract(definition.feeds, { version }), {
		transport: wire.transport(),
		codecs: effectClientCodecAdapter,
		reconnectBaseMs: 1,
		jobPollIntervalMs: 60_000,
		...options
	});
}

describe.each(['httpSse', 'ws'] as const)('%s conformance', (kind) => {
	it('gates optimistic create → rename → rename even while the first receipt is delayed, then deletes', async () => {
		const db = database();
		using server = db.server();
		const wire = network(kind, server);
		const written = gate();
		db.onCommit((item) => (item.title === 'initial' ? written.promise : Promise.resolve()));
		const receipt = gate();
		wire.beforeResponse((frame) =>
			frame.ok &&
			frame.data &&
			typeof frame.data === 'object' &&
			'title' in frame.data &&
			frame.data.title === 'initial'
				? receipt.promise
				: Promise.resolve()
		);
		const app = client(wire);
		using session = app.$client;
		using window = app.notes(params).window();
		await expect.poll(() => window.status()).toBe('live');
		const { act } = app.notes(params);
		const first = act.create(row('new', 'initial'));
		const second = act.rename(row('new', 'A'));
		const third = act.rename(row('new', 'B'));
		const done = Promise.all([first, second, third]);
		done.catch(() => {});
		try {
			await expect.poll(() => window.row('new')).toEqual(row('new', 'B'));
			await expect.poll(() => db.commits).toEqual(['create:initial']);
			expect(wire.actions().map(({ action }) => action)).toEqual(['create']);
			written.resolve();
			await expect.poll(() => db.rows.get('new')).toEqual(row('new', 'initial'));
			await expect.poll(() => window.attached('head', 'head-new')).toEqual(row('head-new', 'initial'));
			expect(wire.actions().map(({ action }) => action)).toEqual(['create']);
			receipt.resolve();
			expect(await done).toEqual([row('new', 'initial'), row('new', 'A'), row('new', 'B')]);
			await expect.poll(() => session.stats().pendingActions).toBe(0);
			expect(db.commits).toEqual(['create:initial', 'rename:A', 'rename:B']);
			expect(db.rows.get('new')).toEqual(row('new', 'B'));
			expect(window.row('new')).toEqual(row('new', 'B'));
			await act.remove('new');
			await expect.poll(() => window.ids()).toEqual([]);
			expect(db.rows.has('new')).toBe(false);
		} finally {
			written.resolve();
			receipt.resolve();
		}
	});

	it.each([
		{ limit: 1, visibility: 'unloaded' },
		{ limit: 2, visibility: 'loaded' }
	])('cancels the dependent rename after colliding with a $visibility existing row', async ({ limit }) => {
		const db = database(seed(2));
		using server = db.server();
		const wire = network(kind, server);
		const app = client(wire);
		using _session = app.$client;
		using window = app.notes(params).window({ limit });
		await expect.poll(() => window.status()).toBe('live');
		expect(window.ids()).toEqual(seed(limit).map(({ id }) => id));
		const failed = gate();
		db.onCommit((item) => (item.title === 'collision' ? failed.promise : Promise.resolve()));
		const { act } = app.notes(params);
		const create = act.create(row('001', 'collision'));
		const rename = act.rename(row('001', 'Bad'));
		const outcomes = Promise.allSettled([create, rename]);
		try {
			await expect.poll(() => db.commits).toEqual(['create:collision']);
			expect(wire.actions().map(({ action }) => action)).toEqual(['create']);
		} finally {
			failed.resolve();
		}
		const results = await outcomes;
		await window.extend();
		expect({
			results,
			actions: wire.actions().map(({ action }) => action),
			persisted: db.rows.get('001'),
			visible: window.row('001')
		}).toEqual({
			results: [
				{ status: 'rejected', reason: expect.objectContaining({ _tag: 'Conflict' }) },
				{ status: 'rejected', reason: expect.objectContaining({ _tag: 'Conflict' }) }
			],
			actions: ['create'],
			persisted: row('001'),
			visible: row('001')
		});
	});

	it('fences unsafe attempt 2 after a memory-log restart but executes safe attempt 2 once', async () => {
		const db = database([row('existing')]);
		const firstLog = memoryLog();
		const secondLog = memoryLog();
		using first = db.server(firstLog);
		using second = db.server(secondLog);
		let active = first;
		const wire = network(kind, {
			fetch: (request) => active.fetch(request),
			attachWebSocket: (...args) => active.attachWebSocket(...args)
		});
		const received = gate();
		wire.beforeRequest((frame) => {
			if (frame.t === 'req' && frame.op === 'action' && frame.attempt === 1 && frame.action === 'rename') {
				return received.promise.then(() => {
					throw new Error('Request lost during restart');
				});
			}
			return Promise.resolve();
		});
		const lost = gate();
		wire.beforeResponse(async (frame) => {
			if (frame.ok && frame.epoch === firstLog.epoch) {
				await lost.promise;
				throw new Error('Response lost during restart');
			}
		});
		const app = client(wire);
		using session = app.$client;
		await expect.poll(() => session.isConnected()).toBe(true);
		const { act } = app.notes(params);
		const unsafe = act.create(row('unsafe'));
		unsafe.catch(() => {});
		const safe = act.rename(row('existing', 'retried'));
		safe.catch(() => {});
		try {
			await expect
				.poll(() => wire.actions().map(({ action, attempt }) => [action, attempt]))
				.toEqual([
					['create', 1],
					['rename', 1]
				]);
			await expect.poll(() => db.rows.has('unsafe')).toBe(true);
			expect(firstLog.epoch).not.toBe(secondLog.epoch);
			active = second;
			first.dispose();
			lost.resolve();
			await expect(unsafe).rejects.toMatchObject({ _tag: 'OutcomeUnknown', retryable: false });
			expect(await safe).toEqual(row('existing', 'retried'));
			for (const action of ['create', 'rename']) {
				const attempts = wire.actions().filter((frame) => frame.action === action);
				expect(attempts.map(({ attempt }) => attempt)).toEqual([1, 2]);
				expect(new Set(attempts.map(({ mutationId }) => mutationId)).size).toBe(1);
			}
			expect(db.commits).toEqual(['create:unsafe', 'rename:retried']);
		} finally {
			lost.resolve();
			received.resolve();
		}
	});
});

function trackedCache() {
	const cache = memoryCacheAdapter();
	const saveAtomic = vi.fn(cache.saveAtomic.bind(cache));
	return { ...cache, saveAtomic, delete: vi.fn(cache.delete.bind(cache)) };
}

function cacheEntry(cache: ReturnType<typeof trackedCache>) {
	const entry = cache.saveAtomic.mock.lastCall;
	if (!entry) {
		throw new Error('No cache save');
	}
	return entry;
}

describe.each(['httpSse', 'ws'] as const)('%s cache and jobs', (kind) => {
	it('restores a two-page window and attached heads atomically, fences stale saves, and drops an old version', async () => {
		const db = database(seed(4));
		const log = txLog();
		using server = db.server(log);
		const wire = network(kind, server);
		const cache = trackedCache();
		{
			const app = client(wire, { cache });
			using _session = app.$client;
			using window = app.notes(params).window({ limit: 2 });
			await expect.poll(() => window.ids()).toEqual(['000', '001']);
			expect(window.hasMore()).toBe(true);
			await window.extend();
			expect(window.ids()).toEqual(['000', '001', '002', '003']);
			expect(window.attached('head', 'head-002')).toEqual(row('head-002', '002'));
			await expect.poll(() => cacheEntry(cache)[1].ids).toEqual(['000', '001', '002', '003']);
		}
		const [key, old, version] = cacheEntry(cache);
		expect(await cache.load(key)).toMatchObject({
			ids: ['000', '001', '002', '003'],
			attached: {
				head: { 'head-000': { row: row('head-000', '000') }, 'head-002': { row: row('head-002', '002') } }
			}
		});
		const writer = client(wire);
		using writerSession = writer.$client;
		await expect.poll(() => writerSession.isConnected()).toBe(true);
		await writer.notes(params).act.rename(row('002', 'fresh'));

		const restored = client(wire, { cache });
		using _restoredSession = restored.$client;
		using restoredWindow = restored.notes(params).window({ limit: 2 });
		const firstView: { ids: readonly string[]; head?: Note }[] = [];
		restoredWindow.subscribeIds(() => {
			if (restoredWindow.ids().length > 0 && firstView.length === 0) {
				firstView.push({ ids: restoredWindow.ids(), head: restoredWindow.attached('head', 'head-002') });
			}
		});
		await expect.poll(() => restoredWindow.row('002')).toEqual(row('002', 'fresh'));
		expect(firstView).toEqual([{ ids: old.ids, head: row('head-002', '002') }]);
		await expect.poll(() => restoredWindow.status()).toBe('live');
		expect
			.soft({ ids: restoredWindow.ids(), head: restoredWindow.attached('head', 'head-002') })
			.toEqual({ ids: old.ids, head: row('head-002', 'fresh') });
		await expect.poll(async () => (await cache.load(key))?.checkpoint).toBeGreaterThan(old.checkpoint);
		const fresh = await cache.load(key);
		expect(await cache.saveAtomic(key, old, version)).toBe(false);
		expect(await cache.load(key)).toEqual(fresh);
		restored.$client.dispose();

		const read = gate();
		db.onRead(() => read.promise);
		using upgraded = db.server(log, { version: 'v2' });
		const updatedApp = client(network(kind, upgraded), { cache }, 'v2');
		using _updatedSession = updatedApp.$client;
		using updatedWindow = updatedApp.notes(params).window({ limit: 2 });
		try {
			await expect.poll(() => cache.delete.mock.calls).toContainEqual([key]);
			expect(updatedWindow.ids()).toEqual([]);
			expect(updatedWindow.attached('head', 'head-002')).toBeUndefined();
			expect(await cache.load(key)).toBeUndefined();
		} finally {
			read.resolve();
		}
		await expect.poll(() => updatedWindow.ids()).toEqual(['000', '001']);
		await expect.poll(async () => (await cache.load(key))?.contractVersion).toBe('v2');
	});

	it('reattaches a durable rollback from a fresh client and wakes both waiters via $actor', async () => {
		const versions = collection('versions', {
			params: paramsSchema,
			item: note,
			key: (item) => item.id,
			actions: (action) => ({
				rollback: action({ input: Schema.String, output: Schema.String, outcome: Schema.String })
			})
		});
		const jobs = contract({ versions });
		const log = txLog();
		const status = vi.fn((jobId: string) => {
			const job = log.getJob(principal.tenantId, jobId);
			if (!job || job.action !== 'rollback') {
				throw syncError('NotFound', 'Unknown rollback');
			}
			return job.status === 'done' && typeof job.outcome === 'string'
				? ({ status: 'done', outcome: job.outcome } as const)
				: ({ status: 'pending' } as const);
		});
		using server = serve(
			jobs,
			{
				versions: {
					check() {},
					snapshot: () => ({ at: 0, items: [], range: {}, next: 'end' }),
					actions: {
						rollback: {
							check() {},
							commit: ({ input }) => ({ jobId: 'rollback-job', output: input }),
							status: ({ jobId }) => status(jobId)
						}
					}
				}
			},
			{ log, codecs: effectClientCodecAdapter, authenticate: () => principal }
		);
		const wire = network(kind, server);
		const first = connect(jobs, {
			transport: wire.transport(),
			codecs: effectClientCodecAdapter,
			jobPollIntervalMs: 60_000
		});
		using firstSession = first.$client;
		await expect.poll(() => firstSession.isConnected()).toBe(true);
		const { output, jobId, outcome } = await first.versions(params).act.rollback('version-1');
		expect(output).toBe('version-1');
		const job = log.getJob(principal.tenantId, jobId);
		expect(job).toMatchObject({ status: 'pending', action: 'rollback' });
		if (!job) {
			throw new Error('Rollback was not recorded');
		}
		const fresh = connect(jobs, {
			transport: wire.transport(),
			codecs: effectClientCodecAdapter,
			jobPollIntervalMs: 60_000
		});
		using freshSession = fresh.$client;
		await expect.poll(() => freshSession.isConnected()).toBe(true);
		const reattached = fresh.versions(params).job.rollback(jobId);
		reattached.catch(() => {});
		await expect.poll(() => [status.mock.calls.length, server.stats().router.subscriptions]).toEqual([2, 2]);
		log.putJob({ ...job, status: 'done', outcome: 'restored', updatedAt: Date.now() });
		server.publishActor(principal.tenantId, principal.actorId, { jobId });
		expect(await Promise.all([outcome, reattached])).toEqual(['restored', 'restored']);
		expect(status).toHaveBeenCalledTimes(4);
	});
});

describe('WebSocket read controls', () => {
	it('sends a 70 KiB action receipt and large snapshot frames to a drained socket', async () => {
		using server = database().server(txLog(), {
			limits: { maxFrameBytes: 96 * 1024, maxPendingBytesPerConn: 64 * 1024 }
		});
		const send = vi.fn<WebSocketLike['send']>();
		const close = vi.fn();
		const session = server.attachWebSocket({ send, close, bufferedAmount: 0 }, principal);
		const message = (frame: ClientWireFrame) => session.onMessage(encodeWireFrame(frame));
		await message({
			t: 'hello',
			v: PROTOCOL_VERSION,
			contractVersion: definition.version,
			clientId: 'large',
			term: 1
		});
		const input = row('large', 'x'.repeat(70 * 1024));
		await message({
			t: 'req',
			op: 'action',
			reqId: 'write',
			feed: 'notes',
			action: 'create',
			params,
			input,
			mutationId: 'large',
			attempt: 1,
			clientNamespace: 'large'
		});
		expect(decodeServerFrame(String(send.mock.lastCall?.[0]))).toMatchObject({
			ok: true,
			value: { t: 'res', reqId: 'write', ok: true, data: input, at: 1 }
		});

		// EDGE_CASE: A single returned row is larger than the backlog threshold.
		await message({ t: 'req', op: 'snapshot', reqId: 'read', feed: 'notes', params });
		expect(send.mock.calls.map(([raw]) => decodeServerFrame(String(raw)))).toContainEqual(
			expect.objectContaining({
				ok: true,
				value: expect.objectContaining({
					reqId: 'read',
					ok: true,
					done: true,
					data: { items: [expect.objectContaining({ row: input })] }
				})
			})
		);
		expect(close).not.toHaveBeenCalled();
	});

	it('reassembles a chunked snapshot, cancels only the read, and purges revoked state and cache', async () => {
		const items = seed(12).map(({ id }) => row(id, id.repeat(50)));
		const db = database(items);
		using server = db.server(txLog(), { limits: { maxFrameBytes: 2400 } });
		const wire = network('ws', server);
		const cache = trackedCache();
		const app = client(wire, { cache });
		using _session = app.$client;
		using window = app.notes(params).window({ limit: 8 });
		await expect.poll(() => window.ids()).toEqual(items.slice(0, 8).map(({ id }) => id));
		const chunks = wire.snapshotChunks();
		expect(chunks.length).toBeGreaterThan(1);
		expect(chunks.map(({ chunkId }) => chunkId)).toEqual(chunks.map((_, i) => i));
		expect(chunks.map(({ done }) => done)).toEqual(chunks.map((_, i) => i === chunks.length - 1));
		expect(window.row('007')).toEqual(items[7]);
		expect(window.attached('head', 'head-007')).toEqual(row('head-007', items[7]?.title));
		await expect.poll(() => cache.saveAtomic.mock.calls.length).toBeGreaterThan(0);
		const [key] = cacheEntry(cache);

		const readStarted = gate();
		const aborted = gate();
		db.onRead(async (after, signal) => {
			if (after !== undefined) {
				signal?.addEventListener('abort', aborted.resolve, { once: true });
				readStarted.resolve();
				await aborted.promise;
			}
		});
		const release = gate();
		db.onCommit(() => release.promise);
		const extend = window.extend();
		extend.catch(() => {});
		const write = app.notes(params).act.rename(row('000', 'accepted'));
		write.catch(() => {});
		try {
			await readStarted.promise;
			await expect.poll(() => db.commits).toEqual(['rename:accepted']);
			await window.refresh();
			await expect(extend).rejects.toMatchObject({ _tag: 'Cancelled' });
			await aborted.promise;
			expect(wire.sent).toContainEqual(expect.objectContaining({ t: 'req', op: 'cancel' }));
			expect(window.row('000')).toEqual(row('000', 'accepted'));
			release.resolve();
			expect(await write).toEqual(row('000', 'accepted'));
		} finally {
			release.resolve();
			aborted.resolve();
		}

		const finishRevoked = gate();
		db.onCommit(() => finishRevoked.promise);
		const revoked = app.notes(params).act.rename(row('000', 'overlay'));
		revoked.catch(() => {});
		try {
			await expect.poll(() => window.row('000')).toEqual(row('000', 'overlay'));
			expect(window.attached('head', 'head-000')).toEqual(row('head-000', 'accepted'));
			server.revokeScope(principal.principalId, scope);
			await expect(revoked).rejects.toMatchObject({ _tag: 'Revoked' });
			expect(window.status()).toBe('revoked');
			expect(window.ids()).toEqual([]);
			expect(window.row('000')).toBeUndefined();
			expect(window.attached('head', 'head-000')).toBeUndefined();
			await expect.poll(() => cache.load(key)).toBeUndefined();
		} finally {
			finishRevoked.resolve();
		}
	});
	it('purges a live window before closing a backed-up WebSocket', async () => {
		const item = row('a');
		using server = database([item]).server();
		const wire = network('ws', server);
		const cache = trackedCache();
		const app = client(wire, { cache });
		using _session = app.$client;
		using window = app.notes(params).window();
		await expect.poll(() => window.status()).toBe('live');
		expect(window.row(item.id)).toEqual(item);
		await expect.poll(() => cache.saveAtomic.mock.calls.length).toBeGreaterThan(0);
		const [key] = cacheEntry(cache);
		wire.setBufferedAmount(1);

		server.revokeScope(principal.principalId, scope);

		expect(
			wire.incoming.some((line) => {
				const frame = decodeServerFrame(line);
				return frame.ok && frame.value.t === 'revoked';
			})
		).toBe(true);
		await expect.poll(() => window.status()).toBe('revoked');
		expect(window.row(item.id)).toBeUndefined();
		expect(server.stats().router.connections).toBe(0);
		await expect.poll(() => cache.load(key)).toBeUndefined();
	});
});

it('rejects an explicit revision above its commit range and replays the later row over the stale snapshot', async () => {
	const log = memoryLog();
	const old = row('a', 'before');
	const updated = row('a', 'after');
	log.append({
		tenantId: principal.tenantId,
		feedName: 'notes',
		scopeKey: scope,
		sourceScope: makeSourceScope(principal.tenantId, 'notes', params),
		now: Date.now(),
		ops: [{ op: 'upsert', key: old.id, row: old, rev: 1 }]
	});
	let revision = 2 * REVISION_STRIDE;
	using server = serve(
		definition,
		{
			notes: {
				check() {},
				snapshot: () => ({ at: 1, items: [old], range: {}, next: 'end' }),
				actions: {
					create: { check() {}, commit: ({ input }) => input },
					remove: { check() {}, commit() {} },
					rename: {
						check() {},
						commit({ input, emit }) {
							emit.upsert(input, revision);
							return input;
						}
					}
				}
			},
			notices: { check() {} }
		},
		{ log, codecs: effectClientCodecAdapter, authenticate: () => principal }
	);
	const post = (path: string, payload: object) =>
		server.fetch(
			new Request(base + path, {
				method: 'POST',
				body: JSON.stringify(payload)
			})
		);
	const write = (mutationId: string) =>
		post('/notes/actions/rename', {
			params,
			input: updated,
			mutationId,
			attempt: 1,
			clientNamespace: 'revision'
		});

	expect(await (await write('stale')).json()).toMatchObject({ ok: false });
	expect(log.head(principal.tenantId)).toBe(1);
	revision = REVISION_STRIDE + 1;
	expect(await (await write('current')).json()).toMatchObject({ ok: true, at: 2 });
	expect(await (await post('/notes', { params })).json()).toMatchObject({
		ok: true,
		at: 2,
		data: { items: [{ key: updated.id, row: updated, rev: revision }] }
	});
});

function nodeResponse() {
	const writes: (Uint8Array | string)[] = [];
	const events: string[] = [];
	const res = {
		writableLength: 0,
		writeHead: vi.fn<NodeSseResponseLike['writeHead']>(),
		write(chunk: Uint8Array | string) {
			writes.push(chunk);
			events.push('write');
			return false;
		},
		end: vi.fn(),
		destroy: vi.fn(),
		socket: {
			setNoDelay: vi.fn()
		},
		on: vi.fn<NodeSseResponseLike['on']>()
	} satisfies NodeSseResponseLike;
	return {
		res,
		writes,
		events,
		text: () => writes.map((chunk) => (typeof chunk === 'string' ? chunk : new TextDecoder().decode(chunk)))
	};
}

it('writes each Node SSE frame once without treating Node backpressure as a failed write', () => {
	const { res, writes, events, text } = nodeResponse();
	const closed = vi.fn();
	const sink = createNodeSseSink(res, closed);
	const payload = new TextEncoder().encode('{"ops":[]}');
	expect(sink.writeCoalescedDelta('tab:1', payload)).toBe(true);
	expect(writes).toHaveLength(2);
	expect(text().join('')).toBe(':ok\n\ndata: tab:1\t{"ops":[]}\n\n');
	expect(events).toEqual(['write', 'write']);
	expect(res.socket.setNoDelay).toHaveBeenCalledWith(true);
	sink.close();
	sink.close();
	expect(closed).toHaveBeenCalledOnce();
	expect(res.end).toHaveBeenCalledOnce();
});

it('opens a close-delimited raw SSE response and destroys a slow reader without retaining listeners', () => {
	using server = database().server(txLog(), { limits: { maxPendingBytesPerConn: 1024 } });
	const listeners = new Map<string, () => void>();
	const socket = {
		write: vi.fn<NodeRawSocketLike['write']>(() => false),
		end: vi.fn(),
		destroy: vi.fn(),
		setNoDelay: vi.fn(),
		writableLength: 0,
		on(event, listener) {
			listeners.set(event, listener);
		},
		off(event, listener) {
			if (listeners.get(event) === listener) {
				listeners.delete(event);
			}
		}
	} satisfies NodeRawSocketLike;
	const hello = {
		t: 'hello',
		v: PROTOCOL_VERSION,
		contractVersion: definition.version,
		clientId: 'raw',
		term: 1
	} as const;
	const rejected = {
		...socket,
		write: vi.fn(() => true),
		destroy: vi.fn(),
		on: vi.fn<NodeRawSocketLike['on']>(),
		off: vi.fn<NonNullable<NodeRawSocketLike['off']>>()
	};
	expect(() => server.handleRawSse(rejected, principal, { ...hello, clientId: '' })).toThrow();
	expect(rejected.write).not.toHaveBeenCalled();
	expect(rejected.destroy).toHaveBeenCalledOnce();
	expect(listeners.size).toBe(0);

	const { welcome } = server.handleRawSse(socket, principal, hello);
	rejected.destroy.mockClear();
	expect(() => server.handleRawSse(rejected, principal, { ...hello, term: 2, maxFrameBytes: 40 })).toThrow(
		'SSE welcome exceeds its frame limit'
	);
	expect(rejected.write).not.toHaveBeenCalled();
	expect(rejected.destroy).toHaveBeenCalledOnce();
	expect(socket.destroy).not.toHaveBeenCalled();
	expect(server.stats().router.connections).toBe(1);
	expect(listeners.size).toBe(2);

	const text = socket.write.mock.calls.map(([chunk]) =>
		typeof chunk === 'string' ? chunk : new TextDecoder().decode(chunk)
	);
	const date = text[0]?.match(/\r\ndate: ([^\r]+)\r\n/u)?.[1];
	expect(new Date(date ?? '').toUTCString()).toBe(date);
	expect(text).toEqual([
		`HTTP/1.1 200 OK\r\ncontent-type: text/event-stream; charset=utf-8\r\ncache-control: no-cache, no-transform\r\nconnection: close\r\nx-accel-buffering: no\r\ndate: ${date}\r\n\r\n:ok\n\n`,
		`data: ${encodeWireFrame(welcome)}\n\n`
	]);
	expect(socket.setNoDelay).toHaveBeenCalledWith(true);
	expect(server.kernel.tickHeartbeat()).toEqual({ sent: 1, evicted: 0 });
	expect(socket.write).toHaveBeenCalledTimes(3);
	expect(socket.write.mock.lastCall?.[0]).toEqual(new TextEncoder().encode(':hb\n\n'));
	socket.writableLength = 1025;
	expect(server.kernel.tickHeartbeat()).toEqual({ sent: 0, evicted: 1 });
	expect(socket.destroy).toHaveBeenCalledOnce();
	expect(socket.end).not.toHaveBeenCalled();
	expect(listeners.size).toBe(0);
	expect(server.stats().router).toMatchObject({ connections: 0, principalKeys: 0 });
});

it('starts one shared Node SSE heartbeat timer, evicts a slow reader, and stops on disposal', () => {
	vi.useFakeTimers();
	try {
		using server = database().server(txLog(), { limits: { heartbeatMs: 25, maxPendingBytesPerConn: 1024 } });
		const healthy = nodeResponse();
		const slow = nodeResponse();
		for (const [id, { res }] of [
			['healthy', healthy],
			['slow', slow]
		] as const) {
			const { welcome } = server.handleNodeSse(res, principal, {
				t: 'hello',
				v: PROTOCOL_VERSION,
				contractVersion: definition.version,
				clientId: id,
				term: 1
			});
			expect(welcome.t).toBe('welcome');
			expect(res.writeHead).toHaveBeenCalledWith(
				200,
				expect.objectContaining({
					'content-type': 'text/event-stream; charset=utf-8'
				})
			);
		}
		server.startHeartbeat();
		server.startHeartbeat();
		expect(vi.getTimerCount()).toBe(1);
		vi.advanceTimersByTime(25);
		expect(healthy.text().filter((line) => line === ':hb\n\n')).toHaveLength(1);
		expect(healthy.writes.at(-1)).toBe(slow.writes.at(-1));
		slow.res.writableLength = 1025;
		vi.advanceTimersByTime(25);
		expect(slow.text().filter((line) => line === ':hb\n\n')).toHaveLength(1);
		expect(slow.res.end).toHaveBeenCalledOnce();
		expect(server.stats().router.connections).toBe(1);
		server.stopHeartbeat();
		vi.advanceTimersByTime(50);
		expect(healthy.text().filter((line) => line === ':hb\n\n')).toHaveLength(2);
		server.startHeartbeat();
		server.dispose();
		expect(healthy.res.end).toHaveBeenCalledOnce();
		expect(server.stats().router.connections).toBe(0);
		expect(vi.getTimerCount()).toBe(0);
	} finally {
		vi.useRealTimers();
	}
});

function tabs(wire: ReturnType<typeof network>, staleLeaderTimeoutMs?: number) {
	const bus = createMemoryMultiTabBus();
	const frozen = new Set<string>();
	const lockRequests = vi.fn(bus.locks.request.bind(bus.locks));
	const apps = Array.from({ length: 4 }, (_, i) => {
		const tabId = 'tab' + i;
		const port = bus.createTabPort(tabId);
		return client(wire, {
			tabId,
			multiTab: {
				staleLeaderTimeoutMs,
				locks: { request: lockRequests },
				port: {
					...port,
					send(message) {
						if (!frozen.has(tabId)) {
							port.send(message);
						}
					},
					onMessage(listener) {
						return port.onMessage((message) => {
							if (!frozen.has(tabId)) {
								listener(message);
							}
						});
					}
				}
			}
		});
	});
	return { apps, frozen, lockRequests, [Symbol.dispose]: () => apps.forEach((app) => app.$client.dispose()) };
}

function welcome(wire: ReturnType<typeof network>): WelcomeFrame {
	for (const line of [...wire.incoming].reverse()) {
		const frame = decodeServerFrame(line);
		if (frame.ok && frame.value.t === 'welcome') {
			return frame.value;
		}
	}
	throw new Error('No welcome received');
}

describe.each(['httpSse', 'ws'] as const)('%s shared connection', (kind) => {
	it('routes each toast to the latest focused subscriber that is still open', async () => {
		const db = database();
		using server = db.server();
		const wire = network(kind, server);
		using group = tabs(wire);
		const listeners = group.apps.map((app) => {
			const listener = vi.fn();
			app.notices(params).on(listener, { tabs: 'one' });
			return listener;
		});
		await expect.poll(() => server.stats().router.subscriptions).toBe(4);
		const followers = group.apps.flatMap((app, index) => (app.$client.role() === 'follower' ? [index] : []));
		const prior = followers[0]!;
		const recent = followers[1]!;
		const eventScope = makeSourceScope(principal.tenantId, 'notices', params);
		const now = Date.now();
		{
			using clock = vi.spyOn(Date, 'now').mockReturnValue(now + 1);
			group.apps[prior]?.$client.notifyFocus();
			clock.mockReturnValue(now + 2);
			group.apps[recent]?.$client.notifyFocus();
		}
		await server.publish('notices', eventScope, 'first');
		await expect
			.poll(() => listeners.map((listener) => listener.mock.calls.length))
			.toEqual(listeners.map((_, i) => Number(i === recent)));

		group.apps[recent]?.$client.dispose();
		await expect.poll(() => server.stats().router.subscriptions).toBe(3);
		await server.publish('notices', eventScope, 'second');
		await expect
			.poll(() => listeners.map((listener) => listener.mock.calls.length))
			.toEqual(listeners.map((_, i) => Number(i === prior || i === recent)));
	});

	it('coalesces four tabs with mixed windows, presents one toast, and resends a safe write after abdication', async () => {
		const db = database(seed(110));
		using server = db.server();
		const wire = network(kind, server);
		using group = tabs(wire);
		const windows = group.apps.map((app, i) => app.notes(params).window({ limit: i === 3 ? 100 : 40 }));
		const toasts = group.apps.map((app) => {
			const toast = vi.fn();
			app.notices(params).on(toast, { tabs: 'one' });
			return toast;
		});
		await expect.poll(() => windows.map((window) => window.ids().length)).toEqual([40, 40, 40, 100]);
		await expect.poll(() => server.stats().router.subscriptions).toBe(8);
		expect(wire.opens()).toBe(1);
		expect(server.stats().router.connections).toBe(1);

		const leader = group.apps.find((app) => app.$client.role() === 'leader');
		const focused = group.apps[3];
		if (!leader || !focused) {
			throw new Error('Expected an elected leader and four tabs');
		}
		{
			using _clock = vi.spyOn(Date, 'now').mockReturnValue(Date.now() + 1);
			focused.$client.notifyFocus();
		}
		await server.publish('notices', makeSourceScope(principal.tenantId, 'notices', params), 'saved');
		await expect.poll(() => toasts.map((toast) => toast.mock.calls.length)).toEqual([0, 0, 0, 1]);
		expect(toasts[3]).toHaveBeenCalledWith('saved', expect.objectContaining({ t: 'event' }));

		const writer = client(wire);
		using writerSession = writer.$client;
		await expect.poll(() => writerSession.isConnected()).toBe(true);
		const start = wire.incoming.length;
		await Promise.all([
			writer.notes(params).act.rename(row('000', 'shared')),
			writer.notes(params).act.rename(row('055', 'wide'))
		]);
		await expect.poll(() => windows.map((window) => window.row('000')?.title)).toEqual(Array(4).fill('shared'));
		expect(windows.map((window) => window.ids())).toEqual(
			[40, 40, 40, 100].map((count) => seed(count).map(({ id }) => id))
		);
		await expect.poll(() => windows[3]?.row('055')?.title).toBe('wide');
		const payloads = wire.incoming
			.slice(start)
			.map((line) => parseWireLine(line))
			.filter((line) => line.kind === 'coalesced');
		expect(payloads.map((line) => line.targets.length).sort((a, b) => a - b)).toEqual([1, 1, 3, 3]);
		writerSession.dispose();

		const delayed = gate();
		const captured = gate();
		wire.beforeResponse(async (frame) => {
			if (
				frame.ok &&
				wire
					.actions()
					.some(
						(action) =>
							action.reqId === frame.reqId &&
							action.attempt === 1 &&
							action.action === 'rename' &&
							typeof action.input === 'object' &&
							action.input !== null &&
							'title' in action.input &&
							action.input.title === 'handoff'
					)
			) {
				captured.resolve();
				await delayed.promise;
			}
		});
		const follower = group.apps.find((app) => app !== leader);
		if (!follower) {
			throw new Error('Expected a follower');
		}
		const oldTerm = leader.$client.term();
		const before = wire.sent.length;
		const write = follower.notes(params).act.rename(row('000', 'handoff'));
		write.catch(() => {});
		try {
			await captured.promise;
			leader.$client.abdicate();
			await expect
				.poll(() => group.apps.some((app) => app.$client.role() === 'leader' && app.$client.term() > oldTerm))
				.toBe(true);
			await expect.poll(() => server.stats().router.subscriptions).toBe(6);
			expect(
				wire.sent
					.slice(before)
					.filter((frame): frame is SubFrame => frame.t === 'sub')
					.flatMap((frame) => frame.add ?? [])
			).toEqual(
				expect.arrayContaining([
					expect.objectContaining({ feed: 'notes' }),
					expect.objectContaining({ feed: 'notices' })
				])
			);
			await expect
				.poll(() =>
					wire
						.actions()
						.slice(-2)
						.map(({ attempt }) => attempt)
				)
				.toEqual([1, 2]);
			const attempts = wire.actions().slice(-2);
			expect(new Set(attempts.map(({ mutationId }) => mutationId)).size).toBe(1);
			expect(await write).toEqual(row('000', 'handoff'));
			expect(db.commits.filter((commit) => commit === 'rename:handoff')).toHaveLength(1);
			expect(server.stats().router.connections).toBe(1);
			expect(wire.opens()).toBe(3);
			await follower.notes(params).act.rename(row('000', 'after'));
			await expect
				.poll(() =>
					windows.filter((_, i) => group.apps[i] !== leader).map((window) => window.row('000')?.title)
				)
				.toEqual(['after', 'after', 'after']);
		} finally {
			delayed.resolve();
		}
	});

	it('steals the lock from a frozen leader and rejects delayed old-term traffic', async () => {
		vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] });
		try {
			const db = database(seed(2));
			using server = db.server();
			const wire = network(kind, server);
			using group = tabs(wire, 1500);
			const windows = group.apps.map((app) => app.notes(params).window());
			await expect.poll(() => windows.map((window) => window.status())).toEqual(Array(4).fill('live'));
			expect(wire.opens()).toBe(1);
			const old = welcome(wire);
			const leader = group.apps.findIndex((app) => app.$client.role() === 'leader');
			expect(leader).toBeGreaterThanOrEqual(0);
			group.frozen.add('tab' + leader);
			const delayedSocket = wire.sockets[0];
			await vi.advanceTimersByTimeAsync(2000);
			await expect.poll(() => welcome(wire).term).toBeGreaterThan(old.term);
			expect(group.lockRequests.mock.calls.some(([, options]) => options.steal === true)).toBe(true);
			expect(server.stats().router.connections).toBe(1);

			if (kind === 'httpSse') {
				const delayed = wire.controls[0];
				if (!delayed) {
					throw new Error('Expected an old-term control request');
				}
				const response = await server.fetch(
					new Request(delayed.url, {
						method: 'POST',
						body: await delayed.text()
					})
				);
				expect(response.status).toBe(409);
				expect(await response.json()).toMatchObject({
					ok: false,
					error: { _tag: 'Conflict', message: 'Stale leader term' }
				});
			} else {
				if (!delayedSocket) {
					throw new Error('Expected an old-term socket');
				}
				await expect(
					delayedSocket.onMessage(
						encodeWireFrame({
							t: 'req',
							op: 'action',
							reqId: 'delayed',
							feed: 'notes',
							params,
							action: 'rename',
							input: row('000', 'stale'),
							clientNamespace: 'stale',
							mutationId: 'stale',
							attempt: 1
						})
					)
				).rejects.toMatchObject({ _tag: 'Conflict', message: 'Stale leader term' });
			}
			expect(db.rows.get('000')).toEqual(row('000'));
			expect(db.commits).toEqual([]);
		} finally {
			vi.useRealTimers();
		}
	});
});

it('installs the repair snapshot after an HTTP + SSE delta is lost', async () => {
	const db = database();
	using server = db.server();
	const wire = network('httpSse', server);
	let dropped = 0;
	wire.filterLines((line) => {
		const parsed = parseWireLine(line);
		if (parsed.kind === 'coalesced') {
			const body = decodeDeltaBody(parsed.bodyJson);
			if (body.ok && body.value.throughInclusive === 3) {
				dropped++;
				return false;
			}
		}
		return true;
	});
	const app = client(wire);
	using _client = app.$client;
	using window = app.notes(params).window();
	await expect.poll(() => window.status()).toBe('live');

	const write = async (action: string, title: string) => {
		const response = await server.fetch(
			new Request(`${base}/notes/actions/${action}`, {
				method: 'POST',
				body: JSON.stringify({
					params,
					input: row('r', title),
					mutationId: title,
					clientNamespace: 'external',
					attempt: 1
				})
			})
		);
		expect(response.status).toBe(200);
	};
	await write('create', 'first');
	await expect.poll(() => window.row('r')?.title).toBe('first');
	await write('rename', 'second');
	await expect.poll(() => window.row('r')?.title).toBe('second');
	await write('rename', 'third');
	await expect.poll(() => dropped).toBe(1);
	expect(window.row('r')?.title).toBe('second');

	const subscription = server.kernel.router.scopeIndex
		.get(makeSourceScope(principal.tenantId, 'notes', params))
		?.values()
		.next().value;
	expect(subscription).toBeDefined();
	server.kernel.router.resetSub(subscription!, 'gap');
	await expect.poll(() => window.row('r')?.title).toBe('third');
	expect(window.attached('head', 'head-r')?.title).toBe('third');
	expect(window.status()).toBe('live');
	await write('rename', 'fourth');
	await expect.poll(() => window.row('r')?.title).toBe('fourth');
});

describe('client regression fences', () => {
	it('rejects the wrong version, retired epochs, deleted entries, and writes to a revoked scope', async () => {
		const cache = memoryCacheAdapter();
		const first = {
			contractVersion: 'v1',
			principalKey: 'reader',
			feedName: 'notes',
			scopeKey: scope,
			queryKey: 'first',
			epoch: 'old',
			checkpoint: 20,
			accessGen: 0,
			ids: [],
			rows: {},
			range: {},
			next: 'end'
		};
		const replacement = { ...first, epoch: 'new', checkpoint: 1, accessGen: 1 };
		expect(await cache.saveAtomic('page', first, 'wrong')).toBe(false);
		expect(await cache.saveAtomic('page', first, 'v1')).toBe(true);
		expect(await cache.saveAtomic('page', replacement, 'v1')).toBe(true);
		expect(await cache.saveAtomic('page', first, 'v1')).toBe(false);
		await cache.delete('page');
		expect(await cache.saveAtomic('page', { ...replacement, accessGen: 10 }, 'v1')).toBe(false);

		await cache.revokeScope?.(first);
		expect(await cache.saveAtomic('previously unseen page', replacement, 'v1')).toBe(false);
		const permit = (await cache.readForOpen?.('page', first))?.permit;
		expect(await cache.saveAtomic('page', replacement, 'v1', permit)).toBe(true);
		expect(await cache.load('page')).toMatchObject({ epoch: 'new', checkpoint: 1 });
	});

	it('cancels HTTP intake when the running byte count exceeds the configured limit', async () => {
		const cancel = vi.fn();
		const transport = httpSseTransport(base, {
			maxSnapshotBytes: 10,
			fetch: async () =>
				new Response(
					new ReadableStream<Uint8Array>({
						start(controller) {
							controller.enqueue(new Uint8Array(6));
							controller.enqueue(new Uint8Array(6));
						},
						cancel
					})
				)
		});
		await expect(
			transport.snapshot({
				t: 'req',
				op: 'snapshot',
				reqId: 'read',
				feed: 'notes',
				params
			})
		).rejects.toMatchObject({ _tag: 'Protocol', message: expect.stringContaining('byte budget') });
		expect(cancel).toHaveBeenCalledOnce();
	});

	it.each([
		{ name: 'missing final chunk number', maxSnapshotBytes: 1024, finalChunk: {} },
		{ name: 'aggregate byte limit', maxSnapshotBytes: 160, finalChunk: { chunkId: 1, done: true } }
	])('cancels a WS read on $name', async ({ maxSnapshotBytes, finalChunk }) => {
		const socket = new EventTarget();
		const send = vi.fn();
		const line = (frame: Parameters<typeof encodeWireFrame>[0]) => {
			socket.dispatchEvent(new MessageEvent('message', { data: encodeWireFrame(frame) }));
		};
		const transport = wsTransport(base, {
			maxSnapshotBytes,
			createWebSocket: () => Object.assign(socket, { send, close: () => {} })
		});
		const handlers = { onOpen() {}, onClose() {}, onLine() {} };
		const hello = { t: 'hello', v: PROTOCOL_VERSION, clientId: 'test', contractVersion: 'v1', term: 0 } as const;
		const connection = transport.connectStream(hello, handlers);
		try {
			socket.dispatchEvent(new Event('open'));
			line({
				t: 'welcome',
				v: PROTOCOL_VERSION,
				sessionId: 'test',
				sessionGen: 0,
				contractVersion: 'v1',
				term: 0,
				defaultCredit: 10,
				heartbeatMs: 1000,
				maxFrameBytes: 1024
			});
			const req = { t: 'req', op: 'snapshot', reqId: 'read', feed: 'notes', params } as const;
			const response = transport.snapshot(req);
			response.catch(() => {});
			await expect.poll(() => send.mock.calls.length).toBe(2);
			const chunk = {
				t: 'res',
				reqId: 'read',
				ok: true,
				at: 0,
				epoch: 'old',
				data: { items: [{ key: '0', rev: 0, row: row('0', 'abcdef') }] }
			} as const;
			line({ ...chunk, chunkId: 0, done: false });
			line({ ...chunk, ...finalChunk });
			await expect(response).rejects.toMatchObject({ _tag: 'Protocol' });
			expect(send.mock.lastCall?.[0]).toContain('"op":"cancel"');
		} finally {
			connection.close();
		}
	});

	it('starts a fresh read on reset and ignores a delayed pre-reset response', async () => {
		const wire = clientFixture();
		const app = connect(definition, { transport: wire.transport, codecs: effectClientCodecAdapter });
		using _client = app.$client;
		using window = app.notes(params).window();
		await expect.poll(() => wire.reads.length).toBe(1);
		wire.reads[0]?.resolve(wire.page(wire.reads[0].request, row('000')));
		await expect.poll(() => window.status()).toBe('live');
		const refresh = window.refresh();
		refresh.catch(() => {});
		await expect.poll(() => wire.reads.length).toBe(2);
		const prior = wire.reads[1]!;
		const { subId, gen } = prior.request;
		if (subId === undefined || gen === undefined) {
			throw new Error('Expected a window snapshot');
		}
		wire.line({ t: 'reset', subId, gen, reason: 'gap' });
		await expect.poll(() => wire.reads.length).toBe(3);
		expect(prior.signal?.aborted).toBe(true);
		await expect(refresh).rejects.toMatchObject({ _tag: 'Cancelled' });
		const current = wire.reads[2]!;
		current.resolve(wire.page(current.request, row('000', 'fresh'), 1));
		await expect.poll(() => window.row('000')?.title).toBe('fresh');
		prior.resolve(wire.page(prior.request, row('000', 'obsolete'), 2));
		await new Promise<void>((resolve) => queueMicrotask(resolve));
		expect(window.row('000')?.title).toBe('fresh');
	});

	it('projects optimistic patches and rollback into a pick lens without opening the source window', async () => {
		const titles = lens('titles', { from: notes, params: paramsSchema, pick: ['title'], globallyUniqueKeys: true });
		const wire = clientFixture();
		const app = connect(contract({ notes, titles }, { version: definition.version }), {
			transport: wire.transport,
			codecs: effectClientCodecAdapter
		});
		using _client = app.$client;
		using window = app.titles(params).window();
		await expect.poll(() => wire.reads.length).toBe(1);
		wire.reads[0]?.resolve(wire.page(wire.reads[0].request, row('000')));
		await expect.poll(() => window.row('000')).toMatchObject({ title: '000' });
		const listener = vi.fn(() => window.row('000'));
		const stop = window.subscribeRow('000', listener);
		try {
			const write = app.notes(params).act.rename(row('000', 'optimistic'));
			write.catch(() => {});
			await expect.poll(() => listener.mock.results.at(-1)?.value).toMatchObject({ title: 'optimistic' });
			expect(wire.reads).toHaveLength(1);
			wire.rejectAction();
			await expect(write).rejects.toMatchObject({ _tag: 'Conflict' });
			expect(listener.mock.results.at(-1)?.value).toMatchObject({ title: '000' });
		} finally {
			stop();
		}
	});
});

function clientFixture() {
	type Frame = Parameters<typeof encodeWireFrame>[0];
	let handlers: StreamHandlers | undefined;
	let rejectAction = () => {};
	const reads: {
		readonly request: SnapshotReqFrame;
		readonly signal?: AbortSignal;
		readonly resolve: (frame: ResFrame) => void;
	}[] = [];
	const line = (frame: Frame) => handlers?.onLine(encodeWireFrame(frame));
	const transport: SyncTransport = {
		kind: 'httpSse',
		connectStream(hello, next) {
			handlers = next;
			line({
				t: 'welcome',
				v: PROTOCOL_VERSION,
				sessionId: 'test',
				sessionGen: 0,
				contractVersion: hello.contractVersion,
				term: hello.term,
				defaultCredit: 10,
				heartbeatMs: 1000,
				maxFrameBytes: 8192
			});
			return {
				async sendControl(frames) {
					return frames.flatMap((frame) =>
						frame.t === 'sub'
							? [
									{
										t: 'subResult' as const,
										results: (frame.add ?? []).map(({ subId, gen, epoch, at }) => ({
											subId,
											gen,
											epoch,
											at,
											status: epoch ? ('resumed' as const) : ('snapshot_required' as const)
										}))
									}
								]
							: []
					);
				},
				close() {}
			};
		},
		snapshot: (request, signal) => new Promise((resolve) => reads.push({ request, signal, resolve })),
		action: (request) =>
			new Promise((resolve) => {
				rejectAction = () =>
					resolve({
						t: 'res',
						reqId: request.reqId,
						ok: false,
						error: syncError('Conflict', 'Rejected').toWire()
					});
			}),
		async jobStatus() {
			throw new Error('No jobs in this fixture');
		}
	};
	return {
		transport,
		reads,
		line,
		rejectAction: () => rejectAction(),
		page(request: SnapshotReqFrame, item: Note, at = 0): ResFrame {
			return {
				t: 'res',
				reqId: request.reqId,
				ok: true,
				at,
				epoch: 'test',
				data: {
					items: [
						{
							key: item.id,
							row: { ...item },
							rev: at,
							sourceScope: makeSourceScope(principal.tenantId, 'notes', params)
						}
					],
					next: 'end'
				}
			};
		}
	};
}
