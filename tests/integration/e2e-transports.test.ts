import { Effect, Schema } from 'effect';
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
import { collection, contract, events, lens, value } from '../../src/contract/index.ts';
import { effectCodecAdapter, serveEffectScoped } from '../../src/server/effect.ts';
import {
	createNodeSseSink,
	createWsSink,
	handleNodeSseRequest,
	makeScopeKey,
	makeSourceScope,
	memoryLog,
	REVISION_STRIDE,
	sendChunkedSnapshot,
	serve,
	txLog
} from '../../src/server/index.ts';
import type {
	NodeRawSocketLike,
	NodeSseResponseLike,
	ServeOptions,
	ServerImpl,
	SyncServer,
	WebSocketLike
} from '../../src/server/index.ts';
import { createWebSseSink } from '../../src/server/node-sse.ts';
import {
	decodeClientFrame,
	decodeDeltaBody,
	decodeServerFrame,
	encodeWireFrame,
	parseWireLine,
	PROTOCOL_VERSION,
	syncError
} from '../../src/shared/index.ts';
import type { ClientWireFrame, ResFrame, SnapshotReqFrame, WelcomeFrame } from '../../src/shared/index.ts';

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
	const rows = new Map<string, Note>();
	for (const item of initial) {
		rows.set(item.id, item);
	}
	const headFor = (item: Note) => row('head-' + item.id, item.title);
	const commits: string[] = [];
	let includeHeads = true;
	const check = vi.fn();
	let beforeCommit: (item: Note) => Promise<void> = async () => {};
	let beforeRead: (after: string | undefined, signal: AbortSignal | undefined) => Promise<void> = async () => {};
	function server(
		log: ReturnType<typeof memoryLog> | ReturnType<typeof txLog> = txLog(),
		options?: Partial<Pick<ServeOptions<typeof definition.feeds>, 'limits' | 'authenticate'>> & {
			readonly version?: string;
		}
	) {
		const impl: ServerImpl<typeof definition.feeds> = {
			notes: {
				check,
				async snapshot({ after, limit, signal }) {
					await beforeRead(after, signal);
					const eligible: Note[] = [];
					for (const item of rows.values()) {
						if (after === undefined || item.id > after) {
							eligible.push(item);
						}
					}
					eligible.sort((left, right) => left.id.localeCompare(right.id));
					const items = eligible.slice(0, limit);
					const last = items.at(-1)?.id;
					const next = eligible.length > limit ? last : undefined;
					return {
						at: log.head(principal.tenantId),
						epoch: log.epoch,
						items,
						attached: includeHeads ? { head: items.map(headFor) } : undefined,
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
						check,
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
			authenticate: options?.authenticate ?? (() => principal)
		});
	}
	return {
		server,
		check,
		withoutHeads: () => {
			includeHeads = false;
		},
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

function decodeServer(raw: string) {
	const decoded = decodeServerFrame(raw);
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

	it('cancels the dependent rename after colliding with an unloaded existing row', async () => {
		const db = database(seed(2));
		using server = db.server();
		const wire = network(kind, server);
		const app = client(wire);
		using _session = app.$client;
		using window = app.notes(params).window({ limit: 1 });
		await expect.poll(() => window.status()).toBe('live');
		expect(window.ids()).toEqual(['000']);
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
				expect(attempts.every(({ mutationId }) => mutationId === attempts[0]?.mutationId)).toBe(true);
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
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
		try {
			using pollTimer = vi.spyOn(globalThis, 'setTimeout');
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
			await expect.poll(() => status.mock.calls.length).toBe(1);
			await expect(fresh.versions({ board: 'other' }).job.rollback(jobId)).rejects.toMatchObject({
				_tag: 'NotFound'
			});
			expect(status).toHaveBeenCalledTimes(1);
			const reattached = fresh.versions(params).job.rollback(jobId);
			reattached.catch(() => {});
			await expect.poll(() => pollTimer.mock.calls.filter(([, delay]) => delay === 60_000)).toHaveLength(2);
			expect(status).toHaveBeenCalledTimes(2);
			expect(server.stats().router.subscriptions).toBe(2);
			log.putJob({ ...job, status: 'done', outcome: 'restored', updatedAt: Date.now() });
			server.publishActor(principal.tenantId, principal.actorId, { jobId });
			expect(await Promise.all([outcome, reattached])).toEqual(['restored', 'restored']);
			expect(status).toHaveBeenCalledTimes(4);
		} finally {
			vi.useRealTimers();
		}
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
		await expect.poll(() => window.ids()).toEqual(Array.from({ length: 8 }, (_, i) => items[i]!.id));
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
	const listeners = new Map<string, () => void>();
	const res = {
		writableLength: 0,
		writeHead: vi.fn<NodeSseResponseLike['writeHead']>(),
		write: vi.fn<NodeSseResponseLike['write']>(() => false),
		end: vi.fn(),
		destroy: vi.fn(),
		socket: {
			setNoDelay: vi.fn()
		},
		on: (event, listener) => {
			listeners.set(event, listener);
		},
		off: (event, listener) => {
			if (listeners.get(event) === listener) {
				listeners.delete(event);
			}
		}
	} satisfies NodeSseResponseLike;
	return {
		res,
		listeners,
		text: () =>
			res.write.mock.calls.map(([chunk]) => (typeof chunk === 'string' ? chunk : new TextDecoder().decode(chunk)))
	};
}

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

it('writes Node SSE frames once under backpressure and cleans up failed and disposed transports', () => {
	const { res, text } = nodeResponse();
	const closed = vi.fn();
	const sink = createNodeSseSink(res, closed);
	const payload = new TextEncoder().encode('{"ops":[]}');
	expect(sink.writeCoalescedDelta('tab:1', payload)).toBe(true);
	expect(res.write).toHaveBeenCalledTimes(2);
	expect(text().join('')).toBe(':ok\n\ndata: tab:1\t{"ops":[]}\n\n');
	expect(res.socket.setNoDelay).toHaveBeenCalledWith(true);
	sink.close();
	sink.close();
	expect(closed).toHaveBeenCalledOnce();
	expect(res.end).toHaveBeenCalledOnce();
	const failedClosed = vi.fn();
	const failed = nodeResponse();
	const failedSink = createNodeSseSink(failed.res, failedClosed);
	expect([...failed.listeners.keys()]).toEqual(['close', 'error']);
	failed.res.write.mockImplementationOnce(() => {
		throw Error('Socket write failed');
	});
	expect(failedSink.writeHeartbeat()).toBe(false);
	failedSink.close();
	expect(failed.listeners.size).toBe(0);
	expect(failed.res.destroy).toHaveBeenCalledOnce();
	expect(failedClosed).toHaveBeenCalledOnce();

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
		expect(healthy.res.write.mock.lastCall?.[0]).toBe(slow.res.write.mock.lastCall?.[0]);
		slow.res.writableLength = 1025;
		vi.advanceTimersByTime(25);
		expect(slow.text().filter((line) => line === ':hb\n\n')).toHaveLength(1);
		expect(slow.res.end).toHaveBeenCalledOnce();
		expect(slow.listeners.size).toBe(0);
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

const testHello = {
	t: 'hello',
	v: PROTOCOL_VERSION,
	contractVersion: definition.version,
	clientId: 'integration-peer',
	term: 1
} as const;

function decodeReplay(raw: string) {
	const body = decodeDeltaBody(raw);
	if (!body.ok) {
		throw body.error;
	}
	return body.value;
}

function wsPeer(server: Pick<Server, 'attachWebSocket'>, options?: Parameters<Server['attachWebSocket']>[2]) {
	const frames: ReturnType<typeof decodeServer>[] = [];
	const deltas: ReturnType<typeof decodeReplay>[] = [];
	const close = vi.fn();
	const session = server.attachWebSocket(
		{
			send: (data) => {
				const line = parseWireLine(typeof data === 'string' ? data : new TextDecoder().decode(data));
				if (line.kind === 'frame') {
					frames.push(decodeServer(line.raw));
				} else {
					deltas.push(decodeReplay(line.bodyJson));
				}
			},
			close
		},
		principal,
		options
	);
	return {
		frames,
		deltas,
		close,
		send: (frame: ClientWireFrame) => session.onMessage(encodeWireFrame(frame)),
		...session
	};
}

it('parses Node request hello headers before opening SSE and removes failed welcome registrations', () => {
	using server = database().server();
	const handleNodeSse = vi.fn(server.handleNodeSse);
	for (const headers of [
		{ 'x-sync-contract-version': ['v1'], 'x-sync-client-id': ['node', 'tab'], 'x-sync-term': undefined },
		new Headers({ 'x-sync-contract-version': 'v1', 'x-sync-client-id': 'node, tab' })
	]) {
		const { res, listeners } = nodeResponse();
		const { welcome } = handleNodeSseRequest({ handleNodeSse }, '/sync/stream?term=1', headers, res, principal);
		expect(handleNodeSse).toHaveBeenLastCalledWith(res, principal, { ...testHello, clientId: 'node, tab' });
		expect(welcome).toMatchObject({ t: 'welcome', term: 1 });
		listeners.get('close')?.();
		expect(listeners.size).toBe(0);
	}
	handleNodeSse.mockClear();
	const { res } = nodeResponse();
	for (const url of ['/sync/stream', '/sync/stream?clientId=x&contractVersion=v1&term=oops']) {
		expect(() => handleNodeSseRequest({ handleNodeSse }, url, {}, res, principal)).toThrow('Expected hello');
	}
	expect(handleNodeSse).not.toHaveBeenCalled();
	expect(res.writeHead).not.toHaveBeenCalled();

	for (const transport of ['raw', 'node'] as const) {
		const { res, listeners } = nodeResponse();
		let registeredAtWelcome = 0;
		const write = res.write
			.mockImplementationOnce(() => false)
			.mockImplementationOnce(() => {
				registeredAtWelcome = server.stats().router.connections;
				throw Error('Welcome write failed');
			});
		const open = transport === 'raw' ? server.handleRawSse : server.handleNodeSse;
		expect(() => open(res, principal, testHello)).toThrow('Could not send SSE welcome');
		expect(write).toHaveBeenCalledTimes(2);
		expect(registeredAtWelcome).toBe(1);
		expect(res.destroy).toHaveBeenCalledOnce();
		expect(listeners.size).toBe(0);
		expect(server.stats().router.connections).toBe(0);
	}
});

it('rejects malformed or oversized HTTP intake before invoking feed handlers', async () => {
	const db = database();
	const read = vi.fn();
	db.onRead(async () => {
		read();
	});
	using server = db.server(memoryLog(), {
		limits: { maxFrameBytes: 512, maxPageLimit: 4 },
		authenticate: (request) => (request.headers.has('x-other') ? { ...principal, authSession: 'other' } : principal)
	});
	const { res } = nodeResponse();
	const { connId } = server.handleNodeSse(res, principal, testHello);
	const control = '/control?sessionId=' + connId + '&term=1';
	const validAction = { params, input: row('r'), mutationId: 'create-r', clientNamespace: 'test', attempt: 1 };
	const cases = [
		{ path: '/notes', method: 'POST', body: '{', status: 400, message: 'Invalid JSON' },
		{ path: '/notes', method: 'POST', status: 400, message: 'Expected a request body' },
		{ path: '/notes', method: 'POST', body: ' '.repeat(513), status: 413, message: 'Request exceeds' },
		{ path: '/notes?q=' + 'x'.repeat(513), status: 413, message: 'Request URL exceeds' },
		{ path: '/stream?clientId=n&contractVersion=v1&term=NaN', status: 400, message: 'Expected hello' },
		{
			path: control,
			method: 'POST',
			body: JSON.stringify([
				{ t: 'sub', add: [{ subId: 's', gen: 1, feed: 'notes', params }] },
				{ t: 'ack', items: [{ subId: 's', gen: 1, seq: -1 }] }
			]),
			status: 400,
			message: 'invalid control'
		},
		{
			path: control,
			method: 'POST',
			body: '{"t":"sub","add":[]}',
			headers: { 'x-other': '1' },
			status: 403,
			message: 'authenticated connection'
		},
		{ path: '/notes?gen=0', status: 400, message: 'Invalid sync request' },
		{
			path: '/notes/actions/create',
			method: 'POST',
			body: JSON.stringify({ ...validAction, attempt: 0 }),
			status: 400,
			message: 'Invalid sync request'
		},
		{ path: '/notes?limit=5', status: 400, message: 'Invalid snapshot limit' }
	];
	for (const { path, method, body, headers, status, message } of cases) {
		const response = await server.fetch(new Request(base + path, { method, body, headers }));
		expect(response.status, message).toBe(status);
		expect(decodeServer(await response.text())).toMatchObject({
			ok: false,
			error: {
				message: expect.stringContaining(message),
				_tag: status === 403 ? 'Forbidden' : message === 'Invalid snapshot limit' ? 'Validation' : 'Protocol'
			}
		});
	}
	expect(read).not.toHaveBeenCalled();
	expect(db.check).not.toHaveBeenCalled();
	expect(db.commits).toEqual([]);
	expect(server.stats().router).toMatchObject({ connections: 1, subscriptions: 0 });
});

it('sends contiguous snapshot chunks with metadata only once and lets cancellation preempt the next chunk', async () => {
	const frames: Extract<ResFrame, { ok: true }>[] = [];
	const send: WebSocketLike['send'] = (raw) => {
		if (typeof raw !== 'string') {
			throw new Error('Expected a text frame');
		}
		const frame = decodeServer(raw);
		if (frame.t !== 'res' || !frame.ok) {
			throw new Error('Expected a successful response frame');
		}
		frames.push(frame);
	};
	const frame = {
		t: 'res',
		reqId: 'read',
		ok: true,
		data: { items: ['one', 'two', 'three'], attached: { refs: [] }, next: 'cursor' }
	} as const;
	const sink = createWsSink({ send, close() {} }, () => {});
	expect(await sendChunkedSnapshot(sink, frame, { maxChunkItems: 1 })).toBe(true);
	expect(frames.map(({ chunkId, done, data }) => ({ chunkId, done, data }))).toEqual([
		{ chunkId: 0, done: false, data: { items: ['one'], attached: { refs: [] }, next: 'cursor' } },
		{ chunkId: 1, done: false, data: { items: ['two'] } },
		{ chunkId: 2, done: true, data: { items: ['three'] } }
	]);
	frames.length = 0;
	const abort = new AbortController();
	const interrupted = createWsSink(
		{
			send(raw) {
				send(raw);
				queueMicrotask(() => abort.abort());
			},
			close() {}
		},
		() => {}
	);
	expect(
		await sendChunkedSnapshot(interrupted, frame, { maxChunkItems: 1, active: () => !abort.signal.aborted })
	).toBe(false);
	expect(frames.map(({ chunkId, done }) => ({ chunkId, done }))).toEqual([{ chunkId: 0, done: false }]);
});

it.each(['metadata', 'row'] as const)(
	'rejects oversized WS snapshot %s without emitting a partial snapshot',
	async (kind) => {
		const items = kind === 'metadata' ? [row('a', 'x'.repeat(800))] : [row('a'), row('b', 'x'.repeat(800))];
		const db = database(items);
		if (kind === 'row') {
			db.withoutHeads();
		}
		using server = db.server();
		const peer = wsPeer(server);
		await peer.send({ ...testHello, maxFrameBytes: 512 });
		await peer.send({
			t: 'req',
			op: 'snapshot',
			reqId: kind,
			feed: 'notes',
			params,
			limit: kind === 'row' ? 2 : 1
		});
		expect(peer.frames.slice(1)).toEqual([
			expect.objectContaining({
				t: 'res',
				reqId: kind,
				ok: false,
				error: expect.objectContaining({ _tag: 'Protocol', message: expect.stringContaining(kind) })
			})
		]);
		peer.onClose();
		expect(server.stats().router.connections).toBe(0);
	}
);

it('orders held WS acceptance, queued credit and snapshot acknowledgement before catch-up', async () => {
	const entered = gate();
	const release = gate();
	using server = database().server(txLog(), { limits: { defaultCredit: 0 } });
	const peer = wsPeer(server, {
		beforeControlReply: async ({ t }) => {
			if (t === 'sub') {
				entered.resolve();
				await release.promise;
			}
		}
	});
	await peer.send(testHello);
	const target = { subId: 'notes', gen: 1 };
	const accepted = peer.send({ t: 'sub', add: [{ ...target, feed: 'notes', params }] });
	try {
		await entered.promise;
		const credit = (grantSeq: number) => ({ t: 'credit', items: [{ ...target, add: 1, grantSeq }] }) as const;
		const queued = peer.send(credit(2));
		const response = await server.fetch(
			new Request(base + '/control?sessionId=' + peer.connId + '&term=1', {
				method: 'POST',
				body: JSON.stringify(credit(1))
			})
		);
		expect(response.status).toBe(200);
		expect(peer.frames.map(({ t }) => t)).toEqual(['welcome']);
		release.resolve();
		await Promise.all([accepted, queued]);
		await peer.send({ t: 'req', op: 'snapshot', reqId: 'cut', feed: 'notes', params, ...target });
		expect(peer.frames).toMatchObject([
			{ t: 'welcome' },
			{ t: 'subResult', results: [{ ...target, status: 'snapshot_required' }] },
			{ t: 'res', ok: true, at: 0 }
		]);
		for (const id of ['a', 'b']) {
			const response = await server.fetch(
				new Request(base + '/notes/actions/create', {
					method: 'POST',
					body: JSON.stringify({
						params,
						input: row(id),
						mutationId: id,
						clientNamespace: 'writer',
						attempt: 1
					})
				})
			);
			expect(response.status).toBe(200);
		}
		expect(peer.frames).toHaveLength(3);
		expect(peer.deltas).toEqual([]);
		await peer.send({ t: 'ack', items: [{ ...target, seq: 0 }] });
		expect(peer.deltas.map(({ fromExclusive, throughInclusive }) => [fromExclusive, throughInclusive])).toEqual([
			[0, 1],
			[1, 2]
		]);
		expect(peer.deltas.map(({ ops }) => (ops[0] && 'key' in ops[0] ? ops[0].key : undefined))).toEqual(['a', 'b']);
	} finally {
		release.resolve();
		await accepted;
	}
});

it('bounds concurrent WS reads, rejects a duplicate request ID, and handles ping/pong', async () => {
	const db = database();
	const entered = gate();
	const release = gate();
	db.onRead(async () => {
		entered.resolve();
		await release.promise;
	});
	using server = db.server(memoryLog(), { limits: { maxConcurrentWsReads: 1 } });
	const peer = wsPeer(server);
	await peer.send(testHello);
	await peer.send({ t: 'ping', ts: 3 });
	await peer.send({ t: 'pong', ts: 4 });
	expect(peer.frames.slice(1)).toEqual([{ t: 'pong', ts: 3 }]);
	const read = { t: 'req', op: 'snapshot', reqId: 'held', feed: 'notes', params } as const;
	const pending = peer.send(read);
	try {
		await entered.promise;
		await peer.send({ ...read, reqId: 'cap' });
		expect(peer.frames.at(-1)).toMatchObject({ t: 'res', reqId: 'cap', ok: false, error: { _tag: 'RateLimited' } });
		await expect(peer.send(read)).rejects.toMatchObject({ _tag: 'Conflict', message: 'Request ID is in use' });
		expect(peer.close).toHaveBeenCalledOnce();
		expect(server.stats().router.connections).toBe(0);
	} finally {
		release.resolve();
		await pending;
	}
	expect(peer.frames).toHaveLength(3);
});

it('rejects duplicate WS hello and backlog overflow, and disposes attached sockets', async () => {
	using server = database().server();
	const duplicate = wsPeer(server);
	await duplicate.send(testHello);
	await expect(duplicate.send(testHello)).rejects.toMatchObject({ _tag: 'Protocol', message: 'Duplicate hello' });
	expect(duplicate.close).toHaveBeenCalledOnce();

	const overloaded = wsPeer(server);
	const pending = Array.from({ length: 64 }, (_, ts) => overloaded.send({ t: 'ping', ts }));
	await expect(overloaded.send(testHello)).rejects.toMatchObject({
		_tag: 'RateLimited',
		message: 'Too many pending WebSocket messages'
	});
	await Promise.all(pending);
	expect(overloaded.close).toHaveBeenCalledOnce();
	expect(overloaded.frames).toEqual([]);

	const registered = wsPeer(server);
	const unopened = wsPeer(server);
	await registered.send(testHello);
	server.dispose();
	expect(registered.close).toHaveBeenCalledOnce();
	expect(unopened.close).toHaveBeenCalledOnce();
	expect(server.stats().router.connections).toBe(0);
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

	it('coalesces four tabs with mixed windows and resends a safe write after abdication', async () => {
		const db = database(seed(110));
		using server = db.server();
		const wire = network(kind, server);
		using group = tabs(wire);
		const windows = group.apps.map((app, i) => app.notes(params).window({ limit: i === 3 ? 100 : 40 }));
		for (const app of group.apps) {
			app.notices(params).on(() => {}, { tabs: 'one' });
		}
		await expect.poll(() => windows.map((window) => window.ids().length)).toEqual([40, 40, 40, 100]);
		await expect.poll(() => server.stats().router.subscriptions).toBe(8);
		expect(wire.opens()).toBe(1);
		expect(server.stats().router.connections).toBe(1);

		const leader = group.apps.find((app) => app.$client.role() === 'leader');
		if (!leader) {
			throw new Error('Expected an elected leader');
		}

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
		const payloads = [];
		for (const line of wire.incoming.slice(start)) {
			const parsed = parseWireLine(line);
			if (parsed.kind === 'coalesced') {
				payloads.push(parsed);
			}
		}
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
				wire.sent.flatMap((frame, i) => (i >= before && frame.t === 'sub' ? (frame.add ?? []) : []))
			).toEqual(
				expect.arrayContaining([
					expect.objectContaining({ feed: 'notes' }),
					expect.objectContaining({ feed: 'notices' })
				])
			);
			await expect
				.poll(() => {
					const actions = wire.actions();
					return [actions.at(-2)?.attempt, actions.at(-1)?.attempt];
				})
				.toEqual([1, 2]);
			const attempts = wire.actions().slice(-2);
			expect(attempts.every(({ mutationId }) => mutationId === attempts[0]?.mutationId)).toBe(true);
			expect(await write).toEqual(row('000', 'handoff'));
			expect(db.commits.filter((commit) => commit === 'rename:handoff')).toHaveLength(1);
			expect(server.stats().router.connections).toBe(1);
			expect(wire.opens()).toBe(3);
			await follower.notes(params).act.rename(row('000', 'after'));
			await expect
				.poll(() =>
					windows.flatMap((window, i) => (group.apps[i] === leader ? [] : [window.row('000')?.title]))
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
	const delivered: number[] = [];
	let dropped = 0;
	wire.filterLines((line) => {
		const parsed = parseWireLine(line);
		if (parsed.kind === 'coalesced') {
			const body = decodeDeltaBody(parsed.bodyJson);
			if (!body.ok) {
				throw body.error;
			}
			if (body.value.throughInclusive === 3) {
				dropped++;
				return false;
			}
			if (body.value.fromExclusive === 3) {
				delivered.push(body.value.throughInclusive);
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

	let repairReads = 0;
	db.onRead(async () => {
		repairReads++;
	});
	await write('rename', 'fourth');
	await expect.poll(() => window.row('r')?.title).toBe('fourth');
	expect(delivered).toEqual([4]);
	expect(repairReads).toBe(1);
	expect(window.attached('head', 'head-r')?.title).toBe('fourth');
	expect(window.status()).toBe('live');
	await write('rename', 'fifth');
	await expect.poll(() => window.row('r')?.title).toBe('fifth');
});

describe('client regression fences', () => {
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
		{
			name: 'missing final chunk number',
			maxSnapshotBytes: 1024,
			finalChunk: {},
			message: 'Invalid snapshot chunk.'
		},
		{
			name: 'aggregate byte limit',
			maxSnapshotBytes: 160,
			finalChunk: { chunkId: 1, done: true },
			message: 'Sync response exceeded its byte budget.'
		}
	])('cancels a WS read on $name', async ({ maxSnapshotBytes, finalChunk, message }) => {
		const socket = new EventTarget();
		const send = vi.fn<(raw: string) => void>();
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
			expect(send).toHaveBeenCalledTimes(2);
			line({ ...chunk, ...finalChunk });
			await expect(response).rejects.toMatchObject({ _tag: 'Protocol', message });
			expect(send).toHaveBeenCalledTimes(3);
			expect(send).toHaveBeenLastCalledWith(
				encodeWireFrame({ t: 'req', op: 'cancel', reqId: 'read.cancel', targetReqId: req.reqId })
			);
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
		const prior = wire.reads[1];
		if (!prior) {
			throw new Error('Expected a pending refresh');
		}
		const { subId, gen } = prior.request;
		if (subId === undefined || gen === undefined) {
			throw new Error('Expected a window snapshot');
		}
		wire.line({ t: 'reset', subId, gen, reason: 'gap' });
		await expect.poll(() => wire.reads.length).toBe(3);
		expect(prior.signal?.aborted).toBe(true);
		await expect(refresh).rejects.toMatchObject({ _tag: 'Cancelled' });
		const current = wire.reads[2];
		if (!current) {
			throw new Error('Expected a repair read');
		}
		current.resolve(wire.page(current.request, row('000', 'fresh'), 1));
		await expect.poll(() => window.row('000')?.title).toBe('fresh');
		const listener = vi.fn(() => window.row('000')?.title);
		const stop = window.subscribeRow('000', listener);
		try {
			prior.resolve(wire.page(prior.request, row('000', 'obsolete'), 2));
			await new Promise<void>((resolve) => setTimeout(resolve, 0));
			expect(listener.mock.results.map(({ value }) => value)).not.toContain('obsolete');
			expect(window.row('000')?.title).toBe('fresh');
		} finally {
			stop();
		}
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
		wire.reads[0]?.resolve(wire.page(wire.reads[0].request, row('000'), 0, { title: '000' }));
		await expect.poll(() => window.row('000')).toEqual({ title: '000' });
		const listener = vi.fn(() => window.row('000'));
		const stop = window.subscribeRow('000', listener);
		try {
			const write = app.notes(params).act.rename(row('000', 'optimistic'));
			write.catch(() => {});
			await expect.poll(() => listener.mock.results.at(-1)?.value).toEqual({ title: 'optimistic' });
			expect(window.row('000')).toEqual({ title: 'optimistic' });
			expect(wire.reads).toHaveLength(1);
			wire.rejectAction();
			await expect(write).rejects.toMatchObject({ _tag: 'Conflict' });
			expect(listener.mock.results.at(-1)?.value).toEqual({ title: '000' });
			expect(window.row('000')).toEqual({ title: '000' });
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
		page(request: SnapshotReqFrame, item: Note, at = 0, projected: Pick<Note, 'title'> = item): ResFrame {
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
							row: projected,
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

it('maps plain non-2xx HTTP responses in httpSseTransport to typed SyncErrors preserving status and message', async () => {
	const cases = [
		{
			status: 401,
			body: JSON.stringify({ message: 'Session ended.' }),
			tag: 'Unauthorized',
			message: 'Session ended.'
		},
		{ status: 403, body: JSON.stringify({ message: 'No access.' }), tag: 'Forbidden', message: 'No access.' },
		{ status: 404, body: '', tag: 'NotFound', message: 'Not found.' },
		{ status: 409, body: '', tag: 'Conflict', message: 'Conflict.' },
		{ status: 429, body: '', tag: 'RateLimited', message: 'Too many requests.' },
		{ status: 500, body: 'Internal error', tag: 'Unavailable', message: 'HTTP 500.' },
		{ status: 504, body: '<html>Gateway Timeout</html>', tag: 'Unavailable', message: 'HTTP 504.' }
	] as const;
	for (const entry of cases) {
		const transport = httpSseTransport('http://sync.local/api/sync', {
			fetch: async () => new Response(entry.body, { status: entry.status })
		});
		await expect(
			transport.snapshot({ t: 'req', reqId: `r-${entry.status}`, op: 'snapshot', feed: 'notes', params })
		).rejects.toMatchObject({ _tag: entry.tag, status: entry.status, message: entry.message });
	}
	// EDGE_CASE: 3xx redirect does not throw RangeError; non-2xx with ok:true frame is rejected.
	const redirectTransport = httpSseTransport('http://sync.local/api/sync', {
		fetch: async () => new Response('', { status: 302 })
	});
	await expect(
		redirectTransport.snapshot({ t: 'req', reqId: 'r-302', op: 'snapshot', feed: 'notes', params })
	).rejects.toMatchObject({ _tag: 'Protocol' });
	const bogus503 = httpSseTransport('http://sync.local/api/sync', {
		fetch: async () =>
			new Response(
				JSON.stringify({ t: 'res', reqId: 'r-503-ok', ok: true, at: 0, epoch: 'e', data: { items: [] } }),
				{
					status: 503
				}
			)
	});
	await expect(
		bogus503.snapshot({ t: 'req', reqId: 'r-503-ok', op: 'snapshot', feed: 'notes', params })
	).rejects.toMatchObject({ _tag: 'Unavailable', status: 503 });
});

it('requires a fresh snapshot on reconnect when a feed sets replay: false', async () => {
	const noReplayContract = contract({
		settings: collection('settings', {
			params: Schema.Struct({ orgId: Schema.String }),
			item: Schema.Struct({ id: Schema.String }),
			key: (row) => row.id,
			replay: false
		})
	});
	const log = txLog();
	using server = serve(
		noReplayContract,
		{
			settings: {
				check: () => {},
				snapshot: () => ({ at: log.head('t1'), items: [], range: {}, next: 'end' }),
				actions: {}
			}
		},
		{ log, prefix: '/api/sync', codecs: effectCodecAdapter, authenticate: () => principal }
	);
	const streamRes = await server.fetch(
		new Request(
			`http://sync.local/api/sync/stream?v=${PROTOCOL_VERSION}&clientId=c1&term=1&contractVersion=${noReplayContract.version}&sessionGen=1`,
			{ headers: { accept: 'text/event-stream' } }
		)
	);
	const reader = streamRes.body!.getReader();
	let text = '';
	let welcome: { sessionId: string; term: number } | undefined;
	while (!welcome) {
		const chunk = await reader.read();
		text += new TextDecoder().decode(chunk.value);
		for (const line of text.split('\n')) {
			if (line.startsWith('data: ')) {
				const frame = JSON.parse(line.slice(6));
				if (frame.t === 'welcome') {
					welcome = frame;
				}
			}
		}
	}
	const controlRes = await server.fetch(
		new Request(
			`http://sync.local/api/sync/control?sessionId=${encodeURIComponent(welcome.sessionId)}&term=${welcome.term}`,
			{
				method: 'POST',
				headers: { 'content-type': 'application/json' },
				body: JSON.stringify([
					{
						t: 'sub',
						add: [
							{ subId: 's1', gen: 1, feed: 'settings', params: { orgId: 't1' }, at: 0, epoch: log.epoch }
						]
					}
				])
			}
		)
	);
	// SAFETY: the in-process test server writes this JSON body, whose shape is declared here.
	const controlBody = (await controlRes.json()) as {
		ok: boolean;
		frames: Array<{ t: string; results?: Array<{ subId: string; status: string }> }>;
	};
	expect(controlBody.ok).toBe(true);
	let subResult = controlBody.frames.find((frame) => frame.t === 'subResult');
	while (!subResult) {
		const chunk = await reader.read();
		text += new TextDecoder().decode(chunk.value);
		for (const line of text.split('\n')) {
			if (line.startsWith('data: ')) {
				const frame = JSON.parse(line.slice(6));
				if (frame.t === 'subResult') {
					subResult = frame;
				}
			}
		}
	}
	expect(subResult.results?.[0]).toMatchObject({ subId: 's1', status: 'snapshot_required' });
	// EDGE_CASE: fetching a fresh snapshot grants one attach at that cut without looping, while a later stale reconnect requires a new snapshot.
	const snapRes = await server.fetch(
		new Request('http://sync.local/api/sync/settings', {
			method: 'POST',
			headers: { 'content-type': 'application/json' },
			body: JSON.stringify({
				t: 'req',
				reqId: 'snap-1',
				op: 'snapshot',
				feed: 'settings',
				params: { orgId: 't1' },
				subId: 's1',
				gen: 2,
				cutGrant: true
			})
		})
	);
	// SAFETY: the in-process test server writes this JSON body, whose shape is declared here.
	const snapBody = (await snapRes.json()) as { ok: boolean; at: number; epoch: string; cutGrant?: string };
	expect(snapBody.ok).toBe(true);
	expect(typeof snapBody.cutGrant).toBe('string');
	const attachRes = await server.fetch(
		new Request(
			`http://sync.local/api/sync/control?sessionId=${encodeURIComponent(welcome.sessionId)}&term=${welcome.term}`,
			{
				method: 'POST',
				headers: { 'content-type': 'application/json' },
				body: JSON.stringify([
					{
						t: 'sub',
						add: [
							{
								subId: 's1',
								gen: 2,
								feed: 'settings',
								params: { orgId: 't1' },
								at: snapBody.at,
								epoch: snapBody.epoch,
								cutGrant: snapBody.cutGrant
							}
						]
					}
				])
			}
		)
	);
	// SAFETY: the in-process test server writes this JSON body, whose shape is declared here.
	expect(((await attachRes.json()) as { ok: boolean }).ok).toBe(true);
	let attachResult: { t: string; results?: Array<{ subId: string; gen: number; status: string }> } | undefined;
	while (!attachResult) {
		const chunk = await reader.read();
		text += new TextDecoder().decode(chunk.value);
		for (const line of text.split('\n')) {
			if (line.startsWith('data: ')) {
				const frame = JSON.parse(line.slice(6));
				if (frame.t === 'subResult' && frame.results?.[0]?.gen === 2) {
					attachResult = frame;
				}
			}
		}
	}
	await reader.cancel();
	expect(attachResult.results?.[0]).toMatchObject({ subId: 's1', gen: 2, status: 'resumed' });
});

it('enqueues single pre-encoded SSE chunks in createWebSseSink for router SseFrameCache reuse', async () => {
	const { response, sink } = createWebSseSink(() => {});
	expect(typeof sink.writePreEncodedSse).toBe('function');
	const preEncoded = new TextEncoder().encode('data: {"t":"ping"}\n\n');
	expect(sink.writePreEncodedSse!(preEncoded)).toBe(true);
	expect(sink.writeCoalescedDelta('d:s1:1', new TextEncoder().encode('{"ops":[]}'))).toBe(true);
	sink.close();
	const reader = response.body!.getReader();
	const chunks: string[] = [];
	for (;;) {
		const next = await reader.read();
		if (next.done) {
			break;
		}
		chunks.push(new TextDecoder().decode(next.value));
	}
	expect(chunks).toEqual([':ok\n\n', 'data: {"t":"ping"}\n\n', 'data: d:s1:1\t{"ops":[]}\n\n']);
});

const actionFeed = collection('commands', {
	params: paramsSchema,
	item: note,
	key: (item) => item.id,
	actions: (action) => ({
		inherited: action({ input: note }),
		override: action({ input: note })
	})
});
const readOnly = collection('read-only', {
	params: paramsSchema,
	item: Schema.Struct({ id: Schema.String, title: Schema.String.check(Schema.isMinLength(1)) }),
	key: (item) => item.id,
	sort: (item) => [item.id]
});
const serverFeeds = contract({
	list: readOnly,
	projection: lens('projection', { from: readOnly, params: paramsSchema, pick: ['title'] }),
	settings: value('settings', { params: paramsSchema, item: Schema.String }),
	actionFeed,
	noticeFeed: events('notices', { params: Schema.String, event: Schema.String })
});
type ErgonomicServer = Pick<SyncServer<typeof serverFeeds.feeds>, 'commit' | 'resetScope' | 'handleNodeSse' | 'fetch'>;

describe.each(['Promise', 'Effect'] as const)('%s server ergonomics', (driver) => {
	async function exercise(
		run: (
			server: ErgonomicServer,
			fixture: {
				log: ReturnType<typeof memoryLog>;
				started: ReturnType<typeof gate>;
				release: ReturnType<typeof gate>;
				cuts: number[];
				setCheck: (check: () => Promise<void>) => void;
				committed: string[];
			}
		) => Promise<void>,
		speculativeRead = false
	) {
		const log = memoryLog();
		const started = gate();
		const release = gate();
		const cuts: number[] = [];
		const committed: string[] = [];
		let beforeReadCheck = async () => {};
		const fixture = {
			log,
			started,
			release,
			cuts,
			committed,
			setCheck: (check: () => Promise<void>) => {
				beforeReadCheck = check;
			}
		};
		const authenticate = (request: Request) => {
			const actorId = request.headers.get('x-actor') ?? principal.actorId;
			return {
				...principal,
				actorId,
				principalId: actorId,
				tenantId: request.headers.get('x-tenant') ?? principal.tenantId
			};
		};
		const checkAction = ({ params: target }: { params: typeof params }) => {
			if (target.board === 'denied') {
				throw syncError('Forbidden', 'Feed access denied');
			}
		};
		const commitAction = ({ input }: { input: Note }) => {
			committed.push(input.id);
		};
		async function readList({ at, params: target }: { at: number; params: typeof params }) {
			cuts.push(at);
			if (target.board === 'explicit') {
				return { at: 0, items: [row('first')], range: { to: ['first'] }, next: 'page-2' };
			}
			if (target.board === 'partial') {
				return { at: 0, items: [row('first')], bound: ['first'], next: 'page-2' };
			}
			if (target.board === 'null-cut') {
				// SAFETY: deliberately invalid page: the 'null-cut' board checks that a null cut is rejected.
				return { at: null as never, items: [] };
			}
			if (target.board === 'race') {
				started.resolve();
				await release.promise;
			}
			return { items: [] };
		}
		function readValue({ at }: { at: number }) {
			cuts.push(at);
			return { item: 'initial' };
		}
		const scopes = ({ principal, params: target }: { principal: { tenantId: string }; params: typeof params }) => [
			makeSourceScope(principal.tenantId, 'read-only', target)
		];
		const readProjection = ({ at }: { at: number }) => ({ at, items: [] });
		if (driver === 'Promise') {
			using server = serve(
				serverFeeds,
				{
					list: { speculativeRead, check: () => beforeReadCheck(), snapshot: readList },
					settings: { check() {}, snapshot: readValue },
					projection: { check() {}, scopes, snapshot: readProjection },
					actionFeed: {
						check(ctx) {
							expect(this.snapshot).toBeTypeOf('function');
							checkAction(ctx);
						},
						snapshot: () => ({ items: [] }),
						actions: {
							inherited: { commit: commitAction },
							override: {
								check() {
									expect(this.commit).toBe(commitAction);
								},
								commit: commitAction
							}
						}
					},
					noticeFeed: { check() {} }
				},
				{ log, authenticate, codecs: effectCodecAdapter }
			);
			await run(server, fixture);
		} else {
			await Effect.runPromise(
				Effect.scoped(
					Effect.gen(function* () {
						const server = yield* serveEffectScoped(
							serverFeeds,
							{
								list: {
									speculativeRead,
									check: () => Effect.promise(() => beforeReadCheck()),
									snapshot: (ctx) => Effect.promise(() => readList(ctx))
								},
								settings: {
									check: () => Effect.void,
									snapshot: (ctx) => Effect.sync(() => readValue(ctx))
								},
								projection: {
									check: () => Effect.void,
									scopes: (ctx) => Effect.succeed(scopes(ctx)),
									snapshot: (ctx) => Effect.succeed(readProjection(ctx))
								},
								actionFeed: {
									check(ctx) {
										expect(this.snapshot).toBeTypeOf('function');
										return Effect.try({
											try: () => checkAction(ctx),
											catch: () => syncError('Forbidden', 'Feed access denied')
										});
									},
									snapshot: () => Effect.succeed({ items: [] }),
									actions: {
										inherited: { commit: (ctx) => Effect.sync(() => commitAction(ctx)) },
										override: {
											check() {
												expect(this.commit).toBeTypeOf('function');
												return Effect.void;
											},
											commit: (ctx) => Effect.sync(() => commitAction(ctx))
										}
									}
								},
								noticeFeed: { check: () => Effect.void }
							},
							{ log, authenticate: (request) => Effect.sync(() => authenticate(request)) }
						);
						yield* Effect.promise(() =>
							run(
								{
									...server,
									commit: (key, target, write) =>
										Effect.runPromise(server.commit(key, target, write)),
									resetScope: (key, target) => Effect.runPromise(server.resetScope(key, target))
								},
								fixture
							)
						);
					})
				)
			);
		}
	}

	const post = (
		server: ErgonomicServer,
		path: string,
		body: object,
		tenantId = principal.tenantId,
		actorId = principal.actorId
	) =>
		server.fetch(
			new Request(base + path, {
				method: 'POST',
				body: JSON.stringify(body),
				headers: { 'x-tenant': tenantId, 'x-actor': actorId }
			})
		);

	it('inherits and overrides authorization on the action route', () =>
		exercise(async (server, { committed }) => {
			const action = (name: string, board: string, id: string) =>
				post(server, '/commands/actions/' + name, {
					params: { board },
					input: row(id),
					mutationId: id,
					clientNamespace: 'ergonomics',
					attempt: 1
				});
			expect((await action('inherited', 'main', 'allowed')).status).toBe(200);
			expect((await action('inherited', 'denied', 'blocked')).status).toBe(403);
			expect((await action('override', 'denied', 'override')).status).toBe(200);
			expect(committed).toEqual(['allowed', 'override']);
		}));

	it.each([false, true])('captures the cut and replays writes with speculativeRead=%s', (speculativeRead) =>
		exercise(async (server, { cuts, started, release, setCheck }) => {
			const target = { params: { board: 'race' }, tenantId: principal.tenantId };
			setCheck(async () => {
				await server.commit('list', { ...target, params }, (emit) => emit.upsert(row('other-scope')));
			});
			const read = post(server, '/read-only', { params: target.params });
			try {
				await started.promise;
				expect(cuts).toEqual([speculativeRead ? 0 : 1]);
				await server.commit('list', target, (emit) => emit.upsert(row('during-read')));
			} finally {
				release.resolve();
			}
			expect(await (await read).json()).toMatchObject({
				ok: true,
				at: 2,
				data: { items: [{ key: 'during-read' }], range: {}, next: 'end' }
			});
			setCheck(async () => {});
			await server.commit('list', { ...target, params: { board: 'explicit' } }, (emit) =>
				emit.upsert(row('z-outside-range'))
			);
			expect(await (await post(server, '/read-only', { params: { board: 'explicit' } })).json()).toMatchObject({
				ok: true,
				at: 3,
				data: { items: [{ key: 'first', rev: 0 }], range: { to: ['first'] }, next: 'page-2' }
			});
			expect(await (await post(server, '/settings', { params })).json()).toMatchObject({
				ok: true,
				at: 3,
				data: { items: [{ key: '$value', row: 'initial', rev: 3 * REVISION_STRIDE }] }
			});
			expect(cuts.slice(1)).toEqual([3, 3]);
		}, speculativeRead)
	);

	it('preserves a partial snapshot bound and rejects an explicit null cut', () =>
		exercise(async (server) => {
			const target = { tenantId: principal.tenantId, params: { board: 'partial' } };
			await server.commit('list', target, (emit) => {
				emit.upsert(row('early', 'inside the bound'));
				emit.upsert(row('z-outside'));
			});
			expect(await (await post(server, '/read-only', { params: target.params })).json()).toMatchObject({
				ok: true,
				at: 1,
				data: {
					items: [{ key: 'early' }, { key: 'first', rev: 0 }],
					bound: ['first'],
					range: { to: ['first'] },
					next: 'page-2'
				}
			});
			expect(await (await post(server, '/read-only', { params: { board: 'null-cut' } })).json()).toMatchObject({
				ok: false,
				error: { _tag: 'Protocol', message: 'Snapshot position is outside the log' }
			});
		}));

	it('rejects invalid commit plans before writing to any tenant', () =>
		exercise(async (server, { log }) => {
			const tenantId = principal.tenantId;
			const target = { tenantId, params };
			await server.commit('list', target, (emit) => emit.upsert(row('seed')));
			await expect(
				server.commit('list', target, async (emit) => {
					emit.upsert(row('before-await'));
					await Promise.resolve();
					emit.upsert(row('after-await'));
				})
			).rejects.toMatchObject({
				_tag: 'Protocol',
				message: 'Commit callback must be synchronous and return void'
			});
			await expect(
				server.commit('list', target, (emit) => Effect.sync(() => emit.upsert(row('effect-return'))))
			).rejects.toMatchObject({
				_tag: 'Protocol',
				message: 'Commit callback must be synchronous and return void'
			});
			await expect(
				server.commit('list', { ...target, tenants: ['second'] }, (emit) => {
					emit.upsert(row('explicit-rev'), REVISION_STRIDE + 1);
				})
			).rejects.toMatchObject({
				_tag: 'Protocol',
				message: 'Explicit revisions cannot be fanned out across multiple tenants'
			});
			await expect(
				server.commit('list', { params, tenants: ['second'] }, (emit) => {
					emit.upsert(row('event-only-with-primary'));
					emit.event('noticeFeed', params.board, 'live');
				})
			).rejects.toMatchObject({
				_tag: 'Protocol',
				message: 'Event emission in commit requires a primary tenantId'
			});
			expect([log.head(tenantId), log.head('second')]).toEqual([1, 0]);
		}));

	it('journals typed changes once per targeted tenant, streams deltas and resets only matching subscribers', () =>
		exercise(async (server, { log }) => {
			async function subscribe(
				tenantId: string,
				actorId: string,
				board = params.board,
				feeds = ['read-only', 'settings', 'notices']
			) {
				const { res, text } = nodeResponse();
				const { connId } = server.handleNodeSse(
					res,
					{ ...principal, tenantId, actorId, principalId: actorId },
					{
						...testHello,
						contractVersion: serverFeeds.version,
						clientId: actorId
					}
				);
				const response = await post(
					server,
					'/control?sessionId=' + connId + '&term=1',
					{
						t: 'sub',
						add: feeds.map((feed) => ({
							subId: feed,
							gen: 1,
							feed,
							params: feed === 'notices' ? board : { board },
							at: log.head(tenantId),
							epoch: log.epoch
						}))
					},
					tenantId,
					actorId
				);
				expect(response.status).toBe(200);
				const lines = () =>
					text()
						.join('')
						.split('\n')
						.flatMap((line) => (line.startsWith('data: ') ? [parseWireLine(line.slice(6))] : []));
				return {
					deltas: () =>
						lines().flatMap((line) => (line.kind === 'coalesced' ? [decodeReplay(line.bodyJson)] : [])),
					frames: () => lines().flatMap((line) => (line.kind === 'frame' ? [decodeServer(line.raw)] : []))
				};
			}
			const tenantId = principal.tenantId;
			const a = await subscribe(tenantId, 'a');
			const b = await subscribe(tenantId, 'b');
			const otherTenant = await subscribe('second', 'c');
			const otherScope = await subscribe('unrelated', 'd', 'other');
			const target = { tenantId, params };
			expect(
				await server.commit('list', target, (emit) => {
					emit.upsert(row('one'));
					emit.append({ key: 'one', field: 'title', textGen: 1, baseOffset: 3, chunk: ' more' });
					emit.remove('gone');
				})
			).toBe(1);
			expect(await server.commit('settings', target, (emit) => emit.set('changed'))).toBe(2);
			expect(a.deltas().flatMap(({ ops }) => ops.filter(({ op }) => op !== 'advance'))).toEqual([
				{ op: 'upsert', key: 'one', row: row('one'), sortKey: ['one'], rev: 1 },
				{ op: 'append', key: 'one', field: 'title', textGen: 1, baseOffset: 3, chunk: ' more', rev: 2 },
				{ op: 'remove', key: 'gone', rev: 3 },
				{ op: 'upsert', key: '$value', row: 'changed', rev: REVISION_STRIDE + 1 }
			]);
			expect(otherTenant.deltas()).toEqual([]);

			expect(
				await server.commit('list', { params, broadcastConnected: true }, (emit) =>
					emit.upsert(row('broadcast'))
				)
			).toBeUndefined();
			expect(
				[a, b, otherTenant].map((peer) =>
					peer.deltas().some(({ ops }) => ops.some((op) => op.op === 'upsert' && op.key === 'broadcast'))
				)
			).toEqual([true, true, true]);
			expect(otherScope.deltas()).toEqual([]);
			expect(log.head('')).toBe(0);
			expect(log.head('unrelated')).toBe(0);

			expect(
				await server.commit(
					'list',
					{
						...target,
						tenants: ['second', 'offline', 'second', tenantId],
						broadcastConnected: true
					},
					(emit) => emit.upsert(row('listed'))
				)
			).toBe(4);
			expect(log.head('second')).toBe(2);
			expect(log.head('offline')).toBe(1);
			expect(await server.commit('list', target, () => {})).toBe(4);
			await expect(
				server.commit('list', target, (emit) => {
					emit.upsert(row('valid'));
					emit.upsert(row('invalid', ''));
				})
			).rejects.toMatchObject({ _tag: 'Validation' });
			expect(log.head(tenantId)).toBe(4);
			expect(
				await server.commit('list', target, (emit) => {
					emit.event('noticeFeed', params.board, 'live');
				})
			).toBe(4);
			expect(a.frames().filter(({ t }) => t === 'event')).toMatchObject([{ payload: 'live' }]);
			expect(otherTenant.frames().filter(({ t }) => t === 'event')).toEqual([]);

			const projection = await subscribe(tenantId, 'lens-user', params.board, ['projection']);
			await server.resetScope('list', { ...target, actorId: 'a' });
			expect(a.frames().filter(({ t }) => t === 'reset')).toMatchObject([
				{ subId: 'read-only', reason: 'manual' }
			]);
			expect(b.frames().filter(({ t }) => t === 'reset')).toEqual([]);
			await server.resetScope('list', {
				...target,
				tenants: ['second', 'unrelated', tenantId],
				reason: 'schema'
			});
			for (const peer of [b, otherTenant]) {
				expect(peer.frames().filter(({ t }) => t === 'reset')).toMatchObject([
					{ subId: 'read-only', reason: 'schema' }
				]);
			}
			expect(otherScope.frames().filter(({ t }) => t === 'reset')).toEqual([]);
			expect(projection.frames().filter(({ t }) => t === 'reset')).toEqual([]);
			await server.resetScope('projection', target);
			expect(projection.frames().filter(({ t }) => t === 'reset')).toMatchObject([
				{ subId: 'projection', reason: 'manual' }
			]);
			expect(log.head(tenantId)).toBe(4);
		}));
});

describe('client transport and follower relay regressions', () => {
	it('httpSseTransport sendControl classifies 502 HTML proxy errors as Transport SyncError instead of SyntaxError', async () => {
		const db = database();
		using server = db.server();
		let mode: 'pass' | 'gateway502' | 'html200' = 'pass';
		const transport = httpSseTransport(base, {
			fetch(input, init) {
				const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
				if (url.includes('/control?') && mode !== 'pass') {
					return Promise.resolve(
						mode === 'gateway502'
							? new Response('<html><body>502 Bad Gateway</body></html>', {
									status: 502,
									headers: { 'content-type': 'text/html' }
								})
							: new Response('<html>unexpected</html>', {
									status: 200,
									headers: { 'content-type': 'text/html' }
								})
					);
				}
				return server.fetch(new Request(input, init));
			}
		});
		let welcomed = false;
		const connection = transport.connectStream(
			{
				t: 'hello',
				v: PROTOCOL_VERSION,
				clientId: 'proxy-502',
				term: 0,
				contractVersion: definition.version,
				sessionGen: 1
			},
			{
				onLine(line) {
					const decoded = decodeServerFrame(line);
					if (decoded.ok && decoded.value.t === 'welcome') {
						welcomed = true;
					}
				},
				onOpen() {},
				onClose() {}
			}
		);
		try {
			await expect.poll(() => welcomed).toBe(true);
			mode = 'gateway502';
			await expect(connection.sendControl([{ t: 'ping', ts: 1 }])).rejects.toMatchObject({
				_tag: 'Transport',
				message: 'Sync control request failed (HTTP 502).'
			});
			mode = 'html200';
			await expect(connection.sendControl([{ t: 'ping', ts: 2 }])).rejects.toMatchObject({
				_tag: 'Transport',
				message: 'Sync control request failed (HTTP 200).'
			});
		} finally {
			connection.close();
		}
	});

	it('follower relayed WebSocket snapshots preserve full rows, metadata, and attached records', async () => {
		const metaNotes = collection('notes', {
			params: paramsSchema,
			item: note,
			key: (item) => item.id,
			sort: (item) => [item.id],
			meta: Schema.Struct({ total: Schema.Number }),
			attached: { head }
		});
		const metaContract = contract({ notes: metaNotes }, { version: 'v1-meta' });
		const log = txLog();
		const initial = [row('a', 'Alpha'), row('b', 'Beta')];
		using server = serve(
			metaContract,
			{
				notes: {
					check: () => {},
					snapshot: () => ({
						at: log.head(principal.tenantId),
						epoch: log.epoch,
						items: initial,
						meta: { total: initial.length },
						attached: { head: initial.map((item) => row('head-' + item.id, item.title)) },
						next: 'end',
						range: {}
					})
				}
			},
			{ log, authenticate: () => principal, codecs: effectCodecAdapter }
		);
		const wire = network('ws', server);
		const bus = createMemoryMultiTabBus();
		const apps = ['tab-a', 'tab-b'].map((tabId) =>
			connect(metaContract, {
				tabId,
				transport: wire.transport(),
				codecs: effectClientCodecAdapter,
				multiTab: { port: bus.createTabPort(tabId), locks: bus.locks }
			})
		);
		try {
			await expect.poll(() => apps.some((app) => app.$client.role() === 'leader')).toBe(true);
			const leader = apps.find((app) => app.$client.role() === 'leader')!;
			const follower = apps.find((app) => app.$client.role() === 'follower')!;
			await expect.poll(() => leader.$client.isConnected() && follower.$client.isConnected()).toBe(true);

			using leaderWin = leader.notes(params).window();
			using followerWin = follower.notes(params).window();
			await expect.poll(() => [leaderWin.status(), followerWin.status()]).toEqual(['live', 'live']);
			expect(followerWin.ids()).toEqual(leaderWin.ids());
			expect(followerWin.row('a')).toEqual({ id: 'a', title: 'Alpha' });
			expect(followerWin.row('b')).toEqual({ id: 'b', title: 'Beta' });
			expect(followerWin.meta()).toEqual({ total: 2 });
			expect(followerWin.meta()).toEqual(leaderWin.meta());
			expect(await Promise.all([followerWin.refresh(), Promise.resolve('extra')]).then(followerWin.meta)).toEqual(
				{
					total: 2
				}
			);
			expect(followerWin.attached('head', 'head-a')).toEqual({ id: 'head-a', title: 'Alpha' });
			expect(followerWin.row('missing')).toBeUndefined();
			expect(followerWin.attached('head', 'missing')).toBeUndefined();
		} finally {
			for (const app of apps) {
				app.$client.dispose();
			}
		}
	});

	it('persists automatic initial snapshots and live delta checkpoints in standalone fallback (multiTab port without Web Locks)', async () => {
		vi.stubGlobal('navigator', {});
		try {
			const db = database([row('a', 'initial')]);
			using server = db.server();
			const wire = network('httpSse', server);
			const bus = createMemoryMultiTabBus();
			const cache = trackedCache();
			const app = client(wire, {
				tabId: 'solo',
				cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('solo') }
			});
			using control = app.$client;
			using window = app.notes(params).window();
			await expect.poll(() => window.status()).toBe('live');
			expect(control.role()).toBe('standalone');
			await expect.poll(() => cache.saveAtomic.mock.calls.length).toBeGreaterThanOrEqual(1);
			const [key] = cacheEntry(cache);
			await expect.poll(() => cache.load(key)).toMatchObject({ checkpoint: 0, ids: ['a'] });

			await server.commit('notes', { tenantId: principal.tenantId, params }, (emit) => {
				emit.upsert(row('a', 'updated'));
			});
			await expect.poll(() => window.row('a')?.title).toBe('updated');
			await expect
				.poll(() => cache.load(key))
				.toMatchObject({
					checkpoint: 1,
					rows: { a: { row: { id: 'a', title: 'updated' } } }
				});
		} finally {
			vi.unstubAllGlobals();
		}
	});
});
