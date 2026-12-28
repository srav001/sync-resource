import { Context, Effect, Schema, SchemaIssue, SchemaTransformation } from 'effect';
import { batch, createEffect, createRoot } from 'solid-js';
import { describe, expect, it, vi } from 'vite-plus/test';

import {
	connect,
	createMemoryMultiTabBus,
	httpSseTransport,
	memoryCacheAdapter,
	setHandleBatch,
	wsTransport
} from '../../src/client/core.ts';
import type { CacheAdapter, CachedWindowRecord, ClientWebSocketLike, SyncTransport } from '../../src/client/core.ts';
import { connectEffect, effectClientCodecAdapter } from '../../src/client/effect.ts';
import { useValue, useWindow } from '../../src/client/solid.ts';
import type { SolidLensWindow } from '../../src/client/solid.ts';
import { collection, contract, defineCodec, lens, value } from '../../src/contract/index.ts';
import { ReplicaStore } from '../../src/core/replica.ts';
import { serveEffect } from '../../src/server/effect.ts';
import type { ServerImplEffect } from '../../src/server/effect.ts';
import { makeScopeKey, makeSourceScope, readUpgradeHello, serve, txLog } from '../../src/server/index.ts';
import type { PrincipalContext, SyncServer, WebSocketSession } from '../../src/server/index.ts';
import {
	byteLengthUtf8,
	decodeClientFrame,
	decodeServerFrame,
	encodeWireFrame,
	isJsonObject,
	PROTOCOL_VERSION,
	SseParser,
	syncError
} from '../../src/shared/index.ts';
import type {
	ClientWireFrame,
	JsonObject,
	JsonValue,
	ServerWireFrame,
	SubFrame,
	SubResultFrame,
	WelcomeFrame
} from '../../src/shared/index.ts';

// EDGE_CASE: Node resolves Solid's nonreactive SSR entry by default. Both imports must use the same real reactive entry.
vi.mock('solid-js', () => vi.importActual('solid-js/dist/solid.js'));

const base = 'https://sync.test/sync';
const principal: PrincipalContext = {
	tenantId: 'tenant-1',
	principalId: 'principal-1',
	actorId: 'actor-1',
	authSession: 'auth-1'
};

interface Row extends JsonObject {
	readonly id: string;
	readonly score: number;
	readonly title: string;
}

interface BoardParams extends JsonObject {
	readonly board: string;
}

const rowCodec = defineCodec<Row>({ decode: (input) => input, encode: (value) => value });
const paramsCodec = defineCodec<BoardParams>({ decode: (input) => input, encode: (value) => value });
const valueCodec = defineCodec<{ readonly count: number }>({ decode: (input) => input, encode: (value) => value });

function deferred<T = void>() {
	let resolve!: (value: T | PromiseLike<T>) => void;
	let reject!: (reason?: unknown) => void;
	const promise = new Promise<T>((res, rej) => {
		resolve = res;
		reject = rej;
	});
	return { promise, resolve, reject };
}

function decodeRaw(raw: string | Uint8Array): string {
	return typeof raw === 'string' ? raw : new TextDecoder().decode(raw);
}

function decodeClient(raw: string | Uint8Array, maxBytes = 256 * 1024): ClientWireFrame {
	const decoded = decodeClientFrame(decodeRaw(raw), maxBytes);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

function decodeServer(raw: string | Uint8Array, maxBytes = 256 * 1024): ServerWireFrame {
	const decoded = decodeServerFrame(decodeRaw(raw), maxBytes);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

function decodeControlBody(raw: string): ClientWireFrame[] {
	const parsed: unknown = JSON.parse(raw);
	const items = Array.isArray(parsed) ? parsed : [parsed];
	return items.map((item) => decodeClient(JSON.stringify(item)));
}

function readRowTitle(row: JsonValue | undefined): string | undefined {
	return isJsonObject(row) && typeof row.title === 'string' ? row.title : undefined;
}

function readBoardParam(params: JsonValue): string | undefined {
	return isJsonObject(params) && typeof params.board === 'string' ? params.board : undefined;
}

class TestPageTransitionEvent extends Event {
	readonly persisted: boolean;
	constructor(type: string, persisted: boolean) {
		super(type);
		this.persisted = persisted;
	}
}

function stubGlobal(key: PropertyKey, value: unknown): Disposable {
	const original = Object.getOwnPropertyDescriptor(globalThis, key);
	Object.defineProperty(globalThis, key, { configurable: true, value });
	return {
		[Symbol.dispose]() {
			if (original) {
				Object.defineProperty(globalThis, key, original);
			} else {
				Reflect.deleteProperty(globalThis, key);
			}
		}
	};
}

class TestWebSocket extends EventTarget implements ClientWebSocketLike {
	#closed = false;
	#session: WebSocketSession | undefined;
	readonly #onClientFrame?: (frame: ClientWireFrame) => void;
	readonly #onMessageError?: (cause: unknown) => void;

	constructor(
		address: string,
		server: Pick<SyncServer<never>, 'attachWebSocket'>,
		options?: {
			readonly onClientFrame?: (frame: ClientWireFrame) => void;
			readonly onServerFrame?: (frame: ServerWireFrame, bytes: number) => void;
			readonly onMessageError?: (cause: unknown) => void;
			readonly useUpgradeHello?: boolean;
		}
	) {
		super();
		this.#onClientFrame = options?.onClientFrame;
		this.#onMessageError = options?.onMessageError;
		const hello = options?.useUpgradeHello ? readUpgradeHello(address) : undefined;
		queueMicrotask(() => {
			if (this.#closed) {
				return;
			}
			this.#session = server.attachWebSocket(
				{
					send: (raw: string | Uint8Array) => {
						if (this.#closed) {
							return;
						}
						const text = decodeRaw(raw);
						if (options?.onServerFrame && text.trimStart().startsWith('{')) {
							options.onServerFrame(decodeServer(text), byteLengthUtf8(text));
						}
						queueMicrotask(() => {
							if (!this.#closed) {
								this.dispatchEvent(new MessageEvent('message', { data: text }));
							}
						});
					},
					close: (code?: number, reason?: string) => {
						this.close(code ?? 1000, reason);
					}
				},
				principal,
				hello ? { hello } : undefined
			);
			this.dispatchEvent(new Event('open'));
		});
	}

	send(data: string | ArrayBufferLike | Blob | ArrayBufferView): void {
		if (this.#closed || typeof data !== 'string') {
			return;
		}
		this.#onClientFrame?.(decodeClient(data));
		queueMicrotask(() => {
			if (this.#closed) {
				return;
			}
			const result = this.#session?.onMessage(data);
			if (result) {
				result.catch((cause) => {
					if (this.#onMessageError) {
						this.#onMessageError(cause);
					} else {
						throw cause;
					}
				});
			}
		});
	}

	close(code?: number, reason?: string): void {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		this.#session?.onClose();
		this.dispatchEvent(new CloseEvent('close', { code: code ?? 1000, reason: reason ?? '' }));
	}
}

function createTestSocket(
	server: Pick<SyncServer<never>, 'attachWebSocket'>,
	options?: {
		readonly onClientFrame?: (frame: ClientWireFrame) => void;
		readonly onServerFrame?: (frame: ServerWireFrame, bytes: number) => void;
		readonly onMessageError?: (cause: unknown) => void;
		readonly useUpgradeHello?: boolean;
		readonly onUrl?: (url: string) => void;
	}
) {
	return (address: string): ClientWebSocketLike => {
		options?.onUrl?.(address);
		return new TestWebSocket(address, server, options);
	};
}

function recordingHttpTransport(
	server: Pick<SyncServer<never>, 'fetch'>,
	options?: {
		readonly frames?: ClientWireFrame[];
		readonly controlPosts?: ClientWireFrame[][];
		readonly controlStatuses?: number[];
		readonly controlBodies?: string[];
		readonly onRequest?: (req: Request, frames?: readonly ClientWireFrame[]) => Promise<Response | void> | void;
	}
): SyncTransport {
	return httpSseTransport(base, {
		async fetch(input, init) {
			const req = new Request(input, init);
			const pathname = new URL(req.url).pathname;
			const isControl = pathname.endsWith('/control') && req.method === 'POST';
			let decoded: ClientWireFrame[] | undefined;
			if (isControl) {
				const raw = await req.clone().text();
				options?.controlBodies?.push(raw);
				decoded = decodeControlBody(raw);
				options?.controlPosts?.push(decoded);
				if (options?.frames) {
					options.frames.push(...decoded);
				}
			}
			const override = await options?.onRequest?.(req, decoded);
			const response = override ?? (await server.fetch(req));
			if (isControl) {
				options?.controlStatuses?.push(response.status);
			}
			return response;
		}
	});
}

function capturingTransport(maxFrameBytes: number, sentChunks: ClientWireFrame[][]): SyncTransport {
	return {
		kind: 'httpSse',
		connectStream(hello, handlers) {
			queueMicrotask(() => {
				handlers.onOpen();
				handlers.onLine(
					encodeWireFrame({
						t: 'welcome',
						v: PROTOCOL_VERSION,
						contractVersion: hello.contractVersion,
						sessionId: 's1',
						term: hello.term,
						sessionGen: hello.sessionGen ?? 1,
						maxFrameBytes,
						heartbeatMs: 30000,
						defaultCredit: 64
					})
				);
			});
			return {
				async sendControl(frames) {
					sentChunks.push([...frames]);
					return [];
				},
				close() {}
			};
		},
		async snapshot() {
			return { t: 'res', reqId: 'x', ok: false, error: syncError('Unavailable', 'unused').toWire() };
		},
		async action() {
			return { t: 'res', reqId: 'x', ok: false, error: syncError('Unavailable', 'unused').toWire() };
		},
		async jobStatus() {
			return { t: 'res', reqId: 'x', ok: false, error: syncError('Unavailable', 'unused').toWire() };
		}
	};
}

function countingCache(
	inner: CacheAdapter = memoryCacheAdapter(),
	hooks?: {
		readonly beforeSave?: (key: string, record: CachedWindowRecord, callIndex: number) => Promise<void> | void;
	}
) {
	let attempted = 0;
	const attemptedEntries: { readonly key: string; readonly checkpoint: number }[] = [];
	const checkpoints: number[] = [];
	const keys: string[] = [];
	let lastTitle: string | undefined;
	const cache: CacheAdapter = {
		load: (key) => inner.load(key),
		delete: (key) => inner.delete(key),
		clearAll: () => inner.clearAll(),
		...(inner.readForOpen ? { readForOpen: (key, identity) => inner.readForOpen!(key, identity) } : {}),
		...(inner.fence ? { fence: (key, fence) => inner.fence!(key, fence) } : {}),
		...(inner.revokeScope ? { revokeScope: (fence) => inner.revokeScope!(fence) } : {}),
		async saveAtomic(key, record, expectedVersion, permit) {
			const callIndex = ++attempted;
			attemptedEntries.push({ key, checkpoint: record.checkpoint });
			await hooks?.beforeSave?.(key, record, callIndex);
			const accepted = await inner.saveAtomic(key, record, expectedVersion, permit);
			if (accepted) {
				checkpoints.push(record.checkpoint);
				keys.push(key);
				lastTitle = readRowTitle(record.rows['r1']?.row);
			}
			return accepted;
		}
	};
	return {
		inner,
		cache,
		writes: () => checkpoints.length,
		checkpoints: () => [...checkpoints],
		attemptedCheckpoints: (filterKey?: string) =>
			attemptedEntries
				.filter((entry) => filterKey === undefined || entry.key === filterKey)
				.map((entry) => entry.checkpoint),
		attemptedKeys: () => attemptedEntries.map((entry) => entry.key),
		keys: () => [...keys],
		lastAt: () => checkpoints.at(-1) ?? -1,
		lastTitle: () => lastTitle
	};
}

function createSseReader(body: ReadableStream<Uint8Array>) {
	const reader = body.getReader();
	const decoder = new TextDecoder();
	const parser = new SseParser();
	const queued: ServerWireFrame[] = [];
	return {
		async next(): Promise<ServerWireFrame> {
			while (queued.length === 0) {
				const chunk = await reader.read();
				if (chunk.done) {
					throw new Error('SSE stream ended unexpectedly');
				}
				const pushed = parser.push(decoder.decode(chunk.value, { stream: true }));
				if (!pushed.ok) {
					throw pushed.error;
				}
				for (const line of pushed.value) {
					queued.push(decodeServer(line));
				}
			}
			return queued.shift()!;
		},
		cancel: () => reader.cancel()
	};
}

function makeSimpleServer(options?: {
	readonly replay?: false;
	readonly maxFrameBytes?: number;
	readonly log?: ReturnType<typeof txLog>;
	readonly denyBoard?: string;
}) {
	const log = options?.log ?? txLog();
	const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'init' }]]);
	const feed = collection('items', {
		params: paramsCodec,
		item: rowCodec,
		key: (row) => row.id,
		sort: (row) => [row.score, row.id],
		replay: options?.replay
	});
	const c = contract({ items: feed });
	const server = serve(
		c,
		{
			items: {
				check({ params }) {
					if (options?.denyBoard && params.board === options.denyBoard) {
						throw syncError('Forbidden', `denied ${params.board}`);
					}
				},
				snapshot() {
					return {
						at: log.head(principal.tenantId),
						items: [...rows.values()],
						range: {},
						next: 'end'
					};
				}
			}
		},
		{
			log,
			authenticate: () => principal,
			...(options?.maxFrameBytes !== undefined ? { limits: { maxFrameBytes: options.maxFrameBytes } } : {})
		}
	);
	const publish = (row: Row, board = 'b1') => {
		rows.set(row.id, row);
		return server.commit('items', { tenantId: principal.tenantId, params: { board } }, (emit) => {
			emit.upsert(row);
		});
	};
	return { c, log, rows, server, publish };
}

describe('v3.4.0 performance and protocol fixes', () => {
	describe('Fix 1 & B1: snapshot confirmation, cursor snapshots, and missing-offer recovery', () => {
		it.each(['httpSse', 'ws'] as const)(
			'confirms initial cut via ack without gen++ re-sub and re-registers on reset (%s)',
			async (kind) => {
				const { c, rows, server, publish } = makeSimpleServer();
				const frames: ClientWireFrame[] = [];
				const transport: SyncTransport =
					kind === 'httpSse'
						? recordingHttpTransport(server, { frames })
						: wsTransport('ws://sync.test/ws', {
								createWebSocket: createTestSocket(server, {
									onClientFrame: (frame) => frames.push(frame)
								})
							});

				const app = connect(c, { transport, multiTab: false });
				const win = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => win.status()).toBe('live');
					expect(win.row('r1')?.title).toBe('init');

					const subAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
					const acks = frames.flatMap((f) => (f.t === 'ack' ? f.items : []));
					expect(subAdds).toHaveLength(1);
					expect(subAdds[0]?.gen).toBe(1);
					expect(acks).toHaveLength(1);
					expect(acks[0]?.gen).toBe(1);

					await publish({ id: 'r2', score: 2, title: 'live' });
					await expect.poll(() => win.row('r2')?.title).toBe('live');

					const r3: Row = { id: 'r3', score: 3, title: 'after-reset' };
					rows.set(r3.id, r3);
					await server.resetScope('items', { tenantId: principal.tenantId, params: { board: 'b1' } });
					await expect.poll(() => win.row('r3')?.title).toBe('after-reset');
					const postResetAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
					expect(postResetAdds.length).toBeGreaterThanOrEqual(2);
					expect(Math.max(...postResetAdds.map((s) => s.gen))).toBe(2);
				} finally {
					win.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}
		);

		it('confirms cut via ack and consumes snapshot grant on replay: false feeds', async () => {
			const { c, server, publish } = makeSimpleServer({ replay: false });
			const frames: ClientWireFrame[] = [];
			const app = connect(c, { transport: recordingHttpTransport(server, { frames }), multiTab: false });
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				expect(frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []))).toHaveLength(1);
				expect(frames.flatMap((f) => (f.t === 'ack' ? f.items : []))).toHaveLength(1);

				await publish({ id: 'r2', score: 2, title: 'no-replay-live' });
				await expect.poll(() => win.row('r2')?.title).toBe('no-replay-live');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('adopts a still-pending initial refresh and falls back to gen++ re-register when it raced subResult', async () => {
			const { c, server, publish } = makeSimpleServer();
			const snapEntered = deferred();
			const releaseSnap = deferred();
			const releaseSub = deferred();
			let holdFirstSub = true;
			let snapshotCalls = 0;
			const frames: ClientWireFrame[] = [];
			const transport = recordingHttpTransport(server, {
				frames,
				async onRequest(req, decoded) {
					const path = new URL(req.url).pathname;
					if (path.endsWith('/items') && req.method === 'POST') {
						snapshotCalls++;
						snapEntered.resolve();
						await releaseSnap.promise;
					} else if (holdFirstSub && decoded?.some((f) => f.t === 'sub')) {
						holdFirstSub = false;
						await releaseSub.promise;
					}
				}
			});
			const app = connect(c, { transport, multiTab: false });
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const win = app.items({ board: 'b1' }).window();
				try {
					// Start refresh while initial sub is held, then hold the snapshot read open until subResult arrives.
					const pendingRefresh = win.refresh();
					await snapEntered.promise;
					releaseSub.resolve();
					// Let subResult('snapshot_required') arrive while the initial refresh is still in flight.
					await new Promise((resolve) => setTimeout(resolve, 25));
					releaseSnap.resolve();
					await pendingRefresh;

					// Adopted read was reused (only 1 snapshot call) and fell back cleanly to gen++ re-register.
					expect(snapshotCalls).toBe(1);
					await expect.poll(() => win.status()).toBe('live');
					const subAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
					expect(Math.max(...subAdds.map((s) => s.gen))).toBe(2);

					await publish({ id: 'r2', score: 2, title: 'after-adopted' });
					await expect.poll(() => win.row('r2')?.title).toBe('after-adopted');
				} finally {
					releaseSnap.resolve();
					releaseSub.resolve();
					win.dispose();
				}
			} finally {
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B1: preserves explicit op: snapshot for cursor windows (after) and keeps receiving live updates', async () => {
			const { c, server, publish } = makeSimpleServer();
			const frames: ClientWireFrame[] = [];
			const snapshotOps: unknown[] = [];
			const transport = recordingHttpTransport(server, {
				frames,
				async onRequest(req) {
					if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
						const body: unknown = JSON.parse(await req.clone().text());
						if (isJsonObject(body)) {
							snapshotOps.push(body.op);
						}
					}
				}
			});
			const app = connect(c, { transport, multiTab: false });
			const win = app.items({ board: 'b1' }).window({ after: 'cursor-0' });
			try {
				await expect.poll(() => win.status()).toBe('live');
				expect(snapshotOps).toEqual(['snapshot']);
				expect(frames.flatMap((f) => (f.t === 'ack' ? f.items : []))).toHaveLength(1);

				await publish({ id: 'r2', score: 2, title: 'cursor-live' });
				await expect.poll(() => win.row('r2')?.title).toBe('cursor-live');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B1: recovers via reset + gen++ re-register when snapshot cut was offered on a separate server instance', async () => {
			const sharedLog = txLog();
			const sse = makeSimpleServer({ log: sharedLog });
			const snap = makeSimpleServer({ log: sharedLog });
			const frames: ClientWireFrame[] = [];
			const transport = httpSseTransport(base, {
				async fetch(input, init) {
					const req = new Request(input, init);
					const path = new URL(req.url).pathname;
					if (path.endsWith('/control') && req.method === 'POST') {
						frames.push(...decodeControlBody(await req.clone().text()));
						return sse.server.fetch(req);
					}
					if (path.endsWith('/stream')) {
						return sse.server.fetch(req);
					}
					return snap.server.fetch(req);
				}
			});
			const app = connect(sse.c, { transport, multiTab: false });
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect
					.poll(() => frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : [])).some((s) => s.gen >= 2))
					.toBe(true);

				await sse.publish({ id: 'r2', score: 2, title: 'recovered-live' });
				await expect.poll(() => win.row('r2')?.title).toBe('recovered-live');
			} finally {
				win.dispose();
				app.$client.dispose();
				sse.server.dispose();
				snap.server.dispose();
			}
		});
	});

	describe('Fix 2, B2 & B3: control batching, compound item splitting, and split subResult responses', () => {
		it('coalesces same-tick control frames in FIFO order and flushes on dispose', async () => {
			const { c, server } = makeSimpleServer();
			const controlPosts: ClientWireFrame[][] = [];
			const app = connect(c, { transport: recordingHttpTransport(server, { controlPosts }), multiTab: false });
			const boot = app.items({ board: 'boot' }).window();
			try {
				await expect.poll(() => boot.status()).toBe('live');
				controlPosts.length = 0;

				const windows = Array.from({ length: 16 }, (_, i) => app.items({ board: `b-${i}` }).window());
				await expect.poll(() => windows.every((w) => w.status() === 'live')).toBe(true);
				expect(controlPosts.length).toBeLessThanOrEqual(3);
				const firstSubBatch = controlPosts.find((batch) => batch.some((f) => f.t === 'sub'));
				expect(firstSubBatch).toBeDefined();
				const orderedBoards = firstSubBatch!
					.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []))
					.map((spec) => readBoardParam(spec.params));
				expect(orderedBoards).toEqual(Array.from({ length: 16 }, (_, i) => `b-${i}`));

				controlPosts.length = 0;
				for (const w of windows) {
					w.dispose();
				}
				await expect.poll(() => controlPosts.length).toBe(1);
				expect(controlPosts[0]!.flatMap((f) => (f.t === 'sub' ? (f.remove ?? []) : []))).toHaveLength(16);

				const wsSent: ClientWireFrame[] = [];
				const wsApp = connect(c, {
					transport: wsTransport('ws://sync.test/ws', {
						createWebSocket: createTestSocket(server, { onClientFrame: (frame) => wsSent.push(frame) })
					}),
					multiTab: false
				});
				const wsBoot = wsApp.items({ board: 'ws-boot' }).window();
				try {
					await expect.poll(() => wsBoot.status()).toBe('live');
					wsSent.length = 0;
					wsBoot.dispose();
					wsApp.$client.dispose();
					expect(wsSent.some((f) => f.t === 'sub' && (f.remove?.length ?? 0) === 1)).toBe(true);
				} finally {
					wsBoot.dispose();
					wsApp.$client.dispose();
				}
			} finally {
				boot.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('never exceeds exact maxFrameBytes including outer [] wrapper against a real server', async () => {
			const board = 'b-'.padEnd(200, '0');
			const emitted: SubFrame = {
				t: 'sub',
				add: [{ subId: 'tab-1.1', gen: 1, feed: 'items', params: { board }, window: {} }]
			};
			const singleBytes = byteLengthUtf8(encodeWireFrame(emitted));
			const mergedTwoBytes = byteLengthUtf8(
				encodeWireFrame({
					t: 'sub',
					add: [emitted.add![0]!, { ...emitted.add![0]!, subId: 'tab-1.2' }]
				})
			);
			const tightLimit = Math.max(singleBytes + 2, mergedTwoBytes + 1);
			const { c, server } = makeSimpleServer({ maxFrameBytes: tightLimit });
			const controlBodies: string[] = [];
			const controlStatuses: number[] = [];
			const app = connect(c, {
				transport: recordingHttpTransport(server, { controlBodies, controlStatuses }),
				tabId: 'tab-1',
				multiTab: false
			});
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const w1 = app.items({ board }).window();
				const w2 = app.items({ board }).window();
				try {
					await expect.poll(() => w1.status() === 'live' && w2.status() === 'live').toBe(true);
					expect(controlStatuses.every((status) => status === 200)).toBe(true);
					expect(controlBodies.length).toBeGreaterThanOrEqual(2);
					for (const body of controlBodies) {
						expect(byteLengthUtf8(body)).toBeLessThanOrEqual(tightLimit);
					}
				} finally {
					w1.dispose();
					w2.dispose();
				}
			} finally {
				app.$client.dispose();
				server.dispose();
			}
		});

		it.each(['httpSse', 'ws'] as const)(
			'B2: splits oversized subResult responses within maxFrameBytes on %s preserving order, denials, and replay release',
			async (kind) => {
				const limit = 1024;
				const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit, denyBoard: 'b-3' });
				const controlStatuses: number[] = [];
				const serverSubResultBytes: number[] = [];
				const transport: SyncTransport =
					kind === 'httpSse'
						? recordingHttpTransport(server, { controlStatuses })
						: wsTransport('ws://sync.test/ws', {
								createWebSocket: createTestSocket(server, {
									onServerFrame(frame, bytes) {
										if (frame.t === 'subResult') {
											serverSubResultBytes.push(bytes);
										}
									}
								})
							});
				const app = connect(c, { transport, multiTab: false });
				try {
					await expect.poll(() => app.$client.isConnected()).toBe(true);
					const wins = Array.from({ length: 8 }, (_, i) => app.items({ board: `b-${i}` }).window());
					try {
						await expect.poll(() => wins[3]!.status()).toBe('revoked');
						expect(wins[3]!.error()?._tag).toBe('Forbidden');
						await expect
							.poll(() => wins.filter((_, i) => i !== 3).every((w) => w.status() === 'live'))
							.toBe(true);

						if (kind === 'httpSse') {
							expect(controlStatuses.every((status) => status === 200)).toBe(true);
						} else {
							expect(serverSubResultBytes.length).toBeGreaterThan(1);
							for (const bytes of serverSubResultBytes) {
								expect(bytes).toBeLessThanOrEqual(limit);
							}
						}

						// Verify replay release worked on the last allowed window too.
						await publish({ id: 'r2', score: 2, title: 'after-split-subresult' }, 'b-7');
						await expect.poll(() => wins[7]!.row('r2')?.title).toBe('after-split-subresult');
					} finally {
						for (const w of wins) {
							w.dispose();
						}
					}
				} finally {
					app.$client.dispose();
					server.dispose();
				}
			}
		);

		it('B3: splits compound welcome manifests (20 cold opens) and reconnect manifests (8 live windows) without HTTP 413', async () => {
			const limit = 1024;
			const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit });
			const controlBodies: string[] = [];
			const controlStatuses: number[] = [];
			let dropNextStream = false;
			let activeStreamController: ReadableStreamDefaultController<Uint8Array> | undefined;
			const transport = recordingHttpTransport(server, {
				controlBodies,
				controlStatuses,
				async onRequest(req) {
					if (new URL(req.url).pathname.endsWith('/stream')) {
						const upstream = await server.fetch(req);
						if (!upstream.body) {
							return upstream;
						}
						const reader = upstream.body.getReader();
						const body = new ReadableStream<Uint8Array>({
							start(controller) {
								activeStreamController = controller;
								const pump = async () => {
									try {
										for (;;) {
											const chunk = await reader.read();
											if (chunk.done || dropNextStream) {
												dropNextStream = false;
												await reader.cancel();
												controller.close();
												return;
											}
											controller.enqueue(chunk.value);
										}
									} catch {
										try {
											controller.close();
										} catch {
											// Already closed.
										}
									}
								};
								void pump();
							},
							cancel() {
								return reader.cancel();
							}
						});
						return new Response(body, { status: upstream.status, headers: upstream.headers });
					}
					return undefined;
				}
			});
			const app = connect(c, { transport, multiTab: false });
			// Open 20 windows BEFORE welcome arrives -> produces one compound welcome manifest.
			const coldWins = Array.from({ length: 20 }, (_, i) =>
				app.items({ board: `cold-window-board-${i}` }).window()
			);
			try {
				await expect.poll(() => coldWins.every((w) => w.status() === 'live'), { timeout: 3000 }).toBe(true);
				expect(controlStatuses.every((status) => status === 200)).toBe(true);
				for (const body of controlBodies) {
					expect(byteLengthUtf8(body)).toBeLessThanOrEqual(limit);
				}

				// Keep 8 live windows and force a disconnect + reconnect.
				for (const w of coldWins.slice(8)) {
					w.dispose();
				}
				const liveWins = coldWins.slice(0, 8);
				await expect.poll(() => server.stats().router.subscriptions).toBe(8);

				controlBodies.length = 0;
				controlStatuses.length = 0;
				dropNextStream = true;
				activeStreamController?.close();

				await expect.poll(() => app.$client.isConnected(), { timeout: 3000 }).toBe(true);
				await expect.poll(() => server.stats().router.subscriptions, { timeout: 3000 }).toBe(8);
				expect(controlStatuses.every((status) => status === 200)).toBe(true);
				for (const body of controlBodies) {
					expect(byteLengthUtf8(body)).toBeLessThanOrEqual(limit);
				}

				await publish({ id: 'r2', score: 2, title: 'post-reconnect-live' }, 'cold-window-board-7');
				await expect.poll(() => liveWins[7]!.row('r2')?.title).toBe('post-reconnect-live');
			} finally {
				for (const w of coldWins) {
					w.dispose();
				}
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B3: rejects an unsplittable oversized item with Protocol error without reconnect loops or harming siblings', async () => {
			const sentChunks: ClientWireFrame[][] = [];
			const { c } = makeSimpleServer();
			const app = connect(c, { transport: capturingTransport(256, sentChunks), multiTab: false });
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const okWin = app.items({ board: 'small' }).window();
				const hugeWin = app.items({ board: 'x'.repeat(400) }).window();
				try {
					await expect.poll(() => hugeWin.error()?._tag).toBe('Protocol');
					expect(app.$client.stats().lastError?._tag).toBe('Protocol');
					expect(app.$client.stats().reconnects).toBe(0);
					await expect
						.poll(() => sentChunks.flat().flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : [])).length)
						.toBe(1);
					expect(
						readBoardParam(
							sentChunks.flat().flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []))[0]!.params
						)
					).toBe('small');
				} finally {
					okWin.dispose();
					hugeWin.dispose();
				}
			} finally {
				app.$client.dispose();
			}
		});
	});

	describe('Fix 3, B5 & B9: Solid outer batching, observer isolation, and atomic source + lens transitions', () => {
		it('runs Solid effects once per multi-row delta across useWindow, useValue, and connectEffect handles', async () => {
			const log = txLog();
			const rows = new Map<string, Row>(
				Array.from({ length: 50 }, (_, i) => [`r${i}`, { id: `r${i}`, score: i, title: `v0-${i}` }])
			);
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id]
			});
			const counter = value('counter', { params: paramsCodec, item: valueCodec });
			const c = contract({ items, counter });
			const server = serve(
				c,
				{
					items: {
						check() {},
						snapshot() {
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()],
								range: {},
								next: 'end'
							};
						}
					},
					counter: {
						check() {},
						snapshot() {
							return { at: log.head(principal.tenantId), item: { count: 1 } };
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const transport = httpSseTransport(base, {
				fetch: (input, init) => server.fetch(new Request(input, init))
			});
			const app = connect(c, { transport, multiTab: false });

			let windowRuns = 0;
			let valueRuns = 0;
			let disposeRoot!: () => void;
			let winView!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
			let valView!: ReturnType<typeof useValue<{ readonly count: number }>>;
			createRoot((dispose) => {
				disposeRoot = dispose;
				winView = useWindow(() => app.items({ board: 'b1' }).window());
				valView = useValue(() => app.counter({ board: 'b1' }).open());
				const rowSignals = Array.from({ length: 50 }, (_, i) => winView.row(`r${i}`));
				createEffect(() => {
					winView.ids();
					for (const sig of rowSignals) {
						sig();
					}
					windowRuns++;
				});
				createEffect(() => {
					valView.value();
					valueRuns++;
				});
			});

			try {
				await expect.poll(() => winView.status()).toBe('live');
				await expect.poll(() => valView.status()).toBe('live');
				windowRuns = 0;
				valueRuns = 0;

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					for (let i = 0; i < 50; i++) {
						const row: Row = { id: `r${i}`, score: 50 - i, title: `v1-${i}` };
						rows.set(row.id, row);
						emit.upsert(row);
					}
				});
				await server.commit('counter', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.set({ count: 99 });
				});

				await expect.poll(() => winView.row('r0')()?.title).toBe('v1-0');
				await expect.poll(() => valView.value()?.count).toBe(99);
				expect(windowRuns).toBe(1);
				expect(valueRuns).toBe(1);

				const effApp = connectEffect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					multiTab: false
				});
				const effWin = effApp.items({ board: 'b1' }).window();
				const unsubIds = effWin.subscribeIds(() => {});
				try {
					await expect.poll(() => effWin.status()).toBe('live');
					const batchCalls: number[] = [];
					setHandleBatch(effWin, (run) => {
						batchCalls.push(1);
						batch(run);
					});
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						for (let i = 0; i < 10; i++) {
							const row: Row = { id: `r${i}`, score: i, title: `v2-${i}` };
							rows.set(row.id, row);
							emit.upsert(row);
						}
					});
					await expect.poll(() => effWin.row('r0')?.title).toBe('v2-0');
					expect(batchCalls).toHaveLength(1);
				} finally {
					unsubIds();
					effWin.dispose();
					effApp.$client.dispose();
				}
			} finally {
				disposeRoot();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B5: isolates throwing Solid effects so snapshot ACKs drain and disposal removes client and server subscriptions', async () => {
			const { c, server, publish } = makeSimpleServer();
			const frames: ClientWireFrame[] = [];
			const app = connect(c, {
				transport: recordingHttpTransport(server, { frames }),
				multiTab: false
			});

			let throwOnSnapshot = true;
			let throwOnDispose = false;
			let disposeRoot!: () => void;
			const rawWin = app.items({ board: 'b1' }).window();
			let winView!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
			createRoot((dispose) => {
				disposeRoot = dispose;
				winView = useWindow(() => rawWin);
				createEffect(() => {
					const status = winView.status();
					winView.row('r1')();
					if (throwOnSnapshot && status === 'live') {
						throwOnSnapshot = false;
						throw new Error('snapshot render failure');
					}
					if (throwOnDispose && status === 'idle') {
						throw new Error('dispose render failure');
					}
				});
			});

			try {
				await expect.poll(() => winView.status()).toBe('live');
				// ACK must still be drained despite the Solid effect throwing during batch flush.
				await expect.poll(() => frames.flatMap((f) => (f.t === 'ack' ? f.items : [])).length).toBe(1);
				expect(app.$client.stats().lastError?.message).toContain('snapshot render failure');

				await publish({ id: 'r2', score: 2, title: 'after-throw' });
				await expect.poll(() => winView.row('r2')()?.title).toBe('after-throw');

				// Throwing while the Solid effect is still mounted during window disposal must still remove client & server subs.
				throwOnDispose = true;
				rawWin.dispose();
				await expect.poll(() => server.stats().router.subscriptions).toBe(0);
				expect(app.$client.stats().windows).toBe(0);
				expect(app.$client.stats().lastError?.message).toContain('dispose render failure');
			} finally {
				disposeRoot();
				rawWin.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B9: batches source collection and optimistic pick-lens notifications atomically on apply and rollback', async () => {
			const log = txLog();
			const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'old' }]]);
			const inputCodec = defineCodec<{ readonly id: string; readonly title: string }>({
				decode: (input) => input,
				encode: (value) => value
			});
			const outCodec = defineCodec<boolean>({ decode: (input) => input, encode: (value) => value });
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id],
				actions: (action) => ({
					rename: action({
						input: inputCodec,
						output: outCodec,
						keys: (_, input) => [input.id],
						apply(tx, input) {
							tx.patch(input.id, { title: input.title });
						}
					})
				})
			});
			const summary = lens('summary', {
				from: items,
				params: paramsCodec,
				pick: ['id', 'title'],
				globallyUniqueKeys: true
			});
			const c = contract({ items, summary });
			const gate = deferred();
			const server = serve(
				c,
				{
					items: {
						check() {},
						snapshot() {
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()],
								range: {},
								next: 'end'
							};
						},
						actions: {
							rename: {
								async check() {
									await gate.promise;
									throw syncError('Forbidden', 'rejected rename');
								},
								commit() {
									return true;
								}
							}
						}
					},
					summary: {
						check() {},
						scopes: () => [makeSourceScope(principal.tenantId, 'items', { board: 'b1' })],
						snapshot() {
							const sourceScope = makeSourceScope(principal.tenantId, 'items', { board: 'b1' });
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()].map(({ id, title }) => ({
									key: id,
									rev: 0,
									sourceScope,
									row: { id, title }
								})),
								range: {},
								next: 'end'
							};
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: false
			});

			const pairs: string[] = [];
			let disposeRoot!: () => void;
			let sourceView!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
			let lensView!: SolidLensWindow<Pick<Row, 'id' | 'title'>>;
			createRoot((dispose) => {
				disposeRoot = dispose;
				sourceView = useWindow(() => app.items({ board: 'b1' }).window());
				lensView = useWindow(() => app.summary({ board: 'b1' }).window());
				const sourceRow = sourceView.row('r1');
				const lensRow = lensView.row('r1');
				createEffect(() => {
					const s = sourceRow()?.title;
					const l = lensRow()?.title;
					if (s !== undefined && l !== undefined) {
						pairs.push(`${s}/${l}`);
					}
				});
			});

			try {
				await expect.poll(() => sourceView.status() === 'live' && lensView.status() === 'live').toBe(true);
				pairs.length = 0;

				const pending = app.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'new' });
				await expect.poll(() => sourceView.row('r1')()?.title).toBe('new');
				gate.resolve();
				await expect(pending).rejects.toMatchObject({ _tag: 'Forbidden' });
				await expect.poll(() => sourceView.row('r1')()?.title).toBe('old');

				expect(pairs).toEqual(['new/new', 'old/old']);
			} finally {
				gate.resolve();
				disposeRoot();
				app.$client.dispose();
				server.dispose();
			}
		});
	});

	describe('Fix 4: parallel Effect applySub', () => {
		it('runs up to 16 checks concurrently, preserves order, isolates denials, and keeps single-sub in caller fiber', async () => {
			class ReqTag extends Context.Service<ReqTag, { readonly caller: number; readonly token: string }>()(
				'ReqTag'
			) {}
			const log = txLog();
			const feed = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id]
			});
			const c = contract({ items: feed });
			let active = 0;
			let maxActive = 0;
			const singleFibers: { fiber: number; caller: number }[] = [];
			const tokens: string[] = [];

			const server = Effect.runSync(
				serveEffect(
					c,
					{
						items: {
							check({ params }) {
								return Effect.gen(function* () {
									const ctx = yield* ReqTag;
									tokens.push(ctx.token);
									if (params.board === 'single') {
										singleFibers.push({ fiber: yield* Effect.fiberId, caller: ctx.caller });
										return;
									}
									active++;
									maxActive = Math.max(maxActive, active);
									return yield* Effect.sleep('25 millis').pipe(
										Effect.andThen(
											params.board === 'p-7'
												? Effect.fail(syncError('Forbidden', 'denied board 7'))
												: Effect.void
										),
										Effect.ensuring(
											Effect.sync(() => {
												active--;
											})
										)
									);
								});
							},
							snapshot() {
								return Effect.succeed({ at: 0, items: [], range: {}, next: 'end' });
							}
						}
					} satisfies ServerImplEffect<typeof c.feeds, ReqTag>,
					{ log, authenticate: () => Effect.succeed(principal) }
				).pipe(Effect.provideService(ReqTag, { caller: 0, token: 'startup' }))
			);

			const runReq = (req: Request, token: string) =>
				Effect.runPromise(
					Effect.flatMap(Effect.fiberId, (caller) =>
						Effect.provideService(server.handleRequestEffect(req), ReqTag, { caller, token })
					)
				);

			try {
				const sseRes = await runReq(
					new Request(
						`${base}/stream?v=${PROTOCOL_VERSION}&clientId=c1&contractVersion=${encodeURIComponent(c.version)}&term=1`
					),
					'tok-sse'
				);
				expect(sseRes.status).toBe(200);
				const sse = createSseReader(sseRes.body!);
				const first = await sse.next();
				expect(first.t).toBe('welcome');
				const welcome = first as WelcomeFrame;
				const controlUrl = `${base}/control?sessionId=${encodeURIComponent(welcome.sessionId)}&term=${welcome.term}`;

				const singleRes = await runReq(
					new Request(controlUrl, {
						method: 'POST',
						headers: { 'content-type': 'application/json' },
						body: JSON.stringify([
							{
								t: 'sub',
								add: [{ subId: 's-single', gen: 1, feed: 'items', params: { board: 'single' } }]
							} satisfies SubFrame
						])
					}),
					'tok-single'
				);
				expect(singleRes.status).toBe(200);
				expect((await sse.next()).t).toBe('subResult');
				expect(singleFibers).toHaveLength(1);
				expect(singleFibers[0]!.fiber).toBe(singleFibers[0]!.caller);

				const add = Array.from({ length: 24 }, (_, i) => ({
					subId: `s-${i}`,
					gen: 1,
					feed: 'items',
					params: { board: `p-${i}` }
				}));
				const batchRes = await runReq(
					new Request(controlUrl, {
						method: 'POST',
						headers: { 'content-type': 'application/json' },
						body: JSON.stringify([{ t: 'sub', add } satisfies SubFrame])
					}),
					'tok-batch'
				);
				expect(batchRes.status).toBe(200);
				const next = await sse.next();
				expect(next.t).toBe('subResult');
				const { results } = next as SubResultFrame;
				expect(maxActive).toBe(16);
				expect(results.map((r) => r.subId)).toEqual(add.map((s) => s.subId));
				expect(results[7]?.status).toBe('denied');
				expect(results[7]?.error?._tag).toBe('Forbidden');
				expect(results.filter((r, i) => i !== 7 && r.status === 'snapshot_required')).toHaveLength(23);
				expect(tokens.filter((t) => t === 'tok-batch')).toHaveLength(24);
				await sse.cancel();
			} finally {
				await Effect.runPromise(server.dispose());
			}
		});
	});

	describe('Fix 5: cached sortKey in ReplicaStore + synchronous Effect codec fast path', () => {
		it('avoids O(N*M) sort recomputation while re-sorting updated rows accurately', () => {
			let sortCalls = 0;
			const replica = new ReplicaStore();
			const config = {
				sort: (row: JsonValue) => {
					sortCalls++;
					if (!isJsonObject(row) || typeof row.score !== 'number' || typeof row.id !== 'string') {
						return [0, ''];
					}
					return [row.score, row.id];
				}
			};
			replica.openWindow({
				subId: 'w1',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			const initial = Array.from({ length: 500 }, (_, i) => ({
				key: `r${i}`,
				rev: 1,
				row: { id: `r${i}`, score: i * 10, title: `t-${i}` }
			}));
			replica.applySnapshot('w1', 1, { epoch: 'e1', at: 1, items: initial, range: {}, next: 'end' }, config);
			expect(sortCalls).toBe(0);

			for (let u = 0; u < 200; u++) {
				const id = `r${u}`;
				replica.applyDelta('w1', 1, {
					epoch: 'e1',
					fromExclusive: u + 1,
					throughInclusive: u + 2,
					ops: [{ op: 'upsert', key: id, rev: u + 2, row: { id, score: 10_000 - u, title: `u-${u}` } }]
				});
			}
			expect(sortCalls).toBeLessThanOrEqual(750);
			const ids = replica.readWindowIds('w1');
			expect(ids[0]).toBe('r200');
			expect(ids[ids.length - 1]).toBe('r0');
		});

		it('uses sync fast path for Effect schemas and falls back cleanly (single execution) for async schemas', async () => {
			const SyncSchema = Schema.Struct({ id: Schema.String, count: Schema.Number });
			const syncCompiled = effectClientCodecAdapter.compile(SyncSchema);
			const decoded = syncCompiled.decode({ id: 'a', count: 42 });
			expect(decoded).toEqual({ id: 'a', count: 42 });
			expect(decoded instanceof Promise).toBe(false);
			const encoded = syncCompiled.encode({ id: 'a', count: 42 });
			expect(encoded).toEqual({ id: 'a', count: 42 });
			expect(encoded instanceof Promise).toBe(false);
			expect(() => syncCompiled.decode({ id: 'a', count: 'bad' })).toThrowError();

			let decodeRuns = 0;
			const AsyncSchema = Schema.String.pipe(
				Schema.decodeTo(
					Schema.String,
					SchemaTransformation.transformEffect({
						decode: (s) =>
							Effect.sync(() => {
								decodeRuns++;
							}).pipe(
								Effect.andThen(Effect.sleep('5 millis')),
								Effect.andThen(
									s === 'invalid'
										? Effect.fail(new SchemaIssue.InvalidValue(undefined, { message: 'bad async' }))
										: Effect.succeed(`${s}:decoded`)
								)
							),
						encode: (s) =>
							Effect.sleep('5 millis').pipe(Effect.as(s.endsWith(':decoded') ? s.slice(0, -8) : s))
					})
				)
			);
			const asyncCompiled = effectClientCodecAdapter.compile(AsyncSchema);
			const first = asyncCompiled.decode('hello');
			expect(first instanceof Promise).toBe(true);
			expect(await first).toBe('hello:decoded');
			expect(decodeRuns).toBe(1);

			expect(await asyncCompiled.decode('world')).toBe('world:decoded');
			expect(decodeRuns).toBe(2);
			expect(await asyncCompiled.encode('world:decoded')).toBe('world');
			await expect(asyncCompiled.decode('invalid')).rejects.toMatchObject({ _tag: 'Validation' });
		});
	});

	describe('Fix 6 & B10: tombstone pruning correctness and non-quadratic scaling', () => {
		it('prunes tombstones safely on deltas and snapshots while protecting lagging siblings and rejecting stale caches', () => {
			const replica = new ReplicaStore();
			replica.openWindow({
				subId: 'w1',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.applySnapshot('w1', 1, { epoch: 'e1', at: 1, items: [], range: {}, next: 'end' });

			let seq = 1;
			for (let i = 0; i < 200; i++) {
				const k = `k${i}`;
				replica.applyDelta('w1', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'upsert', key: k, rev: seq, row: { id: k } }]
				});
				replica.applyDelta('w1', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'remove', key: k, rev: seq }]
				});
			}
			const scope = replica.replicas.get('scope-1')!;
			expect(scope.tombstones.size).toBe(0);
			expect(scope.prunedThrough).toBe(seq);

			replica.openWindow({
				subId: 'w2',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.applySnapshot('w2', 1, { epoch: 'e1', at: seq, items: [], range: {}, next: 'end' });
			replica.applyDelta('w1', 1, {
				epoch: 'e1',
				fromExclusive: seq,
				throughInclusive: ++seq,
				ops: [{ op: 'upsert', key: 'lag-key', rev: seq, row: { id: 'lag-key' } }]
			});
			replica.applyDelta('w1', 1, {
				epoch: 'e1',
				fromExclusive: seq,
				throughInclusive: ++seq,
				ops: [{ op: 'remove', key: 'lag-key', rev: seq }]
			});
			expect(scope.tombstones.has('lag-key')).toBe(true);
			expect(scope.prunedThrough).toBe(seq - 2);

			replica.applySnapshot('w2', 1, { epoch: 'e1', at: seq, items: [], range: {}, next: 'end' });
			expect(scope.tombstones.has('lag-key')).toBe(false);
			expect(scope.prunedThrough).toBe(seq);

			replica.openWindow({
				subId: 'w3',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			expect(
				replica.hydrate('w3', 1, { epoch: 'e1', at: seq - 5, items: [], range: {}, next: 'end' })
			).toBeUndefined();
		});

		it('B10: avoids quadratic tombstone scans while a repairing sibling holds the watermark constant', () => {
			const replica = new ReplicaStore();
			replica.openWindow({
				subId: 'live',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.openWindow({
				subId: 'lagging',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.applySnapshot('live', 1, { epoch: 'e1', at: 0, items: [], range: {}, next: 'end' });
			replica.applySnapshot('lagging', 1, { epoch: 'e1', at: 0, items: [], range: {}, next: 'end' });

			const count = 4000;
			let seq = 0;
			const createOps = Array.from({ length: count }, (_, i) => ({
				op: 'upsert' as const,
				key: `t-${i}`,
				rev: ++seq,
				row: { id: `t-${i}` }
			}));
			const removeOps = Array.from({ length: count }, (_, i) => ({
				op: 'remove' as const,
				key: `t-${i}`,
				rev: ++seq
			}));
			replica.applyDelta('live', 1, {
				epoch: 'e1',
				fromExclusive: 0,
				throughInclusive: seq,
				ops: [...createOps, ...removeOps]
			});
			const scope = replica.replicas.get('scope-1')!;
			expect(scope.tombstones.size).toBe(count);

			const t0 = performance.now();
			for (let i = 0; i < count; i++) {
				replica.applyDelta('live', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'upsert', key: 'hot', rev: seq, row: { id: 'hot', n: i } }]
				});
			}
			const elapsed = performance.now() - t0;
			expect(scope.tombstones.size).toBe(count);
			expect(elapsed).toBeLessThan(200);

			// Once the lagging sibling advances, all tombstones prune cleanly.
			replica.applySnapshot('lagging', 1, { epoch: 'e1', at: seq, items: [], range: {}, next: 'end' });
			expect(scope.tombstones.size).toBe(0);
			expect(scope.prunedThrough).toBe(count * 2);
		});
	});

	describe('Fix 7, B6, B7 & B8: cache scheduling, teardown capture, revocation invalidation, and follower-only persistence', () => {
		it('writes snapshots immediately, debounces live deltas, flushes on visibilitychange/pagehide/dispose, and avoids duplicate multi-tab writes', async () => {
			const { c, log, server, publish } = makeSimpleServer();

			// Part A: single-tab debounce, visibilitychange flush, and dispose flush
			const c1 = countingCache();
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: c1.cache,
				cacheSaveDebounceMs: 120,
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => c1.writes()).toBe(1);

				for (let i = 0; i < 20; i++) {
					await publish({ id: 'r1', score: i, title: `d-${i}` });
				}
				await expect.poll(() => win.row('r1')?.title).toBe('d-19');
				expect(c1.writes()).toBe(1);
				await expect.poll(() => c1.writes(), { timeout: 1000 }).toBe(2);
				expect(c1.lastAt()).toBe(log.head(principal.tenantId));

				const visTarget = new EventTarget();
				let visState: DocumentVisibilityState = 'visible';
				{
					using _doc = stubGlobal('document', {
						get visibilityState() {
							return visState;
						},
						hasFocus: () => true,
						addEventListener: visTarget.addEventListener.bind(visTarget),
						removeEventListener: visTarget.removeEventListener.bind(visTarget)
					});
					const cVis = countingCache();
					const visApp = connect(c, {
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: cVis.cache,
						cacheSaveDebounceMs: 5000,
						multiTab: false
					});
					const visWin = visApp.items({ board: 'b1' }).window();
					try {
						await expect.poll(() => visWin.status()).toBe('live');
						await expect.poll(() => cVis.writes()).toBe(1);
						await publish({ id: 'r1', score: 98, title: 'before-hide' });
						await expect.poll(() => visWin.row('r1')?.title).toBe('before-hide');
						expect(cVis.writes()).toBe(1);
						visState = 'hidden';
						visTarget.dispatchEvent(new Event('visibilitychange'));
						await expect.poll(() => cVis.writes()).toBe(2);
						expect(cVis.lastAt()).toBe(log.head(principal.tenantId));
					} finally {
						visWin.dispose();
						visApp.$client.dispose();
					}
				}

				await publish({ id: 'r1', score: 99, title: 'on-dispose' });
				await expect.poll(() => win.row('r1')?.title).toBe('on-dispose');
				expect(c1.writes()).toBe(2);
				app.$client.dispose();
				await expect.poll(() => c1.writes()).toBe(3);
				expect(c1.lastAt()).toBe(log.head(principal.tenantId));
			} finally {
				win.dispose();
				app.$client.dispose();
			}

			// Part B: multiTab pagehide flush + follower promotion without duplicate shared-key writes
			const winTarget = new EventTarget();
			const bus = createMemoryMultiTabBus();
			const leaderCache = countingCache();
			const followerCache = countingCache();
			let leader!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', winTarget.addEventListener.bind(winTarget));
				using _rem = stubGlobal('removeEventListener', winTarget.removeEventListener.bind(winTarget));
				leader = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: leaderCache.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
			}
			const follower = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: followerCache.cache,
				cacheSaveDebounceMs: 30,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'b1' }).window();
			const fw = follower.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
				await expect.poll(() => leaderCache.writes()).toBe(1);
				expect(leader.$client.role()).toBe('leader');
				expect(follower.$client.role()).toBe('follower');

				await publish({ id: 'r1', score: 100, title: 'before-pagehide' });
				await expect.poll(() => fw.row('r1')?.title).toBe('before-pagehide');
				expect(leaderCache.writes()).toBe(1);
				expect(followerCache.writes()).toBe(0);

				winTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				await expect.poll(() => leaderCache.writes()).toBe(2);
				expect(leaderCache.lastAt()).toBe(log.head(principal.tenantId));

				await expect.poll(() => follower.$client.role()).toBe('leader');
				await expect.poll(() => followerCache.writes()).toBeGreaterThanOrEqual(1);
				expect(followerCache.lastAt()).toBe(log.head(principal.tenantId));
			} finally {
				lw.dispose();
				fw.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		});

		it('coalesces a natural live delta onto a captured queued save behind a blocked write (no forced refresh)', async () => {
			const winTarget = new EventTarget();
			const { c, server, publish } = makeSimpleServer();
			const firstWrite = deferred();
			const counted = countingCache(memoryCacheAdapter(), {
				async beforeSave(_key, _record, callIndex) {
					if (callIndex === 1) {
						await firstWrite.promise;
					}
				}
			});
			let app!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', winTarget.addEventListener.bind(winTarget));
				using _rem = stubGlobal('removeEventListener', winTarget.removeEventListener.bind(winTarget));
				app = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: false
				});
			}
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => counted.attemptedCheckpoints()).toEqual([0]);

				await publish({ id: 'r1', score: 2, title: 'v2' });
				await expect.poll(() => win.row('r1')?.title).toBe('v2');
				// Capture queued save v2 behind blocked Write #1.
				winTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));

				// Natural live delta v3 arrives while Write #1 is still blocked -> must supersede captured v2!
				await publish({ id: 'r1', score: 3, title: 'v3' });
				await expect.poll(() => win.row('r1')?.title).toBe('v3');

				firstWrite.resolve();
				await expect.poll(() => counted.lastTitle()).toBe('v3');
				expect(counted.checkpoints()).toEqual([0, 2]);
			} finally {
				firstWrite.resolve();
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B6: persists debounced and queued checkpoints on window disposal alone, window+client disposal, and behind blocked writes', async () => {
			// Case 1: win.dispose() alone and win.dispose() + client.dispose()
			for (const disposeClient of [false, true]) {
				const { c, server, publish } = makeSimpleServer();
				const counted = countingCache();
				const app = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: false
				});
				const win = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => win.status()).toBe('live');
					await expect.poll(() => counted.checkpoints()).toEqual([0]);
					await publish({ id: 'r1', score: 2, title: 'delta-1' });
					await expect.poll(() => win.row('r1')?.title).toBe('delta-1');
					win.dispose();
					if (disposeClient) {
						app.$client.dispose();
					}
					await expect.poll(() => counted.checkpoints()).toEqual([0, 1]);
				} finally {
					win.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}

			// Case 2: blocked Write #1 with already-queued lazy save + win.dispose()
			const { c, server, publish } = makeSimpleServer();
			const firstWrite = deferred();
			const counted = countingCache(memoryCacheAdapter(), {
				async beforeSave(_key, _record, callIndex) {
					if (callIndex === 1) {
						await firstWrite.promise;
					}
				}
			});
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 15,
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => counted.attemptedCheckpoints()).toEqual([0]);
				await publish({ id: 'r1', score: 2, title: 'queued-before-dispose' });
				await expect.poll(() => win.row('r1')?.title).toBe('queued-before-dispose');
				// Wait for the 15ms debounce timer to convert scheduled -> queued (lazy) behind Write #1.
				await new Promise((resolve) => setTimeout(resolve, 40));
				win.dispose();
				firstWrite.resolve();
				await expect.poll(() => counted.checkpoints()).toEqual([0, 1]);
			} finally {
				firstWrite.resolve();
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B7: invalidates captured queued saves on scope revocation so revoked checkpoints never reach saveAtomic', async () => {
			const { c, server, publish } = makeSimpleServer();
			const firstWrite = deferred();
			const counted = countingCache(memoryCacheAdapter(), {
				async beforeSave(_key, _record, callIndex) {
					if (callIndex === 1) {
						await firstWrite.promise;
					}
				}
			});
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 5000,
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => counted.attemptedCheckpoints()).toEqual([0]);
				const winKey = counted.attemptedKeys()[0]!;
				await publish({ id: 'r1', score: 2, title: 'secret-delta' });
				await expect.poll(() => win.row('r1')?.title).toBe('secret-delta');

				// Capture checkpoint 1 while Write #1 holds winKey's queue, then revoke the scope before Write #1 finishes.
				const sibling = app.items({ board: 'b1' }).window({ limit: 5 });
				try {
					await expect.poll(() => sibling.status()).toBe('live');
					win.dispose();
					server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'b1' }));
					await expect.poll(() => sibling.status()).toBe('revoked');

					firstWrite.resolve();
					// Wait for eviction fence to finish after Write #1 completes.
					await new Promise((resolve) => setTimeout(resolve, 40));
					expect(counted.attemptedCheckpoints(winKey)).toEqual([0]);
				} finally {
					sibling.dispose();
				}
			} finally {
				firstWrite.resolve();
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B8: persists follower-only windows in a shared multi-tab cache without duplicating leader or peer-follower keys', async () => {
			const { c, server, publish } = makeSimpleServer();
			const sharedStore = memoryCacheAdapter();
			const leaderCount = countingCache(sharedStore);
			const f1Count = countingCache(sharedStore);
			const f2Count = countingCache(sharedStore);
			const bus = createMemoryMultiTabBus();

			const makeTab = (id: string, cache: CacheAdapter) =>
				connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache,
					cacheSaveDebounceMs: 25,
					multiTab: { port: bus.createTabPort(id), locks: bus.locks }
				});

			const leader = makeTab('leader', leaderCount.cache);
			const f1 = makeTab('f1', f1Count.cache);
			const f2 = makeTab('f2', f2Count.cache);
			const lwA = leader.items({ board: 'A' }).window();
			const f1A = f1.items({ board: 'A' }).window();
			const f1B = f1.items({ board: 'B' }).window();
			const f2B = f2.items({ board: 'B' }).window();
			try {
				await expect
					.poll(
						() =>
							lwA.status() === 'live' &&
							f1A.status() === 'live' &&
							f1B.status() === 'live' &&
							f2B.status() === 'live'
					)
					.toBe(true);
				expect(leader.$client.role()).toBe('leader');
				expect(f1.$client.role()).toBe('follower');
				expect(f2.$client.role()).toBe('follower');

				await publish({ id: 'r1', score: 2, title: 'board-a-live' }, 'A');
				await publish({ id: 'r1', score: 3, title: 'board-b-live' }, 'B');
				await expect.poll(() => f1A.row('r1')?.title).toBe('board-a-live');
				await expect.poll(() => f1B.row('r1')?.title).toBe('board-b-live');
				await expect.poll(() => f2B.row('r1')?.title).toBe('board-b-live');

				const hasBoard = (key: string, board: string) => {
					const parsed: unknown = JSON.parse(key);
					return (
						Array.isArray(parsed) &&
						typeof parsed[1] === 'string' &&
						parsed[1].includes(`"board":"${board}"`)
					);
				};
				const countB = (counter: ReturnType<typeof countingCache>) =>
					counter.keys().filter((key) => hasBoard(key, 'B')).length;
				// While both f1 and f2 are open on board B, wait for debounced writes and confirm strictly ONE follower writes.
				await expect.poll(() => leaderCount.writes()).toBeGreaterThanOrEqual(2);
				await expect.poll(() => countB(f1Count) + countB(f2Count)).toBeGreaterThanOrEqual(2);
				expect(f1Count.keys().some((key) => hasBoard(key, 'A'))).toBe(false);
				expect(countB(f1Count) > 0 !== countB(f2Count) > 0).toBe(true);

				// Close the current owner of board B -> the remaining follower takes over ownership for subsequent deltas.
				const f1OwnedB = countB(f1Count) > 0;
				if (f1OwnedB) {
					f1A.dispose();
					f1B.dispose();
					f1.$client.dispose();
				} else {
					f2B.dispose();
					f2.$client.dispose();
				}
				await publish({ id: 'r1', score: 4, title: 'board-b-handoff' }, 'B');
				await expect.poll(() => (f1OwnedB ? f2B : f1B).row('r1')?.title).toBe('board-b-handoff');

				f1A.dispose();
				f1B.dispose();
				f2B.dispose();
				f1.$client.dispose();
				f2.$client.dispose();
				lwA.dispose();
				leader.$client.dispose();

				const keyA = leaderCount.keys().find((key) => hasBoard(key, 'A'))!;
				const keyB = [...f1Count.keys(), ...f2Count.keys()].find((key) => hasBoard(key, 'B'))!;
				await expect
					.poll(async () => readRowTitle((await sharedStore.load(keyA))?.rows['r1']?.row))
					.toBe('board-a-live');
				await expect
					.poll(async () => readRowTitle((await sharedStore.load(keyB))?.rows['r1']?.row))
					.toBe('board-b-handoff');
			} finally {
				lwA.dispose();
				f1A.dispose();
				f1B.dispose();
				f2B.dispose();
				leader.$client.dispose();
				f1.$client.dispose();
				f2.$client.dispose();
				server.dispose();
			}
		});
	});

	describe('Fix 8 & B4: WebSocket 32-read cap, non-HOL reads, legacy URL compatibility, and 0-RTT upgradeHello', () => {
		it('allows 32 concurrent WS reads, rejects 33rd with RateLimited, and never HOL-blocks reads behind a gated slow sub', async () => {
			const log = txLog();
			const feed = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id]
			});
			const c = contract({ items: feed });
			const snapGate = deferred();
			const slowSubEntered = deferred();
			const slowSubGate = deferred();
			let entered = 0;
			const server = serve(
				c,
				{
					items: {
						async check({ params }) {
							if (params.board === 'slow-sub') {
								slowSubEntered.resolve();
								await slowSubGate.promise;
							}
						},
						async snapshot() {
							entered++;
							await snapGate.promise;
							return { at: 0, items: [], range: {}, next: 'end' };
						}
					}
				},
				{ log, authenticate: () => principal }
			);

			const sent: ServerWireFrame[] = [];
			const session = server.attachWebSocket(
				{
					send(raw) {
						sent.push(decodeServer(raw));
					},
					close() {}
				},
				principal
			);
			try {
				await session.onMessage(
					encodeWireFrame({
						t: 'hello',
						v: PROTOCOL_VERSION,
						contractVersion: c.version,
						clientId: 'ws-cap',
						term: 1
					})
				);

				const reads = Array.from({ length: 33 }, (_, i) =>
					session.onMessage(
						encodeWireFrame({
							t: 'req',
							op: 'snapshot',
							reqId: `req-${i}`,
							feed: 'items',
							params: { board: `b-${i}` },
							limit: 10
						})
					)
				);
				await expect.poll(() => entered).toBe(32);
				await expect
					.poll(() => sent.some((f) => f.t === 'res' && !f.ok && f.error._tag === 'RateLimited'))
					.toBe(true);
				snapGate.resolve();
				await Promise.all(reads);
				expect(sent.filter((f) => f.t === 'res' && f.ok)).toHaveLength(32);

				// Non-HOL: start gated slow sub, send snapshot req -> snapshot completes while slow sub is still blocked.
				const order: string[] = [];
				const subP = session
					.onMessage(
						encodeWireFrame({
							t: 'sub',
							add: [{ subId: 'slow', gen: 1, feed: 'items', params: { board: 'slow-sub' } }]
						})
					)
					.then(() => order.push('sub'));
				await slowSubEntered.promise;
				const snapP = session
					.onMessage(
						encodeWireFrame({
							t: 'req',
							op: 'snapshot',
							reqId: 'fast-snap',
							feed: 'items',
							params: { board: 'fast' },
							limit: 10
						})
					)
					.then(() => order.push('snap'));
				await snapP;
				expect(order).toEqual(['snap']);
				slowSubGate.resolve();
				await subP;
				expect(order).toEqual(['snap', 'sub']);
			} finally {
				snapGate.resolve();
				slowSubGate.resolve();
				session.onClose();
				server.dispose();
			}
		});

		it('B4: preserves legacy WebSocket URLs by default and with upgradeHello: false, even with multiTab + principalKey', async () => {
			const { c, server, publish } = makeSimpleServer();
			for (const upgradeHello of [undefined, false] as const) {
				const bus = createMemoryMultiTabBus();
				let capturedUrl = '';
				const sentFrames: ClientWireFrame[] = [];
				const inputUrl = 'ws://sync.test/ws?sig=a+b%2Fc&token=abc';
				const app = connect(c, {
					principalKey: 'secret-principal-key',
					multiTab: { port: bus.createTabPort('t1'), locks: bus.locks },
					transport: wsTransport(inputUrl, {
						...(upgradeHello !== undefined ? { upgradeHello } : {}),
						createWebSocket: createTestSocket(server, {
							useUpgradeHello: true,
							onUrl: (url) => {
								capturedUrl = url;
							},
							onClientFrame: (frame) => sentFrames.push(frame)
						})
					})
				});
				const win = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => win.status()).toBe('live');
					expect(capturedUrl).toBe(inputUrl);
					expect(capturedUrl).not.toContain('secret-principal-key');
					expect(sentFrames.filter((f) => f.t === 'hello')).toHaveLength(1);
					await publish({ id: 'r2', score: 2, title: 'legacy-ws-live' });
					await expect.poll(() => win.row('r2')?.title).toBe('legacy-ws-live');
				} finally {
					win.dispose();
					app.$client.dispose();
				}
			}
			server.dispose();
		});

		it('B4: upgradeHello: true preserves relative/protocol-relative URLs, raw query bytes, fragments, and conflicting params', async () => {
			const { c, server } = makeSimpleServer();
			try {
				const cases = [
					{ input: '//sync.example.test/api/ws', prefix: '//sync.example.test/api/ws?', upgraded: true },
					{ input: './ws?auth=x', prefix: './ws?auth=x&', upgraded: true },
					{ input: '../ws#frag', prefix: '../ws?', suffix: '#frag', upgraded: true },
					{
						input: 'ws://sync.test/ws?sig=a+b%2Fc',
						prefix: 'ws://sync.test/ws?sig=a+b%2Fc&',
						upgraded: true
					},
					{
						input: 'ws://sync.test/ws?v=99&token=1',
						exact: 'ws://sync.test/ws?v=99&token=1',
						upgraded: false
					}
				] as const;

				for (const item of cases) {
					let capturedUrl = '';
					const frames: ClientWireFrame[] = [];
					const app = connect(c, {
						multiTab: false,
						transport: wsTransport(item.input, {
							upgradeHello: true,
							createWebSocket: createTestSocket(server, {
								useUpgradeHello: true,
								onUrl: (url) => {
									capturedUrl = url;
								},
								onClientFrame: (frame) => frames.push(frame)
							})
						})
					});
					const win = app.items({ board: 'b1' }).window();
					try {
						await expect.poll(() => win.status()).toBe('live');
						if ('exact' in item) {
							expect(capturedUrl).toBe(item.exact);
						} else {
							expect(capturedUrl.startsWith(item.prefix)).toBe(true);
							if ('suffix' in item) {
								expect(capturedUrl.endsWith(item.suffix)).toBe(true);
							}
						}
						expect(frames.filter((f) => f.t === 'hello')).toHaveLength(item.upgraded ? 0 : 1);
						if (item.upgraded) {
							expect(readUpgradeHello(capturedUrl)).toBeDefined();
						}
					} finally {
						win.dispose();
						app.$client.dispose();
					}
				}

				// Echo absorption, duplicate-hello rejection, and echo racing with sync cancel
				const upgradeHello = readUpgradeHello(
					`/ws?v=${PROTOCOL_VERSION}&clientId=dup&contractVersion=${encodeURIComponent(c.version)}&term=1`
				)!;
				const dupSent: ServerWireFrame[] = [];
				const dupSession = server.attachWebSocket(
					{
						send(raw) {
							dupSent.push(decodeServer(raw));
						},
						close() {}
					},
					principal,
					{ hello: upgradeHello }
				);
				try {
					expect(dupSent.some((f) => f.t === 'welcome')).toBe(true);
					await dupSession.onMessage(encodeWireFrame(upgradeHello));
					await expect(dupSession.onMessage(encodeWireFrame(upgradeHello))).rejects.toMatchObject({
						_tag: 'Protocol'
					});
				} finally {
					dupSession.onClose();
				}

				const raceHello = readUpgradeHello(
					`/ws?v=${PROTOCOL_VERSION}&clientId=race&contractVersion=${encodeURIComponent(c.version)}&term=1`
				)!;
				const raceSession = server.attachWebSocket({ send() {}, close() {} }, principal, { hello: raceHello });
				try {
					const pHello = raceSession.onMessage(encodeWireFrame(raceHello));
					const pCancel = raceSession.onMessage(
						encodeWireFrame({ t: 'req', op: 'cancel', reqId: 'c1', targetReqId: 'missing' })
					);
					await expect(Promise.all([pHello, pCancel])).resolves.toBeDefined();
				} finally {
					raceSession.onClose();
				}
			} finally {
				server.dispose();
			}
		});
	});
});
