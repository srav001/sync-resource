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
import type { CacheAdapter, CachedWindowRecord, SyncTransport } from '../../src/client/core.ts';
import { connectEffect, effectClientCodecAdapter } from '../../src/client/effect.ts';
import { useValue, useWindow } from '../../src/client/solid.ts';
import { collection, contract, defineCodec, value } from '../../src/contract/index.ts';
import { ReplicaStore } from '../../src/core/replica.ts';
import { serveEffect } from '../../src/server/effect.ts';
import type { ServerImplEffect } from '../../src/server/effect.ts';
import { makeScopeKey, readUpgradeHello, serve, txLog } from '../../src/server/index.ts';
import type { PrincipalContext, SyncServer, WebSocketSession } from '../../src/server/index.ts';
import { decodeClientFrame, encodeWireFrame, PROTOCOL_VERSION, syncError } from '../../src/shared/index.ts';
import type { ClientWireFrame, JsonObject, JsonValue, ServerWireFrame, SubFrame } from '../../src/shared/index.ts';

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

function decodeRaw(raw: string | Uint8Array): string {
	return typeof raw === 'string' ? raw : new TextDecoder().decode(raw);
}

function createTestSocket(
	server: Pick<SyncServer<never>, 'attachWebSocket'>,
	options?: {
		readonly onClientFrame?: (frame: ClientWireFrame) => void;
		readonly useUpgradeHello?: boolean;
		readonly onUrl?: (url: string) => void;
	}
) {
	return (address: string) => {
		options?.onUrl?.(address);
		const listeners = new Map<string, Set<(event: unknown) => void>>();
		const emit = (type: string, event: unknown) => {
			for (const listener of listeners.get(type) ?? []) {
				listener(event);
			}
		};
		let closed = false;
		let session: WebSocketSession | undefined;
		const hello = options?.useUpgradeHello ? readUpgradeHello(address) : undefined;
		const socket = {
			readyState: 1,
			addEventListener(type: string, listener: (event: unknown) => void) {
				let set = listeners.get(type);
				if (!set) {
					set = new Set();
					listeners.set(type, set);
				}
				set.add(listener);
			},
			removeEventListener(type: string, listener: (event: unknown) => void) {
				listeners.get(type)?.delete(listener);
			},
			send(raw: string) {
				if (closed) {
					return;
				}
				const decoded = decodeClientFrame(raw, 256 * 1024);
				if (decoded.ok) {
					options?.onClientFrame?.(decoded.value);
				}
				queueMicrotask(() => {
					session?.onMessage(raw).catch(() => undefined);
				});
			},
			close(code?: number, reason?: string) {
				if (closed) {
					return;
				}
				closed = true;
				session?.onClose();
				emit('close', { code: code ?? 1000, reason: reason ?? '' });
			}
		};
		queueMicrotask(() => {
			if (closed) {
				return;
			}
			session = server.attachWebSocket(
				{
					send(raw: string | Uint8Array) {
						if (!closed) {
							queueMicrotask(() => emit('message', { data: decodeRaw(raw) }));
						}
					},
					close(code?: number, reason?: string) {
						socket.close(code ?? 1000, reason);
					}
				},
				principal,
				hello ? { hello } : undefined
			);
			emit('open', {});
		});
		return socket as unknown as WebSocket;
	};
}

function makeSimpleServer(options?: { readonly replay?: false; readonly rows?: Row[] }) {
	const log = txLog();
	const rows = new Map<string, Row>((options?.rows ?? [{ id: 'r1', score: 1, title: 'init' }]).map((r) => [r.id, r]));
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
				check() {},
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
		{ log, authenticate: () => principal }
	);
	const scope = makeScopeKey('items', { board: 'b1' });
	const publish = (row: Row) => {
		rows.set(row.id, row);
		return server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
			emit.upsert(row);
		});
	};
	return { c, log, rows, server, scope, publish };
}

describe('v3.4.0 performance and protocol fixes', () => {
	describe('Fix 1: offerHttpCut / confirmSnapshotCut handoff', () => {
		it.each(['httpSse', 'ws'] as const)(
			'confirms initial cut via ack without gen++ re-sub and still re-registers on reset (%s)',
			async (kind) => {
				const { c, rows, server, publish } = makeSimpleServer();
				const frames: ClientWireFrame[] = [];
				const transport: SyncTransport =
					kind === 'httpSse'
						? httpSseTransport(base, {
								fetch: async (input, init) => {
									const req = new Request(input, init);
									if (new URL(req.url).pathname.endsWith('/control') && req.method === 'POST') {
										const body = await req.clone().text();
										const parsed = JSON.parse(body) as unknown;
										if (Array.isArray(parsed)) {
											for (const item of parsed) {
												frames.push(item as ClientWireFrame);
											}
										} else {
											frames.push(parsed as ClientWireFrame);
										}
									}
									return server.fetch(req);
								}
							})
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

					// Live delta works seamlessly after ack confirmation
					await publish({ id: 'r2', score: 2, title: 'live' });
					await expect.poll(() => win.row('r2')?.title).toBe('live');

					// Reset / recovery path still increments gen and re-registers via sub(add)
					const r3: Row = { id: 'r3', score: 3, title: 'after-reset' };
					rows.set(r3.id, r3);
					for (const conn of server.kernel.router.connections.values()) {
						for (const sub of conn.subs.values()) {
							server.kernel.router.resetSub(sub, 'gap');
						}
					}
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
			const transport = httpSseTransport(base, {
				fetch: async (input, init) => {
					const req = new Request(input, init);
					if (new URL(req.url).pathname.endsWith('/control') && req.method === 'POST') {
						const parsed = JSON.parse(await req.clone().text()) as unknown;
						for (const item of Array.isArray(parsed) ? parsed : [parsed]) {
							frames.push(item as ClientWireFrame);
						}
					}
					return server.fetch(req);
				}
			});
			const app = connect(c, { transport, multiTab: false });
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				const subAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
				const acks = frames.flatMap((f) => (f.t === 'ack' ? f.items : []));
				expect(subAdds).toHaveLength(1);
				expect(acks).toHaveLength(1);

				await publish({ id: 'r2', score: 2, title: 'no-replay-live' });
				await expect.poll(() => win.row('r2')?.title).toBe('no-replay-live');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('falls back to gen++ re-register when an adopted refresh beats the initial sub to the server', async () => {
			const { c, server } = makeSimpleServer();
			let releaseControl!: () => void;
			const controlGate = new Promise<void>((resolve) => {
				releaseControl = resolve;
			});
			let firstControl = true;
			const frames: ClientWireFrame[] = [];
			const transport = httpSseTransport(base, {
				fetch: async (input, init) => {
					const req = new Request(input, init);
					if (new URL(req.url).pathname.endsWith('/control') && req.method === 'POST') {
						const parsed = JSON.parse(await req.clone().text()) as unknown;
						for (const item of Array.isArray(parsed) ? parsed : [parsed]) {
							frames.push(item as ClientWireFrame);
						}
						if (firstControl) {
							firstControl = false;
							await controlGate;
						}
					}
					return server.fetch(req);
				}
			});
			const app = connect(c, { transport, multiTab: false });
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const win = app.items({ board: 'b1' }).window();
				try {
					// Trigger an early refresh that completes BEFORE the initial sub reaches the server
					await win.refresh();
					releaseControl();
					await expect
						.poll(() => frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : [])).length)
						.toBeGreaterThanOrEqual(2);
					await expect.poll(() => win.status()).toBe('live');
					const subAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
					expect(Math.max(...subAdds.map((s) => s.gen))).toBe(2);
				} finally {
					win.dispose();
				}
			} finally {
				app.$client.dispose();
				server.dispose();
			}
		});
	});

	describe('Fix 2: microtask-batched Client.#physicalSend', () => {
		it('coalesces same-tick control frames in FIFO order, chunks by maxFrameBytes, and flushes on dispose', async () => {
			const { c, server } = makeSimpleServer();
			const controlPosts: ClientWireFrame[][] = [];
			const transport = httpSseTransport(base, {
				fetch: async (input, init) => {
					const req = new Request(input, init);
					if (new URL(req.url).pathname.endsWith('/control') && req.method === 'POST') {
						const parsed = JSON.parse(await req.clone().text()) as unknown;
						controlPosts.push(
							Array.isArray(parsed) ? (parsed as ClientWireFrame[]) : [parsed as ClientWireFrame]
						);
					}
					return server.fetch(req);
				}
			});
			const app = connect(c, { transport, multiTab: false });
			const boot = app.items({ board: 'boot' }).window();
			try {
				await expect.poll(() => boot.status()).toBe('live');
				controlPosts.length = 0;

				const windows = Array.from({ length: 16 }, (_, i) => app.items({ board: `b-${i}` }).window());
				await expect.poll(() => windows.every((w) => w.status() === 'live')).toBe(true);
				// 16 opens -> 1 batched sub POST + 1 batched ack POST (2 total vs 32 unbatched)
				expect(controlPosts.length).toBeLessThanOrEqual(3);
				const firstSubBatch = controlPosts.find((batch) => batch.some((f) => f.t === 'sub'));
				expect(firstSubBatch).toBeDefined();
				const orderedBoards = firstSubBatch!
					.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []))
					.map((spec) => (spec.params as BoardParams).board);
				expect(orderedBoards).toEqual(Array.from({ length: 16 }, (_, i) => `b-${i}`));

				controlPosts.length = 0;
				for (const w of windows) {
					w.dispose();
				}
				await expect.poll(() => controlPosts.length).toBe(1);
				expect(controlPosts[0]!.flatMap((f) => (f.t === 'sub' ? (f.remove ?? []) : []))).toHaveLength(16);

				// Synchronous dispose flushes queued control frames immediately before closing transport
				const wsSent: ClientWireFrame[] = [];
				const wsApp = connect(c, {
					transport: wsTransport('ws://sync.test/ws', {
						createWebSocket: createTestSocket(server, {
							onClientFrame: (frame) => wsSent.push(frame)
						})
					}),
					multiTab: false
				});
				const wsBoot = wsApp.items({ board: 'ws-boot' }).window();
				await expect.poll(() => wsBoot.status()).toBe('live');
				wsSent.length = 0;
				wsBoot.dispose();
				wsApp.$client.dispose();
				expect(wsSent.some((f) => f.t === 'sub' && (f.remove?.length ?? 0) === 1)).toBe(true);
				boot.dispose();
				app.$client.dispose();
			} finally {
				app.$client.dispose();
				server.dispose();
			}
		});

		it('splits batched frames across multiple chunks when maxFrameBytes is small', async () => {
			const sentChunks: ClientWireFrame[][] = [];
			let onLine!: (line: string) => void;
			const transport: SyncTransport = {
				kind: 'httpSse',
				connectStream(hello, handlers) {
					onLine = handlers.onLine;
					queueMicrotask(() => {
						handlers.onOpen();
						onLine(
							encodeWireFrame({
								t: 'welcome',
								v: PROTOCOL_VERSION,
								contractVersion: hello.contractVersion,
								sessionId: 's1',
								term: hello.term,
								sessionGen: hello.sessionGen ?? 1,
								maxFrameBytes: 1024,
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
			const { c } = makeSimpleServer();
			const app = connect(c, { transport, multiTab: false });
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const wins = Array.from({ length: 20 }, (_, i) =>
					app.items({ board: `chunk-board-name-${i}` }).window()
				);
				await expect
					.poll(() => sentChunks.flat().flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : [])).length)
					.toBe(20);
				expect(sentChunks.length).toBeGreaterThan(1);
				for (const chunk of sentChunks) {
					expect(new TextEncoder().encode(JSON.stringify(chunk)).byteLength).toBeLessThanOrEqual(1024);
				}
				for (const w of wins) {
					w.dispose();
				}
			} finally {
				app.$client.dispose();
			}
		});
	});

	describe('Fix 3: Solid outer batch() placement', () => {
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
			const counter = value('counter', {
				params: paramsCodec,
				item: valueCodec
			});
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

				// connectEffect wrapped handles also resolve to their owning Client via setHandleBatch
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
				const reader = sseRes.body!.getReader();
				const decoder = new TextDecoder();
				let sseText = '';
				const nextSseFrame = async (): Promise<Record<string, unknown>> => {
					for (;;) {
						const idx = sseText.indexOf('\n\n');
						if (idx !== -1) {
							const block = sseText.slice(0, idx);
							sseText = sseText.slice(idx + 2);
							const line = block.split('\n').find((item) => item.startsWith('data:'));
							if (line) {
								return JSON.parse(line.replace(/^data:\s*/, '')) as Record<string, unknown>;
							}
							continue;
						}
						const chunk = await reader.read();
						if (chunk.done) {
							throw new Error('SSE stream ended unexpectedly');
						}
						sseText += decoder.decode(chunk.value, { stream: true });
					}
				};
				const welcome = (await nextSseFrame()) as { sessionId: string; term: number };
				const controlUrl = `${base}/control?sessionId=${encodeURIComponent(welcome.sessionId)}&term=${welcome.term}`;

				// Single-sub executes in caller fiber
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
				await nextSseFrame();
				expect(singleFibers).toHaveLength(1);
				expect(singleFibers[0]!.fiber).toBe(singleFibers[0]!.caller);

				// 24 subs in one frame: bounded concurrency <= 16, deterministic result order, per-sub denial isolation
				const add = Array.from({ length: 24 }, (_, i) => ({
					subId: `s-${i}`,
					gen: 1,
					feed: 'items',
					params: { board: `p-${i}` }
				}));
				const t0 = performance.now();
				const batchRes = await runReq(
					new Request(controlUrl, {
						method: 'POST',
						headers: { 'content-type': 'application/json' },
						body: JSON.stringify([{ t: 'sub', add } satisfies SubFrame])
					}),
					'tok-batch'
				);
				const elapsed = performance.now() - t0;
				expect(batchRes.status).toBe(200);
				const subResult = (await nextSseFrame()) as {
					t: string;
					results: { subId: string; status: string; error?: { _tag: string } }[];
				};
				expect(subResult.t).toBe('subResult');
				const { results } = subResult;
				expect(maxActive).toBe(16);
				expect(elapsed).toBeLessThan(350);
				expect(results.map((r) => r.subId)).toEqual(add.map((s) => s.subId));
				expect(results[7]?.status).toBe('denied');
				expect(results[7]?.error?._tag).toBe('Forbidden');
				expect(results.filter((r, i) => i !== 7 && r.status === 'snapshot_required')).toHaveLength(23);
				expect(tokens.filter((t) => t === 'tok-batch')).toHaveLength(24);
				await reader.cancel();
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
					const r = row as Row;
					return [r.score, r.id];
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
				row: { id: `r${i}`, score: i * 10, title: `t-${i}` } as JsonValue
			}));
			replica.applySnapshot(
				'w1',
				1,
				{
					epoch: 'e1',
					at: 1,
					items: initial,
					range: {},
					next: 'end'
				},
				config
			);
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
			// 500 initial rows cached on first upsert + 200 updated rows = 700 (not 100,200)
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
			expect(() => syncCompiled.decode({ id: 'a', count: 'bad' } as unknown as JsonValue)).toThrowError();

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

	describe('Fix 6: replica.tombstones pruning', () => {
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

			// Add a lagging sibling at at = seq; remove a new key at seq + 2 -> tombstone must stay until sibling catches up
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

			// When sibling catches up via a snapshot page, tombstones prune immediately
			replica.applySnapshot('w2', 1, { epoch: 'e1', at: seq, items: [], range: {}, next: 'end' });
			expect(scope.tombstones.has('lag-key')).toBe(false);
			expect(scope.prunedThrough).toBe(seq);

			// Stale cache record below prunedThrough is still rejected
			replica.openWindow({
				subId: 'w3',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			const restored = replica.hydrate('w3', 1, {
				epoch: 'e1',
				at: seq - 5,
				items: [],
				range: {},
				next: 'end'
			});
			expect(restored).toBeUndefined();
		});
	});

	describe('Fix 7: debounced live-delta #saveCache + leader-only IDB writes', () => {
		it('writes snapshots immediately, debounces live deltas, flushes on visibilitychange/pagehide/dispose, and skips follower writes', async () => {
			const { c, log, server, publish } = makeSimpleServer();
			const makeCountingCache = () => {
				const baseCache = memoryCacheAdapter();
				let writes = 0;
				let lastAt = -1;
				const cache: CacheAdapter = {
					load: (key) => baseCache.load(key),
					saveAtomic: async (key, value: CachedWindowRecord, expectedVersion, permit) => {
						writes++;
						lastAt = value.checkpoint;
						return baseCache.saveAtomic(key, value, expectedVersion, permit);
					},
					delete: (key) => baseCache.delete(key),
					clearAll: () => baseCache.clearAll()
				};
				return { cache, writes: () => writes, lastAt: () => lastAt };
			};

			// Part A: single tab debounce + immediate snapshot + dispose flush
			const c1 = makeCountingCache();
			const t1 = httpSseTransport(base, {
				fetch: (input, init) => server.fetch(new Request(input, init))
			});
			const app = connect(c, { transport: t1, cache: c1.cache, cacheSaveDebounceMs: 120, multiTab: false });
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => c1.writes()).toBe(1);

				// 20 rapid live deltas coalesce into 1 debounced write
				for (let i = 0; i < 20; i++) {
					await publish({ id: 'r1', score: i, title: `d-${i}` });
				}
				await expect.poll(() => win.row('r1')?.title).toBe('d-19');
				expect(c1.writes()).toBe(1);
				await expect.poll(() => c1.writes(), { timeout: 1000 }).toBe(2);
				expect(c1.lastAt()).toBe(log.head(principal.tenantId));

				// visibilitychange === 'hidden' flushes pending debounced save immediately
				const visTarget = new EventTarget();
				let visState: DocumentVisibilityState = 'visible';
				const origDoc = Object.getOwnPropertyDescriptor(globalThis, 'document');
				Object.defineProperty(globalThis, 'document', {
					configurable: true,
					value: {
						get visibilityState() {
							return visState;
						},
						hasFocus: () => true,
						addEventListener: visTarget.addEventListener.bind(visTarget),
						removeEventListener: visTarget.removeEventListener.bind(visTarget)
					}
				});
				const cVis = makeCountingCache();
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
					if (origDoc) {
						Object.defineProperty(globalThis, 'document', origDoc);
					} else {
						Reflect.deleteProperty(globalThis, 'document');
					}
				}

				// Another delta followed immediately by dispose() flushes synchronously without waiting 120ms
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

			// Part B: multiTab leader-only writes + follower promotion
			const bus = createMemoryMultiTabBus();
			const leaderCache = makeCountingCache();
			const followerCache = makeCountingCache();
			const leader = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: leaderCache.cache,
				cacheSaveDebounceMs: 30,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: followerCache.cache,
				cacheSaveDebounceMs: 30,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'b1' }).window();
			const fw = follower.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => lw.status()).toBe('live');
				await expect.poll(() => fw.status()).toBe('live');
				expect(leader.$client.role()).toBe('leader');
				expect(follower.$client.role()).toBe('follower');

				await publish({ id: 'r1', score: 100, title: 'mt-delta' });
				await expect.poll(() => fw.row('r1')?.title).toBe('mt-delta');
				await expect.poll(() => leaderCache.writes()).toBeGreaterThanOrEqual(2);
				// Follower must never perform duplicate cache writes
				expect(followerCache.writes()).toBe(0);

				// After leader abdicates and follower becomes leader, follower resumes cache writes
				leader.$client.abdicate();
				await expect.poll(() => follower.$client.role()).toBe('leader');
				await publish({ id: 'r1', score: 101, title: 'promoted-leader' });
				await expect.poll(() => fw.row('r1')?.title).toBe('promoted-leader');
				await expect.poll(() => followerCache.writes()).toBeGreaterThanOrEqual(1);
			} finally {
				lw.dispose();
				fw.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		});
	});

	describe('Fix 8: WebSocket cap (32), non-HOL reads, and 0-RTT upgrade hello', () => {
		it('allows 32 concurrent WS reads by default, rejects 33rd with RateLimited, and never HOL-blocks reads behind slow sub', async () => {
			const log = txLog();
			const feed = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id]
			});
			const c = contract({ items: feed });
			let releaseSnaps!: () => void;
			let holdSnaps = true;
			const snapGate = new Promise<void>((resolve) => {
				releaseSnaps = resolve;
			});
			let entered = 0;
			const server = serve(
				c,
				{
					items: {
						async check({ params }) {
							if (params.board === 'slow-sub') {
								await new Promise((r) => setTimeout(r, 120));
							}
						},
						async snapshot() {
							entered++;
							if (holdSnaps) {
								await snapGate;
							}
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
						sent.push(JSON.parse(decodeRaw(raw)) as ServerWireFrame);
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

				// 33 concurrent reads: first 32 enter, 33rd gets RateLimited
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
				releaseSnaps();
				await Promise.all(reads);
				expect(sent.filter((f) => f.t === 'res' && f.ok)).toHaveLength(32);

				// Non-HOL: start slow sub (120ms), send fast snapshot req right after -> snapshot completes BEFORE sub
				holdSnaps = false;
				const order: string[] = [];
				const subP = session
					.onMessage(
						encodeWireFrame({
							t: 'sub',
							add: [{ subId: 'slow', gen: 1, feed: 'items', params: { board: 'slow-sub' } }]
						})
					)
					.then(() => order.push('sub'));
				const snapStart = performance.now();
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
				const snapElapsed = performance.now() - snapStart;
				await subP;
				expect(order).toEqual(['snap', 'sub']);
				expect(snapElapsed).toBeLessThan(60);
			} finally {
				session.onClose();
				server.dispose();
			}
		});

		it('supports 0-RTT WS upgrade hello with echo absorption, upgradeHello: true, and duplicate-hello rejection', async () => {
			const { c, server, publish } = makeSimpleServer();
			let capturedUrl = '';
			const sentFrames: ClientWireFrame[] = [];

			// Default wsTransport (upgradeHello omitted): sends upgrade query params AND tolerates 0-RTT server
			const transport1 = wsTransport('ws://sync.test/ws?token=abc', {
				createWebSocket: createTestSocket(server, {
					useUpgradeHello: true,
					onUrl: (url) => {
						capturedUrl = url;
					},
					onClientFrame: (frame) => sentFrames.push(frame)
				})
			});
			const app1 = connect(c, { transport: transport1, multiTab: false });
			const win1 = app1.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win1.status()).toBe('live');
				const parsedUrl = new URL(capturedUrl);
				expect(parsedUrl.searchParams.get('token')).toBe('abc');
				expect(parsedUrl.searchParams.get('contractVersion')).toBe(c.version);
				expect(parsedUrl.searchParams.get('term')).toBe('0');
				expect(parsedUrl.searchParams.get('clientId')).toBeTruthy();

				await publish({ id: 'r2', score: 2, title: 'ws-0rtt-live' });
				await expect.poll(() => win1.row('r2')?.title).toBe('ws-0rtt-live');
			} finally {
				win1.dispose();
				app1.$client.dispose();
			}

			// Explicit upgradeHello: true skips redundant client hello frame completely
			const frames2: ClientWireFrame[] = [];
			const transport2 = wsTransport('ws://sync.test/ws', {
				upgradeHello: true,
				createWebSocket: createTestSocket(server, {
					useUpgradeHello: true,
					onClientFrame: (frame) => frames2.push(frame)
				})
			});
			const app2 = connect(c, { transport: transport2, multiTab: false });
			const win2 = app2.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win2.status()).toBe('live');
				expect(frames2.some((f) => f.t === 'hello')).toBe(false);
			} finally {
				win2.dispose();
				app2.$client.dispose();
			}

			// Real duplicate hello is still rejected after 0-RTT echo is absorbed
			const upgradeHello = readUpgradeHello(
				`/ws?v=${PROTOCOL_VERSION}&clientId=dup&contractVersion=${encodeURIComponent(c.version)}&term=1`
			);
			expect(upgradeHello).toBeDefined();
			const dupSent: ServerWireFrame[] = [];
			const dupSession = server.attachWebSocket(
				{
					send(raw) {
						dupSent.push(JSON.parse(decodeRaw(raw)) as ServerWireFrame);
					},
					close() {}
				},
				principal,
				{ hello: upgradeHello }
			);
			try {
				expect(dupSent.some((f) => f.t === 'welcome')).toBe(true);
				// First matching echo is absorbed cleanly
				await dupSession.onMessage(encodeWireFrame(upgradeHello!));
				// Second hello is a genuine duplicate and must fail with Protocol
				await expect(dupSession.onMessage(encodeWireFrame(upgradeHello!))).rejects.toMatchObject({
					_tag: 'Protocol'
				});
			} finally {
				dupSession.onClose();
				server.dispose();
			}
		});

		it('handles relative WS URLs with upgradeHello: true and absorbs echoed hello racing with sync cancel', async () => {
			const { c, server } = makeSimpleServer();
			let capturedRelUrl = '';
			const relFrames: ClientWireFrame[] = [];
			const relTransport = wsTransport('/api/sync/ws?token=xyz', {
				upgradeHello: true,
				createWebSocket: createTestSocket(server, {
					useUpgradeHello: true,
					onUrl: (url) => {
						capturedRelUrl = url;
					},
					onClientFrame: (frame) => relFrames.push(frame)
				})
			});
			const relApp = connect(c, { transport: relTransport, multiTab: false });
			const relWin = relApp.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => relWin.status()).toBe('live');
				expect(capturedRelUrl.startsWith('/api/sync/ws?token=xyz&')).toBe(true);
				expect(readUpgradeHello(capturedRelUrl)).toBeDefined();
				expect(relFrames.some((f) => f.t === 'hello')).toBe(false);
			} finally {
				relWin.dispose();
				relApp.$client.dispose();
			}

			// Bug 5: echoed hello followed synchronously in the same tick by req(cancel) must NOT throw Duplicate hello
			const upgradeHello = readUpgradeHello(
				`/ws?v=${PROTOCOL_VERSION}&clientId=race&contractVersion=${encodeURIComponent(c.version)}&term=1`
			)!;
			const raceSession = server.attachWebSocket({ send() {}, close() {} }, principal, { hello: upgradeHello });
			try {
				const pHello = raceSession.onMessage(encodeWireFrame(upgradeHello));
				const pCancel = raceSession.onMessage(
					encodeWireFrame({ t: 'req', op: 'cancel', reqId: 'c1', targetReqId: 'missing' })
				);
				await expect(Promise.all([pHello, pCancel])).resolves.toBeDefined();
			} finally {
				raceSession.onClose();
				server.dispose();
			}
		});
	});

	describe('Round 1 review bug regressions (Bugs 1-3)', () => {
		it('Bug 1: flushes debounced IDB saves on multiTab pagehide before leader step-down and persists on follower promotion', async () => {
			const winTarget = new EventTarget();
			const origAdd = Object.getOwnPropertyDescriptor(globalThis, 'addEventListener');
			const origRemove = Object.getOwnPropertyDescriptor(globalThis, 'removeEventListener');
			Object.defineProperty(globalThis, 'addEventListener', {
				configurable: true,
				value: winTarget.addEventListener.bind(winTarget)
			});
			Object.defineProperty(globalThis, 'removeEventListener', {
				configurable: true,
				value: winTarget.removeEventListener.bind(winTarget)
			});
			const { c, log, server, publish } = makeSimpleServer();
			const makeCache = () => {
				const inner = memoryCacheAdapter();
				let writes = 0;
				let lastAt = -1;
				const cache: CacheAdapter = {
					load: (k) => inner.load(k),
					saveAtomic: async (k, v, ver, p) => {
						writes++;
						lastAt = v.checkpoint;
						return inner.saveAtomic(k, v, ver, p);
					},
					delete: (k) => inner.delete(k),
					clearAll: () => inner.clearAll()
				};
				return { cache, writes: () => writes, lastAt: () => lastAt };
			};
			const bus = createMemoryMultiTabBus();
			const leaderCache = makeCache();
			const followerCache = makeCache();
			const leader = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: leaderCache.cache,
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			// Restore globalThis before creating follower so pagehide targets only the leader tab
			if (origAdd) {
				Object.defineProperty(globalThis, 'addEventListener', origAdd);
			} else {
				Reflect.deleteProperty(globalThis, 'addEventListener');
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
				await expect.poll(() => lw.status()).toBe('live');
				await expect.poll(() => fw.status()).toBe('live');
				await expect.poll(() => leaderCache.writes()).toBe(1);

				await publish({ id: 'r1', score: 10, title: 'before-pagehide' });
				await expect.poll(() => fw.row('r1')?.title).toBe('before-pagehide');
				expect(leaderCache.writes()).toBe(1);
				expect(followerCache.writes()).toBe(0);

				// Dispatch pagehide (persisted: true -> TransportLeader abdicates without disposing client)
				const pageHideEvent = new Event('pagehide') as PageTransitionEvent;
				Object.defineProperty(pageHideEvent, 'persisted', { value: true });
				winTarget.dispatchEvent(pageHideEvent);

				// Leader MUST flush its debounced save despite stepping down on pagehide
				await expect.poll(() => leaderCache.writes()).toBe(2);
				expect(leaderCache.lastAt()).toBe(log.head(principal.tenantId));

				// Promoted follower MUST also persist its already-live relayed checkpoint upon becoming leader
				await expect.poll(() => follower.$client.role()).toBe('leader');
				await expect.poll(() => followerCache.writes()).toBeGreaterThanOrEqual(1);
				expect(followerCache.lastAt()).toBe(log.head(principal.tenantId));
			} finally {
				lw.dispose();
				fw.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
				if (origAdd) {
					Object.defineProperty(globalThis, 'addEventListener', origAdd);
				} else {
					Reflect.deleteProperty(globalThis, 'addEventListener');
				}
				if (origRemove) {
					Object.defineProperty(globalThis, 'removeEventListener', origRemove);
				} else {
					Reflect.deleteProperty(globalThis, 'removeEventListener');
				}
			}
		});

		it('Bug 2: coalescing a newer live delta onto a queued exported save writes the newer checkpoint, not stale v2', async () => {
			const winTarget = new EventTarget();
			const origAdd = Object.getOwnPropertyDescriptor(globalThis, 'addEventListener');
			const origRemove = Object.getOwnPropertyDescriptor(globalThis, 'removeEventListener');
			Object.defineProperty(globalThis, 'addEventListener', {
				configurable: true,
				value: winTarget.addEventListener.bind(winTarget)
			});
			Object.defineProperty(globalThis, 'removeEventListener', {
				configurable: true,
				value: winTarget.removeEventListener.bind(winTarget)
			});
			const { c, log, server, publish } = makeSimpleServer();
			const inner = memoryCacheAdapter();
			let releaseFirstWrite!: () => void;
			const firstWriteGate = new Promise<void>((r) => {
				releaseFirstWrite = r;
			});
			let writeCount = 0;
			let lastSavedTitle: string | undefined;
			const cache: CacheAdapter = {
				load: (k) => inner.load(k),
				saveAtomic: async (k, v, ver, p) => {
					writeCount++;
					if (writeCount === 1) {
						await firstWriteGate;
					}
					lastSavedTitle = (v.rows['r1']?.row as Row | undefined)?.title;
					return inner.saveAtomic(k, v, ver, p);
				},
				delete: (k) => inner.delete(k),
				clearAll: () => inner.clearAll()
			};
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache,
				cacheSaveDebounceMs: 5000,
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => writeCount).toBe(1);

				// Delta v2 arrives -> queued in #saveTimers, then flushed with exportNow=true via pagehide(persisted:true)
				await publish({ id: 'r1', score: 2, title: 'v2' });
				await expect.poll(() => win.row('r1')?.title).toBe('v2');
				const pageHideEvent = new Event('pagehide') as PageTransitionEvent;
				Object.defineProperty(pageHideEvent, 'persisted', { value: true });
				winTarget.dispatchEvent(pageHideEvent);

				// Delta v3 arrives while write #1 is still holding the key queue -> immediate refresh/save coalesces onto pending batch
				await publish({ id: 'r1', score: 3, title: 'v3' });
				await expect.poll(() => win.row('r1')?.title).toBe('v3');
				await win.refresh();

				releaseFirstWrite();
				await expect.poll(() => lastSavedTitle).toBe('v3');
				expect(log.head(principal.tenantId)).toBeGreaterThanOrEqual(2);
			} finally {
				releaseFirstWrite();
				win.dispose();
				app.$client.dispose();
				server.dispose();
				if (origAdd) {
					Object.defineProperty(globalThis, 'addEventListener', origAdd);
				} else {
					Reflect.deleteProperty(globalThis, 'addEventListener');
				}
				if (origRemove) {
					Object.defineProperty(globalThis, 'removeEventListener', origRemove);
				} else {
					Reflect.deleteProperty(globalThis, 'removeEventListener');
				}
			}
		});

		it('Bug 3: coalesced control array never exceeds maxFrameBytes including outer [] wrapper (no HTTP 413)', async () => {
			const sentChunks: ClientWireFrame[][] = [];
			let onLine!: (line: string) => void;
			// Pick an exact tight maxFrameBytes so 2 merged sub(add) items would hit maxBytes-1..maxBytes if [] wasn't reserved
			const sampleSub = {
				t: 'sub' as const,
				add: [{ subId: 'tab-1:1', gen: 1, feed: 'items', params: { board: 'b-0' } }]
			};
			const singleBytes = new TextEncoder().encode(JSON.stringify(sampleSub)).byteLength;
			const mergedTwoBytes = new TextEncoder().encode(
				JSON.stringify({ t: 'sub', add: [sampleSub.add[0], { ...sampleSub.add[0], subId: 'tab-1:2' }] })
			).byteLength;
			// Set maxFrameBytes = mergedTwoBytes + 1 (fits mergedTwo alone, does NOT fit `[mergedTwo]` which needs +2!)
			const tightLimit = Math.max(singleBytes + 2, mergedTwoBytes + 1);
			const transport: SyncTransport = {
				kind: 'httpSse',
				connectStream(hello, handlers) {
					onLine = handlers.onLine;
					queueMicrotask(() => {
						handlers.onOpen();
						onLine(
							encodeWireFrame({
								t: 'welcome',
								v: PROTOCOL_VERSION,
								contractVersion: hello.contractVersion,
								sessionId: 's1',
								term: hello.term,
								sessionGen: hello.sessionGen ?? 1,
								maxFrameBytes: tightLimit,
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
			const { c } = makeSimpleServer();
			const app = connect(c, { transport, tabId: 'tab-1', multiTab: false });
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const w1 = app.items({ board: 'b-0' }).window();
				const w2 = app.items({ board: 'b-0' }).window();
				await expect
					.poll(() => sentChunks.flat().flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : [])).length)
					.toBe(2);
				for (const chunk of sentChunks) {
					expect(new TextEncoder().encode(JSON.stringify(chunk)).byteLength).toBeLessThanOrEqual(tightLimit);
				}
				w1.dispose();
				w2.dispose();
			} finally {
				app.$client.dispose();
			}
		});
	});
});
