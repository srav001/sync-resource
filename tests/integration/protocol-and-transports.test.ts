import { describe, expect, it } from 'vite-plus/test';

import {
	connect,
	createMemoryMultiTabBus,
	httpSseTransport,
	memoryCacheAdapter,
	wsTransport
} from '../../src/client/core.ts';
import type { SyncTransport } from '../../src/client/core.ts';
import { collection, contract, defineCodec } from '../../src/contract/index.ts';
import { TransportLeader } from '../../src/core/leader.ts';
import {
	makeScopeKey,
	makeSourceScope,
	readUpgradeHello,
	sendChunkedSnapshot,
	serve,
	ServerKernel,
	txLog
} from '../../src/server/index.ts';
import type { ConnectionSink, SyncServer } from '../../src/server/index.ts';
import {
	byteLengthUtf8,
	DEFAULT_MAX_FRAME_BYTES,
	encodeWireFrame,
	isJsonObject,
	parseWireLine,
	PROTOCOL_VERSION,
	syncError,
	UPGRADE_HELLO_MARKER,
	UPGRADE_HELLO_PREFIX
} from '../../src/shared/index.ts';
import type {
	ClientWireFrame,
	HelloFrame,
	JsonObject,
	JsonValue,
	ResFrame,
	ResOkFrame,
	ServerWireFrame,
	SubFrame
} from '../../src/shared/index.ts';
import {
	base,
	principal,
	rowCodec,
	paramsCodec,
	gate,
	decodeRaw,
	decodeServer,
	decodeControlBody,
	TestPageTransitionEvent,
	stubGlobal,
	createTestSocket,
	recordingHttpTransport,
	makeSimpleServer
} from './helpers/integration-fixtures.ts';
import type { Row } from './helpers/integration-fixtures.ts';

function attachRestorable(server: Pick<SyncServer<never>, 'attachWebSocket'>, contractVersion: string) {
	const sent: ServerWireFrame[] = [];
	const deltas: string[] = [];
	const session = server.attachWebSocket(
		{
			send(raw) {
				const line = parseWireLine(decodeRaw(raw));
				if (line.kind === 'frame') {
					sent.push(decodeServer(line.raw));
				} else {
					deltas.push(line.bodyJson);
				}
			},
			close() {}
		},
		principal
	);
	const hello: HelloFrame = { t: 'hello', v: PROTOCOL_VERSION, clientId: 'restore', contractVersion, term: 1 };
	return { session, hello, sent, deltas };
}

function readBoardParam(params: JsonValue): string | undefined {
	return isJsonObject(params) && typeof params.board === 'string' ? params.board : undefined;
}

describe('Snapshot cuts and refresh recovery', () => {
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
			const win = app.items({ board: 'x1' }).window();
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

				const resetRow: Row = { id: 'r3', score: 3, title: 'after-reset' };
				rows.set(resetRow.id, resetRow);
				await server.resetScope('items', { tenantId: principal.tenantId, params: { board: 'x1' } });
				await expect.poll(() => win.row('r3')?.title).toBe('after-reset');
				const postResetAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
				expect(postResetAdds.length).toBeGreaterThanOrEqual(2);
				expect(postResetAdds.reduce((max, s) => Math.max(max, s.gen), -Infinity)).toBe(2);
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
		const win = app.items({ board: 'x1' }).window();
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
		const snapEntered = gate();
		const releaseSnap = gate();
		const releaseSub = gate();
		let holdFirstSub = true;
		let snapshotCalls = 0;
		const frames: ClientWireFrame[] = [];
		const transport = recordingHttpTransport(server, {
			frames,
			async onRequest(req, decoded) {
				const path = new URL(req.url).pathname;
				if (path.endsWith('/items') && req.method === 'POST') {
					snapshotCalls++;
					const response = await server.fetch(req);
					snapEntered.resolve();
					await releaseSnap.promise;
					return response;
				} else if (holdFirstSub && decoded?.some((f) => f.t === 'sub')) {
					holdFirstSub = false;
					await releaseSub.promise;
				}
				return undefined;
			}
		});
		const app = connect(c, { transport, multiTab: false });
		try {
			await expect.poll(() => app.$client.isConnected()).toBe(true);
			const win = app.items({ board: 'x1' }).window();
			try {
				const pendingRefresh = win.refresh();
				await snapEntered.promise;
				releaseSub.resolve();
				await expect.poll(() => win.status()).toBe('repairing');
				releaseSnap.resolve();
				await pendingRefresh;

				expect(snapshotCalls).toBe(1);
				await expect.poll(() => win.status()).toBe('live');
				let maxGen = -Infinity;
				for (const f of frames) {
					for (const s of f.t === 'sub' ? (f.add ?? []) : []) {
						maxGen = Math.max(maxGen, s.gen);
					}
				}
				expect(maxGen).toBe(2);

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

	it('preserves explicit op: snapshot for cursor windows (after) and keeps receiving live updates', async () => {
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
		const win = app.items({ board: 'x1' }).window({ after: 'cursor-0' });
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

	it('recovers via reset + gen++ re-register when snapshot cut was offered on a separate server instance', async () => {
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
		const win = app.items({ board: 'x1' }).window();
		try {
			await expect.poll(() => win.status()).toBe('live');
			await expect
				.poll(() => frames.some((f) => f.t === 'sub' && (f.add ?? []).some((s) => s.gen >= 2)))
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

	it('falls back to gen++ register against a legacy server omitting cutOffered and bounds split-instance replay: false loops', async () => {
		{
			const { c, server, publish } = makeSimpleServer();
			const frames: ClientWireFrame[] = [];
			const transport = recordingHttpTransport(server, {
				frames,
				async onRequest(req) {
					if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
						const upstream = await server.fetch(req);
						const body: unknown = await upstream.json();
						if (isJsonObject(body)) {
							const { cutOffered: _cut, ...legacy } = body;
							return Response.json(legacy, { status: upstream.status });
						}
						return upstream;
					}
					return undefined;
				}
			});
			const app = connect(c, { transport, multiTab: false });
			const win = app.items({ board: 'x1' }).window({ after: 'cursor-0' });
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect
					.poll(() => frames.some((f) => f.t === 'sub' && (f.add ?? []).some((s) => s.gen === 2)))
					.toBe(true);
				expect(frames.flatMap((f) => (f.t === 'ack' ? f.items : []))).toHaveLength(0);
				await publish({ id: 'r2', score: 2, title: 'legacy-cut-live' });
				await expect.poll(() => win.row('r2')?.title).toBe('legacy-cut-live');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}

		{
			const sharedLog = txLog();
			const sse = makeSimpleServer({ log: sharedLog, replay: false });
			const snap = makeSimpleServer({ log: sharedLog, replay: false });
			let snapshotCalls = 0;
			const transport = httpSseTransport(base, {
				fetch(input, init) {
					const req = new Request(input, init);
					const path = new URL(req.url).pathname;
					if (path.endsWith('/stream') || path.endsWith('/control')) {
						return sse.server.fetch(req);
					}
					snapshotCalls++;
					return snap.server.fetch(req);
				}
			});
			const app = connect(sse.c, { transport, multiTab: false });
			const win = app.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => win.error()?._tag).toBe('Unavailable');
				expect(win.status()).toBe('repairing');
				expect(snapshotCalls).toBeLessThanOrEqual(2);
			} finally {
				win.dispose();
				app.$client.dispose();
				sse.server.dispose();
				snap.server.dispose();
			}
		}
	});

	it.each(['httpSse', 'ws'] as const)(
		'extend() does not create a snapshot grant on replay: false feeds (%s)',
		async (kind) => {
			const { c, server, publish } = makeSimpleServer({ replay: false });
			let snapshots = 0;
			let extendsCount = 0;
			const transport: SyncTransport =
				kind === 'httpSse'
					? recordingHttpTransport(server, {
							async onRequest(req) {
								if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
									const body: unknown = JSON.parse(await req.clone().text());
									if (isJsonObject(body)) {
										if (body.op === 'extend') {
											extendsCount++;
										} else {
											snapshots++;
										}
									}
								}
							}
						})
					: wsTransport('ws://sync.test/ws', {
							createWebSocket: createTestSocket(server, {
								onClientFrame(frame) {
									if (frame.t === 'req' && frame.op === 'snapshot') {
										snapshots++;
									} else if (frame.t === 'req' && frame.op === 'extend') {
										extendsCount++;
									}
								}
							})
						});
			const app = connect(c, { transport, multiTab: false });
			const win = app.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				expect(snapshots).toBe(1);
				await win.extend();
				expect(extendsCount).toBe(1);

				// EDGE_CASE: the log advances while offline, so the reconnect must fetch a fresh snapshot instead of resuming.
				app.$client.reconnect();
				await publish({ id: 'r2', score: 2, title: 'missed-while-offline' });
				await expect.poll(() => snapshots).toBe(2);
				await expect.poll(() => win.row('r2')?.title).toBe('missed-while-offline');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}
	);

	it('repeated refresh with oversized attachedRefs confirms every repair without stalling', async () => {
		const { c, server, publish } = makeSimpleServer({ maxFrameBytes: 1024, attachedCount: 25 });
		const frames: ClientWireFrame[] = [];
		let snapshotCalls = 0;
		const app = connect(c, {
			transport: recordingHttpTransport(server, {
				frames,
				onRequest(req) {
					if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
						snapshotCalls++;
					}
				}
			}),
			multiTab: false
		});
		const win = app.items({ board: 'x1' }).window();
		try {
			await expect.poll(() => win.status()).toBe('live');
			expect(snapshotCalls).toBe(1);

			const ackItemCount = () => frames.reduce((count, f) => (f.t === 'ack' ? count + f.items.length : count), 0);
			for (let cycle = 1; cycle <= 3; cycle++) {
				const ackBefore = ackItemCount();
				await win.refresh();
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => ackItemCount()).toBeGreaterThan(ackBefore);
				expect(win.error()).toBeUndefined();
			}

			await publish({ id: 'r2', score: 2, title: 'after-repeated-refresh' });
			await expect.poll(() => win.row('r2')?.title).toBe('after-repeated-refresh');
			expect(win.status()).toBe('live');
		} finally {
			win.dispose();
			app.$client.dispose();
			server.dispose();
		}
	});

	it('abandoned replay: false grants are not reused on reconnect and the 3.3.0 finalizeSnapshot call stays compatible', async () => {
		const { c, server, publish } = makeSimpleServer({ replay: false });
		let snapshotCalls = 0;
		const sharedCache = memoryCacheAdapter();
		const ackBlocked = gate();
		const app1 = connect(c, {
			tabId: 'tab-1',
			principalKey: 'p1',
			cache: sharedCache,
			multiTab: false,
			transport: recordingHttpTransport(server, {
				onRequest(req, decoded) {
					if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
						snapshotCalls++;
					}
					if (decoded?.some((f) => f.t === 'ack')) {
						ackBlocked.resolve();
						return Promise.resolve(new Response(null, { status: 503 }));
					}
					return undefined;
				}
			})
		});
		const win1 = app1.items({ board: 'x1' }).window();
		let app2: ReturnType<typeof connect<typeof c.feeds>> | undefined;
		let win2: ReturnType<ReturnType<typeof app1.items>['window']> | undefined;
		try {
			await ackBlocked.promise;
			await expect.poll(() => snapshotCalls).toBe(1);
			// EDGE_CASE: disconnect before ACK confirms the snapshot cut.
			win1.dispose();
			app1.$client.dispose();

			await publish({ id: 'r2', score: 2, title: 'offline-edit' });

			// EDGE_CASE: reconnect with the same cached checkpoint: abandoned grant must NOT allow resume.
			app2 = connect(c, {
				tabId: 'tab-1',
				principalKey: 'p1',
				cache: sharedCache,
				multiTab: false,
				transport: recordingHttpTransport(server, {
					onRequest(req) {
						if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
							snapshotCalls++;
						}
					}
				})
			});
			win2 = app2.items({ board: 'x1' }).window();
			await expect.poll(() => win2!.status()).toBe('live');
			expect(snapshotCalls).toBe(2);
			expect(win2.row('r2')?.title).toBe('offline-edit');
		} finally {
			win1.dispose();
			app1.$client.dispose();
			win2?.dispose();
			app2?.$client.dispose();
			server.dispose();
		}

		// EDGE_CASE: 3.3.0 ServerKernel.finalizeSnapshot(...) compatibility without passing principalId.
		const directLog = txLog();
		const kernel = new ServerKernel(c, directLog);
		const sink = {
			writeFrame: () => true,
			writeCoalescedDelta: () => true,
			writeHeartbeat: () => true,
			bufferedBytes: () => 0,
			close: () => {}
		};
		kernel.handleHello(
			'conn-1',
			principal,
			{ t: 'hello', v: PROTOCOL_VERSION, clientId: 'c1', contractVersion: c.version, term: 1 },
			sink
		);
		const scopeKey = makeScopeKey('items', { board: 'x1' });
		const finalized = kernel.finalizeSnapshot(principal.tenantId, 'items', scopeKey, {
			at: directLog.head(principal.tenantId),
			items: [{ key: 'r1', rev: 1, row: { id: 'r1', score: 1, title: 'old' }, sortKey: [1, 'r1'] }],
			range: {},
			next: 'end'
		});
		const applied = kernel.applySubResults(
			'conn-1',
			{
				t: 'sub',
				add: [
					{
						subId: 's1',
						gen: 1,
						feed: 'items',
						params: { board: 'x1' },
						at: finalized.at,
						epoch: finalized.epoch
					}
				]
			},
			[{ subId: 's1', gen: 1, sourceScopes: [makeSourceScope(principal.tenantId, 'items', { board: 'x1' })] }]
		);
		expect(applied.frame.results[0]).toMatchObject({ subId: 's1', gen: 1, status: 'resumed' });
	});

	it('two back-to-back awaited refreshes with delayed registration keep window live and receiving commits', async () => {
		const { c, server, publish } = makeSimpleServer({ maxFrameBytes: 1024, attachedCount: 25 });
		const app = connect(c, {
			multiTab: false,
			transport: recordingHttpTransport(server, {
				async onRequest(_req, decoded) {
					if (decoded?.some((f) => f.t === 'sub' && (f.add?.length ?? 0) > 0)) {
						await new Promise((resolve) => setTimeout(resolve, 40));
					}
				}
			})
		});
		const win = app.items({ board: 'x1' }).window();
		try {
			await expect.poll(() => win.status()).toBe('live');

			// EDGE_CASE: two consecutive explicit refreshes completed before delayed registration replies arrive.
			await win.refresh();
			await win.refresh();

			await expect.poll(() => win.status()).toBe('live');
			expect(win.error()).toBeUndefined();

			await publish({ id: 'r2', score: 2, title: 'after-double-refresh' });
			await expect.poll(() => win.row('r2')?.title).toBe('after-double-refresh');
		} finally {
			win.dispose();
			app.$client.dispose();
			server.dispose();
		}
	});

	it('cancelled follower refresh on replay: false feed does not leave a reusable grant', async () => {
		const { c, server, publish } = makeSimpleServer({ replay: false });
		const bus = createMemoryMultiTabBus();
		let snapshotCalls = 0;
		let interceptNextRefresh = false;
		const refreshAbort = new AbortController();
		const followerTarget = new EventTarget();
		const leader = connect(c, {
			tabId: 'leader',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
		});
		let follower!: ReturnType<typeof connect<typeof c.feeds>>;
		{
			using _add = stubGlobal('addEventListener', followerTarget.addEventListener.bind(followerTarget));
			using _rem = stubGlobal('removeEventListener', followerTarget.removeEventListener.bind(followerTarget));
			follower = connect(c, {
				tabId: 'follower',
				transport: recordingHttpTransport(server, {
					async onRequest(req) {
						if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
							snapshotCalls++;
							if (interceptNextRefresh) {
								interceptNextRefresh = false;
								// EDGE_CASE: server finishes finalizing & granting the snapshot BEFORE client cancels.
								const response = await server.fetch(req);
								refreshAbort.abort();
								return response;
							}
						}
						return undefined;
					}
				}),
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
		}
		const fw = follower.items({ board: 'x1' }).window();
		try {
			await expect.poll(() => leader.$client.role()).toBe('leader');
			await expect.poll(() => fw.status()).toBe('live');
			expect(snapshotCalls).toBe(1);

			interceptNextRefresh = true;
			await expect(fw.refresh(refreshAbort.signal)).rejects.toMatchObject({ _tag: 'Cancelled' });
			expect(snapshotCalls).toBe(2);

			followerTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
			await expect.poll(() => follower.$client.isConnected()).toBe(false);

			await publish({ id: 'r2', score: 2, title: 'offline-after-cancel' });

			followerTarget.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
			await expect.poll(() => fw.row('r2')?.title).toBe('offline-after-cancel');
			await expect.poll(() => fw.status()).toBe('live');
			expect(snapshotCalls).toBe(3);
		} finally {
			fw.dispose();
			follower.$client.dispose();
			leader.$client.dispose();
			server.dispose();
		}
	});

	it('stops writing snapshot chunks once the sink rejects a frame', async () => {
		const attempts: ServerWireFrame[] = [];
		const sink: ConnectionSink = {
			writeFrame(raw) {
				attempts.push(decodeServer(raw));
				return attempts.length < 2;
			},
			writeCoalescedDelta: () => false,
			writeHeartbeat: () => false,
			bufferedBytes: () => 0,
			close() {}
		};
		const frame: ResOkFrame = {
			t: 'res',
			reqId: 'read',
			ok: true,
			data: {
				items: Array.from({ length: 6 }, (_, i) => ({ id: `r${i}`, score: i, title: 'row' })),
				next: 'cursor'
			}
		};
		expect(await sendChunkedSnapshot(sink, frame, { maxChunkItems: 2 })).toBe(false);
		expect(attempts).toHaveLength(2);
		expect(attempts[0]).toMatchObject({ chunkId: 0, done: false });
		expect(attempts[1]).toMatchObject({ chunkId: 1, done: false });
	});
});

describe('Control batching and frame limits', () => {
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
			const orderedBoards = firstSubBatch!.flatMap((f) =>
				f.t === 'sub' ? (f.add ?? []).map((spec) => readBoardParam(spec.params)) : []
			);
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
		'splits oversized subResult responses within maxFrameBytes on %s preserving order, denials, and replay release',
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
					await expect.poll(() => wins.every((w, i) => i === 3 || w.status() === 'live')).toBe(true);

					if (kind === 'httpSse') {
						expect(controlStatuses.every((status) => status === 200)).toBe(true);
					} else {
						expect(serverSubResultBytes.length).toBeGreaterThan(1);
						for (const bytes of serverSubResultBytes) {
							expect(bytes).toBeLessThanOrEqual(limit);
						}
					}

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

	it('splits compound welcome manifests (20 cold opens) and reconnect manifests (8 live windows) without HTTP 413', async () => {
		const limit = 1024;
		const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit });
		const controlBodies: string[] = [];
		const controlStatuses: number[] = [];
		let streamOpens = 0;
		const transport = recordingHttpTransport(server, {
			controlBodies,
			controlStatuses,
			onRequest(req) {
				if (new URL(req.url).pathname.endsWith('/stream')) {
					streamOpens++;
				}
			}
		});
		const app = connect(c, { transport, multiTab: false });
		const coldWins = Array.from({ length: 20 }, (_, i) => app.items({ board: `cold-window-board-${i}` }).window());
		try {
			await expect.poll(() => coldWins.every((w) => w.status() === 'live'), { timeout: 3000 }).toBe(true);
			expect(controlStatuses.every((status) => status === 200)).toBe(true);
			for (const body of controlBodies) {
				expect(byteLengthUtf8(body)).toBeLessThanOrEqual(limit);
			}

			for (const w of coldWins.slice(8)) {
				w.dispose();
			}
			const liveWins = coldWins.slice(0, 8);
			await expect.poll(() => server.stats().router.subscriptions).toBe(8);

			const opensBefore = streamOpens;
			controlBodies.length = 0;
			controlStatuses.length = 0;
			app.$client.reconnect();
			await publish({ id: 'r2', score: 2, title: 'post-reconnect-live' }, 'cold-window-board-7');

			await expect.poll(() => streamOpens).toBeGreaterThan(opensBefore);
			await expect.poll(() => liveWins[7]!.row('r2')?.title, { timeout: 3000 }).toBe('post-reconnect-live');
			expect(controlStatuses.every((status) => status === 200)).toBe(true);
			for (const body of controlBodies) {
				expect(byteLengthUtf8(body)).toBeLessThanOrEqual(limit);
			}
		} finally {
			for (const w of coldWins) {
				w.dispose();
			}
			app.$client.dispose();
			server.dispose();
		}
	});

	it('strips oversized attachedRefs on reconnect to recover via snapshot and marks unsplittable bare specs non-live', async () => {
		{
			const limit = 1024;
			const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit, attachedCount: 25 });
			const controlBodies: string[] = [];
			const controlStatuses: number[] = [];
			const app = connect(c, {
				transport: recordingHttpTransport(server, { controlBodies, controlStatuses }),
				multiTab: false
			});
			const win = app.items({ board: 'attached-heavy' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				controlBodies.length = 0;
				controlStatuses.length = 0;

				app.$client.reconnect();
				await publish({ id: 'r2', score: 2, title: 'recovered-attached' }, 'attached-heavy');
				await expect.poll(() => win.row('r2')?.title, { timeout: 3000 }).toBe('recovered-attached');
				expect(win.status()).toBe('live');
				expect(controlStatuses.every((status) => status === 200)).toBe(true);
				for (const body of controlBodies) {
					expect(byteLengthUtf8(body)).toBeLessThanOrEqual(limit);
				}
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}

		// EDGE_CASE: an unsplittable bare SubAddSpec takes the window out of live without harming siblings.
		{
			const limit = 256;
			const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit });
			const controlStatuses: number[] = [];
			const app = connect(c, {
				transport: recordingHttpTransport(server, { controlStatuses }),
				multiTab: false
			});
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const okWin = app.items({ board: 'small' }).window();
				const hugeWin = app.items({ board: 'x'.repeat(400) }).window();
				try {
					await expect.poll(() => hugeWin.error()?._tag).toBe('Protocol');
					expect(hugeWin.status()).toBe('repairing');
					expect(app.$client.stats().lastError?._tag).toBe('Protocol');
					expect(app.$client.stats().reconnects).toBe(0);
					await expect.poll(() => okWin.status()).toBe('live');
					expect(controlStatuses.every((status) => status === 200)).toBe(true);
					await publish({ id: 'r2', score: 2, title: 'sibling-healthy' }, 'small');
					await expect.poll(() => okWin.row('r2')?.title).toBe('sibling-healthy');
				} finally {
					okWin.dispose();
					hugeWin.dispose();
				}
			} finally {
				app.$client.dispose();
				server.dispose();
			}
		}
	});

	it('allows exact maxFrameBytes WS follower actions and fails oversized follower actions immediately with rollback', async () => {
		const limit = 1024;
		const log = txLog();
		const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'init' }]]);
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
		const c = contract({ items });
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
							check() {},
							commit({ input, emit }) {
								const next: Row = { id: input.id, score: 1, title: input.title };
								rows.set(next.id, next);
								emit.upsert(next);
								return true;
							}
						}
					}
				}
			},
			{ log, authenticate: () => principal, limits: { maxFrameBytes: limit } }
		);
		const bus = createMemoryMultiTabBus();
		const sentBytes: number[] = [];
		const makeWs = (tabId: string) =>
			connect(c, {
				tabId,
				transport: wsTransport('ws://sync.test/ws', {
					createWebSocket: createTestSocket(server, {
						onClientFrame(frame) {
							if (frame.t === 'req' && frame.op === 'action') {
								sentBytes.push(byteLengthUtf8(encodeWireFrame(frame)));
							}
						}
					})
				}),
				multiTab: { port: bus.createTabPort(tabId), locks: bus.locks }
			});
		const leader = makeWs('lead');
		const follower = makeWs('foll');
		const fw = follower.items({ board: 'x1' }).window();
		try {
			await expect.poll(() => fw.status()).toBe('live');
			expect(leader.$client.role()).toBe('leader');
			expect(follower.$client.role()).toBe('follower');

			// EDGE_CASE: measure exact overhead with a short title so the second action hits exactly maxFrameBytes (1024).
			await follower.items({ board: 'x1' }).act.rename({ id: 'r1', title: 'probe' });
			const probeBytes = sentBytes.at(-1)!;
			// EDGE_CASE: reqId/mutationId lengths match ('foll.m2' vs 'foll.m1', both 1-digit indices).
			const exactTitle = 'a'.repeat(5 + (limit - probeBytes));
			await follower.items({ board: 'x1' }).act.rename({ id: 'r1', title: exactTitle });
			expect(sentBytes.at(-1)).toBe(limit);
			expect(fw.row('r1')?.title).toBe(exactTitle);

			const oversized = follower.items({ board: 'x1' }).act.rename({ id: 'r1', title: 'z'.repeat(1200) });
			await expect(oversized).rejects.toMatchObject({ _tag: 'Protocol' });
			expect(fw.row('r1')?.title).toBe(exactTitle);
			expect(follower.$client.stats().pendingActions).toBe(0);
		} finally {
			fw.dispose();
			follower.$client.dispose();
			leader.$client.dispose();
			server.dispose();
		}
	});

	it.each(['httpSse', 'ws'] as const)(
		'bounds oversized single subResult denial errors within maxFrameBytes on %s without 502 or disconnect',
		async (kind) => {
			const limit = 512;
			const { c, server, publish } = makeSimpleServer({
				maxFrameBytes: limit,
				denyBoard: 'denied-big',
				denyError: () =>
					syncError('Forbidden', `Denied: ${'z'.repeat(800)}`, {
						details: { blob: 'd'.repeat(1000) }
					})
			});
			const controlStatuses: number[] = [];
			const subResultBytes: number[] = [];
			const transport: SyncTransport =
				kind === 'httpSse'
					? recordingHttpTransport(server, { controlStatuses })
					: wsTransport('ws://sync.test/ws', {
							createWebSocket: createTestSocket(server, {
								onServerFrame(frame, bytes) {
									if (frame.t === 'subResult') {
										subResultBytes.push(bytes);
									}
								}
							})
						});
			const app = connect(c, { transport, multiTab: false });
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const okWin = app.items({ board: 'b-ok' }).window();
				const deniedWin = app.items({ board: 'denied-big' }).window();
				try {
					await expect.poll(() => deniedWin.status()).toBe('revoked');
					expect(deniedWin.error()?._tag).toBe('Forbidden');
					await expect.poll(() => okWin.status()).toBe('live');
					expect(app.$client.stats().reconnects).toBe(0);
					if (kind === 'httpSse') {
						expect(controlStatuses.every((status) => status === 200)).toBe(true);
					} else {
						expect(subResultBytes.length).toBeGreaterThanOrEqual(1);
						for (const bytes of subResultBytes) {
							expect(bytes).toBeLessThanOrEqual(limit);
						}
					}
					await publish({ id: 'r2', score: 2, title: 'sibling-after-bounded-denial' }, 'b-ok');
					await expect.poll(() => okWin.row('r2')?.title).toBe('sibling-after-bounded-denial');
				} finally {
					okWin.dispose();
					deniedWin.dispose();
				}
			} finally {
				app.$client.dispose();
				server.dispose();
			}
		}
	);

	it('oversized follower query fails with Protocol without revoking healthy sibling windows', async () => {
		interface FilterQuery extends JsonObject {
			readonly ids: readonly string[];
		}
		const queryCodec = defineCodec<FilterQuery>({ decode: (v) => v, encode: (v) => v });
		const c = contract({
			items: collection('items', {
				params: paramsCodec,
				query: queryCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			})
		});
		const log = txLog();
		const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'initial' }]]);
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: () => ({
						at: log.head(principal.tenantId),
						items: [...rows.values()],
						range: {},
						next: 'end'
					})
				}
			},
			{ log, authenticate: () => principal, limits: { maxFrameBytes: 512 } }
		);
		const bus = createMemoryMultiTabBus();
		const leader = connect(c, {
			tabId: 'leader',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
		});
		const follower = connect(c, {
			tabId: 'follower',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
		});
		const validWin = follower.items({ board: 'x1' }).window({ ids: ['ok'] });
		let oversizedWin: ReturnType<ReturnType<typeof follower.items>['window']> | undefined;
		try {
			await expect.poll(() => validWin.status()).toBe('live');
			expect(leader.$client.role()).toBe('leader');
			expect(follower.$client.role()).toBe('follower');
			expect(server.stats().router.subscriptions).toBe(1);

			oversizedWin = follower.items({ board: 'x1' }).window({
				ids: Array.from({ length: 30 }, () => crypto.randomUUID())
			});
			await expect.poll(() => oversizedWin!.error()?._tag).toBe('Protocol');

			expect(validWin.status()).toBe('live');
			expect(validWin.row('r1')?.title).toBe('initial');
			expect(server.stats().router.subscriptions).toBe(1);

			const next: Row = { id: 'r2', score: 2, title: 'still-live' };
			rows.set(next.id, next);
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				emit.upsert(next);
			});
			await expect.poll(() => validWin.row('r2')?.title).toBe('still-live');
		} finally {
			oversizedWin?.dispose();
			validWin.dispose();
			follower.$client.dispose();
			leader.$client.dispose();
			server.dispose();
		}
	});

	it('1 MiB WS follower action fails immediately with Protocol and rolls back with zero forwards', async () => {
		const inputCodec = defineCodec<{ readonly id: string; readonly title: string }>({
			decode: (v) => v,
			encode: (v) => v
		});
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id],
			actions: (action) => ({
				rename: action({
					input: inputCodec,
					apply: (tx, input) => tx.patch(input.id, { title: input.title })
				})
			})
		});
		const c = contract({ items });
		const log = txLog();
		const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'initial' }]]);
		let commits = 0;
		let forwardedActions = 0;
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: () => ({
						at: log.head(principal.tenantId),
						items: [...rows.values()],
						range: {},
						next: 'end'
					}),
					actions: {
						rename: {
							check: () => {},
							commit: ({ input, emit }) => {
								commits++;
								const updated = { ...rows.get(input.id)!, title: input.title };
								rows.set(input.id, updated);
								emit.upsert(updated);
							}
						}
					}
				}
			},
			{ log, authenticate: () => principal, limits: { maxFrameBytes: DEFAULT_MAX_FRAME_BYTES } }
		);
		const bus = createMemoryMultiTabBus();
		const makeWs = () =>
			wsTransport('ws://sync.test/ws', {
				createWebSocket: createTestSocket(server, {
					onClientFrame: (frame) => {
						if (frame.t === 'req' && frame.op === 'action') {
							forwardedActions++;
						}
					}
				})
			});
		const leader = connect(c, {
			tabId: 'leader',
			transport: makeWs(),
			multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
		});
		const follower = connect(c, {
			tabId: 'follower',
			transport: makeWs(),
			multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
		});
		const fw = follower.items({ board: 'x1' }).window();
		try {
			await expect.poll(() => fw.status()).toBe('live');
			expect(leader.$client.role()).toBe('leader');
			expect(follower.$client.role()).toBe('follower');

			// EDGE_CASE: 1 MiB text input + JSON frame envelope exceeds the 1 MiB negotiated maxFrameBytes.
			await expect(
				follower.items({ board: 'x1' }).act.rename({ id: 'r1', title: 'x'.repeat(1024 * 1024) })
			).rejects.toMatchObject({ _tag: 'Protocol', retryable: false });

			expect(fw.row('r1')?.title).toBe('initial');
			expect(forwardedActions).toBe(0);
			expect(commits).toBe(0);
			expect(follower.$client.stats().pendingActions).toBe(0);
		} finally {
			fw.dispose();
			follower.$client.dispose();
			leader.$client.dispose();
			server.dispose();
		}
	});
});

describe('WebSocket connections and concurrent reads', () => {
	it('allows 32 concurrent WS reads, rejects 33rd with RateLimited, and never HOL-blocks reads behind a gated slow sub', async () => {
		const log = txLog();
		const feed = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (row) => row.id,
			sort: (row) => [row.score, row.id]
		});
		const c = contract({ items: feed });
		const snapGate = gate();
		const slowSubEntered = gate();
		const slowSubGate = gate();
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

			// EDGE_CASE: non-HOL: start gated slow sub, send snapshot req -> snapshot completes while slow sub is still blocked.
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

	it('preserves legacy WebSocket URLs by default and with upgradeHello: false, even with multiTab + principalKey', async () => {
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
					upgradeHello,
					createWebSocket: createTestSocket(server, {
						useUpgradeHello: true,
						onUrl: (url) => {
							capturedUrl = url;
						},
						onClientFrame: (frame) => sentFrames.push(frame)
					})
				})
			});
			const win = app.items({ board: 'x1' }).window();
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

	it('namespaces upgradeHello under _sr_*, preserves app params/URLs/fragments, and ignores plain WS query params', async () => {
		const { c, server } = makeSimpleServer();
		try {
			expect(readUpgradeHello('/ws?clientId=mobile&term=summer&maxFrameBytes=4096&v=99')).toBeUndefined();
			expect(() =>
				readUpgradeHello(`/ws?${UPGRADE_HELLO_MARKER}=1&${UPGRADE_HELLO_PREFIX}v=${PROTOCOL_VERSION}`)
			).toThrowError(/Expected hello/i);
			expect(() => readUpgradeHello(`ws://sync.test/ws?${UPGRADE_HELLO_MARKER}=1&token=1`)).toThrowError(
				/Expected hello/i
			);
			expect(() => readUpgradeHello(`ws://sync.test/ws?${UPGRADE_HELLO_PREFIX}v=1&token=1`)).toThrowError(
				/Expected hello/i
			);

			const cases = [
				{ input: '//sync.example.test/api/ws', prefix: '//sync.example.test/api/ws?' },
				{ input: './ws?auth=x', prefix: './ws?auth=x&' },
				{ input: '../ws#frag', prefix: '../ws?', suffix: '#frag' },
				{
					input: 'ws://sync.test/ws?sig=a+b%2Fc',
					prefix: 'ws://sync.test/ws?sig=a+b%2Fc&'
				},
				{
					input: 'ws://sync.test/ws?v=99&clientId=mobile&term=summer&maxFrameBytes=4096',
					prefix: 'ws://sync.test/ws?v=99&clientId=mobile&term=summer&maxFrameBytes=4096&'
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
				const win = app.items({ board: 'x1' }).window();
				try {
					await expect.poll(() => win.status()).toBe('live');
					expect(capturedUrl.startsWith(item.prefix)).toBe(true);
					expect(capturedUrl).toContain(`${UPGRADE_HELLO_MARKER}=1`);
					if ('suffix' in item) {
						expect(capturedUrl.endsWith(item.suffix)).toBe(true);
					}
					expect(frames.filter((f) => f.t === 'hello')).toHaveLength(0);
					expect(readUpgradeHello(capturedUrl)).toBeDefined();
				} finally {
					win.dispose();
					app.$client.dispose();
				}
			}

			const reservedTransport = wsTransport(`ws://sync.test/ws?${UPGRADE_HELLO_MARKER}=1&token=1`, {
				upgradeHello: true,
				createWebSocket: createTestSocket(server, { useUpgradeHello: true })
			});
			expect(() =>
				reservedTransport.connectStream(
					{
						t: 'hello',
						v: PROTOCOL_VERSION,
						clientId: 'c1',
						contractVersion: c.version,
						term: 1
					},
					{ onOpen: () => {}, onLine: () => {}, onClose: () => {} }
				)
			).toThrowError(/reserved/i);

			const upgradeHello = readUpgradeHello(
				`/ws?${UPGRADE_HELLO_MARKER}=1&${UPGRADE_HELLO_PREFIX}v=${PROTOCOL_VERSION}&${UPGRADE_HELLO_PREFIX}clientId=dup&${UPGRADE_HELLO_PREFIX}contractVersion=${encodeURIComponent(c.version)}&${UPGRADE_HELLO_PREFIX}term=1`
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
				`/ws?${UPGRADE_HELLO_MARKER}=1&${UPGRADE_HELLO_PREFIX}v=${PROTOCOL_VERSION}&${UPGRADE_HELLO_PREFIX}clientId=race&${UPGRADE_HELLO_PREFIX}contractVersion=${encodeURIComponent(c.version)}&${UPGRADE_HELLO_PREFIX}term=1`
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

	it('joins array-valued Node headers like Headers before parsing an upgrade hello', () => {
		const fromArrays = readUpgradeHello('/ws', {
			'x-sync-client-id': ['mobile', 'tab-1'],
			'x-sync-contract-version': ['v1', 'beta'],
			'x-sync-term': ['7']
		});
		expect(fromArrays).toEqual(
			readUpgradeHello('/ws', {
				'x-sync-client-id': 'mobile, tab-1',
				'x-sync-contract-version': 'v1, beta',
				'x-sync-term': '7'
			})
		);
		expect(fromArrays).toEqual(
			readUpgradeHello(
				'/ws',
				new Headers([
					['x-sync-client-id', 'mobile'],
					['x-sync-client-id', 'tab-1'],
					['x-sync-contract-version', 'v1'],
					['x-sync-contract-version', 'beta'],
					['x-sync-term', '7']
				])
			)
		);
		expect(fromArrays).toMatchObject({ clientId: 'mobile, tab-1', contractVersion: 'v1, beta', term: 7 });
	});

	it('restore reports a sub that now denies access as revoked, with no subResult', async () => {
		const { c, server } = makeSimpleServer({ denyBoard: 'locked' });
		const { session, hello, sent } = attachRestorable(server, c.version);
		try {
			await session.restore(hello, [{ subId: 's1', gen: 2, feed: 'items', params: { board: 'locked' } }]);
			expect(sent).toEqual([
				{
					t: 'revoked',
					subId: 's1',
					gen: 2,
					scope: makeScopeKey('items', { board: 'locked' }),
					reason: 'denied locked'
				}
			]);
		} finally {
			session.onClose();
			server.dispose();
		}
	});

	it('restore resumes a sub at the current cut without revoking it and delivers later commits', async () => {
		const { c, log, server, publish } = makeSimpleServer();
		const { session, hello, sent, deltas } = attachRestorable(server, c.version);
		try {
			await session.restore(hello, [
				{
					subId: 's1',
					gen: 1,
					feed: 'items',
					params: { board: 'x1' },
					at: log.head(principal.tenantId),
					epoch: log.epoch
				}
			]);
			expect(sent).toEqual([]);
			await publish({ id: 'r2', score: 2, title: 'after-restore' });
			await expect.poll(() => deltas.some((json) => json.includes('after-restore'))).toBe(true);
			expect(sent).toEqual([]);
		} finally {
			session.onClose();
			server.dispose();
		}
	});

	it('restore resets a sub whose cursor belongs to an earlier log epoch with reason gap', async () => {
		const { c, server } = makeSimpleServer();
		const { session, hello, sent } = attachRestorable(server, c.version);
		try {
			await session.restore(hello, [
				{ subId: 's1', gen: 3, feed: 'items', params: { board: 'x1' }, at: 0, epoch: 'previous-log-epoch' }
			]);
			expect(sent).toEqual([{ t: 'reset', subId: 's1', gen: 3, reason: 'gap' }]);
		} finally {
			session.onClose();
			server.dispose();
		}
	});
});

describe('Follower sessions', () => {
	it('silent follower heartbeat expiry re-establishes session and subscriptions on recovery', async () => {
		const { c, server, publish } = makeSimpleServer();
		const bus = createMemoryMultiTabBus();
		const rawFollowerPort = bus.createTabPort('follower');
		let suppressOutgoing = false;
		const followerPort = {
			send(message: string) {
				if (!suppressOutgoing) {
					rawFollowerPort.send(message);
				}
			},
			onMessage: (listener: (message: string) => void) => rawFollowerPort.onMessage(listener),
			dispose: () => rawFollowerPort.dispose()
		};
		const leader = connect(c, {
			tabId: 'leader',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			multiTab: {
				port: bus.createTabPort('leader'),
				locks: bus.locks,
				staleLeaderTimeoutMs: 120
			}
		});
		const follower = connect(c, {
			tabId: 'follower',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			multiTab: {
				port: followerPort,
				locks: bus.locks,
				staleLeaderTimeoutMs: 120
			}
		});
		const fw = follower.items({ board: 'x1' }).window();
		try {
			await expect.poll(() => leader.$client.role()).toBe('leader');
			await expect.poll(() => fw.status()).toBe('live');
			expect(server.stats().router.subscriptions).toBe(1);
			const initialTerm = leader.$client.term();

			// EDGE_CASE: silently stall follower outgoing messages without any pagehide event until leader expires it.
			suppressOutgoing = true;
			await expect.poll(() => server.stats().router.subscriptions).toBe(0);

			await publish({ id: 'r2', score: 2, title: 'missed-while-silent' });

			// EDGE_CASE: restoring follower heartbeats: leader term is unchanged, yet follower must reset & re-register.
			suppressOutgoing = false;
			await expect.poll(() => server.stats().router.subscriptions).toBe(1);
			expect(leader.$client.term()).toBe(initialTerm);
			await expect.poll(() => fw.row('r2')?.title).toBe('missed-while-silent');

			await publish({ id: 'r3', score: 3, title: 'after-recovery' });
			await expect.poll(() => fw.row('r3')?.title).toBe('after-recovery');
		} finally {
			fw.dispose();
			follower.$client.dispose();
			leader.$client.dispose();
			server.dispose();
		}
	});

	it('normally disposing 120 tabs leaves 0 expired tab identifiers on remaining leader and follower', async () => {
		const bus = createMemoryMultiTabBus();
		const leaderPort = bus.createTabPort('leader');
		const resetTargets: string[] = [];
		const inspectedLeaderPort = {
			send(message: string) {
				if (message.startsWith('C\t')) {
					// SAFETY: JSON.parse returns any; the test reads only the optional type and target fields of these messages.
					const parsed = JSON.parse(message.slice(2)) as { type?: string; target?: string };
					if (parsed.type === 'reset_session' && parsed.target) {
						resetTargets.push(parsed.target);
					}
				}
				leaderPort.send(message);
			},
			onMessage: (listener: (msg: string) => void) => leaderPort.onMessage(listener),
			dispose: () => leaderPort.dispose()
		};
		const leader = new TransportLeader({
			tabId: 'leader',
			channelName: 'expired-tabs-test',
			port: inspectedLeaderPort,
			locks: bus.locks,
			staleLeaderTimeoutMs: 6000
		});
		const follower = new TransportLeader({
			tabId: 'follower',
			channelName: 'expired-tabs-test',
			port: bus.createTabPort('follower'),
			locks: bus.locks,
			staleLeaderTimeoutMs: 6000
		});
		try {
			leader.start();
			follower.start();
			await expect.poll(() => leader.role).toBe('leader');

			for (let i = 0; i < 120; i++) {
				const tabId = `ephemeral-${i}`;
				const temp = new TransportLeader({
					tabId,
					channelName: 'expired-tabs-test',
					port: bus.createTabPort(tabId),
					locks: bus.locks,
					staleLeaderTimeoutMs: 6000
				});
				temp.start();
				temp.dispose();
			}

			// EDGE_CASE: if ANY normally closed tab entered #expiredTabs, a same-term ping from that tabId would trigger reset_session.
			const probePort = bus.createTabPort('probe');
			try {
				for (let i = 0; i < 120; i++) {
					probePort.send(`C\t${JSON.stringify({ type: 'ping', tab: `ephemeral-${i}`, term: leader.term })}`);
				}
				await new Promise((resolve) => setTimeout(resolve, 20));
				expect(resetTargets).toEqual([]);
			} finally {
				probePort.dispose();
			}
		} finally {
			follower.dispose();
			leader.dispose();
		}
	});
});

describe('Wire compatibility', () => {
	it('3.3.0 clients (omitting cutGrant) open and refresh replay: false feeds in 1 snapshot over both HTTP/SSE and WebSocket', async () => {
		let snapshotCalls = 0;
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id],
			replay: false
		});
		const c = contract({ items });
		const log = txLog();
		const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'v0' }]]);
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: () => {
						snapshotCalls++;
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

		const stripSubCutGrant = (frames: readonly ClientWireFrame[]): readonly ClientWireFrame[] =>
			frames.map((frame) =>
				frame.t === 'sub' && frame.add
					? { ...frame, add: frame.add.map(({ cutGrant: _cg, ...rest }) => rest) }
					: frame
			);
		const stripCutOffered = (res: ResFrame): ResFrame => {
			if (!res.ok) {
				return res;
			}
			const { cutOffered: _co, cutGrant: _cg, ...rest } = res;
			return rest;
		};
		const asLegacyTransport = (inner: SyncTransport): SyncTransport => ({
			kind: inner.kind,
			responseLimits: inner.responseLimits,
			connectStream(hello, handlers) {
				const conn = inner.connectStream(hello, handlers);
				return {
					sendControl: (frames) => conn.sendControl(stripSubCutGrant(frames)),
					close: () => conn.close()
				};
			},
			snapshot: async (req, signal) => {
				const { cutGrant: _cg, ...legacyReq } = req;
				return stripCutOffered(await inner.snapshot(legacyReq, signal));
			},
			action: (req, signal) => inner.action(req, signal),
			jobStatus: (req, signal) => inner.jobStatus(req, signal)
		});

		try {
			snapshotCalls = 0;
			const sseApp = connect(c, {
				multiTab: false,
				transport: asLegacyTransport(
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
				)
			});
			const sseWin = sseApp.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => sseWin.status()).toBe('live');
				expect(snapshotCalls).toBe(1);
				expect(sseWin.row('r1')?.title).toBe('v0');

				const v1: Row = { id: 'r1', score: 1, title: 'v1' };
				rows.set('r1', v1);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert(v1);
				});
				await expect.poll(() => sseWin.row('r1')?.title).toBe('v1');

				await sseWin.refresh();
				await expect.poll(() => sseWin.status()).toBe('live');
				expect(snapshotCalls).toBe(2);
			} finally {
				sseWin.dispose();
				sseApp.$client.dispose();
			}

			snapshotCalls = 0;
			const wsApp = connect(c, {
				multiTab: false,
				transport: asLegacyTransport(
					wsTransport('ws://sync.test/ws', { createWebSocket: createTestSocket(server) })
				)
			});
			const wsWin = wsApp.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => wsWin.status()).toBe('live');
				expect(snapshotCalls).toBe(1);
				expect(wsWin.row('r1')?.title).toBe('v1');

				const v2: Row = { id: 'r1', score: 1, title: 'v2' };
				rows.set('r1', v2);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert(v2);
				});
				await expect.poll(() => wsWin.row('r1')?.title).toBe('v2');

				await wsWin.refresh();
				await expect.poll(() => wsWin.status()).toBe('live');
				expect(snapshotCalls).toBe(2);
			} finally {
				wsWin.dispose();
				wsApp.$client.dispose();
			}
		} finally {
			server.dispose();
		}
	});

	it('a 3.3.0 follower omitting cutGrant opens and refreshes replay: false feeds in 1 snapshot over HTTP/SSE and WebSocket', async () => {
		let snapshotCalls = 0;
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id],
			replay: false
		});
		const c = contract({ items });
		const log = txLog();
		const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'v0' }]]);
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: () => {
						snapshotCalls++;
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

		const stripCutOffered = (res: ResFrame): ResFrame => {
			if (!res.ok) {
				return res;
			}
			const { cutOffered: _co, cutGrant: _cg, ...rest } = res;
			return rest;
		};
		const asLegacyFollowerPort = (
			rawPort: ReturnType<ReturnType<typeof createMemoryMultiTabBus>['createTabPort']>
		) => ({
			send(message: string) {
				if (message.startsWith('C\t')) {
					// SAFETY: JSON.parse returns any; this stub only receives the envelopes the client encodes, shaped as declared here.
					const envelope = JSON.parse(message.slice(2)) as {
						readonly type?: string;
						readonly raw?: string;
						readonly [k: string]: unknown;
					};
					if ((envelope.type === 'sub' || envelope.type === 'req') && typeof envelope.raw === 'string') {
						// SAFETY: envelope.raw is a serialized wire frame, which is always a JSON object.
						const frame = JSON.parse(envelope.raw) as Record<string, unknown>;
						if (frame.t === 'sub' && Array.isArray(frame.add)) {
							frame.add = frame.add.map((spec: Record<string, unknown>) => {
								const { cutGrant: _cg, ...rest } = spec;
								return rest;
							});
							rawPort.send(`C\t${JSON.stringify({ ...envelope, raw: JSON.stringify(frame) })}`);
							return;
						}
						if (frame.t === 'req' && frame.op === 'snapshot') {
							const { cutGrant: _cg, ...rest } = frame;
							rawPort.send(`C\t${JSON.stringify({ ...envelope, raw: JSON.stringify(rest) })}`);
							return;
						}
					}
				}
				rawPort.send(message);
			},
			onMessage(listener: (msg: string) => void) {
				return rawPort.onMessage((msg) => {
					if (msg.startsWith('L\t')) {
						const tabEnd = msg.indexOf('\t', msg.indexOf('\t', 2) + 1);
						if (tabEnd > 0) {
							const payload = msg.slice(tabEnd + 1);
							if (payload.startsWith('{"t":"res",')) {
								// SAFETY: payload starts with the res-frame prefix checked above, so it parses to a ResFrame.
								const frame = JSON.parse(payload) as ResFrame;
								listener(`${msg.slice(0, tabEnd + 1)}${JSON.stringify(stripCutOffered(frame))}`);
								return;
							}
						}
					}
					listener(msg);
				});
			},
			dispose: () => rawPort.dispose()
		});
		const asLegacySnapshotTransport = (inner: SyncTransport): SyncTransport => ({
			kind: inner.kind,
			responseLimits: inner.responseLimits,
			connectStream: (hello, handlers) => inner.connectStream(hello, handlers),
			snapshot: async (req, signal) => {
				const { cutGrant: _cg, ...legacyReq } = req;
				return stripCutOffered(await inner.snapshot(legacyReq, signal));
			},
			action: (req, signal) => inner.action(req, signal),
			jobStatus: (req, signal) => inner.jobStatus(req, signal)
		});

		try {
			for (const mode of ['httpSse', 'ws'] as const) {
				snapshotCalls = 0;
				const bus = createMemoryMultiTabBus();
				const makeTransport = () =>
					mode === 'httpSse'
						? httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
						: wsTransport('ws://sync.test/ws', { createWebSocket: createTestSocket(server) });
				const leader = connect(c, {
					tabId: `leader-${mode}`,
					transport: makeTransport(),
					multiTab: { port: bus.createTabPort(`leader-${mode}`), locks: bus.locks }
				});
				const legacyFollower = connect(c, {
					tabId: `legacy-follower-${mode}`,
					transport: asLegacySnapshotTransport(makeTransport()),
					multiTab: {
						port: asLegacyFollowerPort(bus.createTabPort(`legacy-follower-${mode}`)),
						locks: bus.locks
					}
				});
				const lw = leader.items({ board: 'x1' }).window();
				const fw = legacyFollower.items({ board: 'x2' }).window();
				try {
					await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
					expect(leader.$client.role()).toBe('leader');
					expect(legacyFollower.$client.role()).toBe('follower');
					expect(snapshotCalls).toBe(2);

					const vNext: Row = { id: 'r1', score: 1, title: `live-${mode}` };
					rows.set('r1', vNext);
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x2' } }, (emit) => {
						emit.upsert(vNext);
					});
					await expect.poll(() => fw.row('r1')?.title).toBe(`live-${mode}`);

					await fw.refresh();
					await expect.poll(() => fw.status()).toBe('live');
					expect(snapshotCalls).toBe(3);

					await lw.refresh();
					await expect.poll(() => lw.status()).toBe('live');
					expect(snapshotCalls).toBe(4);
				} finally {
					lw.dispose();
					fw.dispose();
					leader.$client.dispose();
					legacyFollower.$client.dispose();
				}
			}
		} finally {
			server.dispose();
		}
	});
});
