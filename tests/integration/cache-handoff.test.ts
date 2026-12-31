import { Effect } from 'effect';
import { describe, expect, it, vi } from 'vite-plus/test';

import {
	connect,
	createBroadcastChannelPort,
	createMemoryMultiTabBus,
	httpSseTransport,
	memoryCacheAdapter,
	wsTransport
} from '../../src/client/core.ts';
import type { CacheAdapter } from '../../src/client/core.ts';
import { collection, contract, defineCodec, lens } from '../../src/contract/index.ts';
import { ClientKernel } from '../../src/core/client-kernel.ts';
import { TransportLeader } from '../../src/core/leader.ts';
import { serveEffect } from '../../src/server/effect.ts';
import {
	createMemoryTxLogAdapter,
	makeSourceScope,
	memoryLog,
	serve,
	ServerKernel,
	txLog
} from '../../src/server/index.ts';
import type { SyncLog, SyncServer, TxLogStorageAdapter } from '../../src/server/index.ts';
import type { JsonValue } from '../../src/shared/index.ts';
import {
	base,
	principal,
	rowCodec,
	paramsCodec,
	gate,
	readRowTitle,
	TestPageTransitionEvent,
	stubGlobal,
	createTestSocket,
	countingCache,
	makeSimpleServer,
	makeMetaServer
} from './helpers/integration-fixtures.ts';
import type { Row } from './helpers/integration-fixtures.ts';

function createAsyncMultiTabBus() {
	const baseBus = createMemoryMultiTabBus();
	return {
		createTabPort(tabId: string) {
			const raw = baseBus.createTabPort(tabId);
			return {
				send(message: string) {
					setTimeout(() => raw.send(message), 0);
				},
				onMessage(listener: (message: string) => void) {
					return raw.onMessage((message) => {
						setTimeout(() => listener(message), 0);
					});
				},
				dispose() {
					setTimeout(() => raw.dispose(), 0);
				}
			};
		},
		locks: {
			request(
				name: string,
				options: {
					readonly steal?: boolean;
					readonly ifAvailable?: boolean;
					readonly signal?: AbortSignal;
				},
				callback: (acquired: boolean) => Promise<void>
			) {
				return baseBus.locks.request(name, options, async (acquired) => {
					await new Promise((resolve) => setTimeout(resolve, 0));
					await callback(acquired);
				});
			}
		}
	};
}

describe('Cache scheduling and teardown', () => {
	it('writes snapshots immediately, debounces live deltas, flushes on visibilitychange/pagehide/dispose, and avoids duplicate multi-tab writes', async () => {
		const { c, log, server, publish } = makeSimpleServer();

		const c1 = countingCache();
		const app = connect(c, {
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache: c1.cache,
			cacheSaveDebounceMs: 120,
			multiTab: false
		});
		const win = app.items({ board: 'x1' }).window();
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
				const visWin = visApp.items({ board: 'x1' }).window();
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

		const baseHead = log.head(principal.tenantId);
		const winTarget = new EventTarget();
		const bus = createMemoryMultiTabBus();
		const sharedStore = memoryCacheAdapter();
		const leaderCache = countingCache(sharedStore);
		const followerCache = countingCache(sharedStore);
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
		const lw = leader.items({ board: 'x1' }).window();
		const fw = follower.items({ board: 'x1' }).window();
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
			await publish({ id: 'r1', score: 101, title: 'after-promotion' });
			await expect.poll(() => fw.row('r1')?.title).toBe('after-promotion');
			await expect.poll(() => followerCache.checkpoints()).toEqual([baseHead + 2]);
			expect(leaderCache.checkpoints()).toEqual([baseHead, baseHead + 1]);
			expect(followerCache.writes()).toBe(1);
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
		const firstWrite = gate();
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
		const win = app.items({ board: 'x1' }).window();
		try {
			await expect.poll(() => win.status()).toBe('live');
			await expect.poll(() => counted.attemptedCheckpoints()).toEqual([0]);

			await publish({ id: 'r1', score: 2, title: 'v2' });
			await expect.poll(() => win.row('r1')?.title).toBe('v2');
			winTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));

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

	it('persists debounced and queued checkpoints on window disposal alone, window+client disposal, and behind blocked writes', async () => {
		for (const disposeClient of [false, true]) {
			const { c, server, publish } = makeSimpleServer();
			const counted = countingCache();
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 5000,
				multiTab: false
			});
			const win = app.items({ board: 'x1' }).window();
			let disposedWin = false;
			let disposedApp = false;
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => counted.checkpoints()).toEqual([0]);
				await publish({ id: 'r1', score: 2, title: 'delta-1' });
				await expect.poll(() => win.row('r1')?.title).toBe('delta-1');
				win.dispose();
				disposedWin = true;
				if (disposeClient) {
					app.$client.dispose();
					disposedApp = true;
				}
				await expect.poll(() => counted.checkpoints()).toEqual([0, 1]);
			} finally {
				if (!disposedWin) {
					win.dispose();
				}
				if (!disposedApp) {
					app.$client.dispose();
				}
				server.dispose();
			}
		}

		// EDGE_CASE: Write #1 is still blocked when the visibilitychange flush queues a save, and win.dispose() runs before Write #1 releases.
		const { c, server, publish } = makeSimpleServer();
		const firstWrite = gate();
		const counted = countingCache(memoryCacheAdapter(), {
			async beforeSave(_key, _record, callIndex) {
				if (callIndex === 1) {
					await firstWrite.promise;
				}
			}
		});
		const visTarget = new EventTarget();
		let visState: DocumentVisibilityState = 'visible';
		let app!: ReturnType<typeof connect<typeof c.feeds>>;
		using _doc = stubGlobal('document', {
			get visibilityState() {
				return visState;
			},
			hasFocus: () => true,
			addEventListener: visTarget.addEventListener.bind(visTarget),
			removeEventListener: visTarget.removeEventListener.bind(visTarget)
		});
		app = connect(c, {
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache: counted.cache,
			cacheSaveDebounceMs: 5000,
			multiTab: false
		});
		const win = app.items({ board: 'x1' }).window();
		let disposedWin = false;
		try {
			await expect.poll(() => win.status()).toBe('live');
			await expect.poll(() => counted.attemptedCheckpoints()).toEqual([0]);
			await publish({ id: 'r1', score: 2, title: 'queued-before-dispose' });
			await expect.poll(() => win.row('r1')?.title).toBe('queued-before-dispose');
			visState = 'hidden';
			visTarget.dispatchEvent(new Event('visibilitychange'));
			win.dispose();
			disposedWin = true;
			firstWrite.resolve();
			await expect.poll(() => counted.checkpoints()).toEqual([0, 1]);
		} finally {
			firstWrite.resolve();
			if (!disposedWin) {
				win.dispose();
			}
			app.$client.dispose();
			server.dispose();
		}
	});

	it('multiTab: true persists extend() and publish() after dispose() + clearAll() + reopen', async () => {
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id]
		});
		const c = contract({ items });
		const log = txLog();
		const rows = new Map<string, Row>([
			['1', { id: '1', score: 1, title: 'old' }],
			['2', { id: '2', score: 2, title: 'two' }]
		]);
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: ({ limit, after }) => {
						const list = [...rows.values()];
						const start = after ? Number(after) : 0;
						const size = limit ?? 1;
						const page = list.slice(start, start + size);
						const next = start + size < list.length ? String(start + size) : 'end';
						return { at: log.head(principal.tenantId), items: page, range: {}, next };
					}
				}
			},
			{ log, authenticate: () => principal }
		);
		const bus = createMemoryMultiTabBus();
		const store = memoryCacheAdapter();
		const accepted: number[] = [];
		let savedKey = '';
		const cache: CacheAdapter = {
			...store,
			async saveAtomic(key, record, expected, permit) {
				savedKey = key;
				const ok = await store.saveAtomic(key, record, expected, permit);
				if (ok) {
					accepted.push(record.checkpoint);
				}
				return ok;
			}
		};
		const app = connect(c, {
			tabId: 'a',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache,
			cacheSaveDebounceMs: 10,
			multiTab: { port: bus.createTabPort('a'), locks: bus.locks }
		});
		let x: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
		let y: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
		let z: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
		try {
			x = app.items({ board: 'x1' }).window({ limit: 1 });
			await expect.poll(() => x!.status()).toBe('live');
			await expect.poll(() => accepted).toEqual([0]);
			x.dispose();

			await store.clearAll();
			expect(await store.load(savedKey)).toBeUndefined();

			y = app.items({ board: 'x1' }).window({ limit: 1 });
			await expect.poll(() => y!.status()).toBe('live');
			await expect.poll(() => accepted).toEqual([0, 0]);

			await y.extend();
			expect(y.ids()).toEqual(['1', '2']);
			await expect.poll(async () => (await store.load(savedKey))?.ids).toEqual(['1', '2']);

			const updated: Row = { id: '1', score: 1, title: 'new' };
			rows.set('1', updated);
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				emit.upsert(updated);
			});
			await expect.poll(() => y!.row('1')?.title).toBe('new');
			await expect.poll(async () => (await store.load(savedKey))?.checkpoint).toBe(1);
			const cached = await store.load(savedKey);
			expect(cached?.ids).toEqual(['1', '2']);
			expect(readRowTitle(cached?.rows['1']?.row)).toBe('new');
			expect(accepted).toEqual([0, 0, 0, 1]);
			y.dispose();

			z = app.items({ board: 'x1' }).window({ limit: 1 });
			await expect.poll(() => z!.status()).toBe('live');
			expect(z.ids()).toEqual(['1', '2']);
			expect(z.row('1')?.title).toBe('new');
		} finally {
			x?.dispose();
			y?.dispose();
			z?.dispose();
			app.$client.dispose();
			server.dispose();
		}
	});

	it('hydrates normal cache hits with exactly 1 storage read', async () => {
		for (const withReadForOpen of [true, false] as const) {
			for (const multi of [false, true] as const) {
				const { c, server } = makeMetaServer('seed');
				const inner = memoryCacheAdapter();
				let reads = 0;
				let saves = 0;
				const adapter: CacheAdapter = {
					load: async (key) => {
						reads++;
						return inner.load(key);
					},
					saveAtomic: async (key, rec, ver, permit) => {
						const ok = await inner.saveAtomic(key, rec, ver, permit);
						if (ok) {
							saves++;
						}
						return ok;
					},
					delete: (key) => inner.delete(key),
					clearAll: () => inner.clearAll(),
					...(withReadForOpen
						? {
								readForOpen: async (key, id) => {
									reads++;
									return inner.readForOpen!(key, id);
								}
							}
						: {})
				};
				let gateNetwork = false;
				const releaseNetwork = gate();
				const makeApp = (tabId: string) => {
					const bus = createMemoryMultiTabBus();
					return connect(c, {
						tabId,
						multiTab: multi
							? {
									channelName: `cache-hit-reads-${tabId}-${String(withReadForOpen)}`,
									port: bus.createTabPort(tabId),
									locks: bus.locks
								}
							: false,
						transport: httpSseTransport(base, {
							fetch: async (i, init) => {
								if (gateNetwork) {
									await releaseNetwork.promise;
								}
								return server.fetch(new Request(i, init));
							}
						}),
						cache: adapter,
						cacheSaveDebounceMs: 10
					});
				};
				const seedApp = makeApp('seed');
				const seedWin = seedApp.items({ board: 'x1' }).window();
				try {
					await expect.poll(() => seedWin.status() === 'live' && saves === 1).toBe(true);
					seedWin.dispose();
					seedApp.$client.dispose();

					reads = 0;
					gateNetwork = true;
					const openApp = makeApp('opener');
					const openWin = openApp.items({ board: 'x1' }).window();
					try {
						await expect.poll(() => openWin.dataState()).toBe('cached');
						expect(openWin.meta()).toBe('seed');
						expect(reads).toBe(1);
						releaseNetwork.resolve();
						await expect.poll(() => openWin.status()).toBe('live');
						expect(openWin.meta()).toBe('seed');
					} finally {
						releaseNetwork.resolve();
						openWin.dispose();
						openApp.$client.dispose();
					}
				} finally {
					releaseNetwork.resolve();
					seedWin.dispose();
					seedApp.$client.dispose();
					server.dispose();
				}
			}
		}
	}, 15_000);
});

describe('Multi-tab cache ownership and handoff', () => {
	it('handles follower-only persistence, bfcache pageshow recovery, ownership transfer cancellation, and cache-incapable followers', async () => {
		const hasBoard = (key: string, board: string) => {
			const parsed: unknown = JSON.parse(key);
			return Array.isArray(parsed) && typeof parsed[1] === 'string' && parsed[1].includes(`"board":"${board}"`);
		};
		const countB = (counter: ReturnType<typeof countingCache>) => {
			let count = 0;
			for (const key of counter.keys()) {
				if (hasBoard(key, 'B')) {
					count++;
				}
			}
			return count;
		};

		{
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

				await expect.poll(() => leaderCount.writes()).toBeGreaterThanOrEqual(2);
				await expect.poll(() => countB(f1Count) + countB(f2Count)).toBeGreaterThanOrEqual(2);
				expect(f1Count.keys().some((key) => hasBoard(key, 'A'))).toBe(false);
				expect(countB(f1Count) > 0 !== countB(f2Count) > 0).toBe(true);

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
				f1.$client.dispose();
				f2B.dispose();
				f2.$client.dispose();
				lwA.dispose();
				leader.$client.dispose();

				const keyA = leaderCount.keys().find((key) => hasBoard(key, 'A'))!;
				const keyB = (f1Count.keys().find((key) => hasBoard(key, 'B')) ??
					f2Count.keys().find((key) => hasBoard(key, 'B')))!;
				await expect
					.poll(async () => readRowTitle((await sharedStore.load(keyA))?.rows['r1']?.row))
					.toBe('board-a-live');
				await expect
					.poll(async () => readRowTitle((await sharedStore.load(keyB))?.rows['r1']?.row))
					.toBe('board-b-handoff');
			} finally {
				f1A.dispose();
				f1B.dispose();
				f1.$client.dispose();
				f2B.dispose();
				f2.$client.dispose();
				lwA.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		}

		{
			const { c, server, publish } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const leaderCount = countingCache();
			const followerCount = countingCache();
			const followerPage = new EventTarget();
			const leader = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: leaderCount.cache,
				cacheSaveDebounceMs: 15,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			let follower!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', followerPage.addEventListener.bind(followerPage));
				using _rem = stubGlobal('removeEventListener', followerPage.removeEventListener.bind(followerPage));
				follower = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: followerCount.cache,
					cacheSaveDebounceMs: 15,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
			}
			const lwA = leader.items({ board: 'A' }).window();
			const fwB = follower.items({ board: 'B' }).window();
			try {
				await expect.poll(() => lwA.status() === 'live' && fwB.status() === 'live').toBe(true);
				await expect.poll(() => followerCount.checkpoints()).toEqual([0]);
				const termBefore = leader.$client.term();

				followerPage.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				followerPage.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
				expect(leader.$client.term()).toBe(termBefore);

				await publish({ id: 'r1', score: 2, title: 'after-bfcache' }, 'B');
				await expect.poll(() => fwB.row('r1')?.title).toBe('after-bfcache');
				await expect.poll(() => followerCount.checkpoints()).toEqual([0, 1]);
			} finally {
				lwA.dispose();
				fwB.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		}

		{
			const { c, server, publish } = makeSimpleServer();
			const sharedStore = memoryCacheAdapter();
			const leaderCount = countingCache(sharedStore);
			const firstWrite = gate();
			const firstWriteFinished = gate();
			const followerCount = countingCache(sharedStore, {
				async beforeSave(_key, _record, callIndex) {
					if (callIndex === 1) {
						await firstWrite.promise;
					}
				},
				afterSave(_key, _record, callIndex) {
					if (callIndex === 1) {
						firstWriteFinished.resolve();
					}
				}
			});
			const bus = createMemoryMultiTabBus();
			const visTarget = new EventTarget();
			let visState: DocumentVisibilityState = 'visible';
			const leader = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: leaderCount.cache,
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			let follower!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _doc = stubGlobal('document', {
					get visibilityState() {
						return visState;
					},
					hasFocus: () => true,
					addEventListener: visTarget.addEventListener.bind(visTarget),
					removeEventListener: visTarget.removeEventListener.bind(visTarget)
				});
				follower = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: followerCount.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
			}
			const lwA = leader.items({ board: 'A' }).window();
			const fwB = follower.items({ board: 'B' }).window();
			let lwB: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
			let fwC: ReturnType<ReturnType<typeof follower.items>['window']> | undefined;
			try {
				await expect.poll(() => lwA.status() === 'live' && fwB.status() === 'live').toBe(true);
				await expect.poll(() => followerCount.attemptedCheckpoints()).toEqual([0]);
				const keyB = followerCount.attemptedKeys()[0]!;

				// EDGE_CASE: Checkpoint 1 queues behind blocked Write #1 on the follower; the steps below depend on that ordering.
				await publish({ id: 'r1', score: 2, title: 'v1' }, 'B');
				await expect.poll(() => fwB.row('r1')?.title).toBe('v1');
				visState = 'hidden';
				visTarget.dispatchEvent(new Event('visibilitychange'));

				// EDGE_CASE: Leader taking board B ownership cancels the follower's queued save; checkpoint 1 is written once the follower's lock releases.
				lwB = leader.items({ board: 'B' }).window();
				await expect.poll(() => lwB!.status()).toBe('live');

				firstWrite.resolve();
				await firstWriteFinished.promise;
				await expect.poll(() => leaderCount.attemptedCheckpoints(keyB)).toEqual([1]);
				// EDGE_CASE: An unrelated board C write through the follower's cache scheduler is an observable completion barrier.
				fwC = follower.items({ board: 'C' }).window();
				await expect.poll(() => fwC!.status()).toBe('live');
				await expect.poll(() => followerCount.attemptedKeys().some((k) => k !== keyB)).toBe(true);
				expect(followerCount.attemptedCheckpoints(keyB)).toEqual([0]);
				expect(readRowTitle((await sharedStore.load(keyB))?.rows['r1']?.row)).toBe('v1');
			} finally {
				firstWrite.resolve();
				fwC?.dispose();
				lwB?.dispose();
				lwA.dispose();
				fwB.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		}

		// EDGE_CASE: The cache-incapable follower has the lexicographically smaller tabId, so only cache capability decides ownership.
		{
			const { c, server, publish } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const leaderCount = countingCache();
			const cachedFollowerCount = countingCache();
			const leader = connect(c, {
				tabId: 'lead',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: leaderCount.cache,
				cacheSaveDebounceMs: 15,
				multiTab: { port: bus.createTabPort('lead'), locks: bus.locks }
			});
			const noCacheFollower = connect(c, {
				tabId: 'a-nocache',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: { port: bus.createTabPort('a-nocache'), locks: bus.locks }
			});
			const cachedFollower = connect(c, {
				tabId: 'z-cached',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: cachedFollowerCount.cache,
				cacheSaveDebounceMs: 15,
				multiTab: { port: bus.createTabPort('z-cached'), locks: bus.locks }
			});
			const lwA = leader.items({ board: 'A' }).window();
			const fNoCacheB = noCacheFollower.items({ board: 'B' }).window();
			const fCachedB = cachedFollower.items({ board: 'B' }).window();
			try {
				await expect
					.poll(
						() => lwA.status() === 'live' && fNoCacheB.status() === 'live' && fCachedB.status() === 'live'
					)
					.toBe(true);
				await expect.poll(() => cachedFollowerCount.checkpoints()).toEqual([0]);
				await publish({ id: 'r1', score: 2, title: 'cached-peer-wins' }, 'B');
				await expect.poll(() => cachedFollowerCount.checkpoints()).toEqual([0, 1]);
			} finally {
				lwA.dispose();
				fNoCacheB.dispose();
				fCachedB.dispose();
				leader.$client.dispose();
				noCacheFollower.$client.dispose();
				cachedFollower.$client.dispose();
				server.dispose();
			}
		}
	});

	it('cache handoff writes checkpoint 1 once across pagehide, dispose, and abdicate while accepting different records at the same checkpoint', async () => {
		for (const mode of ['pagehide', 'dispose', 'abdicate'] as const) {
			const log = txLog();
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const rows: Row[] = [
				{ id: 'r1', score: 1, title: 'initial' },
				{ id: 'r2', score: 2, title: 'page-2' }
			];
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ after }) => {
							const items = after === 'p2' ? [rows[1]!] : [rows[0]!];
							return {
								at: log.head(principal.tenantId),
								items,
								range: {},
								next: after === 'p2' ? 'end' : 'p2'
							};
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const sharedStore = memoryCacheAdapter();
			const leaderCache = countingCache(sharedStore);
			const followerCache = countingCache(sharedStore);
			const winTarget = new EventTarget();
			let leader!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', winTarget.addEventListener.bind(winTarget));
				using _rem = stubGlobal('removeEventListener', winTarget.removeEventListener.bind(winTarget));
				leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: leaderCache.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
			}
			const follower = connect(c, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: followerCache.cache,
				cacheSaveDebounceMs: 30,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'x1' }).window({ limit: 1 });
			const fw = follower.items({ board: 'x1' }).window({ limit: 1 });
			try {
				await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
				await expect.poll(() => leaderCache.checkpoints()).toEqual([0]);

				const updated: Row = { id: 'r1', score: 1, title: `cp1-${mode}` };
				rows[0] = updated;
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert(updated);
				});
				await expect.poll(() => fw.row('r1')?.title).toBe(`cp1-${mode}`);

				if (mode === 'pagehide') {
					winTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				} else if (mode === 'dispose') {
					leader.$client.dispose();
				} else {
					leader.$client.abdicate();
				}

				await expect.poll(() => leaderCache.checkpoints()).toEqual([0, 1]);
				await expect.poll(() => follower.$client.role()).toBe('leader');

				// EDGE_CASE: Extend at the SAME checkpoint 1: the different record MUST be accepted (no false dedupe), and checkpoint 1 was NOT written before extend(), so the follower writes exactly once.
				const key = leaderCache.keys()[0]!;
				await expect.poll(async () => (await sharedStore.load(key))?.ids).toEqual(['r1']);
				await fw.extend();
				await expect.poll(async () => (await sharedStore.load(key))?.ids).toEqual(['r1', 'r2']);
				expect(leaderCache.checkpoints()).toEqual([0, 1]);
				expect(followerCache.checkpoints()).toEqual([1]);
			} finally {
				lw.dispose();
				fw.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		}
	});

	it('cache handoff deduplicates running writes on close/abdicate, skips late-joiner duplicates, and recovers on failure/rejection', async () => {
		for (const mode of ['close', 'abdicate'] as const) {
			const { c, server, publish } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const sharedStore = memoryCacheAdapter();
			const writeGate = gate();
			const writeStarted = gate();
			const leaderCache = countingCache(sharedStore, {
				async beforeSave(_key, record) {
					if (record.checkpoint === 1) {
						writeStarted.resolve();
						await writeGate.promise;
					}
				}
			});
			const followerCache = countingCache(sharedStore);
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: leaderCache.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: followerCache.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'x1' }).window();
			const fw = follower.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
				await expect.poll(() => leaderCache.checkpoints()).toEqual([0]);

				await publish({ id: 'r1', score: 1, title: `running-${mode}` });
				await expect.poll(() => fw.row('r1')?.title).toBe(`running-${mode}`);
				await writeStarted.promise;

				if (mode === 'close') {
					lw.dispose();
				} else {
					leader.$client.abdicate();
					await expect.poll(() => follower.$client.role()).toBe('leader');
				}

				// EDGE_CASE: The follower must NOT duplicate checkpoint 1; the 60 ms wait gives a duplicate time to land before the assertion.
				writeGate.resolve();
				await expect.poll(() => leaderCache.checkpoints()).toEqual([0, 1]);
				await new Promise((resolve) => setTimeout(resolve, 60));
				expect(followerCache.checkpoints()).toEqual([]);
			} finally {
				writeGate.resolve();
				lw.dispose();
				fw.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		}

		{
			const { c, server } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const sharedStore = memoryCacheAdapter();
			const leaderCache = countingCache(sharedStore);
			const followerCache = countingCache(sharedStore);
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: leaderCache.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'x1' }).window();
			let follower: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let fw: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
			try {
				await expect.poll(() => lw.status()).toBe('live');
				await expect.poll(() => leaderCache.checkpoints()).toEqual([0]);

				follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: followerCache.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				fw = follower.items({ board: 'x1' }).window();
				await expect.poll(() => fw!.status()).toBe('live');

				leader.$client.abdicate();
				await expect.poll(() => follower!.$client.role()).toBe('leader');
				await new Promise((resolve) => setTimeout(resolve, 60));
				expect(leaderCache.checkpoints()).toEqual([0]);
				expect(followerCache.checkpoints()).toEqual([]);
			} finally {
				lw.dispose();
				fw?.dispose();
				leader.$client.dispose();
				follower?.$client.dispose();
				server.dispose();
			}
		}

		for (const failure of ['throw', 'false'] as const) {
			const { c, server, publish } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const sharedStore = memoryCacheAdapter();
			const failingLeaderCache: CacheAdapter = {
				load: (k) => sharedStore.load(k),
				delete: (k) => sharedStore.delete(k),
				clearAll: () => sharedStore.clearAll(),
				async saveAtomic(key, record, expectedVersion) {
					if (record.checkpoint === 1) {
						if (failure === 'throw') {
							throw new Error('simulated storage write failure');
						}
						return false;
					}
					return sharedStore.saveAtomic(key, record, expectedVersion);
				}
			};
			const followerCache = countingCache(sharedStore);
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: failingLeaderCache,
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: followerCache.cache,
				cacheSaveDebounceMs: 20,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'x1' }).window();
			const fw = follower.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
				await publish({ id: 'r1', score: 1, title: `saved-by-successor-${failure}` });
				await expect.poll(() => fw.row('r1')?.title).toBe(`saved-by-successor-${failure}`);

				leader.$client.dispose();
				await expect.poll(() => follower.$client.role()).toBe('leader');
				await expect.poll(() => followerCache.checkpoints()).toEqual([1]);
				const key = followerCache.keys()[0]!;
				expect((await sharedStore.load(key))?.checkpoint).toBe(1);
				expect(readRowTitle((await sharedStore.load(key))?.rows['r1']?.row)).toBe(
					`saved-by-successor-${failure}`
				);
			} finally {
				lw.dispose();
				fw.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		}
	});

	it('per-key lock serializes multi-tab handoffs (0/8 abdication duplicates, late joiner, blocked extend, and unload on failure)', async () => {
		// EDGE_CASE: Macrotask jitter mimics native BroadcastChannel and Web Locks timing.
		const createAsyncBus = () => {
			const baseBus = createMemoryMultiTabBus();
			return {
				createTabPort(tabId: string) {
					const raw = baseBus.createTabPort(tabId);
					return {
						send: (msg: string) => {
							setTimeout(() => raw.send(msg), 0);
						},
						onMessage: (listener: (msg: string) => void) => raw.onMessage(listener),
						dispose: () => {
							setTimeout(() => raw.dispose(), 0);
						}
					};
				},
				locks: {
					request(
						name: string,
						options: {
							readonly steal?: boolean;
							readonly ifAvailable?: boolean;
							readonly signal?: AbortSignal;
						},
						callback: (acquired: boolean) => Promise<void>
					) {
						return baseBus.locks.request(name, options, async (acquired) => {
							await new Promise((resolve) => setTimeout(resolve, 0));
							await callback(acquired);
						});
					}
				}
			};
		};

		let duplicateRuns = 0;
		for (let run = 0; run < 8; run++) {
			const { c, server, publish } = makeSimpleServer();
			const bus = createAsyncBus();
			const store = memoryCacheAdapter();
			const writes: number[] = [];
			const countWrites = (target: number) => {
				let count = 0;
				for (const cp of writes) {
					if (cp === target) {
						count++;
					}
				}
				return count;
			};
			const tracked: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					const ok = await store.saveAtomic(key, record, expected, permit);
					if (ok) {
						writes.push(record.checkpoint);
					}
					return ok;
				}
			};
			const tabA = connect(c, {
				tabId: `a-${run}`,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort(`a-${run}`), locks: bus.locks }
			});
			const tabB = connect(c, {
				tabId: `b-${run}`,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort(`b-${run}`), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window();
			const wB = tabB.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
				await expect.poll(() => countWrites(0)).toBe(1);
				await publish({ id: 'r1', score: 2, title: `v-${run}` });
				await expect
					.poll(() => wA.row('r1')?.title === `v-${run}` && wB.row('r1')?.title === `v-${run}`)
					.toBe(true);
				const leader = tabA.$client.role() === 'leader' ? tabA : tabB;
				const follower = leader === tabA ? tabB : tabA;
				leader.$client.abdicate();
				await expect.poll(() => follower.$client.role()).toBe('leader');
				await expect.poll(() => countWrites(1)).toBe(1);
				await new Promise((resolve) => setTimeout(resolve, 25));
				if (countWrites(1) !== 1) {
					duplicateRuns++;
				}
			} finally {
				wA.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		}
		expect(duplicateRuns).toBe(0);

		{
			const { c, server } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const saveStarted = gate();
			const saveRelease = gate();
			let acceptedWrites = 0;
			let blockedOnce = false;
			const gatedCache: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					if (!blockedOnce) {
						blockedOnce = true;
						saveStarted.resolve();
						await saveRelease.promise;
					}
					const ok = await store.saveAtomic(key, record, expected, permit);
					if (ok) {
						acceptedWrites++;
					}
					return ok;
				}
			};
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: gatedCache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'x1' }).window();
			let follower: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let fw: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
			try {
				await saveStarted.promise;
				// EDGE_CASE: The follower joins while the leader's save is still in flight, so storage is still empty.
				follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: gatedCache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				fw = follower.items({ board: 'x1' }).window();
				await expect.poll(() => fw!.status()).toBe('live');

				leader.$client.abdicate();
				await expect.poll(() => follower!.$client.role()).toBe('leader');
				saveRelease.resolve();
				await expect.poll(() => acceptedWrites).toBe(1);
				await new Promise((resolve) => setTimeout(resolve, 30));
				expect(acceptedWrites).toBe(1);
			} finally {
				saveRelease.resolve();
				fw?.dispose();
				lw.dispose();
				follower?.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		}

		{
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const allRows: Row[] = [
				{ id: 'r1', score: 1, title: 'one' },
				{ id: 'r2', score: 2, title: 'two' }
			];
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ limit, after }) => {
							const start = after ? Number(after) : 0;
							const size = limit ?? 1;
							const page = allRows.slice(start, start + size);
							const next = start + size < allRows.length ? String(start + size) : 'end';
							return { at: log.head(principal.tenantId), items: page, range: {}, next };
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const predBlocked = gate();
			const predRelease = gate();
			let savedKey = '';
			const predCache: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					predBlocked.resolve();
					await predRelease.promise;
					return store.saveAtomic(key, record, expected, permit);
				}
			};
			const tabA = connect(c, {
				tabId: 'tab-a',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: predCache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
			});
			const tabB = connect(c, {
				tabId: 'tab-b',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: store,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window({ limit: 1 });
			const wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
			let reopenedClient: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await predBlocked.promise;
				await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
				// EDGE_CASE: The predecessor abdicates while its 1-row save is still blocked; the successor extends before that save releases.
				tabA.$client.abdicate();
				await expect.poll(() => tabB.$client.role()).toBe('leader');
				await wB.extend();
				expect(wB.ids()).toEqual(['r1', 'r2']);

				predRelease.resolve();
				await expect.poll(async () => (await store.load(savedKey))?.ids).toEqual(['r1', 'r2']);

				reopenedClient = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store
				});
				wReopen = reopenedClient.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wReopen!.ids()).toEqual(['r1', 'r2']);
			} finally {
				predRelease.resolve();
				wReopen?.dispose();
				reopenedClient?.$client.dispose();
				wA.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		}

		{
			const { c, server, publish } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const failGate = gate();
			const cp1Started = gate();
			let savedKey = '';
			const failingLeaderCache: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					if (record.checkpoint === 1) {
						cp1Started.resolve();
						await failGate.promise;
						return false;
					}
					return store.saveAtomic(key, record, expected, permit);
				}
			};
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: failingLeaderCache,
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: store,
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'x1' }).window();
			const fw = follower.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
				await expect
					.poll(async () => (savedKey ? (await store.load(savedKey))?.checkpoint : undefined))
					.toBe(0);
				await publish({ id: 'r1', score: 2, title: 'v1' });
				await expect.poll(() => lw.row('r1')?.title === 'v1' && fw.row('r1')?.title === 'v1').toBe(true);

				// EDGE_CASE: dispose() closes the leader's port immediately, while its checkpoint-1 save is still blocked and then fails.
				leader.$client.dispose();
				await cp1Started.promise;
				await expect.poll(() => follower.$client.role()).toBe('leader');
				failGate.resolve();

				await expect.poll(async () => (await store.load(savedKey))?.checkpoint).toBe(1);
				expect(readRowTitle((await store.load(savedKey))?.rows['r1']?.row)).toBe('v1');
			} finally {
				failGate.resolve();
				lw.dispose();
				fw.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		}
	});

	it('predecessor captured teardown save at checkpoint 1 never overwrites successor extended 2-row record written first', async () => {
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id]
		});
		const c = contract({ items });
		const log = txLog();
		const rows = new Map<string, Row>([
			['1', { id: '1', score: 1, title: 'old' }],
			['2', { id: '2', score: 2, title: 'two' }]
		]);
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: ({ limit, after }) => {
						const list = [...rows.values()];
						const start = after ? Number(after) : 0;
						const size = limit ?? 1;
						const page = list.slice(start, start + size);
						const next = start + size < list.length ? String(start + size) : 'end';
						return { at: log.head(principal.tenantId), items: page, range: {}, next };
					}
				}
			},
			{ log, authenticate: () => principal }
		);
		const bus = createMemoryMultiTabBus();
		const store = memoryCacheAdapter();
		const writes: Array<readonly [string, number, number]> = [];
		let savedKey = '';

		// EDGE_CASE: Tab A's checkpoint-1 teardown lock is delayed so tab B acquires first and writes ['1', '2'].
		const delayALock = gate();
		let holdANextCacheLock = false;
		const delayedLocksForA = {
			request(
				name: string,
				options: {
					readonly steal?: boolean;
					readonly ifAvailable?: boolean;
					readonly signal?: AbortSignal;
				},
				callback: (acquired: boolean) => Promise<void>
			) {
				if (holdANextCacheLock && name.startsWith('sync-resource:cache:')) {
					holdANextCacheLock = false;
					return delayALock.promise.then(() => bus.locks.request(name, options, callback));
				}
				return bus.locks.request(name, options, callback);
			}
		};
		const trackedFor = (who: string): CacheAdapter => ({
			...store,
			async saveAtomic(key, record, expected, permit) {
				savedKey = key;
				const ok = await store.saveAtomic(key, record, expected, permit);
				if (ok) {
					writes.push([who, record.checkpoint, record.ids.length]);
				}
				return ok;
			}
		});
		const tabA = connect(c, {
			tabId: 'a',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache: trackedFor('a'),
			cacheSaveDebounceMs: 5000,
			multiTab: { port: bus.createTabPort('a'), locks: delayedLocksForA }
		});
		const tabB = connect(c, {
			tabId: 'b',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache: trackedFor('b'),
			cacheSaveDebounceMs: 5000,
			multiTab: { port: bus.createTabPort('b'), locks: bus.locks }
		});
		const wA = tabA.items({ board: 'x1' }).window({ limit: 1 });
		const wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
		let reopenClient: ReturnType<typeof connect<typeof c.feeds>> | undefined;
		let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
		try {
			await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
			await expect.poll(() => writes).toEqual([['a', 0, 1]]);

			const v1: Row = { id: '1', score: 1, title: 'v1' };
			rows.set('1', v1);
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				emit.upsert(v1);
			});
			await expect.poll(() => wA.row('1')?.title === 'v1' && wB.row('1')?.title === 'v1').toBe(true);

			// EDGE_CASE: A remains leader after its window closes, so B takes key ownership while A's teardown lock is still held.
			holdANextCacheLock = true;
			wA.dispose();

			await wB.extend();
			expect(wB.ids()).toEqual(['1', '2']);
			await expect.poll(async () => (await store.load(savedKey))?.ids).toEqual(['1', '2']);

			delayALock.resolve();
			await new Promise((resolve) => setTimeout(resolve, 40));

			expect((await store.load(savedKey))?.ids).toEqual(['1', '2']);
			expect(writes.filter(([who, cp]) => who === 'a' && cp === 1)).toEqual([]);
			expect(writes.at(-1)).toEqual(['b', 1, 2]);

			reopenClient = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: store
			});
			wReopen = reopenClient.items({ board: 'x1' }).window({ limit: 1 });
			await expect.poll(() => wReopen!.ids()).toEqual(['1', '2']);
		} finally {
			delayALock.resolve();
			wReopen?.dispose();
			reopenClient?.$client.dispose();
			wA.dispose();
			wB.dispose();
			tabA.$client.dispose();
			tabB.$client.dispose();
			server.dispose();
		}
	});

	it('successor disposal before blocked predecessor save releases preserves both extended rows and metadata transitions', async () => {
		{
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const allRows: Row[] = [
				{ id: '1', score: 1, title: 'one' },
				{ id: '2', score: 2, title: 'two' }
			];
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ limit, after }) => {
							const start = after ? Number(after) : 0;
							const size = limit ?? 1;
							const page = allRows.slice(start, start + size);
							const next = start + size < allRows.length ? String(start + size) : 'end';
							return { at: log.head(principal.tenantId), items: page, range: {}, next };
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const predBlocked = gate();
			const predRelease = gate();
			let savedKey = '';
			const predCache: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					predBlocked.resolve();
					await predRelease.promise;
					return store.saveAtomic(key, record, expected, permit);
				}
			};
			const tabA = connect(c, {
				tabId: 'a',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: predCache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('a'), locks: bus.locks }
			});
			const tabB = connect(c, {
				tabId: 'b',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: store,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('b'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window({ limit: 1 });
			const wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
			let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await predBlocked.promise;
				await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
				tabA.$client.abdicate();
				await expect.poll(() => tabB.$client.role()).toBe('leader');

				await wB.extend();
				expect(wB.ids()).toEqual(['1', '2']);
				wB.dispose();
				tabB.$client.dispose();

				predRelease.resolve();
				await expect.poll(async () => (await store.load(savedKey))?.ids).toEqual(['1', '2']);

				reopened = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store
				});
				wReopen = reopened.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wReopen!.ids()).toEqual(['1', '2']);
			} finally {
				predRelease.resolve();
				wReopen?.dispose();
				reopened?.$client.dispose();
				wA.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		}

		{
			let currentMeta: JsonValue | undefined = null;
			const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: 'one' }],
							range: {},
							next: 'end',
							meta: currentMeta
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const predBlocked = gate();
			const predRelease = gate();
			let savedKey = '';
			const predCache: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					if (record.meta === null) {
						predBlocked.resolve();
						await predRelease.promise;
					}
					return store.saveAtomic(key, record, expected, permit);
				}
			};
			const tabA = connect(c, {
				tabId: 'a',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: predCache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('a'), locks: bus.locks }
			});
			const tabB = connect(c, {
				tabId: 'b',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: store,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('b'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window();
			const wB = tabB.items({ board: 'x1' }).window();
			let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await predBlocked.promise;
				await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
				tabA.$client.abdicate();
				await expect.poll(() => tabB.$client.role()).toBe('leader');

				currentMeta = undefined;
				await wB.refresh();
				expect(wB.meta()).toBeUndefined();
				wB.dispose();
				tabB.$client.dispose();

				predRelease.resolve();
				await expect
					.poll(async () => {
						const rec = await store.load(savedKey);
						return rec !== undefined && rec.meta === undefined;
					})
					.toBe(true);

				reopened = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store
				});
				wReopen = reopened.items({ board: 'x1' }).window();
				await expect.poll(() => wReopen!.status()).toBe('live');
				expect(wReopen.meta()).toBeUndefined();
			} finally {
				predRelease.resolve();
				wReopen?.dispose();
				reopened?.$client.dispose();
				wA.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		}
	});

	it('leadership change after follower skips overwriting an extended 2-row record preserves [1, 2] (never 1 -> 2 -> 1)', async () => {
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id]
		});
		const c = contract({ items });
		const log = txLog();
		const allRows: Row[] = [
			{ id: '1', score: 1, title: 'one' },
			{ id: '2', score: 2, title: 'two' }
		];
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: ({ limit, after }) => {
						const start = after ? Number(after) : 0;
						const size = limit ?? 1;
						const page = allRows.slice(start, start + size);
						const next = start + size < allRows.length ? String(start + size) : 'end';
						return { at: log.head(principal.tenantId), items: page, range: {}, next };
					}
				}
			},
			{ log, authenticate: () => principal }
		);
		const bus = createMemoryMultiTabBus();
		const store = memoryCacheAdapter();
		const savedLengths: number[] = [];
		let savedKey = '';
		const tracked: CacheAdapter = {
			...store,
			async saveAtomic(key, record, expected, permit) {
				savedKey = key;
				const ok = await store.saveAtomic(key, record, expected, permit);
				if (ok) {
					savedLengths.push(record.ids.length);
				}
				return ok;
			}
		};
		const tabA = connect(c, {
			tabId: 'a',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache: tracked,
			cacheSaveDebounceMs: 10,
			multiTab: { port: bus.createTabPort('a'), locks: bus.locks }
		});
		const tabB = connect(c, {
			tabId: 'b',
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache: tracked,
			cacheSaveDebounceMs: 10,
			multiTab: { port: bus.createTabPort('b'), locks: bus.locks }
		});
		const wA = tabA.items({ board: 'x1' }).window({ limit: 1 });
		const wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
		let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
		let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
		try {
			await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
			await expect.poll(() => savedLengths).toEqual([1]);

			await wA.extend();
			expect(wA.ids()).toEqual(['1', '2']);
			await expect.poll(() => savedLengths).toEqual([1, 2]);

			// EDGE_CASE: A closes its window while still leader, so B takes key ownership without writing its 1-row state.
			wA.dispose();
			await new Promise((resolve) => setTimeout(resolve, 30));
			expect((await store.load(savedKey))?.ids).toEqual(['1', '2']);
			expect(savedLengths).toEqual([1, 2]);

			// EDGE_CASE: B's queued saves for its 1-row window run after it becomes leader and must not overwrite ['1', '2'].
			tabA.$client.dispose();
			await expect.poll(() => tabB.$client.role()).toBe('leader');
			await expect.poll(() => wB.status()).toBe('live');
			await new Promise((resolve) => setTimeout(resolve, 40));

			expect((await store.load(savedKey))?.ids).toEqual(['1', '2']);
			expect(savedLengths).toEqual([1, 2]);

			reopened = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: store
			});
			wReopen = reopened.items({ board: 'x1' }).window({ limit: 1 });
			await expect.poll(() => wReopen!.ids()).toEqual(['1', '2']);
		} finally {
			wReopen?.dispose();
			reopened?.$client.dispose();
			wA.dispose();
			wB.dispose();
			tabA.$client.dispose();
			tabB.$client.dispose();
			server.dispose();
		}
	});

	it('preserves 3-tab handoffs (A->B->C, A->C), aliased feeds, non-meta pagination, terminal-page ordering, and in-flight joiner dedup', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });

		for (const handoff of ['A->B->C', 'A->C-B-closed', 'A->C-A-window-closed'] as const) {
			for (const deltaMode of ['none', 'between-C-and-B', 'after-B'] as const) {
				let currentMeta: JsonValue | undefined = null;
				let rowTitle = 'one';
				// EDGE_CASE: Contract key 'items' differs from wire name 'articles'; this tests the aliased lookup.
				const articles = collection('articles', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id],
					meta: metaCodec
				});
				const c = contract({ items: articles });
				const log = txLog();
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: rowTitle }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'x1' }).window();
				let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let tabC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let wC: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				try {
					await expect.poll(() => wA.status()).toBe('live');
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBeNull();

					tabB = connect(c, {
						tabId: 'tab-b',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
					});
					wB = tabB.items({ board: 'x1' }).window();
					await expect.poll(() => wB!.status()).toBe('live');

					tabC = connect(c, {
						tabId: 'tab-c',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
					});
					wC = tabC.items({ board: 'x1' }).window();
					await expect.poll(() => wC!.status()).toBe('live');

					const publishDelta = async (title: string) => {
						rowTitle = title;
						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'x1' } },
							(emit) => {
								emit.upsert({ id: '1', score: 1, title });
							}
						);
						await expect
							.poll(
								() =>
									wA.row('1')?.title === title &&
									wB!.row('1')?.title === title &&
									wC!.row('1')?.title === title
							)
							.toBe(true);
					};

					currentMeta = undefined;
					await wC.refresh();
					if (deltaMode === 'between-C-and-B') {
						await publishDelta('mid');
					}

					currentMeta = null;
					await wB.refresh();
					if (deltaMode === 'after-B') {
						await publishDelta('after');
					}

					if (handoff === 'A->B->C') {
						wA.dispose();
						tabA.$client.dispose();
						await expect.poll(() => tabB!.$client.role()).toBe('leader');
						await expect.poll(async () => (await store.load(key))?.meta).toBeNull();
						wB.dispose();
						tabB.$client.dispose();
						await expect.poll(() => tabC!.$client.role()).toBe('leader');
						await expect.poll(() => wC!.status()).toBe('live');
					} else if (handoff === 'A->C-B-closed') {
						wB.dispose();
						tabB.$client.dispose();
						wA.dispose();
						tabA.$client.dispose();
						await expect.poll(() => tabC!.$client.role()).toBe('leader');
						await expect.poll(() => wC!.status()).toBe('live');
					} else {
						wA.dispose();
						await expect.poll(async () => (await store.load(key))?.meta).toBeNull();
						wB.dispose();
						tabB.$client.dispose();
						tabA.$client.dispose();
						await expect.poll(() => tabC!.$client.role()).toBe('leader');
						await expect.poll(() => wC!.status()).toBe('live');
					}

					// EDGE_CASE: A window on another board through C is an observable barrier before the storage assertion.
					const wBarrier = tabC.items({ board: 'barrier' }).window();
					await expect.poll(() => wBarrier.status()).toBe('live');
					await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
					wBarrier.dispose();

					expect((await store.load(key))?.meta).toBeNull();
					reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
					wReopen = reopened.items({ board: 'x1' }).window();
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBeNull();
				} finally {
					wReopen?.dispose();
					reopened?.$client.dispose();
					wA.dispose();
					wB?.dispose();
					wC?.dispose();
					tabA.$client.dispose();
					tabB?.$client.dispose();
					tabC?.$client.dispose();
					server.dispose();
				}
			}
		}

		for (const [handoff, withDelta] of [
			['A->B->C', false],
			['A->C', false],
			['A->C', true]
		] as const) {
			let rowTitle = 'one';
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ after }) =>
							after
								? { at: log.head(principal.tenantId), items: [], range: {}, next: 'end' }
								: {
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: rowTitle }],
										range: { to: [1, '1'] },
										next: 'cursor-1'
									}
					}
				},
				{ log, authenticate: () => principal }
			);
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			const bus = createAsyncMultiTabBus();
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const tabA = connect(c, {
				tabId: 'tab-a',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window({ limit: 1 });
			let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let tabC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			let wC: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await expect.poll(() => wA.status()).toBe('live');
				await wA.extend();
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.next).toBe('end');

				tabB = connect(c, {
					tabId: 'tab-b',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
				});
				wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wB!.status()).toBe('live');

				tabC = connect(c, {
					tabId: 'tab-c',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
				});
				wC = tabC.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wC!.status()).toBe('live');

				await wC.refresh();
				expect(wC.hasMore()).toBe(true);
				if (withDelta) {
					rowTitle = 'two';
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'two' });
					});
					await expect.poll(() => wC!.row('1')?.title === 'two' && wB!.row('1')?.title === 'two').toBe(true);
				}
				await wB.refresh();
				await wB.extend();
				expect(wB.hasMore()).toBe(false);

				if (handoff === 'A->B->C') {
					wA.dispose();
					tabA.$client.dispose();
					await expect.poll(() => tabB!.$client.role()).toBe('leader');
					wB.dispose();
					tabB.$client.dispose();
				} else {
					wB.dispose();
					tabB.$client.dispose();
					wA.dispose();
					tabA.$client.dispose();
				}
				await expect.poll(() => tabC!.$client.role()).toBe('leader');
				await expect.poll(() => wC!.status()).toBe('live');

				const wBarrier = tabC.items({ board: 'barrier' }).window({ limit: 1 });
				await expect.poll(() => wBarrier.status()).toBe('live');
				await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
				wBarrier.dispose();

				expect((await store.load(key))?.next).toBe('end');
				reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
				wReopen = reopened.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wReopen!.status()).toBe('live');
				expect(wReopen.hasMore()).toBe(false);
			} finally {
				wReopen?.dispose();
				reopened?.$client.dispose();
				wA.dispose();
				wB?.dispose();
				wC?.dispose();
				tabA.$client.dispose();
				tabB?.$client.dispose();
				tabC?.$client.dispose();
				server.dispose();
			}
		}

		{
			let page1Meta: JsonValue | undefined = null;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ after }) =>
							after
								? {
										at: log.head(principal.tenantId),
										items: [],
										range: {},
										next: 'end',
										meta: null
									}
								: {
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: 'one' }],
										range: { to: [1, '1'] },
										next: 'cursor-1',
										meta: page1Meta
									}
					}
				},
				{ log, authenticate: () => principal }
			);
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			const bus = createAsyncMultiTabBus();
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const tabA = connect(c, {
				tabId: 'tab-a',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
			});
			const tabB = connect(c, {
				tabId: 'tab-b',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window({ limit: 1 });
			const wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
			try {
				await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;

				await wB.extend();
				await expect.poll(async () => (await store.load(key))?.next).toBe('end');
				const afterB = (await store.load(key))?.savedAt ?? 0;

				page1Meta = undefined;
				await wA.refresh();
				await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
				const afterA = (await store.load(key))?.savedAt ?? 0;
				expect(afterA).toBeGreaterThan(afterB);

				wA.dispose();
				tabA.$client.dispose();
				await expect.poll(() => tabB.$client.role()).toBe('leader');
				const wBarrier = tabB.items({ board: 'barrier' }).window({ limit: 1 });
				await expect.poll(() => wBarrier.status()).toBe('live');
				await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
				wBarrier.dispose();

				const finalRecord = await store.load(key);
				expect(finalRecord?.meta).toBeUndefined();
				expect(finalRecord?.next).toBe('cursor-1');
				expect(finalRecord?.savedAt).toBe(afterA);
			} finally {
				wA.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		}

		for (const withMeta of [false, true]) {
			const items = withMeta
				? collection('items', {
						params: paramsCodec,
						item: rowCodec,
						key: (r) => r.id,
						sort: (r) => [r.score, r.id],
						meta: metaCodec
					})
				: collection('items', {
						params: paramsCodec,
						item: rowCodec,
						key: (r) => r.id,
						sort: (r) => [r.score, r.id]
					});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: 'one' }],
							range: {},
							next: 'end',
							meta: withMeta ? null : undefined
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const saveStarted = gate();
			const saveRelease = gate();
			let blockedOnce = false;
			const counted = countingCache(store, {
				async beforeSave() {
					if (!blockedOnce) {
						blockedOnce = true;
						saveStarted.resolve();
						await saveRelease.promise;
					}
				}
			});
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			const leader = connect(c, {
				tabId: 'leader',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'x1' }).window();
			let follower: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let fw: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
			try {
				await saveStarted.promise;
				follower = connect(c, {
					tabId: 'follower',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				fw = follower.items({ board: 'x1' }).window();
				await expect.poll(() => fw!.status()).toBe('live');

				leader.$client.abdicate();
				await expect.poll(() => follower!.$client.role()).toBe('leader');
				saveRelease.resolve();
				await expect.poll(() => counted.writes()).toBe(1);
				const key = counted.keys()[0]!;
				const wBarrier = follower.items({ board: 'barrier' }).window();
				await expect.poll(() => wBarrier.status()).toBe('live');
				await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
				wBarrier.dispose();
				expect(counted.keys().filter((k) => k === key)).toHaveLength(1);
			} finally {
				saveRelease.resolve();
				fw?.dispose();
				lw.dispose();
				follower?.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		}

		// EDGE_CASE: A follower cache_owner claim (savedAt > 0) notifies only the leader; sibling followers ignore it until the leader publishes (savedAt === undefined).
		{
			const bus = createMemoryMultiTabBus();
			const leader = new TransportLeader({
				tabId: 'tab-a',
				channelName: 'cache-owner-claim-filter',
				port: bus.createTabPort('tab-a'),
				locks: bus.locks,
				staleLeaderTimeoutMs: 6000
			});
			const followerB = new TransportLeader({
				tabId: 'tab-b',
				channelName: 'cache-owner-claim-filter',
				port: bus.createTabPort('tab-b'),
				locks: bus.locks,
				staleLeaderTimeoutMs: 6000
			});
			const followerC = new TransportLeader({
				tabId: 'tab-c',
				channelName: 'cache-owner-claim-filter',
				port: bus.createTabPort('tab-c'),
				locks: bus.locks,
				staleLeaderTimeoutMs: 6000
			});
			const leaderClaims: Array<{ readonly key: string; readonly tab: string; readonly savedAt: number }> = [];
			const followerCOwners: Array<{ readonly key: string; readonly owner: string | undefined }> = [];
			leader.onCacheOwnerClaim((key, tab, savedAt) => leaderClaims.push({ key, tab, savedAt }));
			followerC.onCacheOwner((key, owner) => followerCOwners.push({ key, owner }));
			try {
				leader.start();
				await expect.poll(() => leader.role === 'leader' && leader.term > 0).toBe(true);
				followerB.start();
				followerC.start();
				await expect
					.poll(
						() =>
							followerB.role === 'follower' &&
							followerC.role === 'follower' &&
							followerB.term === leader.term &&
							followerC.term === leader.term
					)
					.toBe(true);

				followerB.claimCacheOwner('k1', 42);
				await expect.poll(() => leaderClaims).toEqual([{ key: 'k1', tab: 'tab-b', savedAt: 42 }]);
				expect(followerCOwners).toEqual([]);

				leader.publishCacheOwner('k1', 'tab-b');
				await expect.poll(() => followerCOwners).toEqual([{ key: 'k1', owner: 'tab-b' }]);
			} finally {
				followerC.dispose();
				followerB.dispose();
				leader.dispose();
			}
		}
	}, 15_000);

	it('delta after handoff never regresses newer snapshot metadata, pagination, competing handles, or terminal ordering', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });

		for (const handoff of ['A->B->C', 'A->C'] as const) {
			let currentMeta: JsonValue | undefined = null;
			let rowTitle = 'init';
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: rowTitle }],
							range: {},
							next: 'end',
							meta: currentMeta
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			const bus = createAsyncMultiTabBus();
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const tabA = connect(c, {
				tabId: 'tab-a',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window();
			let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let tabC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			let wC: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await expect.poll(() => wA.status()).toBe('live');
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.meta).toBeNull();

				tabB = connect(c, {
					tabId: 'tab-b',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
				});
				wB = tabB.items({ board: 'x1' }).window();
				await expect.poll(() => wB!.status()).toBe('live');

				tabC = connect(c, {
					tabId: 'tab-c',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
				});
				wC = tabC.items({ board: 'x1' }).window();
				await expect.poll(() => wC!.status()).toBe('live');

				currentMeta = undefined;
				await wC.refresh();
				await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
				currentMeta = null;
				await wB.refresh();
				await expect.poll(async () => (await store.load(key))?.meta).toBeNull();
				const savedBeforeHandoff = (await store.load(key))?.savedAt ?? 0;

				if (handoff === 'A->B->C') {
					wA.dispose();
					tabA.$client.dispose();
					await expect.poll(() => tabB!.$client.role()).toBe('leader');
					wB.dispose();
					tabB.$client.dispose();
				} else {
					wB.dispose();
					tabB.$client.dispose();
					wA.dispose();
					tabA.$client.dispose();
				}
				await expect.poll(() => tabC!.$client.role()).toBe('leader');
				await expect.poll(() => wC!.status()).toBe('live');

				// EDGE_CASE: Window C is a stale snapshot, so these live deltas must advance the checkpoint and row without rolling back newer meta and savedAt.
				rowTitle = 'v1';
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await expect.poll(() => wC!.row('1')?.title).toBe('v1');
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

				rowTitle = 'v2';
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v2' });
				});
				await expect.poll(() => wC!.row('1')?.title).toBe('v2');

				// EDGE_CASE: Storage is read before any online reopen or replay, so the assertions cannot pass through replay.
				wC!.dispose();
				tabC!.$client.dispose();
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

				const stored = await store.load(key);
				expect(stored?.checkpoint).toBe(2);
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
				expect(stored?.meta).toBeNull();
				expect(stored?.savedAt).toBe(savedBeforeHandoff);

				reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
				wReopen = reopened.items({ board: 'x1' }).window();
				await expect.poll(() => wReopen!.status()).toBe('live');
				expect(wReopen.meta()).toBeNull();
				expect(wReopen.row('1')?.title).toBe('v2');
			} finally {
				wReopen?.dispose();
				reopened?.$client.dispose();
				wA.dispose();
				wB?.dispose();
				wC?.dispose();
				tabA.$client.dispose();
				tabB?.$client.dispose();
				tabC?.$client.dispose();
				server.dispose();
			}
		}

		for (const handoff of ['A->B->C', 'A->C'] as const) {
			let rowTitle = 'one';
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ after }) =>
							after
								? { at: log.head(principal.tenantId), items: [], range: {}, next: 'end' }
								: {
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: rowTitle }],
										range: { to: [1, '1'] },
										next: 'cursor-1'
									}
					}
				},
				{ log, authenticate: () => principal }
			);
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			const bus = createAsyncMultiTabBus();
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const tabA = connect(c, {
				tabId: 'tab-a',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window({ limit: 1 });
			let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let tabC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			let wC: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await expect.poll(() => wA.status()).toBe('live');
				await wA.extend();
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.next).toBe('end');

				tabB = connect(c, {
					tabId: 'tab-b',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
				});
				wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wB!.status()).toBe('live');

				tabC = connect(c, {
					tabId: 'tab-c',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
				});
				wC = tabC.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wC!.status()).toBe('live');

				await wC.refresh();
				await expect.poll(async () => (await store.load(key))?.next).toBe('cursor-1');
				await wB.refresh();
				await wB.extend();
				await expect.poll(async () => (await store.load(key))?.next).toBe('end');
				const savedBeforeHandoff = (await store.load(key))?.savedAt ?? 0;

				if (handoff === 'A->B->C') {
					wA.dispose();
					tabA.$client.dispose();
					await expect.poll(() => tabB!.$client.role()).toBe('leader');
					wB.dispose();
					tabB.$client.dispose();
				} else {
					wB.dispose();
					tabB.$client.dispose();
					wA.dispose();
					tabA.$client.dispose();
				}
				await expect.poll(() => tabC!.$client.role()).toBe('leader');
				await expect.poll(() => wC!.status()).toBe('live');

				rowTitle = 'v1';
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await expect.poll(() => wC!.row('1')?.title).toBe('v1');
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

				rowTitle = 'v2';
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v2' });
				});
				await expect.poll(() => wC!.row('1')?.title).toBe('v2');

				wC!.dispose();
				tabC!.$client.dispose();
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

				const stored = await store.load(key);
				expect(stored?.checkpoint).toBe(2);
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
				expect(stored?.next).toBe('end');
				expect(stored?.savedAt).toBe(savedBeforeHandoff);
			} finally {
				wA.dispose();
				wB?.dispose();
				wC?.dispose();
				tabA.$client.dispose();
				tabB?.$client.dispose();
				tabC?.$client.dispose();
				server.dispose();
			}
		}

		for (const multiTab of [false, true]) {
			let currentMeta: JsonValue | undefined = null;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: 'one' }],
							range: {},
							next: 'end',
							meta: currentMeta
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const bus = createMemoryMultiTabBus();
			const app = connect(c, {
				tabId: 'single',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: multiTab ? { port: bus.createTabPort('single'), locks: bus.locks } : false
			});
			const h1 = app.items({ board: 'x1' }).window();
			const h2 = app.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => h1.status() === 'live' && h2.status() === 'live').toBe(true);
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;
				currentMeta = undefined;
				await h2.refresh();
				await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
				const savedBeforeDispose = (await store.load(key))?.savedAt ?? 0;
				h2.dispose();

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await expect.poll(() => h1.row('1')?.title).toBe('v1');
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v2' });
				});
				await expect.poll(() => h1.row('1')?.title).toBe('v2');

				h1.dispose();
				app.$client.dispose();
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

				const stored = await store.load(key);
				expect(stored?.checkpoint).toBe(2);
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
				expect(stored?.meta).toBeUndefined();
				expect(stored?.savedAt).toBe(savedBeforeDispose);
			} finally {
				h1.dispose();
				h2.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}

		{
			let page1Meta: JsonValue | undefined = null;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ after }) =>
							after
								? {
										at: log.head(principal.tenantId),
										items: [],
										range: {},
										next: 'end',
										meta: null
									}
								: {
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: 'one' }],
										range: { to: [1, '1'] },
										next: 'cursor-1',
										meta: page1Meta
									}
					}
				},
				{ log, authenticate: () => principal }
			);
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			const bus = createAsyncMultiTabBus();
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const tabA = connect(c, {
				tabId: 'tab-a',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
			});
			const tabB = connect(c, {
				tabId: 'tab-b',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'x1' }).window({ limit: 1 });
			const wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
			try {
				await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;

				await wB.extend();
				await expect.poll(async () => (await store.load(key))?.next).toBe('end');
				page1Meta = undefined;
				await wA.refresh();
				await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
				const savedBeforeHandoff = (await store.load(key))?.savedAt ?? 0;

				wA.dispose();
				tabA.$client.dispose();
				await expect.poll(() => tabB.$client.role()).toBe('leader');

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await expect.poll(() => wB.row('1')?.title).toBe('v1');
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v2' });
				});
				await expect.poll(() => wB.row('1')?.title).toBe('v2');

				wB.dispose();
				tabB.$client.dispose();
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

				const finalRecord = await store.load(key);
				expect(finalRecord?.checkpoint).toBe(2);
				expect(readRowTitle(finalRecord?.rows['1']?.row)).toBe('v2');
				expect(finalRecord?.meta).toBeUndefined();
				expect(finalRecord?.next).toBe('cursor-1');
				expect(finalRecord?.savedAt).toBe(savedBeforeHandoff);
			} finally {
				wA.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		}
	}, 15_000);

	it('Tab B disposing during unfinished saveAtomic before Tab A opens never leaves Tab A on stale metadata', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const withReadForOpen of [true, false] as const) {
			for (const busMode of modes) {
				const { c, server, setMeta } = makeMetaServer('old');
				const store = memoryCacheAdapter();
				const bus = createMemoryMultiTabBus();
				const channel = `pending-save-open-${String(withReadForOpen)}-${busMode}-${crypto.randomUUID()}`;
				let pauseSaveB = false;
				let pauseReadA = false;
				const saveEntered = gate();
				const saveRelease = gate();
				const readEntered = gate();
				const readRelease = gate();
				const cacheA: CacheAdapter = {
					load: async (key) => {
						const rec = await store.load(key);
						if (!withReadForOpen && pauseReadA) {
							pauseReadA = false;
							readEntered.resolve();
							await readRelease.promise;
						}
						return rec;
					},
					saveAtomic: (key, rec, ver, permit) => store.saveAtomic(key, rec, ver, permit),
					delete: (key) => store.delete(key),
					clearAll: () => store.clearAll(),
					...(withReadForOpen
						? {
								readForOpen: async (key, id) => {
									const res = await store.readForOpen!(key, id);
									if (pauseReadA) {
										pauseReadA = false;
										readEntered.resolve();
										await readRelease.promise;
									}
									return res;
								}
							}
						: {})
				};
				const cacheB: CacheAdapter = {
					...store,
					async saveAtomic(key, record, version, permit) {
						if (pauseSaveB) {
							pauseSaveB = false;
							saveEntered.resolve();
							await saveRelease.promise;
						}
						return store.saveAtomic(key, record, version, permit);
					}
				};
				const countedA = countingCache(cacheA);
				const makePort = (tabId: string) =>
					busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
				const appA = connect(c, {
					tabId: 'tab-a',
					multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: countedA.cache,
					cacheSaveDebounceMs: 10
				});
				const appB = connect(c, {
					tabId: 'tab-b',
					multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: cacheB,
					cacheSaveDebounceMs: 10
				});
				const hSeed = appA.items({ board: 'x1' }).window();
				const hB = appB.items({ board: 'x1' }).window();
				let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
				try {
					await expect.poll(() => hSeed.status() === 'live' && hB.status() === 'live').toBe(true);
					await expect.poll(() => countedA.keys().length > 0).toBe(true);
					const key = countedA.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBe('old');
					hSeed.dispose();

					pauseSaveB = true;
					setMeta('new');
					await hB.refresh();
					await saveEntered.promise;

					// EDGE_CASE: B is disposed while its saveAtomic is unfinished, so the teardown notification still delivers.
					hB.dispose();
					appB.$client.dispose();

					// EDGE_CASE: A opens only after B is disposed, so its read sees the pre-refresh 'old' meta.
					pauseReadA = true;
					hA = appA.items({ board: 'x1' }).window();
					await readEntered.promise;

					saveRelease.resolve();
					await expect.poll(async () => (await store.load(key))?.meta).toBe('new');

					readRelease.resolve();
					await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
					expect(hA.meta()).toBe('new');
					expect((await store.load(key))?.meta).toBe('new');
				} finally {
					saveRelease.resolve();
					readRelease.resolve();
					hSeed.dispose();
					hB.dispose();
					hA?.dispose();
					appA.$client.dispose();
					appB.$client.dispose();
					server.dispose();
				}
			}
		}
	}, 25_000);

	it('newly created client A opening after Tab B disposed during unfinished saveAtomic never retains stale metadata', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const adapterMode of ['delayed-readForOpen', 'delayed-load', 'unmodified-memory'] as const) {
			for (const busMode of modes) {
				const { c, server, setMeta } = makeMetaServer('old');
				const store = memoryCacheAdapter();
				const bus = createMemoryMultiTabBus();
				const channel = `new-client-pending-save-${adapterMode}-${busMode}-${crypto.randomUUID()}`;
				let pauseSaveB = false;
				let pauseReadA = false;
				const saveEntered = gate();
				const saveRelease = gate();
				const readEntered = gate();
				const readRelease = gate();
				const cacheB: CacheAdapter = {
					...store,
					async saveAtomic(k, record, version, permit) {
						if (pauseSaveB) {
							pauseSaveB = false;
							saveEntered.resolve();
							await saveRelease.promise;
						}
						return store.saveAtomic(k, record, version, permit);
					}
				};
				const countedB = countingCache(cacheB);
				const cacheA: CacheAdapter =
					adapterMode === 'unmodified-memory'
						? store
						: {
								load: async (k) => {
									const rec = await store.load(k);
									if (adapterMode === 'delayed-load' && pauseReadA) {
										pauseReadA = false;
										readEntered.resolve();
										await readRelease.promise;
									}
									return rec;
								},
								saveAtomic: (k, rec, ver, permit) => store.saveAtomic(k, rec, ver, permit),
								delete: (k) => store.delete(k),
								clearAll: () => store.clearAll(),
								...(adapterMode === 'delayed-readForOpen'
									? {
											readForOpen: async (k, id) => {
												const res = await store.readForOpen!(k, id);
												if (pauseReadA) {
													pauseReadA = false;
													readEntered.resolve();
													await readRelease.promise;
												}
												return res;
											}
										}
									: {})
							};
				const makePort = (tabId: string) =>
					busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

				const appB = connect(c, {
					tabId: 'tab-b',
					multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
					transport: makeTransport(),
					cache: countedB.cache,
					cacheSaveDebounceMs: 10
				});
				const hB = appB.items({ board: 'x1' }).window();
				let appA: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let hA: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
				try {
					await expect.poll(() => hB.status()).toBe('live');
					await expect.poll(() => countedB.keys().length > 0).toBe(true);
					const key = countedB.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBe('old');

					pauseSaveB = true;
					setMeta('new');
					await hB.refresh();
					await saveEntered.promise;

					// EDGE_CASE: B is disposed before A is constructed, so A never receives the teardown cache_saved message.
					hB.dispose();
					appB.$client.dispose();
					await bus.locks.request(channel, {}, async () => {});

					// EDGE_CASE: A opens its window while B's saveAtomic still holds cacheLock.
					pauseReadA = adapterMode !== 'unmodified-memory';
					appA = connect(c, {
						tabId: 'tab-a',
						multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
						transport: makeTransport(),
						cache: cacheA,
						cacheSaveDebounceMs: 10
					});
					hA = appA.items({ board: 'x1' }).window();
					if (adapterMode !== 'unmodified-memory') {
						await readEntered.promise;
					} else {
						await new Promise((r) => setTimeout(r, 15));
					}

					saveRelease.resolve();
					await expect.poll(async () => (await store.load(key))?.meta).toBe('new');
					readRelease.resolve();

					await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
					expect(hA.meta()).toBe('new');
					expect((await store.load(key))?.meta).toBe('new');
				} finally {
					saveRelease.resolve();
					readRelease.resolve();
					hA?.dispose();
					hB.dispose();
					appA?.$client.dispose();
					appB.$client.dispose();
					server.dispose();
				}
			}
		}
	}, 35_000);
});

describe('Cache metadata, freshness, and deduplication', () => {
	it('cache preserves undefined vs null meta, re-persists after clearAll + reopen, and retires closed-window fingerprints', async () => {
		const log = txLog();
		const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id],
			meta: metaCodec
		});
		const c = contract({ items });
		let currentMeta: JsonValue | undefined = undefined;
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: () => ({
						at: log.head(principal.tenantId),
						items: [{ id: 'r1', score: 1, title: 'm1' }],
						meta: currentMeta,
						range: {},
						next: 'end'
					})
				}
			},
			{ log, authenticate: () => principal }
		);
		const sharedStore = memoryCacheAdapter();
		const cache = countingCache(sharedStore);
		const app = connect(c, {
			multiTab: false,
			cache: cache.cache,
			cacheSaveDebounceMs: 10,
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
		});
		const w1 = app.items({ board: 'x1' }).window();
		let w2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
		try {
			await expect.poll(() => w1.status()).toBe('live');
			await expect.poll(() => cache.writes()).toBe(1);
			const key = cache.keys()[0]!;
			expect((await sharedStore.load(key))?.meta).toBeUndefined();

			currentMeta = null;
			await w1.refresh();
			await expect.poll(() => cache.writes()).toBe(2);
			expect((await sharedStore.load(key))?.meta).toBeNull();

			// EDGE_CASE: A stale in-memory fingerprint must not suppress the save after clearAll().
			w1.dispose();
			await sharedStore.clearAll();
			expect(await sharedStore.load(key)).toBeUndefined();

			w2 = app.items({ board: 'x1' }).window();
			await expect.poll(() => w2!.status()).toBe('live');
			await expect.poll(() => cache.writes()).toBe(3);
			expect((await sharedStore.load(key))?.meta).toBeNull();
		} finally {
			w1.dispose();
			w2?.dispose();
			app.$client.dispose();
			server.dispose();
		}

		const { c: c2, server: restartedServer } = makeSimpleServer();
		const bus = createMemoryMultiTabBus();
		const store2 = memoryCacheAdapter();
		const leaderCache = countingCache(store2);
		const followerCache = countingCache(store2);
		const leader = connect(c2, {
			tabId: 'leader',
			transport: httpSseTransport(base, { fetch: (i, init) => restartedServer.fetch(new Request(i, init)) }),
			cache: leaderCache.cache,
			cacheSaveDebounceMs: 10,
			multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
		});
		const follower = connect(c2, {
			tabId: 'follower',
			transport: httpSseTransport(base, { fetch: (i, init) => restartedServer.fetch(new Request(i, init)) }),
			cache: followerCache.cache,
			cacheSaveDebounceMs: 10,
			multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
		});
		try {
			await expect.poll(() => leader.$client.role()).toBe('leader');
			for (let batchStart = 0; batchStart < 120; batchStart += 20) {
				const handles = Array.from({ length: 20 }, (_, offset) =>
					leader.items({ board: `b-${batchStart + offset}` }).window()
				);
				await expect.poll(() => handles.every((h) => h.status() === 'live')).toBe(true);
				for (const h of handles) {
					h.dispose();
				}
			}
			await expect.poll(() => leaderCache.writes()).toBe(120);
			// EDGE_CASE: The previously idle follower must persist after clearAll() without a stale in-memory fingerprint.
			await store2.clearAll();
			const fw = follower.items({ board: 'b-0' }).window();
			try {
				await expect.poll(() => fw.status()).toBe('live');
				await expect.poll(() => followerCache.writes()).toBe(1);
			} finally {
				fw.dispose();
			}
		} finally {
			leader.$client.dispose();
			follower.$client.dispose();
			restartedServer.dispose();
		}
	});

	it('same-checkpoint metadata transitions (undefined -> delayed null -> undefined + dispose) persist latest undefined', async () => {
		let currentMeta: JsonValue | undefined = undefined;
		const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id],
			meta: metaCodec
		});
		const c = contract({ items });
		const log = txLog();
		const server = serve(
			c,
			{
				items: {
					check: () => {},
					snapshot: () => ({
						at: log.head(principal.tenantId),
						items: [{ id: 'r1', score: 1, title: 'v0' }],
						range: {},
						next: 'end',
						...(currentMeta !== undefined ? { meta: currentMeta } : {})
					})
				}
			},
			{ log, authenticate: () => principal }
		);
		const store = memoryCacheAdapter();
		const nullSaveStarted = gate();
		const nullSaveRelease = gate();
		let savedKey = '';
		let blockedNull = false;
		const cache: CacheAdapter = {
			...store,
			async saveAtomic(key, record, expected, permit) {
				savedKey = key;
				if (record.meta === null && !blockedNull) {
					blockedNull = true;
					nullSaveStarted.resolve();
					await nullSaveRelease.promise;
				}
				return store.saveAtomic(key, record, expected, permit);
			}
		};
		const app = connect(c, {
			multiTab: false,
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache,
			cacheSaveDebounceMs: 10
		});
		const w1 = app.items({ board: 'x1' }).window();
		let w2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
		try {
			await expect.poll(() => w1.status()).toBe('live');
			await expect.poll(() => savedKey.length > 0).toBe(true);
			expect((await store.load(savedKey))?.meta).toBeUndefined();

			currentMeta = null;
			await w1.refresh();
			await nullSaveStarted.promise;

			currentMeta = undefined;
			await w1.refresh();
			w1.dispose();

			// EDGE_CASE: The queued omitted-metadata save must run after the blocked null save and win.
			nullSaveRelease.resolve();
			await expect.poll(async () => (await store.load(savedKey))?.meta).toBeUndefined();
			await new Promise((resolve) => setTimeout(resolve, 25));
			expect((await store.load(savedKey))?.meta).toBeUndefined();

			w2 = app.items({ board: 'x1' }).window();
			await expect.poll(() => w2!.status()).toBe('live');
			expect(w2.meta()).toBeUndefined();
		} finally {
			nullSaveRelease.resolve();
			w1.dispose();
			w2?.dispose();
			app.$client.dispose();
			server.dispose();
		}
	});

	it('causal Lamport clock preserves newer same-checkpoint metadata across follower->leader blocked disposal (both directions) and unblocked ownership transfer', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
		const makeMetaServer = (initialMeta: JsonValue | undefined) => {
			let currentMeta = initialMeta;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: 'one' }],
							range: {},
							next: 'end',
							meta: currentMeta
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			return {
				c,
				server,
				setMeta: (next: JsonValue | undefined) => {
					currentMeta = next;
				}
			};
		};
		const makeBus = (asyncTransport: boolean) => {
			const baseBus = createMemoryMultiTabBus();
			if (!asyncTransport) {
				return baseBus;
			}
			return {
				createTabPort(tabId: string) {
					const raw = baseBus.createTabPort(tabId);
					return {
						send: (msg: string) => {
							setTimeout(() => raw.send(msg), 0);
						},
						onMessage: (listener: (msg: string) => void) => raw.onMessage(listener),
						dispose: () => {
							setTimeout(() => raw.dispose(), 0);
						}
					};
				},
				locks: {
					request(
						name: string,
						options: {
							readonly steal?: boolean;
							readonly ifAvailable?: boolean;
							readonly signal?: AbortSignal;
						},
						callback: (acquired: boolean) => Promise<void>
					) {
						return baseBus.locks.request(name, options, async (acquired) => {
							await new Promise((resolve) => setTimeout(resolve, 0));
							await callback(acquired);
						});
					}
				}
			};
		};

		// EDGE_CASE: The follower owns the key and blocks its save; the leader's refresh is causally newer and disposes before the follower releases.
		for (const asyncTransport of [false, true]) {
			for (const [initialMeta, nextMeta] of [
				[null, undefined],
				[undefined, null]
			] as const) {
				const { c, server, setMeta } = makeMetaServer(initialMeta);
				const bus = makeBus(asyncTransport);
				const store = memoryCacheAdapter();
				const followerBlocked = gate();
				const followerRelease = gate();
				let savedKey = '';
				let blockedOnce = false;
				const followerCache: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						if (!blockedOnce && record.meta === initialMeta) {
							blockedOnce = true;
							followerBlocked.resolve();
							await followerRelease.promise;
						}
						return store.saveAtomic(key, record, expected, permit);
					}
				};
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: followerCache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				let wLeader: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
				let wFollower: ReturnType<ReturnType<typeof follower.items>['window']> | undefined;
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
				try {
					await expect
						.poll(() => leader.$client.role() === 'leader' && follower.$client.role() === 'follower')
						.toBe(true);
					// EDGE_CASE: The follower opens first and owns the key; its initialMeta save blocks on the per-key lock.
					wFollower = follower.items({ board: 'x1' }).window();
					await expect.poll(() => wFollower!.status()).toBe('live');
					await followerBlocked.promise;

					wLeader = leader.items({ board: 'x1' }).window();
					await expect.poll(() => wLeader!.status()).toBe('live');
					setMeta(nextMeta);
					await wLeader.refresh();
					expect(wLeader.meta()).toBe(nextMeta);
					wLeader.dispose();
					leader.$client.dispose();

					// EDGE_CASE: The leader's nextMeta save is causally newer, so it must win over the follower's blocked initialMeta save.
					followerRelease.resolve();
					await expect
						.poll(async () => {
							const rec = await store.load(savedKey);
							return rec !== undefined && rec.meta === nextMeta;
						})
						.toBe(true);
					await new Promise((resolve) => setTimeout(resolve, 25));
					expect((await store.load(savedKey))?.meta).toBe(nextMeta);

					reopened = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, {
							fetch: (i, init) => server.fetch(new Request(i, init))
						}),
						cache: store
					});
					wReopen = reopened.items({ board: 'x1' }).window();
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBe(nextMeta);
				} finally {
					followerRelease.resolve();
					wReopen?.dispose();
					reopened?.$client.dispose();
					wLeader?.dispose();
					wFollower?.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}
		}

		for (const [initialMeta, nextMeta] of [
			[null, undefined],
			[undefined, null]
		] as const) {
			const { c, server, setMeta } = makeMetaServer(initialMeta);
			const bus = makeBus(false);
			const store = memoryCacheAdapter();
			let savedKey = '';
			const persistedMetas: Array<JsonValue | undefined> = [];
			const tracked: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					const ok = await store.saveAtomic(key, record, expected, permit);
					if (ok) {
						persistedMetas.push(record.meta);
					}
					return ok;
				}
			};
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const wLeader = leader.items({ board: 'x1' }).window();
			const wFollower = follower.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => wLeader.status() === 'live' && wFollower.status() === 'live').toBe(true);
				await expect.poll(() => persistedMetas).toEqual([initialMeta]);

				// EDGE_CASE: The follower still holds stale initialMeta when the leader persists nextMeta; the transfer must not roll back.
				setMeta(nextMeta);
				await wLeader.refresh();
				await expect.poll(() => persistedMetas).toEqual([initialMeta, nextMeta]);

				wLeader.dispose();
				await new Promise((resolve) => setTimeout(resolve, 25));
				expect((await store.load(savedKey))?.meta).toBe(nextMeta);
				expect(persistedMetas).toEqual([initialMeta, nextMeta]);

				leader.$client.dispose();
				await expect.poll(() => follower.$client.role()).toBe('leader');
				await expect.poll(() => wFollower.status()).toBe('live');
				await new Promise((resolve) => setTimeout(resolve, 35));

				expect((await store.load(savedKey))?.meta).toBe(nextMeta);
				expect(persistedMetas).toEqual([initialMeta, nextMeta]);
			} finally {
				wLeader.dispose();
				wFollower.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		}
	});

	it('identical-content joiner deduplication durably touches savedAt against slow speculative refresh whether joiner closes after or while queued', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
		for (const closeWhileQueued of [false, true]) {
			for (const [initialMeta, staleMeta] of [
				[null, undefined],
				[undefined, null]
			] as const) {
				let currentMeta: JsonValue | undefined = initialMeta;
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id],
					meta: metaCodec
				});
				const c = contract({ items });
				const log = txLog();
				let delayCheck = false;
				const checkEntered = gate();
				const checkRelease = gate();
				const server = serve(
					c,
					{
						items: {
							speculativeRead: true,
							check: async () => {
								if (delayCheck) {
									delayCheck = false;
									checkEntered.resolve();
									await checkRelease.promise;
								}
							},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const saveStarted = gate();
				const saveRelease = gate();
				let blockInitial = true;
				let initialSavedAt = 0;
				const counted = countingCache(store, {
					async beforeSave(_key, record) {
						if (blockInitial) {
							blockInitial = false;
							initialSavedAt = record.savedAt ?? 0;
							saveStarted.resolve();
							await saveRelease.promise;
						}
					}
				});
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'x1' }).window();
				let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let staleRefresh: Promise<void> | undefined;
				try {
					await saveStarted.promise;

					// EDGE_CASE: A's slow speculative refresh reads staleMeta at snapshotSeq 2, before B reads at snapshotSeq 3.
					currentMeta = staleMeta;
					delayCheck = true;
					staleRefresh = wA.refresh();
					await checkEntered.promise;

					// EDGE_CASE: B reads initialMeta, identical content to A's blocked initial write, so B's save deduplicates.
					currentMeta = initialMeta;
					tabB = connect(c, {
						tabId: 'tab-b',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
					});
					wB = tabB.items({ board: 'x1' }).window();
					await expect.poll(() => wB!.status()).toBe('live');

					if (closeWhileQueued) {
						// EDGE_CASE: B closes while its deduplication is still queued behind A's blocked save.
						wB.dispose();
						tabB.$client.dispose();
						saveRelease.resolve();
						await expect.poll(() => counted.writes()).toBe(1);
					} else {
						// EDGE_CASE: B deduplicates via touchSavedAt with 0 extra saveAtomic writes, then closes.
						saveRelease.resolve();
						await expect.poll(() => counted.writes()).toBe(1);
						const keyBeforeClose = counted.keys()[0]!;
						const wBarrierB = tabB.items({ board: 'barrier-b' }).window();
						await expect.poll(() => wBarrierB.status()).toBe('live');
						await expect.poll(() => counted.keys().some((k) => k !== keyBeforeClose)).toBe(true);
						wBarrierB.dispose();
						wB.dispose();
						tabB.$client.dispose();
					}

					const key = counted.keys()[0]!;
					// EDGE_CASE: Wait until B's touchSavedAt durably bumps savedAt past A's initial write before releasing A's stale refresh.
					await expect
						.poll(async () => (await store.load(key))?.savedAt ?? 0)
						.toBeGreaterThan(initialSavedAt);

					checkRelease.resolve();
					await staleRefresh;

					const wBarrierA = tabA.items({ board: 'barrier-a' }).window();
					await expect.poll(() => wBarrierA.status()).toBe('live');
					await expect
						.poll(() => {
							let count = 0;
							for (const k of counted.keys()) {
								if (k !== key) {
									count++;
								}
							}
							return count;
						})
						.toBeGreaterThanOrEqual(closeWhileQueued ? 1 : 2);
					wBarrierA.dispose();

					expect(counted.keys().filter((k) => k === key)).toHaveLength(1);
					expect((await store.load(key))?.meta).toBe(initialMeta);

					reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
					wReopen = reopened.items({ board: 'x1' }).window();
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBe(initialMeta);
				} finally {
					saveRelease.resolve();
					checkRelease.resolve();
					await staleRefresh?.catch(() => {});
					wReopen?.dispose();
					reopened?.$client.dispose();
					wB?.dispose();
					wA.dispose();
					tabB?.$client.dispose();
					tabA.$client.dispose();
					server.dispose();
				}
			}
		}
	});

	it('delayed readForOpen hydration never resets newer persisted freshness in multiTab false or true', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
		for (const multiTab of [false, true]) {
			for (const delayedUndefined of [false, true]) {
				let currentMeta: JsonValue | undefined = null;
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id],
					meta: metaCodec
				});
				const c = contract({ items });
				const log = txLog();
				let delayCheck = false;
				const checkEntered = gate();
				const checkRelease = gate();
				const server = serve(
					c,
					{
						items: {
							speculativeRead: true,
							check: async () => {
								if (delayCheck) {
									delayCheck = false;
									checkEntered.resolve();
									await checkRelease.promise;
								}
							},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const store = memoryCacheAdapter();
				let pauseNextRead = false;
				const readPaused = gate();
				const readRelease = gate();
				const delayedCache: CacheAdapter = {
					...store,
					async readForOpen(key, identity) {
						const result = store.readForOpen
							? await store.readForOpen(key, identity)
							: { record: await store.load(key), permit: { scopeToken: 't' } };
						if (pauseNextRead) {
							pauseNextRead = false;
							readPaused.resolve();
							await readRelease.promise;
							return delayedUndefined ? { record: undefined, permit: result.permit } : result;
						}
						return result;
					}
				};
				const counted = countingCache(delayedCache);
				const bus = createMemoryMultiTabBus();
				const app = connect(c, {
					tabId: 'single',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: multiTab ? { port: bus.createTabPort('single'), locks: bus.locks } : false
				});
				const h1 = app.items({ board: 'x1' }).window();
				let h2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
				let h3: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
				try {
					await expect.poll(() => h1.status()).toBe('live');
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBeNull();

					// EDGE_CASE: h2's readForOpen captures the older record (or undefined) and pauses before it resolves.
					pauseNextRead = true;
					h2 = app.items({ board: 'x1' }).window();
					let h2SawStaleMeta = false;
					const stopH2 = h2.subscribeIds(() => {
						if (h2!.meta() === null) {
							h2SawStaleMeta = true;
						}
					});
					await readPaused.promise;

					// EDGE_CASE: The older speculative refresh on h1 (stale null) is still in flight when h3's newer omitted-meta refresh completes.
					delayCheck = true;
					const olderRefresh = h1.refresh();
					await checkEntered.promise;

					currentMeta = undefined;
					h3 = app.items({ board: 'x1' }).window();
					await expect.poll(() => h3!.status()).toBe('live');
					await h3.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();

					readRelease.resolve();
					await expect.poll(() => h2!.status()).toBe('live');
					stopH2();
					expect(h2SawStaleMeta).toBe(false);
					expect(h2.meta()).toBeUndefined();

					checkRelease.resolve();
					await olderRefresh;
					const wBarrier = app.items({ board: 'barrier' }).window();
					await expect.poll(() => wBarrier.status()).toBe('live');
					await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
					wBarrier.dispose();

					expect((await store.load(key))?.meta).toBeUndefined();
				} finally {
					readRelease.resolve();
					checkRelease.resolve();
					h1.dispose();
					h2?.dispose();
					h3?.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}
		}
	});

	it('guards wider-sibling merges, removal+update advancement, in-flight load disposal, queued snapshot deltas, last-sibling delayed readForOpen, and touchSavedAt fallback', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });

		// EDGE_CASE: Row 3 is outside the narrow window's range but inside the wider sibling's, so checkpoint 2 must not persist without it.
		{
			const db = new Map<string, { id: string; score: number; title: string }>([
				['1', { id: '1', score: 1, title: 'one' }],
				['2', { id: '2', score: 2, title: 'two' }]
			]);
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ limit, after }) => {
							const ordered = [...db.values()].sort((a, b) => a.score - b.score);
							if (limit === 1 && !after) {
								const first = ordered[0]!;
								return {
									at: log.head(principal.tenantId),
									items: [first],
									range: { to: [first.score, first.id] },
									bound: [first.score, first.id],
									next: 'cursor-1'
								};
							}
							return {
								at: log.head(principal.tenantId),
								items: after ? ordered.slice(1) : ordered,
								range: {},
								next: 'end'
							};
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			const bus = createAsyncMultiTabBus();
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const tabA = connect(c, {
				tabId: 'tab-a',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
			});
			const tabB = connect(c, {
				tabId: 'tab-b',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
			});
			const wWide = tabA.items({ board: 'x1' }).window({ limit: 10 });
			const wNarrowA = tabA.items({ board: 'x1' }).window({ limit: 1 });
			const wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
			let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await expect
					.poll(() => wWide.status() === 'live' && wNarrowA.status() === 'live' && wB.status() === 'live')
					.toBe(true);
				await wB.extend();
				await expect.poll(() => new Set(counted.keys()).size).toBe(2);
				let narrowKey = '';
				for (const k of new Set(counted.keys())) {
					if ((await store.load(k))?.queryKey === '[null,1,null]') {
						narrowKey = k;
					}
				}
				expect(narrowKey).not.toBe('');
				await expect.poll(async () => (await store.load(narrowKey))?.ids).toEqual(['1', '2']);

				wB.dispose();
				tabB.$client.dispose();

				db.set('3', { id: '3', score: 3, title: 'three' });
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert(db.get('3')!);
				});
				await expect.poll(() => wWide.row('3')?.title).toBe('three');

				db.set('1', { id: '1', score: 1, title: 'one-v2' });
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert(db.get('1')!);
				});
				await expect.poll(() => wNarrowA.row('1')?.title).toBe('one-v2');

				wNarrowA.dispose();
				wWide.dispose();
				tabA.$client.dispose();
				await new Promise((resolve) => setTimeout(resolve, 40));

				const stored = await store.load(narrowKey);
				expect(stored?.checkpoint).toBe(0);
				expect(stored?.ids).toEqual(['1', '2']);

				reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
				wReopen = reopened.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wReopen!.status()).toBe('live');
				expect(wReopen.ids()).toEqual(['1', '2', '3']);
			} finally {
				wReopen?.dispose();
				reopened?.$client.dispose();
				wNarrowA.dispose();
				wWide.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		}

		for (const matchingCoverage of [true, false]) {
			let currentMeta: JsonValue | undefined = null;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ after }) =>
							matchingCoverage || after
								? {
										at: log.head(principal.tenantId),
										items: after
											? [{ id: '2', score: 2, title: 'two' }]
											: [
													{ id: '1', score: 1, title: 'one' },
													{ id: '2', score: 2, title: 'two' }
												],
										range: {},
										next: 'end',
										meta: currentMeta
									}
								: {
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: 'one' }],
										range: { to: [1, '1'] },
										bound: [1, '1'],
										next: 'cursor-1',
										meta: currentMeta
									}
					}
				},
				{ log, authenticate: () => principal }
			);
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			const bus = createAsyncMultiTabBus();
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const tabB = connect(c, {
				tabId: 'tab-b',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
			});
			const tabC = connect(c, {
				tabId: 'tab-c',
				transport: makeTransport(),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
			});
			const wB = tabB.items({ board: 'x1' }).window({ limit: 1 });
			const wC = tabC.items({ board: 'x1' }).window({ limit: 1 });
			try {
				await expect.poll(() => wB.status() === 'live' && wC.status() === 'live').toBe(true);
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;

				currentMeta = undefined;
				await wC.refresh();
				await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();

				currentMeta = null;
				await wB.refresh();
				if (!matchingCoverage) {
					await wB.extend();
				}
				await expect
					.poll(async () => {
						const rec = await store.load(key);
						return rec?.meta === null && rec.next === 'end' && rec.ids.length === 2;
					})
					.toBe(true);

				wB.dispose();
				tabB.$client.dispose();
				await expect.poll(() => tabC.$client.role()).toBe('leader');

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.remove('2');
				});
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'one-v2' });
				});
				await expect.poll(() => wC.row('1')?.title).toBe('one-v2');

				wC.dispose();
				tabC.$client.dispose();
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

				const stored = await store.load(key);
				expect(stored?.checkpoint).toBe(2);
				expect(stored?.ids).toEqual(['1']);
				expect(stored?.rows['2']).toBeUndefined();
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('one-v2');
				expect(stored?.meta).toBeNull();
				expect(stored?.next).toBe('end');
			} finally {
				wB.dispose();
				wC.dispose();
				tabB.$client.dispose();
				tabC.$client.dispose();
				server.dispose();
			}
		}

		// EDGE_CASE: Storage must hold checkpoint 2 before replay, even when disposal happens during the asynchronous cache.load() for delta cp=2.
		{
			let currentMeta: JsonValue | undefined = null;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: 'one' }],
							range: {},
							next: 'end',
							meta: currentMeta
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const store = memoryCacheAdapter();
			let pauseLoad = false;
			const loadEntered = gate();
			const loadRelease = gate();
			const gatedStore: CacheAdapter = {
				...store,
				async load(key) {
					if (pauseLoad) {
						pauseLoad = false;
						loadEntered.resolve();
						await loadRelease.promise;
					}
					return store.load(key);
				}
			};
			const counted = countingCache(gatedStore);
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 10
			});
			const h1 = app.items({ board: 'x1' }).window();
			const h2 = app.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => h1.status() === 'live' && h2.status() === 'live').toBe(true);
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;

				currentMeta = undefined;
				await h2.refresh();
				await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
				h2.dispose();

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

				pauseLoad = true;
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v2' });
				});
				await loadEntered.promise;

				h1.dispose();
				app.$client.dispose();
				loadRelease.resolve();

				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);
				const stored = await store.load(key);
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
				expect(stored?.meta).toBeUndefined();
			} finally {
				loadRelease.resolve();
				h1.dispose();
				h2.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}

		// EDGE_CASE: h2's newer captured snapshot is queued behind a blocked write, and two deltas arrive before it unblocks.
		{
			let currentMeta: JsonValue | undefined = null;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: 'one' }],
							range: {},
							next: 'end',
							meta: currentMeta
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const store = memoryCacheAdapter();
			let blockNextSave = false;
			const saveStarted = gate();
			const saveRelease = gate();
			const counted = countingCache(store, {
				async beforeSave() {
					if (blockNextSave) {
						blockNextSave = false;
						saveStarted.resolve();
						await saveRelease.promise;
					}
				}
			});
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 10
			});
			const h1 = app.items({ board: 'x1' }).window();
			const h2 = app.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => h1.status() === 'live' && h2.status() === 'live').toBe(true);
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;

				blockNextSave = true;
				await h1.refresh();
				await saveStarted.promise;

				currentMeta = undefined;
				await h2.refresh();
				h2.dispose();

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v2' });
				});
				await expect.poll(() => h1.row('1')?.title).toBe('v2');

				saveRelease.resolve();
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);
				h1.dispose();
				app.$client.dispose();

				const stored = await store.load(key);
				expect(stored?.checkpoint).toBe(2);
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
				expect(stored?.meta).toBeUndefined();
			} finally {
				saveRelease.resolve();
				h1.dispose();
				h2.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}

		// EDGE_CASE: The last installed sibling closes before readForOpen() resolves, and a delta follows.
		for (const multiTab of [false, true]) {
			let currentMeta: JsonValue | undefined = null;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: 'one' }],
							range: {},
							next: 'end',
							meta: currentMeta
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const store = memoryCacheAdapter();
			let pauseNextRead = false;
			const readPaused = gate();
			const readRelease = gate();
			const delayedCache: CacheAdapter = {
				...store,
				async readForOpen(key, identity) {
					const result = store.readForOpen
						? await store.readForOpen(key, identity)
						: { record: await store.load(key), permit: { scopeToken: 't' } };
					if (pauseNextRead) {
						pauseNextRead = false;
						readPaused.resolve();
						await readRelease.promise;
					}
					return result;
				}
			};
			const counted = countingCache(delayedCache);
			const bus = createMemoryMultiTabBus();
			const app = connect(c, {
				tabId: 'single',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 10,
				multiTab: multiTab ? { port: bus.createTabPort('single'), locks: bus.locks } : false
			});
			const h1 = app.items({ board: 'x1' }).window();
			let h2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
			let h3: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
			try {
				await expect.poll(() => h1.status()).toBe('live');
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.meta).toBeNull();

				pauseNextRead = true;
				h2 = app.items({ board: 'x1' }).window();
				let sawStaleNull = false;
				const stop = h2.subscribeIds(() => {
					if (h2!.meta() === null) {
						sawStaleNull = true;
					}
				});
				await readPaused.promise;

				currentMeta = undefined;
				h3 = app.items({ board: 'x1' }).window();
				await expect.poll(() => h3!.status()).toBe('live');
				await h3.refresh();
				await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
				const savedByH3 = (await store.load(key))?.savedAt ?? 0;

				h1.dispose();
				h3.dispose();
				readRelease.resolve();
				await expect.poll(() => h2!.status()).toBe('live');
				stop();
				expect(sawStaleNull).toBe(false);
				expect(h2.meta()).toBeUndefined();

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await expect.poll(() => h2!.row('1')?.title).toBe('v1');
				h2.dispose();
				app.$client.dispose();
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

				const stored = await store.load(key);
				expect(stored?.meta).toBeUndefined();
				expect(stored?.savedAt ?? 0).toBeGreaterThanOrEqual(savedByH3);
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
			} finally {
				readRelease.resolve();
				h1.dispose();
				h2?.dispose();
				h3?.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}

		// EDGE_CASE: Single-tab custom adapter omitting touchSavedAt advances durable savedAt on identical-content dedup.
		{
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			let snapshotCalls = 0;
			const secondSnapEntered = gate();
			const secondSnapRelease = gate();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: async () => {
							if (++snapshotCalls === 2) {
								secondSnapEntered.resolve();
								await secondSnapRelease.promise;
							}
							return {
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end'
							};
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const inner = memoryCacheAdapter();
			const minimalCache: CacheAdapter = {
				load: (key) => inner.load(key),
				saveAtomic: (key, rec, ver, permit) => inner.saveAtomic(key, rec, ver, permit),
				delete: (key) => inner.delete(key),
				clearAll: () => inner.clearAll(),
				readForOpen: inner.readForOpen?.bind(inner),
				fence: inner.fence?.bind(inner),
				revokeScope: inner.revokeScope?.bind(inner)
			};
			const counted = countingCache(minimalCache);
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 10
			});
			// EDGE_CASE: Both windows pass readForOpen on the empty cache; h2 then dedupes via fallback saveAtomic.
			const h1 = app.items({ board: 'x1' }).window();
			const h2 = app.items({ board: 'x1' }).window();
			try {
				await secondSnapEntered.promise;
				await expect.poll(() => counted.writes()).toBe(1);
				const key = counted.keys()[0]!;
				const saved1 = (await inner.load(key))?.savedAt ?? 0;

				secondSnapRelease.resolve();
				await expect.poll(() => h2.status()).toBe('live');
				await expect.poll(async () => (await inner.load(key))?.savedAt ?? 0).toBeGreaterThan(saved1);
			} finally {
				secondSnapRelease.resolve();
				h1.dispose();
				h2.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}
	}, 15_000);

	it('preserves newer cross-tab snapshot metadata under queued local deltas', async () => {
		const { c, server, setMeta, setTitle } = makeMetaServer('m0');
		const store = memoryCacheAdapter();
		const bus = createMemoryMultiTabBus();
		let pauseA = false;
		const aEntered = gate();
		const aRelease = gate();
		const cacheA: CacheAdapter = {
			...store,
			async saveAtomic(key, record, version, permit) {
				if (pauseA) {
					pauseA = false;
					aEntered.resolve();
					await aRelease.promise;
				}
				return store.saveAtomic(key, record, version, permit);
			}
		};
		const countedA = countingCache(cacheA);
		const appA = connect(c, {
			tabId: 'tab-a',
			multiTab: { channelName: 'cross-tab-meta', port: bus.createTabPort('tab-a'), locks: bus.locks },
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache: countedA.cache,
			cacheSaveDebounceMs: 10
		});
		const appB = connect(c, {
			tabId: 'tab-b',
			multiTab: { channelName: 'cross-tab-meta', port: bus.createTabPort('tab-b'), locks: bus.locks },
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			cache: store,
			cacheSaveDebounceMs: 10
		});
		const hA = appA.items({ board: 'x1' }).window();
		const hA2 = appA.items({ board: 'x1' }).window();
		const hB = appB.items({ board: 'x1' }).window();
		try {
			await expect
				.poll(() => hA.status() === 'live' && hA2.status() === 'live' && hB.status() === 'live')
				.toBe(true);
			await expect.poll(() => countedA.keys().length > 0).toBe(true);
			const key = countedA.keys()[0]!;
			await expect.poll(async () => (await store.load(key))?.meta).toBe('m0');

			pauseA = true;
			setMeta('m-pred');
			await hA.refresh();
			await aEntered.promise;

			setMeta('mA');
			await hA2.refresh();
			hA2.dispose();

			setMeta(undefined);
			await hB.refresh();
			hB.dispose();

			setTitle('v1');
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				emit.upsert({ id: '1', score: 1, title: 'v1' });
			});
			setTitle('v2');
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				emit.upsert({ id: '1', score: 1, title: 'v2' });
			});
			await expect.poll(() => hA.row('1')?.title).toBe('v2');

			aRelease.resolve();
			await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);
			const stored = await store.load(key);
			expect(stored?.meta).toBeUndefined();
			expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
		} finally {
			aRelease.resolve();
			hA.dispose();
			hA2.dispose();
			hB.dispose();
			appA.$client.dispose();
			appB.$client.dispose();
			server.dispose();
		}
	}, 15_000);
});

describe('Snapshot sequence ordering', () => {
	it('server snapshotSeq orders delayed snapshots, preserves refresh freshness across identical fingerprints, and persists empty final extend()', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
		const makeAsyncBus = (asyncTransport: boolean) => {
			const baseBus = createMemoryMultiTabBus();
			if (!asyncTransport) {
				return baseBus;
			}
			return {
				createTabPort(tabId: string) {
					const raw = baseBus.createTabPort(tabId);
					return {
						send: (msg: string) => {
							setTimeout(() => raw.send(msg), 0);
						},
						onMessage: (listener: (msg: string) => void) => raw.onMessage(listener),
						dispose: () => {
							setTimeout(() => raw.dispose(), 0);
						}
					};
				},
				locks: {
					request(
						name: string,
						options: {
							readonly steal?: boolean;
							readonly ifAvailable?: boolean;
							readonly signal?: AbortSignal;
						},
						callback: (acquired: boolean) => Promise<void>
					) {
						return baseBus.locks.request(name, options, async (acquired) => {
							await new Promise((resolve) => setTimeout(resolve, 0));
							await callback(acquired);
						});
					}
				}
			};
		};

		// EDGE_CASE: The follower's snapshot response arrives after the leader persisted newer metadata (both directions, in-memory and async bus).
		for (const asyncTransport of [false, true]) {
			for (const [staleMeta, freshMeta] of [
				[null, undefined],
				[undefined, null]
			] as const) {
				let currentMeta: JsonValue | undefined = staleMeta;
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id],
					meta: metaCodec
				});
				const c = contract({ items });
				const log = txLog();
				const followerSnapStarted = gate();
				const followerSnapRelease = gate();
				let delayFollowerSnap = false;
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: async () => {
								const capturedMeta = currentMeta;
								if (delayFollowerSnap) {
									delayFollowerSnap = false;
									followerSnapStarted.resolve();
									await followerSnapRelease.promise;
								}
								return {
									at: log.head(principal.tenantId),
									items: [{ id: '1', score: 1, title: 'one' }],
									range: {},
									next: 'end',
									meta: capturedMeta
								};
							}
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = makeAsyncBus(asyncTransport);
				const store = memoryCacheAdapter();
				let savedKey = '';
				const tracked: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						return store.saveAtomic(key, record, expected, permit);
					}
				};
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				const wLeader = leader.items({ board: 'x1' }).window();
				const wFollower = follower.items({ board: 'x1' }).window();
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
				try {
					await expect.poll(() => wLeader.status() === 'live' && wFollower.status() === 'live').toBe(true);
					await expect.poll(() => savedKey.length > 0).toBe(true);

					delayFollowerSnap = true;
					const delayedFollowerRefresh = wFollower.refresh();
					await followerSnapStarted.promise;

					currentMeta = freshMeta;
					await wLeader.refresh();
					await expect.poll(async () => (await store.load(savedKey))?.meta).toBe(freshMeta);

					followerSnapRelease.resolve();
					await delayedFollowerRefresh;
					expect(wFollower.meta()).toBe(staleMeta);

					wLeader.dispose();
					leader.$client.dispose();
					await expect.poll(() => follower.$client.role()).toBe('leader');
					await expect.poll(() => wFollower.status()).toBe('live');
					await new Promise((resolve) => setTimeout(resolve, 35));
					expect((await store.load(savedKey))?.meta).toBe(freshMeta);

					reopened = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, {
							fetch: (i, init) => server.fetch(new Request(i, init))
						}),
						cache: store
					});
					wReopen = reopened.items({ board: 'x1' }).window();
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBe(freshMeta);
				} finally {
					followerSnapRelease.resolve();
					wReopen?.dispose();
					reopened?.$client.dispose();
					wLeader.dispose();
					wFollower.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}
		}

		for (const asyncTransport of [false, true]) {
			let currentMeta: JsonValue | undefined = null;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: '1', score: 1, title: 'one' }],
							range: {},
							next: 'end',
							meta: currentMeta
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = makeAsyncBus(asyncTransport);
			const store = memoryCacheAdapter();
			let savedKey = '';
			const tracked: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					return store.saveAtomic(key, record, expected, permit);
				}
			};
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const wLeader = leader.items({ board: 'x1' }).window();
			const wFollower = follower.items({ board: 'x1' }).window();
			let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
			try {
				await expect.poll(() => wLeader.status() === 'live' && wFollower.status() === 'live').toBe(true);
				await expect.poll(async () => (savedKey ? (await store.load(savedKey))?.meta : 'unset')).toBeNull();
				const initialSavedAt = (await store.load(savedKey))?.savedAt ?? 0;

				currentMeta = undefined;
				await wFollower.refresh();
				expect(wFollower.meta()).toBeUndefined();

				// EDGE_CASE: An identical content fingerprint still advances stored savedAt, so the later ownership transfer keeps null.
				currentMeta = null;
				await wLeader.refresh();
				await expect
					.poll(async () => (await store.load(savedKey))?.savedAt ?? 0)
					.toBeGreaterThan(initialSavedAt);
				expect((await store.load(savedKey))?.meta).toBeNull();

				wLeader.dispose();
				leader.$client.dispose();
				await expect.poll(() => follower.$client.role()).toBe('leader');
				await expect.poll(() => wFollower.status()).toBe('live');
				await new Promise((resolve) => setTimeout(resolve, 35));
				expect((await store.load(savedKey))?.meta).toBeNull();

				reopened = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store
				});
				wReopen = reopened.items({ board: 'x1' }).window();
				await expect.poll(() => wReopen!.status()).toBe('live');
				expect(wReopen.meta()).toBeNull();
			} finally {
				wReopen?.dispose();
				reopened?.$client.dispose();
				wLeader.dispose();
				wFollower.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		}

		for (const multiTab of [false, true]) {
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			const log = txLog();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ after }) =>
							after
								? {
										at: log.head(principal.tenantId),
										items: [],
										range: {},
										next: 'end',
										meta: null
									}
								: {
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: 'one' }],
										range: { to: [1, '1'] },
										next: 'cursor-1'
									}
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			let savedKey = '';
			const tracked: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					return store.saveAtomic(key, record, expected, permit);
				}
			};
			const app = connect(c, {
				tabId: 'tab-a',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 10,
				multiTab: multiTab ? { port: bus.createTabPort('tab-a'), locks: bus.locks } : false
			});
			const win = app.items({ board: 'x1' }).window({ limit: 1 });
			let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect
					.poll(async () => (savedKey ? (await store.load(savedKey))?.next : undefined))
					.toBe('cursor-1');
				expect(win.hasMore()).toBe(true);
				expect(win.meta()).toBeUndefined();

				await win.extend();
				expect(win.ids()).toEqual(['1']);
				expect(win.hasMore()).toBe(false);
				expect(win.meta()).toBeNull();

				await expect.poll(async () => (await store.load(savedKey))?.next).toBe('end');
				expect((await store.load(savedKey))?.meta).toBeNull();

				win.dispose();
				app.$client.dispose();
				reopened = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store
				});
				wReopen = reopened.items({ board: 'x1' }).window({ limit: 1 });
				await expect.poll(() => wReopen!.status()).toBe('live');
				expect(wReopen.meta()).toBeNull();
				expect(wReopen.hasMore()).toBe(false);
			} finally {
				wReopen?.dispose();
				reopened?.$client.dispose();
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}
	});

	it('allocates snapshotSeq at read boundary (check/scopes, Promise & Effect, SSE & WS), orders competing handles, and avoids duplicate snapshot exports', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
		const transportFor = (server: Pick<SyncServer<never>, 'fetch' | 'attachWebSocket'>, kind: 'sse' | 'ws') =>
			kind === 'ws'
				? wsTransport('ws://sync.test/ws', { createWebSocket: createTestSocket(server) })
				: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

		for (const [driver, transportKind] of [
			['promise', 'sse'],
			['effect', 'ws']
		] as const) {
			for (const speculativeRead of [false, true]) {
				let currentMeta: JsonValue | undefined = null;
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id],
					meta: metaCodec
				});
				const summary = lens('summary', {
					from: items,
					params: paramsCodec,
					pick: ['id', 'title'],
					globallyUniqueKeys: true
				});
				const c = contract({ items, summary });
				const log = txLog();
				const checkEntered = gate();
				const checkRelease = gate();
				const scopesEntered = gate();
				const scopesRelease = gate();
				let delayCheck = false;
				let delayScopes = false;
				const scope = makeSourceScope(principal.tenantId, 'items', { board: 'x1' });
				const server =
					driver === 'promise'
						? serve(
								c,
								{
									items: {
										speculativeRead,
										check: async () => {
											if (delayCheck) {
												delayCheck = false;
												checkEntered.resolve();
												await checkRelease.promise;
											}
										},
										snapshot: () => ({
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: 'one' }],
											range: {},
											next: 'end',
											meta: currentMeta
										})
									},
									summary: {
										check: () => {},
										scopes: async () => {
											if (delayScopes) {
												delayScopes = false;
												scopesEntered.resolve();
												await scopesRelease.promise;
											}
											return [scope];
										},
										snapshot: () => ({
											at: log.head(principal.tenantId),
											items: [
												{
													key: '1',
													rev: 0,
													sourceScope: scope,
													row: { id: '1', title: 'one' }
												}
											],
											range: {},
											next: 'end'
										})
									}
								},
								{ log, authenticate: () => principal }
							)
						: Effect.runSync(
								serveEffect(
									c,
									{
										items: {
											speculativeRead,
											check: () =>
												delayCheck
													? Effect.promise(async () => {
															delayCheck = false;
															checkEntered.resolve();
															await checkRelease.promise;
														})
													: Effect.void,
											snapshot: () =>
												Effect.sync(() => ({
													at: log.head(principal.tenantId),
													items: [{ id: '1', score: 1, title: 'one' }],
													range: {},
													next: 'end',
													meta: currentMeta
												}))
										},
										summary: {
											check: () => Effect.void,
											scopes: () =>
												delayScopes
													? Effect.promise(async () => {
															delayScopes = false;
															scopesEntered.resolve();
															await scopesRelease.promise;
															return [scope];
														})
													: Effect.succeed([scope]),
											snapshot: () =>
												Effect.sync(() => ({
													at: log.head(principal.tenantId),
													items: [
														{
															key: '1',
															rev: 0,
															sourceScope: scope,
															row: { id: '1', title: 'one' }
														}
													],
													range: {},
													next: 'end'
												}))
										}
									},
									{ log, authenticate: () => Effect.succeed(principal) }
								)
							);
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const bus = createAsyncMultiTabBus();
				const leader = connect(c, {
					tabId: 'leader',
					transport: transportFor(server, transportKind),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const follower = connect(c, {
					tabId: 'follower',
					transport: transportFor(server, transportKind),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				const wL = leader.items({ board: 'x1' }).window();
				const wF = follower.items({ board: 'x1' }).window();
				const lL = !speculativeRead ? leader.summary({ board: 'x1' }).window() : undefined;
				const lF = !speculativeRead ? follower.summary({ board: 'x1' }).window() : undefined;
				try {
					await expect.poll(() => wL.status() === 'live' && wF.status() === 'live').toBe(true);
					await expect.poll(() => counted.keys().find((k) => k.includes('items'))).toBeDefined();
					const key = counted.keys().find((k) => k.includes('items'))!;

					// EDGE_CASE: Non-speculative: the slow check() runs before cut(), so the follower reads null (S1) and the leader reads omitted (S2 > S1).
					// Speculative: cut() runs at read entry BEFORE slow check(), so leader reads null(S1), follower reads omitted(S2 > S1).
					delayCheck = true;
					const delayedLeader = wL.refresh();
					await checkEntered.promise;
					if (speculativeRead) {
						currentMeta = undefined;
						await wF.refresh();
						checkRelease.resolve();
						await delayedLeader;
					} else {
						await wF.refresh();
						currentMeta = undefined;
						checkRelease.resolve();
						await delayedLeader;
					}
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();

					// EDGE_CASE: Lens slow scopes() allocates snapshotSeq after scopes() completes.
					if (lL && lF) {
						await expect.poll(() => lL.status() === 'live' && lF.status() === 'live').toBe(true);
						await expect.poll(() => counted.keys().find((k) => k.includes('summary'))).toBeDefined();
						const lensKey = counted.keys().find((k) => k.includes('summary'))!;
						delayScopes = true;
						const delayedLens = lL.refresh();
						await scopesEntered.promise;
						await lF.refresh();
						const afterFollower = (await store.load(lensKey))?.savedAt ?? 0;
						scopesRelease.resolve();
						await delayedLens;
						await expect
							.poll(async () => (await store.load(lensKey))?.savedAt ?? 0)
							.toBeGreaterThan(afterFollower);
					}

					wL.dispose();
					lL?.dispose();
					leader.$client.dispose();
					await expect.poll(() => follower.$client.role()).toBe('leader');
					await expect.poll(() => wF.status()).toBe('live');
					expect((await store.load(key))?.meta).toBeUndefined();
				} finally {
					checkRelease.resolve();
					scopesRelease.resolve();
					lL?.dispose();
					lF?.dispose();
					wL.dispose();
					wF.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}
		}

		for (const multiTab of [false, true]) {
			for (const blockedPredecessor of [false, true]) {
				for (const [staleMeta, freshMeta] of [
					[null, undefined],
					[undefined, null]
				] as const) {
					let currentMeta: JsonValue | undefined = staleMeta;
					const items = collection('items', {
						params: paramsCodec,
						item: rowCodec,
						key: (r) => r.id,
						sort: (r) => [r.score, r.id],
						meta: metaCodec
					});
					const c = contract({ items });
					const log = txLog();
					const checkEntered = gate();
					const checkRelease = gate();
					const blockSaveStarted = gate();
					const blockSaveRelease = gate();
					let delayCheck = false;
					let blockNextSave = false;
					const server = serve(
						c,
						{
							items: {
								speculativeRead: true,
								check: async () => {
									if (delayCheck) {
										delayCheck = false;
										checkEntered.resolve();
										await checkRelease.promise;
									}
								},
								snapshot: () => ({
									at: log.head(principal.tenantId),
									items: [{ id: '1', score: 1, title: 'one' }],
									range: {},
									next: 'end',
									meta: currentMeta
								})
							}
						},
						{ log, authenticate: () => principal }
					);
					const store = memoryCacheAdapter();
					const counted = countingCache(store, {
						async beforeSave() {
							if (blockNextSave) {
								blockNextSave = false;
								blockSaveStarted.resolve();
								await blockSaveRelease.promise;
							}
						}
					});
					const bus = createMemoryMultiTabBus();
					const app = connect(c, {
						tabId: 'single-client',
						transport: httpSseTransport(base, {
							fetch: (i, init) => server.fetch(new Request(i, init))
						}),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: multiTab ? { port: bus.createTabPort('single-client'), locks: bus.locks } : false
					});
					const h1 = app.items({ board: 'x1' }).window();
					const h2 = app.items({ board: 'x1' }).window();
					let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let wReopen: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
					try {
						await expect.poll(() => h1.status() === 'live' && h2.status() === 'live').toBe(true);
						await expect.poll(() => counted.keys().length > 0).toBe(true);
						const key = counted.keys()[0]!;

						if (blockedPredecessor) {
							blockNextSave = true;
							await h1.refresh();
							await blockSaveStarted.promise;
						}

						// EDGE_CASE: h1's older speculative read (staleMeta) finishes its check() last.
						delayCheck = true;
						const staleRead = h1.refresh();
						await checkEntered.promise;

						currentMeta = freshMeta;
						await h2.refresh();

						checkRelease.resolve();
						await staleRead;
						blockSaveRelease.resolve();

						await expect.poll(async () => (await store.load(key))?.meta).toBe(freshMeta);
						const settledWrites = counted.writes();
						h1.dispose();
						h2.dispose();
						app.$client.dispose();

						reopened = connect(c, {
							multiTab: false,
							transport: httpSseTransport(base, {
								fetch: (i, init) => server.fetch(new Request(i, init))
							}),
							cache: store
						});
						wReopen = reopened.items({ board: 'x1' }).window();
						await expect.poll(() => wReopen!.status()).toBe('live');
						expect(wReopen.meta()).toBe(freshMeta);
						expect(settledWrites).toBeGreaterThanOrEqual(1);
					} finally {
						checkRelease.resolve();
						blockSaveRelease.resolve();
						wReopen?.dispose();
						reopened?.$client.dispose();
						h1.dispose();
						h2.dispose();
						app.$client.dispose();
						server.dispose();
					}
				}
			}
		}

		{
			const exportSpy = vi.spyOn(ClientKernel.prototype, 'exportCacheRecord');
			const { c, server } = makeSimpleServer();
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				emit.upsert({ id: 'r1', score: 1, title: 'v1' });
			});
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const app1 = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 10
			});
			const w1 = app1.items({ board: 'x1' }).window();
			let app2: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let w2: ReturnType<ReturnType<typeof app1.items>['window']> | undefined;
			const releaseApp2 = gate();
			try {
				await expect.poll(() => w1.status()).toBe('live');
				await expect.poll(() => counted.writes()).toBe(1);
				expect(exportSpy).toHaveBeenCalledTimes(1);

				w1.dispose();
				app1.$client.dispose();
				exportSpy.mockClear();

				app2 = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, {
						fetch: async (input, init) => {
							await releaseApp2.promise;
							return server.fetch(new Request(input, init));
						}
					}),
					cache: counted.cache,
					cacheSaveDebounceMs: 10
				});
				w2 = app2.items({ board: 'x1' }).window();
				await expect.poll(() => w2!.status() === 'loading' && w2!.row('r1')?.title === 'init').toBe(true);
				expect(exportSpy).toHaveBeenCalledTimes(0);

				releaseApp2.resolve();
				await expect.poll(() => w2!.status()).toBe('live');
				expect(counted.writes()).toBe(1);
			} finally {
				releaseApp2.resolve();
				exportSpy.mockRestore();
				w2?.dispose();
				app2?.$client.dispose();
				w1.dispose();
				app1.$client.dispose();
				server.dispose();
			}
		}
	});

	it('keeps journal-owned snapshotSeq strictly monotonic across fresh ServerKernel restarts and frozen clocks', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
		const nowSpy = vi.spyOn(Date, 'now').mockReturnValue(1_750_000_000_000);
		try {
			// EDGE_CASE: Date.now is frozen, so nextSnapshotSeq must keep increasing without advancing log.head.
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			for (const sharedLog of [memoryLog({ epoch: 'e-mem' }), txLog()]) {
				const k1 = new ServerKernel(c, sharedLog);
				const s1 = k1.nextSnapshotSeq();
				const s2 = k1.nextSnapshotSeq();
				const k2 = new ServerKernel(c, sharedLog);
				const s3 = k2.nextSnapshotSeq();
				expect(s2).toBeGreaterThan(s1);
				expect(s3).toBeGreaterThan(s2);
				expect(sharedLog.head(principal.tenantId)).toBe(0);
			}

			for (const multiTab of [false, true]) {
				let page1Meta: JsonValue | undefined = undefined;
				let endMeta: JsonValue | undefined = null;
				const log = txLog();
				const handlers = {
					items: {
						check: () => {},
						snapshot: ({ after }: { readonly after?: string }) =>
							after
								? {
										at: log.head(principal.tenantId),
										items: [],
										range: {},
										next: 'end',
										meta: endMeta
									}
								: {
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: 'one' }],
										range: { to: [1, '1'] as const },
										next: 'cursor-1',
										meta: page1Meta
									}
					}
				};
				const server1 = serve(c, handlers, { log, authenticate: () => principal });
				let activeServer = server1;
				let restartedServer: ReturnType<typeof serve<typeof c.feeds>> | undefined;
				const bus = createMemoryMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const app = connect(c, {
					tabId: 'tab-restart',
					transport: httpSseTransport(base, {
						fetch: (i, init) => activeServer.fetch(new Request(i, init))
					}),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: multiTab ? { port: bus.createTabPort('tab-restart'), locks: bus.locks } : false
				});
				const win = app.items({ board: 'x1' }).window({ limit: 1 });
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
				try {
					await expect.poll(() => win.status()).toBe('live');
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					const seq1 = (await store.load(key))?.savedAt ?? 0;
					expect(seq1).toBeGreaterThan(0);

					// EDGE_CASE: The restarted ServerKernel shares the same journal and epoch at the same frozen Date.now().
					restartedServer = serve(c, handlers, { log, authenticate: () => principal });
					activeServer = restartedServer;
					server1.dispose();

					await win.extend();
					await expect.poll(async () => (await store.load(key))?.next).toBe('end');
					const afterExtend = await store.load(key);
					expect(afterExtend?.meta).toBeNull();
					expect(afterExtend?.savedAt ?? 0).toBeGreaterThan(seq1);

					// EDGE_CASE: A same-ms metadata refresh after restart must still be accepted and advance savedAt.
					page1Meta = 'fresh';
					await win.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBe('fresh');
					const afterRefresh = await store.load(key);
					expect(afterRefresh?.savedAt ?? 0).toBeGreaterThan(afterExtend?.savedAt ?? 0);

					endMeta = null;
					await win.extend();
					await expect.poll(async () => (await store.load(key))?.next).toBe('end');
					expect((await store.load(key))?.meta).toBeNull();

					win.dispose();
					app.$client.dispose();
					reopened = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, {
							fetch: (i, init) => activeServer.fetch(new Request(i, init))
						}),
						cache: store
					});
					wReopen = reopened.items({ board: 'x1' }).window({ limit: 1 });
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBeNull();
					expect(wReopen.hasMore()).toBe(false);
				} finally {
					wReopen?.dispose();
					reopened?.$client.dispose();
					win.dispose();
					app.$client.dispose();
					server1.dispose();
					restartedServer?.dispose();
				}
			}
		} finally {
			nowSpy.mockRestore();
		}
	});

	it('custom SyncLog and custom TxLogStorageAdapter without nextSnapshotSeq stay strictly monotonic across fresh ESM imports and frozen clocks', async () => {
		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
		const nowSpy = vi.spyOn(Date, 'now').mockReturnValue(1_750_000_000_000);
		try {
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });

			const baseMem = memoryLog({ epoch: 'e-custom-log' });
			const customSyncLog: SyncLog = {
				_tier: 'memory',
				get epoch() {
					return baseMem.epoch;
				},
				head: (t) => baseMem.head(t),
				append: (input) => baseMem.append(input),
				replay: (...args) => baseMem.replay(...args),
				replaySources: baseMem.replaySources ? (...args) => baseMem.replaySources!(...args) : undefined,
				getReceipt: (...args) => baseMem.getReceipt(...args),
				beginReceipt: (...args) => baseMem.beginReceipt(...args),
				finishReceipt: (...args) => baseMem.finishReceipt(...args),
				isNamespaceRetired: (...args) => baseMem.isNamespaceRetired(...args),
				retireNamespace: (...args) => baseMem.retireNamespace(...args),
				stats: () => baseMem.stats()
			};

			// EDGE_CASE: txLog(adapter) is re-wrapped on each restart; the adapter omits nextSnapshotSeq.
			const baseTx = createMemoryTxLogAdapter({ epoch: 'e-custom-tx' });
			const customTxAdapter: TxLogStorageAdapter = {
				get epoch() {
					return baseTx.epoch;
				},
				head: (t) => baseTx.head(t),
				append: (input) => baseTx.append(input),
				replay: (...args) => baseTx.replay(...args),
				replaySources: baseTx.replaySources ? (...args) => baseTx.replaySources!(...args) : undefined,
				getReceipt: (...args) => baseTx.getReceipt(...args),
				beginReceipt: (...args) => baseTx.beginReceipt(...args),
				finishReceipt: (...args) => baseTx.finishReceipt(...args),
				isNamespaceRetired: (...args) => baseTx.isNamespaceRetired(...args),
				retireNamespace: (...args) => baseTx.retireNamespace(...args),
				putJob: (record) => baseTx.putJob(record),
				getJob: (t, id) => baseTx.getJob(t, id),
				stats: () => baseTx.stats()
			};

			const freshUrl = (rel: string, tag: string) => new URL(`${rel}?fresh=${tag}`, import.meta.url).href;
			const loadKernel = (tag: string) =>
				// SAFETY: a dynamic import of a fresh query URL is typed any; it loads the same ServerKernel source.
				import(freshUrl('../../src/core/server-kernel.ts', tag)) as Promise<{
					ServerKernel: typeof ServerKernel;
				}>;
			const loadLog = (tag: string) =>
				// SAFETY: a dynamic import of a fresh query URL is typed any; it loads the same txLog source.
				import(freshUrl('../../src/core/log.ts', tag)) as Promise<{ txLog: typeof txLog }>;
			const skMod1 = await loadKernel('fresh-mod-1');
			const skMod2 = await loadKernel('fresh-mod-2');
			const logMod1 = await loadLog('fresh-mod-1');
			const logMod2 = await loadLog('fresh-mod-2');

			const kLog1 = new skMod1.ServerKernel(c, customSyncLog);
			const kLog2 = new skMod2.ServerKernel(c, customSyncLog);
			const sLog1 = kLog1.nextSnapshotSeq();
			const sLog2 = kLog2.nextSnapshotSeq();
			expect(sLog2).toBeGreaterThan(sLog1);
			expect(customSyncLog.head(principal.tenantId)).toBe(0);

			const frozenSyncLog = Object.freeze({ ...customSyncLog });
			const kFrozen1 = new skMod1.ServerKernel(c, frozenSyncLog);
			const kFrozen2 = new skMod2.ServerKernel(c, frozenSyncLog);
			const sFrozen1 = kFrozen1.nextSnapshotSeq();
			const sFrozen2 = kFrozen2.nextSnapshotSeq();
			expect(sFrozen2).toBeGreaterThan(sFrozen1);

			// EDGE_CASE: Freezing customSyncLog and customTxAdapter after the first allocation keeps the sequence strictly monotonic across fresh ESM imports.
			const lateFrozenLog = { ...customSyncLog };
			const lateFrozenTx = { ...customTxAdapter };
			const skMod3 = await loadKernel('fresh-mod-3');
			const logMod3 = await loadLog('fresh-mod-3');
			const sLateLog1 = new skMod1.ServerKernel(c, lateFrozenLog).nextSnapshotSeq();
			const sLateTx1 = new skMod1.ServerKernel(c, logMod1.txLog(lateFrozenTx)).nextSnapshotSeq();
			Object.freeze(lateFrozenLog);
			Object.freeze(lateFrozenTx);
			const sLateLog2 = new skMod3.ServerKernel(c, lateFrozenLog).nextSnapshotSeq();
			const sLateTx2 = new skMod3.ServerKernel(c, logMod3.txLog(lateFrozenTx)).nextSnapshotSeq();
			expect(sLateLog2).toBeGreaterThan(sLateLog1);
			expect(sLateTx2).toBeGreaterThan(sLateTx1);
			expect(lateFrozenLog.head(principal.tenantId)).toBe(0);
			expect(lateFrozenTx.head(principal.tenantId)).toBe(0);

			const kTx1 = new skMod1.ServerKernel(c, logMod1.txLog(customTxAdapter));
			const kTx2 = new skMod2.ServerKernel(c, logMod2.txLog(customTxAdapter));
			const sTx1 = kTx1.nextSnapshotSeq();
			const sTx2 = kTx2.nextSnapshotSeq();
			expect(sTx2).toBeGreaterThan(sTx1);
			expect(customTxAdapter.head(principal.tenantId)).toBe(0);

			for (const kind of ['customLog', 'customTx'] as const) {
				for (const multiTab of [false, true]) {
					let page1Meta: JsonValue | undefined = undefined;
					const makeLog = (): SyncLog => (kind === 'customLog' ? customSyncLog : txLog(customTxAdapter));
					const makeHandlers = (log: SyncLog) => ({
						items: {
							check: () => {},
							snapshot: ({ after }: { readonly after?: string }) =>
								after
									? {
											at: log.head(principal.tenantId),
											items: [],
											range: {},
											next: 'end' as const,
											meta: null
										}
									: {
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: 'one' }],
											range: { to: [1, '1'] as const },
											next: 'cursor-1',
											meta: page1Meta
										}
						}
					});
					const log1 = makeLog();
					const server1 = serve(c, makeHandlers(log1), { log: log1, authenticate: () => principal });
					let restartedServer: ReturnType<typeof serve<typeof c.feeds>> | undefined;
					let activeServer = server1;
					const store = memoryCacheAdapter();
					const counted = countingCache(store);
					const bus = createMemoryMultiTabBus();
					const app = connect(c, {
						tabId: `tab-${kind}-${String(multiTab)}`,
						transport: httpSseTransport(base, {
							fetch: (i, init) => activeServer.fetch(new Request(i, init))
						}),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: multiTab
							? { port: bus.createTabPort(`tab-${kind}-${String(multiTab)}`), locks: bus.locks }
							: false
					});
					const win = app.items({ board: 'x1' }).window({ limit: 1 });
					try {
						await expect.poll(() => win.status()).toBe('live');
						await expect.poll(() => counted.keys().length > 0).toBe(true);
						const key = counted.keys()[0]!;
						const seq1 = (await store.load(key))?.savedAt ?? 0;

						const log2 = makeLog();
						restartedServer = serve(c, makeHandlers(log2), { log: log2, authenticate: () => principal });
						activeServer = restartedServer;
						server1.dispose();

						await win.extend();
						await expect.poll(async () => (await store.load(key))?.next).toBe('end');
						const afterExtend = await store.load(key);
						expect(afterExtend?.meta).toBeNull();
						expect(afterExtend?.savedAt ?? 0).toBeGreaterThan(seq1);

						page1Meta = undefined;
						await win.refresh();
						await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
						const afterRefresh = await store.load(key);
						expect(afterRefresh?.savedAt ?? 0).toBeGreaterThan(afterExtend?.savedAt ?? 0);
					} finally {
						win.dispose();
						app.$client.dispose();
						server1.dispose();
						restartedServer?.dispose();
					}
				}
			}
		} finally {
			nowSpy.mockRestore();
		}
	});
});
