import http from 'node:http';
import path from 'node:path';
import url from 'node:url';
import { Worker } from 'node:worker_threads';

import { describe, expect, it } from 'vite-plus/test';

import {
	connect,
	createBroadcastChannelPort,
	createMemoryMultiTabBus,
	createWebLockAdapter,
	httpSseTransport,
	memoryCacheAdapter,
	wsTransport
} from '../../src/client/core.ts';
import type { CacheAdapter, CachedWindowRecord, SyncTransport } from '../../src/client/core.ts';
import { collection, contract } from '../../src/contract/index.ts';
import type { LockAdapter } from '../../src/core/leader.ts';
import { makeScopeKey, serve, txLog } from '../../src/server/index.ts';
import { isJsonObject, syncError } from '../../src/shared/index.ts';
import type { JsonValue } from '../../src/shared/index.ts';
import {
	base,
	principal,
	rowCodec,
	paramsCodec,
	gate,
	decodeServer,
	readRowTitle,
	TestPageTransitionEvent,
	stubGlobal,
	createTestSocket,
	countingCache,
	makeSimpleServer,
	makeMetaServer
} from './helpers/integration-fixtures.ts';
import type { Row } from './helpers/integration-fixtures.ts';

describe('Scope revocation and eviction ordering', () => {
	it('invalidates captured queued saves on scope revocation so revoked checkpoints never reach saveAtomic', async () => {
		const { c, server, publish } = makeSimpleServer();
		const firstWrite = gate();
		const revokedDone = gate();
		const counted = countingCache(memoryCacheAdapter(), {
			async beforeSave(_key, _record, callIndex) {
				if (callIndex === 1) {
					await firstWrite.promise;
				}
			},
			onRevokeScope: () => revokedDone.resolve()
		});
		const app = connect(c, {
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
			const winKey = counted.attemptedKeys()[0]!;
			await publish({ id: 'r1', score: 2, title: 'secret-delta' });
			await expect.poll(() => win.row('r1')?.title).toBe('secret-delta');

			const sibling = app.items({ board: 'x1' }).window({ limit: 5 });
			try {
				await expect.poll(() => sibling.status()).toBe('live');
				win.dispose();
				disposedWin = true;
				server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'x1' }));
				await expect.poll(() => sibling.status()).toBe('revoked');

				firstWrite.resolve();
				await revokedDone.promise;
				expect(counted.attemptedCheckpoints(winKey)).toEqual([0]);
			} finally {
				sibling.dispose();
			}
		} finally {
			firstWrite.resolve();
			if (!disposedWin) {
				win.dispose();
			}
			app.$client.dispose();
			server.dispose();
		}
	});

	it('suspended follower enforces revocation on resume and re-registers after leader expiry', async () => {
		// (a) Revocation while suspended must be enforced immediately on resume even when leader term is unchanged.
		{
			let allowBoardB = true;
			const log = txLog();
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'secret' }]]);
			const server = serve(
				c,
				{
					items: {
						check: ({ params }) => {
							if (params.board === 'B' && !allowBoardB) {
								throw syncError('Forbidden', 'Board B revoked');
							}
						},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [...rows.values()],
							range: {},
							next: 'end'
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const followerPage = new EventTarget();
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			let follower!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', followerPage.addEventListener.bind(followerPage));
				using _rem = stubGlobal('removeEventListener', followerPage.removeEventListener.bind(followerPage));
				follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
			}
			const lwA = leader.items({ board: 'A' }).window();
			const fwB = follower.items({ board: 'B' }).window();
			try {
				await expect.poll(() => lwA.status() === 'live' && fwB.status() === 'live').toBe(true);
				expect(fwB.row('r1')?.title).toBe('secret');
				const termBefore = leader.$client.term();

				followerPage.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				allowBoardB = false;
				server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'B' }));

				followerPage.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
				expect(leader.$client.term()).toBe(termBefore);
				await expect.poll(() => fwB.status()).toBe('revoked');
				expect(fwB.row('r1')).toBeUndefined();
			} finally {
				lwA.dispose();
				fwB.dispose();
				follower.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		}

		// (b) Follower suspended past leader expiry re-registers on resume with 1 active server sub and receives updates.
		{
			const { c, server, publish } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const followerPage = new EventTarget();
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks, staleLeaderTimeoutMs: 120 }
			});
			let follower!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', followerPage.addEventListener.bind(followerPage));
				using _rem = stubGlobal('removeEventListener', followerPage.removeEventListener.bind(followerPage));
				follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks, staleLeaderTimeoutMs: 120 }
				});
			}
			const lwA = leader.items({ board: 'A' }).window();
			const fwB = follower.items({ board: 'B' }).window();
			try {
				await expect.poll(() => lwA.status() === 'live' && fwB.status() === 'live').toBe(true);
				await expect.poll(() => server.stats().router.subscriptions).toBe(2);

				followerPage.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				// Wait for leader to expire the silent suspended follower and drop its server subscription.
				await expect.poll(() => server.stats().router.subscriptions).toBe(1);

				followerPage.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
				await expect.poll(() => server.stats().router.subscriptions).toBe(2);
				await expect.poll(() => fwB.status()).toBe('live');

				await publish({ id: 'r2', score: 2, title: 'after-expiry-resume' }, 'B');
				await expect.poll(() => fwB.row('r2')?.title).toBe('after-expiry-resume');
			} finally {
				lwA.dispose();
				fwB.dispose();
				follower.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		}
	});

	it('cross-tab revocation and eviction restarts delayed hydration with a fresh cache permit (including 0ms immediate resume)', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const busMode of modes) {
			const { c, server, setMeta, setAllow } = makeMetaServer('before-revoke');
			const store = memoryCacheAdapter();
			const bus = createMemoryMultiTabBus();
			const channel = `hydration-evict-${busMode}-${crypto.randomUUID()}`;
			let pauseRead = false;
			const readEntered = gate();
			const readRelease = gate();
			const revokedEvicted = gate();
			const saveResults: boolean[] = [];
			const observedMetas: (JsonValue | undefined)[] = [];
			const cacheA: CacheAdapter = {
				...store,
				async readForOpen(key, identity) {
					const res = await store.readForOpen!(key, identity);
					if (pauseRead) {
						pauseRead = false;
						readEntered.resolve();
						await readRelease.promise;
					}
					return res;
				},
				async saveAtomic(key, record, version, permit) {
					const ok = await store.saveAtomic(key, record, version, permit);
					saveResults.push(ok);
					return ok;
				}
			};
			const cacheB: CacheAdapter = {
				...store,
				async revokeScope(identity) {
					await store.revokeScope!(identity);
					revokedEvicted.resolve();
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
			let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
			let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
			let unsubA: (() => void) | undefined;
			try {
				await expect.poll(() => hSeed.status()).toBe('live');
				await expect.poll(() => countedA.keys().length > 0).toBe(true);
				const key = countedA.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.meta).toBe('before-revoke');
				hSeed.dispose();

				hB = appB.items({ board: 'x1' }).window();
				await expect.poll(() => hB!.status()).toBe('live');

				// Delay Tab A's cache opening after reading the pre-revocation record & permit.
				pauseRead = true;
				hA = appA.items({ board: 'x1' }).window();
				unsubA = hA.subscribeIds(() => {
					observedMetas.push(hA!.meta());
				});
				await readEntered.promise;

				// Revoke scope while Tab B holds the active subscription; resume Tab A immediately (0ms) after storage eviction.
				setAllow(false);
				server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'x1' }));
				await revokedEvicted.promise;
				expect(await store.load(key)).toBeUndefined();

				saveResults.length = 0;
				setMeta('after-revoke');
				setAllow(true);
				readRelease.resolve();

				await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'after-revoke').toBe(true);
				expect(observedMetas).not.toContain('before-revoke');
				await expect.poll(async () => (await store.load(key))?.meta).toBe('after-revoke');
				expect(saveResults.every(Boolean)).toBe(true);

				// Subsequent delta also persists cleanly under the refreshed CachePermit.
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'after-delta' });
				});
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
				const stored = await store.load(key);
				expect(stored?.meta).toBe('after-revoke');
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('after-delta');
				expect(saveResults.length).toBeGreaterThanOrEqual(2);
				expect(saveResults.every(Boolean)).toBe(true);
			} finally {
				readRelease.resolve();
				unsubA?.();
				hSeed.dispose();
				hB?.dispose();
				hA?.dispose();
				appA.$client.dispose();
				appB.$client.dispose();
				server.dispose();
			}
		}
	}, 20_000);

	it('revoking tab disposing inside revoked callback (logout) never exposes revoked cached metadata or stalls permits', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const kind of ['http', 'ws'] as const) {
			for (const busMode of modes) {
				for (const reauthorize of [false, true] as const) {
					const { c, server, setMeta, setAllow } = makeMetaServer('before-logout');
					const store = memoryCacheAdapter();
					const bus = createMemoryMultiTabBus();
					const channel = `logout-evict-${kind}-${busMode}-${String(reauthorize)}-${crypto.randomUUID()}`;
					let pauseRead = false;
					const readEntered = gate();
					const readRelease = gate();
					const revokedEvicted = gate();
					const saveResults: boolean[] = [];
					const observedMetas: (JsonValue | undefined)[] = [];
					const cacheA: CacheAdapter = {
						...store,
						async readForOpen(key, identity) {
							const res = await store.readForOpen!(key, identity);
							if (pauseRead) {
								pauseRead = false;
								readEntered.resolve();
								await readRelease.promise;
							}
							return res;
						},
						async saveAtomic(key, record, version, permit) {
							const ok = await store.saveAtomic(key, record, version, permit);
							saveResults.push(ok);
							return ok;
						}
					};
					const cacheB: CacheAdapter = {
						...store,
						async revokeScope(identity) {
							await store.revokeScope!(identity);
							revokedEvicted.resolve();
						}
					};
					const countedA = countingCache(cacheA);
					const makePort = (tabId: string) =>
						busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
					const makeTransport = () =>
						kind === 'http'
							? httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
							: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });
					const appA = connect(c, {
						tabId: 'tab-a',
						multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
						transport: makeTransport(),
						cache: countedA.cache,
						cacheSaveDebounceMs: 10
					});
					const appB = connect(c, {
						tabId: 'tab-b',
						multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
						transport: makeTransport(),
						cache: cacheB,
						cacheSaveDebounceMs: 10
					});
					const hSeed = appA.items({ board: 'x1' }).window();
					let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
					let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
					let unsubA: (() => void) | undefined;
					let unsubB: (() => void) | undefined;
					try {
						await expect.poll(() => hSeed.status()).toBe('live');
						await expect.poll(() => countedA.keys().length > 0).toBe(true);
						const key = countedA.keys()[0]!;
						await expect.poll(async () => (await store.load(key))?.meta).toBe('before-logout');
						hSeed.dispose();

						hB = appB.items({ board: 'x1' }).window();
						await expect.poll(() => hB!.status()).toBe('live');

						pauseRead = true;
						hA = appA.items({ board: 'x1' }).window();
						unsubA = hA.subscribeIds(() => {
							observedMetas.push(hA!.meta());
						});
						await readEntered.promise;

						// Dispose Tab B directly inside its revoked callback (logout pattern).
						unsubB = hB.subscribeIds(() => {
							if (hB!.status() === 'revoked') {
								hB!.dispose();
								appB.$client.dispose();
							}
						});
						setAllow(false);
						server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'x1' }));
						await revokedEvicted.promise;
						expect(await store.load(key)).toBeUndefined();

						saveResults.length = 0;
						if (reauthorize) {
							setMeta('after-login');
							setAllow(true);
						}
						readRelease.resolve();

						if (!reauthorize) {
							await expect.poll(() => hA!.status()).toBe('revoked');
							expect(hA.meta()).toBeUndefined();
							expect(observedMetas).not.toContain('before-logout');
						} else {
							await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'after-login').toBe(true);
							expect(observedMetas).not.toContain('before-logout');
							await expect.poll(async () => (await store.load(key))?.meta).toBe('after-login');
							await server.commit(
								'items',
								{ tenantId: principal.tenantId, params: { board: 'x1' } },
								(emit) => {
									emit.upsert({ id: '1', score: 1, title: 'v1' });
								}
							);
							await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
							const stored = await store.load(key);
							expect(stored?.meta).toBe('after-login');
							expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
							expect(saveResults.length).toBeGreaterThanOrEqual(2);
							expect(saveResults.every(Boolean)).toBe(true);
						}
					} finally {
						readRelease.resolve();
						unsubA?.();
						unsubB?.();
						hSeed.dispose();
						hB?.dispose();
						hA?.dispose();
						appA.$client.dispose();
						appB.$client.dispose();
						server.dispose();
					}
				}
			}
		}
	}, 25_000);

	it('busy tab blocked on Atomics.wait across two real worker_threads never exposes revoked cached rows', async () => {
		if (typeof BroadcastChannel !== 'function') {
			return;
		}
		const coreUrl = url.pathToFileURL(path.resolve('src/client/core.ts')).href;
		const contractUrl = url.pathToFileURL(path.resolve('src/contract/index.ts')).href;

		for (const reauthorize of [false, true] as const) {
			const { server, setMeta, setAllow } = makeMetaServer('old');
			const store = memoryCacheAdapter();
			const bus = createMemoryMultiTabBus();
			const channel = `worker-evict-${String(reauthorize)}-${crypto.randomUUID()}`;
			const sab = new Int32Array(new SharedArrayBuffer(16));
			const evictedGate = gate();
			const trackedKeys = new Set<string>();

			// Real local HTTP server forwarding to server.fetch() so two OS worker threads use real httpSseTransport.
			const httpServer = http.createServer(async (req, res) => {
				try {
					const chunks: Buffer[] = [];
					for await (const chunk of req) {
						chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
					}
					const target = new URL(req.url ?? '/', 'http://127.0.0.1');
					const init: RequestInit = {
						method: req.method,
						headers: req.headers as Record<string, string>,
						body:
							req.method !== 'GET' && req.method !== 'HEAD' && chunks.length
								? Buffer.concat(chunks)
								: undefined
					};
					const response = await server.fetch(new Request(target, init));
					res.statusCode = response.status;
					response.headers.forEach((value, key) => res.setHeader(key, value));
					if (!response.body) {
						res.end();
						return;
					}
					const reader = response.body.getReader();
					req.on('close', () => {
						reader.cancel().catch(() => {});
					});
					while (true) {
						const { done, value } = await reader.read();
						if (done) {
							break;
						}
						if (!res.writableEnded) {
							res.write(value);
						}
					}
					if (!res.writableEnded) {
						res.end();
					}
				} catch {
					if (!res.writableEnded) {
						res.statusCode = 500;
						res.end();
					}
				}
			});

			await new Promise<void>((resolve) => httpServer.listen(0, '127.0.0.1', resolve));
			const addr = httpServer.address();
			const port = typeof addr === 'object' && addr ? addr.port : 0;
			const httpBase = `http://127.0.0.1:${String(port)}/sync`;

			const attachRpc = (worker: Worker) => {
				const lockReleases = new Map<number, () => void>();
				worker.on('message', (raw: unknown) => {
					if (!isJsonObject(raw) || raw.kind !== 'rpc' || typeof raw.op !== 'string') {
						return;
					}
					const id = Number(raw.id);
					const op = raw.op;
					const args = Array.isArray(raw.args) ? raw.args : [];
					if (op === 'lockAcquire') {
						const name = String(args[0]);
						const opts = isJsonObject(args[1]) ? args[1] : {};
						void bus.locks
							.request(
								name,
								{
									ifAvailable: opts.ifAvailable === true,
									steal: opts.steal === true
								},
								async (acquired) => {
									if (!acquired) {
										worker.postMessage({ kind: 'rpc_res', id, value: false });
										return;
									}
									await new Promise<void>((release) => {
										lockReleases.set(id, release);
										worker.postMessage({ kind: 'rpc_res', id, value: true });
									});
								}
							)
							.catch(() => {});
						return;
					}
					if (op === 'lockRelease') {
						const lockId = Number(args[0]);
						lockReleases.get(lockId)?.();
						lockReleases.delete(lockId);
						return;
					}
					const run = async (): Promise<unknown> => {
						switch (op) {
							case 'load':
								return store.load(String(args[0]));
							case 'readForOpen': {
								const key = String(args[0]);
								trackedKeys.add(key);
								return store.readForOpen!(
									key,
									args[1] as Parameters<NonNullable<CacheAdapter['readForOpen']>>[1]
								);
							}
							case 'saveAtomic': {
								const key = String(args[0]);
								trackedKeys.add(key);
								return store.saveAtomic(
									key,
									args[1] as CachedWindowRecord,
									String(args[2]),
									args[3] as Parameters<CacheAdapter['saveAtomic']>[3]
								);
							}
							case 'touchSavedAt':
								return store.touchSavedAt!(
									String(args[0]),
									args[1] as Parameters<NonNullable<CacheAdapter['touchSavedAt']>>[1],
									args[2] as Parameters<NonNullable<CacheAdapter['touchSavedAt']>>[2]
								);
							case 'delete':
								return store.delete(String(args[0]));
							case 'clearAll':
								return store.clearAll();
							case 'revokeScope': {
								await store.revokeScope!(
									args[0] as Parameters<NonNullable<CacheAdapter['revokeScope']>>[0]
								);
								evictedGate.resolve();
								return undefined;
							}
							default:
								return undefined;
						}
					};
					run().then(
						(value) => worker.postMessage({ kind: 'rpc_res', id, value }),
						(cause) => worker.postMessage({ kind: 'rpc_res', id, error: String(cause) })
					);
				});
			};

			const workerCode = `
					const { parentPort, workerData } = require('node:worker_threads');
					(async () => {
						const [{ connect, createBroadcastChannelPort, httpSseTransport }, { collection, contract, defineCodec }] =
							await Promise.all([import(workerData.coreUrl), import(workerData.contractUrl)]);
						const sab = new Int32Array(workerData.sab);
						let nextRpc = 1;
						const pending = new Map();
						parentPort.on('message', (msg) => {
							if (msg && msg.kind === 'rpc_res') {
								const entry = pending.get(msg.id);
								if (entry) {
									pending.delete(msg.id);
									if (msg.error !== undefined) entry.reject(new Error(msg.error));
									else entry.resolve(msg.value);
								}
							}
						});
						const rpc = (op, ...args) => new Promise((resolve, reject) => {
							const id = nextRpc++;
							pending.set(id, { resolve, reject });
							parentPort.postMessage({ kind: 'rpc', id, op, args });
						});
						const locks = {
							async request(name, options, callback) {
								const id = nextRpc++;
								const acquired = await new Promise((resolve, reject) => {
									pending.set(id, { resolve, reject });
									parentPort.postMessage({
										kind: 'rpc',
										id,
										op: 'lockAcquire',
										args: [name, { ifAvailable: Boolean(options?.ifAvailable), steal: Boolean(options?.steal) }]
									});
								});
								try {
									await callback(acquired);
								} finally {
									if (acquired) {
										parentPort.postMessage({ kind: 'rpc', id: 0, op: 'lockRelease', args: [id] });
									}
								}
							}
						};
						const jsonCodec = (fn) => defineCodec({ decode: fn, encode: (v) => v });
						const itemCodec = jsonCodec((v) => v);
						const metaCodec = jsonCodec((v) => v);
						const c = contract({
							items: collection('items', {
								params: jsonCodec((v) => v),
								item: itemCodec,
								key: (r) => r.id,
								sort: (r) => [r.score, r.id],
								meta: metaCodec
							})
						});
						let blockedOnce = false;
						const cache = {
							load: (key) => rpc('load', key),
							readForOpen: async (key, identity) => {
								const res = await rpc('readForOpen', key, identity);
								if (workerData.role === 'A' && !blockedOnce && res && res.record) {
									blockedOnce = true;
									Atomics.store(sab, 0, 1);
									Atomics.notify(sab, 0);
									// Keep Worker A's thread synchronously busy while Worker B revokes, evicts, posts BroadcastChannel, and releases evictLock.
									Atomics.wait(sab, 1, 0, 8000);
								}
								return res;
							},
							saveAtomic: (key, rec, ver, permit) => rpc('saveAtomic', key, rec, ver, permit),
							touchSavedAt: (key, target, permit) => rpc('touchSavedAt', key, target, permit),
							delete: (key) => rpc('delete', key),
							clearAll: () => rpc('clearAll'),
							revokeScope: (identity) => rpc('revokeScope', identity)
						};
						const app = connect(c, {
							tabId: workerData.tabId,
							multiTab: {
								channelName: workerData.channel,
								port: createBroadcastChannelPort(workerData.channel),
								locks
							},
							transport: httpSseTransport(workerData.httpBase),
							cache,
							cacheSaveDebounceMs: 10
						});
						const h = app.items({ board: 'x1' }).window();
						const observedMetas = [];
						const unsub = h.subscribeIds(() => {
							observedMetas.push(h.meta());
							if (workerData.role === 'B' && h.status() === 'revoked') {
								h.dispose();
								app.$client.dispose();
							}
						});
						if (workerData.role === 'B') {
							const deadline = Date.now() + 8000;
							while (Date.now() < deadline && !(h.status() === 'live' && h.meta() === 'old')) {
								await new Promise((r) => setTimeout(r, 15));
							}
							parentPort.postMessage({ kind: 'seeded' });
							await new Promise((resolve) => {
								parentPort.on('message', (m) => { if (m && m.kind === 'stop') resolve(); });
							});
						} else {
							const deadline = Date.now() + 8000;
							const done = () => workerData.reauthorize
								? h.status() === 'live' && h.meta() === 'new'
								: h.status() === 'revoked';
							while (Date.now() < deadline && !done()) {
								await new Promise((r) => setTimeout(r, 15));
							}
							parentPort.postMessage({
								kind: 'result',
								status: h.status(),
								meta: h.meta(),
								observedMetas
							});
						}
						unsub();
						h.dispose();
						app.$client.dispose();
					})().catch((cause) => parentPort.postMessage({ kind: 'fatal', error: String(cause) }));
				`;

			const workerB = new Worker(workerCode, {
				eval: true,
				workerData: {
					role: 'B',
					tabId: 'worker-b',
					channel,
					httpBase,
					coreUrl,
					contractUrl,
					sab: sab.buffer,
					reauthorize
				}
			});
			attachRpc(workerB);
			let workerA: Worker | undefined;
			try {
				const seeded = new Promise<void>((resolve, reject) => {
					workerB.on('message', (m: unknown) => {
						if (isJsonObject(m) && m.kind === 'seeded') {
							resolve();
						} else if (isJsonObject(m) && m.kind === 'fatal') {
							reject(new Error(typeof m.error === 'string' ? m.error : 'workerB fatal'));
						}
					});
					workerB.on('error', reject);
				});
				await seeded;
				await expect
					.poll(async () => {
						const k = [...trackedKeys][0];
						return k ? (await store.load(k))?.meta : undefined;
					})
					.toBe('old');
				const key = [...trackedKeys][0]!;

				workerA = new Worker(workerCode, {
					eval: true,
					workerData: {
						role: 'A',
						tabId: 'worker-a',
						channel,
						httpBase,
						coreUrl,
						contractUrl,
						sab: sab.buffer,
						reauthorize
					}
				});
				attachRpc(workerA);
				let resolveResult!: (value: {
					readonly status: string;
					readonly meta: unknown;
					readonly observedMetas: readonly unknown[];
				}) => void;
				let rejectResult!: (reason: Error) => void;
				const resultPromise = new Promise<{
					readonly status: string;
					readonly meta: unknown;
					readonly observedMetas: readonly unknown[];
				}>((resolve, reject) => {
					resolveResult = resolve;
					rejectResult = reject;
				});
				workerA.on('message', (m: unknown) => {
					if (isJsonObject(m) && m.kind === 'result' && typeof m.status === 'string') {
						resolveResult({
							status: m.status,
							meta: m.meta,
							observedMetas: Array.isArray(m.observedMetas) ? m.observedMetas : []
						});
					} else if (isJsonObject(m) && m.kind === 'fatal') {
						rejectResult(new Error(typeof m.error === 'string' ? m.error : 'worker fatal'));
					}
				});

				// Wait until Worker A has read 'old' and blocked its thread on Atomics.wait.
				await expect.poll(() => Atomics.load(sab, 0)).toBe(1);

				// Revoke scope while Worker A's thread is blocked; wait until Worker B evicts storage and releases evictLock.
				const scopeKey = makeScopeKey('items', { board: 'x1' });
				setAllow(false);
				server.revokeScope(principal.principalId, scopeKey);
				await evictedGate.promise;
				await bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});
				expect(await store.load(key)).toBeUndefined();

				if (reauthorize) {
					setMeta('new');
					setAllow(true);
				}
				// Wake Worker A after eviction and lock release so it resumes on microtasks before queued BroadcastChannel delivery.
				Atomics.store(sab, 1, 1);
				Atomics.notify(sab, 1);

				const result = await resultPromise;
				expect(result.observedMetas).not.toContain('old');
				if (!reauthorize) {
					expect(result.status).toBe('revoked');
					expect(result.meta).toBeUndefined();
				} else {
					expect(result.status).toBe('live');
					expect(result.meta).toBe('new');
				}
			} finally {
				Atomics.store(sab, 1, 1);
				Atomics.notify(sab, 1);
				workerB.postMessage({ kind: 'stop' });
				await Promise.allSettled([workerA?.terminate(), workerB.terminate()]);
				httpServer.closeAllConnections();
				await new Promise<void>((resolve) => httpServer.close(() => resolve()));
				server.dispose();
			}
		}
	}, 30_000);

	it('late-opening tab after cache_evict announcement waits for active eviction lock before reading record or permit', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const lateClient of [false, true] as const) {
			for (const reauthorize of [false, true] as const) {
				for (const kind of ['http', 'ws'] as const) {
					for (const busMode of modes) {
						const { c, server, setMeta, setAllow } = makeMetaServer('old');
						const store = memoryCacheAdapter();
						const bus = createMemoryMultiTabBus();
						const channel = `late-open-evict-${String(lateClient)}-${String(reauthorize)}-${kind}-${busMode}-${crypto.randomUUID()}`;
						const unrelatedEntered = gate();
						const unrelatedRelease = gate();
						let pauseUnrelated = false;
						const saveResults: boolean[] = [];
						const makePort = (tabId: string) =>
							busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
						const makeTransport = () =>
							kind === 'http'
								? httpSseTransport(base, {
										fetch: (i, init) => server.fetch(new Request(i, init))
									})
								: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });

						const cacheB: CacheAdapter = {
							...store,
							readForOpen: async (k, id) => {
								const res = await store.readForOpen!(k, id);
								if (pauseUnrelated && id.scopeKey.includes('"other"')) {
									pauseUnrelated = false;
									unrelatedEntered.resolve();
									await unrelatedRelease.promise;
								}
								return res;
							}
						};
						const countedB = countingCache(cacheB);
						const cacheA: CacheAdapter = {
							...store,
							async saveAtomic(k, record, version, permit) {
								const ok = await store.saveAtomic(k, record, version, permit);
								saveResults.push(ok);
								return ok;
							}
						};
						const appB = connect(c, {
							tabId: 'tab-b',
							multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
							transport: makeTransport(),
							cache: countedB.cache,
							cacheSaveDebounceMs: 10
						});
						let appA: ReturnType<typeof connect<typeof c.feeds>> | undefined = lateClient
							? undefined
							: connect(c, {
									tabId: 'tab-a',
									multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
									transport: makeTransport(),
									cache: cacheA,
									cacheSaveDebounceMs: 10
								});
						const hB = appB.items({ board: 'x1' }).window();
						let hOther: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
						let hA: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
						try {
							await expect.poll(() => hB.status() === 'live').toBe(true);
							await expect.poll(() => countedB.keys().length > 0).toBe(true);
							const key = countedB.keys()[0]!;
							await expect.poll(async () => (await store.load(key))?.meta).toBe('old');

							// Hold Tab B's CacheWorkQueue open with an unrelated cache read so B's eviction acquires evictLock and waits.
							pauseUnrelated = true;
							hOther = appB.items({ board: 'other' }).window();
							await unrelatedEntered.promise;

							// Synchronous logout disposal on revocation.
							const revokedB = gate();
							const unsubB = hB.subscribeIds(() => {
								if (hB.status() === 'revoked') {
									revokedB.resolve();
									hB.dispose();
									appB.$client.dispose();
								}
							});
							const scopeKey = makeScopeKey('items', { board: 'x1' });
							setAllow(false);
							server.revokeScope(principal.principalId, scopeKey);
							await revokedB.promise;
							unsubB();

							// Confirm B holds evictLock and storage still contains the pre-eviction record.
							let evictLockFree = true;
							await bus.locks.request(
								`sync-resource:evict:${scopeKey}`,
								{ ifAvailable: true },
								async (acquired) => {
									evictLockFree = acquired;
								}
							);
							expect(evictLockFree).toBe(false);
							expect((await store.load(key))?.meta).toBe('old');

							if (reauthorize) {
								setMeta('new');
								setAllow(true);
							}
							saveResults.length = 0;

							// Late opener A arrives AFTER cache_evict was broadcast while evictLock is still held.
							if (!appA) {
								appA = connect(c, {
									tabId: 'tab-a',
									multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
									transport: makeTransport(),
									cache: cacheA,
									cacheSaveDebounceMs: 10
								});
							}
							hA = appA.items({ board: 'x1' }).window();
							const observedMetas: unknown[] = [hA.meta()];
							const unsubA = hA.subscribeIds(() => {
								observedMetas.push(hA!.meta());
							});
							await new Promise((r) => setTimeout(r, 15));
							expect(observedMetas).not.toContain('old');

							// Release unrelated read so B completes eviction and releases evictLock.
							unrelatedRelease.resolve();
							if (!reauthorize) {
								await expect.poll(() => hA!.status()).toBe('revoked');
								expect(hA.meta()).toBeUndefined();
								expect(await store.load(key)).toBeUndefined();
							} else {
								await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
								await hA.refresh();
								await server.commit(
									'items',
									{ tenantId: principal.tenantId, params: { board: 'x1' } },
									(emit) => {
										emit.upsert({ id: '1', score: 1, title: 'v1' });
									}
								);
								await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
								const stored = await store.load(key);
								expect(stored?.meta).toBe('new');
								expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
								expect(saveResults.length).toBeGreaterThanOrEqual(2);
								expect(saveResults.every(Boolean)).toBe(true);
							}
							expect(observedMetas).not.toContain('old');
							unsubA();
						} finally {
							unrelatedRelease.resolve();
							hA?.dispose();
							hOther?.dispose();
							hB.dispose();
							appA?.$client.dispose();
							appB.$client.dispose();
							server.dispose();
						}
					}
				}
			}
		}
	}, 45_000);
});

describe('Delayed hydration and BFCache restoration', () => {
	it('guards delayed readForOpen hydration against local in-flight and cross-tab newer snapshots', async () => {
		for (const mode of ['local-in-flight', 'cross-tab'] as const) {
			const { c, server, setMeta } = makeMetaServer(null);
			const store = memoryCacheAdapter();
			const bus = createMemoryMultiTabBus();
			let pauseRead = false;
			let pauseSave = false;
			const readEntered = gate();
			const readRelease = gate();
			const saveEntered = gate();
			const saveRelease = gate();
			const gatedCache: CacheAdapter = {
				...store,
				async readForOpen(key, identity) {
					const res = store.readForOpen
						? await store.readForOpen(key, identity)
						: { record: await store.load(key), permit: { scopeToken: 't' } };
					if (pauseRead) {
						pauseRead = false;
						readEntered.resolve();
						await readRelease.promise;
					}
					return res;
				},
				async saveAtomic(key, record, version, permit) {
					if (pauseSave) {
						pauseSave = false;
						saveEntered.resolve();
						await saveRelease.promise;
					}
					return store.saveAtomic(key, record, version, permit);
				}
			};
			const counted = countingCache(gatedCache);
			const appA = connect(c, {
				tabId: 'tab-a',
				multiTab:
					mode === 'cross-tab'
						? {
								channelName: `delayed-hydration-${mode}`,
								port: bus.createTabPort('tab-a'),
								locks: bus.locks
							}
						: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 10
			});
			const appB =
				mode === 'cross-tab'
					? connect(c, {
							tabId: 'tab-b',
							multiTab: {
								channelName: `delayed-hydration-${mode}`,
								port: bus.createTabPort('tab-b'),
								locks: bus.locks
							},
							transport: httpSseTransport(base, {
								fetch: (i, init) => server.fetch(new Request(i, init))
							}),
							cache: store,
							cacheSaveDebounceMs: 10
						})
					: undefined;
			const h1 = appA.items({ board: 'x1' }).window();
			let h2: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
			let h3: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
			try {
				await expect.poll(() => h1.status()).toBe('live');
				await expect.poll(() => counted.keys().length > 0).toBe(true);
				const key = counted.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.meta).toBeNull();
				h1.dispose();

				pauseRead = true;
				h2 = appA.items({ board: 'x1' }).window();
				await readEntered.promise;

				setMeta(undefined);
				if (mode === 'local-in-flight') {
					h3 = appA.items({ board: 'x1' }).window();
					await expect.poll(() => h3!.status()).toBe('live');
					pauseSave = true;
					await h3.refresh();
					await saveEntered.promise;
				} else {
					h3 = appB!.items({ board: 'x1' }).window();
					await expect.poll(() => h3!.status()).toBe('live');
					await h3.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
					h3.dispose();
				}

				readRelease.resolve();
				await expect.poll(() => h2!.status()).toBe('live');
				expect(h2.meta()).toBeUndefined();

				saveRelease.resolve();
				if (mode === 'local-in-flight') {
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
					h3.dispose();
				}

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
				expect(h2.meta()).toBeUndefined();
				expect((await store.load(key))?.meta).toBeUndefined();
			} finally {
				readRelease.resolve();
				saveRelease.resolve();
				h1.dispose();
				h2?.dispose();
				h3?.dispose();
				appA.$client.dispose();
				appB?.$client.dispose();
				server.dispose();
			}
		}
	}, 15_000);

	it('coordinates cross-tab delayed hydration freshness across memory bus and BroadcastChannel', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const busMode of modes) {
			for (const closeB of [false, true] as const) {
				const { c, server, setMeta } = makeMetaServer('old');
				const store = memoryCacheAdapter();
				const bus = createMemoryMultiTabBus();
				const channel = `cross-tab-hydration-${busMode}-${String(closeB)}-${crypto.randomUUID()}`;
				let pauseRead = false;
				const readEntered = gate();
				const readRelease = gate();
				const cacheA: CacheAdapter = {
					...store,
					async readForOpen(key, identity) {
						const res = await store.readForOpen!(key, identity);
						if (pauseRead) {
							pauseRead = false;
							readEntered.resolve();
							await readRelease.promise;
						}
						return res;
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
					cache: store,
					cacheSaveDebounceMs: 10
				});
				const hSeed = appA.items({ board: 'x1' }).window();
				let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
				let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
				try {
					await expect.poll(() => hSeed.status()).toBe('live');
					await expect.poll(() => countedA.keys().length > 0).toBe(true);
					const key = countedA.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBe('old');
					hSeed.dispose();

					pauseRead = true;
					hA = appA.items({ board: 'x1' }).window();
					await readEntered.promise;

					setMeta('new');
					hB = appB.items({ board: 'x1' }).window();
					await expect.poll(() => hB!.status()).toBe('live');
					await hB.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBe('new');
					if (closeB) {
						hB.dispose();
						appB.$client.dispose();
					}

					readRelease.resolve();
					await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
					expect(hA.meta()).toBe('new');
					expect((await store.load(key))?.meta).toBe('new');
				} finally {
					readRelease.resolve();
					hSeed.dispose();
					hA?.dispose();
					hB?.dispose();
					appA.$client.dispose();
					appB.$client.dispose();
					server.dispose();
				}
			}
		}
	}, 20_000);

	it('BFCache pagehide/pageshow during delayed hydration re-reads fresh metadata even when Tab B closes', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const withReadForOpen of [true, false] as const) {
			for (const busMode of modes) {
				for (const closeB of [false, true] as const) {
					const { c, server, setMeta } = makeMetaServer('old');
					const store = memoryCacheAdapter();
					const bus = createMemoryMultiTabBus();
					const channel = `bfcache-hydration-${String(withReadForOpen)}-${busMode}-${String(closeB)}-${crypto.randomUUID()}`;
					let pauseRead = false;
					const readEntered = gate();
					const readRelease = gate();
					const cacheA: CacheAdapter = {
						load: async (key) => {
							const rec = await store.load(key);
							if (!withReadForOpen && pauseRead) {
								pauseRead = false;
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
										if (pauseRead) {
											pauseRead = false;
											readEntered.resolve();
											await readRelease.promise;
										}
										return res;
									}
								}
							: {})
					};
					const countedA = countingCache(cacheA);
					const makePort = (tabId: string) =>
						busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
					const targetA = new EventTarget();
					let appA!: ReturnType<typeof connect<typeof c.feeds>>;
					{
						using _add = stubGlobal('addEventListener', targetA.addEventListener.bind(targetA));
						using _rem = stubGlobal('removeEventListener', targetA.removeEventListener.bind(targetA));
						appA = connect(c, {
							tabId: 'tab-a',
							multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
							transport: httpSseTransport(base, {
								fetch: (i, init) => server.fetch(new Request(i, init))
							}),
							cache: countedA.cache,
							cacheSaveDebounceMs: 10
						});
					}
					const appB = connect(c, {
						tabId: 'tab-b',
						multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
						transport: httpSseTransport(base, {
							fetch: (i, init) => server.fetch(new Request(i, init))
						}),
						cache: store,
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

						// 1) Tab A begins opening and pauses after reading 'old'.
						pauseRead = true;
						hA = appA.items({ board: 'x1' }).window();
						await readEntered.promise;

						// 2) Suspend Tab A via persisted pagehide (BFCache).
						targetA.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
						await expect.poll(() => appA.$client.isConnected()).toBe(false);

						// 3) While Tab A is suspended, Tab B refreshes old -> new (and optionally closes).
						setMeta('new');
						await hB.refresh();
						await expect.poll(async () => (await store.load(key))?.meta).toBe('new');
						if (closeB) {
							hB.dispose();
							appB.$client.dispose();
						}

						// 4) Resume Tab A via persisted pageshow and release its pre-suspend read.
						targetA.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
						readRelease.resolve();

						await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'x1' } },
							(emit) => {
								emit.upsert({ id: '1', score: 1, title: 'v1' });
							}
						);
						await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
						expect(hA.meta()).toBe('new');
						expect((await store.load(key))?.meta).toBe('new');
					} finally {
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
		}
	}, 30_000);

	it('BFCache restoration revalidates already-mounted hydrated and server-loaded windows and renews cache permits', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const initialSource of ['hydrated', 'server'] as const) {
			for (const kind of ['http', 'ws'] as const) {
				for (const busMode of modes) {
					const { c, server, setMeta, setAllow } = makeMetaServer('old');
					const store = memoryCacheAdapter();
					const bus = createMemoryMultiTabBus();
					const channel = `bfcache-renewal-${initialSource}-${kind}-${busMode}-${crypto.randomUUID()}`;
					const targetA = new EventTarget();
					const saveResults: boolean[] = [];
					const cacheA: CacheAdapter = {
						...store,
						async saveAtomic(key, record, version, permit) {
							const ok = await store.saveAtomic(key, record, version, permit);
							saveResults.push(ok);
							return ok;
						}
					};
					const countedA = countingCache(cacheA);
					const makePort = (tabId: string) =>
						busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
					const makeTransport = () =>
						kind === 'http'
							? httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
							: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });

					const countedB = countingCache(store);
					const appB = connect(c, {
						tabId: 'tab-b',
						multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
						transport: makeTransport(),
						cache: countedB.cache,
						cacheSaveDebounceMs: 10
					});
					let appA!: ReturnType<typeof connect<typeof c.feeds>>;
					{
						using _add = stubGlobal('addEventListener', targetA.addEventListener.bind(targetA));
						using _rem = stubGlobal('removeEventListener', targetA.removeEventListener.bind(targetA));
						appA = connect(c, {
							tabId: 'tab-a',
							multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
							transport: makeTransport(),
							cache: countedA.cache,
							cacheSaveDebounceMs: 10
						});
					}
					let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
					let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
					try {
						if (initialSource === 'hydrated') {
							// Seed cache first so Tab A hydrates from cache on initial open.
							const seeder = connect(c, {
								tabId: 'seeder',
								multiTab: false,
								transport: makeTransport(),
								cache: countedB.cache,
								cacheSaveDebounceMs: 10
							});
							const hs = seeder.items({ board: 'x1' }).window();
							await expect.poll(() => hs.status()).toBe('live');
							await expect.poll(() => countedB.keys().length > 0).toBe(true);
							hs.dispose();
							seeder.$client.dispose();
						}

						hA = appA.items({ board: 'x1' }).window();
						hB = appB.items({ board: 'x1' }).window();
						await expect.poll(() => hA!.status() === 'live' && hB!.status() === 'live').toBe(true);
						await expect.poll(() => countedA.keys().length + countedB.keys().length > 0).toBe(true);
						const key = (countedA.keys()[0] ?? countedB.keys()[0])!;
						await expect.poll(async () => (await store.load(key))?.meta).toBe('old');

						// 1) Suspend already-mounted Tab A via persisted pagehide (BFCache).
						targetA.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
						await expect.poll(() => appA.$client.isConnected()).toBe(false);

						// 2) While Tab A is suspended, Tab B revokes scope and evicts storage (invalidating Tab A's permit).
						setAllow(false);
						server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'x1' }));
						await expect.poll(async () => await store.load(key)).toBeUndefined();

						// 3) Reauthorize with new metadata and close Tab B.
						setMeta('new');
						setAllow(true);
						hB.dispose();
						appB.$client.dispose();
						saveResults.length = 0;

						// 4) Restore Tab A via persisted pageshow -> revalidates window and renews permit.
						targetA.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
						await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
						await expect.poll(async () => (await store.load(key))?.meta).toBe('new');

						// 5) Explicit refresh and authoritative delta both persist with renewed permit.
						await hA.refresh();
						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'x1' } },
							(emit) => {
								emit.upsert({ id: '1', score: 1, title: 'v1' });
							}
						);
						await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
						const stored = await store.load(key);
						expect(stored?.meta).toBe('new');
						expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
						expect(saveResults.length).toBeGreaterThanOrEqual(2);
						expect(saveResults.every(Boolean)).toBe(true);
					} finally {
						hA?.dispose();
						hB?.dispose();
						appA.$client.dispose();
						appB.$client.dispose();
						server.dispose();
					}
				}
			}
		}
	}, 35_000);

	it('BFCache restoration during unfinished cross-tab eviction waits for eviction before renewing permit and persisting', async () => {
		const modes: ('memory' | 'broadcast')[] =
			typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
		for (const initialSource of ['hydrated', 'server'] as const) {
			for (const closeB of [false, true] as const) {
				for (const kind of ['http', 'ws'] as const) {
					for (const busMode of modes) {
						const { c, server, setMeta, setAllow } = makeMetaServer('old');
						const store = memoryCacheAdapter();
						const bus = createMemoryMultiTabBus();
						const channel = `bfcache-evict-${initialSource}-${String(closeB)}-${kind}-${busMode}-${crypto.randomUUID()}`;
						const targetA = new EventTarget();
						const unrelatedEntered = gate();
						const unrelatedRelease = gate();
						let pauseUnrelated = false;
						const saveResults: boolean[] = [];
						const makePort = (tabId: string) =>
							busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
						const makeTransport = () =>
							kind === 'http'
								? httpSseTransport(base, {
										fetch: (i, init) => server.fetch(new Request(i, init))
									})
								: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });

						const cacheB: CacheAdapter = {
							...store,
							readForOpen: async (k, id) => {
								const res = await store.readForOpen!(k, id);
								if (pauseUnrelated && id.scopeKey.includes('"other"')) {
									pauseUnrelated = false;
									unrelatedEntered.resolve();
									await unrelatedRelease.promise;
								}
								return res;
							}
						};
						const countedB = countingCache(cacheB);
						const cacheA: CacheAdapter = {
							...store,
							async saveAtomic(k, record, version, permit) {
								const ok = await store.saveAtomic(k, record, version, permit);
								saveResults.push(ok);
								return ok;
							}
						};
						const countedA = countingCache(cacheA);
						const appB = connect(c, {
							tabId: 'tab-b',
							multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
							transport: makeTransport(),
							cache: countedB.cache,
							cacheSaveDebounceMs: 10
						});
						let appA!: ReturnType<typeof connect<typeof c.feeds>>;
						{
							using _add = stubGlobal('addEventListener', targetA.addEventListener.bind(targetA));
							using _rem = stubGlobal('removeEventListener', targetA.removeEventListener.bind(targetA));
							appA = connect(c, {
								tabId: 'tab-a',
								multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
								transport: makeTransport(),
								cache: countedA.cache,
								cacheSaveDebounceMs: 10
							});
						}
						let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
						let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
						let hOther: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
						try {
							if (initialSource === 'hydrated') {
								const seeder = connect(c, {
									tabId: 'seeder',
									multiTab: false,
									transport: makeTransport(),
									cache: countedB.cache,
									cacheSaveDebounceMs: 10
								});
								const hs = seeder.items({ board: 'x1' }).window();
								await expect.poll(() => hs.status()).toBe('live');
								await expect.poll(() => countedB.keys().length > 0).toBe(true);
								hs.dispose();
								seeder.$client.dispose();
							}

							hA = appA.items({ board: 'x1' }).window();
							hB = appB.items({ board: 'x1' }).window();
							await expect.poll(() => hA!.status() === 'live' && hB!.status() === 'live').toBe(true);
							await expect.poll(() => countedA.keys().length + countedB.keys().length > 0).toBe(true);
							const key = (countedA.keys()[0] ?? countedB.keys()[0])!;
							await expect.poll(async () => (await store.load(key))?.meta).toBe('old');

							// 1) Suspend mounted Tab A via persisted pagehide.
							targetA.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
							await expect.poll(() => appA.$client.isConnected()).toBe(false);

							// 2) Hold B's eviction on evictLock behind an unrelated read.
							pauseUnrelated = true;
							hOther = appB.items({ board: 'other' }).window();
							await unrelatedEntered.promise;

							const scopeKey = makeScopeKey('items', { board: 'x1' });
							setAllow(false);
							server.revokeScope(principal.principalId, scopeKey);
							await expect.poll(() => hB!.status()).toBe('revoked');

							let evictLockFree = true;
							await bus.locks.request(
								`sync-resource:evict:${scopeKey}`,
								{ ifAvailable: true },
								async (acquired) => {
									evictLockFree = acquired;
								}
							);
							expect(evictLockFree).toBe(false);
							expect((await store.load(key))?.meta).toBe('old');

							if (closeB) {
								hB.dispose();
								appB.$client.dispose();
							}
							setMeta('new');
							setAllow(true);
							saveResults.length = 0;

							// 3) Resume Tab A BEFORE B's eviction finishes.
							targetA.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
							await expect.poll(() => hA!.status()).toBe('repairing');

							// 4) Release B's unrelated read so eviction completes, then refresh & commit delta on A.
							unrelatedRelease.resolve();
							await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
							await expect.poll(async () => (await store.load(key))?.meta).toBe('new');

							await hA.refresh();
							await server.commit(
								'items',
								{ tenantId: principal.tenantId, params: { board: 'x1' } },
								(emit) => {
									emit.upsert({ id: '1', score: 1, title: 'v1' });
								}
							);
							await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
							const stored = await store.load(key);
							expect(stored?.meta).toBe('new');
							expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
							expect(saveResults.length).toBeGreaterThanOrEqual(2);
							expect(saveResults.every(Boolean)).toBe(true);
						} finally {
							unrelatedRelease.resolve();
							hA?.dispose();
							hOther?.dispose();
							hB?.dispose();
							appA.$client.dispose();
							appB.$client.dispose();
							server.dispose();
						}
					}
				}
			}
		}
	}, 45_000);

	it('reauthorized non-hydrating openers and BFCache-resumed tabs preserve cache accessGen after another tab repopulates storage', async () => {
		// Minimal load-only CacheAdapter enforcing monotonic accessGen without readForOpen.
		const createLoadOnlyCache = (): CacheAdapter => {
			const records = new Map<string, CachedWindowRecord>();
			return {
				async load(k) {
					return structuredClone(records.get(k));
				},
				async saveAtomic(k, rec, expected) {
					if (rec.contractVersion !== expected) {
						return false;
					}
					const existing = records.get(k);
					const gen = rec.accessGen ?? 0;
					const prev = existing?.accessGen ?? 0;
					if (gen < prev) {
						return false;
					}
					if (
						existing &&
						gen === prev &&
						existing.epoch === rec.epoch &&
						rec.checkpoint < existing.checkpoint
					) {
						return false;
					}
					records.set(k, structuredClone(rec));
					return true;
				},
				async delete(k) {
					records.delete(k);
				},
				async clearAll() {
					records.clear();
				}
			};
		};

		// Sequence A: Revoke + evict -> reauth -> B populates at accessGen 1 -> B refreshes & disposes in-flight ->
		// A opens with unmodified memory cache (or load-only adapter) -> A refreshes & receives 2 deltas -> reopen sees 'from-A' at checkpoint 2.
		for (const adapterKind of ['memory', 'load-only'] as const) {
			const { c, server, setMeta, setAllow } = makeMetaServer('initial');
			const store = adapterKind === 'memory' ? memoryCacheAdapter() : createLoadOnlyCache();
			const bus = createMemoryMultiTabBus();
			const channel = `reauth-access-gen-open-${adapterKind}-${crypto.randomUUID()}`;
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

			// 1) Seed, revoke, and complete eviction (creating accessGen 1 tombstone).
			const countedSeed = countingCache(store);
			const seeder = connect(c, {
				tabId: 'seeder',
				multiTab: { channelName: channel, port: bus.createTabPort('seeder'), locks: bus.locks },
				transport: makeTransport(),
				cache: countedSeed.cache,
				cacheSaveDebounceMs: 10
			});
			const hs = seeder.items({ board: 'x1' }).window();
			let appB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let appA: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let appReopen: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let hB: ReturnType<ReturnType<typeof seeder.items>['window']> | undefined;
			let hA: ReturnType<ReturnType<typeof seeder.items>['window']> | undefined;
			let hReopen: ReturnType<ReturnType<typeof seeder.items>['window']> | undefined;
			const saveRelease = gate();
			try {
				await expect.poll(() => hs.status()).toBe('live');
				await expect.poll(() => countedSeed.keys().length > 0).toBe(true);
				const key = countedSeed.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.meta).toBe('initial');

				const scopeKey = makeScopeKey('items', { board: 'x1' });
				setAllow(false);
				server.revokeScope(principal.principalId, scopeKey);
				await expect.poll(() => hs.status()).toBe('revoked');
				await expect.poll(async () => await store.load(key)).toBeUndefined();
				hs.dispose();
				if (adapterKind === 'load-only') {
					// Load-only adapters have no tombstone readForOpen, so let the revoked seeder
					// repopulate storage at its kernel's incremented accessGen (1) before closing.
					await bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});
					setMeta('from-B-0');
					setAllow(true);
					const hs2 = seeder.items({ board: 'x1' }).window();
					try {
						await expect.poll(() => hs2.status()).toBe('live');
						await expect.poll(async () => (await store.load(key))?.accessGen).toBe(1);
					} finally {
						hs2.dispose();
					}
				}
				seeder.$client.dispose();
				await bus.locks.request(channel, {}, async () => {});
				await bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});

				// 2) Reauthorize and let B populate storage at accessGen 1.
				setMeta('from-B-0');
				setAllow(true);
				let pauseSaveB = false;
				const saveEntered = gate();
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
				appB = connect(c, {
					tabId: 'tab-b',
					multiTab: { channelName: channel, port: bus.createTabPort('tab-b'), locks: bus.locks },
					transport: makeTransport(),
					cache: cacheB,
					cacheSaveDebounceMs: 10
				});
				hB = appB.items({ board: 'x1' }).window();
				await expect.poll(() => hB!.status()).toBe('live');
				await expect.poll(async () => (await store.load(key))?.meta).toBe('from-B-0');
				expect((await store.load(key))?.accessGen).toBeGreaterThanOrEqual(1);

				// 3) B refreshes to 'from-B' and disposes while saveAtomic is still in flight.
				pauseSaveB = true;
				setMeta('from-B');
				await hB.refresh();
				await saveEntered.promise;
				hB.dispose();
				appB.$client.dispose();
				await bus.locks.request(channel, {}, async () => {});

				// 4) A opens with unmodified memory cache (or load-only adapter) while B's saveAtomic holds cacheLock.
				appA = connect(c, {
					tabId: 'tab-a',
					multiTab: { channelName: channel, port: bus.createTabPort('tab-a'), locks: bus.locks },
					transport: makeTransport(),
					cache: store,
					cacheSaveDebounceMs: 10
				});
				hA = appA.items({ board: 'x1' }).window();
				await new Promise((r) => setTimeout(r, 15));
				saveRelease.resolve();
				await expect.poll(() => hA!.status()).toBe('live');

				// 5) A refreshes to 'from-A' and receives two authoritative deltas.
				setMeta('from-A');
				await hA.refresh();
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 2, title: 'v2' });
				});
				await expect.poll(() => hA!.meta() === 'from-A' && hA!.row('1')?.title === 'v2').toBe(true);
				await expect
					.poll(async () => {
						const rec = await store.load(key);
						return rec?.meta === 'from-A' && rec.checkpoint === 2;
					})
					.toBe(true);

				// 6) Close A and reopen; reopened window must hydrate 'from-A' and latest row.
				hA.dispose();
				appA.$client.dispose();
				await bus.locks.request(channel, {}, async () => {});

				appReopen = connect(c, {
					tabId: 'tab-reopen',
					multiTab: { channelName: channel, port: bus.createTabPort('tab-reopen'), locks: bus.locks },
					transport: makeTransport(),
					cache: store,
					cacheSaveDebounceMs: 10
				});
				hReopen = appReopen.items({ board: 'x1' }).window();
				await expect.poll(() => hReopen!.status() === 'live' && hReopen!.meta() === 'from-A').toBe(true);
				expect(hReopen.row('1')?.title).toBe('v2');
				expect((await store.load(key))?.checkpoint).toBe(2);
			} finally {
				saveRelease.resolve();
				hs.dispose();
				hB?.dispose();
				hA?.dispose();
				hReopen?.dispose();
				seeder.$client.dispose();
				appB?.$client.dispose();
				appA?.$client.dispose();
				appReopen?.$client.dispose();
				server.dispose();
			}
		}

		// Sequence B: BFCache restoration after another tab revokes and repopulates storage at accessGen 1.
		for (const adapterKind of ['memory', 'load-only'] as const) {
			const { c, server, setMeta, setAllow } = makeMetaServer('before-hide');
			const store = adapterKind === 'memory' ? memoryCacheAdapter() : createLoadOnlyCache();
			const bus = createMemoryMultiTabBus();
			const channel = `reauth-access-gen-resume-${adapterKind}-${crypto.randomUUID()}`;
			const targetA = new EventTarget();
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

			const countedB = countingCache(store);
			const appB = connect(c, {
				tabId: 'tab-b',
				multiTab: { channelName: channel, port: bus.createTabPort('tab-b'), locks: bus.locks },
				transport: makeTransport(),
				cache: countedB.cache,
				cacheSaveDebounceMs: 10
			});
			let appA!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', targetA.addEventListener.bind(targetA));
				using _rem = stubGlobal('removeEventListener', targetA.removeEventListener.bind(targetA));
				appA = connect(c, {
					tabId: 'tab-a',
					multiTab: { channelName: channel, port: bus.createTabPort('tab-a'), locks: bus.locks },
					transport: makeTransport(),
					cache: store,
					cacheSaveDebounceMs: 10
				});
			}
			const hA = appA.items({ board: 'x1' }).window();
			const hB = appB.items({ board: 'x1' }).window();
			let appC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let hC: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
			try {
				await expect.poll(() => hA.status() === 'live' && hB.status() === 'live').toBe(true);
				await expect.poll(() => countedB.keys().length > 0).toBe(true);
				const key = countedB.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.meta).toBe('before-hide');

				// 1) Suspend Tab A via persisted pagehide.
				targetA.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				await expect.poll(() => appA.$client.isConnected()).toBe(false);

				// 2) Tab B revokes access and evicts storage, then closes.
				const scopeKey = makeScopeKey('items', { board: 'x1' });
				setAllow(false);
				server.revokeScope(principal.principalId, scopeKey);
				await expect.poll(() => hB.status()).toBe('revoked');
				await expect.poll(async () => await store.load(key)).toBeUndefined();
				hB.dispose();
				if (adapterKind === 'load-only') {
					await bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});
					setMeta('from-C');
					setAllow(true);
					hC = appB.items({ board: 'x1' }).window();
					await expect.poll(() => hC!.status()).toBe('live');
					await expect.poll(async () => (await store.load(key))?.meta).toBe('from-C');
					expect((await store.load(key))?.accessGen).toBeGreaterThanOrEqual(1);
					hC.dispose();
					appB.$client.dispose();
					await bus.locks.request(channel, {}, async () => {});
				} else {
					appB.$client.dispose();
					await bus.locks.request(channel, {}, async () => {});

					// 3) Reauthorized Tab C repopulates storage at accessGen 1 (replacing tombstone), then closes.
					setMeta('from-C');
					setAllow(true);
					appC = connect(c, {
						tabId: 'tab-c',
						multiTab: { channelName: channel, port: bus.createTabPort('tab-c'), locks: bus.locks },
						transport: makeTransport(),
						cache: store,
						cacheSaveDebounceMs: 10
					});
					hC = appC.items({ board: 'x1' }).window();
					await expect.poll(() => hC!.status()).toBe('live');
					await expect.poll(async () => (await store.load(key))?.meta).toBe('from-C');
					expect((await store.load(key))?.accessGen).toBeGreaterThanOrEqual(1);
					hC.dispose();
					appC.$client.dispose();
					await bus.locks.request(channel, {}, async () => {});
				}

				// 4) Tab A returns from BFCache, refreshes to 'from-A', and receives an authoritative delta.
				setMeta('from-A');
				targetA.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
				await expect.poll(() => hA.status() === 'live' && hA.meta() === 'from-A').toBe(true);
				await hA.refresh();
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'after-resume' });
				});
				await expect
					.poll(async () => {
						const rec = await store.load(key);
						return rec?.meta === 'from-A' && rec.checkpoint === 1;
					})
					.toBe(true);
				expect(readRowTitle((await store.load(key))?.rows['1']?.row)).toBe('after-resume');
			} finally {
				hA.dispose();
				hB.dispose();
				hC?.dispose();
				appA.$client.dispose();
				appB.$client.dispose();
				appC?.$client.dispose();
				server.dispose();
			}
		}
	}, 35_000);
});

describe('Lock adapter compatibility', () => {
	it('exclusive-only 3.3.0 LockAdapter opens concurrent cached windows cleanly with 1 read each and zero livelock', async () => {
		// Unmodified 3.3.0-style exclusive-only LockAdapter (ignores any optional mode property).
		const createLegacyExclusiveLocks = (): LockAdapter => {
			const held = new Map<string, () => void>();
			const queues = new Map<string, (() => void)[]>();
			return {
				request(name, options, callback) {
					return new Promise<void>((resolve, reject) => {
						const run = () => {
							held.set(name, run);
							const release = () => {
								if (held.get(name) !== run) {
									return;
								}
								held.delete(name);
								const queue = queues.get(name);
								const next = queue?.shift();
								if (!queue?.length) {
									queues.delete(name);
								}
								next?.();
							};
							Promise.resolve()
								.then(() => callback(true))
								.then(
									() => {
										release();
										resolve();
									},
									(cause) => {
										release();
										reject(cause);
									}
								);
						};
						if (options.steal || !held.has(name)) {
							run();
						} else if (options.ifAvailable) {
							Promise.resolve()
								.then(() => callback(false))
								.then(resolve, reject);
						} else {
							const queue = queues.get(name) ?? [];
							queue.push(run);
							queues.set(name, queue);
						}
					});
				}
			};
		};

		const { c, server } = makeMetaServer('cached-v1');
		const store = memoryCacheAdapter();
		const legacyLocks = createLegacyExclusiveLocks();
		const bus = createMemoryMultiTabBus();
		const makeTransport = () => httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

		// Seed cache first.
		const seederCount = countingCache(store);
		const seeder = connect(c, {
			tabId: 'seeder',
			multiTab: false,
			transport: makeTransport(),
			cache: seederCount.cache,
			cacheSaveDebounceMs: 10
		});
		const hs = seeder.items({ board: 'x1' }).window();
		await expect.poll(() => hs.status()).toBe('live');
		await expect.poll(() => seederCount.keys().length > 0).toBe(true);
		const key = seederCount.keys()[0]!;
		await expect.poll(async () => (await store.load(key))?.meta).toBe('cached-v1');
		hs.dispose();
		seeder.$client.dispose();

		let openReadsA = 0;
		let openReadsB = 0;
		const countOpenReads = (inc: () => void): CacheAdapter => ({
			...store,
			readForOpen: async (k, id) => {
				inc();
				return store.readForOpen!(k, id);
			}
		});
		const appA = connect(c, {
			tabId: 'tab-a',
			multiTab: { port: bus.createTabPort('tab-a'), locks: legacyLocks },
			transport: makeTransport(),
			cache: countOpenReads(() => {
				openReadsA++;
			}),
			cacheSaveDebounceMs: 10
		});
		const appB = connect(c, {
			tabId: 'tab-b',
			multiTab: { port: bus.createTabPort('tab-b'), locks: legacyLocks },
			transport: makeTransport(),
			cache: countOpenReads(() => {
				openReadsB++;
			}),
			cacheSaveDebounceMs: 10
		});

		// Open two identical windows concurrently on one client AND a third concurrently on a second tab.
		const hA1 = appA.items({ board: 'x1' }).window();
		const hA2 = appA.items({ board: 'x1' }).window();
		const windowB = appB.items({ board: 'x1' }).window();
		try {
			await expect
				.poll(() => hA1.meta() === 'cached-v1' && hA2.meta() === 'cached-v1' && windowB.meta() === 'cached-v1')
				.toBe(true);
			expect(openReadsA).toBe(2);
			expect(openReadsB).toBe(1);
			await expect
				.poll(() => hA1.status() === 'live' && hA2.status() === 'live' && windowB.status() === 'live')
				.toBe(true);
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				emit.upsert({ id: '1', score: 1, title: 'v1' });
			});
			await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
		} finally {
			hA1.dispose();
			hA2.dispose();
			windowB.dispose();
			appA.$client.dispose();
			appB.$client.dispose();
			server.dispose();
		}
	}, 15_000);
});

describe('Teardown announcements on pagehide', () => {
	it('persisted pagehide emits a single teardown cache_saved broadcast with zero duplicates in multi-tab and flushes once in standalone', async () => {
		// Part A: Multi-tab persisted pagehide emits 1 teardown cache_saved (never 2 identical) and zero duplicates.
		{
			const { c, server, publish } = makeSimpleServer();
			const store = memoryCacheAdapter();
			const bus = createMemoryMultiTabBus();
			const target = new EventTarget();
			const savedAts: number[] = [];
			const rawPort = bus.createTabPort('tab-a');
			const port = {
				send(message: string) {
					if (message.startsWith('C\t')) {
						const parsed: unknown = JSON.parse(message.slice(2));
						if (
							isJsonObject(parsed) &&
							parsed.type === 'cache_saved' &&
							typeof parsed.savedAt === 'number'
						) {
							savedAts.push(parsed.savedAt);
						}
					}
					rawPort.send(message);
				},
				onMessage: (listener: (message: string) => void) => rawPort.onMessage(listener),
				dispose: () => rawPort.dispose()
			};
			const counted = countingCache(store);
			let app!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', target.addEventListener.bind(target));
				using _rem = stubGlobal('removeEventListener', target.removeEventListener.bind(target));
				app = connect(c, {
					tabId: 'tab-a',
					multiTab: { port, locks: bus.locks },
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 5000
				});
			}
			const h = app.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => h.status() === 'live' && counted.writes() === 1).toBe(true);
				await publish({ id: 'r1', score: 2, title: 'before-hide' });
				await expect.poll(() => h.row('r1')?.title).toBe('before-hide');
				savedAts.length = 0;

				target.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				// Exactly 1 teardown notification synchronously (role-change alone, not doubled by #pageHide).
				expect(savedAts.length).toBe(1);
				await expect.poll(() => counted.writes()).toBe(2);
				await new Promise((r) => setTimeout(r, 20));
				// Total cache_saved broadcasts across pagehide + storage completion must remain 1.
				expect(savedAts.length).toBe(1);
			} finally {
				h.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}

		// Part B: Standalone persisted pagehide flushes pending debounced save once.
		{
			const { c, server, publish } = makeSimpleServer();
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const target = new EventTarget();
			let app!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', target.addEventListener.bind(target));
				using _rem = stubGlobal('removeEventListener', target.removeEventListener.bind(target));
				app = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 5000
				});
			}
			const h = app.items({ board: 'x1' }).window();
			try {
				await expect.poll(() => h.status() === 'live' && counted.writes() === 1).toBe(true);
				await publish({ id: 'r1', score: 2, title: 'standalone-hide' });
				await expect.poll(() => h.row('r1')?.title).toBe('standalone-hide');
				expect(counted.writes()).toBe(1);

				target.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				await expect.poll(() => counted.writes()).toBe(2);
			} finally {
				h.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}
	}, 15_000);
});

describe('Cache permits before subscription and explicit reads', () => {
	function permitFixture(
		options: {
			kind?: 'http' | 'ws';
			native?: boolean;
			broadcast?: boolean;
			loadOnly?: boolean;
			touch?: boolean;
			paginated?: boolean;
			onStreamLine?: (line: string, deliver: () => void) => void;
		} = {}
	) {
		const { c, server, setMeta, setTitle, setAllow } = makeMetaServer('alpha', options.paginated);
		const scopeKey = makeScopeKey('items', { board: 'x1' });
		const evictLock = `sync-resource:evict:${scopeKey}`;
		const store = memoryCacheAdapter();
		const bus = createMemoryMultiTabBus();
		const locks = (options.native && createWebLockAdapter()) || bus.locks;
		const channel = `permit-${crypto.randomUUID()}`;
		const target = new EventTarget();
		const cleanups = new Set<() => void>();
		const saves: { key: string; record: CachedWindowRecord; accepted: boolean }[] = [];
		const activity = { adds: 0, snapshots: 0, broadcasts: 0, writes: 0 };
		const pause = () => {
			const entered = gate();
			const release = gate();
			const exited = gate();
			cleanups.add(release.resolve);
			return {
				entered: entered.promise,
				release: release.resolve,
				exited: exited.promise,
				async wait() {
					entered.resolve();
					await release.promise;
					exited.resolve();
				}
			};
		};
		let beforeRead: ReturnType<typeof pause> | undefined;
		let afterRead: ReturnType<typeof pause> | undefined;
		let beforeWrite: ReturnType<typeof pause> | undefined;
		let beforeEvict: ReturnType<typeof pause> | undefined;
		let opener: ReturnType<typeof pause> | undefined;
		let beforeSnapshot: ReturnType<typeof pause> | undefined;
		const pauseWrite = async () => {
			const block = beforeWrite;
			beforeWrite = undefined;
			activity.writes++;
			await block?.wait();
		};
		const cacheA: CacheAdapter = {
			...store,
			readForOpen: options.loadOnly
				? undefined
				: async (key, identity) => {
						const before = beforeRead;
						const after = afterRead;
						beforeRead = afterRead = undefined;
						await before?.wait();
						const result = await store.readForOpen!(key, identity);
						await after?.wait();
						return result;
					},
			async load(key) {
				const block = options.loadOnly ? beforeRead : undefined;
				if (block) {
					beforeRead = undefined;
					await block.wait();
				}
				return store.load(key);
			},
			async saveAtomic(key, record, version, permit) {
				await pauseWrite();
				const accepted = await store.saveAtomic(key, record, version, permit);
				saves.push({ key, record, accepted });
				return accepted;
			},
			touchSavedAt: options.touch
				? async (key, touch, permit) => {
						await pauseWrite();
						return store.touchSavedAt!(key, touch, permit);
					}
				: undefined
		};
		const cacheB: CacheAdapter = {
			...store,
			async revokeScope(identity) {
				const block = beforeEvict;
				beforeEvict = undefined;
				await block?.wait();
				await store.revokeScope!(identity);
			}
		};
		const locksB: LockAdapter = {
			request(name, options, callback) {
				return locks.request(name, options, async (acquired) => {
					if (acquired && name === evictLock && opener) {
						const block = opener;
						opener = undefined;
						await block.wait();
					}
					await callback(acquired);
				});
			}
		};
		const makeTransport = (): SyncTransport => {
			const transport =
				options.kind === 'ws'
					? wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) })
					: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
			return {
				...transport,
				connectStream(hello, handlers) {
					const connection = transport.connectStream(hello, {
						...handlers,
						onLine(line) {
							if (options.onStreamLine) {
								options.onStreamLine(line, () => handlers.onLine(line));
							} else {
								handlers.onLine(line);
							}
						}
					});
					return {
						...connection,
						sendControl(frames) {
							for (const frame of frames) {
								if (frame.t === 'sub') {
									activity.adds += frame.add?.filter((add) => add.subId === 'tab-a.1').length ?? 0;
								}
							}
							return connection.sendControl(frames);
						}
					};
				},
				async snapshot(req, signal) {
					if (req.subId === 'tab-a.1') {
						activity.snapshots++;
						const block = beforeSnapshot;
						beforeSnapshot = undefined;
						await block?.wait();
					}
					return transport.snapshot(req, signal);
				}
			};
		};
		const open = (tabId: 'tab-a' | 'tab-b' | 'tab-c') => {
			const isA = tabId === 'tab-a';
			const raw = options.broadcast ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
			const port = {
				...raw,
				send(message: string) {
					if (isA && message.startsWith('C\t')) {
						const frame: unknown = JSON.parse(message.slice(2));
						if (isJsonObject(frame) && frame.type === 'cache_saved') {
							activity.broadcasts++;
						}
					}
					raw.send(message);
				}
			};
			using _add = stubGlobal('addEventListener', isA ? target.addEventListener.bind(target) : undefined);
			using _remove = stubGlobal(
				'removeEventListener',
				isA ? target.removeEventListener.bind(target) : undefined
			);
			const app = connect(c, {
				tabId,
				multiTab: { channelName: channel, port, locks: isA ? locks : locksB },
				transport: makeTransport(),
				cache: isA ? cacheA : cacheB,
				cacheSaveDebounceMs: 60_000
			});
			cleanups.add(app.$client.dispose);
			return app;
		};
		const delta = async (title = 'v2') => {
			setTitle(title);
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				emit.upsert({ id: '1', score: 1, title });
			});
		};
		const hide = () => target.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
		const resume = () => target.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
		const revoke = () => {
			setAllow(false);
			server.revokeScope(principal.principalId, scopeKey);
		};
		return {
			target,
			store,
			open,
			hide,
			resume,
			revoke,
			setAllow,
			setMeta,
			delta,
			saves,
			activity,
			pauseRead: (when: 'before' | 'after' = 'before') =>
				when === 'before' ? (beforeRead = pause()) : (afterRead = pause()),
			pauseWrite: () => (beforeWrite = pause()),
			pauseEviction: () => (beforeEvict = pause()),
			pauseOpener: () => (opener = pause()),
			pauseSnapshot: () => (beforeSnapshot = pause()),
			awaitLeaderRelease: () => locks.request(channel, {}, async () => {}),
			awaitEviction: () => locks.request(evictLock, {}, async () => {}),
			awaitWrites: (key: string) => locks.request(`sync-resource:cache:${key}`, {}, async () => {}),
			[Symbol.dispose]() {
				for (const cleanup of cleanups) {
					cleanup();
				}
				server.dispose();
			}
		};
	}

	type PermitFixture = ReturnType<typeof permitFixture>;
	type Teardown = 'dispose' | 'pagehide' | 'window';

	async function openPermitPair(f: PermitFixture) {
		const b = f.open('tab-b');
		const hB = b.items({ board: 'x1' }).window({ limit: 2 });
		await expect.poll(() => hB.status()).toBe('live');
		const a = f.open('tab-a');
		const hA = a.items({ board: 'x1' }).window();
		await expect.poll(() => hA.status()).toBe('live');
		await expect.poll(() => f.saves.at(-1)?.accepted).toBe(true);
		const key = f.saves.at(-1)!.key;
		expect((await f.store.load(key))?.meta).toBe('alpha');
		return {
			a,
			b,
			hA,
			hB,
			key,
			async suspend() {
				f.hide();
				await expect.poll(() => a.$client.isConnected()).toBe(false);
			},
			async expectHeld(adds: number, snapshots: number) {
				await expect.poll(() => a.$client.isConnected()).toBe(true);
				expect(hA.status()).toBe('repairing');
				expect(f.activity).toMatchObject({ adds, snapshots });
			},
			teardown(kind: Teardown) {
				if (kind === 'pagehide') {
					f.hide();
				} else if (kind === 'window') {
					hA.dispose();
				} else {
					a.$client.dispose();
				}
			}
		};
	}

	it.each([
		{ teardown: 'dispose', kind: 'http', abort: false },
		{ teardown: 'pagehide', kind: 'ws', abort: false },
		{ teardown: 'dispose', kind: 'ws', abort: true }
	] as const)(
		'active eviction holds subscription ($kind, $teardown, abort=$abort)',
		async ({ teardown, kind, abort }) => {
			using f = permitFixture({ kind });
			const pair = await openPermitPair(f);
			const { hA, hB, key } = pair;
			await pair.suspend();
			const eviction = f.pauseEviction();
			f.revoke();
			await eviction.entered;
			expect(hB.status()).toBe('revoked');

			f.setAllow(true);
			f.setMeta('new');
			const { adds, snapshots, writes } = f.activity;
			f.resume();
			await pair.expectHeld(adds, snapshots);
			if (abort) {
				pair.teardown(teardown);
				eviction.release();
				await f.awaitEviction();
				await f.awaitWrites(key);
				expect(f.activity).toMatchObject({ adds, snapshots, writes });
				expect(await f.store.load(key)).toBeUndefined();
				return;
			}
			eviction.release();
			await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'new']);
			await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, checkpoint: 0 });
			await f.delta('before-teardown');
			await expect.poll(() => hA.row('1')?.title).toBe('before-teardown');
			pair.teardown(teardown);
			await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, checkpoint: 1, meta: 'new' });
			expect(f.saves.at(-1)?.accepted).toBe(true);
			expect(readRowTitle((await f.store.load(key))?.rows['1']?.row)).toBe('before-teardown');
		}
	);

	it.each(['dispose', 'pagehide', 'window'] as const)(
		'teardown (%s) while readForOpen is paused does not subscribe or write',
		async (teardown) => {
			using f = permitFixture();
			const pair = await openPermitPair(f);
			await pair.suspend();
			const read = f.pauseRead();
			const { adds, snapshots, writes } = f.activity;
			f.resume();
			await read.entered;
			await pair.expectHeld(adds, snapshots);
			pair.teardown(teardown);
			f.revoke();
			await expect.poll(() => pair.hB.status()).toBe('revoked');
			await f.awaitEviction();
			read.release();
			await read.exited;
			await f.awaitWrites(pair.key);
			expect(f.activity).toMatchObject({ adds, snapshots, writes });
			expect(await f.store.load(pair.key)).toBeUndefined();
		}
	);

	it.each([
		{ mode: 'no contention', native: false },
		{ mode: 'competing open', native: false },
		{ mode: 'competing open', native: true },
		{ mode: 'second eviction', native: false }
	] as const)('$mode (native=$native) cannot restore a revoked snapshot', async ({ mode, native }) => {
		if (native && !createWebLockAdapter()) {
			return;
		}
		using f = permitFixture({ native, broadcast: native });
		const pair = await openPermitPair(f);
		const { b, hA, key } = pair;
		await pair.suspend();
		let hB = pair.hB;
		if (mode === 'second eviction') {
			f.revoke();
			await expect.poll(() => hB.status()).toBe('revoked');
			await f.awaitEviction();
			f.setAllow(true);
			hB = b.items({ board: 'x1' }).window({ limit: 2 });
			await expect.poll(() => hB.status()).toBe('live');
		}
		const read = f.pauseRead();
		const open = mode === 'competing open' ? f.pauseOpener() : undefined;
		if (open) {
			b.items({ board: 'x1' }).window({ limit: 3 });
			await open.entered;
		}
		const { adds, snapshots } = f.activity;
		f.setMeta('beta');
		f.resume();
		await pair.expectHeld(adds, snapshots);
		open?.release();
		await read.entered;
		await pair.expectHeld(adds, snapshots);
		read.release();
		await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'beta']);
		await expect.poll(() => f.store.load(key)).toMatchObject({ meta: 'beta', checkpoint: 0 });

		await f.delta();
		await expect.poll(() => hA.row('1')?.title).toBe('v2');
		const write = f.pauseWrite();
		pair.teardown('dispose');
		await write.entered;
		f.revoke();
		await expect.poll(() => hB.status()).toBe('revoked');
		await f.awaitEviction();
		expect(await f.store.load(key)).toBeUndefined();
		write.release();
		await expect.poll(() => f.saves.at(-1)).toMatchObject({ accepted: false, record: { checkpoint: 1 } });
		expect(await f.store.load(key)).toBeUndefined();

		const hC = f.open('tab-c').items({ board: 'x1' }).window();
		const views = [hC.dataState()];
		hC.subscribeIds(() => views.push(hC.dataState()));
		await expect.poll(() => hC.status()).toBe('revoked');
		expect(views).not.toContain('cached');
		expect(hC.ids()).toEqual([]);
	});

	it('a load-only adapter cannot write while renewal is held across teardown and revocation', async () => {
		using f = permitFixture({ loadOnly: true });
		const pair = await openPermitPair(f);
		await pair.suspend();
		const read = f.pauseRead();
		const { adds, snapshots, writes } = f.activity;
		f.resume();
		await read.entered;
		await pair.expectHeld(adds, snapshots);
		await f.delta();
		pair.teardown('pagehide');
		f.revoke();
		await expect.poll(() => pair.hB.status()).toBe('revoked');
		await f.awaitEviction();
		read.release();
		await read.exited;
		await f.awaitWrites(pair.key);
		expect(f.activity).toMatchObject({ adds, snapshots, writes });
		expect(await f.store.load(pair.key)).toBeUndefined();
	});

	describe.each(['before', 'after'] as const)('renewal paused %s the cache read', (when) => {
		it.each(['dispose', 'pagehide', 'window'] as const)(
			'completed eviction does not lose valid updates on %s',
			async (teardown) => {
				using f = permitFixture();
				const pair = await openPermitPair(f);
				const { hA, hB, key } = pair;
				await pair.suspend();
				f.revoke();
				await expect.poll(() => hB.status()).toBe('revoked');
				await f.awaitEviction();
				expect(await f.store.load(key)).toBeUndefined();

				f.setAllow(true);
				f.setMeta('beta');
				const read = f.pauseRead(when);
				const { adds, snapshots } = f.activity;
				f.resume();
				await read.entered;
				await pair.expectHeld(adds, snapshots);
				read.release();
				await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'beta']);
				await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, checkpoint: 0 });
				await f.delta();
				await expect.poll(() => hA.row('1')?.title).toBe('v2');
				pair.teardown(teardown);
				await expect
					.poll(() => f.saves.at(-1))
					.toMatchObject({
						accepted: true,
						record: { accessGen: 1, checkpoint: 1, meta: 'beta' }
					});
				const stored = await f.store.load(key);
				expect(stored).toMatchObject({ accessGen: 1, checkpoint: 1, meta: 'beta' });
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
			}
		);
	});

	it('explicit refresh waits for permit renewal and supports cancellation while held', async () => {
		using f = permitFixture({ kind: 'ws' });
		const pair = await openPermitPair(f);
		const { hA, hB, key } = pair;
		await pair.suspend();
		f.revoke();
		await expect.poll(() => hB.status()).toBe('revoked');
		await f.awaitEviction();
		f.setAllow(true);
		f.setMeta('beta');
		const read = f.pauseRead('after');
		const { adds, snapshots } = f.activity;
		f.resume();
		await read.entered;
		const controller = new AbortController();
		const cancelled = hA.refresh(controller.signal);
		const rejection = expect(cancelled).rejects.toMatchObject({ _tag: 'Cancelled' });
		const refresh = hA.refresh();
		refresh.catch(() => {});
		await pair.expectHeld(adds, snapshots);
		controller.abort();
		await rejection;
		expect(f.activity).toMatchObject({ adds, snapshots });
		read.release();
		await refresh;
		await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, meta: 'beta' });
	});

	it('explicit extend waits for permit renewal and a fresh first page before using its cursor', async () => {
		using f = permitFixture({ paginated: true });
		const pair = await openPermitPair(f);
		const { hA, hB, key } = pair;
		await pair.suspend();
		f.revoke();
		await expect.poll(() => hB.status()).toBe('revoked');
		await f.awaitEviction();
		f.setAllow(true);
		f.setMeta('beta');
		const read = f.pauseRead();
		const { adds, snapshots } = f.activity;
		f.resume();
		await read.entered;
		const extend = hA.extend();
		extend.catch(() => {});
		await pair.expectHeld(adds, snapshots);
		read.release();
		await extend;
		expect(hA.ids()).toEqual(['1', '2']);
		await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, ids: ['1', '2'], meta: 'beta' });
	});

	it('explicit reads survive a welcome after permit renewal', async () => {
		for (const op of ['refresh', 'extend'] as const) {
			const welcome = gate();
			const registration = gate();
			let delayed = false;
			using f = permitFixture({
				kind: 'ws',
				paginated: op === 'extend',
				onStreamLine(line, deliver) {
					if (!delayed || !line.startsWith('{')) {
						deliver();
						return;
					}
					const frame = decodeServer(line);
					if (frame.t === 'welcome') {
						welcome.promise.then(deliver);
					} else {
						deliver();
						if (frame.t === 'subResult' && frame.results.some((r) => r.status === 'snapshot_required')) {
							registration.resolve();
						}
					}
				}
			});
			const a = f.open('tab-a');
			const hA = a.items({ board: 'x1' }).window();
			await expect.poll(() => hA.status()).toBe('live');
			f.hide();
			await f.awaitLeaderRelease();
			f.setMeta('beta');
			delayed = true;
			const read = f.pauseRead();
			const snapshot = f.pauseSnapshot();
			f.resume();
			await read.entered;
			const result = hA[op]();
			result.catch(() => {});
			read.release();
			await snapshot.entered;
			expect(a.$client.isConnected()).toBe(false);
			welcome.resolve();
			await registration.promise;
			snapshot.release();
			await result;
			expect(hA.meta()).toBe('beta');
			if (op === 'extend') {
				expect(hA.ids()).toEqual(['1', '2']);
			}
			expect(hA.error()).toBeUndefined();
		}
	});

	it('a denied registration in another tab renews a live window cache permit', async () => {
		using f = permitFixture();
		const a = f.open('tab-a');
		const hA = a.items({ board: 'x1' }).window();
		await expect.poll(() => f.saves.at(-1)?.accepted).toBe(true);
		const key = f.saves.at(-1)!.key;
		expect(hA.status()).toBe('live');

		const eviction = f.pauseEviction();
		f.setAllow(false);
		const hC = f.open('tab-c').items({ board: 'x1' }).window({ limit: 2 });
		await eviction.entered;
		expect(hC.status()).toBe('revoked');
		f.setAllow(true);
		f.setMeta('beta');
		eviction.release();
		await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'beta']);
		await f.delta();
		await expect.poll(() => hA.row('1')?.title).toBe('v2');
		hA.dispose();
		await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, checkpoint: 1 });
	});

	it('re-suspending cancels explicit reads held for permit renewal', async () => {
		using f = permitFixture({ paginated: true });
		const pair = await openPermitPair(f);
		const { hA } = pair;
		await pair.suspend();
		const read = f.pauseRead();
		const { adds, snapshots } = f.activity;
		f.resume();
		await read.entered;
		await pair.expectHeld(adds, snapshots);
		const cancelled = Promise.all(
			[hA.refresh(), hA.extend()].map((result) => expect(result).rejects.toMatchObject({ _tag: 'Cancelled' }))
		);
		await Promise.resolve();
		f.hide();
		read.release();
		await cancelled;
		expect(hA.error()).toBeUndefined();
		expect(f.activity.snapshots).toBe(snapshots);
		f.setMeta('beta');
		f.resume();
		await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'beta']);
		await hA.extend();
		expect(hA.ids()).toEqual(['1', '2']);
		expect(hA.error()).toBeUndefined();
	});

	it.each(['delta', 'touch', 'fallback'] as const)(
		'pagehide and app disposal announce and persist a pending %s exactly once',
		async (operation) => {
			using f = permitFixture({ touch: operation === 'touch' });
			const app = f.open('tab-a');
			const h = app.items({ board: 'x1' }).window();
			await expect.poll(() => h.status()).toBe('live');
			await expect.poll(() => f.saves.at(-1)?.accepted).toBe(true);
			const key = f.saves.at(-1)!.key;
			const initial = await f.store.load(key);
			const before = { ...f.activity };
			const write = f.pauseWrite();
			if (operation === 'delta') {
				await f.delta();
				await expect.poll(() => h.row('1')?.title).toBe('v2');
			} else {
				f.hide();
				await expect.poll(() => app.$client.isConnected()).toBe(false);
				f.resume();
				await write.entered;
			}
			f.target.addEventListener('pagehide', app.$client.dispose, { once: true });
			f.hide();
			expect(f.activity.broadcasts - before.broadcasts).toBe(1);
			await write.entered;
			write.release();
			await f.awaitWrites(key);
			expect((await f.store.load(key))?.savedAt).toBeGreaterThan(initial?.savedAt ?? 0);
			expect(f.activity.writes - before.writes).toBe(1);
			expect(f.activity.broadcasts - before.broadcasts).toBe(1);
		}
	);
});
