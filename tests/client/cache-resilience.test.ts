import { afterEach, beforeEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	resetSyncConfiguration,
	type CacheAdapter,
	type CacheItem,
	type ManagerTypeShape,
	type MethodType,
	type SyncEnvelope
} from '../../src/client/core.ts';
import { ManualTransport } from '../fixtures/clientRuntime.ts';
import { syncResponse } from '../fixtures/responses.ts';
import { createSyncTestSystem, Deferred, InMemoryCache, NOTES_CACHE_KEY } from '../fixtures/syncSystem.ts';

interface CacheManager extends ManagerTypeShape {
	readonly key: 'cache-resilience';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<
			never,
			never,
			{ readonly items: readonly { readonly id: string; readonly title: string }[] }
		>;
	};
}

interface CacheGetManager extends ManagerTypeShape {
	readonly key: 'cache-get';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly get: MethodType<never, never, { readonly id: string; readonly title: string; readonly body: string }>;
	};
}

beforeEach(() => {
	vi.useFakeTimers();
});

afterEach(() => {
	vi.useRealTimers();
	resetSyncConfiguration();
});

interface QueriedCacheManager extends ManagerTypeShape {
	readonly key: 'cache-query';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<
			{ readonly status: 'active' | 'all' },
			never,
			{ readonly items: readonly { readonly id: string; readonly title: string }[] }
		>;
	};
}

function createCacheStore(): ReturnType<typeof createStore<CacheManager>> {
	return createStore<CacheManager>({
		key: 'cache-resilience',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => 'http://sync.test/notes',
		query: () => undefined
	});
}

describe('cache scheduling resilience', () => {
	it('writes once 250ms after the first dirty event while later updates do not postpone it', async () => {
		const writes: CacheItem<unknown>[] = [];
		const cache = cacheWithSet(async (value) => {
			writes.push(value);
		});
		const transport = new ManualTransport();
		configureSync({
			cache: { adapter: cache },
			transport,
			fetch: async () => syncResponse({ items: [{ id: 'note-0', title: 'Zero' }] })
		});
		const store = createCacheStore();
		expect((await store.hydrate()).isOk()).toBe(true);

		for (let elapsed = 40; elapsed <= 240; elapsed += 40) {
			await vi.advanceTimersByTimeAsync(40);
			transport.emit(envelope(`cursor-${elapsed}`, `note-${elapsed}`));
		}
		expect(writes).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(9);
		expect(writes).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(1);
		expect(writes).toHaveLength(1);
		expect((writes[0] as CacheItem<{ readonly cursor: string }>).value.cursor).toBe('cursor-240');
		store.dispose();
	});

	it('surfaces cache write failures without losing the authoritative in-memory state', async () => {
		const cache = cacheWithSet(async () => {
			throw new Error('cache quota exceeded');
		});
		configureSync({
			cache: { adapter: cache },
			transport: new ManualTransport(),
			fetch: async () => syncResponse({ items: [{ id: 'note-1', title: 'Authoritative' }] })
		});
		const store = createCacheStore();
		await store.hydrate();
		await vi.advanceTimersByTimeAsync(250);

		expect(store.error()?.message).toBe('cache quota exceeded');
		expect(store.items()).toEqual([{ id: 'note-1', title: 'Authoritative' }]);
		store.dispose();
	});

	it('does not rewrite an already saved snapshot when disposed', async () => {
		const writes: CacheItem<unknown>[] = [];
		const cache = cacheWithSet(async (value) => {
			writes.push(value);
		});
		configureSync({
			cache: { adapter: cache },
			transport: new ManualTransport(),
			fetch: async () => syncResponse({ items: [{ id: 'note-0', title: 'Zero' }] })
		});
		const store = createCacheStore();
		await store.hydrate();
		await vi.advanceTimersByTimeAsync(250);
		expect(writes).toHaveLength(1);

		store.dispose();
		await vi.advanceTimersByTimeAsync(250);
		expect(writes).toHaveLength(1);
	});

	it('does not overwrite a cached snapshot when disposed before its cache read resolves', async () => {
		const system = createSyncTestSystem();
		const existing = {
			value: { baseItems: [{ id: 'cached', title: 'Cached' }], families: [] },
			expiry: Date.now() + 60_000
		};
		await system.cache.set(NOTES_CACHE_KEY, existing);
		const readGate = new Deferred();
		const get = system.cache.get.bind(system.cache);
		vi.spyOn(system.cache, 'get').mockImplementationOnce(async (key) => {
			await readGate.promise;
			return get(key);
		});
		const store = system.createStore();
		const writesBeforeDispose = system.cache.writes.length;
		store.dispose();
		readGate.resolve(undefined);
		await vi.advanceTimersByTimeAsync(250);

		expect(system.cache.writes).toHaveLength(writesBeforeDispose);
		expect(system.cache.peek(NOTES_CACHE_KEY)).toEqual(existing);
	});

	it.each([
		{
			outcome: 'completes',
			settle: async ({ firstWrite, writes }: BlockedSave) => {
				firstWrite.resolve(undefined);
				await Promise.resolve();
				expect(writes).toHaveLength(1);
				await vi.advanceTimersByTimeAsync(250);
			}
		},
		{
			outcome: 'fails',
			settle: async ({ firstWrite }: BlockedSave) => {
				firstWrite.reject(new Error('quota'));
				await vi.advanceTimersByTimeAsync(250);
			}
		},
		{
			outcome: 'is disposed',
			settle: async ({ store, firstWrite, writes }: BlockedSave) => {
				store.dispose();
				expect(writes).toHaveLength(1);
				firstWrite.resolve(undefined);
				await vi.advanceTimersByTimeAsync(0);
			}
		},
		{
			outcome: 'is disposed and then fails',
			settle: async ({ store, firstWrite }: BlockedSave) => {
				store.dispose();
				firstWrite.reject(new Error('quota'));
				await vi.advanceTimersByTimeAsync(0);
			}
		}
	])('writes the state changed during an in-flight save once it $outcome', async ({ settle }) => {
		const firstWrite = new Deferred();
		const writes: CacheItem<unknown>[] = [];
		const cache = cacheWithSet(async (value) => {
			writes.push(value);
			if (writes.length === 1) {
				await firstWrite.promise;
			}
		});
		const transport = new ManualTransport();
		configureSync({
			cache: { adapter: cache },
			transport,
			fetch: async () => syncResponse({ items: [{ id: 'note-0', title: 'Zero' }] })
		});
		const store = createCacheStore();
		await store.hydrate();
		await vi.advanceTimersByTimeAsync(250);
		expect(writes).toHaveLength(1);

		transport.emit(updateEnvelope('cursor-new', 'Updated while saving'));
		await settle({ store, firstWrite, writes });

		expect(writes).toHaveLength(2);
		expect(cachedTitle(writes[1], 'note-0')).toBe('Updated while saving');
		store.dispose();
	});

	it('writes the latest state on disposal after a save failed and storage recovered', async () => {
		const writes: CacheItem<unknown>[] = [];
		let attempts = 0;
		const cache = cacheWithSet(async (value) => {
			attempts += 1;
			if (attempts === 1) {
				throw new Error('quota');
			}
			writes.push(value);
		});
		configureSync({
			cache: { adapter: cache },
			transport: new ManualTransport(),
			fetch: async () => syncResponse({ items: [{ id: 'note-0', title: 'Zero' }] })
		});
		const store = createCacheStore();
		await store.hydrate();
		await vi.advanceTimersByTimeAsync(250);
		expect(store.error()?.message).toBe('quota');
		expect(attempts).toBe(1);

		store.dispose();
		await vi.advanceTimersByTimeAsync(0);

		expect(writes).toHaveLength(1);
		expect(cachedTitle(writes[0], 'note-0')).toBe('Zero');
	});

	it('retries a failed save only on the next change, never on a timer of its own', async () => {
		let attempts = 0;
		const cache = cacheWithSet(async () => {
			attempts += 1;
			throw new Error('quota');
		});
		configureSync({
			cache: { adapter: cache },
			transport: new ManualTransport(),
			fetch: async () => syncResponse({ items: [{ id: 'note-0', title: 'Zero' }] })
		});
		const store = createCacheStore();
		await store.hydrate();
		await vi.advanceTimersByTimeAsync(5000);

		expect(attempts).toBe(1);
		store.dispose();
	});

	it('saves a later change once the adapter recovers although an error listener threw for the failed save', async () => {
		const writes: CacheItem<unknown>[] = [];
		let attempts = 0;
		const cache = cacheWithSet(async (value) => {
			attempts += 1;
			if (attempts === 1) {
				throw new Error('quota');
			}
			writes.push(value);
		});
		const transport = new ManualTransport();
		configureSync({
			cache: { adapter: cache },
			transport,
			fetch: async () => syncResponse({ items: [{ id: 'note-0', title: 'Zero' }] })
		});
		const store = createCacheStore();
		await store.hydrate();
		let thrown = false;
		store.on.error(() => {
			if (!thrown) {
				thrown = true;
				throw new Error('listener failed');
			}
		});
		await vi.advanceTimersByTimeAsync(250);
		expect(attempts).toBe(1);

		transport.emit(updateEnvelope('cursor-new', 'Updated'));
		await vi.advanceTimersByTimeAsync(250);

		expect(writes).toHaveLength(1);
		expect(cachedTitle(writes[0], 'note-0')).toBe('Updated');
		store.dispose();
	});

	it('restores each store from the snapshot of its own default query', async () => {
		const cache = new InMemoryCache();
		configureCacheQueryClient(cache);
		const active = createQueriedStore(() => 'active');
		const all = createQueriedStore(() => 'all');
		await active.hydrate();
		await all.hydrate();
		await vi.advanceTimersByTimeAsync(250);
		active.dispose();
		all.dispose();

		const restoredActive = createQueriedStore(() => 'active');
		const restoredAll = createQueriedStore(() => 'all');
		await restoredActive.restore();
		await restoredAll.restore();
		expect(restoredActive.items()).toEqual([{ id: 'active-1', title: 'active' }]);
		expect(restoredAll.items()).toEqual([{ id: 'all-1', title: 'all' }]);
		restoredActive.dispose();
		restoredAll.dispose();
	});

	it('restores the default query view after another query was last shown', async () => {
		const cache = new InMemoryCache();
		configureCacheQueryClient(cache);
		let status: 'active' | 'all' = 'active';
		const store = createQueriedStore(() => status);
		await store.hydrate();
		status = 'all';
		await store.refresh();
		expect(store.items()).toEqual([{ id: 'all-1', title: 'all' }]);
		await vi.advanceTimersByTimeAsync(250);
		store.dispose();

		status = 'active';
		const restored = createQueriedStore(() => status);
		await restored.restore();
		expect(restored.items()).toEqual([{ id: 'active-1', title: 'active' }]);
		restored.dispose();
	});
});

describe('cache snapshots and unresolved repairs', () => {
	const noteCursor = (cursor: string): SyncEnvelope => ({
		managerKey: 'cache-resilience',
		scope: 'workspace-1',
		cursor,
		changes: []
	});
	const gapEnvelope = (cursor: string): SyncEnvelope => ({
		managerKey: 'cache-resilience',
		scope: 'workspace-1',
		cursor,
		changes: [{ type: 'itemUpdated', id: 'note-0', patch: { $append: { title: { at: 99, text: '!' } } } }]
	});

	async function gapHarness() {
		const cache = new InMemoryCache();
		const transport = new ManualTransport();
		const repair = new Deferred<Response>();
		let reads = 0;
		configureSync({
			cache: { adapter: cache },
			transport,
			fetch: async () => {
				reads += 1;
				return reads === 1
					? syncResponse({ items: [{ id: 'note-0', title: 'Zero' }] }, noteCursor('c1'))
					: repair.promise;
			}
		});
		const store = createCacheStore();
		await store.hydrate();
		await vi.advanceTimersByTimeAsync(250);
		const key = cache.writes[0] ?? '';
		return { cache, transport, repair, store, key };
	}

	const savedCursor = (cache: InMemoryCache, key: string) =>
		cache.peek<{ readonly cursor?: string }>(key)?.value.cursor;

	it('keeps the last consistent snapshot when a page listener disposes the store as a gap marks its views stale', async () => {
		const { cache, transport, store, key } = await gapHarness();
		expect(cache.writes).toHaveLength(1);

		transport.emit(envelope('c2', 'note-1'));
		store.on.pages(() => store.dispose());
		transport.emit(gapEnvelope('c3'));
		await vi.advanceTimersByTimeAsync(1000);

		expect(cache.writes).toHaveLength(1);
		expect(savedCursor(cache, key)).toBe('c1');
	});

	it('does not save while a gap repair is owed and saves the repaired state once it settles', async () => {
		const { cache, transport, repair, store, key } = await gapHarness();

		transport.emit(gapEnvelope('c2'));
		await vi.advanceTimersByTimeAsync(1000);
		expect(cache.writes).toHaveLength(1);

		repair.resolve(syncResponse({ items: [{ id: 'note-0', title: 'Repaired' }] }, noteCursor('c3')));
		await vi.advanceTimersByTimeAsync(250);

		expect(cache.writes).toHaveLength(2);
		expect(savedCursor(cache, key)).toBe('c3');
		store.dispose();
	});

	it('restores the default query view of a snapshot that never recorded an active view', async () => {
		const cache = new InMemoryCache();
		configureCacheQueryClient(cache);
		const store = createQueriedStore(() => 'active');
		await store.list({ status: 'active' }).refresh();
		await vi.advanceTimersByTimeAsync(250);
		store.dispose();

		const restored = createQueriedStore(() => 'active');
		await restored.restore();
		expect(restored.items()).toEqual([{ id: 'active-1', title: 'active' }]);
		restored.dispose();
	});

	it('shows no rows when the snapshot holds only another query than the default one', async () => {
		const cache = new InMemoryCache();
		configureCacheQueryClient(cache);
		const store = createQueriedStore(() => 'active');
		await store.list({ status: 'all' }).refresh();
		await vi.advanceTimersByTimeAsync(250);
		store.dispose();

		const restored = createQueriedStore(() => 'active');
		await restored.restore();
		expect(restored.items()).toEqual([]);
		restored.dispose();
	});

	it('restores the rows a list store saved from live envelopes before any page was loaded', async () => {
		const cache = new InMemoryCache();
		const transport = new ManualTransport();
		configureSync({ cache: { adapter: cache }, transport, fetch: async () => syncResponse({ items: [] }) });
		const store = createCacheStore();
		await store.connect();
		transport.emit(envelope('c1', 'note-1'));
		await vi.advanceTimersByTimeAsync(250);
		store.dispose();

		const restored = createCacheStore();
		await restored.restore();
		expect(restored.items()).toEqual([{ id: 'note-1', title: 'note-1' }]);
		restored.dispose();
	});
});

describe('a gap on a row only live envelopes delivered', () => {
	it('drops the row and owes no list read before the list was ever read, which a later hydrate makes', async () => {
		const cache = new InMemoryCache();
		const transport = new ManualTransport();
		const read = new Deferred<Response>();
		let reads = 0;
		configureSync({
			cache: { adapter: cache },
			transport,
			fetch: async () => {
				reads += 1;
				return read.promise;
			}
		});
		const store = createCacheStore();
		await store.connect();
		transport.emit(envelope('c1', 'note-0'));
		await vi.advanceTimersByTimeAsync(250);
		const key = cache.writes[0] ?? '';
		expect(cache.peek<{ readonly cursor?: string }>(key)?.value.cursor).toBe('c1');

		transport.emit({
			managerKey: 'cache-resilience',
			scope: 'workspace-1',
			cursor: 'c2',
			changes: [{ type: 'itemUpdated', id: 'note-0', patch: { $append: { title: { at: 99, text: '!' } } } }]
		});
		await vi.advanceTimersByTimeAsync(1000);
		expect(reads).toBe(0);
		// The row cannot be re-read, so it is dropped: neither the store nor its snapshot keeps it without the patch.
		expect(store.items()).toEqual([]);
		expect(JSON.stringify(cache.peek(key)?.value)).not.toContain('note-0');

		const hydrating = store.hydrate();
		await vi.advanceTimersByTimeAsync(0);
		expect(reads).toBe(1);

		const readEnvelope: SyncEnvelope = {
			managerKey: 'cache-resilience',
			scope: 'workspace-1',
			cursor: 'c3',
			changes: []
		};
		read.resolve(syncResponse({ items: [{ id: 'note-0', title: 'Server text' }] }, readEnvelope));
		await hydrating;
		await vi.advanceTimersByTimeAsync(250);

		expect(store.items()).toEqual([{ id: 'note-0', title: 'Server text' }]);
		expect(cache.peek<{ readonly cursor?: string }>(key)?.value.cursor).toBe('c3');
		store.dispose();
	});
});

describe('an owed repair on a get store', () => {
	const note = (title: string) => ({ id: 'note-0', title, body: 'b' });
	const cursorOnly = (cursor: string): SyncEnvelope => ({
		managerKey: 'cache-get',
		scope: 'workspace-1',
		cursor,
		changes: []
	});
	const liveChange = (cursor: string, patch: unknown): SyncEnvelope => ({
		managerKey: 'cache-get',
		scope: 'workspace-1',
		cursor,
		changes: [{ type: 'itemUpdated', id: 'note-0', patch }]
	});
	const gap = (cursor: string) => liveChange(cursor, { $append: { title: { at: 99, text: '!' } } });
	const unrelated = (cursor: string) => liveChange(cursor, { $set: { body: 'changed' } });

	function harness(respond: (read: number) => Response | Promise<Response>) {
		const cache = new InMemoryCache();
		const transport = new ManualTransport();
		const reads = { count: 0 };
		configureSync({
			cache: { adapter: cache },
			transport,
			fetch: async () => {
				reads.count += 1;
				return respond(reads.count);
			}
		});
		const store = createStore<CacheGetManager>({
			key: 'cache-get',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/notes'
		});
		return { cache, transport, reads, store };
	}
	const saved = (cache: InMemoryCache) =>
		cache.peek<{ readonly cursor?: string }>(cache.writes[0] ?? '')?.value.cursor;

	it('saves the value of a clean read whose data listener disposes the store', async () => {
		const { cache, store } = harness(() => syncResponse(note('Zero'), cursorOnly('c1')));
		store.on.data(() => store.dispose());
		await store.hydrate();

		expect(cache.writes).toHaveLength(1);
		const item = cache.peek<{ readonly cursor?: string; readonly baseData?: { readonly title: string } }>(
			cache.writes[0] ?? ''
		);
		expect(item?.value).toMatchObject({ cursor: 'c1', baseData: { title: 'Zero' } });
	});

	it('retries a failed repair on a timer and saves once it succeeds', async () => {
		const { cache, transport, reads, store } = harness((read) =>
			read === 1
				? syncResponse(note('Zero'), cursorOnly('c1'))
				: read === 2
					? Response.json({ isOk: false, isError: true, error: { code: 'internal', message: 'down' } })
					: syncResponse(note('Repaired'), cursorOnly('c3'))
		);
		await store.hydrate();
		await vi.advanceTimersByTimeAsync(250);
		expect(cache.writes).toHaveLength(1);

		transport.emit(gap('c2'));
		await vi.advanceTimersByTimeAsync(0);
		expect(reads.count).toBe(2);
		expect(cache.writes).toHaveLength(1);

		await vi.advanceTimersByTimeAsync(1250);

		expect(reads.count).toBe(3);
		expect(store.data()?.title).toBe('Repaired');
		expect(cache.writes).toHaveLength(2);
		expect(saved(cache)).toBe('c3');
		store.dispose();
	});

	it('owes no repair once the read that re-applied the envelopes arriving during a repair succeeds', async () => {
		const running = new Deferred<Response>();
		const { cache, transport, reads, store } = harness((read) =>
			read === 1
				? syncResponse(note('Zero'), cursorOnly('c1'))
				: read === 2
					? running.promise
					: syncResponse(note('Unexpected'), cursorOnly('c9'))
		);
		await store.hydrate();
		await vi.advanceTimersByTimeAsync(250);

		transport.emit(gap('c2'));
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);
		expect(reads.count).toBe(2);
		transport.emit(unrelated('c3'));
		running.resolve(syncResponse(note('Repaired'), cursorOnly('c2')));
		await vi.advanceTimersByTimeAsync(1000);

		expect(reads.count).toBe(2);
		expect(store.data()).toEqual({ id: 'note-0', title: 'Repaired', body: 'changed' });
		expect(cache.writes).toHaveLength(2);
		expect(saved(cache)).toBe('c3');
		store.dispose();
	});
});

describe('a get store restored from a snapshot', () => {
	interface QueriedGetManager extends ManagerTypeShape {
		readonly key: 'cache-get-queried';
		readonly params: { readonly workspaceId: string };
		readonly methods: {
			readonly get: MethodType<
				{ readonly id: string },
				never,
				{ readonly id: string; readonly title: string } | undefined
			>;
		};
	}

	const manifest = { scope: 'workspace-1', reason: 'retention_gap', previousCursor: 'c1', nextCursor: 'c9' } as const;
	const resetEnvelope: SyncEnvelope = {
		managerKey: 'cache-get-queried',
		scope: 'workspace-1',
		cursor: 'c9',
		changes: [{ type: 'reset', manifest }],
		reset: manifest
	};

	function setup(
		respond: (query: string | null) => Response | Promise<Response>,
		cache: CacheAdapter = new InMemoryCache()
	) {
		const transport = new ManualTransport();
		const queries: (string | null)[] = [];
		configureSync({
			cache: { adapter: cache },
			transport,
			fetch: async (input) => {
				const query = new URL(input instanceof Request ? input.url : String(input)).searchParams.get('query');
				queries.push(query);
				return respond(query);
			}
		});
		const create = () =>
			createStore<QueriedGetManager>({
				key: 'cache-get-queried',
				params: { workspaceId: 'workspace-1' },
				getUrl: () => 'http://sync.test/notes'
			});
		return { transport, queries, create };
	}
	const zero = { id: 'note-0', title: 'Zero' };
	const noteQuery = '{"id":"note-0"}';

	it('G1: a loaded empty get owes a re-read with its original query after a reset', async () => {
		const { transport, queries, create } = setup(() => syncResponse(undefined));
		const first = create();
		expect((await first.get({ query: { id: 'note-0' } })).isOk()).toBe(true);
		await vi.advanceTimersByTimeAsync(250);
		first.dispose();

		const restored = create();
		await restored.restore();
		await restored.connect();
		transport.emit(resetEnvelope);
		await vi.advanceTimersByTimeAsync(0);
		expect(queries).toEqual([noteQuery, noteQuery]);
		restored.dispose();
	});

	it('G2: a loaded queried get re-reads with the query it was read with after a reset', async () => {
		const { transport, queries, create } = setup(() => syncResponse(zero));
		const first = create();
		await first.get({ query: { id: 'note-0' } });
		await vi.advanceTimersByTimeAsync(250);
		first.dispose();

		const restored = create();
		await restored.restore();
		expect(restored.data()).toEqual(zero);
		await restored.connect();
		transport.emit(resetEnvelope);
		await vi.advanceTimersByTimeAsync(0);
		expect(queries).toEqual([noteQuery, noteQuery]);
		restored.dispose();
	});

	it('G4: a restore whose join resets keeps the restored query for the next reconnect', async () => {
		const positioned = (seq: number) =>
			syncResponse(zero, {
				managerKey: 'cache-get-queried',
				scope: 'workspace-1',
				cursor: `c${seq}`,
				pos: ['e1', seq],
				changes: []
			});
		const stored = new InMemoryCache();
		const held = new Deferred<void>();
		let hold = false;
		const cache: CacheAdapter = {
			get: async (key) => {
				if (hold) {
					await held.promise;
				}
				return stored.get(key);
			},
			set: (key, value) => stored.set(key, value),
			del: (key) => stored.del(key)
		};
		const { transport, queries, create } = setup(() => positioned(1), cache);
		const first = create();
		await first.get({ query: { id: 'note-0' } });
		await vi.advanceTimersByTimeAsync(250);
		first.dispose();

		hold = true;
		const restored = create();
		await restored.connect();
		const restoring = restored.restore();
		transport.options?.onHead?.(['e2', 5]);
		held.resolve();
		await restoring;
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);
		expect(queries).toEqual([noteQuery, noteQuery]);

		transport.options?.onReconnect?.();
		await vi.advanceTimersByTimeAsync(0);
		expect(queries).toEqual([noteQuery, noteQuery, noteQuery]);
		restored.dispose();
	});

	it('G3: a query selected while its read is unsettled does not own the saved value', async () => {
		const unsettled = new Deferred<Response>();
		const { transport, queries, create } = setup((query) =>
			query === '{"id":"note-1"}' ? unsettled.promise : syncResponse(zero)
		);
		const first = create();
		await first.connect();
		await first.get({ query: { id: 'note-0' } });
		first.get({ query: { id: 'note-1' } });
		transport.emit({
			managerKey: 'cache-get-queried',
			scope: 'workspace-1',
			cursor: 'c2',
			changes: [{ type: 'itemUpdated', id: 'note-0', patch: { $set: { title: 'Changed' } } }]
		});
		await vi.advanceTimersByTimeAsync(250);
		first.dispose();

		const restored = create();
		await restored.restore();
		await restored.connect();
		transport.emit(resetEnvelope);
		await vi.advanceTimersByTimeAsync(0);
		expect(queries.at(-1)).toBe(noteQuery);
		restored.dispose();
	});
});

interface BlockedSave {
	readonly store: { dispose(): void };
	readonly firstWrite: Deferred;
	readonly writes: readonly unknown[];
}

function configureCacheQueryClient(cache: CacheAdapter): void {
	configureSync({
		cache: { adapter: cache },
		transport: new ManualTransport(),
		fetch: async (input) => {
			const query = new URL(input instanceof Request ? input.url : String(input)).searchParams.get('query');
			const parsed: unknown = JSON.parse(query ?? 'null');
			const status =
				typeof parsed === 'object' && parsed !== null && 'status' in parsed ? String(parsed.status) : '';
			return syncResponse({ items: [{ id: `${status}-1`, title: status }] });
		}
	});
}

function createQueriedStore(status: () => 'active' | 'all') {
	return createStore<QueriedCacheManager>({
		key: 'cache-query',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => 'http://sync.test/notes',
		query: () => ({ status: status() })
	});
}

function cacheWithSet(write: (value: CacheItem<unknown>) => Promise<void>): CacheAdapter {
	return {
		async get() {
			return undefined;
		},
		async set(_key, value) {
			await write(value as CacheItem<unknown>);
		},
		async del() {}
	};
}

function envelope(cursor: string, id: string): SyncEnvelope {
	return {
		managerKey: 'cache-resilience',
		scope: 'workspace-1',
		cursor,
		changes: [{ type: 'itemAdded', id, value: { id, title: id } }]
	};
}

function updateEnvelope(cursor: string, title: string): SyncEnvelope {
	return {
		managerKey: 'cache-resilience',
		scope: 'workspace-1',
		cursor,
		changes: [{ type: 'itemUpdated', id: 'note-0', value: { id: 'note-0', title } }]
	};
}

function cachedTitle(item: CacheItem<unknown> | undefined, id: string): string | undefined {
	if (!item || typeof item.value !== 'object' || item.value === null || !('baseItems' in item.value)) {
		return undefined;
	}
	const items = (
		item.value as {
			readonly baseItems?: readonly { readonly id?: string; readonly title?: string }[];
		}
	).baseItems;
	return items?.find((value) => value.id === id)?.title;
}
