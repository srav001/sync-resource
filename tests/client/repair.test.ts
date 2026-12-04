import { afterEach, beforeEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	resetSyncConfiguration,
	type ManagerTypeShape,
	type MethodType,
	type SyncEnvelope
} from '../../src/client/core.ts';
import { createRepairScheduler } from '../../src/client/repair.ts';
import { err, ok } from '../../src/shared/result.ts';
import { ManualTransport } from '../fixtures/clientRuntime.ts';
import { syncErrorResponse, syncResponse } from '../fixtures/responses.ts';
import { Deferred, InMemoryCache } from '../fixtures/syncSystem.ts';

beforeEach(() => {
	vi.useFakeTimers();
	vi.spyOn(Math, 'random').mockReturnValue(1);
});

afterEach(() => {
	vi.restoreAllMocks();
	vi.useRealTimers();
	resetSyncConfiguration();
});

describe('repair scheduler', () => {
	function schedulerWith(outcomes: readonly ('ok' | 'fail')[], keepsDebtWhenOk = false) {
		const state = { debt: true, runs: 0 };
		const scheduler = createRepairScheduler(
			() => state.debt,
			async () => {
				const outcome = outcomes[Math.min(state.runs, outcomes.length - 1)];
				state.runs += 1;
				if (outcome === 'ok') {
					state.debt = keepsDebtWhenOk;
					return ok(undefined);
				}
				return err('internal', 'read failed');
			}
		);
		return { scheduler, state };
	}

	it('runs one pass for a reported debt and none for further reports while it runs', async () => {
		const gate = new Deferred<void>();
		let runs = 0;
		let debt = true;
		const scheduler = createRepairScheduler(
			() => debt,
			async () => {
				runs += 1;
				await gate.promise;
				debt = false;
				return ok(undefined);
			}
		);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		scheduler.report();
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		expect(runs).toBe(1);
		gate.resolve();
		await vi.advanceTimersByTimeAsync(0);
		expect(runs).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
		scheduler.dispose();
	});

	it('answers an explicit repair with the pass that is running', async () => {
		const gate = new Deferred<void>();
		let runs = 0;
		const scheduler = createRepairScheduler(
			() => false,
			async () => {
				runs += 1;
				await gate.promise;
				return ok(undefined);
			}
		);
		const first = scheduler.now();
		const second = scheduler.now();
		expect(second).toBe(first);
		gate.resolve();
		expect((await first).isOk()).toBe(true);
		expect(runs).toBe(1);
		scheduler.dispose();
	});

	it('retries a failed pass on a doubling delay capped at 30 s', async () => {
		const { scheduler, state } = schedulerWith(['fail']);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		expect(state.runs).toBe(1);
		let expected = 1;
		for (const delay of [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]) {
			await vi.advanceTimersByTimeAsync(delay - 1);
			expect(state.runs).toBe(expected);
			await vi.advanceTimersByTimeAsync(1);
			expected += 1;
			expect(state.runs).toBe(expected);
		}
		scheduler.dispose();
	});

	it('spreads each retry between half and all of its delay', async () => {
		vi.mocked(Math.random).mockReturnValue(0);
		const { scheduler, state } = schedulerWith(['fail']);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(499);
		expect(state.runs).toBe(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(state.runs).toBe(2);
		scheduler.dispose();
	});

	it('starts the delay over once a pass ends with no debt', async () => {
		const { scheduler, state } = schedulerWith(['fail', 'fail', 'ok', 'fail', 'ok']);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(1_000);
		expect(state.runs).toBe(2);
		await vi.advanceTimersByTimeAsync(2_000);
		expect(state.runs).toBe(3);
		expect(state.debt).toBe(false);
		expect(vi.getTimerCount()).toBe(0);

		state.debt = true;
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		expect(state.runs).toBe(4);
		await vi.advanceTimersByTimeAsync(999);
		expect(state.runs).toBe(4);
		await vi.advanceTimersByTimeAsync(1);
		expect(state.runs).toBe(5);
		scheduler.dispose();
	});

	it('waits for the delay after a successful pass that leaves debt', async () => {
		const { scheduler, state } = schedulerWith(['ok'], true);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		expect(state.runs).toBe(1);
		await vi.advanceTimersByTimeAsync(999);
		expect(state.runs).toBe(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(state.runs).toBe(2);
		scheduler.dispose();
	});

	it('does not restart or reset a waiting retry when debt is reported again', async () => {
		const { scheduler, state } = schedulerWith(['fail']);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(500);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(499);
		expect(state.runs).toBe(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(state.runs).toBe(2);
		scheduler.dispose();
	});

	it('runs an explicit repair at once while a retry waits, and drops that retry timer', async () => {
		const { scheduler, state } = schedulerWith(['fail', 'ok']);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		expect(state.runs).toBe(1);
		const result = await scheduler.now();
		expect(result.isOk()).toBe(true);
		expect(state.runs).toBe(2);
		expect(vi.getTimerCount()).toBe(0);
		await vi.advanceTimersByTimeAsync(60_000);
		expect(state.runs).toBe(2);
		scheduler.dispose();
	});

	it('normalizes a thrown pass to an internal error', async () => {
		const scheduler = createRepairScheduler(
			() => false,
			async () => {
				throw new Error('repair failed');
			}
		);
		const result = await scheduler.now();
		expect(result.isErr()).toBe(true);
		if (result.isErr()) {
			expect(result.error.code).toBe('internal');
			expect(result.error.message).toBe('repair failed');
		}
		scheduler.dispose();
	});

	it('clears a waiting retry on dispose and refuses later work as disposed', async () => {
		const { scheduler, state } = schedulerWith(['fail']);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		expect(vi.getTimerCount()).toBe(1);
		scheduler.dispose();
		expect(vi.getTimerCount()).toBe(0);
		await vi.advanceTimersByTimeAsync(60_000);
		expect(state.runs).toBe(1);
		scheduler.report();
		const after = await scheduler.now();
		expect(after.isErr() && after.error.code).toBe('disposed');
		await vi.advanceTimersByTimeAsync(60_000);
		expect(state.runs).toBe(1);
	});

	it('does not schedule a retry for a pass that ends after dispose', async () => {
		const gate = new Deferred<void>();
		let runs = 0;
		const scheduler = createRepairScheduler(
			() => true,
			async () => {
				runs += 1;
				await gate.promise;
				return err('internal', 'read failed');
			}
		);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(0);
		scheduler.dispose();
		gate.resolve();
		await vi.advanceTimersByTimeAsync(60_000);
		expect(runs).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('does not run a pass that was queued and then disposed before it started', async () => {
		let runs = 0;
		const scheduler = createRepairScheduler(
			() => true,
			async () => {
				runs += 1;
				return ok(undefined);
			}
		);
		scheduler.report();
		scheduler.dispose();
		await vi.advanceTimersByTimeAsync(60_000);
		expect(runs).toBe(0);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('starts no pass for a report without debt', async () => {
		let runs = 0;
		const scheduler = createRepairScheduler(
			() => false,
			async () => {
				runs += 1;
				return ok(undefined);
			}
		);
		scheduler.report();
		await vi.advanceTimersByTimeAsync(60_000);
		expect(runs).toBe(0);
		scheduler.dispose();
	});
});

interface Row {
	readonly id: string;
	readonly text: string;
}

interface ListOnlyManager extends ManagerTypeShape {
	readonly key: 'repair-list-only';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<{ readonly tag: string }, never, { readonly items: readonly Row[] }>;
	};
}

interface GetListManager extends ManagerTypeShape {
	readonly key: 'repair-get-list';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly get: MethodType<never, never, Row>;
		readonly list: MethodType<{ readonly tag: string }, never, { readonly items: readonly Row[] }>;
	};
}

interface GetOnlyManager extends ManagerTypeShape {
	readonly key: 'repair-get-only';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly get: MethodType<never, never, Row | undefined>;
	};
}

interface NoQueryManager extends ManagerTypeShape {
	readonly key: 'repair-no-query';
	readonly params: { readonly workspaceId: string };
	readonly methods: { readonly list: MethodType<never, never, { readonly items: readonly Row[] }> };
}

const row = (text: string): Row => ({ id: 'a1', text });
const update = (key: string, cursor: string, change: SyncEnvelope['changes'][number]): SyncEnvelope => ({
	managerKey: key,
	scope: 'workspace-1',
	cursor,
	changes: [change]
});
const resetEnvelope = (key: string, cursor: string): SyncEnvelope => {
	const manifest = {
		scope: 'workspace-1',
		reason: 'retention_gap' as const,
		previousCursor: 'old',
		nextCursor: cursor
	};
	return { managerKey: key, scope: 'workspace-1', cursor, changes: [{ type: 'reset', manifest }], reset: manifest };
};
const append = (at: number, text: string) => ({ $append: { text: { at, text } } });
const tick = (ms = 0) => vi.advanceTimersByTimeAsync(ms);

interface Counts {
	get: number;
	list: number;
	byTag: Map<string, number>;
	// Each read as `method` plus its raw query parameter, in request order.
	requests: string[];
}

// Routes `get` and `list` reads of one store to `respond`, counting each; the store's own transport is manual.
function install(
	respond: (method: 'get' | 'list', tag: string | undefined, counts: Counts) => Response | Promise<Response>
) {
	const transport = new ManualTransport();
	const counts: Counts = { get: 0, list: 0, byTag: new Map(), requests: [] };
	const cache = new InMemoryCache();
	configureSync({
		cache: { adapter: cache },
		transport,
		fetch: async (input) => {
			const url = new URL(input instanceof Request ? input.url : String(input), 'http://sync.test');
			const method = url.pathname.split('/').at(-1) === 'get' ? 'get' : 'list';
			const query: unknown = JSON.parse(url.searchParams.get('query') ?? 'null');
			const tag = typeof query === 'object' && query !== null && 'tag' in query ? String(query.tag) : undefined;
			counts[method] += 1;
			counts.requests.push(`${method} ${url.searchParams.get('query') ?? ''}`);
			counts.byTag.set(tag ?? '', (counts.byTag.get(tag ?? '') ?? 0) + 1);
			return respond(method, tag, counts);
		}
	});
	return { transport, counts, cache };
}

describe('the get view is one explicit state', () => {
	it('H4a: a list-only store that has no page owes no get, whatever the stream sends for an item', async () => {
		const { transport, counts } = install(() => syncResponse({ items: [] }));
		const store = createStore<ListOnlyManager>({
			key: 'repair-list-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: 'a' })
		});
		await store.connect();
		transport.emit(update('repair-list-only', 'c1', { type: 'itemUpdated', id: 'a1', value: row('He') }));
		transport.emit(update('repair-list-only', 'c2', { type: 'itemUpdated', id: 'a1', patch: append(5, 'llo') }));
		await tick(5_000);
		expect(counts.get).toBe(0);
		expect(counts.list).toBe(0);
		expect(store.snapshot().data).toBeUndefined();
		store.dispose();
	});

	it('H4b: after a reset both views of a get+list store are read, and a get read does not repair the list', async () => {
		const listRead = new Deferred<Response>();
		const { transport, counts } = install((method) => {
			if (method === 'get') {
				return syncResponse(row('get'));
			}
			return counts.list === 1 ? syncResponse({ items: [row('list')] }) : listRead.promise;
		});
		const store = createStore<GetListManager>({
			key: 'repair-get-list',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: 'a' })
		});
		await store.hydrate();
		expect((await store.get()).isOk()).toBe(true);
		expect(store.data()).toEqual(row('get'));

		transport.emit(resetEnvelope('repair-get-list', 'c2'));
		await tick(0);
		// The get read finished while the list read is held: the list is still owed.
		expect(counts.get).toBe(2);
		expect(counts.list).toBe(2);
		expect(store.pages()[0]?.stale).toBe(true);
		listRead.resolve(syncResponse({ items: [row('list again')] }));
		await tick(0);
		expect(store.pages()[0]?.stale).toBe(false);
		expect(store.items()).toEqual([row('list again')]);
		store.dispose();
	});

	it('H4c: a get store whose loaded value is undefined re-reads after a reset', async () => {
		const { transport, counts } = install(() => syncResponse(undefined));
		const store = createStore<GetOnlyManager>({
			key: 'repair-get-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows'
		});
		expect((await store.hydrate()).isOk()).toBe(true);
		expect(store.data()).toBeUndefined();
		expect(counts.get).toBe(1);

		transport.emit(resetEnvelope('repair-get-only', 'c2'));
		await tick(0);
		expect(counts.get).toBe(2);
		store.dispose();
	});

	it('H4d: a get store that was never read owes nothing after a reset', async () => {
		const { transport, counts } = install(() => syncResponse(row('x')));
		const store = createStore<GetOnlyManager>({
			key: 'repair-get-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows'
		});
		await store.connect();
		transport.emit(resetEnvelope('repair-get-only', 'c2'));
		await tick(5_000);
		expect(counts.get).toBe(0);
		store.dispose();
	});

	it('H4e: a deleted get value is a known state and is not re-read', async () => {
		const { transport, counts } = install(() => syncResponse(row('x')));
		const store = createStore<GetOnlyManager>({
			key: 'repair-get-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows'
		});
		await store.hydrate();
		transport.emit(update('repair-get-only', 'c2', { type: 'itemDeleted', id: 'a1' }));
		await tick(5_000);
		expect(store.data()).toBeUndefined();
		expect(counts.get).toBe(1);
		store.dispose();
	});

	it('H4f: a patch gap on the held get value re-reads it', async () => {
		const { transport, counts } = install((_method, _tag, c) => syncResponse(row(c.get === 1 ? 'He' : 'Hello')));
		const store = createStore<GetOnlyManager>({
			key: 'repair-get-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows'
		});
		await store.hydrate();
		transport.emit(update('repair-get-only', 'c2', { type: 'itemUpdated', id: 'a1', patch: append(5, 'llo') }));
		await tick(0);
		expect(counts.get).toBe(2);
		expect(store.data()).toEqual(row('Hello'));
		store.dispose();
	});
});

describe('every stale family is repaired by its own read', () => {
	it('H1: a view switch while the active family repair read is in flight still installs the read rows', async () => {
		let active = 'a';
		const held = new Deferred<Response>();
		const { transport, counts } = install((_method, tag) => {
			if (tag === 'a' && (counts.byTag.get('a') ?? 0) === 2) {
				return held.promise;
			}
			const reread = (counts.byTag.get(tag ?? '') ?? 0) > 1;
			return syncResponse({ items: [row(`${tag}${reread ? ' again' : ''}`)] });
		});
		const store = createStore<ListOnlyManager>({
			key: 'repair-list-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: active })
		});
		await store.hydrate();
		expect((await store.list({ tag: 'b' }).refresh()).isOk()).toBe(true);

		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		expect(counts.byTag.get('a')).toBe(2);
		const result = store.repair();

		active = 'b';
		expect((await store.refresh()).isOk()).toBe(true);
		held.resolve(syncResponse({ items: [row('a again')] }));
		const outcome = await result;

		const familyA = store.list({ tag: 'a' });
		expect(familyA.pages()[0]?.stale).toBe(false);
		expect(familyA.items()).toEqual([row('a again')]);
		expect(store.list({ tag: 'b' }).pages()[0]?.stale).toBe(false);
		expect(outcome.isOk()).toBe(true);
		store.dispose();
	});

	it('answers repair() with a conflict when a view went stale again during the pass, and the scheduler retries it', async () => {
		const held = new Deferred<Response>();
		const { transport, counts } = install(() =>
			counts.list === 2 ? held.promise : syncResponse({ items: [row(counts.list === 1 ? 'He' : 'Hello')] })
		);
		const store = createStore<ListOnlyManager>({
			key: 'repair-list-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: 'a' })
		});
		await store.hydrate();
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		const result = store.repair();
		transport.emit(update('repair-list-only', 'c3', { type: 'itemUpdated', id: 'a1', patch: append(99, 'x') }));
		held.resolve(syncResponse({ items: [row('Hel')] }));
		const outcome = await result;
		expect(outcome.isErr()).toBe(true);
		if (outcome.isErr()) {
			expect(outcome.error.code).toBe('conflict');
		}
		expect(store.pages()[0]?.stale).toBe(true);

		await tick(1_000);
		expect(counts.list).toBe(3);
		expect(store.pages()[0]?.stale).toBe(false);
		expect(store.items()).toEqual([row('Hello')]);
		store.dispose();
	});

	it('answers repair() with the error of a failed read', async () => {
		const { transport, counts } = install(() =>
			counts.list === 1 ? syncResponse({ items: [row('He')] }) : syncErrorResponse('down')
		);
		const store = createStore<ListOnlyManager>({
			key: 'repair-list-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: 'a' })
		});
		await store.hydrate();
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		const outcome = await store.repair();
		expect(outcome.isErr() && outcome.error.message).toBe('down');
		store.dispose();
	});
});

describe('a list without a query', () => {
	it('keeps every loaded page in the one family a cursor page and a repair read both address', async () => {
		const { transport, counts } = install((_method, _tag, c) =>
			c.list === 1
				? syncResponse({ items: [row('first')], pageCursor: 'page-2' })
				: syncResponse({ items: [{ id: 'a2', text: c.list === 2 ? 'second' : 'again' }] })
		);
		const store = createStore<NoQueryManager>({
			key: 'repair-no-query',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => undefined
		});
		await store.hydrate();
		await store.loadMore();
		expect(store.pages()).toHaveLength(2);
		expect(store.items().map((item) => item.id)).toEqual(['a1', 'a2']);

		transport.emit(resetEnvelope('repair-no-query', 'c2'));
		await tick(0);
		expect(counts.list).toBe(3);
		expect(store.pages()).toHaveLength(1);
		expect(store.pages()[0]?.stale).toBe(false);
		expect(store.items().map((item) => item.id)).toEqual(['a2']);
		store.dispose();
	});
});

describe('the repair scheduler of a store follows its debt', () => {
	function listStore(respond: (counts: Counts) => Response | Promise<Response>) {
		const installed = install((_method, _tag, counts) => respond(counts));
		const store = createStore<ListOnlyManager>({
			key: 'repair-list-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: 'a' })
		});
		return { store, ...installed };
	}

	it('S4a: ordinary envelopes arriving during successful slow repair reads do not keep re-queuing the repair', async () => {
		const installed = install((_method, _tag, counts) => {
			if (counts.list === 1) {
				return syncResponse({ items: [row('He')] });
			}
			return new Promise<Response>((resolve) =>
				setTimeout(() => resolve(syncResponse({ items: [row('He')] })), 150)
			);
		});
		const store = createStore<ListOnlyManager>({
			key: 'repair-list-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: 'a' })
		});
		const { transport, counts, cache } = installed;
		await store.hydrate();
		await tick(250);
		expect(cache.writes).toHaveLength(1);
		expect(counts.list).toBe(1);

		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		for (let index = 0; index < 20; index += 1) {
			await tick(100);
			transport.emit(
				update('repair-list-only', `u${index}`, {
					type: 'itemUpdated',
					id: 'a1',
					patch: { $set: { text: `T${index}` } }
				})
			);
		}
		expect(counts.list - 1).toBeLessThanOrEqual(2);
		expect(cache.writes.length).toBeGreaterThanOrEqual(2);
		await tick(5_000);
		store.dispose();
	});

	it('S4b: with a permanently failing endpoint the read rate follows the backoff, not the envelope rate', async () => {
		const { store, transport, counts } = listStore((c) =>
			c.list === 1 ? syncResponse({ items: [row('He')] }) : syncErrorResponse('down')
		);
		await store.hydrate();
		await tick(250);
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		for (let index = 0; index < 100; index += 1) {
			transport.emit(
				update('repair-list-only', `u${index}`, {
					type: 'itemUpdated',
					id: 'a1',
					patch: { $set: { text: `T${index}` } }
				})
			);
			await tick(0);
		}
		expect(counts.list - 1).toBe(1);

		let expected = 1;
		for (const delay of [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]) {
			await tick(delay - 1);
			expect(counts.list - 1).toBe(expected);
			await tick(1);
			expected += 1;
			expect(counts.list - 1).toBe(expected);
		}
		store.dispose();
	});

	it('retries a failed repair read by timer on a quiet connection until the view converges', async () => {
		const { store, transport, counts } = listStore((c) =>
			c.list === 2 || c.list === 3
				? syncErrorResponse('down')
				: syncResponse({ items: [row(c.list === 1 ? 'He' : 'Hello')] })
		);
		await store.hydrate();
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		expect(counts.list).toBe(2);
		expect(store.pages()[0]?.stale).toBe(true);
		await tick(1_000);
		expect(counts.list).toBe(3);
		await tick(2_000);
		expect(counts.list).toBe(4);
		expect(store.pages()[0]?.stale).toBe(false);
		expect(store.items()).toEqual([row('Hello')]);
		expect(store.error()).toBeNull();
		await tick(120_000);
		expect(counts.list).toBe(4);
		store.dispose();
	});

	it('runs an explicit repair at once while a retry waits', async () => {
		const { store, transport, counts } = listStore((c) =>
			c.list === 2 ? syncErrorResponse('down') : syncResponse({ items: [row(c.list === 1 ? 'He' : 'Hello')] })
		);
		await store.hydrate();
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		expect(counts.list).toBe(2);
		const outcome = await store.repair();
		expect(outcome.isOk()).toBe(true);
		expect(counts.list).toBe(3);
		await tick(120_000);
		expect(counts.list).toBe(3);
		store.dispose();
	});

	it('reads nothing after the store is disposed while a retry waits', async () => {
		const { store, transport, counts } = listStore((c) =>
			c.list === 1 ? syncResponse({ items: [row('He')] }) : syncErrorResponse('down')
		);
		await store.hydrate();
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		expect(counts.list).toBe(2);
		store.dispose();
		await tick(120_000);
		expect(counts.list).toBe(2);
	});

	it('repairs a gap that arrives during a read when that read ends', async () => {
		const held = new Deferred<Response>();
		const { store, transport, counts } = listStore((c) =>
			c.list === 1
				? syncResponse({ items: [row('He')] })
				: c.list === 2
					? held.promise
					: syncResponse({ items: [row('Hello')] })
		);
		await store.hydrate();
		const refreshing = store.refresh();
		await tick(0);
		expect(counts.list).toBe(2);
		transport.emit(update('repair-list-only', 'c2', { type: 'itemUpdated', id: 'a1', patch: append(5, 'llo') }));
		held.resolve(syncResponse({ items: [row('He')] }));
		await refreshing;
		await tick(0);
		expect(counts.list).toBe(3);
		expect(store.items()).toEqual([row('Hello')]);
		store.dispose();
	});

	it('does not read for an ordinary envelope when no view is stale', async () => {
		const { store, transport, counts } = listStore(() => syncResponse({ items: [row('He')] }));
		await store.hydrate();
		for (let index = 0; index < 5; index += 1) {
			transport.emit(
				update('repair-list-only', `u${index}`, {
					type: 'itemUpdated',
					id: 'a1',
					patch: { $set: { text: `T${index}` } }
				})
			);
		}
		await tick(60_000);
		expect(counts.list).toBe(1);
		store.dispose();
	});
});

const resetManifest = (cursor: string) => ({
	scope: 'workspace-1',
	reason: 'retention_gap' as const,
	previousCursor: 'old',
	nextCursor: cursor
});
const resetChangeOnly = (key: string, cursor: string): SyncEnvelope => ({
	managerKey: key,
	scope: 'workspace-1',
	cursor,
	changes: [{ type: 'reset', manifest: resetManifest(cursor) }]
});
const resetManifestOnly = (key: string, cursor: string): SyncEnvelope => ({
	managerKey: key,
	scope: 'workspace-1',
	cursor,
	changes: [],
	reset: resetManifest(cursor)
});

function tagStore(
	respond: (counts: Counts, tag: string | undefined) => Response | Promise<Response>,
	query: () => { readonly tag: string }
) {
	const installed = install((_method, tag, counts) => respond(counts, tag));
	const store = createStore<ListOnlyManager>({
		key: 'repair-list-only',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => 'http://sync.test/rows',
		query
	});
	return { store, ...installed };
}

describe('a reset has one outcome whichever way the envelope carries it', () => {
	it('R1: a reset change without the manifest marks the views stale and is repaired', async () => {
		const { store, transport, counts } = tagStore(
			(c) => syncResponse({ items: [row(c.list === 1 ? 'He' : 'Hello')] }),
			() => ({ tag: 'a' })
		);
		await store.hydrate();
		transport.emit(resetChangeOnly('repair-list-only', 'c2'));
		await tick(0);
		expect(counts.list).toBe(2);
		expect(store.pages()[0]?.stale).toBe(false);
		expect(store.items()).toEqual([row('Hello')]);
		store.dispose();
	});

	it('R2: a reset manifest without a change is applied and repaired', async () => {
		const { store, transport, counts } = tagStore(
			(c) => syncResponse({ items: [row(c.list === 1 ? 'He' : 'Hello')] }),
			() => ({ tag: 'a' })
		);
		await store.hydrate();
		transport.emit(resetManifestOnly('repair-list-only', 'c2'));
		await tick(0);
		expect(counts.list).toBe(2);
		expect(store.items()).toEqual([row('Hello')]);
		store.dispose();
	});
});

describe('state and scheduling are complete before any listener runs', () => {
	const gapEnvelope = update('repair-list-only', 'c2', { type: 'itemUpdated', id: 'a1', patch: append(5, 'llo') });

	it('L1: a page listener that throws on a gap does not lose its debt', async () => {
		const { store, transport, counts } = tagStore(
			(c) => syncResponse({ items: [row(c.list === 1 ? 'He' : 'Hello')] }),
			() => ({ tag: 'a' })
		);
		await store.hydrate();
		let thrown = false;
		store.on.pages(() => {
			if (!thrown) {
				thrown = true;
				throw new Error('listener');
			}
		});
		expect(() => transport.emit(gapEnvelope)).toThrow('listener');
		await tick(0);
		expect(counts.list).toBe(2);
		expect(store.items()).toEqual([row('Hello')]);
		store.dispose();
	});

	it('L2: a refreshing listener that throws does not leave the store refreshing', async () => {
		const { store, transport } = tagStore(
			(c) => syncResponse({ items: [row(c.list === 1 ? 'He' : 'Hello')] }),
			() => ({ tag: 'a' })
		);
		await store.hydrate();
		store.on.refreshing((refreshing) => {
			if (refreshing) {
				throw new Error('listener');
			}
		});
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		expect(store.isRefreshing()).toBe(false);
		store.dispose();
	});

	it('L3: a listener that delivers a reset as the pass ends turns the answer into a conflict', async () => {
		const { store, transport, counts } = tagStore(
			(c) => syncResponse({ items: [row(c.list === 1 ? 'He' : 'Hello')] }),
			() => ({ tag: 'a' })
		);
		await store.hydrate();
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		let delivered = false;
		store.on.refreshing((refreshing) => {
			if (!refreshing && !delivered) {
				delivered = true;
				transport.emit(resetEnvelope('repair-list-only', 'c3'));
			}
		});
		const outcome = await store.repair();
		expect(outcome.isErr() && outcome.error.code).toBe('conflict');
		expect(store.pages()[0]?.stale).toBe(true);
		await tick(1_000);
		expect(counts.list).toBe(3);
		expect(store.pages()[0]?.stale).toBe(false);
		store.dispose();
	});
});

describe('a read installs into the family it addresses', () => {
	it('F1: a repair that joined a refresh of a family keeps its result when the view switches away meanwhile', async () => {
		let active = 'a';
		const held = new Deferred<Response>();
		const { store, transport, counts } = tagStore(
			(_counts, tag) => {
				if (tag === 'a' && counts.byTag.get('a') === 2) {
					return held.promise;
				}
				return syncResponse({ items: [{ id: `${tag}1`, text: `list ${counts.list}` }] });
			},
			() => ({ tag: active })
		);
		await store.hydrate();

		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		const refreshing = store.refresh();
		await tick(0);
		// The repair pass joined the refresh: one request for a, held.
		expect(counts.byTag.get('a')).toBe(2);

		active = 'b';
		expect((await store.refresh()).isOk()).toBe(true);
		held.resolve(syncResponse({ items: [row('a again')] }));
		expect((await refreshing).isOk()).toBe(true);
		await tick(0);

		const familyA = store.list({ tag: 'a' });
		expect(familyA.pages()[0]?.stale).toBe(false);
		expect(familyA.items()).toEqual([row('a again')]);
		expect(counts.byTag.get('a')).toBe(2);
		expect(store.items()).toEqual([{ id: 'b1', text: 'list 3' }]);
		store.dispose();
	});

	it('F2: a loadMore answer that arrives after the first page was replaced installs nothing and conflicts', async () => {
		const held = new Deferred<Response>();
		const installed = install((_method, _tag, counts) => {
			if (counts.list === 1) {
				return syncResponse({ items: [row('first')], pageCursor: 'p2' });
			}
			return counts.list === 2
				? held.promise
				: syncResponse({ items: [{ id: 'a3', text: 'new first' }], pageCursor: 'p9' });
		});
		const store = createStore<NoQueryManager>({
			key: 'repair-no-query',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => undefined
		});
		await store.hydrate();
		const loading = store.loadMore();
		await tick(0);
		expect(installed.counts.list).toBe(2);

		installed.transport.emit(resetEnvelope('repair-no-query', 'c2'));
		await tick(0);
		expect(installed.counts.list).toBe(3);
		expect(store.pages().map((page) => page.cursorOut)).toEqual(['p9']);

		held.resolve(syncResponse({ items: [{ id: 'a2', text: 'old second' }], pageCursor: 'p3' }));
		const answer = await loading;
		expect(answer.isErr() && answer.error.code).toBe('conflict');
		expect(store.pages().map((page) => page.cursorOut)).toEqual(['p9']);
		expect(store.items().map((item) => item.id)).toEqual(['a3']);
		store.dispose();
	});
});

interface OptionalQueryManager extends ManagerTypeShape {
	readonly key: 'repair-optional-query';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<{ readonly tag?: string }, never, { readonly items: readonly Row[] }>;
	};
}

describe('an empty query object is a query, an absent query is none', () => {
	it('Q1: a store whose query is {} reads, pages and repairs with {}', async () => {
		const { transport, counts } = install((_method, _tag, c) =>
			c.list === 1
				? syncResponse({ items: [row('first')], pageCursor: 'page-2' })
				: syncResponse({ items: [{ id: 'a2', text: `read ${c.list}` }] })
		);
		const store = createStore<OptionalQueryManager>({
			key: 'repair-optional-query',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({})
		});
		await store.hydrate();
		await store.loadMore();
		expect(store.pages()).toHaveLength(2);

		transport.emit(resetEnvelope('repair-optional-query', 'c2'));
		await tick(0);
		expect(counts.requests).toEqual(['list {}', 'list {"cursor":"page-2"}', 'list {}']);
		expect(store.pages()).toHaveLength(1);
		expect(store.pages()[0]?.stale).toBe(false);
		store.dispose();
	});
});

describe('disposal stops repair work', () => {
	it('D1: a pass queued by a reset does not read when a listener disposes the store first', async () => {
		const { store, transport, counts } = tagStore(
			() => syncResponse({ items: [row('He')] }),
			() => ({ tag: 'a' })
		);
		await store.hydrate();
		store.on.pages(() => store.dispose());
		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(60_000);
		expect(counts.list).toBe(1);
	});

	it('D2: a pass over several families starts no further read once the store is disposed', async () => {
		const held = new Deferred<Response>();
		const { store, transport, counts } = tagStore(
			() => (counts.list === 3 ? held.promise : syncResponse({ items: [row('x')] })),
			() => ({ tag: 'a' })
		);
		await store.hydrate();
		await store.list({ tag: 'b' }).refresh();
		expect(counts.list).toBe(2);

		transport.emit(resetEnvelope('repair-list-only', 'c2'));
		await tick(0);
		expect(counts.list).toBe(3);
		store.dispose();
		held.resolve(syncResponse({ items: [row('late')] }));
		await tick(60_000);
		expect(counts.list).toBe(3);
	});

	it('D3: a restored snapshot that holds a stale page is repaired once the store connects', async () => {
		const installed = install(() => syncResponse({ items: [row('Fresh')] }));
		const source = createStore<ListOnlyManager>({
			key: 'repair-list-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: 'a' })
		});
		await source.hydrate();
		await tick(250);
		source.dispose();
		const key = installed.cache.writes[0] ?? '';
		const saved = installed.cache.peek<{ families: { pages: { stale: boolean }[] }[] }>(key);
		await installed.cache.set(key, {
			expiry: Number.MAX_SAFE_INTEGER,
			value: {
				...saved?.value,
				families: saved?.value.families.map((family) => ({
					...family,
					pages: family.pages.map((current) => ({ ...current, stale: true }))
				}))
			}
		});

		const restored = createStore<ListOnlyManager>({
			key: 'repair-list-only',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/rows',
			query: () => ({ tag: 'a' })
		});
		await restored.restore();
		await tick(5_000);
		expect(installed.counts.list).toBe(1);
		expect(restored.pages()[0]?.stale).toBe(true);

		await restored.connect();
		await tick(0);
		expect(installed.counts.list).toBe(2);
		expect(restored.pages()[0]?.stale).toBe(false);
		restored.dispose();
	});
});
