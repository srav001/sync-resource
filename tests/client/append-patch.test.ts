import { afterEach, beforeEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	resetSyncConfiguration,
	type ManagerTypeShape,
	type MethodType,
	type SyncEnvelope
} from '../../src/client/core.ts';
import { ManualTransport, noopCache } from '../fixtures/clientRuntime.ts';
import { syncResponse } from '../fixtures/responses.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

interface Answer {
	readonly id: string;
	readonly text: string;
	readonly title: string;
	readonly meta: { readonly tag: string };
}

interface AnswerListManager extends ManagerTypeShape {
	readonly key: 'append-list';
	readonly params: { readonly workspaceId: string };
	readonly methods: { readonly list: MethodType<never, never, { readonly items: readonly Answer[] }> };
}

interface AnswerQueryManager extends ManagerTypeShape {
	readonly key: 'append-query';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<{ readonly tag: string }, never, { readonly items: readonly Answer[] }>;
	};
}

interface AnswerHybridManager extends ManagerTypeShape {
	readonly key: 'append-hybrid';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly get: MethodType<never, never, Answer>;
		readonly list: MethodType<never, never, { readonly items: readonly Answer[] }>;
	};
}

interface AnswerGetManager extends ManagerTypeShape {
	readonly key: 'append-get';
	readonly params: { readonly workspaceId: string };
	readonly methods: { readonly get: MethodType<never, never, Answer> };
}

beforeEach(() => {
	vi.useFakeTimers();
});

afterEach(() => {
	vi.useRealTimers();
	resetSyncConfiguration();
});

const answer = (text: string, title = 'Title'): Answer => ({ id: 'a1', text, title, meta: { tag: 'x' } });

const patchEnvelope = (managerKey: string, cursor: string, patch: unknown, id = 'a1'): SyncEnvelope => ({
	managerKey,
	scope: 'workspace-1',
	cursor,
	changes: [{ type: 'itemUpdated', id, patch }]
});

const append = (at: number, text: string, extra: object = {}, path = 'text') => ({
	$append: { [path]: { at, text } },
	...extra
});

const downResponse = () => Response.json({ isOk: false, isError: true, error: { code: 'internal', message: 'down' } });

function queryTag(input: RequestInfo | URL): unknown {
	const query = new URL(input instanceof Request ? input.url : String(input)).searchParams.get('query');
	const parsed: unknown = JSON.parse(query ?? 'null');
	return typeof parsed === 'object' && parsed !== null && 'tag' in parsed ? parsed.tag : undefined;
}

function listHarness(respond: (read: number) => Response | Promise<Response>) {
	const transport = new ManualTransport();
	const reads = { count: 0 };
	configureSync({
		cache: { adapter: noopCache },
		transport,
		fetch: async () => {
			reads.count += 1;
			return respond(reads.count);
		}
	});
	const store = createStore<AnswerListManager>({
		key: 'append-list',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => 'http://sync.test/answers',
		query: () => undefined
	});
	const emit = (cursor: string, patch: unknown, id?: string) =>
		transport.emit(patchEnvelope('append-list', cursor, patch, id));
	return { store, reads, emit, transport };
}

const listResponse = (...items: Answer[]) => syncResponse({ items });

describe('text append patches', () => {
	it('extends a list item text in order, applying $set and sharing like a $set patch and adding no $append key', async () => {
		const { store, reads, emit } = listHarness(() => listResponse(answer('Hel')));
		await store.hydrate();
		const before = store.items()[0];
		expect(before).toBeDefined();

		emit('c1', append(3, 'lo', { $set: { title: 'New' } }));
		emit('c2', append(5, ' world'));

		expect(store.items()[0]).toEqual(answer('Hello world', 'New'));
		expect(store.items()[0]?.meta).toBe(before?.meta);
		expect(reads.count).toBe(1);
		store.dispose();
	});

	it('leaves the text unchanged for a repeated append and adds only the missing part of an overlap', async () => {
		const { store, reads, emit } = listHarness(() => listResponse(answer('Hello')));
		await store.hydrate();

		emit('c1', append(0, 'Hello'));
		emit('c2', append(2, 'llo'));
		expect(store.items()[0]?.text).toBe('Hello');

		emit('c3', append(3, 'lo world'));
		expect(store.items()[0]?.text).toBe('Hello world');
		await vi.advanceTimersByTimeAsync(0);
		expect(reads.count).toBe(1);
		store.dispose();
	});

	it('applies nothing for a gap and refetches once, then continues from the refetched text', async () => {
		const { store, reads, emit } = listHarness((read) =>
			listResponse(read === 1 ? answer('He') : answer('Hello wor'))
		);
		await store.hydrate();

		emit('c1', append(5, ' world', { $set: { title: 'New' } }));
		emit('c2', append(11, '!'));
		expect(store.items()[0]).toMatchObject({ text: 'He', title: 'Title' });

		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);
		expect(reads.count).toBe(2);
		expect(store.items()[0]).toMatchObject({ text: 'Hello wor', title: 'Title' });

		emit('c3', append(9, 'ld'));
		expect(store.items()[0]?.text).toBe('Hello world');
		await vi.advanceTimersByTimeAsync(0);
		expect(reads.count).toBe(2);
		store.dispose();
	});

	it('costs no extra fetch when appends that are gaps against the old state arrive during a read', async () => {
		const snapshot = new Deferred<Response>();
		const { store, reads, emit } = listHarness((read) =>
			read === 1 ? listResponse(answer('He')) : snapshot.promise
		);
		await store.hydrate();

		const refreshing = store.refresh();
		emit('c1', append(5, ' wor'));
		emit('c2', append(9, 'ld'));
		expect(store.items()[0]?.text).toBe('He');

		snapshot.resolve(listResponse(answer('Hello wor')));
		await refreshing;
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);

		expect(store.items()[0]?.text).toBe('Hello world');
		expect(reads.count).toBe(2);
		store.dispose();
	});

	it('refetches when a read response still leaves a gap after its envelopes are re-applied', async () => {
		const snapshot = new Deferred<Response>();
		const { store, reads, emit } = listHarness((read) =>
			read === 1
				? listResponse(answer('He'))
				: read === 2
					? snapshot.promise
					: listResponse(answer('Hello world'))
		);
		await store.hydrate();

		const refreshing = store.refresh();
		emit('c1', append(5, ' world'));
		snapshot.resolve(listResponse(answer('Hel')));
		await refreshing;
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);

		expect(reads.count).toBe(3);
		expect(store.items()[0]?.text).toBe('Hello world');
		store.dispose();
	});

	it('repairs once a gap seen during a read that fails', async () => {
		const failing = new Deferred<Response>();
		const { store, reads, emit } = listHarness((read) =>
			read === 1 ? listResponse(answer('He')) : read === 2 ? failing.promise : listResponse(answer('Hello wor'))
		);
		await store.hydrate();

		const refreshing = store.refresh();
		emit('c1', append(5, ' wor'));
		failing.resolve(downResponse());
		await refreshing;
		await vi.advanceTimersByTimeAsync(1000);

		expect(reads.count).toBe(3);
		expect(store.items()[0]?.text).toBe('Hello wor');
		store.dispose();
	});

	it('retries a repair that fails after a gap seen during a failed read on a timer, not on the next envelope', async () => {
		const failing = new Deferred<Response>();
		const { store, reads, emit } = listHarness((read) =>
			read === 1
				? listResponse(answer('He'))
				: read === 2
					? failing.promise
					: read === 3
						? downResponse()
						: listResponse(answer('Hello wor'))
		);
		await store.hydrate();

		const refreshing = store.refresh();
		emit('c1', append(5, ' wor'));
		failing.resolve(downResponse());
		await refreshing;
		await vi.advanceTimersByTimeAsync(0);
		expect(reads.count).toBe(3);
		expect(store.items()[0]?.text).toBe('He');

		await vi.advanceTimersByTimeAsync(1000);
		expect(reads.count).toBe(4);
		expect(store.items()[0]?.text).toBe('Hello wor');
		store.dispose();
	});

	it('repairs a gap seen during a failed read when a read started after it settles first', async () => {
		const failing = new Deferred<Response>();
		const { store, reads, emit } = listHarness((read) =>
			read === 1
				? syncResponse({ items: [answer('He')], pageCursor: 'page-2' })
				: read === 2
					? failing.promise
					: read === 3
						? syncResponse({ items: [{ ...answer('older'), id: 'a2' }] })
						: listResponse(answer('Hello wor'))
		);
		await store.hydrate();

		const refreshing = store.refresh();
		emit('c1', append(5, ' wor'));
		await store.loadMore();
		failing.resolve(downResponse());
		await refreshing;
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);

		expect(reads.count).toBe(4);
		expect(store.items()[0]?.text).toBe('Hello wor');
		store.dispose();
	});

	it('ignores an append past the start for an item the store does not hold and fetches nothing', async () => {
		const { store, reads, emit } = listHarness(() => listResponse(answer('He')));
		await store.hydrate();

		emit('c1', append(3, 'x'), 'other');
		await vi.advanceTimersByTimeAsync(0);

		expect(store.items()).toEqual([answer('He')]);
		expect(reads.count).toBe(1);
		store.dispose();
	});

	it('ignores an append whose offset is negative, fractional or not a safe integer, and fetches nothing', async () => {
		const { store, reads, emit } = listHarness(() => listResponse(answer('He')));
		await store.hydrate();

		emit('c1', append(-1, 'abcdef'));
		emit('c2', append(1.5, 'abcdef'));
		emit('c3', append(2 ** 53, 'abcdef'));
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);

		expect(store.items()[0]).toEqual(answer('He'));
		expect(reads.count).toBe(1);
		store.dispose();
	});

	it.each([
		{ overlap: 'the same path', patch: append(2, 'llo', { $set: { text: 'Replaced' } }) },
		{ overlap: 'the same path unset', patch: append(2, 'llo', { $unset: ['text'] }) },
		{
			overlap: 'a parent path',
			patch: append(1, 'yz', { $set: { meta: { tag: 'He', other: 1 } } }, 'meta.tag')
		},
		{ overlap: 'a parent path unset', patch: append(1, 'yz', { $unset: ['meta'] }, 'meta.tag') },
		{ overlap: 'a child path', patch: append(1, 'yz', { $set: { 'meta.tag.part': 1 } }, 'meta.tag') }
	])('applies nothing and refetches for an append that overlaps $overlap in the same patch', async ({ patch }) => {
		const { store, reads, emit } = listHarness((read) => listResponse(read === 1 ? answer('He') : answer('Fresh')));
		await store.hydrate();

		emit('c1', patch);
		expect(store.items()[0]).toEqual(answer('He'));
		await vi.advanceTimersByTimeAsync(1000);

		expect(reads.count).toBe(2);
		expect(store.items()[0]?.text).toBe('Fresh');
		store.dispose();
	});

	it('applies a patch whose $set path only shares a name prefix with the $append path', async () => {
		const { store, reads, emit } = listHarness(() => listResponse(answer('He')));
		await store.hydrate();

		emit('c1', append(1, 'yz', { $set: { 'meta.tagx': 'y' } }, 'meta.tag'));

		expect(store.items()[0]?.meta).toEqual({ tag: 'xyz', tagx: 'y' });
		await vi.advanceTimersByTimeAsync(1000);
		expect(reads.count).toBe(1);
		store.dispose();
	});

	it('tells page listeners about the pages a gap marks stale', async () => {
		const { store, emit } = listHarness(() => listResponse(answer('He')));
		await store.hydrate();
		const seen: boolean[][] = [];
		store.on.pages((pages) => seen.push(pages.map((page) => page.stale)));

		emit('c1', append(5, ' world'));

		expect(seen).toEqual([[true]]);
		store.dispose();
	});

	it('does not repair for an unrelated update while a read in flight can settle the gap', async () => {
		const more = new Deferred<Response>();
		const { store, reads, emit, transport } = listHarness((read) =>
			read === 1
				? syncResponse({ items: [answer('He')], pageCursor: 'page-2' })
				: read === 2
					? more.promise
					: listResponse(answer('Hello wor'))
		);
		await store.hydrate();

		const loading = store.loadMore();
		emit('c1', append(5, ' wor'));
		transport.emit({
			managerKey: 'append-list',
			scope: 'workspace-1',
			cursor: 'c2',
			changes: [{ type: 'itemUpdated', id: 'a9', value: { ...answer('unrelated'), id: 'a9' } }]
		});
		await vi.advanceTimersByTimeAsync(1000);
		expect(reads.count).toBe(2);

		more.resolve(syncResponse({ items: [{ ...answer('older'), id: 'a2' }] }));
		await loading;
		await vi.advanceTimersByTimeAsync(1000);

		expect(reads.count).toBe(3);
		expect(store.items()[0]?.text).toBe('Hello wor');
		store.dispose();
	});

	describe('with several query families', () => {
		const defaultHolders: Record<string, Answer> = {
			first: { ...answer('Other'), id: 'a2' },
			second: answer('He'),
			other: { ...answer('Other'), id: 'a3' }
		};

		interface FamilyOptions {
			readonly holders?: Record<string, Answer>;
			// Settles a read of a family; a gated read waits for the returned promise.
			readonly gate?: (tag: string, read: number) => Promise<void> | undefined;
		}

		async function familyHarness({ holders = defaultHolders, gate }: FamilyOptions = {}) {
			const transport = new ManualTransport();
			const reads: Record<string, number> = { first: 0, second: 0, other: 0 };
			const down = new Set<string>();
			const view = { tag: 'first' };
			configureSync({
				cache: { adapter: noopCache },
				transport,
				fetch: async (input) => {
					const tag = String(queryTag(input));
					reads[tag] = (reads[tag] ?? 0) + 1;
					await gate?.(tag, reads[tag] ?? 0);
					if (down.has(tag)) {
						return downResponse();
					}
					return syncResponse({
						items: [tag === 'second' && reads[tag] > 1 ? answer('Hello wor') : holders[tag]]
					});
				}
			});
			const store = createStore<AnswerQueryManager>({
				key: 'append-query',
				params: { workspaceId: 'workspace-1' },
				getUrl: () => 'http://sync.test/answers',
				query: () => ({ tag: view.tag })
			});
			await store.hydrate();
			await store.list({ tag: 'second' }).refresh();
			await store.list({ tag: 'other' }).refresh();
			return { store, transport, reads, down, view };
		}

		const staleOf = (store: Awaited<ReturnType<typeof familyHarness>>['store'], tag: string) =>
			store
				.list({ tag })
				.pages()
				.map((page) => page.stale);

		it('marks only the pages of the families that hold the item stale when an append is a gap, and refreshes the inactive one', async () => {
			const { store, transport } = await familyHarness();
			const seen: number[] = [];
			store.on.pages(() => seen.push(seen.length));

			transport.emit(patchEnvelope('append-query', 'c1', append(5, ' world')));

			expect(staleOf(store, 'first')).toEqual([false]);
			expect(staleOf(store, 'second')).toEqual([true]);
			expect(staleOf(store, 'other')).toEqual([false]);
			expect(seen).toHaveLength(1);
			await vi.advanceTimersByTimeAsync(1000);

			expect(store.list({ tag: 'second' }).items()[0]?.text).toBe('Hello wor');
			expect(staleOf(store, 'second')).toEqual([false]);
			expect((await store.repair()).isOk()).toBe(true);
			store.dispose();
		});

		it('tries every family a reset left stale although an earlier one fails, returns the first failure, and retries the failed one on a timer', async () => {
			const { store, transport, reads, down } = await familyHarness();
			const staleTags = () => ['first', 'second', 'other'].filter((tag) => staleOf(store, tag).includes(true));

			down.add('second');
			const manifest = { scope: 'workspace-1', reason: 'manual' as const, previousCursor: 'a', nextCursor: 'c1' };
			transport.emit({
				managerKey: 'append-query',
				scope: 'workspace-1',
				cursor: 'c1',
				changes: [{ type: 'reset', manifest }],
				reset: manifest
			});
			const result = await store.repair();
			expect(result.isErr() ? result.error.message : 'repaired').toBe('down');
			expect(reads).toEqual({ first: 2, second: 2, other: 2 });
			expect(staleTags()).toEqual(['second']);

			down.delete('second');
			await vi.advanceTimersByTimeAsync(1000);

			expect(reads).toEqual({ first: 2, second: 3, other: 2 });
			expect(staleTags()).toEqual([]);
			store.dispose();
		});

		it('reads the family it captured for a stale inactive and a stale active family even when the view changes meanwhile', async () => {
			const held = new Deferred<void>();
			const { store, transport, reads, view } = await familyHarness({
				holders: { first: answer('He'), second: answer('He'), other: { ...answer('Other'), id: 'a3' } },
				gate: (tag, read) => (tag === 'first' && read === 2 ? held.promise : undefined)
			});
			view.tag = 'second';
			await store.refresh();
			expect(reads).toEqual({ first: 1, second: 2, other: 1 });

			transport.emit(patchEnvelope('append-query', 'c1', append(20, ' world')));
			await vi.advanceTimersByTimeAsync(0);
			expect(reads.first).toBe(2);
			view.tag = 'other';
			await store.refresh();
			held.resolve();
			await vi.advanceTimersByTimeAsync(1000);

			expect(reads).toEqual({ first: 2, second: 3, other: 2 });
			expect(staleOf(store, 'first')).toEqual([false]);
			expect(staleOf(store, 'second')).toEqual([false]);
			store.dispose();
		});
	});

	it('appends, ignores repeats, and refetches on a gap for a get store value', async () => {
		const transport = new ManualTransport();
		let reads = 0;
		configureSync({
			cache: { adapter: noopCache },
			transport,
			fetch: async () => {
				reads += 1;
				return syncResponse(answer(reads === 1 ? 'He' : 'Hello wor'));
			}
		});
		const store = createStore<AnswerGetManager>({
			key: 'append-get',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/answers'
		});
		await store.hydrate();
		const emit = (cursor: string, patch: unknown) => transport.emit(patchEnvelope('append-get', cursor, patch));

		emit('c1', append(2, 'llo'));
		emit('c2', append(0, 'He'));
		expect(store.data()?.text).toBe('Hello');
		expect(reads).toBe(1);

		emit('c3', append(9, 'ld'));
		expect(store.data()?.text).toBe('Hello');
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);
		expect(reads).toBe(2);
		expect(store.data()?.text).toBe('Hello wor');

		emit('c4', append(9, 'ld'));
		expect(store.data()?.text).toBe('Hello world');
		store.dispose();
	});

	it('refetches a get value once when its read response still leaves a gap after its envelopes are re-applied', async () => {
		const snapshot = new Deferred<Response>();
		const transport = new ManualTransport();
		let reads = 0;
		configureSync({
			cache: { adapter: noopCache },
			transport,
			fetch: async () => {
				reads += 1;
				return reads === 1
					? syncResponse(answer('He'))
					: reads === 2
						? snapshot.promise
						: syncResponse(answer('Hello world'));
			}
		});
		const store = createStore<AnswerGetManager>({
			key: 'append-get',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/answers'
		});
		await store.hydrate();

		const refreshing = store.get();
		transport.emit(patchEnvelope('append-get', 'c1', append(5, ' world')));
		snapshot.resolve(syncResponse(answer('Hel')));
		await refreshing;
		await vi.advanceTimersByTimeAsync(1000);

		expect(reads).toBe(3);
		expect(store.data()?.text).toBe('Hello world');
		store.dispose();
	});

	it('reads a get value again when a reset follows the authoritative delete of that value', async () => {
		const transport = new ManualTransport();
		let reads = 0;
		configureSync({
			cache: { adapter: noopCache },
			transport,
			fetch: async () => {
				reads += 1;
				return syncResponse(answer(reads === 1 ? 'He' : 'Replacement'));
			}
		});
		const store = createStore<AnswerGetManager>({
			key: 'append-get',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/answers'
		});
		await store.hydrate();

		transport.emit({
			managerKey: 'append-get',
			scope: 'workspace-1',
			cursor: 'c1',
			changes: [{ type: 'itemDeleted', id: 'a1' }]
		});
		expect(store.data()).toBeUndefined();
		const manifest = { scope: 'workspace-1', reason: 'manual' as const, previousCursor: 'c1', nextCursor: 'c2' };
		transport.emit({
			managerKey: 'append-get',
			scope: 'workspace-1',
			cursor: 'c2',
			changes: [{ type: 'reset', manifest }],
			reset: manifest
		});
		await vi.advanceTimersByTimeAsync(1000);

		expect(reads).toBe(2);
		expect(store.data()?.text).toBe('Replacement');
		store.dispose();
	});

	it('marks the get value and the list of a hybrid store stale for one gap or wire patch and repairs both', async () => {
		const transport = new ManualTransport();
		const reads = { get: 0, list: 0 };
		configureSync({
			cache: { adapter: noopCache },
			transport,
			fetch: async (input) => {
				const method = new URL(input instanceof Request ? input.url : String(input)).pathname.split('/').pop();
				if (method === 'get') {
					reads.get += 1;
					return syncResponse(answer(reads.get === 1 ? 'He' : 'Hello wor'));
				}
				reads.list += 1;
				return syncResponse({ items: [answer(reads.list === 1 ? 'He' : 'Hello wor')] });
			}
		});
		const store = createStore<AnswerHybridManager>({
			key: 'append-hybrid',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/answers',
			query: () => undefined
		});
		await store.hydrate();
		await store.get();
		expect(reads).toEqual({ get: 1, list: 1 });

		// A wire update may carry null for an absent value next to its patch.
		transport.emit({
			...patchEnvelope('append-hybrid', 'c1', append(2, 'llo')),
			changes: [{ type: 'itemUpdated', id: 'a1', value: null, patch: append(2, 'llo') }]
		});
		expect(store.data()?.text).toBe('Hello');
		expect(store.items()[0]?.text).toBe('Hello');

		transport.emit(patchEnvelope('append-hybrid', 'c2', append(20, ' world')));
		expect(store.pages().map((page) => page.stale)).toEqual([true]);
		await vi.advanceTimersByTimeAsync(1000);

		expect(reads).toEqual({ get: 2, list: 2 });
		expect(store.data()?.text).toBe('Hello wor');
		expect(store.items()[0]?.text).toBe('Hello wor');
		expect(store.pages().map((page) => page.stale)).toEqual([false]);
		store.dispose();
	});
});
