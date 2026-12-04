import { afterEach, beforeEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	resetSyncConfiguration,
	type CacheAdapter,
	type ManagerTypeShape,
	type MethodType,
	type SyncEnvelope,
	type SyncPosition
} from '../../src/client/core.ts';
import { ManualTransport, noopCache } from '../fixtures/clientRuntime.ts';
import { syncErrorResponse, syncResponse } from '../fixtures/responses.ts';
import { Deferred, InMemoryCache } from '../fixtures/syncSystem.ts';

interface Doc {
	readonly id: string;
	readonly title: string;
	readonly text?: string;
}

interface StreamManager extends ManagerTypeShape {
	readonly key: 'stream-store';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly get: MethodType<never, never, Doc>;
		readonly list: MethodType<
			{ readonly tag: string },
			never,
			{ readonly items: readonly Doc[]; readonly pageCursor?: string }
		>;
		readonly mutate: MethodType<{ readonly id: string }, { readonly title?: string; readonly text?: string }, Doc>;
	};
}

beforeEach(() => {
	vi.useFakeTimers();
});

afterEach(() => {
	vi.useRealTimers();
	resetSyncConfiguration();
});

const EPOCH = 'e1';
const tick = (ms = 0) => vi.advanceTimersByTimeAsync(ms);

const doc = (title: string, text?: string, id = 'd1'): Doc => ({ id, title, ...(text === undefined ? {} : { text }) });
const envelope = (seq: number, changes: SyncEnvelope['changes'], extra: Partial<SyncEnvelope> = {}): SyncEnvelope => ({
	managerKey: 'stream-store',
	scope: 'workspace-1',
	cursor: `c${seq}`,
	pos: [EPOCH, seq],
	changes,
	...extra
});
const update = (seq: number, patch: unknown, extra: Partial<SyncEnvelope> = {}, id = 'd1') =>
	envelope(seq, [{ type: 'itemUpdated', id, patch }], extra);
const title = (seq: number, value: string) => update(seq, { $set: { title: value } });
const append = (at: number, text: string) => ({ $append: { text: { at, text } } });
const readEnvelope = (position: SyncPosition): SyncEnvelope => ({
	managerKey: 'stream-store',
	scope: 'workspace-1',
	cursor: `c${position[1]}`,
	pos: position,
	changes: []
});
const page = (a: number, ...items: Doc[]) => syncResponse({ items }, readEnvelope([EPOCH, a]));
const pageAt = (position: SyncPosition, ...items: Doc[]) => syncResponse({ items }, readEnvelope(position));
const plainPage = (...items: Doc[]) =>
	syncResponse({ items }, {
		managerKey: 'stream-store',
		scope: 'workspace-1',
		cursor: 'plain',
		changes: []
	} satisfies SyncEnvelope);
const got = (a: number, value: Doc) => syncResponse(value, readEnvelope([EPOCH, a]));
const resetManifest = (cursor: string) => ({
	scope: 'workspace-1',
	reason: 'retention_gap' as const,
	previousCursor: 'old',
	nextCursor: cursor
});

class ReplayTransport extends ManualTransport {
	replays = 0;

	requestReplay(): void {
		this.replays += 1;
	}
}

interface Read {
	readonly method: 'get' | 'list' | 'mutate';
	readonly tag: string | undefined;
	readonly n: number;
	readonly init: RequestInit | undefined;
}

function harness(
	respond: (read: Read) => Response | Promise<Response>,
	options: {
		readonly transport?: ManualTransport;
		readonly cache?: CacheAdapter;
		readonly matchesQuery?: (item: Doc) => boolean;
	} = {}
) {
	const transport = options.transport ?? new ReplayTransport();
	const counts = { get: 0, list: 0, mutate: 0 };
	configureSync({
		cache: { adapter: options.cache ?? noopCache },
		transport,
		fetch: async (input, init) => {
			const url = new URL(input instanceof Request ? input.url : String(input), 'http://sync.test');
			const method = url.pathname.split('/').at(-1) as Read['method'];
			const query: unknown = JSON.parse(url.searchParams.get('query') ?? 'null');
			const tag = typeof query === 'object' && query !== null && 'tag' in query ? String(query.tag) : undefined;
			counts[method] += 1;
			return respond({ method, tag, n: counts[method], init });
		}
	});
	const { matchesQuery } = options;
	const store = createStore<StreamManager>(
		{
			key: 'stream-store',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/docs',
			query: () => ({ tag: 'a' })
		},
		(builder) => builder.defaults(matchesQuery ? { matchesQuery: (item) => matchesQuery(item) } : {})
	);
	return {
		store,
		transport,
		counts,
		emit: (value: SyncEnvelope) => transport.emit(value),
		position: () => transport.options?.getPosition?.(),
		cursor: () => transport.options?.getCursor?.(),
		replays: () => (transport instanceof ReplayTransport ? transport.replays : 0)
	};
}

// A store whose first list read answered position `a` with one row, so it holds that position.
async function established(
	a: number,
	row: Doc | readonly Doc[] = doc('start', ''),
	respond?: (read: Read) => Response | Promise<Response>,
	matchesQuery?: (item: Doc) => boolean
) {
	const rows = [row].flat();
	const h = harness(
		(read) => (read.method === 'list' && read.n === 1 ? page(a, ...rows) : (respond?.(read) ?? page(a, ...rows))),
		{ matchesQuery }
	);
	expect((await h.store.hydrate()).isOk()).toBe(true);
	await tick(0);
	expect(h.position()).toEqual([EPOCH, a]);
	return h;
}

describe('a store that holds a stream position applies the stream strictly by position', () => {
	it('applies 2 then 1 as 1 then 2 and ignores a duplicate', async () => {
		const h = await established(0);
		h.emit(update(2, { $set: { title: 'two' }, ...append(1, 'b') }));
		expect(h.store.items()[0]).toMatchObject({ title: 'start', text: '' });
		expect(h.position()).toEqual([EPOCH, 0]);

		h.emit(update(1, { $set: { title: 'one' }, ...append(0, 'a') }));
		expect(h.store.items()[0]).toMatchObject({ title: 'two', text: 'ab' });
		expect(h.position()).toEqual([EPOCH, 2]);
		expect(h.cursor()).toBe('c2');

		h.emit(title(1, 'one'));
		h.emit(title(2, 'two-again'));
		expect(h.store.items()[0]?.title).toBe('two');
		await tick(10_000);
		expect(h.counts.list).toBe(1);
		h.store.dispose();
	});

	it('keeps a write acknowledged beyond the position optimistic until the stream reaches it, and settles it once', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await established(3, doc('start', ''), (read) => {
			if (read.method === 'mutate') {
				sent.push(new Headers(read.init?.headers));
			}
			return gate.promise;
		});
		const pendingLengths: number[] = [];
		h.store.on.pending((pending) => pendingLengths.push(pending.length));
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		const named = (seq: number) =>
			update(
				seq,
				{ $set: { title: 'mine' } },
				{
					sourceMutationId: sent[0]?.get('x-mutation-id') ?? '',
					sourceClientId: sent[0]?.get('x-client-id') ?? ''
				}
			);
		gate.resolve(syncResponse(doc('mine'), named(5)));
		await write;
		await tick(0);
		expect(h.store.items()[0]?.title).toBe('mine');
		expect(h.store.pending()).toHaveLength(1);

		// the response's envelope is held with the gap; it applies, and settles the command, after the envelope before it
		h.emit(title(4, 'theirs'));
		expect(h.store.pending()).toHaveLength(0);
		expect(h.store.items()[0]?.title).toBe('mine');
		h.emit(named(5));
		expect(pendingLengths).toEqual([1, 0]);
		expect(h.position()).toEqual([EPOCH, 5]);
		h.store.dispose();
	});

	it('settles an acknowledged write when the stream delivered its envelope before the response, and never brings a settled write back', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await established(3, doc('start', ''), (read) => {
			if (read.method === 'mutate') {
				sent.push(new Headers(read.init?.headers));
			}
			return gate.promise;
		});
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		const named = (seq: number) =>
			update(
				seq,
				{ $set: { title: 'mine' } },
				{
					sourceMutationId: sent[0]?.get('x-mutation-id') ?? '',
					sourceClientId: sent[0]?.get('x-client-id') ?? ''
				}
			);
		h.emit(named(5));
		expect(h.store.pending()).toHaveLength(1);
		gate.resolve(syncResponse(doc('mine'), named(5)));
		await write;
		await tick(0);
		expect(h.store.pending()).toHaveLength(1);
		h.emit(title(4, 'theirs'));
		expect(h.store.pending()).toHaveLength(0);
		expect(h.store.items()[0]?.title).toBe('mine');

		h.store.dispose();
	});

	it('settles an acknowledged write that waits beyond a gap when the stream is abandoned', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await established(3, doc('start', ''), (read) => {
			if (read.method === 'mutate') {
				sent.push(new Headers(read.init?.headers));
				return gate.promise;
			}
			return page(9, doc('start', ''));
		});
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		const mine = update(
			5,
			{ $set: { title: 'mine' } },
			{ sourceMutationId: sent[0]?.get('x-mutation-id') ?? '', sourceClientId: sent[0]?.get('x-client-id') ?? '' }
		);
		gate.resolve(syncResponse(doc('mine'), mine));
		await write;
		expect(h.store.pending()).toHaveLength(1);
		h.transport.options?.onHead?.(['other', 1]);
		expect(h.store.pending()).toHaveLength(0);
		await tick(0);
		expect(h.store.items()[0]?.title).toBe('start');
		h.store.dispose();
	});

	it('does not bring a command back when its response arrives after its own envelope settled it and a reset followed', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await established(3, doc('start', ''), (read) => {
			if (read.method === 'mutate') {
				sent.push(new Headers(read.init?.headers));
				return gate.promise;
			}
			return page(9, doc('start', ''));
		});
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		const mine = update(
			4,
			{ $set: { title: 'mine' } },
			{ sourceMutationId: sent[0]?.get('x-mutation-id') ?? '', sourceClientId: sent[0]?.get('x-client-id') ?? '' }
		);
		h.emit(mine);
		expect(h.store.pending()).toHaveLength(0);
		h.transport.options?.onHead?.(['other', 1]);
		await tick(0);
		gate.resolve(syncResponse(doc('mine'), mine));
		expect((await write).isOk()).toBe(true);
		expect(h.store.pending()).toHaveLength(0);
		h.store.dispose();
	});
});

describe('recovery of a stream that has fallen behind', () => {
	it('holds an envelope beyond the next one, asks for a replay on the second pass only, and ends when the gap arrives', async () => {
		const h = await established(3);
		h.emit(title(5, 'five'));
		await tick(0);
		expect(h.store.items()[0]?.title).toBe('start');
		expect(h.replays()).toBe(0);

		await tick(1000);
		expect(h.replays()).toBe(1);
		h.emit(title(4, 'four'));
		expect(h.store.items()[0]?.title).toBe('five');
		expect(h.position()).toEqual([EPOCH, 5]);
		await tick(60_000);
		expect(h.replays()).toBe(1);
		expect(h.counts.list).toBe(1);
		h.store.dispose();
	});

	it('resets and reads again when two replay requests are never answered', async () => {
		const h = await established(3, doc('start', ''), () => page(5, doc('five', '')));
		h.emit(title(5, 'five'));
		await tick(0);
		await tick(1000);
		expect(h.replays()).toBe(1);
		await tick(2000);
		expect(h.replays()).toBe(2);
		expect(h.counts.list).toBe(1);
		await tick(4000);
		await tick(0);
		// the third request is the one the new establishment makes
		expect(h.replays()).toBe(3);
		expect(h.counts.list).toBe(2);
		expect(h.store.items()[0]?.title).toBe('five');
		expect(h.position()).toEqual([EPOCH, 5]);
		await tick(60_000);
		expect(h.counts.list).toBe(2);
		h.store.dispose();
	});

	it('resets on the second pass when the transport cannot replay', async () => {
		const transport = new ManualTransport();
		const h = harness((read) => (read.n === 1 ? page(3, doc('start', '')) : page(5, doc('five', ''))), {
			transport
		});
		await h.store.hydrate();
		h.emit(title(5, 'five'));
		await tick(0);
		expect(h.counts.list).toBe(1);
		await tick(1000);
		await tick(0);
		expect(h.counts.list).toBe(2);
		expect(h.position()).toEqual([EPOCH, 5]);
		h.store.dispose();
	});

	it('keeps recovering while a view read never answers', async () => {
		const never = new Deferred<Response>();
		const h = await established(1, doc('start', 'He'), () => never.promise);
		h.emit(update(2, append(5, '!')));
		h.emit(title(4, 'four'));
		await tick(0);
		expect(h.counts.list).toBe(2);
		await tick(1000);
		expect(h.replays()).toBe(1);
		await tick(2000);
		expect(h.replays()).toBe(2);
		h.store.dispose();
	});

	it('drops the held envelopes beyond 256, keeps the debt and recovers by replay', async () => {
		const h = await established(0);
		for (let seq = 2; seq <= 258; seq += 1) {
			h.emit(update(seq, { $set: { title: `n${seq}` } }));
		}
		await tick(0);
		await tick(1000);
		expect(h.replays()).toBe(1);
		// without the cap the held 2..258 would drain with the first envelope
		h.emit(update(1, { $set: { title: 'n1' } }));
		expect(h.position()).toEqual([EPOCH, 1]);
		for (let seq = 1; seq <= 258; seq += 1) {
			h.emit(update(seq, { $set: { title: `n${seq}` } }));
		}
		expect(h.store.items()[0]?.title).toBe('n258');
		expect(h.position()).toEqual([EPOCH, 258]);
		await tick(60_000);
		expect(h.replays()).toBe(1);
		expect(h.counts.list).toBe(1);
		h.store.dispose();
	});
});

describe('an unknown stream applies as before and adopts no position', () => {
	it('applies positioned envelopes, treats an $append as a gap and establishes with the re-read', async () => {
		const h = harness((read) => (read.n === 1 ? plainPage(doc('start', 'He')) : page(8, doc('later', 'Hello'))));
		await h.store.hydrate();
		h.emit(title(7, 'seven'));
		expect(h.store.items()[0]?.title).toBe('seven');
		expect(h.position()).toBeUndefined();

		h.emit(update(8, append(2, 'llo')));
		expect(h.store.items()[0]?.text).toBe('He');
		expect(h.position()).toBeUndefined();
		await tick(0);
		await tick(0);
		expect(h.counts.list).toBe(2);
		expect(h.store.items()[0]).toMatchObject({ title: 'later', text: 'Hello' });
		expect(h.position()).toEqual([EPOCH, 8]);
		h.store.dispose();
	});

	it('leaves a store of a server without positions unknown', async () => {
		const h = harness(() => plainPage(doc('start', 'He')));
		await h.store.hydrate();
		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'c1',
			changes: [{ type: 'itemUpdated', id: 'd1', patch: append(2, 'llo') }]
		});
		expect(h.store.items()[0]?.text).toBe('Hello');
		expect(h.position()).toBeUndefined();
		expect(h.cursor()).toBe('c1');
		h.store.dispose();
	});
});

describe('a read answers with the position it covers', () => {
	it('re-applies only the envelopes after its position over a value that is ahead of the stream', async () => {
		const gate = new Deferred<Response>();
		const h = await established(3, doc('start', ''), () => gate.promise);
		const refresh = h.store.refresh();
		await tick(0);
		h.emit(title(4, 'four'));
		expect(h.store.items()[0]?.title).toBe('four');
		gate.resolve(page(5, doc('five', '')));
		await refresh;
		expect(h.store.items()[0]?.title).toBe('five');
		expect(h.position()).toEqual([EPOCH, 4]);

		h.emit(title(5, 'five'));
		h.emit(title(6, 'six'));
		expect(h.store.items()[0]?.title).toBe('six');
		expect(h.position()).toEqual([EPOCH, 6]);
		await tick(60_000);
		expect(h.counts.list).toBe(2);
		h.store.dispose();
	});

	it('re-applies the $append envelopes that arrived after the read position in order', async () => {
		const gate = new Deferred<Response>();
		const h = await established(3, doc('start', 'ab'), () => gate.promise);
		const refresh = h.store.refresh();
		await tick(0);
		h.emit(update(4, append(2, 'c')));
		h.emit(update(5, append(3, 'd')));
		h.emit(update(6, append(4, 'e')));
		gate.resolve(page(5, doc('start', 'abcd')));
		await refresh;
		expect(h.store.items()[0]?.text).toBe('abcde');
		expect(h.position()).toEqual([EPOCH, 6]);
		await tick(60_000);
		expect(h.counts.list).toBe(2);
		h.store.dispose();
	});

	it('installs a read ahead of the stream at once and ends exact once the older envelopes arrive', async () => {
		const gate = new Deferred<Response>();
		const h = await established(3, doc('start', ''), () => gate.promise);
		const refresh = h.store.refresh();
		await tick(0);
		gate.resolve(page(6, doc('six', 'abc')));
		await refresh;
		expect(h.store.items()[0]).toMatchObject({ title: 'six', text: 'abc' });
		expect(h.position()).toEqual([EPOCH, 3]);

		h.emit(update(4, { $set: { title: 'four' }, ...append(0, 'a') }));
		h.emit(update(5, { $set: { title: 'five' }, ...append(1, 'b') }));
		h.emit(update(6, { $set: { title: 'six' }, ...append(2, 'c') }));
		expect(h.store.items()[0]).toMatchObject({ title: 'six', text: 'abc' });
		expect(h.position()).toEqual([EPOCH, 6]);
		await tick(60_000);
		expect(h.counts.list).toBe(2);
		h.store.dispose();
	});

	it('reads a get value again when a delete and a later add of its row replay over a read that already holds the add', async () => {
		const h = harness((read) =>
			read.method === 'get' ? (read.n === 1 ? got(1, doc('new')) : got(3, doc('new'))) : page(1, doc('new'))
		);
		await h.store.connect();
		await h.store.get();
		expect(h.position()).toEqual([EPOCH, 1]);
		h.emit(envelope(2, [{ type: 'itemDeleted', id: 'd1' }]));
		expect(h.store.data()).toBeUndefined();
		h.emit(envelope(3, [{ type: 'itemAdded', id: 'd1', value: doc('new') }]));
		await tick(0);
		await tick(0);
		expect(h.counts.get).toBe(2);
		expect(h.store.data()).toEqual(doc('new'));
		h.store.dispose();
	});

	it('gives up a text that an append and an unset on the same path leave unknown and reads it again', async () => {
		const gate = new Deferred<Response>();
		const h = harness((read) =>
			read.n === 1 ? page(5, doc('t', 'hello')) : read.n === 2 ? gate.promise : page(7, doc('t'))
		);
		await h.store.hydrate();
		const refresh = h.store.refresh();
		await tick(0);
		gate.resolve(page(5, doc('t')));
		await refresh;
		expect(h.store.items()[0]?.text).toBeUndefined();

		h.emit(envelope(6, [{ type: 'itemUpdated', id: 'd1', patch: append(5, '!') }]));
		expect(h.store.pages()[0]?.stale).toBe(true);
		h.emit(update(7, { $unset: ['text'] }));
		expect(h.store.pages()[0]?.stale).toBe(true);
		await tick(0);
		await tick(0);
		expect(h.counts.list).toBe(3);
		expect(h.store.pages()[0]?.stale).toBe(false);
		expect(h.store.items()[0]?.text).toBeUndefined();
		h.store.dispose();
	});

	it('treats two $append paths that overlap in one patch as a gap', async () => {
		const h = await established(1, doc('start', 'He'), () => page(2, doc('start', 'Hello')));
		h.emit(update(2, { $append: { text: { at: 2, text: 'llo' }, 'text.x': { at: 0, text: 'y' } } }));
		expect(h.store.items()[0]?.text).toBe('He');
		await tick(0);
		await tick(0);
		expect(h.counts.list).toBe(2);
		expect(h.store.items()[0]?.text).toBe('Hello');
		h.store.dispose();
	});
});

// Every read of a tag waits for its own gate: `gate('a:1')` is the first read of the tag.
function gated() {
	const gates = new Map<string, Deferred<Response>>();
	const perTag = new Map<string, number>();
	const h = harness((read) => {
		const count = (perTag.get(read.tag ?? '') ?? 0) + 1;
		perTag.set(read.tag ?? '', count);
		const gate = new Deferred<Response>();
		gates.set(`${read.tag}:${count}`, gate);
		return gate.promise;
	});
	return { h, gate: (key: string) => gates.get(key) as Deferred<Response> };
}

describe('the first reads establish the position', () => {
	const row = (tag: string, text = tag) => ({ ...doc(tag, text), id: `row-${tag}` });

	it('lets the first answer establish, installs a second answer that covers it and runs one that does not again', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const first = h.store.refresh();
		const second = h.store.list({ tag: 'b' }).refresh();
		const third = h.store.list({ tag: 'c' }).refresh();
		await tick(0);
		gate('a:1').resolve(pageAt([EPOCH, 4], row('a')));
		await first;
		expect(h.position()).toEqual([EPOCH, 4]);

		gate('b:1').resolve(pageAt([EPOCH, 6], row('b')));
		await second;
		expect(h.store.list({ tag: 'b' }).items()).toEqual([row('b')]);
		expect(h.counts.list).toBe(3);

		gate('c:1').resolve(pageAt([EPOCH, 2], row('c', 'old')));
		await tick(0);
		expect(h.store.list({ tag: 'c' }).items()).toEqual([]);
		expect(h.counts.list).toBe(4);
		gate('c:2').resolve(pageAt([EPOCH, 5], row('c')));
		await third;
		expect(h.store.list({ tag: 'c' }).items()).toEqual([row('c')]);
		expect(h.position()).toEqual([EPOCH, 4]);
		h.store.dispose();
	});

	it('marks a loaded view that holds no position stale when another read establishes', async () => {
		const h = harness((read) =>
			read.tag === 'b' ? (read.n === 1 ? plainPage(row('b', 'old')) : page(6, row('b'))) : page(4, row('a'))
		);
		await h.store.list({ tag: 'b' }).refresh();
		expect(h.position()).toBeUndefined();
		await h.store.hydrate();
		await tick(0);
		await tick(0);
		expect(h.position()).toEqual([EPOCH, 4]);
		expect(h.counts.list).toBe(3);
		expect(h.store.list({ tag: 'b' }).items()).toEqual([row('b')]);
		h.store.dispose();
	});

	it('never lets a continuation page establish', async () => {
		const h = harness((read) =>
			read.n === 1
				? syncResponse(
						{ items: [row('a')], pageCursor: 'p2' },
						{ managerKey: 'stream-store', scope: 'workspace-1', cursor: 'plain', changes: [] }
					)
				: page(9, row('second'))
		);
		await h.store.hydrate();
		expect((await h.store.loadMore()).isOk()).toBe(true);
		expect(h.counts.list).toBe(2);
		expect(h.store.items()).toHaveLength(2);
		expect(h.position()).toBeUndefined();
		h.store.dispose();
	});

	it('does not install a continuation after its first page was replaced', async () => {
		const gate = new Deferred<Response>();
		const h = harness((read) =>
			read.n === 2
				? gate.promise
				: syncResponse(
						{ items: [row(`first${read.n}`)], pageCursor: 'p2' },
						{ managerKey: 'stream-store', scope: 'workspace-1', cursor: 'plain', changes: [] }
					)
		);
		await h.store.hydrate();
		const more = h.store.loadMore();
		await tick(0);
		await h.store.refresh();
		gate.resolve(syncResponse({ items: [row('second')] }));
		const result = await more;
		expect(result.isErr() && result.error.code).toBe('conflict');
		expect(h.store.items().map((item) => item.title)).toEqual(['first3']);
		h.store.dispose();
	});

	it('asks for a replay once when it establishes while subscribed, and seeds what is known from a head received before', async () => {
		const h = harness(() => page(3, doc('start', '')));
		await h.store.connect();
		expect(h.replays()).toBe(0);
		h.transport.options?.onHead?.([EPOCH, 9]);
		await h.store.hydrate();
		expect(h.replays()).toBe(1);
		expect(h.position()).toEqual([EPOCH, 3]);

		await tick(0);
		await tick(1000);
		expect(h.replays()).toBe(2);
		h.store.dispose();
	});

	it('raises what is known from a head while the stream is held', async () => {
		const h = await established(3);
		h.transport.options?.onHead?.([EPOCH, 3]);
		await tick(60_000);
		expect(h.replays()).toBe(0);
		h.transport.options?.onHead?.([EPOCH, 4]);
		await tick(0);
		await tick(1000);
		expect(h.replays()).toBe(1);
		h.store.dispose();
	});
});

describe('another epoch', () => {
	const other = (seq: number, value: string): SyncEnvelope => ({ ...title(seq, value), pos: ['e2', seq] });

	it('resets on a stream envelope, applies it and reads again', async () => {
		const h = await established(2, doc('start', ''), () => pageAt(['e2', 4], doc('fresh', '')));
		h.emit(other(1, 'foreign'));
		expect(h.position()).toBeUndefined();
		expect(h.store.items()[0]?.title).toBe('foreign');
		expect(h.store.pages()[0]?.stale).toBe(true);
		await tick(0);
		await tick(0);
		expect(h.counts.list).toBe(2);
		expect(h.store.items()[0]?.title).toBe('fresh');
		expect(h.position()).toEqual(['e2', 4]);
		h.store.dispose();
	});

	it('resets on a head', async () => {
		const h = await established(2, doc('start', ''), () => pageAt(['e2', 4], doc('fresh', '')));
		h.transport.options?.onHead?.(['e2', 7]);
		expect(h.position()).toBeUndefined();
		await tick(0);
		await tick(0);
		expect(h.counts.list).toBe(2);
		expect(h.position()).toEqual(['e2', 4]);
		h.store.dispose();
	});

	it('installs no read of another epoch, resets, and establishes the current epoch with the re-run', async () => {
		const h = await established(2, doc('start', ''), (read) =>
			read.n === 2 ? pageAt(['e0', 9], doc('old', '')) : page(4, doc('fresh', ''))
		);
		await h.store.refresh();
		expect(h.counts.list).toBe(3);
		expect(h.store.items()[0]?.title).toBe('fresh');
		expect(h.position()).toEqual([EPOCH, 4]);
		h.store.dispose();
	});

	it('answers a late read of an old epoch with one reset and one re-read and never rewinds', async () => {
		const gate = new Deferred<Response>();
		const h = await established(4, doc('start', ''), (read) =>
			read.n === 2 ? gate.promise : page(7, doc('fresh', ''))
		);
		const late = h.store.refresh();
		await tick(0);
		gate.resolve(pageAt(['e0', 9], doc('old', '')));
		await late;
		expect(h.counts.list).toBe(3);
		expect(h.store.items()[0]?.title).toBe('fresh');
		expect(h.position()).toEqual([EPOCH, 7]);
		h.store.dispose();
	});

	it('resets on a write response of another epoch and settles the command', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await established(3, doc('start', ''), (read) => {
			if (read.method === 'mutate') {
				sent.push(new Headers(read.init?.headers));
				return gate.promise;
			}
			return pageAt(['e2', 2], doc('fresh', ''));
		});
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		gate.resolve(
			syncResponse(
				doc('mine'),
				update(
					1,
					{ $set: { title: 'mine' } },
					{
						pos: ['e2', 1],
						sourceMutationId: sent[0]?.get('x-mutation-id') ?? '',
						sourceClientId: sent[0]?.get('x-client-id') ?? ''
					}
				)
			)
		);
		await write;
		await tick(0);
		await tick(0);
		expect(h.store.pending()).toHaveLength(0);
		expect(h.counts.list).toBe(2);
		expect(h.position()).toEqual(['e2', 2]);
		h.store.dispose();
	});
});

describe('a reset and the commands waiting for the stream', () => {
	async function restoredAt(position: SyncPosition, respond: (read: Read) => Response | Promise<Response>) {
		const cache = new InMemoryCache();
		await cache.set('sync-resource:stream-store:{"workspaceId":"workspace-1"}:view:v2:{"tag":"a"}', {
			value: { baseItems: [], families: [], cursor: `c${position[1]}`, position },
			expiry: 0
		});
		const h = harness(respond, { cache });
		await h.store.restore();
		return h;
	}

	it('settles an acknowledged command that waits for a gap when no view is loaded', async () => {
		const sent: Headers[] = [];
		const h = await restoredAt([EPOCH, 3], (read) => {
			sent.push(new Headers(read.init?.headers));
			return syncResponse(
				doc('mine'),
				update(
					5,
					{ $set: { title: 'mine' } },
					{
						sourceMutationId: sent[0]?.get('x-mutation-id') ?? '',
						sourceClientId: sent[0]?.get('x-client-id') ?? ''
					}
				)
			);
		});
		await h.store.connect();
		expect(h.position()).toEqual([EPOCH, 3]);
		await h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		expect(h.store.pending()).toHaveLength(1);
		await tick(0);
		await tick(1000);
		await tick(2000);
		await tick(4000);
		expect(h.store.pending()).toHaveLength(0);
		expect(h.position()).toBeUndefined();
		h.store.dispose();
	});

	it('keeps a command without an answer through a reset and settles it with its response', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await restoredAt([EPOCH, 3], (read) => {
			sent.push(new Headers(read.init?.headers));
			return gate.promise;
		});
		await h.store.connect();
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		h.transport.options?.onHead?.(['other', 1]);
		expect(h.store.pending()).toHaveLength(1);
		gate.resolve(
			syncResponse(
				doc('mine'),
				update(
					9,
					{ $set: { title: 'mine' } },
					{
						pos: ['other', 2],
						sourceMutationId: sent[0]?.get('x-mutation-id') ?? '',
						sourceClientId: sent[0]?.get('x-client-id') ?? ''
					}
				)
			)
		);
		await write;
		expect(h.store.pending()).toHaveLength(0);
		h.store.dispose();
	});
});

describe('a transport reset', () => {
	it('makes a read in flight run again instead of installing what the reset invalidated', async () => {
		const gate = new Deferred<Response>();
		const h = await established(2, doc('start', ''), (read) =>
			read.n === 2 ? gate.promise : page(5, doc('fresh', ''))
		);
		const refresh = h.store.refresh();
		await tick(0);
		const manifest = resetManifest('c9');
		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'c9',
			changes: [{ type: 'reset', manifest }],
			reset: manifest
		});
		expect(h.position()).toBeUndefined();
		gate.resolve(page(4, doc('invalidated', '')));
		expect((await refresh).isOk()).toBe(true);
		expect(h.counts.list).toBe(3);
		expect(h.store.items()[0]?.title).toBe('fresh');
		expect(h.store.pages()[0]?.stale).toBe(false);
		expect(h.position()).toEqual([EPOCH, 5]);
		h.store.dispose();
	});

	it('gives a read that is invalidated again each time up as a conflict after two re-runs', async () => {
		const manifest = resetManifest('c9');
		const reset: SyncEnvelope = {
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'c9',
			changes: [{ type: 'reset', manifest }],
			reset: manifest
		};
		let emit: ((value: SyncEnvelope) => void) | undefined;
		const h = await established(2, doc('start', ''), () => {
			emit?.(reset);
			return page(5, doc('x', ''));
		});
		emit = h.emit;
		const result = await h.store.refresh();
		expect(result.isErr() && result.error.code).toBe('conflict');
		expect(h.counts.list).toBe(4);
		expect(h.store.items()[0]?.title).toBe('start');
		h.store.dispose();
	});
});

describe('an envelope without a position', () => {
	it('keeps the position when a signal arrives, since a signal carries no state and no position', async () => {
		const h = await established(2);
		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'signal',
			changes: [],
			signals: [{ type: 'typing', payload: {} }]
		});
		expect(h.position()).toEqual([EPOCH, 2]);
		expect(h.cursor()).toBe('c2');
		h.emit(title(3, 'next'));
		expect(h.store.items()[0]?.title).toBe('next');
		expect(h.position()).toEqual([EPOCH, 3]);
		h.store.dispose();
	});

	it('downgrades the stream and handles a later positioned response by the legacy path', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await established(2, [doc('start', ''), doc('other', '', 'd2')], (read) => {
			sent.push(new Headers(read.init?.headers));
			return gate.promise;
		});
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);

		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'plain',
			changes: [{ type: 'itemUpdated', id: 'd1', patch: { $set: { text: 'plain' } } }]
		});
		expect(h.position()).toBeUndefined();
		expect(h.store.items()[0]).toMatchObject({ title: 'mine', text: 'plain' });
		expect(h.cursor()).toBe('plain');

		gate.resolve(
			syncResponse(
				doc('mine'),
				update(
					3,
					{ $set: { title: 'mine' } },
					{
						sourceMutationId: sent[0]?.get('x-mutation-id') ?? '',
						sourceClientId: sent[0]?.get('x-client-id') ?? ''
					}
				)
			)
		);
		await write;
		expect(h.store.pending()).toHaveLength(0);
		expect(h.store.items()[0]?.title).toBe('mine');
		expect(h.position()).toBeUndefined();
		await tick(60_000);
		expect(h.counts.list).toBe(1);
		h.store.dispose();
	});

	it('settles a write whose response is covered by the position a read established meanwhile', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = harness((read) => {
			if (read.method === 'mutate') {
				sent.push(new Headers(read.init?.headers));
				return gate.promise;
			}
			return read.n === 1 ? plainPage(doc('start', '')) : page(5, doc('mine', ''));
		});
		await h.store.hydrate();
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		await h.store.refresh();
		expect(h.position()).toEqual([EPOCH, 5]);
		expect(h.store.pending()).toHaveLength(1);

		gate.resolve(
			syncResponse(
				doc('mine'),
				update(
					4,
					{ $set: { title: 'mine' } },
					{
						sourceMutationId: sent[0]?.get('x-mutation-id') ?? '',
						sourceClientId: sent[0]?.get('x-client-id') ?? ''
					}
				)
			)
		);
		await write;
		expect(h.store.pending()).toHaveLength(0);
		expect(h.store.items()[0]?.title).toBe('mine');
		h.store.dispose();
	});
});

describe('retained history', () => {
	it('is dropped beyond 1024 envelopes and the reads in flight run again', async () => {
		const gate = new Deferred<Response>();
		const h = await established(0, doc('start', ''), (read) =>
			read.n === 2 ? gate.promise : page(1025, doc('t1025', ''))
		);
		const refresh = h.store.refresh();
		await tick(0);
		for (let seq = 1; seq <= 1025; seq += 1) {
			h.emit(update(seq, { $set: { title: `t${seq}` } }));
		}
		gate.resolve(page(500, doc('t500', '')));
		await refresh;
		expect(h.counts.list).toBe(3);
		expect(h.store.items()[0]?.title).toBe('t1025');
		h.store.dispose();
	});

	it('keeps history across 1024 envelopes only for a read that still needs it', async () => {
		const gate = new Deferred<Response>();
		const h = await established(0, doc('start', ''), () => gate.promise);
		const refresh = h.store.refresh();
		await tick(0);
		for (let seq = 1; seq <= 1024; seq += 1) {
			h.emit(update(seq, { $set: { title: `t${seq}` } }));
		}
		gate.resolve(page(1000, doc('t1000', '')));
		await refresh;
		expect(h.counts.list).toBe(2);
		expect(h.store.items()[0]?.title).toBe('t1024');
		h.store.dispose();
	});
});

describe('a resource reset', () => {
	it('applies in position order, reads the views again and leaves the position at the reset', async () => {
		const h = await established(2, doc('start', ''), () => page(3, doc('fresh', '')));
		const manifest = resetManifest('c3');
		h.emit(envelope(3, [{ type: 'reset', manifest }], { reset: manifest }));
		expect(h.position()).toEqual([EPOCH, 3]);
		expect(h.store.pages()[0]?.stale).toBe(true);
		await tick(0);
		await tick(0);
		expect(h.counts.list).toBe(2);
		expect(h.store.items()[0]?.title).toBe('fresh');
		expect(h.position()).toEqual([EPOCH, 3]);
		h.store.dispose();
	});
});

describe('the cache holds the position beside the cursor', () => {
	const key = 'sync-resource:stream-store:{"workspaceId":"workspace-1"}:view:v2:{"tag":"a"}';

	it('saves a position, restores it and registers with it', async () => {
		const cache = new InMemoryCache();
		const first = harness(() => page(3, doc('start', '')), { cache });
		await first.store.hydrate();
		await tick(250);
		expect(cache.peek<{ position?: SyncPosition; cursor?: string }>(key)?.value).toMatchObject({
			position: [EPOCH, 3],
			cursor: 'c3'
		});
		first.store.dispose();

		const second = harness(() => page(3, doc('start', '')), { cache });
		await second.store.restore();
		await second.store.connect();
		expect(second.position()).toEqual([EPOCH, 3]);
		expect(second.cursor()).toBe('c3');
		second.store.dispose();
	});

	it('restores a snapshot without a position as unknown', async () => {
		const cache = new InMemoryCache();
		await cache.set(key, {
			value: { baseItems: [doc('start')], families: [], cursor: 'c3' },
			expiry: 0
		});
		const h = harness(() => page(3, doc('start', '')), { cache });
		await h.store.restore();
		await h.store.connect();
		expect(h.position()).toBeUndefined();
		expect(h.cursor()).toBe('c3');
		h.store.dispose();
	});

	it('saves no position of a store that holds none', async () => {
		const cache = new InMemoryCache();
		const h = harness(() => plainPage(doc('start', '')), { cache });
		await h.store.hydrate();
		await tick(250);
		expect(cache.peek<{ position?: SyncPosition }>(key)?.value.position).toBeUndefined();
		h.store.dispose();
	});
});

describe('an $append burst', () => {
	it('delivered shuffled and duplicated gives the exact text without a read', async () => {
		const h = await established(0, doc('start', ''));
		const letters = 'abcdefghijklmnopqrst';
		const burst = letters.split('').map((letter, index) => update(index + 1, append(index, letter)));
		const order = burst.map((_, index) => (index * 7) % burst.length);
		for (const index of order) {
			h.emit(burst[index] as SyncEnvelope);
			h.emit(burst[(index * 3) % burst.length] as SyncEnvelope);
		}
		for (const index of order) {
			h.emit(burst[index] as SyncEnvelope);
		}
		expect(h.store.items()[0]?.text).toBe(letters);
		expect(h.position()).toEqual([EPOCH, 20]);
		await tick(60_000);
		expect(h.counts.list).toBe(1);
		h.store.dispose();
	});
});

describe('HTTP finality of a local write racing stream envelopes', () => {
	async function race() {
		const response = new Deferred<Response>();
		const seen: { mutationId: string; clientId: string }[] = [];
		const h = harness((read) => {
			if (read.method === 'mutate') {
				const headers = new Headers(read.init?.headers);
				seen.push({
					mutationId: headers.get('x-mutation-id') ?? '',
					clientId: headers.get('x-client-id') ?? ''
				});
				return response.promise;
			}
			return syncResponse(
				{ items: [doc('t', 'xx')] },
				{ managerKey: 'stream-store', scope: 'workspace-1', cursor: 'c0', changes: [] }
			);
		});
		await h.store.hydrate();
		const write = h.store.mutate({ query: { id: 'd1' }, input: { text: 'AA' } });
		await tick(0);
		const { mutationId, clientId } = seen[0] ?? { mutationId: '', clientId: '' };
		expect(mutationId).not.toBe('');
		const plain = (cursor: string, patch: unknown, extra: Partial<SyncEnvelope> = {}): SyncEnvelope => ({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor,
			changes: [{ type: 'itemUpdated', id: 'd1', patch }],
			...extra
		});
		const local = plain('c1', { $set: { text: 'AA' } }, { sourceMutationId: mutationId, sourceClientId: clientId });
		h.emit(local);
		h.emit(plain('c2', { $set: { text: 'BB' } }));
		expect(h.store.items()[0]?.text).toBe('BB');
		expect(h.cursor()).toBe('c2');
		response.resolve(syncResponse(doc('t', 'AA'), local));
		await write;
		await tick(0);
		return { h, plain };
	}

	it('neither reapplies the older value of a late HTTP response nor moves the cursor back', async () => {
		const { h } = await race();
		expect(h.store.items()[0]?.text).toBe('BB');
		expect(h.cursor()).toBe('c2');
		h.store.dispose();
	});

	it('extends the newer remote text with an $append at c3', async () => {
		const { h, plain } = await race();
		h.emit(plain('c3', append(2, '!')));
		await tick(0);
		expect(h.store.items()[0]?.text).toBe('BB!');
		h.store.dispose();
	});

	it('leaves the remote text, not the stale c1 value, visible after a $set on another field at c3', async () => {
		const { h, plain } = await race();
		h.emit(plain('c3', { $set: { title: 'Other' } }));
		await tick(0);
		expect(h.store.items()[0]).toMatchObject({ text: 'BB', title: 'Other' });
		h.store.dispose();
	});
});

describe('a read installs only under the position it proved', () => {
	it.each([
		['the newer answer resolves first', true],
		['the older answer resolves first', false]
	])(
		'never writes an older shared row over a newer checkpoint when two answers resolve together: %s',
		async (_, newerFirst) => {
			const { h, gate } = gated();
			await h.store.connect();
			const newer = h.store.refresh();
			const older = h.store.list({ tag: 'b' }).refresh();
			await tick(0);
			const resolveNewer = () => gate('a:1').resolve(pageAt([EPOCH, 5], doc('new', '', 'x')));
			const resolveOlder = () => gate('b:1').resolve(pageAt([EPOCH, 4], doc('old', '', 'x')));
			if (newerFirst) {
				resolveNewer();
				resolveOlder();
			} else {
				resolveOlder();
				resolveNewer();
			}
			await tick(0);
			// an answer that no longer covers the established position is read again
			gate('b:2')?.resolve(pageAt([EPOCH, 5], doc('new', '', 'x')));
			await Promise.all([newer, older]);
			await tick(0);
			expect(h.store.items()[0]?.title).toBe('new');
			expect(h.store.list({ tag: 'b' }).items()[0]?.title).toBe('new');
			// the stream delivers 5 (already covered or in order, whichever the answers established) and then 6
			h.emit(update(5, { $set: { title: 'new' } }, {}, 'x'));
			h.emit(update(6, { $set: { title: 'six' } }, {}, 'x'));
			expect(h.store.items()[0]?.title).toBe('six');
			expect(h.store.list({ tag: 'b' }).items()[0]?.title).toBe('six');
			h.store.dispose();
		}
	);

	it('does not install an answer that a reset invalidated between its resolution and its installation', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const read = h.store.refresh();
		await tick(0);
		gate('a:1').resolve(pageAt([EPOCH, 5], doc('old', '', 'x')));
		h.transport.options?.onEnvelope({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'r',
			changes: [],
			reset: resetManifest('r')
		});
		await tick(0);
		expect(h.store.items()).toEqual([]);
		gate('a:2').resolve(pageAt([EPOCH, 7], doc('fresh', '', 'x')));
		await read;
		expect(h.store.items()[0]?.title).toBe('fresh');
		expect(h.position()).toEqual([EPOCH, 7]);
		h.store.dispose();
	});
});

describe('retained envelopes are applied once, and only as far as the stream has reached', () => {
	it('applies every retained envelope when an earlier one leaves a gap on another view', async () => {
		const gate = new Deferred<Response>();
		const h = harness((read) => {
			if (read.method === 'get') {
				return read.n === 1 ? got(3, doc('x0', 'ab', 'x')) : got(5, doc('x-fixed', 'abc', 'x'));
			}
			return read.n === 1 ? page(3, doc('y-old', '', 'y')) : gate.promise;
		});
		await h.store.hydrate();
		await h.store.get();
		await tick(0);
		const refresh = h.store.refresh();
		await tick(0);
		h.emit(update(4, append(5, 'zz'), {}, 'x'));
		h.emit(update(5, { $set: { title: 'y-new' } }, {}, 'y'));
		gate.resolve(page(3, doc('y-old', '', 'y')));
		await refresh;
		expect(h.store.items()[0]?.title).toBe('y-new');
		await tick(0);
		await tick(0);
		expect(h.store.data()?.title).toBe('x-fixed');
		expect(h.store.items()[0]?.title).toBe('y-new');
		h.store.dispose();
	});
});

describe('retained envelopes of reads that started unknown', () => {
	it('never applies an envelope before the one the stream still waits for', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const first = h.store.refresh();
		const second = h.store.list({ tag: 'b' }).refresh();
		await tick(0);
		h.emit(update(2, { $set: { title: 'two' } }, {}, 'x'));
		gate('a:1').resolve(pageAt([EPOCH, 0], doc('zero', '', 'x')));
		await first;
		gate('b:1').resolve(pageAt([EPOCH, 0], doc('zero', '', 'x')));
		await second;
		expect(h.position()).toEqual([EPOCH, 0]);
		expect(h.store.items()[0]?.title).toBe('zero');
		expect(h.store.list({ tag: 'b' }).items()[0]?.title).toBe('zero');

		h.emit(update(1, { $set: { title: 'one' } }, {}, 'x'));
		expect(h.position()).toEqual([EPOCH, 2]);
		expect(h.store.items()[0]?.title).toBe('two');
		expect(h.store.list({ tag: 'b' }).items()[0]?.title).toBe('two');
		h.store.dispose();
	});

	it('retains each envelope once, so establishing with 513 of them does not drop the history of the second read', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const first = h.store.refresh();
		const second = h.store.list({ tag: 'b' }).refresh();
		await tick(0);
		for (let seq = 1; seq <= 513; seq += 1) {
			h.emit(update(seq, { $set: { title: `t${seq}` } }, {}, 'x'));
		}
		gate('a:1').resolve(pageAt([EPOCH, 0], doc('zero', '', 'x')));
		await first;
		expect(h.position()).toEqual([EPOCH, 513]);
		gate('b:1').resolve(pageAt([EPOCH, 0], doc('zero', '', 'x')));
		await second;
		expect(h.counts.list).toBe(2);
		expect(h.store.list({ tag: 'b' }).items()[0]?.title).toBe('t513');
		h.store.dispose();
	});
});

describe('a read that proves no position', () => {
	const cursorPage = (cursor: string, ...items: Doc[]) =>
		syncResponse({ items }, {
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor,
			changes: []
		} satisfies SyncEnvelope);
	const plainEnvelope = (cursor: string, patch: unknown, id = 'd1'): SyncEnvelope => ({
		managerKey: 'stream-store',
		scope: 'workspace-1',
		cursor,
		changes: [{ type: 'itemUpdated', id, patch }]
	});

	it('does not keep a restored position it replaced with older data, and registers after its own cursor', async () => {
		const cache = new InMemoryCache();
		await cache.set('sync-resource:stream-store:{"workspaceId":"workspace-1"}:view:v2:{"tag":"a"}', {
			value: { baseItems: [doc('new')], families: [], cursor: 'c5', position: [EPOCH, 5] },
			expiry: 0
		});
		const h = harness(() => cursorPage('c3', doc('old')), { cache });
		await h.store.restore();
		await h.store.hydrate();
		await tick(0);
		expect(h.store.items()[0]?.title).toBe('old');
		expect(h.position()).toBeUndefined();
		expect(h.cursor()).toBe('c3');
		h.store.dispose();
	});

	it('registers after the cursor of the oldest envelope a slower read applies again, as before positions', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const slow = h.store.refresh();
		await tick(0);
		h.emit(plainEnvelope('c1', { $set: { title: 'one' } }, 'x'));
		const fast = h.store.list({ tag: 'b' }).refresh();
		await tick(0);
		gate('b:1').resolve(cursorPage('c2', doc('b', '', 'y')));
		await fast;
		expect(h.cursor()).toBe('c2');
		gate('a:1').resolve(cursorPage('c0', doc('zero', '', 'x')));
		await slow;
		expect(h.store.items()[0]?.title).toBe('one');
		expect(h.cursor()).toBe('c1');
		h.store.dispose();
	});
});

describe('an envelope without a position while the stream is behind', () => {
	it.each([
		['one envelope is held', 5],
		['the held envelopes overflowed', 261]
	])('reads the views again instead of forgetting what is missing when %s', async (_, last) => {
		const h = await established(3, [doc('start', ''), doc('other', '', 'd2')], () =>
			page(last, doc('fresh', ''), doc('other', '', 'd2'))
		);
		for (let seq = 5; seq <= last; seq += 1) {
			h.emit(update(seq, { $set: { title: `n${seq}` } }));
		}
		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'plain',
			changes: [{ type: 'itemUpdated', id: 'd2', patch: { $set: { title: 'plain' } } }]
		});
		expect(h.position()).toBeUndefined();
		await tick(0);
		await tick(0);
		expect(h.counts.list).toBe(2);
		expect(h.store.items().find((item) => item.id === 'd1')?.title).toBe('fresh');
		h.store.dispose();
	});
});

describe('the position advances only past an entry that was processed', () => {
	it('keeps the envelope the next expected one when applying it throws, and recovers it by replay on a quiet connection', async () => {
		let failing = false;
		const h = await established(3, doc('start', ''), undefined, () => {
			if (failing) {
				failing = false;
				throw new Error('matchesQuery failed');
			}
			return true;
		});
		failing = true;
		expect(() => h.emit(title(4, 'four'))).toThrow('matchesQuery failed');
		expect(h.position()).toEqual([EPOCH, 3]);
		expect(h.cursor()).toBe('c3');

		// a quiet connection: nothing else arrives, the failed entry is a debt the scheduler asks a replay for
		await tick(0);
		await tick(1000);
		expect(h.replays()).toBe(1);
		h.emit(title(4, 'four'));
		expect(h.store.items()[0]?.title).toBe('four');
		expect(h.position()).toEqual([EPOCH, 4]);
		h.emit(title(5, 'five'));
		expect(h.store.items()[0]?.title).toBe('five');
		expect(h.position()).toEqual([EPOCH, 5]);
		h.store.dispose();
	});

	it('advances past a positioned envelope without changes and asks for no replay', async () => {
		const h = await established(3);
		h.emit(envelope(4, []));
		expect(h.position()).toEqual([EPOCH, 4]);
		expect(h.cursor()).toBe('c4');
		h.emit(title(5, 'five'));
		expect(h.store.items()[0]?.title).toBe('five');
		expect(h.position()).toEqual([EPOCH, 5]);
		await tick(60_000);
		expect(h.replays()).toBe(0);
		expect(h.counts.list).toBe(1);
		h.store.dispose();
	});
});

describe('registration, cache restoration and heads join the ordered stream', () => {
	it('asks for a replay and keeps the debt when a head arrived before a late restoration', async () => {
		const read = new Deferred<{ value: unknown; expiry: number } | undefined>();
		const cache: CacheAdapter = {
			get: async () => read.promise as never,
			set: async () => {},
			del: async () => {}
		};
		const h = harness(() => page(3, doc('start', '')), { cache });
		await h.store.connect();
		h.transport.options?.onHead?.([EPOCH, 5]);
		read.resolve({
			value: { baseItems: [doc('start')], families: [], cursor: 'c3', position: [EPOCH, 3] },
			expiry: 0
		});
		await h.store.restore();
		expect(h.position()).toEqual([EPOCH, 3]);
		expect(h.replays()).toBe(1);

		// the head at 5 is a debt: the second pass asks again
		await tick(0);
		await tick(1000);
		expect(h.replays()).toBe(2);
		h.emit(title(4, 'four'));
		h.emit(title(5, 'five'));
		expect(h.position()).toEqual([EPOCH, 5]);
		await tick(60_000);
		expect(h.replays()).toBe(2);
		expect(h.counts.list).toBe(0);
		h.store.dispose();
	});

	it('resets and reads again when a head of a newer epoch was seen while the first read ran', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const first = h.store.refresh();
		await tick(0);
		h.transport.options?.onHead?.(['e2', 1]);
		gate('a:1').resolve(pageAt([EPOCH, 4], doc('old', '', 'x')));
		await first;
		expect(h.position()).toBeUndefined();
		expect(h.store.pages()[0]?.stale).toBe(true);
		await tick(1000);
		gate('a:2').resolve(pageAt(['e2', 6], doc('new', '', 'x')));
		await tick(0);
		expect(h.counts.list).toBe(2);
		expect(h.position()).toEqual(['e2', 6]);
		expect(h.store.items()[0]?.title).toBe('new');
		h.store.dispose();
	});
});

describe('a continuation belongs to the window it started in', () => {
	const pageWith = (cursor: string | undefined, ...items: Doc[]) =>
		syncResponse({ items, pageCursor: cursor }, {
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'plain',
			changes: []
		} satisfies SyncEnvelope);

	it('treats a load after a first page that offered an empty cursor as a first-page read', async () => {
		const h = harness((read) => pageWith('', doc(`first${read.n}`, '', `r${read.n}`)));
		await h.store.hydrate();
		expect((await h.store.loadMore()).isOk()).toBe(true);
		expect(h.counts.list).toBe(2);
		expect(h.store.items().map((item) => item.id)).toEqual(['r2']);
		h.store.dispose();
	});

	it('lets a remote add into an empty list whose answer offered an empty cursor, and reports the page complete', async () => {
		const h = harness(() => pageWith(''));
		await h.store.hydrate();
		await h.store.connect();
		expect(h.store.pages().map((value) => value.complete)).toEqual([true]);
		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'c2',
			changes: [{ type: 'itemAdded', id: 'd1', value: doc('added', '') }]
		});
		await tick(0);
		expect(h.store.items().map((item) => item.id)).toEqual(['d1']);
		h.store.dispose();
	});

	it('sends its own request when a refresh made a new window that offers the same cursor', async () => {
		const gate = new Deferred<Response>();
		const h = harness((read) => {
			if (read.n === 2) {
				return gate.promise;
			}
			return read.n === 4 ? pageWith(undefined, doc('second', '', 'r2')) : pageWith('p2', doc('first', '', 'r1'));
		});
		await h.store.hydrate();
		const stale = h.store.loadMore();
		await tick(0);
		await h.store.refresh();
		const current = await h.store.loadMore();
		expect(current.isOk()).toBe(true);
		expect(h.counts.list).toBe(4);
		expect(h.store.items().map((item) => item.id)).toEqual(['r1', 'r2']);

		gate.resolve(pageWith(undefined, doc('late', '', 'r3')));
		const late = await stale;
		expect(late.isErr() && late.error.code).toBe('conflict');
		expect(h.store.items().map((item) => item.id)).toEqual(['r1', 'r2']);
		h.store.dispose();
	});
});

interface QueriedGetManager extends ManagerTypeShape {
	readonly key: 'stream-store';
	readonly params: { readonly workspaceId: string };
	readonly methods: { readonly get: MethodType<{ readonly id: string }, never, Doc | null> };
}

describe('the get view', () => {
	const plainEnvelope = (cursor: string, changes: SyncEnvelope['changes']): SyncEnvelope => ({
		managerKey: 'stream-store',
		scope: 'workspace-1',
		cursor,
		changes
	});
	const plainGot = (value: Doc | null) => syncResponse(value, plainEnvelope('plain', []));

	function getHarness(respond: (id: string | undefined, n: number) => Response | Promise<Response>) {
		const transport = new ManualTransport();
		const requests: (string | undefined)[] = [];
		configureSync({
			cache: { adapter: noopCache },
			transport,
			fetch: async (input) => {
				const url = new URL(input instanceof Request ? input.url : String(input), 'http://sync.test');
				const query: unknown = JSON.parse(url.searchParams.get('query') ?? 'null');
				const id = typeof query === 'object' && query !== null && 'id' in query ? String(query.id) : undefined;
				requests.push(id);
				return respond(id, requests.length);
			}
		});
		const store = createStore<QueriedGetManager>({
			key: 'stream-store',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/docs'
		});
		return {
			store,
			requests,
			emit: (value: SyncEnvelope) => transport.emit(value),
			connect: () => store.connect()
		};
	}

	const asking = (id: string) => ({ query: { id } });

	it('repairs the query its value was read with, not the one selected since, and never changes the selection', async () => {
		const gate = new Deferred<Response>();
		const h = getHarness((id, n) => {
			if (id === 'B') {
				return n === 2 ? gate.promise : syncErrorResponse('b still fails');
			}
			return plainGot(n === 1 ? doc('A0', 'ab') : doc('A1', 'abc'));
		});
		await h.connect();
		await h.store.get(asking('A'));
		const b = h.store.get(asking('B'));
		await tick(0);
		h.emit(plainEnvelope('c1', [{ type: 'itemUpdated', id: 'd1', patch: append(5, 'zz') }]));
		gate.resolve(syncErrorResponse('b failed'));
		expect((await b).isErr()).toBe(true);
		await tick(0);
		await tick(0);
		expect(h.requests).toEqual(['A', 'B', 'A']);
		expect(h.store.data()?.title).toBe('A1');
		h.store.dispose();
	});

	it('shows only the selected get as the read error while the repair of another query fails and recovers', async () => {
		const counts = new Map<string, number>();
		const h = getHarness((id) => {
			const n = (counts.get(id ?? '') ?? 0) + 1;
			counts.set(id ?? '', n);
			if (id === 'A') {
				return n === 1
					? plainGot(doc('A0', 'ab'))
					: n === 2
						? syncErrorResponse('a repair failed')
						: plainGot(doc('A1', 'abc'));
			}
			return n === 1 ? syncErrorResponse('b failed') : plainGot(doc('B1', 'b'));
		});
		await h.connect();
		await h.store.get(asking('A'));
		expect((await h.store.get(asking('B'))).isErr()).toBe(true);
		expect(h.store.error()?.message).toBe('b failed');

		h.emit(plainEnvelope('c1', [{ type: 'itemUpdated', id: 'd1', patch: append(5, 'zz') }]));
		await tick(0);
		await tick(0);
		expect(counts.get('A')).toBe(2);
		expect(h.store.error()?.message).toBe('b failed');
		await tick(10_000);
		expect(counts.get('A')).toBe(3);
		expect(h.store.error()?.message).toBe('b failed');

		expect((await h.store.get(asking('B'))).isOk()).toBe(true);
		expect(h.store.error()).toBeNull();
		h.store.dispose();
	});

	it('does not let the repair of a query overwrite a later successful install of another', async () => {
		const gate = new Deferred<Response>();
		const h = getHarness((id, n) => {
			if (id === 'A') {
				return n === 1 ? plainGot(doc('A0', 'ab')) : gate.promise;
			}
			return plainGot(doc('B1', 'abc'));
		});
		await h.connect();
		await h.store.get(asking('A'));
		h.emit(plainEnvelope('c1', [{ type: 'itemUpdated', id: 'd1', patch: append(5, 'zz') }]));
		await tick(0);
		expect(h.requests).toEqual(['A', 'A']);
		await h.store.get(asking('B'));
		gate.resolve(plainGot(doc('A-late', 'abcd')));
		await tick(0);
		expect(h.store.data()?.title).toBe('B1');
		h.store.dispose();
	});

	it('keeps the id it last held across an empty read of the same query, and re-reads when that row is added again', async () => {
		const h = getHarness((_, n) => plainGot(n === 1 ? doc('x', '') : null));
		await h.connect();
		await h.store.get(asking('A'));
		h.emit(plainEnvelope('c1', [{ type: 'itemDeleted', id: 'd1' }]));
		expect(h.store.data()).toBeUndefined();
		await h.store.get(asking('A'));
		expect(h.store.data()).toBeNull();
		expect(h.requests).toHaveLength(2);

		h.emit(plainEnvelope('c2', [{ type: 'itemAdded', id: 'd1', value: doc('again', '') }]));
		await tick(0);
		await tick(0);
		expect(h.requests).toHaveLength(3);
		h.store.dispose();
	});

	it('does not carry the id it last held to another query', async () => {
		const h = getHarness((id, n) => plainGot(n === 1 ? doc('x', '') : id === 'B' ? null : doc('x', '')));
		await h.connect();
		await h.store.get(asking('A'));
		h.emit(plainEnvelope('c1', [{ type: 'itemDeleted', id: 'd1' }]));
		await h.store.get(asking('B'));
		h.emit(plainEnvelope('c2', [{ type: 'itemAdded', id: 'd1', value: doc('again', '') }]));
		await tick(0);
		await tick(0);
		expect(h.requests).toHaveLength(2);
		h.store.dispose();
	});

	it('starts no read for a stale get view once a listener disposed the store at the start of the pass', async () => {
		const h = getHarness(() => plainGot(doc('A0', 'ab')));
		await h.connect();
		await h.store.get(asking('A'));
		h.store.on.refreshing((refreshing) => {
			if (refreshing) {
				h.store.dispose();
			}
		});
		h.emit(plainEnvelope('c1', [{ type: 'itemUpdated', id: 'd1', patch: append(5, 'zz') }]));
		await h.store.repair();
		await tick(60_000);
		expect(h.requests).toEqual(['A']);
	});

	it('publishes the stale pages when a get read establishes the stream', async () => {
		const h = harness((read) =>
			read.method === 'get'
				? got(4, doc('x', '', 'g'))
				: read.n === 1
					? plainPage(doc('a', '', 'r'))
					: page(4, doc('a', '', 'r'))
		);
		await h.store.connect();
		await h.store.hydrate();
		const seen: boolean[] = [];
		h.store.on.pages((pages) => seen.push(pages[0]?.stale === true));
		await h.store.get();
		expect(h.position()).toEqual([EPOCH, 4]);
		expect(seen).toContain(true);
		h.store.dispose();
	});

	it('publishes the stale get value when a list read establishes the stream', async () => {
		const h = harness((read) =>
			read.method === 'get'
				? read.n === 1
					? plainGot(doc('x', '', 'g'))
					: new Deferred<Response>().promise
				: page(4, doc('a', '', 'r'))
		);
		await h.store.connect();
		await h.store.get();
		let announced = 0;
		h.store.on.data(() => (announced += 1));
		await h.store.refresh();
		expect(h.position()).toEqual([EPOCH, 4]);
		expect(announced).toBe(1);
		h.store.dispose();
	});
});

describe('the two kinds of reset', () => {
	const key = 'sync-resource:stream-store:{"workspaceId":"workspace-1"}:view:v2:{"tag":"a"}';

	it('drops the rows no loaded view holds when the stream is abandoned, and caches none of them', async () => {
		const cache = new InMemoryCache();
		const h = harness(() => plainPage(doc('start', '')), { cache });
		await h.store.connect();
		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'c1',
			changes: [{ type: 'itemAdded', id: 'x', value: doc('live', '', 'x') }]
		});
		expect(h.store.items().map((item) => item.id)).toEqual(['x']);

		const manifest = resetManifest('reset-cursor');
		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'reset-cursor',
			changes: [],
			reset: manifest
		});
		expect(h.store.items()).toEqual([]);
		await tick(250);
		const saved = cache.peek<{ baseItems: readonly Doc[] }>(key);
		expect(saved).toBeDefined();
		expect(saved?.value.baseItems).toEqual([]);
		h.store.dispose();
	});

	it('keeps an acknowledged write pending when a resource reset applies in order before the position it waits for', async () => {
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await established(2, doc('start', ''), (read) => {
			if (read.method === 'mutate') {
				sent.push(new Headers(read.init?.headers));
				return gate.promise;
			}
			return new Deferred<Response>().promise;
		});
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		const named = (seq: number) =>
			update(
				seq,
				{ $set: { title: 'mine' } },
				{
					sourceMutationId: sent[0]?.get('x-mutation-id') ?? '',
					sourceClientId: sent[0]?.get('x-client-id') ?? ''
				}
			);
		gate.resolve(syncResponse(doc('mine'), named(5)));
		await write;
		expect(h.store.pending()).toHaveLength(1);

		const manifest = resetManifest('c3');
		h.emit(envelope(3, [{ type: 'reset', manifest }], { reset: manifest }));
		expect(h.position()).toEqual([EPOCH, 3]);
		expect(h.store.pending()).toHaveLength(1);
		expect(h.store.items()[0]?.title).toBe('mine');

		h.emit(title(4, 'four'));
		h.emit(named(5));
		expect(h.store.pending()).toHaveLength(0);
		h.store.dispose();
	});
});

describe('a list answer that installs nothing', () => {
	it('is an invalid response and proves no position', async () => {
		const h = harness((read) =>
			read.n === 1 ? plainPage(doc('old', '')) : syncResponse({}, readEnvelope([EPOCH, 5]))
		);
		await h.store.connect();
		await h.store.hydrate();
		const result = await h.store.refresh();
		expect(result.isErr() && result.error.code).toBe('validation');
		expect(h.position()).toBeUndefined();
		h.emit(title(5, 'five'));
		expect(h.store.items()[0]?.title).toBe('five');
		expect(h.position()).toBeUndefined();
		h.store.dispose();
	});
});

describe('the recovery scheduler', () => {
	it('does not let a timer that fires after progress spend the grace of the next gap', async () => {
		const h = await established(3);
		h.emit(title(5, 'five'));
		await tick(0);
		h.emit(title(4, 'four'));
		expect(h.position()).toEqual([EPOCH, 5]);
		await tick(1000);

		h.emit(title(7, 'seven'));
		await tick(0);
		expect(h.replays()).toBe(0);
		await tick(1000);
		expect(h.replays()).toBe(1);
		h.store.dispose();
	});

	it('counts a replay request before it is made, so a replay that answers at once keeps its progress', async () => {
		class AnsweringTransport extends ReplayTransport {
			answers = false;

			override requestReplay(): void {
				super.requestReplay();
				if (this.answers) {
					this.emit(title(4, 'four'));
				}
			}
		}
		const transport = new AnsweringTransport();
		const h = harness(() => page(3, doc('start', '')), { transport });
		await h.store.hydrate();
		await tick(0);
		transport.answers = true;
		h.emit(title(5, 'five'));
		await tick(0);
		await tick(1000);
		expect(h.replays()).toBe(1);
		expect(h.position()).toEqual([EPOCH, 5]);

		h.emit(title(7, 'seven'));
		await tick(0);
		expect(h.replays()).toBe(1);
		await tick(1000);
		expect(h.replays()).toBe(2);
		h.store.dispose();
	});
});

describe('leaving a stream while envelopes are missing', () => {
	const cursorPage = (cursor: string, ...items: Doc[]) =>
		syncResponse({ items }, {
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor,
			changes: []
		} satisfies SyncEnvelope);

	it('reads every view again, the one an opaque read just installed too, when envelopes were missing', async () => {
		const perTag = new Map<string, number>();
		const h = harness((read) => {
			const n = (perTag.get(read.tag ?? '') ?? 0) + 1;
			perTag.set(read.tag ?? '', n);
			if (read.tag === 'a' && n >= 2) {
				return cursorPage('c6', doc('six', '', 'x'));
			}
			return read.tag === 'b' && n === 2 ? cursorPage('c6', doc('six', '', 'x')) : page(3, doc('start', '', 'x'));
		});
		await h.store.hydrate();
		await h.store.list({ tag: 'b' }).refresh();
		h.emit(update(5, { $set: { title: 'five' } }, {}, 'x'));
		await h.store.refresh();
		expect(h.store.items()[0]?.title).toBe('six');
		// The repair pass that started inside the settling read joined that read, so the view is read at the next pass.
		await tick(1000);
		await tick(0);
		expect(h.store.items()[0]?.title).toBe('six');
		expect(h.cursor()).toBe('c6');
		expect(perTag.get('a')).toBe(3);
		expect(perTag.get('b')).toBe(2);
		h.store.dispose();
	});

	// The opaque answer predates the held envelope, which is discarded with the stream: only another read brings it.
	it('does not keep an opaque answer that predates a held envelope', async () => {
		let reads = 0;
		const h = harness(() => {
			reads += 1;
			if (reads === 1) {
				return page(3, doc('start', '', 'x'));
			}
			return reads === 2 ? cursorPage('c2', doc('start', '', 'x')) : cursorPage('c5', doc('five', '', 'x'));
		});
		await h.store.hydrate();
		h.emit(update(5, { $set: { title: 'five' } }, {}, 'x'));
		await h.store.refresh();
		expect(h.store.pages()[0]?.stale).toBe(true);
		await tick(1000);
		await tick(0);
		expect(reads).toBe(3);
		expect(h.store.items()[0]?.title).toBe('five');
		expect(h.store.pages()[0]?.stale).toBe(false);
		h.store.dispose();
	});

	it('settles an acknowledged command and reads again when a held envelope cannot be applied', async () => {
		let failing = false;
		const gate = new Deferred<Response>();
		const sent: Headers[] = [];
		const h = await established(
			3,
			doc('start', ''),
			(read) => {
				if (read.method === 'mutate') {
					sent.push(new Headers(read.init?.headers));
					return gate.promise;
				}
				return page(9, doc('start', ''));
			},
			() => {
				if (failing) {
					throw new Error('matchesQuery failed');
				}
				return true;
			}
		);
		const write = h.store.mutate({ query: { id: 'd1' }, input: { title: 'mine' } });
		await tick(0);
		const mine = update(
			5,
			{ $set: { title: 'mine' } },
			{ sourceMutationId: sent[0]?.get('x-mutation-id') ?? '', sourceClientId: sent[0]?.get('x-client-id') ?? '' }
		);
		gate.resolve(syncResponse(doc('mine'), mine));
		await write;
		expect(h.store.pending()).toHaveLength(1);
		failing = true;
		expect(() => h.transport.options?.onHead?.(['other', 1])).not.toThrow();
		failing = false;
		expect(h.store.pending()).toHaveLength(0);
		await tick(0);
		await tick(0);
		expect(h.counts.list).toBe(2);
		h.store.dispose();
	});

	it('runs a read again that was asked of a stream the store has left since', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const first = h.store.refresh();
		await tick(0);
		gate('a:1').resolve(pageAt([EPOCH, 3], doc('start', '', 'x')));
		await first;
		expect(h.position()).toEqual([EPOCH, 3]);

		const older = h.store.refresh();
		await tick(0);
		const opaque = h.store.list({ tag: 'b' }).refresh();
		await tick(0);
		gate('b:1').resolve(cursorPage('plain', doc('plain', '', 'x')));
		await opaque;
		expect(h.position()).toBeUndefined();
		const newer = h.store.list({ tag: 'c' }).refresh();
		await tick(0);
		gate('c:1').resolve(pageAt([EPOCH, 6], doc('six', '', 'x')));
		await newer;
		expect(h.position()).toEqual([EPOCH, 6]);

		gate('a:2').resolve(pageAt([EPOCH, 3], doc('three', '', 'x')));
		await tick(0);
		gate('a:3')?.resolve(pageAt([EPOCH, 6], doc('newest', '', 'x')));
		await older;
		expect(h.store.items()[0]?.title).toBe('newest');
		h.store.dispose();
	});
});

describe('re-application after a positioned read follows the stream position', () => {
	const at = (epoch: string, seq: number, id: string, value: string): SyncEnvelope => ({
		...update(seq, { $set: { title: value } }, {}, id),
		pos: [epoch, seq]
	});

	it('applies an envelope received before a later read started but applied after its position', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const first = h.store.refresh();
		await tick(0);
		h.emit(update(2, { $set: { title: 'two' } }, {}, 'x'));
		const second = h.store.list({ tag: 'b' }).refresh();
		await tick(0);
		gate('a:1').resolve(pageAt([EPOCH, 0], doc('zero', '', 'x')));
		await first;
		h.emit(update(1, { $set: { title: 'one' } }, {}, 'x'));
		expect(h.position()).toEqual([EPOCH, 2]);
		gate('b:1').resolve(pageAt([EPOCH, 0], doc('zero', '', 'x')));
		await second;
		expect(h.store.list({ tag: 'b' }).items()[0]?.title).toBe('two');
		expect(h.store.items()[0]?.title).toBe('two');
		h.store.dispose();
	});

	it('never applies an envelope of another epoch over a read of the epoch the stream holds', async () => {
		const { h, gate } = gated();
		await h.store.connect();
		const first = h.store.refresh();
		const second = h.store.list({ tag: 'b' }).refresh();
		await tick(0);
		h.emit(at('old', 2, 'x', 'old-two'));
		h.emit(at('new', 2, 'y', 'y-new'));
		gate('a:1').resolve(pageAt(['new', 1], doc('x-base', '', 'x'), doc('y-base', '', 'y')));
		await first;
		expect(h.position()).toEqual(['new', 2]);
		gate('b:1').resolve(pageAt(['new', 1], doc('x-base', '', 'x'), doc('y-base', '', 'y')));
		await second;
		const titles = h.store
			.list({ tag: 'b' })
			.items()
			.map((item) => item.title);
		expect(titles).toEqual(['x-base', 'y-new']);
		h.store.dispose();
	});
});

describe('a reset envelope without a position', () => {
	it('reads every loaded view again, two lists and a get', async () => {
		const h = harness((read) => (read.method === 'get' ? plainGot() : plainPage(doc('start', ''))));
		function plainGot() {
			return syncResponse(doc('start', ''), {
				managerKey: 'stream-store',
				scope: 'workspace-1',
				cursor: 'plain',
				changes: []
			} satisfies SyncEnvelope);
		}
		await h.store.connect();
		await h.store.hydrate();
		await h.store.list({ tag: 'b' }).refresh();
		await h.store.get();
		expect(h.counts).toMatchObject({ list: 2, get: 1 });
		const manifest = resetManifest('c9');
		h.emit({
			managerKey: 'stream-store',
			scope: 'workspace-1',
			cursor: 'c9',
			changes: [],
			reset: manifest
		});
		await tick(0);
		await tick(0);
		expect(h.counts).toMatchObject({ list: 4, get: 2 });
		h.store.dispose();
	});
});
