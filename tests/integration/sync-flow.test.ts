import { afterEach, beforeEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	getSyncRuntime,
	resetSyncConfiguration,
	type ManagerTypeShape,
	type MethodType,
	type SyncEnvelope,
	type SyncPosition
} from '../../src/client/core.ts';
import {
	httpSharedSyncRelease,
	httpSharedSyncStream,
	manager,
	MemoryManagerOutbox,
	resource,
	type ManagerHttpHandlerArgs
} from '../../src/server/index.ts';
import {
	publishSharedStreamEnvelope,
	registerSharedStreamSubscription,
	resetSharedStreamForTests
} from '../../src/server/streamMultiplexer.ts';
import { stableStringify } from '../../src/shared/stableJson.ts';
import { noopCache } from '../fixtures/clientRuntime.ts';
import { idSchema, workspaceParams } from '../fixtures/schemas.ts';
import { outboxReading } from '../fixtures/sharedStream.ts';
import { createSyncTestSystem, Deferred, NOTES_CACHE_KEY, type Note } from '../fixtures/syncSystem.ts';

beforeEach(() => {
	resetSyncConfiguration();
	resetSharedStreamForTests();
});

afterEach(() => {
	resetSyncConfiguration();
	resetSharedStreamForTests();
});

describe('authoritative synchronization flow', () => {
	it('hydrates, commits optimistic writes, replays missed envelopes, and repairs a retention gap', async () => {
		const system = createSyncTestSystem();
		system.database.seed('workspace-1', [{ id: 'note-1', title: 'Initial' }]);
		const store = system.createStore();

		try {
			const hydration = await store.hydrate();
			expect(hydration.isOk()).toBe(true);
			expect(store.items()).toEqual([{ id: 'note-1', title: 'Initial' }]);
			expect(system.database.operations).toEqual(['list:workspace-1']);

			const commit = system.database.pauseNextCommit();
			const addPromise = store.add({
				input: { id: 'note-2', title: 'Optimistic' }
			});
			await Promise.resolve();
			expect(store.items()).toEqual([
				{ id: 'note-1', title: 'Initial' },
				{ id: 'note-2', title: 'Optimistic' }
			]);
			expect(store.isPending()).toBe(true);
			expect(system.database.read('workspace-1', 'note-2')).toBeUndefined();

			commit.resolve(undefined);
			const addResult = await addPromise;
			expect(addResult.isOk()).toBe(true);
			await system.transport.waitForEnvelopeCount(1);
			expect(system.database.read('workspace-1', 'note-2')).toEqual({
				id: 'note-2',
				title: 'Optimistic'
			});
			expect(system.persistence.mutationWrites).toHaveLength(1);
			expect(system.persistence.envelopeWrites).toHaveLength(1);
			expect(system.transport.received[0]?.changes).toEqual([
				{
					type: 'itemAdded',
					id: 'note-2',
					value: { id: 'note-2', title: 'Optimistic' }
				}
			]);
			expect(store.isPending()).toBe(false);

			system.transport.disconnect();
			const bound = system.manager.bind({ workspaceId: 'workspace-1' });
			const missedOne = await bound.add(
				{ input: { id: 'note-3', title: 'Missed one' } },
				{ mutationId: 'server-mutation-1' }
			);
			const missedTwo = await bound.add(
				{ input: { id: 'note-4', title: 'Missed two' } },
				{ mutationId: 'server-mutation-2' }
			);
			expect(missedOne.isOk()).toBe(true);
			expect(missedTwo.isOk()).toBe(true);
			expect(store.items().map((note) => note.id)).toEqual(['note-1', 'note-2']);

			await system.transport.reconnect();
			await system.transport.waitForEnvelopeCount(3);
			expect(store.items().map((note) => note.id)).toEqual(['note-1', 'note-2', 'note-3', 'note-4']);
			expect(system.transport.received.slice(1, 3).map((envelope) => envelope.changes[0]?.type)).toEqual([
				'itemAdded',
				'itemAdded'
			]);

			system.transport.disconnect();
			system.persistence.setRetention(1);
			const retainedOne = await bound.add(
				{ input: { id: 'note-5', title: 'Retention one' } },
				{ mutationId: 'server-mutation-3' }
			);
			const retainedTwo = await bound.add(
				{ input: { id: 'note-6', title: 'Retention two' } },
				{ mutationId: 'server-mutation-4' }
			);
			expect(retainedOne.isOk()).toBe(true);
			expect(retainedTwo.isOk()).toBe(true);
			expect(system.persistence.retained('notes:workspace-1')).toHaveLength(1);

			await system.transport.reconnect();
			await system.transport.waitForEnvelopeCount(4);
			const resetEnvelope = system.transport.received[3];
			expect(resetEnvelope?.reset).toMatchObject({
				scope: 'notes:workspace-1',
				reason: 'retention_gap'
			});
			const repair = await store.repair();
			expect(repair.isOk()).toBe(true);
			expect(store.items()).toEqual(system.database.list('workspace-1'));

			store.dispose();
			await Promise.resolve();
			expect(system.cache.peek(NOTES_CACHE_KEY)?.value).toMatchObject({
				baseItems: system.database.list('workspace-1')
			});
		} finally {
			store.dispose();
			await system.transport.close();
		}
	});

	it('rolls back an optimistic write when the authoritative database commit fails', async () => {
		const system = createSyncTestSystem();
		const initial: readonly Note[] = [{ id: 'note-1', title: 'Initial' }];
		system.database.seed('workspace-1', initial);
		const store = system.createStore();

		try {
			expect((await store.hydrate()).isOk()).toBe(true);
			system.database.failNextCommit('database unavailable');
			const result = await store.mutate({
				query: { id: 'note-1' },
				input: { title: 'Optimistic title' }
			});

			expect(result.isErr()).toBe(true);
			if (result.isErr()) {
				expect(result.error.message).toBe('database unavailable');
				expect(result.error.recovery).toEqual({
					restored: true,
					source: 'memory'
				});
			}
			expect(store.items()).toEqual(initial);
			expect(system.database.read('workspace-1', 'note-1')).toEqual(initial[0]);
			expect(system.persistence.mutationWrites).toHaveLength(0);
			expect(system.persistence.envelopeWrites).toHaveLength(0);
			expect(store.isPending()).toBe(false);
		} finally {
			store.dispose();
			await system.transport.close();
		}
	});
});

// The real manager, outbox and shared stream behind the real runtime transport, with subscribers that follow the store
// rule: ignore a position at or below the one held, apply the next one. Each subscriber must end with every position
// applied exactly once, in order.
describe('replay by position between stores that share one stream', () => {
	const WORKSPACE = 'ws-1';
	const BASE = `http://sync.test/workspaces/${WORKSPACE}`;
	const params = { workspaceId: WORKSPACE };
	type Hook = (run: () => Promise<Response>, index: number) => Promise<Response>;

	beforeEach(() => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
	});

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	async function settle(turns = 40): Promise<void> {
		for (let turn = 0; turn < turns; turn += 1) {
			await vi.advanceTimersByTimeAsync(1);
		}
	}

	function createHarness() {
		const hooks: { stream?: Hook; connect?: Hook } = {};
		const counts = { connect: 0 };
		const connectCursors: (string | null)[] = [];
		const docs = manager({
			key: 'docs',
			resource: resource(workspaceParams, (method) => ({
				get: method.get({ output: idSchema, handler: ({ ctx }) => ctx.ok({ id: 'x' }) }),
				add: method.add({
					input: idSchema,
					output: idSchema,
					handler: ({ input, ctx }) => ctx.ok({ id: input.id })
				})
			})),
			authorize: () => true,
			scope: (value) => value.workspaceId
		});
		const bound = docs.bind(params);
		const handlers = docs.http as unknown as Record<
			string,
			(args: ManagerHttpHandlerArgs<undefined, typeof params>) => Promise<Response>
		>;
		configureSync({
			cache: { adapter: noopCache },
			batchConnect: false,
			fetch: async (input, init) => {
				const request = new Request(
					input instanceof Request ? input : new URL(String(input), 'http://sync.test'),
					init
				);
				const url = new URL(request.url);
				if (url.pathname === '/api/sync-resource/stream') {
					const run = () => httpSharedSyncStream(request);
					return hooks.stream ? hooks.stream(run, 0) : run();
				}
				if (url.pathname === '/api/sync-resource/release') {
					return httpSharedSyncRelease(request);
				}
				counts.connect += 1;
				connectCursors.push(url.searchParams.get('after'));
				const run = () => handlers.connect!({ request, params });
				return hooks.connect ? hooks.connect(run, counts.connect) : run();
			}
		});
		let added = 0;
		return {
			hooks,
			counts,
			connectCursors,
			scope: bound.scope,
			async add(): Promise<void> {
				added += 1;
				expect((await bound.add({ input: { id: `n${added}` } })).isOk()).toBe(true);
			},
			// The head a read of the scope would carry: the state a store that read now holds.
			async head(): Promise<{ readonly cursor: string; readonly pos: SyncPosition }> {
				const response = await handlers.get!({ request: new Request(`${BASE}/docs/get`), params });
				const body = (await response.json()) as { envelope: { cursor: string; pos: SyncPosition } };
				return body.envelope;
			}
		};
	}

	type Harness = ReturnType<typeof createHarness>;

	class FakeStore {
		epoch: string | undefined;
		seq = 0;
		cursor: string | undefined;
		readonly applied: number[] = [];
		readonly resets: SyncEnvelope[] = [];
		// What a store does when it is told to read again.
		onReset: (() => void) | undefined;

		private readonly harness: Harness;

		constructor(harness: Harness) {
			this.harness = harness;
		}

		async read(): Promise<void> {
			const head = await this.harness.head();
			[this.epoch, this.seq] = head.pos;
			this.cursor = head.cursor;
		}

		subscribe(signal = new AbortController().signal) {
			return getSyncRuntime().transport.subscribe({
				connectUrl: `${BASE}/docs/connect`,
				managerKey: 'docs',
				scope: this.harness.scope,
				signal,
				getCursor: () => this.cursor,
				getPosition: () => (this.epoch === undefined ? undefined : [this.epoch, this.seq]),
				onEnvelope: (envelope) => this.receive(envelope)
			});
		}

		private receive(envelope: SyncEnvelope): void {
			if (envelope.reset) {
				this.resets.push(envelope);
				this.onReset?.();
				return;
			}
			if (!envelope.pos || envelope.pos[1] <= this.seq) {
				return;
			}
			expect(envelope.pos[1]).toBe(this.seq + 1);
			this.epoch = envelope.pos[0];
			this.seq = envelope.pos[1];
			this.cursor = envelope.cursor;
			this.applied.push(this.seq);
		}
	}

	it('R1a: a store restored at c1 that registers after another store got c2 by replay still receives c2', async () => {
		const h = createHarness();
		await h.add();
		const gate = new Deferred();
		h.hooks.connect = async (run, index) => {
			if (index === 1) {
				await gate.promise;
			}
			return run();
		};
		const a = new FakeStore(h);
		const b = new FakeStore(h);
		await a.read();
		await b.read();
		const subscribedA = a.subscribe();
		await settle();
		await h.add();
		gate.resolve();
		expect((await subscribedA).isOk()).toBe(true);
		await settle();
		expect(a.applied).toEqual([2]);

		expect((await b.subscribe()).isOk()).toBe(true);
		await settle();
		await h.add();
		await settle();

		expect({ a: a.applied, b: b.applied }).toEqual({ a: [2, 3], b: [2, 3] });
		expect(h.connectCursors).toHaveLength(2);
	});

	it('R1c: two stores that hold c1 when one registration is in flight both receive the c2 that arrives meanwhile', async () => {
		const h = createHarness();
		await h.add();
		const gate = new Deferred();
		h.hooks.connect = async (run, index) => {
			if (index === 1) {
				await gate.promise;
			}
			return run();
		};
		const a = new FakeStore(h);
		const b = new FakeStore(h);
		await a.read();
		await b.read();
		const subscribedA = a.subscribe();
		await settle();
		const subscribedB = b.subscribe();
		await settle();
		await h.add();
		gate.resolve();
		expect((await subscribedA).isOk() && (await subscribedB).isOk()).toBe(true);
		await settle();
		await h.add();
		await settle();

		expect({ a: a.applied, b: b.applied }).toEqual({ a: [2, 3], b: [2, 3] });
		expect(h.counts.connect).toBe(1);
	});

	it('R1d: a registration that received c2 into its pending buffer, failed before confirmation and retried still delivers c2', async () => {
		const h = createHarness();
		await h.add();
		const failure = new Deferred();
		h.hooks.connect = async (run, index) => {
			if (index === 1) {
				await run();
				await h.add();
				await failure.promise;
				return new Response('down', { status: 500 });
			}
			return run();
		};
		const store = new FakeStore(h);
		await store.read();
		void store.subscribe();
		await settle();
		failure.resolve();
		await settle();
		await vi.advanceTimersByTimeAsync(1000);
		await settle();
		expect(h.counts.connect).toBe(2);
		await h.add();
		await settle();

		expect(store.applied).toEqual([2, 3]);
	});

	it('R2: a store that joined at c1 still receives c2 after the other joined store read c2 before the registration was sent', async () => {
		const h = createHarness();
		await h.add();
		const gate = new Deferred();
		h.hooks.stream = async (run) => {
			await gate.promise;
			return run();
		};
		const a = new FakeStore(h);
		const b = new FakeStore(h);
		await a.read();
		await b.read();
		void a.subscribe();
		void b.subscribe();
		await settle();
		await h.add();
		await b.read();
		gate.resolve();
		await settle();
		await h.add();
		await settle();

		expect(h.counts.connect).toBe(1);
		expect({ a: a.applied, b: b.applied }).toEqual({ a: [2, 3], b: [3] });
	});

	it('R4: a store holding a position of an evicted epoch is told to read again and no reset reaches the current store', async () => {
		const h = createHarness();
		await h.add();
		const current = new FakeStore(h);
		await current.read();
		const stale = new FakeStore(h);
		[stale.epoch, stale.seq, stale.cursor] = ['evicted', 4, 'evicted-cursor'];
		const subscribed = [current.subscribe(), stale.subscribe()];
		await settle();
		expect((await Promise.all(subscribed)).every((result) => result.isOk())).toBe(true);
		await settle();
		await h.add();
		await settle();

		expect({
			connects: h.counts.connect,
			stale: stale.resets.map((envelope) => envelope.reset?.reason),
			applied: current.applied,
			resets: current.resets
		}).toEqual({ connects: 1, stale: ['retention_gap'], applied: [2], resets: [] });
	});

	it('R6: a store told to read again whose read is below what the entry delivered receives the envelopes between, with no later head', async () => {
		const h = createHarness();
		await h.add();
		const current = new FakeStore(h);
		await current.read();
		expect((await current.subscribe()).isOk()).toBe(true);
		const snapshot = await h.head();
		const stale = new FakeStore(h);
		[stale.epoch, stale.seq, stale.cursor] = ['evicted', 4, 'evicted-cursor'];
		await h.add();
		await settle();
		expect(current.applied).toEqual([2]);
		// The re-read the store makes when it is told is served from a snapshot older than what the entry delivered.
		stale.onReset = () => {
			[stale.epoch, stale.seq] = snapshot.pos;
			stale.cursor = snapshot.cursor;
			getSyncRuntime().transport.requestReplay?.({
				connectUrl: `${BASE}/docs/connect`,
				managerKey: 'docs',
				scope: h.scope
			});
		};
		expect((await stale.subscribe()).isOk()).toBe(true);
		await settle();

		expect({ stale: stale.applied, current: current.applied, connects: h.counts.connect }).toEqual({
			stale: [2],
			current: [2],
			connects: 2
		});
	});

	it('R3c: a subscriber without onReconnect receives one reset instead of the envelopes that overflowed the pending buffer', async () => {
		const h = createHarness();
		await h.add();
		const confirm = new Deferred();
		h.hooks.connect = async (run, index) => {
			const response = await run();
			if (index === 1) {
				await confirm.promise;
			}
			return response;
		};
		const store = new FakeStore(h);
		await store.read();
		const subscribed = store.subscribe();
		await settle();
		for (let index = 0; index < 257; index += 1) {
			await h.add();
		}
		confirm.resolve();
		expect((await subscribed).isOk()).toBe(true);
		await settle();

		expect(store.applied).toEqual([]);
		expect(store.resets).toHaveLength(1);
		expect(store.resets[0]?.reset).toEqual({ scope: h.scope, reason: 'retention_gap' });
	});
});

// Real stores behind the real runtime transport and a real shared stream over a log that assigns no positions: the
// cursors are opaque, so a store that joins behind the scope can only read again.
describe('a scope without positions', () => {
	interface Row {
		readonly id: string;
		readonly title: string;
	}
	interface RowsManager extends ManagerTypeShape {
		readonly key: 'rows';
		readonly params: { readonly workspaceId: string };
		readonly methods: {
			readonly list: MethodType<{ readonly limit: number }, never, { readonly items: readonly Row[] }>;
		};
	}
	const SCOPE = 'rows:workspace-1';

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	async function settle(turns = 40): Promise<void> {
		for (let turn = 0; turn < turns; turn += 1) {
			await vi.advanceTimersByTimeAsync(1);
		}
	}

	function createServer() {
		const log: SyncEnvelope[] = [{ managerKey: 'rows', scope: SCOPE, cursor: 'c1', changes: [] }];
		let title = 'one';
		const streams: AbortController[] = [];
		const counts = { connects: 0, reads: 0 };
		const persistence = outboxReading((_scope, cursor) => {
			const index = log.findIndex((envelope) => envelope.cursor === cursor);
			return { cursorFound: index >= 0, retainedEnvelopeCount: log.length, envelopes: log.slice(index + 1) };
		});
		const head = () => log.at(-1)?.cursor;
		configureSync({
			cache: { adapter: noopCache },
			batchConnect: false,
			fetch: async (input, init) => {
				const url = new URL(input instanceof Request ? input.url : String(input), 'http://sync.test');
				if (url.pathname === '/api/sync-resource/stream') {
					const abort = new AbortController();
					streams.push(abort);
					return httpSharedSyncStream(
						new Request(url, {
							...init,
							signal: AbortSignal.any([abort.signal, init?.signal ?? abort.signal])
						})
					);
				}
				if (url.pathname === '/notes/connect') {
					counts.connects += 1;
					registerSharedStreamSubscription({
						request: new Request(url, init),
						managerKey: 'rows',
						scope: SCOPE,
						afterCursor: url.searchParams.get('after') ?? undefined,
						replayLimit: 100,
						persistence,
						nextCursor: () => head() ?? ''
					});
					return Response.json({ isOk: true, isError: false, value: { scope: SCOPE } });
				}
				counts.reads += 1;
				// The second family holds a row of its own, so nothing but a read of it can bring it current.
				const query: { readonly limit?: number } = JSON.parse(url.searchParams.get('query') ?? '{}');
				return Response.json({
					isOk: true,
					isError: false,
					value: { items: [{ id: query.limit === 5 ? 'other' : 'row', title }] },
					envelope: { managerKey: 'rows', scope: SCOPE, cursor: head(), changes: [] }
				});
			}
		});
		return {
			counts,
			// The stream ends the way a dropped connection does.
			dropStream: () => streams.at(-1)?.abort(),
			commit(next: string, publish: boolean): void {
				title = next;
				const envelope: SyncEnvelope = {
					managerKey: 'rows',
					scope: SCOPE,
					cursor: `c${log.length + 1}`,
					changes: [{ type: 'itemUpdated', id: 'row', value: { id: 'row', title: next } }]
				};
				log.push(envelope);
				if (publish) {
					publishSharedStreamEnvelope(envelope);
				}
			}
		};
	}

	const createRowsStore = () =>
		createStore<RowsManager>({
			key: 'rows',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => '/notes',
			query: () => ({ limit: 10 })
		});

	it('R5: a store that joins behind the scope reads every loaded view again, and the store that is current is not served a replay or told anything', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		resetSharedStreamForTests();
		const server = createServer();
		const current = createRowsStore();
		const behind = createRowsStore();
		try {
			expect((await current.hydrate()).isOk()).toBe(true);
			expect((await behind.refresh()).isOk()).toBe(true);
			expect((await behind.list({ limit: 5 }).refresh()).isOk()).toBe(true);
			expect((await current.connect()).isOk()).toBe(true);
			// c2 arrives live; c3 reaches the current store through its re-registration after the stream dropped.
			server.commit('two', true);
			await settle();
			server.commit('three', false);
			server.dropStream();
			await vi.advanceTimersByTimeAsync(1000);
			await settle();
			expect(current.items()).toEqual([{ id: 'row', title: 'three' }]);
			const before = { ...server.counts };

			expect((await behind.connect()).isOk()).toBe(true);
			await settle();

			// Only the store that joined behind read: once for each of its two views.
			expect({
				connects: server.counts.connects - before.connects,
				reads: server.counts.reads - before.reads
			}).toEqual({ connects: 0, reads: 2 });
			expect({
				current: current.items(),
				behind: behind.items(),
				behindOther: behind.list({ limit: 5 }).items()
			}).toEqual({
				current: [{ id: 'row', title: 'three' }],
				behind: [{ id: 'row', title: 'three' }],
				behindOther: [{ id: 'other', title: 'three' }]
			});
		} finally {
			current.dispose();
			behind.dispose();
		}
	});
});

// A real store, the real runtime, shared stream and manager, and a raw subscriber that holds a checkpoint the server
// cannot continue from and never moves. Nothing is written during the setup: whatever the transport and the store do
// with each other has to come to rest by itself.
describe('an entry whose first subscriber holds a checkpoint the server refuses', () => {
	const params = { workspaceId: 'ws-1' };
	const anyQuery = { parse: (value: unknown) => (value ?? {}) as Record<string, never> };
	const rowsOutput = { parse: (value: unknown) => value as { items: { id: string }[] } };

	beforeEach(() => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
	});

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it.each([
		['an epoch the server no longer has', () => ['evicted', 4] as SyncPosition, 0, { connects: 3, reads: 3 }],
		[
			'a position the current epoch no longer retains',
			(epoch: string) => [epoch, 0] as SyncPosition,
			0,
			{ connects: 2, reads: 2 }
		],
		// Every request after the first replaces the replay before the log answers it, so the server never refuses.
		[
			'an epoch the server no longer has, on a log slower than a request',
			() => ['evicted', 4] as SyncPosition,
			100,
			{ connects: 2, reads: 2 }
		]
	])(
		'rests with a current store when the raw subscriber holds %s',
		async (_name, stalePosition, logDelay, expected) => {
			const rows: { id: string }[] = [];
			const log = new MemoryManagerOutbox();
			const docs = manager({
				key: 'docs',
				resource: resource(workspaceParams, (method) => ({
					list: method.list({
						query: anyQuery,
						output: rowsOutput,
						handler: ({ ctx }) => ctx.ok({ items: [...rows] })
					}),
					add: method.add({
						input: idSchema,
						output: idSchema,
						handler: ({ input, ctx }) =>
							ctx.ok({
								output: { id: input.id },
								sourceCommit: {
									async commit() {
										rows.push({ id: input.id });
										return ctx.ok();
									}
								}
							})
					})
				})),
				authorize: () => true,
				scope: (value) => value.workspaceId,
				outbox: {
					append: (envelope) => log.append(envelope),
					head: (scope) => log.head(scope),
					latestCursor: (scope) => log.latestCursor(scope),
					async readAfter(scope, cursor, limit) {
						await new Promise((resolve) => setTimeout(resolve, logDelay));
						return log.readAfter(scope, cursor, limit);
					}
				}
			});
			const handlers = docs.http as unknown as Record<
				string,
				(args: ManagerHttpHandlerArgs<undefined, typeof params>) => Promise<Response>
			>;
			const counts = { connects: 0, reads: 0 };
			const gate = new Deferred();
			configureSync({
				cache: { adapter: noopCache },
				batchConnect: false,
				fetch: async (input, init) => {
					const request = new Request(
						input instanceof Request ? input : new URL(String(input), 'http://sync.test'),
						init
					);
					const { pathname } = new URL(request.url);
					if (pathname === '/api/sync-resource/stream') {
						return httpSharedSyncStream(request);
					}
					if (pathname === '/api/sync-resource/release') {
						return httpSharedSyncRelease(request);
					}
					const method = pathname.split('/').at(-1) ?? '';
					if (method === 'connect') {
						counts.connects += 1;
						if (counts.connects === 1) {
							await gate.promise;
						}
						// A network round trip, so each request takes time as it does for real.
						await new Promise((resolve) => setTimeout(resolve, 5));
					} else {
						counts.reads += 1;
					}
					return handlers[method]!({ request, params });
				}
			});
			const getUrl = () => 'http://sync.test/workspaces/ws-1/docs';
			const store = createStore<typeof docs.type>({ key: 'docs', params, getUrl, query: () => ({}) });
			const settle = async () => {
				for (let turn = 0; turn < 100; turn += 1) {
					await vi.advanceTimersByTimeAsync(1);
				}
			};
			try {
				const subscribed = vi.spyOn(getSyncRuntime().transport, 'subscribe');
				const bound = docs.bind(params);
				expect((await bound.add({ input: { id: 'n1' } })).isOk()).toBe(true);
				const listed = await handlers.list!({ request: new Request(`${getUrl()}/list`), params });
				const epoch = ((await listed.json()) as { envelope: { pos: SyncPosition } }).envelope.pos[0];
				const position = stalePosition(epoch);
				// The raw subscriber registers first and its answer is held while the store reads and joins.
				const raw = getSyncRuntime().transport.subscribe({
					connectUrl: `${getUrl()}/connect`,
					managerKey: 'docs',
					scope: `sync-resource:docs:${stableStringify(params)}`,
					signal: new AbortController().signal,
					getCursor: () => 'gone-cursor',
					getPosition: () => position,
					onEnvelope() {}
				});
				await settle();
				expect((await store.refresh()).isOk()).toBe(true);
				const joined = store.connect();
				await settle();
				gate.resolve();
				await settle();
				expect((await joined).isOk() && (await raw).isOk()).toBe(true);

				const rested = { ...counts };
				await settle();
				await vi.advanceTimersByTimeAsync(120_000);
				await vi.advanceTimersByTimeAsync(120_000);
				expect(counts).toEqual(rested);
				expect(counts).toEqual(expected);
				expect(store.items()).toEqual([{ id: 'n1' }]);

				// The store ends with a position of the current epoch.
				const storeCall = subscribed.mock.calls.find(([options]) => options.onRegistered !== undefined);
				expect(storeCall?.[0].getPosition?.()?.[0]).toBe(epoch);
			} finally {
				store.dispose();
			}
		}
	);
});

// A server whose log keeps no envelopes can still position them: a store that reads after a write establishes the
// position, asks for one replay and then rests.
describe('a server whose outbox retains nothing', () => {
	const params = { workspaceId: 'ws-1' };
	const anyQuery = { parse: (value: unknown) => (value ?? {}) as Record<string, never> };
	const rowsOutput = { parse: (value: unknown) => value as { items: { id: string }[] } };

	beforeEach(() => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
	});

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it('establishes after a write and a read, asks one replay and does not loop', async () => {
		const rows: { id: string }[] = [];
		const docs = manager({
			key: 'docs',
			resource: resource(workspaceParams, (method) => ({
				list: method.list({
					query: anyQuery,
					output: rowsOutput,
					handler: ({ ctx }) => ctx.ok({ items: [...rows] })
				}),
				add: method.add({
					input: idSchema,
					output: idSchema,
					handler: ({ input, ctx }) =>
						ctx.ok({
							output: { id: input.id },
							sourceCommit: {
								async commit() {
									rows.push({ id: input.id });
									return ctx.ok();
								}
							}
						})
				})
			})),
			authorize: () => true,
			scope: (value) => value.workspaceId,
			outbox: new MemoryManagerOutbox(0)
		});
		const handlers = docs.http as unknown as Record<
			string,
			(args: ManagerHttpHandlerArgs<undefined, typeof params>) => Promise<Response>
		>;
		let connects = 0;
		configureSync({
			cache: { adapter: noopCache },
			batchConnect: false,
			fetch: async (input, init) => {
				const request = new Request(
					input instanceof Request ? input : new URL(String(input), 'http://sync.test'),
					init
				);
				const url = new URL(request.url);
				if (url.pathname === '/api/sync-resource/stream') {
					return httpSharedSyncStream(request);
				}
				if (url.pathname === '/api/sync-resource/release') {
					return httpSharedSyncRelease(request);
				}
				const method = url.pathname.split('/').at(-1) ?? '';
				connects += method === 'connect' ? 1 : 0;
				return handlers[method]!({ request, params });
			}
		});
		const store = createStore<typeof docs.type>({
			key: 'docs',
			params,
			getUrl: () => 'http://sync.test/workspaces/ws-1/docs',
			query: () => ({})
		});
		const settle = async () => {
			for (let turn = 0; turn < 40; turn += 1) {
				await vi.advanceTimersByTimeAsync(1);
			}
		};

		await store.connect();
		expect((await store.add({ input: { id: 'n1' } })).isOk()).toBe(true);
		await store.refresh();
		await settle();
		const afterSettling = connects;
		await vi.advanceTimersByTimeAsync(120_000);
		expect(connects).toBe(afterSettling);
		expect(afterSettling).toBe(2);
		expect(store.items()).toEqual([{ id: 'n1' }]);
		expect(store.error()).toBeNull();
		store.dispose();
	});
});
