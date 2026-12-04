import { afterEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	change,
	manager,
	MemoryManagerOutbox,
	resource,
	type ManagerMutationRecord,
	type ManagerOutbox,
	type ManagerRealtimeBus,
	type ManagerSyncPersistence,
	type SyncChange,
	type SyncEnvelope,
	type SyncPosition
} from '../../src/server/index.ts';
import { resetSharedStreamForTests } from '../../src/server/streamMultiplexer.ts';
import { idSchema, workspaceParams } from '../fixtures/schemas.ts';
import { openSharedStream, readSyncEnvelope } from '../fixtures/sharedStream.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

afterEach(() => resetSharedStreamForTests());

const SCOPE = 'notes:w1';
const MAX_SCOPES = 4096;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const params = { workspaceId: 'w1' };
const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

const envelope = (scope: string, cursor: string): SyncEnvelope => ({
	managerKey: 'notes',
	scope,
	cursor,
	changes: [{ type: 'itemAdded', id: cursor, value: { id: cursor } }]
});

const item = { parse: (value: unknown) => value as { id: string } };
const page = { parse: (value: unknown) => value as { items: readonly { id: string }[]; syncCursor?: string } };

// Handlers wait on a gate named by the written id, so a test chooses the order in which writes finish.
function gatedNotes(options: { readonly persistence?: ManagerSyncPersistence; readonly outbox?: ManagerOutbox }) {
	const published: SyncEnvelope[] = [];
	const bus: ManagerRealtimeBus = {
		publish: (published_) => {
			published.push(published_);
		},
		subscribe: () => () => {}
	};
	const gates = new Map<string, Deferred>();
	const gate = (id: string) => deferredFor(gates, id);
	const entries = new Map<string, Deferred>();
	const entry = (id: string) => deferredFor(entries, id);
	const notes = manager({
		key: 'notes',
		resource: resource(workspaceParams, (method) => ({
			add: method.add({
				input: item,
				output: item,
				async handler({ input, ctx }) {
					entry(input.id).resolve();
					await gate(input.id).promise;
					return ctx.ok({
						output: input,
						changes: [{ type: 'itemAdded' as const, id: input.id, value: input }]
					});
				}
			}),
			get: method.get({ output: item, handler: ({ ctx }) => ctx.ok({ id: 'w1' }) })
		})),
		authorize: () => true,
		scope: (scopeParams) => scopeParams.workspaceId,
		orderKeys: (_params, args) => [(args.input as { id: string }).id],
		realtimeBus: bus,
		...options
	});
	const add = async (id: string, mutationId?: string) => {
		const query = mutationId ? `?mutationId=${mutationId}` : '';
		const response = await notes.http.add({
			request: new Request(`http://sync.test/add${query}`, {
				method: 'POST',
				body: JSON.stringify({ input: { id } })
			}),
			params
		});
		return { status: response.status, body: (await response.json()) as { envelope?: SyncEnvelope } };
	};
	return {
		notes,
		published,
		add,
		started: (id: string) => entry(id).promise,
		release: (id: string) => gate(id).resolve()
	};
}

// The deferred a test names by key, created on first use.
function deferredFor<TKey>(deferreds: Map<TKey, Deferred>, key: TKey): Deferred {
	const existing = deferreds.get(key);
	if (existing) {
		return existing;
	}
	const created = new Deferred();
	deferreds.set(key, created);
	return created;
}

const seqs = (envelopes: readonly SyncEnvelope[]) => envelopes.map((value) => value.pos?.[1]);

describe('scope log positions', () => {
	it('agrees on publish order, replay order and positions when writes finish out of order', async () => {
		const outbox = new MemoryManagerOutbox();
		const start = outbox.head(SCOPE).cursor;
		const system = gatedNotes({ outbox });
		const first = system.add('a');
		const second = system.add('b');
		await Promise.all([system.started('a'), system.started('b')]);
		system.release('b');
		const secondResponse = await second;
		system.release('a');
		const firstResponse = await first;

		const head = outbox.head(SCOPE);
		expect(head.pos[1]).toBe(2);
		expect(seqs(system.published)).toEqual([1, 2]);
		expect(system.published.map((value) => value.pos?.[0])).toEqual([head.pos[0], head.pos[0]]);
		expect(system.published.map((value) => value.changes[0])).toMatchObject([{ id: 'b' }, { id: 'a' }]);
		expect(firstResponse.body.envelope).toEqual(system.published[1]);
		expect(secondResponse.body.envelope).toEqual(system.published[0]);
		expect(outbox.readAfter(SCOPE, start, 10).envelopes).toEqual(system.published);
	});

	it('publishes in position order when the persistence assigns a position before it settles', async () => {
		const outbox = new MemoryManagerOutbox();
		const firstEntered = new Deferred();
		const firstSettles = new Deferred();
		let calls = 0;
		const persistence: ManagerSyncPersistence = {
			readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
			head: (scope) => outbox.head(scope),
			readMutation: (scope, mutationId) => outbox.readMutation(scope, mutationId),
			async recordMutation(record) {
				calls += 1;
				const position = outbox.recordMutation(record);
				if (calls === 1) {
					firstEntered.resolve();
					await firstSettles.promise;
				}
				return position;
			}
		};
		const system = gatedNotes({ persistence });
		system.release('a');
		const first = system.add('a');
		await firstEntered.promise;
		system.release('b');
		const second = system.add('b');
		// Once b has run its handler it waits for the scope turn that a's persistence holds.
		await system.started('b');
		await settle();
		expect(calls).toBe(1);
		firstSettles.resolve();
		const responses = await Promise.all([first, second]);

		expect(system.published.map((value) => value.changes[0])).toMatchObject([{ id: 'a' }, { id: 'b' }]);
		expect(seqs(system.published)).toEqual([1, 2]);
		expect(responses.map((response) => response.body.envelope?.pos?.[1])).toEqual([1, 2]);
	});

	it('answers a retried mutation and a duplicate joined in flight with the stored position', async () => {
		const system = gatedNotes({ outbox: new MemoryManagerOutbox() });
		const original = system.add('a', 'm1');
		await system.started('a');
		const joined = system.add('a', 'm1');
		await settle();
		system.release('a');
		const [originalResponse, joinedResponse] = await Promise.all([original, joined]);
		const retried = await system.add('a', 'm1');

		const position = originalResponse.body.envelope?.pos;
		expect(position?.[1]).toBe(1);
		expect(joinedResponse.body.envelope?.pos).toEqual(position);
		expect(retried.body.envelope?.pos).toEqual(position);
		expect(system.published).toHaveLength(1);
	});

	it('keeps the head and the next position across an idle prune, and replays nothing from the head', () => {
		const outbox = new MemoryManagerOutbox();
		expect(outbox.append(envelope(SCOPE, 'c1'))[1]).toBe(1);
		const [epoch] = outbox.append(envelope(SCOPE, 'c2'));
		const head = outbox.head(SCOPE);
		expect(head).toEqual({ cursor: 'c2', pos: [epoch, 2] });

		outbox.pruneScope(SCOPE);

		expect(outbox.head(SCOPE)).toEqual(head);
		expect(outbox.readAfter(SCOPE, head.cursor, 10)).toMatchObject({ cursorFound: true, envelopes: [] });
		expect(outbox.append(envelope(SCOPE, 'c3'))).toEqual([epoch, 3]);
		expect(outbox.readAfter(SCOPE, head.cursor, 10).envelopes).toMatchObject([{ cursor: 'c3', pos: [epoch, 3] }]);
	});

	it('starts a new epoch at position 0 for a scope that was evicted', () => {
		const outbox = new MemoryManagerOutbox();
		const [firstEpoch] = outbox.append(envelope(SCOPE, 'c1'));
		for (let index = 0; index < MAX_SCOPES; index += 1) {
			outbox.append(envelope(`notes:s${index}`, `x${index}`));
		}

		const head = outbox.head(SCOPE);
		expect(head.pos[0]).toMatch(UUID);
		expect(firstEpoch).toMatch(UUID);
		expect(head.pos[0]).not.toBe(firstEpoch);
		expect(head.pos[1]).toBe(0);
		expect(outbox.append(envelope(SCOPE, 'c2'))).toEqual([head.pos[0], 1]);
	});

	it('gives each scope its own sequence', () => {
		const outbox = new MemoryManagerOutbox();
		outbox.append(envelope(SCOPE, 'c1'));
		expect(outbox.append(envelope('notes:other', 'o1'))[1]).toBe(1);
		expect(outbox.append(envelope(SCOPE, 'c2'))[1]).toBe(2);
	});

	describe('with the capacity zero', () => {
		it('positions each envelope and moves its head, but retains nothing', () => {
			const outbox = new MemoryManagerOutbox(0);
			const origin = outbox.head(SCOPE);
			const [epoch] = origin.pos;
			expect(outbox.readAfter(SCOPE, origin.cursor, 10)).toMatchObject({ cursorFound: true, envelopes: [] });
			expect(outbox.append(envelope(SCOPE, 'c1'))).toEqual([epoch, 1]);
			expect(outbox.head(SCOPE)).toEqual({ cursor: 'c1', pos: [epoch, 1] });
			expect(outbox.append(envelope(SCOPE, 'c2'))).toEqual([epoch, 2]);
			expect(outbox.head(SCOPE)).toEqual({ cursor: 'c2', pos: [epoch, 2] });
			expect(outbox.readAfter(SCOPE, 'c2', 10)).toEqual({
				envelopes: [],
				cursorFound: true,
				retainedEnvelopeCount: 0
			});
			expect(outbox.readAfter(SCOPE, 'c1', 10)).toMatchObject({ cursorFound: false, retainedEnvelopeCount: 0 });
			expect(outbox.readAfter(SCOPE, origin.cursor, 10).cursorFound).toBe(false);
			outbox.pruneScope(SCOPE);
			expect(outbox.head(SCOPE)).toEqual({ cursor: 'c2', pos: [epoch, 2] });
			expect(outbox.readAfter(SCOPE, 'c2', 10)).toMatchObject({ cursorFound: true, envelopes: [] });
		});

		it('answers a read after a write with a head the same outbox accepts, in the position of that write', async () => {
			const outbox = new MemoryManagerOutbox(0);
			const system = gatedNotes({ outbox });
			system.release('a');
			const added = await system.add('a');
			const response = await system.notes.http.get({ request: new Request('http://sync.test/get'), params });
			const { envelope: readEnvelope } = (await response.json()) as { envelope?: SyncEnvelope };

			expect(readEnvelope?.cursor).toBe(added.body.envelope?.cursor);
			expect(readEnvelope?.pos).toEqual(added.body.envelope?.pos);
			expect(readEnvelope?.pos?.[1]).toBe(1);
			expect(outbox.readAfter(SCOPE, readEnvelope?.cursor ?? '', 10)).toMatchObject({
				cursorFound: true,
				envelopes: []
			});
		});

		it('replays nothing, and sends no reset, to a client at the cursor a read answered while nothing was appended', async () => {
			const system = gatedNotes({ outbox: new MemoryManagerOutbox(0) });
			const response = await system.notes.http.get({ request: new Request('http://sync.test/get'), params });
			const { envelope: readEnvelope } = (await response.json()) as { envelope?: SyncEnvelope };
			expect(readEnvelope?.cursor).toMatch(/^origin:/);

			const reader = await openSharedStream(system.notes.http, params, { afterCursor: readEnvelope?.cursor });
			// The replay read of the registration is deferred one macrotask.
			await settle();
			system.release('a');
			await system.add('a');

			expect((await readSyncEnvelope(reader)).changes).toMatchObject([{ type: 'itemAdded', id: 'a' }]);
			await reader.cancel();
		});
	});

	describe('read envelopes', () => {
		interface OwnCursor {
			readonly syncCursor?: string;
			readonly outputCursor?: string;
			readonly changes?: readonly SyncChange[];
		}
		const readNotes = (persistence: ManagerSyncPersistence, own: OwnCursor = {}, duringRead?: () => void) =>
			manager({
				key: 'notes',
				resource: resource(workspaceParams, (method) => ({
					get: method.get({
						output: item,
						handler: ({ ctx }) => {
							duringRead?.();
							return ctx.ok({ output: { id: 'w1' }, changes: own.changes, syncCursor: own.syncCursor });
						}
					}),
					list: method.list({
						output: page,
						handler: ({ ctx }) => {
							duringRead?.();
							return ctx.ok({
								output: { items: [{ id: 'n1' }], syncCursor: own.outputCursor },
								changes: own.changes,
								syncCursor: own.syncCursor
							});
						}
					})
				})),
				authorize: () => true,
				scope: (scopeParams) => scopeParams.workspaceId,
				persistence
			});
		const read = async (notes: ReturnType<typeof readNotes>, method: 'get' | 'list') => {
			const response = await notes.http[method]({ request: new Request(`http://sync.test/${method}`), params });
			return ((await response.json()) as { envelope?: SyncEnvelope }).envelope;
		};
		// A persistence whose head is c9 at position [e, 9], so a cursor the resource supplies can differ from it.
		const headAtNine = (): ManagerSyncPersistence => {
			const outbox = new MemoryManagerOutbox();
			return {
				readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
				head: () => ({ cursor: 'c9', pos: ['e', 9] }),
				readMutation: (scope, mutationId) => outbox.readMutation(scope, mutationId),
				recordMutation: (record) => outbox.recordMutation(record)
			};
		};
		const pageChange = { type: 'pageLoaded' as const, items: [{ id: 'n1' }] };

		it('carry the head captured before the handler, cursor and position, when a commit landed during the read', async () => {
			for (const method of ['get', 'list'] as const) {
				const outbox = new MemoryManagerOutbox();
				outbox.append(envelope(SCOPE, 'c1'));
				const before = outbox.head(SCOPE);
				let runs = 0;
				const notes = readNotes(outbox, {}, () => {
					runs += 1;
					outbox.append(envelope(SCOPE, 'c2'));
				});

				expect(await read(notes, method)).toEqual({
					managerKey: 'notes',
					scope: SCOPE,
					cursor: 'c1',
					pos: before.pos,
					changes: []
				});
				expect(runs).toBe(1);
				expect(outbox.readAfter(SCOPE, 'c1', 10).envelopes).toMatchObject([{ cursor: 'c2' }]);
			}
		});

		it('carry the position of an empty scope, which is 0', async () => {
			const outbox = new MemoryManagerOutbox();
			const head = outbox.head(SCOPE);
			expect((await read(readNotes(outbox), 'get'))?.pos).toEqual([head.pos[0], 0]);
		});

		it('keep the head cursor and position when the resource supplies no cursor of its own', async () => {
			for (const method of ['get', 'list'] as const) {
				expect(await read(readNotes(headAtNine()), method)).toEqual({
					managerKey: 'notes',
					scope: SCOPE,
					cursor: 'c9',
					pos: ['e', 9],
					changes: []
				});
			}
		});

		it('answer with the cursor the resource supplies, without a position, when it differs from the head', async () => {
			for (const method of ['get', 'list'] as const) {
				const readEnvelope = await read(readNotes(headAtNine(), { syncCursor: 'c7' }), method);
				expect(readEnvelope).toEqual({ managerKey: 'notes', scope: SCOPE, cursor: 'c7', changes: [] });
				expect(readEnvelope).not.toHaveProperty('pos');
			}
		});

		it('answer with the output-level cursor of a list, without a position, also when explicit changes come along', async () => {
			const withChanges = await read(
				readNotes(headAtNine(), { outputCursor: 'c7', changes: [pageChange] }),
				'list'
			);
			expect(withChanges).toMatchObject({ cursor: 'c7', changes: [{ type: 'pageLoaded', syncCursor: 'c7' }] });
			expect(withChanges).not.toHaveProperty('pos');
			const withoutChanges = await read(readNotes(headAtNine(), { outputCursor: 'c7' }), 'list');
			expect(withoutChanges).toEqual({ managerKey: 'notes', scope: SCOPE, cursor: 'c7', changes: [] });
		});

		it('keep a resource cursor that differs from the head over explicit changes of a get', async () => {
			const readEnvelope = await read(
				readNotes(headAtNine(), { syncCursor: 'c7', changes: [pageChange] }),
				'get'
			);
			expect(readEnvelope).toMatchObject({ cursor: 'c7', changes: [{ type: 'pageLoaded' }] });
			expect(readEnvelope).not.toHaveProperty('pos');
		});

		it('keep the position when the resource supplies the very cursor the head names', async () => {
			expect(await read(readNotes(headAtNine(), { syncCursor: 'c9' }), 'get')).toMatchObject({
				cursor: 'c9',
				pos: ['e', 9]
			});
		});
	});

	describe('plain outbox', () => {
		it('stamps an envelope with the position its append returns, for the retry too, and reads its head', async () => {
			let appended = 0;
			const outbox: ManagerOutbox = {
				append: () => ['custom', (appended += 1)],
				readAfter: () => ({ envelopes: [], cursorFound: true, retainedEnvelopeCount: 0 }),
				head: () => ({ cursor: 'custom:head', pos: ['custom', appended] })
			};
			const system = gatedNotes({ outbox });
			system.release('a');
			const added = await system.add('a', 'm1');
			const retried = await system.add('a', 'm1');
			const read = await system.notes.http.get({ request: new Request('http://sync.test/get'), params });

			expect(added.body.envelope?.pos).toEqual(['custom', 1]);
			expect(retried.body.envelope?.pos).toEqual(['custom', 1]);
			expect(system.published.map((value) => value.pos)).toEqual([['custom', 1]]);
			const { envelope } = (await read.json()) as { envelope?: SyncEnvelope };
			expect(envelope).toMatchObject({ cursor: 'custom:head', pos: ['custom', 1] });
		});
	});

	describe('persistence without positions', () => {
		it('yields envelopes without a position, and a read with the latest cursor only', async () => {
			const outbox = new MemoryManagerOutbox();
			const records: ManagerMutationRecord[] = [];
			const persistence: ManagerSyncPersistence = {
				readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
				latestCursor: (scope) => outbox.latestCursor(scope),
				readMutation: (scope, mutationId) => outbox.readMutation(scope, mutationId),
				recordMutation(record) {
					records.push(record);
					outbox.recordMutation(record);
				}
			};
			const system = gatedNotes({ persistence });
			system.release('a');
			const added = await system.add('a', 'm1');
			const read = await system.notes.http.get({ request: new Request('http://sync.test/get'), params });

			expect(added.body.envelope).toBeDefined();
			expect(added.body.envelope).not.toHaveProperty('pos');
			expect(system.published[0]).not.toHaveProperty('pos');
			expect(records[0]?.envelope).not.toHaveProperty('pos');
			const { envelope: readEnvelope } = (await read.json()) as { envelope?: SyncEnvelope };
			expect(readEnvelope?.cursor).toBe(outbox.latestCursor(SCOPE));
			expect(readEnvelope).not.toHaveProperty('pos');
		});

		it('publishes without a position when an older outbox returns some other value from append', async () => {
			const appended: string[] = [];
			// A function returning a value is assignable to one returning void, so a 2.2.0 outbox can do this.
			const append: (envelope: SyncEnvelope) => void = (envelope) => appended.push(envelope.cursor);
			const system = gatedNotes({
				outbox: { append, readAfter: () => ({ envelopes: [], cursorFound: true, retainedEnvelopeCount: 0 }) }
			});
			system.release('a');
			const added = await system.add('a', 'm1');
			const retried = await system.add('a', 'm1');

			expect(appended).toHaveLength(1);
			expect(added.body.envelope).not.toHaveProperty('pos');
			expect(system.published[0]).not.toHaveProperty('pos');
			expect(retried.body.envelope).toEqual(added.body.envelope);
			expect(retried.body.envelope).not.toHaveProperty('pos');
		});
	});

	describe('failed persistence', () => {
		it('fails its write and leaves the scope usable for the next write', async () => {
			const outbox = new MemoryManagerOutbox();
			const persisting: string[] = [];
			const failure = new Deferred();
			const persistence: ManagerSyncPersistence = {
				readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
				head: (scope) => outbox.head(scope),
				readMutation: (scope, mutationId) => outbox.readMutation(scope, mutationId),
				async recordMutation(record) {
					const written = record.envelope?.changes[0];
					persisting.push(written?.type === 'itemAdded' ? written.id : '');
					if (persisting.length === 1) {
						await failure.promise;
						throw new Error('database unavailable');
					}
					return outbox.recordMutation(record);
				}
			};
			const system = gatedNotes({ persistence });
			const failed = system.add('a');
			const next = system.add('b');
			system.release('a');
			system.release('b');
			await settle();
			expect(persisting).toEqual(['a']);
			failure.resolve();
			const [failedResponse, nextResponse] = await Promise.all([failed, next]);

			expect(persisting).toEqual(['a', 'b']);
			expect(failedResponse.status).toBe(500);
			expect(nextResponse.status).toBe(200);
			expect(nextResponse.body.envelope?.pos?.[1]).toBe(1);
			expect(system.published).toHaveLength(1);
			expect(system.published[0]?.changes[0]).toMatchObject({ id: 'b' });
		});
	});

	describe('finality after the source commit', () => {
		it('records and publishes a write whose last caller aborted while it waited for the scope turn', async () => {
			const outbox = new MemoryManagerOutbox();
			const firstEntered = new Deferred();
			const firstSettles = new Deferred();
			const recording: { readonly id: string; readonly aborted: boolean }[] = [];
			const persistence: ManagerSyncPersistence = {
				readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
				head: (scope) => outbox.head(scope),
				readMutation: (scope, mutationId) => outbox.readMutation(scope, mutationId),
				async recordMutation(record, execution) {
					recording.push({ id: record.mutationId, aborted: execution?.signal.aborted === true });
					if (record.mutationId === 'ma') {
						firstEntered.resolve();
						await firstSettles.promise;
					}
					// A database client given an aborted signal rejects before it writes.
					if (execution?.signal.aborted) {
						throw new Error('aborted before the write');
					}
					return outbox.recordMutation(record);
				}
			};
			const system = gatedNotes({ persistence });
			const bound = system.notes.bind(params);
			system.release('a');
			const first = bound.add({ input: { id: 'a' } }, { mutationId: 'ma' });
			await firstEntered.promise;
			const controller = new AbortController();
			system.release('b');
			const second = bound.add({ input: { id: 'b' } }, { mutationId: 'mb', signal: controller.signal });
			// b has committed its source write and waits for the scope turn that a holds.
			await system.started('b');
			await settle();
			controller.abort();
			firstSettles.resolve();

			expect((await first).isOk()).toBe(true);
			expect((await second).isOk()).toBe(true);
			expect(recording).toEqual([
				{ id: 'ma', aborted: false },
				{ id: 'mb', aborted: false }
			]);
			expect(outbox.readMutation(SCOPE, 'mb')?.envelope?.pos?.[1]).toBe(2);
			expect(seqs(system.published)).toEqual([1, 2]);
		});
	});

	describe('reset writes', () => {
		const resetting = (outbox: MemoryManagerOutbox, published: SyncEnvelope[]) =>
			manager({
				key: 'notes',
				resource: resource(workspaceParams, (method) => ({
					add: method.add({
						input: item,
						output: item,
						handler: ({ input, ctx }) =>
							ctx.ok({
								output: input,
								changes:
									input.id === 'reset'
										? [change.reset({ scope: SCOPE, reason: 'manual' })]
										: [{ type: 'itemAdded' as const, id: input.id, value: input }]
							})
					})
				})),
				authorize: () => true,
				scope: (scopeParams) => scopeParams.workspaceId,
				outbox,
				realtimeBus: {
					publish: (value) => {
						published.push(value);
					},
					subscribe: () => () => {}
				}
			});

		it('stores a reset a write returns as an ordinary positioned envelope that is replayed like any other', async () => {
			const outbox = new MemoryManagerOutbox();
			const published: SyncEnvelope[] = [];
			const bound = resetting(outbox, published).bind(params);
			await bound.add({ input: { id: 'n1' } });
			const start = outbox.head(SCOPE);

			await bound.add({ input: { id: 'reset' } });
			await bound.add({ input: { id: 'n2' } });

			expect(published.map((value) => value.pos?.[1])).toEqual([1, 2, 3]);
			expect(published[1]).toMatchObject({ reset: { reason: 'manual' }, changes: [{ type: 'reset' }] });
			const replayed = outbox.readAfter(SCOPE, start.cursor, 10).envelopes;
			expect(replayed.map((value) => value.pos)).toEqual([
				[start.pos[0], 2],
				[start.pos[0], 3]
			]);
			expect(replayed[0]?.reset).toBeDefined();
		});
	});

	describe('source-owned commits', () => {
		it('publish in the order their commits return, and a retry answers the record its commit stored', async () => {
			const published: SyncEnvelope[] = [];
			const settles = new Map<string, Deferred<SyncPosition>>();
			const stored = new Map<string, ManagerMutationRecord>();
			const outbox = new MemoryManagerOutbox();
			const notes = manager({
				key: 'notes',
				resource: resource(workspaceParams, (method) => ({
					add: method.add({
						input: item,
						output: item,
						handler: ({ input, ctx }) =>
							ctx.ok({
								output: input,
								changes: [{ type: 'itemAdded' as const, id: input.id, value: input }],
								sourceCommit: {
									async commit({ mutationRecord, envelope }) {
										const position = new Deferred<SyncPosition>();
										settles.set(input.id, position);
										const syncPosition = await position.promise;
										// The source stores the record with the position its own transaction assigned.
										if (mutationRecord && envelope) {
											stored.set(mutationRecord.mutationId, {
												...mutationRecord,
												envelope: { ...envelope, pos: syncPosition }
											});
										}
										return ctx.ok({ syncPersisted: true, syncPosition });
									}
								}
							})
					})
				})),
				authorize: () => true,
				scope: (scopeParams) => scopeParams.workspaceId,
				orderKeys: (_params, args) => [(args.input as { id: string }).id],
				persistence: {
					readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
					head: (scope) => outbox.head(scope),
					readMutation: (_scope, mutationId) => stored.get(mutationId),
					recordMutation: () => undefined
				},
				realtimeBus: {
					publish: (value) => {
						published.push(value);
					},
					subscribe: () => () => {}
				}
			});
			const bound = notes.bind(params);
			const first = bound.add({ input: { id: 'a' } }, { mutationId: 'a' });
			const second = bound.add({ input: { id: 'b' } }, { mutationId: 'b' });
			await vi.waitFor(() => expect(settles.size).toBe(2));

			// The source assigned a seq 1 and b seq 2, and b's commit returns first.
			settles.get('b')?.resolve(['epoch', 2]);
			await second;
			settles.get('a')?.resolve(['epoch', 1]);
			await first;

			expect(published.map((value) => value.pos)).toEqual([
				['epoch', 2],
				['epoch', 1]
			]);
			expect(published.map((value) => value.changes[0])).toMatchObject([{ id: 'b' }, { id: 'a' }]);

			const retried = await notes.http.add({
				request: new Request('http://sync.test/add?mutationId=b', {
					method: 'POST',
					body: JSON.stringify({ input: { id: 'b' } })
				}),
				params
			});
			const body = (await retried.json()) as { envelope?: SyncEnvelope };
			expect(body.envelope).toEqual(published[0]);
			expect(published).toHaveLength(2);
		});
	});

	describe('writes without state changes', () => {
		// A write whose handler reports no change but a replay cursor.
		const emptyWrite = (outbox: MemoryManagerOutbox, published: SyncEnvelope[], runs: string[]) =>
			manager({
				key: 'notes',
				resource: resource(workspaceParams, (method) => ({
					add: method.add({
						input: idSchema,
						output: idSchema,
						handler({ input, ctx }) {
							runs.push(input.id);
							return ctx.ok({
								output: input,
								changes:
									input.id === 'real'
										? [{ type: 'itemAdded' as const, id: input.id, value: input }]
										: [],
								syncCursor: 'c1'
							});
						}
					})
				})),
				authorize: () => true,
				scope: (scopeParams) => scopeParams.workspaceId,
				outbox,
				realtimeBus: {
					publish: (value) => {
						published.push(value);
					},
					subscribe: () => () => {}
				}
			});

		it('append nothing, publish nothing and take no position, over HTTP for the write and its retry', async () => {
			const outbox = new MemoryManagerOutbox();
			const published: SyncEnvelope[] = [];
			const runs: string[] = [];
			const notes = emptyWrite(outbox, published, runs);
			const before = outbox.head(SCOPE);
			const addQuiet = async () => {
				const response = await notes.http.add({
					request: new Request('http://sync.test/add?mutationId=m1', {
						method: 'POST',
						body: JSON.stringify({ input: { id: 'quiet' } })
					}),
					params
				});
				return (await response.json()) as { envelope?: SyncEnvelope };
			};

			const first = await addQuiet();
			const retried = await addQuiet();

			expect(first).not.toHaveProperty('envelope');
			expect(retried).not.toHaveProperty('envelope');
			expect(runs).toEqual(['quiet']);
			expect(outbox.head(SCOPE)).toEqual(before);
			expect(published).toEqual([]);
			expect(outbox.readMutation(SCOPE, 'm1')).toMatchObject({ output: { id: 'quiet' }, status: 'acknowledged' });
			expect(outbox.readMutation(SCOPE, 'm1')?.envelope).toBeUndefined();

			await notes.bind(params).add({ input: { id: 'real' } });
			expect(seqs(published)).toEqual([1]);
			expect(outbox.head(SCOPE).pos[1]).toBe(1);
		});
	});

	describe('signals', () => {
		it('carry no position and take no sequence number', async () => {
			const outbox = new MemoryManagerOutbox();
			const published: SyncEnvelope[] = [];
			const notes = manager({
				key: 'notes',
				resource: resource(workspaceParams, (method) => ({
					add: method.add({
						input: idSchema,
						output: idSchema,
						handler: ({ input, ctx }) =>
							ctx.ok({
								output: input,
								changes: [{ type: 'itemAdded' as const, id: input.id, value: input }]
							})
					}),
					delete: method.delete({
						query: idSchema,
						handler: ({ ctx }) => ctx.ok({ signals: [{ type: 'ping', payload: null }] })
					})
				})),
				authorize: () => true,
				scope: (scopeParams) => scopeParams.workspaceId,
				outbox,
				realtimeBus: {
					publish: (value) => {
						published.push(value);
					},
					subscribe: () => () => {}
				}
			});
			const bound = notes.bind(params);
			await bound.delete({ query: { id: 'n0' } });
			expect(outbox.head(SCOPE).pos[1]).toBe(0);
			await bound.add({ input: { id: 'n1' } });
			await bound.delete({ query: { id: 'n1' } });
			await bound.add({ input: { id: 'n2' } });

			expect(published.map((value) => [value.signals ? 'signal' : 'state', value.pos?.[1]])).toEqual([
				['signal', undefined],
				['state', 1],
				['signal', undefined],
				['state', 2]
			]);
			expect(published[0]).not.toHaveProperty('pos');
			expect(published[2]).not.toHaveProperty('pos');
		});
	});
});

// A read handler that reports what the source holds, so a test can tell which writes a handler run saw.
function readSystem(options: { readonly head?: false | (() => undefined) } = {}) {
	const outbox = new MemoryManagerOutbox();
	const source = new Map<string, string[]>();
	const addGates = new Map<string, Deferred>();
	const recordHolds = new Map<string, Deferred>();
	const recordEntries = new Map<string, Deferred>();
	const readHolds = new Map<number, Deferred>();
	const readEntries = new Map<number, Deferred>();
	const readRuns: number[] = [];
	const addGate = (key: string) => deferredFor(addGates, key);
	const readEntry = (run: number) => deferredFor(readEntries, run);
	const persistence: ManagerSyncPersistence = {
		readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
		latestCursor: (scope) => outbox.latestCursor(scope),
		...(options.head === false ? {} : { head: options.head ?? ((scope: string) => outbox.head(scope)) }),
		readMutation: (scope, mutationId) => outbox.readMutation(scope, mutationId),
		async recordMutation(record) {
			recordEntries.get(record.scope)?.resolve();
			await recordHolds.get(record.scope)?.promise;
			return outbox.recordMutation(record);
		}
	};
	const notes = manager({
		key: 'notes',
		resource: resource(workspaceParams, (method) => ({
			add: method.add({
				input: item,
				output: item,
				async handler({ input, params: writeParams, ctx }) {
					await addGate(`${writeParams.workspaceId}:${input.id}`).promise;
					source.set(writeParams.workspaceId, [...(source.get(writeParams.workspaceId) ?? []), input.id]);
					return ctx.ok({
						output: input,
						changes: [{ type: 'itemAdded' as const, id: input.id, value: input }]
					});
				}
			}),
			get: method.get({
				output: item,
				async handler({ params: readParams, ctx }) {
					const run = readRuns.length + 1;
					readRuns.push(run);
					readEntry(run).resolve();
					await readHolds.get(run)?.promise;
					return ctx.ok({ id: (source.get(readParams.workspaceId) ?? []).join(',') });
				}
			})
		})),
		authorize: () => true,
		scope: (scopeParams) => scopeParams.workspaceId,
		orderKeys: (_params, args) => [(args.input as { id: string }).id],
		persistence
	});
	const add = async (id: string, workspaceId = 'w1') => {
		const response = await notes.http.add({
			request: new Request('http://sync.test/add', { method: 'POST', body: JSON.stringify({ input: { id } }) }),
			params: { workspaceId }
		});
		return { status: response.status, body: (await response.json()) as { envelope?: SyncEnvelope } };
	};
	const read = async (workspaceId = 'w1') => {
		const response = await notes.http.get({
			request: new Request('http://sync.test/get'),
			params: { workspaceId }
		});
		return {
			status: response.status,
			body: (await response.json()) as { value?: { id: string }; envelope?: SyncEnvelope }
		};
	};
	return {
		outbox,
		readRuns,
		add,
		read,
		// A write that has committed to the source and waits in `recordMutation` for the log to take its envelope.
		async writeInPersistTail(id: string) {
			const hold = new Deferred();
			const entered = new Deferred();
			recordHolds.set(SCOPE, hold);
			recordEntries.set(SCOPE, entered);
			addGate(`w1:${id}`).resolve();
			const written = add(id);
			await entered.promise;
			return {
				written,
				finish: () => {
					recordHolds.delete(SCOPE);
					hold.resolve();
				}
			};
		},
		// Starts a read whose handler waits until `release` is called, and answers once the handler has been entered.
		async holdRead(run: number) {
			const hold = new Deferred();
			readHolds.set(run, hold);
			const answer = read();
			await readEntry(run).promise;
			return { answer, release: () => hold.resolve() };
		},
		releaseAdd: (id: string, workspaceId = 'w1') => addGate(`${workspaceId}:${id}`).resolve()
	};
}

describe('read positions', () => {
	it('answers a read on a quiet scope with the head cursor and position, from one handler run', async () => {
		const system = readSystem();
		system.outbox.append(envelope(SCOPE, 'c1'));

		const { body } = await system.read();

		expect(system.readRuns).toHaveLength(1);
		expect(body.envelope).toMatchObject({ cursor: 'c1', pos: system.outbox.head(SCOPE).pos, changes: [] });
	});

	it('answers a read whose handler still runs while a write commits and appends with the head from before the handler', async () => {
		const system = readSystem();
		const before = system.outbox.head(SCOPE);
		const held = await system.holdRead(1);

		system.releaseAdd('a');
		expect((await system.add('a')).status).toBe(200);
		held.release();
		const { body } = await held.answer;

		expect(system.readRuns).toHaveLength(1);
		expect(body.value).toEqual({ id: 'a' });
		expect(body.envelope).toEqual({
			managerKey: 'notes',
			scope: SCOPE,
			cursor: before.cursor,
			pos: before.pos,
			changes: []
		});
		expect(system.outbox.readAfter(SCOPE, before.cursor, 10).envelopes).toMatchObject([
			{ changes: [{ id: 'a' }], pos: [before.pos[0], 1] }
		]);
	});

	it('keeps the position of a read that starts while a write of its scope is in flight', async () => {
		const system = readSystem();
		const before = system.outbox.head(SCOPE);
		const persisting = await system.writeInPersistTail('a');

		const { body } = await system.read();

		expect(system.readRuns).toHaveLength(1);
		expect(body.value).toEqual({ id: 'a' });
		expect(body.envelope).toEqual({
			managerKey: 'notes',
			scope: SCOPE,
			cursor: before.cursor,
			pos: before.pos,
			changes: []
		});
		persisting.finish();
		await persisting.written;
		expect((await system.read()).body.envelope?.pos).toEqual([before.pos[0], 1]);
	});

	it('ignores a write of another scope during the read', async () => {
		const system = readSystem();
		const held = await system.holdRead(1);

		system.releaseAdd('o', 'w2');
		expect((await system.add('o', 'w2')).status).toBe(200);
		held.release();
		const { body } = await held.answer;

		expect(system.readRuns).toHaveLength(1);
		expect(body.envelope).toMatchObject({ pos: system.outbox.head(SCOPE).pos, changes: [] });
	});

	it('answers with the latest cursor and no position when the head is unavailable', async () => {
		const system = readSystem({ head: () => undefined });
		system.outbox.append(envelope(SCOPE, 'c1'));

		const { body } = await system.read();

		expect(body.envelope).toEqual({ managerKey: 'notes', scope: SCOPE, cursor: 'c1', changes: [] });
		expect(body.envelope).not.toHaveProperty('pos');
	});

	it('runs the handler once, claims no position and delays no write when the persistence has no head', async () => {
		const system = readSystem({ head: false });
		const cursorBeforeWrite = system.outbox.latestCursor(SCOPE);
		const held = await system.holdRead(1);

		system.releaseAdd('a');
		const added = await system.add('a');
		expect(added.status).toBe(200);
		held.release();
		const { body } = await held.answer;

		expect(system.readRuns).toHaveLength(1);
		expect(body.envelope).toEqual({
			managerKey: 'notes',
			scope: SCOPE,
			cursor: cursorBeforeWrite,
			changes: []
		});
		expect(body.envelope).not.toHaveProperty('pos');
	});

	it('completes a write whose handler reads its own scope through the manager, and that read carries the head from before it', async () => {
		let inner: SyncEnvelope | undefined;
		const outbox = new MemoryManagerOutbox();
		const before = outbox.head(SCOPE);
		const notes = manager({
			key: 'notes',
			resource: resource(workspaceParams, (method) => ({
				add: method.add({
					input: item,
					output: item,
					async handler({ input, params: writeParams, ctx }) {
						const response = await notes.http.get({
							request: new Request('http://sync.test/get'),
							params: writeParams
						});
						inner = ((await response.json()) as { envelope?: SyncEnvelope }).envelope;
						return ctx.ok({
							output: input,
							changes: [{ type: 'itemAdded' as const, id: input.id, value: input }]
						});
					}
				}),
				get: method.get({ output: item, handler: ({ ctx }) => ctx.ok({ id: 'w1' }) })
			})),
			authorize: () => true,
			scope: (scopeParams) => scopeParams.workspaceId,
			outbox
		});

		const added = await notes.bind(params).add({ input: { id: 'a' } });

		expect(added.isOk()).toBe(true);
		expect(inner).toEqual({
			managerKey: 'notes',
			scope: SCOPE,
			cursor: before.cursor,
			pos: before.pos,
			changes: []
		});
		expect(outbox.head(SCOPE).pos[1]).toBe(1);
	});
});
