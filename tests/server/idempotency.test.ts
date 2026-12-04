import { createHash } from 'node:crypto';

import { afterEach, describe, expect, it, vi } from 'vite-plus/test';

import { resetSyncConfiguration } from '../../src/client/core.ts';
import {
	encodeScope,
	manager,
	MemoryManagerOutbox,
	resource,
	type ManagerMutationRecord,
	type ManagerOutboxRead,
	type ManagerSyncPersistence,
	type OperationExecution
} from '../../src/server/index.ts';
import { resetSharedStreamForTests } from '../../src/server/streamMultiplexer.ts';
import { idSchema, workspaceParams } from '../fixtures/schemas.ts';
import { createSyncTestSystem, Deferred } from '../fixtures/syncSystem.ts';

afterEach(() => {
	vi.useRealTimers();
	resetSyncConfiguration();
	resetSharedStreamForTests();
});

// Forwards to a real memory outbox and keeps every mutation record the manager hands to persistence.
function recordingOutbox() {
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
	return { outbox, persistence, records };
}

// Forwards to a real memory outbox, and holds the lookup of one mutation id until the test releases it.
function lookupGatedOutbox(heldMutationId: string) {
	const outbox = new MemoryManagerOutbox();
	const lookupReached = new Deferred();
	const lookupReleased = new Deferred();
	const persistence: ManagerSyncPersistence = {
		readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
		latestCursor: (scope) => outbox.latestCursor(scope),
		async readMutation(scope, mutationId) {
			if (mutationId === heldMutationId) {
				lookupReached.resolve();
				await lookupReleased.promise;
			}
			return outbox.readMutation(scope, mutationId);
		},
		recordMutation: (record) => outbox.recordMutation(record)
	};
	return { persistence, lookupReached, releaseLookup: () => lookupReleased.resolve() };
}

// The workspace id is the order key, so writes to one workspace share a key and writes to two workspaces do not.
function addManager(
	key: string,
	persistence: ManagerSyncPersistence,
	run: (id: string) => Promise<void> | void = () => {}
) {
	const repository = resource(workspaceParams, (method) => ({
		add: method.add({
			input: idSchema,
			output: idSchema,
			async handler({ input, ctx }) {
				await run(input.id);
				return ctx.ok({ id: input.id });
			}
		})
	}));
	return manager({
		key,
		resource: repository,
		authorize: () => true,
		scope: (params) => params.workspaceId,
		orderKeys: (params) => [params.workspaceId],
		persistence
	});
}

const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

describe('manager mutation idempotency', () => {
	it('replays matching duplicate output/envelope without a second database write', async () => {
		const system = createSyncTestSystem();
		const bound = system.manager.bind({ workspaceId: 'workspace-1' });
		const args = { input: { id: 'n1', title: 'one' } };
		const first = await bound.add(args, { mutationId: 'same' });
		const second = await bound.add(args, { mutationId: 'same' });
		expect(first.isOk() && second.isOk()).toBe(true);
		expect(system.database.operations.filter((operation) => operation.startsWith('add:'))).toHaveLength(1);
		expect(system.persistence.mutationWrites).toHaveLength(1);
		expect(second.isOk() && second.value).toEqual(first.isOk() && first.value);
	});

	it('skips the duplicate lookup and arguments hash for a generated mutation id', async () => {
		const system = createSyncTestSystem();
		const readMutation = vi.spyOn(system.persistence, 'readMutation');
		const bound = system.manager.bind({ workspaceId: 'workspace-1' });
		await bound.add({ input: { id: 'n1', title: 'one' } });
		expect(readMutation).not.toHaveBeenCalled();
		expect(system.persistence.mutationWrites[0]).toMatchObject({ argsHash: '', status: 'finalized' });
		await bound.add({ input: { id: 'n2', title: 'two' } }, { mutationId: 'supplied' });
		expect(readMutation).toHaveBeenCalledTimes(1);
		expect(system.persistence.mutationWrites[1]?.argsHash).toBe(
			createHash('sha256').update('{"input":{"id":"n2","title":"two"}}').digest('hex')
		);
	});

	it('returns conflict for a reused mutation id with different method or args', async () => {
		const system = createSyncTestSystem();
		const bound = system.manager.bind({ workspaceId: 'workspace-1' });
		await bound.add({ input: { id: 'n1', title: 'one' } }, { mutationId: 'same' });
		const changed = await bound.add({ input: { id: 'n2', title: 'two' } }, { mutationId: 'same' });
		expect(changed.isErr() && changed.error.code).toBe('conflict');
		const method = await bound.delete({ query: { id: 'n1' } }, { mutationId: 'same' });
		expect(method.isErr() && method.error.code).toBe('conflict');
	});

	it('shares same-process concurrent execution for matching ids', async () => {
		const system = createSyncTestSystem();
		const gate = system.database.pauseNextCommit();
		const bound = system.manager.bind({ workspaceId: 'workspace-1' });
		const args = { input: { id: 'n1', title: 'one' } };
		const first = bound.add(args, { mutationId: 'same' });
		await gate.reached.promise;
		const second = bound.add(args, { mutationId: 'same' });
		gate.resolve();
		const results = await Promise.all([first, second]);
		expect(results.every((result) => result.isOk())).toBe(true);
		expect(system.database.operations.filter((operation) => operation.startsWith('add:'))).toHaveLength(1);
	});

	it('lets a duplicate caller cancel its own wait without cancelling the execution owner', async () => {
		const system = createSyncTestSystem();
		const gate = system.database.pauseNextCommit();
		const bound = system.manager.bind({ workspaceId: 'workspace-1' });
		const args = { input: { id: 'n1', title: 'one' } };
		let ownerSettled = false;
		const owner = bound.add(args, { mutationId: 'same' }).then((result) => {
			ownerSettled = true;
			return result;
		});
		await gate.reached.promise;

		const abort = new AbortController();
		abort.abort();
		const duplicate = await bound.add(args, { mutationId: 'same', signal: abort.signal });
		expect(duplicate.isErr() && duplicate.error.code).toBe('aborted');
		expect(ownerSettled).toBe(false);

		gate.resolve();
		expect((await owner).isOk()).toBe(true);
		expect(system.database.operations).toEqual(['add:workspace-1:n1']);
	});

	it('awaits asynchronous persistence and propagates operation execution state', async () => {
		const records: ManagerMutationRecord[] = [];
		const lookups: OperationExecution[] = [];
		const finals: OperationExecution[] = [];
		const persistence: ManagerSyncPersistence = {
			async readAfter(): Promise<ManagerOutboxRead> {
				return { cursorFound: true, envelopes: [], retainedEnvelopeCount: 0 };
			},
			async readMutation(_scope, _mutationId, execution) {
				await Promise.resolve();
				if (execution) {
					lookups.push(execution);
				}
				return undefined;
			},
			async recordMutation(record, execution) {
				await Promise.resolve();
				records.push(record);
				if (execution) {
					finals.push(execution);
				}
			}
		};
		const repository = resource(workspaceParams, (method) => ({
			add: method.add({
				input: idSchema,
				output: idSchema,
				handler({ input, ctx }) {
					return ctx.ok({ id: input.id });
				}
			})
		}));
		const notes = manager({
			key: 'async-persistence',
			resource: repository,
			authorize: () => true,
			scope: (params) => params.workspaceId,
			persistence
		});
		const controller = new AbortController();
		const result = await notes
			.bind({ workspaceId: 'w1' })
			.add({ input: { id: 'n1' } }, { mutationId: 'm1', signal: controller.signal, environment: 'env' });

		expect(result.isOk()).toBe(true);
		expect(records).toHaveLength(1);
		expect(lookups).toHaveLength(1);
		expect(finals).toHaveLength(1);
		expect([lookups[0]?.environment, finals[0]?.environment]).toEqual(['env', 'env']);
		// Finality after the source commit never follows a caller's cancellation.
		controller.abort();
		expect(finals[0]?.signal.aborted).toBe(false);
	});

	it('re-executes a mutation only after the default memory idempotency window expires', async () => {
		vi.useFakeTimers();
		vi.setSystemTime(new Date('2026-07-23T00:00:00.000Z'));
		let handlerCalls = 0;
		const repository = resource(workspaceParams, (method) => ({
			add: method.add({
				input: idSchema,
				output: idSchema,
				handler({ input, ctx }) {
					handlerCalls += 1;
					return ctx.ok({ id: input.id });
				}
			})
		}));
		const notes = manager({
			key: 'memory-idempotency-expiry',
			resource: repository,
			authorize: () => true,
			scope: (params) => params.workspaceId
		});
		const bound = notes.bind({ workspaceId: 'w1' });
		const args = { input: { id: 'n1' } };

		expect((await bound.add(args, { mutationId: 'same' })).isOk()).toBe(true);
		expect((await bound.add(args, { mutationId: 'same' })).isOk()).toBe(true);
		expect(handlerCalls).toBe(1);

		vi.advanceTimersByTime(60 * 60_000);
		expect((await bound.add(args, { mutationId: 'same' })).isOk()).toBe(true);
		expect(handlerCalls).toBe(1);

		vi.advanceTimersByTime(1);
		expect((await bound.add(args, { mutationId: 'same' })).isOk()).toBe(true);
		expect(handlerCalls).toBe(2);
	});

	it('runs a write without an id after an earlier write on its key, while that write looks up its id', async () => {
		const runs: string[] = [];
		const { persistence, lookupReached, releaseLookup } = lookupGatedOutbox('first');
		const bound = addManager('order-during-lookup', persistence, (id) => {
			runs.push(id);
		}).bind({ workspaceId: 'w1' });
		const first = bound.add({ input: { id: 'first' } }, { mutationId: 'first' });
		await lookupReached.promise;
		const second = bound.add({ input: { id: 'second' } });
		await settle();
		expect(runs).toEqual([]);

		releaseLookup();
		expect((await first).isOk() && (await second).isOk()).toBe(true);
		expect(runs).toEqual(['first', 'second']);
	});

	it('keeps a write on another order key concurrent with an earlier write that looks up its id', async () => {
		const runs: string[] = [];
		const { persistence, lookupReached, releaseLookup } = lookupGatedOutbox('first');
		const notes = addManager('independent-during-lookup', persistence, (id) => {
			runs.push(id);
		});
		const first = notes.bind({ workspaceId: 'w1' }).add({ input: { id: 'first' } }, { mutationId: 'first' });
		await lookupReached.promise;

		const other = await notes.bind({ workspaceId: 'w2' }).add({ input: { id: 'other' } });
		expect(other.isOk()).toBe(true);
		expect(runs).toEqual(['other']);

		releaseLookup();
		expect((await first).isOk()).toBe(true);
		expect(runs).toEqual(['other', 'first']);
	});

	// Forwards to a memory outbox; the lookup of every id waits for the test and rejects with an AbortError when cancelled.
	function abortAwareLookupOutbox() {
		const outbox = new MemoryManagerOutbox();
		const lookupReached = new Deferred();
		const lookupReleased = new Deferred();
		const lookupSignals: AbortSignal[] = [];
		const persistence: ManagerSyncPersistence = {
			readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
			latestCursor: (scope) => outbox.latestCursor(scope),
			async readMutation(scope, mutationId, execution) {
				const signal = execution?.signal;
				if (!signal) {
					throw new Error('expected an execution signal');
				}
				lookupSignals.push(signal);
				lookupReached.resolve();
				let onAbort!: () => void;
				const cancelled = new Promise<never>((_resolve, reject) => {
					onAbort = () => reject(new DOMException('aborted', 'AbortError'));
					signal.addEventListener('abort', onAbort, { once: true });
				});
				await Promise.race([lookupReleased.promise, cancelled]).finally(() =>
					signal.removeEventListener('abort', onAbort)
				);
				return outbox.readMutation(scope, mutationId);
			},
			recordMutation: (record) => outbox.recordMutation(record)
		};
		return { persistence, lookupReached, releaseLookup: () => lookupReleased.resolve(), lookupSignals };
	}

	it('keeps an abort-aware lookup running for a joined caller after the first caller aborts', async () => {
		const { persistence, lookupReached, releaseLookup, lookupSignals } = abortAwareLookupOutbox();
		const runs: string[] = [];
		const bound = addManager('abort-aware-lookup', persistence, (id) => {
			runs.push(id);
		}).bind({ workspaceId: 'w1' });
		const args = { input: { id: 'a' } };
		const ownerAbort = new AbortController();
		const owner = bound.add(args, { mutationId: 'same', signal: ownerAbort.signal });
		await lookupReached.promise;
		const joiner = bound.add(args, { mutationId: 'same' });
		await settle();

		ownerAbort.abort();
		const ownerResult = await owner;
		expect(ownerResult.isErr() && ownerResult.error.code).toBe('aborted');
		expect(lookupSignals.map((signal) => signal.aborted)).toEqual([false]);
		releaseLookup();
		const joinerResult = await joiner;
		expect(joinerResult.isOk() && joinerResult.value).toEqual({ id: 'a' });
		expect(runs).toEqual(['a']);
	});

	it('cancels an abort-aware lookup once every caller aborted, and runs a later call with the same id', async () => {
		const { persistence, lookupReached, releaseLookup, lookupSignals } = abortAwareLookupOutbox();
		const runs: string[] = [];
		const bound = addManager('abort-aware-lookup-all', persistence, (id) => {
			runs.push(id);
		}).bind({ workspaceId: 'w1' });
		const args = { input: { id: 'a' } };
		const firstAbort = new AbortController();
		const secondAbort = new AbortController();
		const first = bound.add(args, { mutationId: 'same', signal: firstAbort.signal });
		await lookupReached.promise;
		const second = bound.add(args, { mutationId: 'same', signal: secondAbort.signal });
		await settle();

		firstAbort.abort();
		expect((await first).isErr()).toBe(true);
		expect(lookupSignals.map((signal) => signal.aborted)).toEqual([false]);
		secondAbort.abort();
		const secondResult = await second;
		expect(secondResult.isErr() && secondResult.error.code).toBe('aborted');
		expect(lookupSignals.map((signal) => signal.aborted)).toEqual([true]);
		expect(runs).toEqual([]);

		releaseLookup();
		const retried = await bound.add(args, { mutationId: 'same' });
		expect(retried.isOk() && retried.value).toEqual({ id: 'a' });
		expect(runs).toEqual(['a']);
	});

	it('returns conflict for a reused mutation id with other arguments on a shared order key', async () => {
		const runs: string[] = [];
		const handled = new Deferred();
		const commit = new Deferred();
		const notes = addManager('conflict-shared-key', recordingOutbox().persistence, async (id) => {
			runs.push(id);
			handled.resolve();
			await commit.promise;
		});
		const bound = notes.bind({ workspaceId: 'w1' });
		const first = bound.add({ input: { id: 'a' } }, { mutationId: 'same' });
		await handled.promise;
		// The conflict answers while the first attempt is still held, without waiting for its turn.
		const changedResult = await bound.add({ input: { id: 'b' } }, { mutationId: 'same' });
		expect(changedResult.isErr() && changedResult.error.code).toBe('conflict');
		commit.resolve();

		expect((await first).isOk()).toBe(true);
		expect(runs).toEqual(['a']);
	});

	it('runs the resource again for a duplicate that arrives after a failed attempt finished', async () => {
		let handlerCalls = 0;
		const repository = resource(workspaceParams, (method) => ({
			add: method.add({
				input: idSchema,
				output: idSchema,
				handler({ input, ctx }) {
					handlerCalls += 1;
					if (handlerCalls === 1) {
						throw new Error('source unavailable');
					}
					return ctx.ok({ id: input.id });
				}
			})
		}));
		const notes = manager({
			key: 'retry-after-failure',
			resource: repository,
			authorize: () => true,
			scope: (params) => params.workspaceId,
			orderKeys: (params) => [params.workspaceId]
		});
		const bound = notes.bind({ workspaceId: 'w1' });
		const args = { input: { id: 'n1' } };

		const failed = await bound.add(args, { mutationId: 'same' });
		expect(failed.isErr() && failed.error.message).toBe('source unavailable');
		const retried = await bound.add(args, { mutationId: 'same' });
		expect(retried.isOk()).toBe(true);
		expect(handlerCalls).toBe(2);
	});

	it('aborts a duplicate that joined the first attempt without aborting the first attempt', async () => {
		const runs: string[] = [];
		const handled = new Deferred();
		const commit = new Deferred();
		const notes = addManager('joined-caller-aborted', recordingOutbox().persistence, async (id) => {
			runs.push(id);
			handled.resolve();
			await commit.promise;
		});
		const bound = notes.bind({ workspaceId: 'w1' });
		const first = bound.add({ input: { id: 'a' } }, { mutationId: 'same' });
		await handled.promise;
		const controller = new AbortController();
		const duplicate = bound.add({ input: { id: 'a' } }, { mutationId: 'same', signal: controller.signal });
		await settle();
		controller.abort();

		const duplicateResult = await duplicate;
		expect(duplicateResult.isErr() && duplicateResult.error.code).toBe('aborted');
		commit.resolve();
		expect((await first).isOk()).toBe(true);
		expect(runs).toEqual(['a']);
	});

	it('keeps its turn for a shared write while any caller waits, ahead of a later distinct write', async () => {
		const runs: string[] = [];
		const holderReached = new Deferred();
		const holderGate = new Deferred();
		const bound = addManager('first-left-queued', recordingOutbox().persistence, async (id) => {
			runs.push(id);
			if (id === 'holder') {
				holderReached.resolve();
				await holderGate.promise;
			}
		}).bind({ workspaceId: 'w1' });
		const holder = bound.add({ input: { id: 'holder' } });
		await holderReached.promise;
		const controller = new AbortController();
		const first = bound.add({ input: { id: 'a' } }, { mutationId: 'same', signal: controller.signal });
		const joiner = bound.add({ input: { id: 'a' } }, { mutationId: 'same' });
		const secondJoiner = bound.add({ input: { id: 'a' } }, { mutationId: 'same' });
		await settle();
		const later = bound.add({ input: { id: 'c' } });
		await settle();
		controller.abort();

		const firstResult = await first;
		expect(firstResult.isErr() && firstResult.error.code).toBe('aborted');
		holderGate.resolve();
		expect((await holder).isOk()).toBe(true);
		const [joinerResult, secondResult, laterResult] = await Promise.all([joiner, secondJoiner, later]);
		expect(joinerResult.isOk() && joinerResult.value).toEqual({ id: 'a' });
		expect(secondResult.isOk() && secondResult.value).toEqual({ id: 'a' });
		expect(laterResult.isOk()).toBe(true);
		expect(runs).toEqual(['holder', 'a', 'c']);
	});

	it('keeps a running write for a joined caller after the first caller aborted, and runs the method once', async () => {
		const runs: string[] = [];
		const handled = new Deferred();
		const commit = new Deferred();
		const bound = addManager('abort-during-handler', recordingOutbox().persistence, async (id) => {
			runs.push(id);
			handled.resolve();
			await commit.promise;
		}).bind({ workspaceId: 'w1' });
		const controller = new AbortController();
		const first = bound.add({ input: { id: 'a' } }, { mutationId: 'same', signal: controller.signal });
		await handled.promise;
		const duplicate = bound.add({ input: { id: 'a' } }, { mutationId: 'same' });
		await settle();
		controller.abort();
		commit.resolve();

		const [firstResult, duplicateResult] = await Promise.all([first, duplicate]);
		expect(firstResult.isErr() && firstResult.error.code).toBe('aborted');
		expect(duplicateResult.isOk() && duplicateResult.value).toEqual({ id: 'a' });
		expect(runs).toEqual(['a']);
	});

	it('keeps a mutation id reserved until a write its last caller aborted has settled', async () => {
		const runs: string[] = [];
		const handled = new Deferred();
		const commit = new Deferred();
		const repository = resource(workspaceParams, (method) => ({
			add: method.add({
				input: idSchema,
				output: idSchema,
				async handler({ input, ctx }) {
					runs.push(input.id);
					handled.resolve();
					await commit.promise;
					return ctx.ok({ id: input.id });
				}
			})
		}));
		const bound = manager({
			key: 'reserved-until-settled',
			resource: repository,
			authorize: () => true,
			scope: (params) => params.workspaceId,
			persistence: recordingOutbox().persistence
		}).bind({ workspaceId: 'w1' });
		const controller = new AbortController();
		const first = bound.add({ input: { id: 'a' } }, { mutationId: 'same', signal: controller.signal });
		await handled.promise;
		controller.abort();
		await settle();
		const retry = bound.add({ input: { id: 'a' } }, { mutationId: 'same' });
		await settle();
		commit.resolve();

		const [, retryResult] = await Promise.all([first, retry]);
		expect(retryResult.isOk() && retryResult.value).toEqual({ id: 'a' });
		expect(runs).toEqual(['a']);
	});

	it('keeps the turn of a retry that waits for a cancelled write, ahead of a later distinct write', async () => {
		const runs: string[] = [];
		const handled = new Deferred();
		const commit = new Deferred();
		const bound = addManager('retry-keeps-turn', recordingOutbox().persistence, async (id) => {
			runs.push(id);
			if (runs.length === 1) {
				handled.resolve();
				await commit.promise;
				throw new Error('write failed');
			}
		}).bind({ workspaceId: 'w1' });
		const controller = new AbortController();
		const first = bound.add({ input: { id: 'a' } }, { mutationId: 'same', signal: controller.signal });
		await handled.promise;
		controller.abort();
		await settle();
		const retry = bound.add({ input: { id: 'a' } }, { mutationId: 'same' });
		const later = bound.add({ input: { id: 'c' } }, { mutationId: 'later' });
		await settle();
		commit.resolve();

		const [, retryResult, laterResult] = await Promise.all([first, retry, later]);
		expect(retryResult.isOk() && retryResult.value).toEqual({ id: 'a' });
		expect(laterResult.isOk()).toBe(true);
		expect(runs).toEqual(['a', 'a', 'c']);
	});

	describe('retries of one mutation id on different order keys', () => {
		// The lane is an order key the scope ignores, so one id can be sent on two lanes of the same scope.
		function laneManager() {
			const outbox = new MemoryManagerOutbox();
			const runs: string[] = [];
			const lookups: string[] = [];
			const gates = new Map<string, Deferred>();
			const entries = new Map<string, Deferred>();
			const gate = (id: string) => gates.get(id) ?? gates.set(id, new Deferred()).get(id)!;
			const entry = (id: string) => entries.get(id) ?? entries.set(id, new Deferred()).get(id)!;
			const lanes = manager({
				key: 'lanes',
				resource: resource(
					{ parse: (value: unknown) => value as { workspaceId: string; lane: string } },
					(method) => ({
						add: method.add({
							input: idSchema,
							output: idSchema,
							async handler({ input, ctx }) {
								runs.push(input.id);
								entry(input.id).resolve();
								await gate(input.id).promise;
								return ctx.ok({ id: input.id });
							}
						})
					})
				),
				authorize: () => true,
				scope: (params) => params.workspaceId,
				orderKeys: (params) => [params.lane],
				persistence: {
					readAfter: (scope, cursor, limit) => outbox.readAfter(scope, cursor, limit),
					latestCursor: (scope) => outbox.latestCursor(scope),
					readMutation(scope, mutationId) {
						lookups.push(mutationId);
						return outbox.readMutation(scope, mutationId);
					},
					recordMutation: (record) => outbox.recordMutation(record)
				}
			});
			return {
				runs,
				lookups,
				on: (lane: string) => lanes.bind({ workspaceId: 'w1', lane }),
				started: (id: string) => entry(id).promise,
				release: (id: string) => gate(id).resolve()
			};
		}
		// Resolves to undefined when the promise has not settled by the next macrotask.
		const answered = <T>(promise: Promise<T>) => Promise.race([promise, settle().then(() => undefined)]);

		it('runs the write once when a retry on another lane was aborted while its original still commits', async () => {
			const system = laneManager();
			const holder = system.on('y').add({ input: { id: 'holder' } });
			await system.started('holder');
			const original = new AbortController();
			const first = system.on('x').add({ input: { id: 'a' } }, { mutationId: 'm', signal: original.signal });
			await system.started('a');
			original.abort();
			// The retry arrives once the abort has cancelled the write; before that it would join it.
			await settle();
			const retryController = new AbortController();
			const secondAttempt = system
				.on('y')
				.add({ input: { id: 'a' } }, { mutationId: 'm', signal: retryController.signal });
			await settle();
			retryController.abort();
			const secondResult = await answered(secondAttempt);
			expect(secondResult?.isErr() && secondResult.error.code).toBe('aborted');

			system.release('holder');
			await holder;
			const third = system.on('y').add({ input: { id: 'a' } }, { mutationId: 'm' });
			await settle();
			expect(system.runs).toEqual(['holder', 'a']);
			system.release('a');

			const [firstResult, thirdResult] = await Promise.all([first, third]);
			expect(firstResult.isOk() && firstResult.value).toEqual({ id: 'a' });
			expect(thirdResult.isOk() && thirdResult.value).toEqual({ id: 'a' });
			expect(system.runs).toEqual(['holder', 'a']);
		});

		it('answers a retry aborted while its cancelled original still commits at once, without looking the id up', async () => {
			const system = laneManager();
			const original = new AbortController();
			const first = system.on('x').add({ input: { id: 'a' } }, { mutationId: 'm', signal: original.signal });
			await system.started('a');
			original.abort();
			// The retry arrives once the abort has cancelled the write; before that it would join it.
			await settle();
			const retryController = new AbortController();
			const retry = system
				.on('z')
				.add({ input: { id: 'a' } }, { mutationId: 'm', signal: retryController.signal });
			await settle();
			retryController.abort();

			const retryResult = await answered(retry);
			expect(retryResult?.isErr() && retryResult.error.code).toBe('aborted');
			expect(system.lookups).toEqual(['m']);
			system.release('a');
			expect((await first).isOk()).toBe(true);
			expect(system.lookups).toEqual(['m']);
		});
	});

	it('does not run a write for a caller that was already aborted when a live duplicate arrives with it', async () => {
		const environments: unknown[] = [];
		const { outbox, persistence } = recordingOutbox();
		const bound = addManager('aborted-before-admission', {
			...persistence,
			readMutation(scope, mutationId, execution) {
				environments.push(execution?.environment);
				return outbox.readMutation(scope, mutationId);
			}
		}).bind({ workspaceId: 'w1' });
		const controller = new AbortController();
		controller.abort();
		const [abortedResult, liveResult] = await Promise.all([
			bound.add(
				{ input: { id: 'a' } },
				{ mutationId: 'same', signal: controller.signal, environment: 'aborted' }
			),
			bound.add({ input: { id: 'a' } }, { mutationId: 'same', environment: 'live' })
		]);
		expect(abortedResult.isErr() && abortedResult.error.code).toBe('aborted');
		expect(liveResult.isOk() && liveResult.value).toEqual({ id: 'a' });
		expect(environments).toEqual(['live']);
	});

	it('settles a write aborted while it waits for its turn, and lets the writes after it run', async () => {
		const runs: string[] = [];
		const { persistence, lookupReached, releaseLookup } = lookupGatedOutbox('first');
		const bound = addManager('aborted-while-waiting', persistence, (id) => {
			runs.push(id);
		}).bind({ workspaceId: 'w1' });
		const first = bound.add({ input: { id: 'first' } }, { mutationId: 'first' });
		await lookupReached.promise;
		const controller = new AbortController();
		const queued = bound.add({ input: { id: 'queued' } }, { mutationId: 'queued', signal: controller.signal });
		await settle();
		controller.abort();
		const queuedResult = await queued;
		expect(queuedResult.isErr() && queuedResult.error.code).toBe('aborted');

		const later = bound.add({ input: { id: 'later' } });
		await settle();
		expect(runs).toEqual([]);
		releaseLookup();
		expect((await first).isOk() && (await later).isOk()).toBe(true);
		expect(runs).toEqual(['first', 'later']);
	});

	it('keeps a generated-id envelope replayable without keeping its mutation record', async () => {
		const { outbox, persistence, records } = recordingOutbox();
		const scope = encodeScope('generated-id', 'w1');
		const origin = outbox.latestCursor(scope);
		const bound = addManager('generated-id', persistence).bind({ workspaceId: 'w1' });
		await bound.add({ input: { id: 'n1' } });
		const record = records[0];
		if (!record?.envelope) {
			throw new Error('expected the generated-id write to produce an envelope');
		}
		expect(record.mutationId).toMatch(/:mutation:/);
		expect(outbox.readMutation(scope, record.mutationId)).toBeUndefined();
		expect(outbox.readAfter(scope, origin, 10).envelopes).toEqual([
			{ ...record.envelope, pos: [outbox.head(scope).pos[0], 1] }
		]);
	});
	describe('records stored by 2.2.0', () => {
		// 2.2.0 stored the stable JSON of the arguments where 2.3.0 stores its SHA-256 digest.
		const legacyRecord = (mutationId: string): ManagerMutationRecord => ({
			scope: encodeScope('legacy-record', 'w1'),
			mutationId,
			method: 'add',
			argsHash: '{"input":{"id":"a"}}',
			output: { id: 'stored' },
			status: 'finalized',
			createdAt: Date.now(),
			finalizedAt: Date.now()
		});

		it('answers the retry with the same arguments from the record, and conflicts on other arguments, without running the write', async () => {
			const outbox = new MemoryManagerOutbox();
			outbox.recordMutation(legacyRecord('old'));
			const runs: string[] = [];
			const bound = addManager('legacy-record', outbox, (id) => {
				runs.push(id);
			}).bind({ workspaceId: 'w1' });

			const retried = await bound.add({ input: { id: 'a' } }, { mutationId: 'old' });
			const other = await bound.add({ input: { id: 'b' } }, { mutationId: 'old' });

			expect(retried.isOk() && retried.value).toEqual({ id: 'stored' });
			expect(other.isErr() && other.error.code).toBe('conflict');
			expect(runs).toEqual([]);
		});
	});

	it('keeps an application order key equal to a mutation lane apart from that mutation id', async () => {
		const scope = encodeScope('lane-prefix', 'w1');
		const held = new Deferred();
		const entered = new Deferred();
		const runs: string[] = [];
		const bound = manager({
			key: 'lane-prefix',
			resource: resource(workspaceParams, (method) => ({
				add: method.add({
					input: idSchema,
					output: idSchema,
					async handler({ input, ctx }) {
						if (input.id === 'first') {
							entered.resolve();
							await held.promise;
						}
						runs.push(input.id);
						return ctx.ok({ id: input.id });
					}
				})
			})),
			authorize: () => true,
			scope: (params) => params.workspaceId,
			orderKeys: (_params, args) => [
				(args.input as { id: string }).id === 'first' ? 'unrelated' : `mutation:${scope}:m1`
			],
			outbox: new MemoryManagerOutbox()
		}).bind({ workspaceId: 'w1' });

		const first = bound.add({ input: { id: 'first' } }, { mutationId: 'm1' });
		try {
			await entered.promise;
			const second = await bound.add({ input: { id: 'second' } });

			expect(second.isOk()).toBe(true);
			expect(runs).toEqual(['second']);
		} finally {
			held.resolve();
		}
		expect((await first).isOk()).toBe(true);
	});
});
