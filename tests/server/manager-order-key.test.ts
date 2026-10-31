import { afterEach, describe, expect, it } from 'vite-plus/test';

import {
	change,
	err,
	manager,
	resource,
	syncError,
	type ManagerRealtimeBus,
	type SyncEnvelope
} from '../../src/server/index.ts';
import { resetSharedStreamForTests } from '../../src/server/streamMultiplexer.ts';
import { idSchema, workspaceParams } from '../fixtures/schemas.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

const valueSchema = {
	parse(value: unknown): { value: number } {
		if (!value || typeof value !== 'object' || typeof (value as { value?: unknown }).value !== 'number') {
			throw new Error('invalid value');
		}
		return value as { value: number };
	}
};

afterEach(() => resetSharedStreamForTests());

// Each write commits as soon as its handler runs, then waits for its own gate before returning, like a handler that
// records history after its commit.
function gatedNotes(key: string, orderKeys?: (args: { readonly query?: unknown }) => readonly string[]) {
	const committed: string[] = [];
	const published: string[] = [];
	const gates = new Map<string, Deferred>();
	const gate = (label: string) => gates.get(label) ?? gates.set(label, new Deferred()).get(label)!;
	const bus: ManagerRealtimeBus = {
		publish(envelope: SyncEnvelope) {
			for (const item of envelope.changes) {
				if (item.type === 'itemUpdated') {
					published.push(`${item.id}:${String((item.value as { value: number }).value)}`);
				}
			}
		},
		subscribe: () => () => {}
	};
	const notes = manager({
		key,
		resource: resource(workspaceParams, (method) => ({
			mutate: method.mutate({
				query: idSchema,
				input: valueSchema,
				output: valueSchema,
				async handler({ query, input, ctx }) {
					const label = `${query.id}:${String(input.value)}`;
					if (input.value < 0) {
						return err(syncError('conflict', 'rejected'));
					}
					committed.push(label);
					await gate(label).promise;
					return ctx.ok({
						output: input,
						changes: [change.itemUpdated({ id: query.id, value: input })]
					});
				}
			})
		})),
		authorize: () => true,
		scope: (params) => params.workspaceId,
		orderKeys: orderKeys && ((_params, args) => orderKeys(args)),
		realtimeBus: bus
	});
	const bound = notes.bind({ workspaceId: 'w1' });
	const write = (id: string, value: number, signal?: AbortSignal) =>
		bound.mutate({ query: { id }, input: { value } }, { signal });
	const release = (label: string) => gate(label).resolve();
	return { committed, published, write, release, bound };
}

const byId = (args: { readonly query?: unknown }) => (args.query as { id: string }).id.split(',');
const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

describe('manager orderKeys', () => {
	it('publishes overlapping writes without a key in handler return order, not commit order', async () => {
		const notes = gatedNotes('unordered');
		const writes = [0, 1, 2, 3, 4].map((value) => notes.write('n1', value));
		await settle();
		for (const value of [4, 3, 2, 1, 0]) {
			notes.release(`n1:${String(value)}`);
			await settle();
		}
		await Promise.all(writes);

		expect(notes.committed).toEqual(['n1:0', 'n1:1', 'n1:2', 'n1:3', 'n1:4']);
		expect(notes.published).toEqual(['n1:4', 'n1:3', 'n1:2', 'n1:1', 'n1:0']);
	});

	it('publishes overlapping writes that share a key in commit order', async () => {
		const notes = gatedNotes('ordered', byId);
		const writes = [0, 1, 2, 3, 4].map((value) => notes.write('n1', value));
		await settle();
		expect(notes.committed).toEqual(['n1:0']);
		for (const value of [4, 3, 2, 1, 0]) {
			notes.release(`n1:${String(value)}`);
			await settle();
		}
		const results = await Promise.all(writes);

		expect(results.every((result) => result.isOk())).toBe(true);
		expect(notes.committed).toEqual(['n1:0', 'n1:1', 'n1:2', 'n1:3', 'n1:4']);
		expect(notes.published).toEqual(notes.committed);
	});

	it('runs writes with different keys concurrently', async () => {
		const notes = gatedNotes('keyed', byId);
		const first = notes.write('a', 1);
		const second = notes.write('b', 1);
		await settle();
		expect(notes.committed).toEqual(['a:1', 'b:1']);

		notes.release('b:1');
		expect((await second).isOk()).toBe(true);
		expect(notes.published).toEqual(['b:1']);

		notes.release('a:1');
		await first;
		expect(notes.published).toEqual(['b:1', 'a:1']);
	});

	it('orders a write with several keys against each of them', async () => {
		const notes = gatedNotes('multi', byId);
		const both = notes.write('a,b', 1);
		const onA = notes.write('a', 2);
		const onC = notes.write('c', 3);
		await settle();
		expect(notes.committed).toEqual(['a,b:1', 'c:3']);

		notes.release('a:2');
		notes.release('c:3');
		await onC;
		expect(notes.published).toEqual(['c:3']);

		notes.release('a,b:1');
		await Promise.all([both, onA]);
		expect(notes.committed).toEqual(['a,b:1', 'c:3', 'a:2']);
		expect(notes.published).toEqual(['c:3', 'a,b:1', 'a:2']);
	});

	it('orders a batch by the keys of all its writes', async () => {
		const notes = gatedNotes('batch', byId);
		const first = notes.write('n1', 1);
		const batch = notes.bound.mutate([
			{ query: { id: 'n1' }, input: { value: 2 } },
			{ query: { id: 'n2' }, input: { value: 3 } }
		]);
		await settle();
		expect(notes.committed).toEqual(['n1:1']);

		for (const label of ['n2:3', 'n1:2', 'n1:1']) {
			notes.release(label);
		}
		await Promise.all([first, batch]);
		expect(notes.committed).toEqual(['n1:1', 'n1:2', 'n2:3']);
		expect(notes.published).toEqual(['n1:1', 'n1:2', 'n2:3']);
	});

	it('settles a write aborted while it waits without running it, and keeps later writes behind the earlier one', async () => {
		const notes = gatedNotes('aborted', byId);
		const first = notes.write('n1', 1);
		const controller = new AbortController();
		const queued = notes.write('n1', 2, controller.signal);
		await settle();
		controller.abort();
		const result = await queued;
		expect(result.isErr() && result.error.code).toBe('aborted');

		const later = notes.write('n1', 3);
		notes.release('n1:3');
		await settle();
		expect(notes.committed).toEqual(['n1:1']);

		notes.release('n1:1');
		await Promise.all([first, later]);
		expect(notes.committed).toEqual(['n1:1', 'n1:3']);
		expect(notes.published).toEqual(['n1:1', 'n1:3']);
	});

	it('runs the next write after a failed one', async () => {
		const notes = gatedNotes('failing', byId);
		const failed = notes.write('n1', -1);
		const next = notes.write('n1', 1);
		notes.release('n1:1');

		expect((await failed).isErr()).toBe(true);
		expect((await next).isOk()).toBe(true);
		expect(notes.published).toEqual(['n1:1']);
	});
});
