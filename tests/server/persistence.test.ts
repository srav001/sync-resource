import { describe, expect, it } from 'vite-plus/test';

import { MemoryManagerOutbox } from '../../src/server/index.ts';

const envelope = (cursor: string) => ({
	managerKey: 'notes',
	scope: 'notes:s',
	cursor,
	changes: [{ type: 'itemAdded' as const, id: cursor, value: { id: cursor } }]
});

describe('memory manager persistence', () => {
	it('retains newest envelopes and reports cursor gaps', () => {
		const outbox = new MemoryManagerOutbox(2);
		outbox.append(envelope('c1'));
		outbox.append(envelope('c2'));
		outbox.append(envelope('c3'));
		expect(outbox.readAfter('notes:s', 'c1', 10)).toMatchObject({ cursorFound: false, retainedEnvelopeCount: 2 });
		expect(outbox.readAfter('notes:s', 'c2', 10)).toMatchObject({ cursorFound: true, envelopes: [envelope('c3')] });
		expect(outbox.readAfter('notes:s', 'c3', 10)).toMatchObject({ cursorFound: true, envelopes: [] });
	});

	it('replays from the first retained envelope with a repeated cursor and across the ring wrap', () => {
		const outbox = new MemoryManagerOutbox(3);
		for (const cursor of ['a', 'b', 'a', 'c', 'd']) {
			outbox.append(envelope(cursor));
		}
		expect(outbox.latestCursor('notes:s')).toBe('d');
		expect(outbox.readAfter('notes:s', 'a', 10).envelopes.map((value) => value.cursor)).toEqual(['c', 'd']);
		expect(outbox.readAfter('notes:s', 'a', 1).envelopes.map((value) => value.cursor)).toEqual(['c']);
		expect(outbox.readAfter('notes:s', 'b', 10)).toMatchObject({ cursorFound: false, retainedEnvelopeCount: 3 });
	});

	it('accepts only a nonnegative safe integer capacity', () => {
		for (const capacity of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1]) {
			expect(() => new MemoryManagerOutbox(capacity)).toThrow(RangeError);
		}
	});

	describe('idle scope pruning', () => {
		const scope = 'notes:s';
		const filled = (capacity?: number) => {
			const outbox = new MemoryManagerOutbox(capacity);
			const origin = outbox.latestCursor(scope);
			for (const cursor of ['c1', 'c2', 'c3', 'c4', 'c5']) {
				outbox.append(envelope(cursor));
			}
			outbox.pruneScope(scope);
			return { outbox, origin };
		};

		it('keeps only the newest cursor, so the current cursor replays nothing', () => {
			const { outbox } = filled();
			expect(outbox.latestCursor(scope)).toBe('c5');
			expect(outbox.readAfter(scope, 'c5', 10)).toEqual({
				envelopes: [],
				cursorFound: true,
				retainedEnvelopeCount: 0
			});
		});

		it('resets every older cursor and the origin', () => {
			const { outbox, origin } = filled();
			for (const cursor of ['c1', 'c4', origin]) {
				expect(outbox.readAfter(scope, cursor, 10)).toMatchObject({
					cursorFound: false,
					retainedEnvelopeCount: 0
				});
			}
		});

		it('replays from the pruned cursor until the ring replaces its history', () => {
			const { outbox, origin } = filled(3);
			outbox.append(envelope('c6'));
			outbox.append(envelope('c7'));
			expect(outbox.readAfter(scope, 'c5', 10).envelopes.map((value) => value.cursor)).toEqual(['c6', 'c7']);
			outbox.append(envelope('c8'));
			expect(outbox.readAfter(scope, 'c5', 10)).toMatchObject({
				cursorFound: true,
				retainedEnvelopeCount: 3,
				envelopes: [{ cursor: 'c6' }, { cursor: 'c7' }, { cursor: 'c8' }]
			});
			expect(outbox.readAfter(scope, 'c6', 10).envelopes.map((value) => value.cursor)).toEqual(['c7', 'c8']);
			expect(outbox.readAfter(scope, origin, 10).cursorFound).toBe(false);
			outbox.append(envelope('c9'));
			expect(outbox.readAfter(scope, 'c5', 10)).toMatchObject({ cursorFound: false, retainedEnvelopeCount: 3 });
		});

		it('prunes a one-envelope scope: the current cursor replays nothing and the origin is unknown', () => {
			const outbox = new MemoryManagerOutbox();
			const origin = outbox.latestCursor(scope);
			outbox.append(envelope('c1'));
			outbox.pruneScope('notes:unseen');
			expect(outbox.readAfter(scope, origin, 10)).toMatchObject({
				cursorFound: true,
				envelopes: [envelope('c1')]
			});
			outbox.pruneScope(scope);
			expect(outbox.readAfter(scope, 'c1', 10)).toEqual({
				envelopes: [],
				cursorFound: true,
				retainedEnvelopeCount: 0
			});
			expect(outbox.readAfter(scope, origin, 10)).toMatchObject({ cursorFound: false, retainedEnvelopeCount: 0 });
		});
	});

	it('records mutation envelopes and supports lookup/pruning', () => {
		const outbox = new MemoryManagerOutbox();
		const value = envelope('c1');
		const record = {
			scope: 'notes:s',
			mutationId: 'm1',
			method: 'add',
			argsHash: 'h',
			output: { id: 'c1' },
			envelope: value,
			status: 'finalized' as const,
			createdAt: Date.now(),
			finalizedAt: Date.now()
		};
		const position = outbox.recordMutation(record);
		expect(position).toEqual([expect.any(String), 1]);
		expect(outbox.readMutation('notes:s', 'm1')).toEqual({ ...record, envelope: { ...value, pos: position } });
		expect(outbox.readAfter('notes:s', 'c1', 10).cursorFound).toBe(true);
		outbox.pruneScope('notes:s');
		expect(outbox.readMutation('notes:s', 'm1')).toBeUndefined();
	});
});
