import { describe, expect, it } from 'vite-plus/test';

import { MemoryManagerOutbox } from '../../src/server/index.ts';

const MAX_SCOPES = 4096;

const envelope = (scope: string, cursor: string) => ({
	managerKey: 'notes',
	scope,
	cursor,
	changes: [{ type: 'itemAdded' as const, id: cursor, value: { id: cursor } }]
});

const cursors = (outbox: MemoryManagerOutbox, scope: string, after: string) =>
	outbox.readAfter(scope, after, 10).envelopes.map((value) => value.cursor);

describe('memory outbox scope bound', () => {
	const fill = (outbox: MemoryManagerOutbox, from: number, to: number) => {
		for (let index = from; index < to; index += 1) {
			outbox.append(envelope(`notes:s${index}`, `c${index}`));
		}
	};

	it('drops the least recently written scope once the bound is exceeded', () => {
		const outbox = new MemoryManagerOutbox();
		fill(outbox, 0, MAX_SCOPES);
		outbox.append(envelope('notes:s0', 'again'));
		expect(outbox.readAfter('notes:s1', 'c1', 10).cursorFound).toBe(true);
		fill(outbox, MAX_SCOPES, MAX_SCOPES + 1);
		expect(outbox.readAfter('notes:s1', 'c1', 10).cursorFound).toBe(false);
		expect(outbox.readAfter('notes:s0', 'c0', 10)).toMatchObject({
			cursorFound: true,
			envelopes: [{ cursor: 'again' }]
		});
		expect(outbox.readAfter('notes:s2', 'c2', 10).cursorFound).toBe(true);
	});

	it('replays the origin while the ring holds exactly its capacity, and resets one envelope later', () => {
		const outbox = new MemoryManagerOutbox(2);
		const origin = outbox.latestCursor('notes:x');
		outbox.append(envelope('notes:x', 'x1'));
		outbox.append(envelope('notes:x', 'x2'));
		expect(cursors(outbox, 'notes:x', origin)).toEqual(['x1', 'x2']);
		outbox.append(envelope('notes:x', 'x3'));
		expect(outbox.readAfter('notes:x', origin, 10)).toMatchObject({ cursorFound: false, retainedEnvelopeCount: 2 });
	});

	it('never replays the origin read before a scope whose pruned history was evicted', () => {
		const outbox = new MemoryManagerOutbox();
		const oldOrigin = outbox.latestCursor('notes:x');
		outbox.append(envelope('notes:x', 'x1'));
		outbox.pruneScope('notes:x');
		fill(outbox, 0, MAX_SCOPES);
		outbox.append(envelope('notes:x', 'x2'));
		expect(outbox.readAfter('notes:x', oldOrigin, 10)).toMatchObject({ cursorFound: false });
	});

	it('keeps an origin read after the drop of the last scope that began before it', () => {
		const outbox = new MemoryManagerOutbox();
		fill(outbox, 0, MAX_SCOPES + 1);
		const origin = outbox.latestCursor('notes:x');
		fill(outbox, MAX_SCOPES + 1, MAX_SCOPES + 2);
		expect(outbox.readAfter('notes:s1', 'c1', 10).cursorFound).toBe(false);
		expect(outbox.readAfter('notes:x', origin, 10)).toMatchObject({ cursorFound: true, envelopes: [] });
		outbox.append(envelope('notes:x', 'x1'));
		expect(cursors(outbox, 'notes:x', origin)).toEqual(['x1']);
	});
});
