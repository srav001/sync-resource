import { afterEach, describe, expect, it } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	resetSyncConfiguration,
	type ManagerTypeShape,
	type MethodType,
	type SyncEnvelope
} from '../../src/client/core.ts';
import { nextMacrotask, waitFor } from '../fixtures/async.ts';
import { ManualTransport, noopCache } from '../fixtures/clientRuntime.ts';
import { syncErrorResponse, syncResponse } from '../fixtures/responses.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

interface Note {
	readonly id: string;
	readonly title: string;
}

interface NotesManager extends ManagerTypeShape {
	readonly key: 'write-send-order';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<never, never, { readonly items: readonly Note[] }>;
		readonly mutate: MethodType<{ readonly id: string }, { readonly title: string }, Note>;
	};
}

interface SentWrite {
	readonly mutationId: string;
	readonly body: { readonly query: { readonly id: string }; readonly input: { readonly title: string } };
	readonly response: Deferred<Response>;
}

const base: readonly Note[] = [
	{ id: 'note-1', title: 'Base' },
	{ id: 'note-2', title: 'Other' }
];

afterEach(() => {
	resetSyncConfiguration();
});

async function createNotesStore() {
	const sent: SentWrite[] = [];
	configureSync({
		cache: { adapter: noopCache },
		transport: new ManualTransport(),
		fetch: async (_input, init) => {
			if (init?.method !== 'POST') {
				return syncResponse({ items: base });
			}
			const response = new Deferred<Response>();
			sent.push({
				mutationId: new Headers(init.headers).get('x-mutation-id') ?? '',
				body: JSON.parse(init.body as string) as SentWrite['body'],
				response
			});
			return response.promise;
		}
	});
	const store = createStore<NotesManager>({
		key: 'write-send-order',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => 'http://sync.test/notes',
		query: () => undefined
	});
	await store.hydrate();
	return { store, sent };
}

function succeed(write: SentWrite | undefined) {
	const note = { id: write?.body.query.id ?? '', title: write?.body.input.title ?? '' };
	const envelope: SyncEnvelope = {
		managerKey: 'write-send-order',
		scope: 'workspace-1',
		cursor: `cursor-${write?.mutationId ?? ''}`,
		sourceMutationId: write?.mutationId,
		changes: [{ type: 'itemUpdated', id: note.id, value: note }]
	};
	write?.response.resolve(syncResponse(note, envelope));
}

const titles = (sent: readonly SentWrite[]) => sent.map((write) => write.body.input.title);

describe('write send order', () => {
	it('sends a write to an item after the earlier write to it is answered', async () => {
		const { store, sent } = await createNotesStore();
		const first = store.mutate({ query: { id: 'note-1' }, input: { title: 'First' } });
		const second = store.mutate({ query: { id: 'note-1' }, input: { title: 'Second' } });
		await nextMacrotask();
		expect(titles(sent)).toEqual(['First']);
		expect(store.items()[0]).toEqual({ id: 'note-1', title: 'Second' });

		succeed(sent[0]);
		expect((await first).isOk()).toBe(true);
		await waitFor(() => sent.length === 2);
		expect(titles(sent)).toEqual(['First', 'Second']);

		succeed(sent[1]);
		expect((await second).isOk()).toBe(true);
		expect(store.items()[0]).toEqual({ id: 'note-1', title: 'Second' });
		store.dispose();
	});

	it('rolls back both writes to an item when both fail', async () => {
		const { store, sent } = await createNotesStore();
		const first = store.mutate({ query: { id: 'note-1' }, input: { title: 'First' } });
		const second = store.mutate({ query: { id: 'note-1' }, input: { title: 'Second' } });
		await nextMacrotask();

		sent[0]?.response.resolve(syncErrorResponse('first failed'));
		expect((await first).isErr()).toBe(true);
		expect(store.items()[0]).toEqual({ id: 'note-1', title: 'Second' });
		await waitFor(() => sent.length === 2);

		sent[1]?.response.resolve(syncErrorResponse('second failed'));
		expect((await second).isErr()).toBe(true);
		expect(store.pending()).toHaveLength(0);
		expect(store.items()).toEqual(base);
		store.dispose();
	});

	it('sends writes to different items at once', async () => {
		const { store, sent } = await createNotesStore();
		const first = store.mutate({ query: { id: 'note-1' }, input: { title: 'First' } });
		const second = store.mutate({ query: { id: 'note-2' }, input: { title: 'Second' } });
		await nextMacrotask();
		expect(titles(sent)).toEqual(['First', 'Second']);

		succeed(sent[1]);
		succeed(sent[0]);
		expect((await second).isOk() && (await first).isOk()).toBe(true);
		expect(store.items()).toEqual([
			{ id: 'note-1', title: 'First' },
			{ id: 'note-2', title: 'Second' }
		]);
		store.dispose();
	});
});
