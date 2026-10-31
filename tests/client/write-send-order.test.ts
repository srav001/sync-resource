import { afterEach, describe, expect, it } from 'vite-plus/test';

import {
	configureSync,
	resetSyncConfiguration,
	type ManagerTypeShape,
	type MethodType,
	type SyncEnvelope
} from '../../src/client/core.ts';
import { ClientStoreCore } from '../../src/client/store.ts';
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
	const core = new ClientStoreCore<NotesManager>(
		{
			key: 'write-send-order',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/notes',
			query: () => undefined
		},
		undefined,
		(run) => run()
	);
	const store = core.api();
	await store.hydrate();
	return { store, sent, core };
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

	it('rolls back a queued write aborted before it is sent', async () => {
		const { store, sent } = await createNotesStore();
		const first = store.mutate({ query: { id: 'note-1' }, input: { title: 'First' } });
		const controller = new AbortController();
		const second = store.mutate(
			{ query: { id: 'note-1' }, input: { title: 'Second' } },
			{ signal: controller.signal }
		);
		await nextMacrotask();
		controller.abort();
		const result = await second;
		expect(result.isErr() && result.error.code).toBe('aborted');
		expect(store.items()[0]).toEqual({ id: 'note-1', title: 'First' });

		succeed(sent[0]);
		expect((await first).isOk()).toBe(true);
		await nextMacrotask();
		expect(titles(sent)).toEqual(['First']);
		store.dispose();
	});

	it('keeps no send chain after 10,000 writes', async () => {
		const { store, sent, core } = await createNotesStore();
		for (let wave = 0; wave < 100; wave += 1) {
			const writes = Array.from({ length: 100 }, (_, index) =>
				store.mutate({
					query: { id: `note-${String(index)}` },
					input: { title: `${String(wave)}-${String(index)}` }
				})
			);
			await nextMacrotask();
			for (const write of sent.slice(wave * 100)) {
				succeed(write);
			}
			await Promise.all(writes);
		}
		await nextMacrotask();
		expect(sent).toHaveLength(10_000);
		expect((core as unknown as { unansweredWrites: Map<string, unknown> }).unansweredWrites.size).toBe(0);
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
