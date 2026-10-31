import { afterEach, describe, expect, it } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	resetSyncConfiguration,
	type ManagerTypeShape,
	type MethodType
} from '../../src/client/core.ts';
import { ManualTransport, noopCache } from '../fixtures/clientRuntime.ts';
import { syncErrorResponse, syncResponse } from '../fixtures/responses.ts';

interface Note {
	readonly id: string;
	readonly title: string;
}

interface NotesManager extends ManagerTypeShape {
	readonly key: 'write-error-state';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<never, never, { readonly items: readonly Note[] }>;
		readonly mutate: MethodType<{ readonly id: string }, { readonly $set: { readonly title: string } }, Note>;
	};
}

const note: Note = { id: 'note-1', title: 'Base' };

afterEach(() => {
	resetSyncConfiguration();
});

function createNotesStore(responses: { read: () => Response; write: () => Response }) {
	configureSync({
		cache: { adapter: noopCache },
		transport: new ManualTransport(),
		fetch: async (_input, init) => (init?.method === 'POST' ? responses.write() : responses.read())
	});
	return createStore<NotesManager>({
		key: 'write-error-state',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => 'http://sync.test/notes',
		query: () => undefined
	});
}

describe('write failures and the store error', () => {
	it('returns a failed write in its result without setting the store error', async () => {
		const store = createNotesStore({
			read: () => syncResponse({ items: [note] }),
			write: () => syncErrorResponse('rename failed')
		});
		await store.hydrate();

		const write = await store.mutate({ query: { id: 'note-1' }, input: { $set: { title: 'Renamed' } } });
		expect(write.isErr() && write.error.recovery).toEqual({ restored: true, source: 'memory' });
		expect(store.items()).toEqual([note]);
		expect(store.error()).toBeNull();
		store.dispose();
	});

	it('keeps a read failure through a failed write without an error event', async () => {
		const store = createNotesStore({
			read: () => syncErrorResponse('read failed'),
			write: () => syncErrorResponse('rename failed')
		});
		expect((await store.hydrate()).isErr()).toBe(true);
		const readError = store.error();
		let errorEvents = 0;
		const stop = store.on.error(() => {
			errorEvents += 1;
		});

		expect((await store.mutate({ query: { id: 'note-1' }, input: { $set: { title: 'Renamed' } } })).isErr()).toBe(
			true
		);
		expect(store.error()).toBe(readError);
		expect(errorEvents).toBe(0);
		stop();
		store.dispose();
	});

	it('records a failed refresh and clears it when a later read succeeds', async () => {
		const reads = [
			syncErrorResponse('first read failed'),
			syncResponse({ items: [note] }),
			syncErrorResponse('refresh failed')
		];
		const store = createNotesStore({
			read: () => reads.shift() ?? syncResponse({ items: [note] }),
			write: () => syncResponse(note)
		});
		expect((await store.hydrate()).isErr()).toBe(true);
		expect(store.error()?.message).toBe('first read failed');

		expect((await store.refresh()).isOk()).toBe(true);
		expect(store.error()).toBeNull();

		expect((await store.refresh()).isErr()).toBe(true);
		expect(store.error()?.message).toBe('refresh failed');

		expect((await store.refresh()).isOk()).toBe(true);
		expect(store.error()).toBeNull();
		store.dispose();
	});

	it('keeps a read failure as the store error through a successful write', async () => {
		const store = createNotesStore({
			read: () => syncErrorResponse('read failed'),
			write: () => syncResponse({ ...note, title: 'Renamed' })
		});
		expect((await store.hydrate()).isErr()).toBe(true);
		const readError = store.error();
		expect(readError?.message).toBe('read failed');

		expect((await store.mutate({ query: { id: 'note-1' }, input: { $set: { title: 'Renamed' } } })).isOk()).toBe(
			true
		);
		expect(store.error()).toBe(readError);
		store.dispose();
	});
});
