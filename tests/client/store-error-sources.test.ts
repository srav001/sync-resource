import { afterEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	resetSyncConfiguration,
	type CacheAdapter,
	type ManagerTypeShape,
	type MethodType
} from '../../src/client/core.ts';
import { ManualTransport, noopCache } from '../fixtures/clientRuntime.ts';
import { syncErrorResponse, syncResponse } from '../fixtures/responses.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

interface Note {
	readonly id: string;
	readonly bucket: string;
	readonly title: string;
}

interface NotesManager extends ManagerTypeShape {
	readonly key: 'store-error-sources';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<{ readonly bucket: string }, never, { readonly items: readonly Note[] }>;
		readonly mutate: MethodType<{ readonly id: string }, { readonly $set: { readonly title: string } }, Note>;
	};
}

interface ProfileManager extends ManagerTypeShape {
	readonly key: 'store-error-sources-profile';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly get: MethodType<never, never, Note>;
	};
}

interface EditableNoteManager extends ManagerTypeShape {
	readonly key: 'store-error-sources-editable';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly get: MethodType<never, never, Note>;
		readonly mutate: MethodType<{ readonly id: string }, { readonly $set: { readonly title: string } }, Note>;
	};
}

interface LocalizedProfileManager extends ManagerTypeShape {
	readonly key: 'store-error-sources-localized';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly get: MethodType<{ readonly locale: string }, never, Note>;
	};
}

const note = (bucket: string): Note => ({ id: `note-${bucket}`, bucket, title: bucket });

afterEach(() => {
	vi.useRealTimers();
	resetSyncConfiguration();
});

function createNotesStore(
	query: () => { readonly bucket: string },
	read: (bucket: string) => Response | Promise<Response>,
	cache: CacheAdapter = noopCache
) {
	configureSync({
		cache: { adapter: cache },
		transport: new ManualTransport(),
		fetch: async (input, init) => {
			if (init?.method === 'POST') {
				return syncResponse(note('a'));
			}
			const url = new URL(input instanceof Request ? input.url : String(input));
			return read((JSON.parse(url.searchParams.get('query') ?? '{}') as { bucket: string }).bucket);
		}
	});
	return createStore<NotesManager>({
		key: 'store-error-sources',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => 'http://sync.test/notes',
		query
	});
}

describe('store error sources', () => {
	it("keeps the current view's read failure when a replaced view's read succeeds late", async () => {
		const lateA = new Deferred<Response>();
		let bucket = 'a';
		const store = createNotesStore(
			() => ({ bucket }),
			(requested) => (requested === 'a' ? lateA.promise : syncErrorResponse('b failed'))
		);
		const replaced = store.refresh();
		bucket = 'b';
		expect((await store.refresh()).isErr()).toBe(true);

		lateA.resolve(syncResponse({ items: [note('a')] }));
		expect((await replaced).isOk()).toBe(true);
		expect(store.error()?.message).toBe('b failed');
		store.dispose();
	});

	it("does not record a replaced view's late read failure", async () => {
		const lateA = new Deferred<Response>();
		let bucket = 'a';
		const store = createNotesStore(
			() => ({ bucket }),
			(requested) => (requested === 'a' ? lateA.promise : syncResponse({ items: [note('b')] }))
		);
		const replaced = store.refresh();
		bucket = 'b';
		expect((await store.refresh()).isOk()).toBe(true);

		lateA.resolve(syncErrorResponse('a failed'));
		expect((await replaced).isErr()).toBe(true);
		expect(store.error()).toBeNull();
		store.dispose();
	});

	it('reports reads for another query family only to their caller and clears on loadMore of the current view', async () => {
		const reads: Record<string, Response[]> = {
			a: [syncResponse({ items: [note('a')] }), syncErrorResponse('a failed')],
			c: [syncErrorResponse('c failed')]
		};
		const store = createNotesStore(
			() => ({ bucket: 'a' }),
			(requested) => reads[requested]?.shift() ?? syncResponse({ items: [note(requested)] })
		);
		expect((await store.refresh()).isOk()).toBe(true);
		const other = store.list({ bucket: 'c' });
		expect((await other.refresh()).isErr()).toBe(true);
		expect(store.error()).toBeNull();

		expect((await store.refresh()).isErr()).toBe(true);
		expect((await other.refresh()).isOk()).toBe(true);
		expect(store.error()?.message).toBe('a failed');

		expect((await store.loadMore()).isOk()).toBe(true);
		expect(store.error()).toBeNull();
		store.dispose();
	});

	it('clears a failed hydrate read when a direct get succeeds', async () => {
		const reads = [syncErrorResponse('get failed')];
		configureSync({
			cache: { adapter: noopCache },
			transport: new ManualTransport(),
			fetch: async () => reads.shift() ?? syncResponse(note('a'))
		});
		const store = createStore<ProfileManager>({
			key: 'store-error-sources-profile',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/profile'
		});
		expect((await store.hydrate()).isErr()).toBe(true);
		expect(store.error()?.message).toBe('get failed');

		expect((await store.get()).isOk()).toBe(true);
		expect(store.error()).toBeNull();
		store.dispose();
	});

	it('keeps data and the error on the latest get query when an older get answers late', async () => {
		const late: Record<string, Deferred<Response>> = { en: new Deferred(), de: new Deferred() };
		const requested: string[] = [];
		configureSync({
			cache: { adapter: noopCache },
			transport: new ManualTransport(),
			fetch: async (input) => {
				const url = new URL(input instanceof Request ? input.url : String(input));
				const { locale } = JSON.parse(url.searchParams.get('query') ?? '{}') as { locale: string };
				requested.push(locale);
				return late[locale]?.promise ?? syncResponse(note(locale));
			}
		});
		const store = createStore<LocalizedProfileManager>({
			key: 'store-error-sources-localized',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/profile'
		});
		const english = store.get({ query: { locale: 'en' } });
		expect((await store.get({ query: { locale: 'fr' } })).isOk()).toBe(true);
		late.en!.resolve(syncResponse(note('en')));
		expect((await english).isOk()).toBe(true);
		expect(store.data()?.bucket).toBe('fr');

		const german = store.get({ query: { locale: 'de' } });
		expect((await store.get({ query: { locale: 'fr' } })).isOk()).toBe(true);
		late.de!.resolve(syncErrorResponse('de failed'));
		expect((await german).isErr()).toBe(true);
		expect([store.data()?.bucket, store.error()]).toEqual(['fr', null]);

		expect((await store.hydrate()).isOk()).toBe(true);
		expect(requested.at(-1)).toBe('fr');
		store.dispose();
	});

	it('reads the cache again after a read skipped for a pending write that then fails', async () => {
		const firstRead = new Deferred<undefined>();
		const write = new Deferred<Response>();
		let reads = 0;
		configureSync({
			cache: {
				adapter: {
					...noopCache,
					async get<TValue>() {
						reads += 1;
						if (reads === 1) {
							await firstRead.promise;
						}
						return {
							value: { baseData: note('cached'), baseItems: [], families: [] },
							expiry: 0
						} as TValue;
					}
				}
			},
			transport: new ManualTransport(),
			fetch: async () => write.promise
		});
		const store = createStore<EditableNoteManager>({
			key: 'store-error-sources-editable',
			params: { workspaceId: 'workspace-1' },
			getUrl: () => 'http://sync.test/note'
		});
		const rename = store.mutate({ query: { id: 'note-cached' }, input: { $set: { title: 'Renamed' } } });
		firstRead.resolve(undefined);
		expect((await store.restore()).isOk()).toBe(true);

		write.resolve(syncErrorResponse('write failed'));
		expect((await rename).isErr()).toBe(true);
		expect((await store.restore()).isOk()).toBe(true);
		expect([reads, store.data()?.title]).toEqual([2, 'cached']);
		store.dispose();
	});

	it('counts reads of the current list query through a list handle', async () => {
		const reads = [syncErrorResponse('a failed')];
		const store = createNotesStore(
			() => ({ bucket: 'a' }),
			(requested) => reads.shift() ?? syncResponse({ items: [note(requested)] })
		);
		expect((await store.refresh()).isErr()).toBe(true);
		expect((await store.list({ bucket: 'a' }).refresh()).isOk()).toBe(true);
		expect(store.error()).toBeNull();
		store.dispose();
	});

	it('announces only visible error changes as sources fail and recover', async () => {
		vi.useFakeTimers();
		const reads = [
			syncErrorResponse('read failed'),
			syncResponse({ items: [note('a')] }),
			syncErrorResponse('refresh failed')
		];
		const failingSets = [true];
		const store = createNotesStore(
			() => ({ bucket: 'a' }),
			() => reads.shift() ?? syncResponse({ items: [note('a')] }),
			{
				...noopCache,
				async set() {
					if (failingSets.shift()) {
						throw new Error('quota exceeded');
					}
				}
			}
		);
		const rename = () => store.mutate({ query: { id: 'note-a' }, input: { $set: { title: 'Renamed' } } });
		expect((await store.hydrate()).isErr()).toBe(true);
		let errorEvents = 0;
		const stop = store.on.error(() => {
			errorEvents += 1;
		});

		expect((await rename()).isOk()).toBe(true);
		await vi.advanceTimersByTimeAsync(250);
		expect([store.error()?.message, errorEvents]).toEqual(['quota exceeded', 1]);

		expect((await store.refresh()).isOk()).toBe(true);
		expect([store.error()?.message, errorEvents]).toEqual(['quota exceeded', 1]);

		expect((await store.refresh()).isErr()).toBe(true);
		expect([store.error()?.message, errorEvents]).toEqual(['refresh failed', 2]);

		expect((await store.refresh()).isOk()).toBe(true);
		expect([store.error()?.message, errorEvents]).toEqual(['quota exceeded', 3]);

		expect((await rename()).isOk()).toBe(true);
		await vi.advanceTimersByTimeAsync(250);
		expect([store.error(), errorEvents]).toEqual([null, 4]);
		stop();
		store.dispose();
	});

	it('keeps a newer cache save failure when the ignored constructor cache read finishes late', async () => {
		vi.useFakeTimers();
		const bootstrapRead = new Deferred<undefined>();
		const store = createNotesStore(
			() => ({ bucket: 'a' }),
			() => syncResponse({ items: [note('a')] }),
			{
				...noopCache,
				get: () => bootstrapRead.promise,
				async set() {
					throw new Error('quota exceeded');
				}
			}
		);
		expect((await store.refresh()).isOk()).toBe(true);
		await vi.advanceTimersByTimeAsync(250);
		expect(store.error()?.message).toBe('quota exceeded');

		bootstrapRead.resolve(undefined);
		await vi.advanceTimersByTimeAsync(0);
		expect(store.error()?.message).toBe('quota exceeded');
		store.dispose();
	});

	it('clears a failed cache restore when a later hydrate restores', async () => {
		let failingGets = 2;
		const store = createNotesStore(
			() => ({ bucket: 'a' }),
			() => syncResponse({ items: [note('a')] }),
			{
				...noopCache,
				async get() {
					if (failingGets-- > 0) {
						throw new Error('cache unavailable');
					}
					return undefined;
				}
			}
		);
		expect((await store.hydrate()).isErr()).toBe(true);
		expect(store.error()?.message).toBe('cache unavailable');

		expect((await store.hydrate()).isOk()).toBe(true);
		expect(store.error()).toBeNull();
		store.dispose();
	});
});
