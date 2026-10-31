import { afterEach, describe, expect, it } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	resetSyncConfiguration,
	type ManagerTypeShape,
	type MethodType
} from '../../src/client/core.ts';
import { waitFor } from '../fixtures/async.ts';
import { ManualTransport, noopCache } from '../fixtures/clientRuntime.ts';
import { syncErrorResponse, syncResponse } from '../fixtures/responses.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

interface Agent {
	readonly id: string;
	readonly character: { readonly name: string; readonly tone: string };
	readonly flags: { readonly pinned: boolean };
	readonly settings: { readonly voice: { readonly pitch: number; readonly speed: number } };
}

interface AgentsManager extends ManagerTypeShape {
	readonly key: 'optimistic-nested';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<never, never, { readonly items: readonly Agent[] }>;
		readonly mutate: MethodType<
			{ readonly id: string },
			{
				readonly $set?: {
					readonly 'character.name'?: string;
					readonly 'character.tone'?: string;
					readonly 'settings.voice.pitch'?: number;
				};
				readonly $unset?: readonly 'flags.pinned'[];
			},
			Agent
		>;
	};
}

const base: Agent = {
	id: 'agent-1',
	character: { name: 'Base', tone: 'calm' },
	flags: { pinned: true },
	settings: { voice: { pitch: 1, speed: 1 } }
};

afterEach(() => {
	resetSyncConfiguration();
});

function createAgentsStore() {
	const writes: Deferred<Response>[] = [];
	configureSync({
		cache: { adapter: noopCache },
		transport: new ManualTransport(),
		fetch: async (_input, init) => {
			if (init?.method !== 'POST') {
				return syncResponse({ items: [base] });
			}
			const response = new Deferred<Response>();
			writes.push(response);
			return response.promise;
		}
	});
	const store = createStore<AgentsManager>({
		key: 'optimistic-nested',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => 'http://sync.test/agents',
		query: () => undefined
	});
	return { store, writes };
}

describe('optimistic nested paths', () => {
	it('restores a nested value when a dotted $set fails', async () => {
		const { store, writes } = createAgentsStore();
		await store.hydrate();

		const write = store.mutate({ query: { id: 'agent-1' }, input: { $set: { 'character.name': 'Renamed' } } });
		await waitFor(() => writes.length === 1);
		expect(store.items()).toEqual([{ ...base, character: { name: 'Renamed', tone: 'calm' } }]);

		writes[0]?.resolve(syncErrorResponse('rename failed'));
		expect((await write).isErr()).toBe(true);
		expect(store.items()).toEqual([base]);
		store.dispose();
	});

	it('restores a nested value when a dotted $unset fails', async () => {
		const { store, writes } = createAgentsStore();
		await store.hydrate();

		const write = store.mutate({ query: { id: 'agent-1' }, input: { $unset: ['flags.pinned'] } });
		await waitFor(() => writes.length === 1);
		expect(store.items()).toEqual([{ ...base, flags: {} }]);

		writes[0]?.resolve(syncErrorResponse('unset failed'));
		expect((await write).isErr()).toBe(true);
		expect(store.items()).toEqual([base]);
		store.dispose();
	});
	it('restores a three-level value and keeps the untouched branch shared', async () => {
		const { store, writes } = createAgentsStore();
		await store.hydrate();
		const before = store.items()[0];

		const write = store.mutate({ query: { id: 'agent-1' }, input: { $set: { 'settings.voice.pitch': 2 } } });
		await waitFor(() => writes.length === 1);
		expect(store.items()[0]?.settings.voice).toEqual({ pitch: 2, speed: 1 });
		expect(store.items()[0]?.character).toBe(before?.character);

		writes[0]?.resolve(syncErrorResponse('pitch failed'));
		expect((await write).isErr()).toBe(true);
		expect(store.items()).toEqual([base]);
		expect(before?.settings.voice.pitch).toBe(1);
		store.dispose();
	});

	it('keeps a pending sibling write when another dotted write on the same record fails', async () => {
		const { store, writes } = createAgentsStore();
		await store.hydrate();

		const rename = store.mutate({ query: { id: 'agent-1' }, input: { $set: { 'character.name': 'Renamed' } } });
		const retone = store.mutate({ query: { id: 'agent-1' }, input: { $set: { 'character.tone': 'warm' } } });
		await waitFor(() => writes.length === 1);
		expect(store.items()[0]?.character).toEqual({ name: 'Renamed', tone: 'warm' });

		writes[0]?.resolve(syncErrorResponse('rename failed'));
		expect((await rename).isErr()).toBe(true);
		expect(store.items()[0]?.character).toEqual({ name: 'Base', tone: 'warm' });
		await waitFor(() => writes.length === 2);

		writes[1]?.resolve(syncErrorResponse('tone failed'));
		expect((await retone).isErr()).toBe(true);
		expect(store.items()).toEqual([base]);
		store.dispose();
	});
});
