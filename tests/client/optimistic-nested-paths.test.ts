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
}

interface AgentsManager extends ManagerTypeShape {
	readonly key: 'optimistic-nested';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<never, never, { readonly items: readonly Agent[] }>;
		readonly mutate: MethodType<
			{ readonly id: string },
			{ readonly $set?: { readonly 'character.name': string }; readonly $unset?: readonly 'flags.pinned'[] },
			Agent
		>;
	};
}

const base: Agent = { id: 'agent-1', character: { name: 'Base', tone: 'calm' }, flags: { pinned: true } };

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
});
