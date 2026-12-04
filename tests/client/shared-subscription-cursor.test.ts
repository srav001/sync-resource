import { afterEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	configureSync,
	createStore,
	getSyncRuntime,
	resetSyncConfiguration,
	type ManagerTypeShape,
	type MethodType,
	type SyncEnvelope
} from '../../src/client/core.ts';
import {
	httpSharedSyncRelease,
	httpSharedSyncStream,
	registerSharedStreamManager,
	registerSharedStreamSubscription,
	resetSharedStreamForTests
} from '../../src/server/streamMultiplexer.ts';
import { isRecord } from '../../src/shared/guards.ts';
import type { SyncPosition } from '../../src/shared/protocol.ts';
import { encodeSseFrame } from '../../src/shared/sse.ts';
import { waitFor } from '../fixtures/async.ts';
import { noopCache } from '../fixtures/clientRuntime.ts';
import { outboxReading } from '../fixtures/sharedStream.ts';

interface Note {
	readonly id: string;
	readonly title: string;
}

interface SharedManager extends ManagerTypeShape {
	readonly key: 'shared-cursor';
	readonly params: { readonly workspaceId: string };
	readonly methods: {
		readonly list: MethodType<{ readonly limit: number }, never, { readonly items: readonly Note[] }>;
	};
}

afterEach(() => {
	resetSyncConfiguration();
	resetSharedStreamForTests();
	vi.useRealTimers();
	vi.restoreAllMocks();
});

function envelopeFor(scope: string, cursor: string): SyncEnvelope {
	return {
		managerKey: 'shared-cursor',
		scope,
		cursor,
		changes: [{ type: 'itemAdded', id: cursor, value: { id: cursor, title: cursor } }]
	};
}

function envelope(cursor: string): SyncEnvelope {
	return envelopeFor('notes:workspace-1', cursor);
}

function createNotesStore() {
	return createStore<SharedManager>({
		key: 'shared-cursor',
		params: { workspaceId: 'workspace-1' },
		getUrl: () => '/notes',
		query: () => ({ limit: 10 })
	});
}

// Serves one shared stream, the batch connect route (the first registration fails when asked, and every registration
// waits for releaseConnects when gated), and list reads. onStreamRequest runs synchronously as the stream is requested.
function configureHarness(failFirstConnect: boolean, gateConnects = false, onStreamRequest?: () => void) {
	let releaseConnects = () => {};
	const connectGate = gateConnects ? new Promise<void>((resolve) => (releaseConnects = resolve)) : undefined;
	const streams: ReadableStreamDefaultController<Uint8Array>[] = [];
	const connectUrls: string[] = [];
	const connectBatches: number[] = [];
	const reads: string[] = [];
	const serverItems: Note[] = [];
	configureSync({
		cache: { adapter: noopCache },
		fetch: async (input, init) => {
			const request = new Request(
				input instanceof Request ? input.url : new URL(String(input), 'http://sync.test'),
				init
			);
			const url = new URL(request.url);
			if (url.pathname === '/api/sync-resource/stream') {
				onStreamRequest?.();
				return new Response(
					new ReadableStream<Uint8Array>({ start: (controller) => streams.push(controller) }),
					{
						headers: { 'content-type': 'text/event-stream' }
					}
				);
			}
			if (url.pathname === '/api/sync-resource/connect') {
				await connectGate;
				const body: unknown = await request.json();
				const connects = isRecord(body) && Array.isArray(body.connects) ? body.connects.map(String) : [];
				connectBatches.push(connects.length);
				return Response.json({
					results: connects.map((connect) => {
						connectUrls.push(new URL(connect, 'http://sync.test').href);
						return connectUrls.length === 1 && failFirstConnect
							? { status: 500, body: null }
							: {
									status: 200,
									body: { isOk: true, isError: false, value: { scope: 'notes:workspace-1' } }
								};
					})
				});
			}
			reads.push(url.href);
			return Response.json({
				isOk: true,
				isError: false,
				value: { items: serverItems },
				envelope: { managerKey: 'shared-cursor', scope: 'notes:workspace-1', cursor: 'c1', changes: [] }
			});
		}
	});
	return { streams, connectUrls, connectBatches, reads, releaseConnects, serverItems };
}

function subscribeOptions(signal: AbortSignal, onEnvelope: (envelope: SyncEnvelope) => void) {
	return {
		connectUrl: '/notes/connect',
		managerKey: 'shared-cursor',
		scope: 'notes:workspace-1',
		signal,
		onEnvelope
	};
}

// Returns the abort listeners the signal currently holds: added ones join the set, removed ones leave it.
function trackAbortListeners(signal: AbortSignal): Set<unknown> {
	const listeners = new Set<unknown>();
	const addEventListener = signal.addEventListener.bind(signal);
	const removeEventListener = signal.removeEventListener.bind(signal);
	vi.spyOn(signal, 'addEventListener').mockImplementation((type, listener, options) => {
		listeners.add(listener);
		addEventListener(type, listener, options);
	});
	vi.spyOn(signal, 'removeEventListener').mockImplementation((type, listener, options) => {
		listeners.delete(listener);
		removeEventListener(type, listener, options);
	});
	return listeners;
}

describe('stores sharing one realtime registration', () => {
	it('re-registers with the live store cursor after the store that subscribed last is disposed', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		const harness = configureHarness(false);
		const storeA = createNotesStore();
		const storeB = createNotesStore();

		expect((await storeA.connect()).isOk()).toBe(true);
		expect((await storeB.connect()).isOk()).toBe(true);
		expect(harness.connectUrls).toHaveLength(1);

		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c1')));
		await vi.advanceTimersByTimeAsync(0);
		storeB.dispose();
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c2')));
		await vi.advanceTimersByTimeAsync(0);

		harness.streams[0]?.close();
		await vi.advanceTimersByTimeAsync(1_000);
		await waitFor(() => harness.connectUrls.length === 2);
		expect(new URL(harness.connectUrls[1] ?? '').searchParams.get('after')).toBe('c2');
		storeA.dispose();
	});

	it('registers and delivers once when the cursor changes between a failed and a successful connect', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		const harness = configureHarness(true);
		const store = createNotesStore();
		const itemEvents: string[][] = [];
		store.on.items((items) => itemEvents.push(items.map((item) => item.id)));

		expect((await store.connect()).isErr()).toBe(true);
		expect((await store.refresh()).isOk()).toBe(true);
		expect((await store.connect()).isOk()).toBe(true);
		expect(harness.connectUrls).toHaveLength(2);
		expect(new URL(harness.connectUrls[1] ?? '').searchParams.get('after')).toBe('c1');

		const eventsBeforeDelivery = itemEvents.length;
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c2')));
		await vi.advanceTimersByTimeAsync(0);
		expect(itemEvents.slice(eventsBeforeDelivery)).toEqual([['c2']]);

		const readsBeforeReconnect = harness.reads.length;
		harness.streams[0]?.close();
		await vi.advanceTimersByTimeAsync(1_000);
		await vi.advanceTimersByTimeAsync(0);
		expect(harness.connectUrls).toHaveLength(3);
		expect(new URL(harness.connectUrls[2] ?? '').searchParams.get('after')).toBe('c2');
		expect(harness.reads.length - readsBeforeReconnect).toBe(1);
		store.dispose();
	});

	it('has a store that joins after a delivery it missed read again, without a registration of its own', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		const storeA = createNotesStore();
		const storeB = createNotesStore();

		expect((await storeA.hydrate()).isOk()).toBe(true);
		expect((await storeA.connect()).isOk()).toBe(true);
		expect((await storeB.refresh()).isOk()).toBe(true);
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c2')));
		await vi.advanceTimersByTimeAsync(0);
		harness.serverItems.push({ id: 'c2', title: 'c2' });
		const readsBeforeJoin = harness.reads.length;
		expect((await storeB.connect()).isOk()).toBe(true);
		await vi.advanceTimersByTimeAsync(0);

		expect(harness.connectUrls).toHaveLength(1);
		expect(harness.reads.length - readsBeforeJoin).toBe(1);
		expect(storeB.items()).toEqual([{ id: 'c2', title: 'c2' }]);
		storeA.dispose();
		storeB.dispose();
	});

	it('has a subscriber at an older cursor read again after an envelope was delivered while the registration was pending', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false, true);
		const { transport } = getSyncRuntime();
		const signal = new AbortController();
		const first = transport.subscribe({ ...subscribeOptions(signal.signal, () => {}), getCursor: () => 'c1' });
		await vi.advanceTimersByTimeAsync(0);
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c2')));
		await vi.advanceTimersByTimeAsync(0);
		harness.releaseConnects();
		expect((await first).isOk()).toBe(true);

		const told: SyncEnvelope[] = [];
		const second = await transport.subscribe({
			...subscribeOptions(signal.signal, (delivered) => told.push(delivered)),
			getCursor: () => 'c1'
		});
		expect(second.isOk()).toBe(true);
		expect(harness.connectUrls).toHaveLength(1);
		expect(told.map((delivered) => delivered.reset?.reason)).toEqual(['retention_gap']);
		signal.abort();
	});

	it('retries the entry whose cursor getter throws, and still registers the other entries of the flush', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		const harness = configureHarness(false);
		const { transport } = getSyncRuntime();
		const signal = new AbortController();
		let calls = 0;
		const failing = transport.subscribe({
			...subscribeOptions(signal.signal, () => {}),
			scope: 'notes:failing',
			connectUrl: '/failing/connect',
			getCursor: () => {
				// The first call is subscribe() reading the cursor; the second builds the registration.
				calls += 1;
				if (calls === 2) {
					throw new Error('store is gone');
				}
				return 'c1';
			}
		});
		const healthy = transport.subscribe({
			...subscribeOptions(signal.signal, () => {}),
			connectUrl: '/healthy/connect',
			getCursor: () => 'c2'
		});
		expect((await healthy).isOk()).toBe(true);
		expect(harness.connectUrls.map(afterOf)).toEqual(['c2']);

		await vi.advanceTimersByTimeAsync(1_000);
		expect((await failing).isErr()).toBe(true);
		await vi.advanceTimersByTimeAsync(0);
		expect(harness.connectUrls.map(afterOf)).toEqual(['c2', 'c1']);
		signal.abort();
	});

	it('shares one registration between stores that hold the same cursor', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		const storeA = createNotesStore();
		const storeB = createNotesStore();

		expect((await storeA.hydrate()).isOk()).toBe(true);
		expect((await storeB.hydrate()).isOk()).toBe(true);
		// The registration of the first store waits for the read the second one has in flight.
		await vi.advanceTimersByTimeAsync(0);
		expect((await storeA.connect()).isOk()).toBe(true);
		expect((await storeB.connect()).isOk()).toBe(true);

		expect(harness.connectUrls).toHaveLength(1);
		expect(new URL(harness.connectUrls[0] ?? '').searchParams.get('after')).toBe('c1');
		storeA.dispose();
		storeB.dispose();
	});

	it('keeps a registration that replaced an earlier attempt of the same subscriber when that attempt leaves', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		const harness = configureHarness(true);
		const received: string[] = [];
		const onEnvelope = (delivered: SyncEnvelope) => received.push(delivered.cursor);
		const subscribe = (signal: AbortSignal) =>
			getSyncRuntime().transport.subscribe(subscribeOptions(signal, onEnvelope));
		const firstAttempt = new AbortController();
		const secondAttempt = new AbortController();

		expect((await subscribe(firstAttempt.signal)).isErr()).toBe(true);
		expect((await subscribe(secondAttempt.signal)).isOk()).toBe(true);
		firstAttempt.abort();

		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c1')));
		await vi.advanceTimersByTimeAsync(0);
		expect(received).toEqual(['c1']);
		secondAttempt.abort();
	});

	it('keeps a registration that replaced an attempt made with the same options when the first unsubscribes', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		const received: string[] = [];
		const signal = new AbortController();
		const options = subscribeOptions(signal.signal, (delivered) => received.push(delivered.cursor));
		const { transport } = getSyncRuntime();

		const first = await transport.subscribe(options);
		expect((await transport.subscribe(options)).isOk()).toBe(true);
		if (first.isErr()) {
			throw new Error('first subscribe failed');
		}
		first.value();

		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c1')));
		await vi.advanceTimersByTimeAsync(0);
		expect(received).toEqual(['c1']);
		signal.abort();
	});

	it('leaves no abort listener on the signal once a failed attempt is replaced and the replacement unsubscribes', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		configureHarness(true);
		const signal = new AbortController();
		const listeners = trackAbortListeners(signal.signal);
		const options = subscribeOptions(signal.signal, () => {});
		const { transport } = getSyncRuntime();

		expect((await transport.subscribe(options)).isErr()).toBe(true);
		const second = await transport.subscribe(options);
		if (second.isErr()) {
			throw new Error('second subscribe failed');
		}
		second.value();

		expect(listeners.size).toBe(0);
	});

	it('keeps the installed subscriber after an aborted replacement until its own signal aborts', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		const { transport } = getSyncRuntime();
		const received: string[] = [];
		const onEnvelope = (delivered: SyncEnvelope) => received.push(delivered.cursor);
		const installed = new AbortController();
		expect((await transport.subscribe(subscribeOptions(installed.signal, onEnvelope))).isOk()).toBe(true);

		const alreadyAborted = new AbortController();
		alreadyAborted.abort();
		expect((await transport.subscribe(subscribeOptions(alreadyAborted.signal, onEnvelope))).isErr()).toBe(true);
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c1')));
		await vi.advanceTimersByTimeAsync(0);
		expect(received).toEqual(['c1']);

		expect(harness.connectUrls).toHaveLength(1);
		installed.abort();
		await vi.advanceTimersByTimeAsync(0);
		// A later subscriber at the same cursor joins a registration that still holds the installed subscriber.
		// Once that subscriber has left, it opens a second registration.
		const later = new AbortController();
		const laterOptions = { ...subscribeOptions(later.signal, () => {}), getCursor: () => 'c1' };
		expect((await transport.subscribe(laterOptions)).isOk()).toBe(true);
		expect(harness.connectUrls).toHaveLength(2);
		later.abort();
	});

	it('settles each replaced waiting call as aborted with no listener left, and keeps the last replacement', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false, true);
		const { transport } = getSyncRuntime();
		const received: string[] = [];
		const onEnvelope = (delivered: SyncEnvelope) => received.push(delivered.cursor);
		const first = new AbortController();
		const second = new AbortController();
		const third = new AbortController();
		const firstListeners = trackAbortListeners(first.signal);
		const secondListeners = trackAbortListeners(second.signal);
		const thirdListeners = trackAbortListeners(third.signal);
		const settle = (signal: AbortSignal) =>
			transport
				.subscribe(subscribeOptions(signal, onEnvelope))
				.then((result) => (result.isErr() ? result.error.code : 'ok'));
		const firstSettled = settle(first.signal);
		await vi.advanceTimersByTimeAsync(0);
		const secondSettled = settle(second.signal);
		await vi.advanceTimersByTimeAsync(0);
		const replacing = transport.subscribe(subscribeOptions(third.signal, onEnvelope));
		await vi.advanceTimersByTimeAsync(0);

		first.abort();
		second.abort();
		await vi.advanceTimersByTimeAsync(0);
		expect(await firstSettled).toBe('aborted');
		expect(await secondSettled).toBe('aborted');
		expect(firstListeners.size).toBe(0);
		expect(secondListeners.size).toBe(0);

		harness.releaseConnects();
		expect((await replacing).isOk()).toBe(true);
		expect(harness.connectUrls).toHaveLength(1);
		expect(thirdListeners.size).toBe(1);
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c1')));
		await vi.advanceTimersByTimeAsync(0);
		expect(received).toEqual(['c1']);
		third.abort();
	});

	it('answers aborted and delivers nothing when the signal aborts while the stream is requested', async () => {
		vi.useFakeTimers();
		const signal = new AbortController();
		const harness = configureHarness(false, false, () => signal.abort());
		const listeners = trackAbortListeners(signal.signal);
		const received: string[] = [];
		const result = await getSyncRuntime().transport.subscribe(
			subscribeOptions(signal.signal, (delivered) => received.push(delivered.cursor))
		);

		expect(result.isErr() ? result.error.code : 'ok').toBe('aborted');
		// The stream the aborted subscriber requested is cancelled, so the server can no longer write into it.
		expect(() => harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c1')))).toThrow();
		await vi.advanceTimersByTimeAsync(0);
		expect(received).toEqual([]);
		expect(harness.connectUrls).toHaveLength(0);
		expect(listeners.size).toBe(0);
	});

	it('answers aborted and installs nothing when getCursor aborts the signal during selection', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		const signal = new AbortController();
		const result = await getSyncRuntime().transport.subscribe({
			...subscribeOptions(signal.signal, () => {}),
			getCursor: () => {
				signal.abort();
				return 'c1';
			}
		});

		expect(result.isErr() ? result.error.code : 'ok').toBe('aborted');
		expect(harness.streams).toHaveLength(0);
		expect(harness.connectUrls).toHaveLength(0);
	});

	it('leaves no abort listener on a live caller signal when the runtime is disposed', async () => {
		vi.useFakeTimers();
		configureHarness(false);
		const signal = new AbortController();
		const listeners = trackAbortListeners(signal.signal);
		expect((await getSyncRuntime().transport.subscribe(subscribeOptions(signal.signal, () => {}))).isOk()).toBe(
			true
		);
		expect(listeners.size).toBe(1);

		resetSyncConfiguration();
		expect(listeners.size).toBe(0);
	});
});

describe('envelopes received before the server confirms the scope', () => {
	// Sends one envelope of the subscriber's scope, then 256 of another scope: 257 envelopes, more than the buffer holds.
	function sendOverflowingBurst(harness: ReturnType<typeof configureHarness>, ownCursor: string): void {
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope(ownCursor)));
		for (let index = 1; index <= 256; index += 1) {
			harness.streams[0]?.enqueue(encodeSseFrame('sync', envelopeFor('notes:workspace-2', `o${index}`)));
		}
	}

	it('reads again after confirmation when more envelopes arrive than the buffer holds', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false, true);
		const store = createNotesStore();
		const itemEvents: string[][] = [];
		store.on.items((items) => itemEvents.push(items.map((item) => item.id)));
		expect((await store.hydrate()).isOk()).toBe(true);
		await vi.advanceTimersByTimeAsync(0);
		harness.serverItems.push({ id: 'c2', title: 'Server note' });
		const readsBeforeConfirm = harness.reads.length;

		sendOverflowingBurst(harness, 'c2');
		await vi.advanceTimersByTimeAsync(0);
		harness.releaseConnects();
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);

		expect(harness.reads.length - readsBeforeConfirm).toBe(1);
		expect(itemEvents.at(-1)).toEqual(['c2']);
		store.dispose();
	});

	it('delivers every envelope of the scope in order without reconnecting when the buffer holds them all', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false, true);
		const { transport } = getSyncRuntime();
		const signal = new AbortController();
		const received: string[] = [];
		let reconnects = 0;
		const subscription = transport.subscribe({
			...subscribeOptions(signal.signal, (delivered) => received.push(delivered.cursor)),
			onReconnect: () => {
				reconnects += 1;
			}
		});
		await vi.advanceTimersByTimeAsync(0);
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c2')));
		for (let index = 1; index <= 254; index += 1) {
			harness.streams[0]?.enqueue(encodeSseFrame('sync', envelopeFor('notes:workspace-2', `o${index}`)));
		}
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c3')));
		await vi.advanceTimersByTimeAsync(0);
		harness.releaseConnects();

		expect((await subscription).isOk()).toBe(true);
		expect(received).toEqual(['c2', 'c3']);
		expect(reconnects).toBe(0);
		signal.abort();
	});
});

const afterOf = (url: string | undefined) => new URL(url ?? '', 'http://sync.test').searchParams.get('after');

describe('registering from the lowest position the subscribers of one scope hold', () => {
	// A subscriber that holds `held` of the scope's log: its cursor names the envelope at that position.
	function holding(held: number | undefined, epoch = 'e') {
		return {
			getCursor: () => (held === undefined ? undefined : `c${held}`),
			getPosition: (): SyncPosition | undefined => (held === undefined ? undefined : [epoch, held])
		};
	}

	function join(extras: object, onEnvelope: (envelope: SyncEnvelope) => void = () => {}) {
		return getSyncRuntime().transport.subscribe({
			...subscribeOptions(new AbortController().signal, onEnvelope),
			...extras
		});
	}

	it('registers once after the cursor of the lowest position when subscribers hold positions 5, 3 and none', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false, true);
		const joined = [join(holding(5)), join(holding(3)), join({ getCursor: () => undefined })];
		await vi.advanceTimersByTimeAsync(0);
		harness.releaseConnects();
		expect((await Promise.all(joined)).every((result) => result.isOk())).toBe(true);

		expect(harness.connectUrls.map(afterOf)).toEqual(['c3']);
	});

	it('registers once, from the lowest position of the first positioned subscriber epoch; other epochs are told to read again', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false, true);
		const resets: string[] = [];
		const joined = [
			join(holding(5, 'new')),
			join({ ...holding(4, 'old'), getCursor: () => 'old4' }, () => resets.push('old')),
			join(holding(2, 'new'), () => resets.push('new'))
		];
		await vi.advanceTimersByTimeAsync(0);
		harness.releaseConnects();
		expect((await Promise.all(joined)).every((result) => result.isOk())).toBe(true);

		expect(harness.connectBatches).toEqual([1]);
		expect(harness.connectUrls.map(afterOf)).toEqual(['c2']);
		expect(resets).toEqual(['old']);
	});

	it('registers once, and subscribers that hold cursors of their own without a position are told to read again', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false, true);
		const resets: string[] = [];
		const raw = (cursor: string, name: string) =>
			join({ getCursor: () => cursor }, (delivered) => {
				if (delivered.reset?.reason === 'retention_gap') {
					resets.push(name);
				}
			});
		const joined = [join(holding(3)), raw('raw-a', 'a'), raw('raw-b', 'b'), raw('raw-a', 'a2')];
		await vi.advanceTimersByTimeAsync(0);
		harness.releaseConnects();
		expect((await Promise.all(joined)).every((result) => result.isOk())).toBe(true);

		expect(harness.connectBatches).toEqual([1]);
		expect(harness.connectUrls.map(afterOf)).toEqual(['c3']);
		expect(resets.sort()).toEqual(['a', 'a2', 'b']);
	});

	it('registers once from the cursor of the first subscriber when subscribers without positions hold different cursors', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false, true);
		const resets: string[] = [];
		const raw = (cursor: string) => join({ getCursor: () => cursor }, () => resets.push(cursor));
		const joined = [raw('raw-a'), raw('raw-b')];
		await vi.advanceTimersByTimeAsync(0);
		harness.releaseConnects();
		expect((await Promise.all(joined)).every((result) => result.isOk())).toBe(true);

		expect(harness.connectBatches).toEqual([1]);
		expect(harness.connectUrls.map(afterOf)).toEqual(['raw-a']);
		expect(resets).toEqual(['raw-b']);
	});

	it('registers without a cursor when no subscriber holds one', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		expect((await join({})).isOk()).toBe(true);

		expect(harness.connectUrls.map(afterOf)).toEqual([null]);
	});

	it('sends no request for a join that holds the cursor the entry registered with', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		expect((await join(holding(3))).isOk()).toBe(true);
		expect((await join(holding(3))).isOk()).toBe(true);

		expect(harness.connectUrls).toHaveLength(1);
	});

	it('sends no request for a join that holds the highest position the entry delivered', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		expect((await join(holding(3))).isOk()).toBe(true);
		harness.streams[0]?.enqueue(encodeSseFrame('sync', { ...envelope('c4'), pos: ['e', 4] }));
		await vi.advanceTimersByTimeAsync(0);
		expect((await join(holding(4))).isOk()).toBe(true);

		expect(harness.connectUrls).toHaveLength(1);
	});

	it('sends no request for a join without a position that holds the cursor of the last unpositioned envelope', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		expect((await join({ getCursor: () => 'c3' })).isOk()).toBe(true);
		harness.streams[0]?.enqueue(encodeSseFrame('sync', envelope('c4')));
		await vi.advanceTimersByTimeAsync(0);
		expect((await join({ getCursor: () => 'c4' })).isOk()).toBe(true);

		expect(harness.connectUrls).toHaveLength(1);
	});

	it('registers a join that holds another cursor once, from the cursors the subscribers hold when the request is built', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		let held = 3;
		const first = join({ getCursor: () => `c${held}`, getPosition: (): SyncPosition => ['e', held] });
		expect((await first).isOk()).toBe(true);
		await vi.advanceTimersByTimeAsync(0);

		// Two joins in one turn, and the first store moves on before the request is built.
		const lower = join(holding(2));
		const lowest = join(holding(1));
		held = 6;
		expect((await Promise.all([lower, lowest])).every((result) => result.isOk())).toBe(true);

		expect(harness.connectUrls.map(afterOf)).toEqual(['c3', 'c1']);
	});

	it('requests a replay from the lowest position, and twice in one turn sends one request', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		const { transport } = getSyncRuntime();
		const request = { connectUrl: '/notes/connect', managerKey: 'shared-cursor', scope: 'notes:workspace-1' };
		expect((await join(holding(4))).isOk()).toBe(true);
		expect((await join(holding(2))).isOk()).toBe(true);
		expect(harness.connectUrls.map(afterOf)).toEqual(['c4', 'c2']);

		transport.requestReplay?.(request);
		transport.requestReplay?.(request);
		await vi.advanceTimersByTimeAsync(0);

		expect(harness.connectUrls.map(afterOf)).toEqual(['c4', 'c2', 'c2']);
	});
});

// The real shared stream behind the runtime's transport: each /connect registers a holder on the server, each /release
// removes it. A scope whose last holder was released is reported idle.
function configureServer(createId?: (prefix: string) => string) {
	const idleScopes: string[] = [];
	const connects: string[] = [];
	const releases: string[][] = [];
	registerSharedStreamManager({
		key: 'shared-cursor',
		idleTtlMs: 0,
		onScopeIdle: (scope) => idleScopes.push(scope)
	});
	const register = (request: Request) => {
		const url = new URL(request.url);
		connects.push(url.pathname);
		const scope = url.pathname.split('/')[1] ?? '';
		registerSharedStreamSubscription({
			request,
			managerKey: 'shared-cursor',
			scope,
			afterCursor: url.searchParams.get('after') ?? undefined,
			replayLimit: 10,
			persistence: outboxReading(),
			nextCursor: () => 'reset'
		});
		return { isOk: true, isError: false, value: { scope } };
	};
	configureSync({
		cache: { adapter: noopCache },
		createId,
		fetch: async (input, init) => {
			const request = new Request(
				input instanceof Request ? input : new URL(String(input), 'http://sync.test'),
				init
			);
			const { pathname } = new URL(request.url);
			if (pathname === '/api/sync-resource/stream') {
				return httpSharedSyncStream(request);
			}
			if (pathname === '/api/sync-resource/release') {
				const body: unknown = await request.clone().json();
				releases.push(isRecord(body) && Array.isArray(body.releases) ? body.releases.map(String) : []);
				return httpSharedSyncRelease(request);
			}
			if (pathname === '/api/sync-resource/connect') {
				const body: unknown = await request.json();
				const paths = isRecord(body) && Array.isArray(body.connects) ? body.connects.map(String) : [];
				return Response.json({
					results: paths.map((path) => ({
						status: 200,
						body: register(new Request(new URL(path, 'http://sync.test'), { headers: request.headers }))
					}))
				});
			}
			return Response.json(register(request));
		}
	});
	return { idleScopes, connects, releases };
}

const subscribeScope = (scope: string, signal: AbortSignal, getCursor: () => string) =>
	getSyncRuntime().transport.subscribe({
		...subscribeOptions(signal, () => {}),
		scope,
		connectUrl: `/${scope}/connect`,
		getCursor
	});

describe('holder ids minted by a custom createId', () => {
	it('routes and releases two scopes independently when the ids are x and x.1', async () => {
		vi.useFakeTimers();
		const ids = ['x', 'x.1'];
		const server = configureServer((prefix) =>
			prefix === 'subscription' ? (ids.shift() ?? 'unused') : `${prefix}-id`
		);
		const first = new AbortController();
		const second = new AbortController();
		const results = await Promise.all([
			subscribeScope('scope-1', first.signal, () => 'raw-a'),
			subscribeScope('scope-2', second.signal, () => 'raw-c'),
			subscribeScope('scope-1', first.signal, () => 'raw-b')
		]);
		expect(results.every((result) => result.isOk())).toBe(true);

		first.abort();
		await vi.advanceTimersByTimeAsync(0);
		expect(server.idleScopes).toEqual(['scope-1']);
		second.abort();
		await vi.advanceTimersByTimeAsync(0);
		expect(server.idleScopes).toEqual(['scope-1', 'scope-2']);
	});
});

describe('a flush whose cursor getters end another entry', () => {
	it('sends no registration for the entry that ended and leaves no holder of it on the server', async () => {
		vi.useFakeTimers();
		const server = configureServer();
		const ended = new AbortController();
		let reads = 0;
		const first = subscribeScope('scope-a', ended.signal, () => 'ca');
		const second = subscribeScope('scope-b', new AbortController().signal, () => {
			// The first read is subscribe() choosing the cursor; the second builds the registration, in the same flush
			// as scope-a's, after scope-a's own cursor was read.
			reads += 1;
			if (reads === 2) {
				ended.abort();
			}
			return 'cb';
		});
		expect((await second).isOk()).toBe(true);
		expect((await first).isErr()).toBe(true);
		await vi.advanceTimersByTimeAsync(1_000);

		expect(server.connects).toEqual(['/scope-b/connect']);
		expect(server.releases).toEqual([]);
	});
});

describe('a flush whose planning runs caller code', () => {
	it('sends one more request from the lowered checkpoint when a later getter demands a replay after the plan was captured', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		const { transport } = getSyncRuntime();
		const signal = new AbortController().signal;
		let heldByA = 11;
		let readsOfB = 0;
		const a = transport.subscribe({
			...subscribeOptions(signal, () => {}),
			connectUrl: '/a/connect',
			getCursor: () => `c${heldByA}`,
			getPosition: (): SyncPosition => ['e', heldByA]
		});
		const b = transport.subscribe({
			...subscribeOptions(signal, () => {}),
			connectUrl: '/b/connect',
			getCursor: () => {
				// The first read is subscribe() choosing the cursor; the second plans the registration after A's was captured.
				readsOfB += 1;
				if (readsOfB === 2) {
					heldByA = 9;
					transport.requestReplay?.({
						connectUrl: '/a/connect',
						managerKey: 'shared-cursor',
						scope: 'notes:workspace-1'
					});
				}
				return 'cb';
			}
		});
		expect((await Promise.all([a, b])).every((result) => result.isOk())).toBe(true);
		await vi.advanceTimersByTimeAsync(0);

		const requestsOf = (path: string) =>
			harness.connectUrls.filter((url) => new URL(url).pathname === path).map(afterOf);
		expect({ a: requestsOf('/a/connect'), b: requestsOf('/b/connect') }).toEqual({ a: ['c11', 'c9'], b: ['cb'] });
	});

	it('never iterates a position the caller supplied once its plan is captured, and leaves no holder behind', async () => {
		vi.useFakeTimers();
		const server = configureServer();
		const abort = new AbortController();
		let iterations = 0;
		const position = {
			0: 'e',
			1: 5,
			length: 2,
			*[Symbol.iterator]() {
				iterations += 1;
				abort.abort();
				yield 'e';
				yield 5;
			}
		} as unknown as SyncPosition;
		const subscription = getSyncRuntime().transport.subscribe({
			...subscribeOptions(abort.signal, () => {}),
			scope: 'scope-a',
			connectUrl: '/scope-a/connect',
			getCursor: () => 'ca',
			getPosition: () => position
		});
		expect((await subscription).isOk()).toBe(true);
		expect({ iterations, connects: server.connects }).toEqual({ iterations: 0, connects: ['/scope-a/connect'] });

		abort.abort();
		await vi.advanceTimersByTimeAsync(0);
		expect(server.idleScopes).toEqual(['scope-a']);
	});
});

describe('a cursor the server refused inside a live epoch', () => {
	it('stops being the registration cursor, and its subscriber is told to read again', async () => {
		vi.useFakeTimers();
		const harness = configureHarness(false);
		const { transport } = getSyncRuntime();
		const signal = new AbortController().signal;
		const stuck: SyncEnvelope[] = [];
		const raw = transport.subscribe({
			...subscribeOptions(signal, (delivered) => stuck.push(delivered)),
			getCursor: () => 'gone',
			getPosition: (): SyncPosition => ['e', 2]
		});
		const current = transport.subscribe({
			...subscribeOptions(signal, () => {}),
			getCursor: () => 'c7',
			getPosition: (): SyncPosition => ['e', 7]
		});
		expect((await Promise.all([raw, current])).every((result) => result.isOk())).toBe(true);
		// The server could not continue from 'gone' in this epoch; the raw subscriber ignores the reset and keeps it.
		const manifest = { scope: 'notes:workspace-1', reason: 'retention_gap' as const, previousCursor: 'gone' };
		harness.streams[0]?.enqueue(
			encodeSseFrame('sync', {
				managerKey: 'shared-cursor',
				scope: 'notes:workspace-1',
				cursor: 'c9',
				changes: [{ type: 'reset', manifest }],
				reset: manifest
			})
		);
		await vi.advanceTimersByTimeAsync(0);
		transport.requestReplay?.({
			connectUrl: '/notes/connect',
			managerKey: 'shared-cursor',
			scope: 'notes:workspace-1'
		});
		await vi.advanceTimersByTimeAsync(0);

		expect(harness.connectUrls.map(afterOf)).toEqual(['gone', 'c7']);
		expect(stuck.map((delivered) => delivered.reset?.reason)).toEqual(['retention_gap', 'retention_gap']);
	});
});
