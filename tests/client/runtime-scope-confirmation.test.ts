import { afterEach, describe, expect, it, vi } from 'vite-plus/test';

import { createRuntime } from '../../src/client/core.ts';
import type { SyncEnvelope, SyncPosition } from '../../src/shared/protocol.ts';
import { encodeSseFrame } from '../../src/shared/sse.ts';
import { waitFor } from '../fixtures/async.ts';
import { noopCache } from '../fixtures/clientRuntime.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

afterEach(() => {
	vi.useRealTimers();
	vi.restoreAllMocks();
	vi.unstubAllGlobals();
});

// A listener error is rethrown from a microtask, where it would end the test run: this collects it instead.
function captureAsyncErrors(): unknown[] {
	const errors: unknown[] = [];
	const queue = globalThis.queueMicrotask.bind(globalThis);
	vi.stubGlobal('queueMicrotask', (callback: () => void) =>
		queue(() => {
			try {
				callback();
			} catch (error) {
				errors.push(error);
			}
		})
	);
	return errors;
}

function envelope(scope: string, cursor = 'cursor-1'): SyncEnvelope {
	return { managerKey: 'notes', scope, cursor, changes: [] };
}

const confirmedBody = (scope: string) => ({ isOk: true, isError: false, value: { scope } });

function confirmed(scope: string): Response {
	return Response.json(confirmedBody(scope));
}

function setup() {
	vi.useFakeTimers();
	vi.spyOn(Math, 'random').mockReturnValue(0.5);
	const connects: Deferred<Response>[] = [];
	const requests: string[] = [];
	const streams: ReadableStreamDefaultController<Uint8Array>[] = [];
	const fetchImpl: typeof fetch = async (input) => {
		const url = input instanceof Request ? input.url : String(input);
		if (url.endsWith('/stream')) {
			return new Response(new ReadableStream<Uint8Array>({ start: (controller) => streams.push(controller) }), {
				headers: { 'content-type': 'text/event-stream' }
			});
		}
		requests.push(url);
		const response = new Deferred<Response>();
		connects.push(response);
		return response.promise;
	};
	const runtime = createRuntime({ cache: noopCache, batchConnect: false, fetch: fetchImpl });
	function subscribe(
		scope: string,
		received: SyncEnvelope[],
		signal = new AbortController().signal,
		onReconnect?: () => void,
		extras: Partial<Parameters<typeof runtime.transport.subscribe>[0]> = {}
	) {
		return runtime.transport.subscribe({
			connectUrl: `/notes/${scope}/connect`,
			managerKey: 'notes',
			scope,
			signal,
			onEnvelope: (value) => received.push(value),
			onReconnect,
			...extras
		});
	}
	async function sendHead(managerKey: string, scope: unknown, pos: unknown) {
		streams.at(-1)?.enqueue(encodeSseFrame('head', { managerKey, scope, pos }));
		await vi.advanceTimersByTimeAsync(0);
	}
	async function send(...values: SyncEnvelope[]) {
		for (const value of values) {
			streams.at(-1)?.enqueue(encodeSseFrame('sync', value));
		}
		await vi.advanceTimersByTimeAsync(0);
	}
	return { runtime, connects, requests, streams, subscribe, send, sendHead };
}

describe('server-confirmed subscription scopes', () => {
	it('buffers separately for two unconfirmed scopes of the same manager', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const first: SyncEnvelope[] = [];
			const second: SyncEnvelope[] = [];
			const a = subscribe('client-a', first);
			const b = subscribe('client-b', second);
			await waitFor(() => connects.length === 2);
			const value = envelope('server-x');
			await send(value);
			expect([first, second]).toEqual([[], []]);
			connects[0]?.resolve(confirmed('server-x'));
			connects[1]?.resolve(confirmed('server-y'));
			expect((await a).isOk()).toBe(true);
			expect((await b).isOk()).toBe(true);
			expect(first).toEqual([value]);
			expect(second).toEqual([]);
		} finally {
			runtime.dispose();
		}
	});

	it('never adopts an unrelated envelope scope while connect is pending', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const received: SyncEnvelope[] = [];
			const subscription = subscribe('client-a', received);
			await waitFor(() => connects.length === 1);
			await send(envelope('other-organization'));
			expect(received).toEqual([]);
			connects[0]?.resolve(confirmed('own-organization'));
			expect((await subscription).isOk()).toBe(true);
			await send(envelope('other-organization', 'cursor-2'));
			expect(received).toEqual([]);
		} finally {
			runtime.dispose();
		}
	});

	it('delivers its own buffered envelopes exactly once in order only after confirmation', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const received: SyncEnvelope[] = [];
			const subscription = subscribe('server-x', received);
			await waitFor(() => connects.length === 1);
			const first = envelope('server-x');
			const second = envelope('server-x', 'cursor-2');
			const values = [first, second];
			await send(first, envelope('other'), second);
			expect(received).toEqual([]);
			connects[0]?.resolve(confirmed('server-x'));
			expect((await subscription).isOk()).toBe(true);
			expect(received).toEqual(values);
			await send(envelope('server-x', 'cursor-3'));
			expect(received).toEqual([...values, envelope('server-x', 'cursor-3')]);
		} finally {
			runtime.dispose();
		}
	});

	it('buffers for an unconfirmed entry even when another confirmed entry receives the envelope', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const first: SyncEnvelope[] = [];
			const second: SyncEnvelope[] = [];
			const a = subscribe('client-a', first);
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			await a;
			const b = subscribe('client-b', second);
			await waitFor(() => connects.length === 2);
			const value = envelope('server-x');
			await send(value);
			expect(first).toEqual([value]);
			expect(second).toEqual([]);
			connects[1]?.resolve(confirmed('server-x'));
			await b;
			expect(second).toEqual([value]);
		} finally {
			runtime.dispose();
		}
	});

	it('discards envelopes from a failed registration before retrying', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const received: SyncEnvelope[] = [];
			const subscription = subscribe('client-a', received);
			await waitFor(() => connects.length === 1);
			await send(envelope('server-x', 'failed-attempt'));
			connects[0]?.resolve(new Response('unavailable', { status: 503 }));
			expect((await subscription).isErr()).toBe(true);
			await vi.advanceTimersByTimeAsync(1000);
			expect(connects).toHaveLength(2);
			const value = envelope('server-x', 'retry-attempt');
			await send(value);
			connects[1]?.resolve(confirmed('server-x'));
			await vi.advanceTimersByTimeAsync(0);
			expect(received).toEqual([value]);
		} finally {
			runtime.dispose();
		}
	});

	it('discards buffered envelopes and ignores a late response when reconnect restarts registration', async () => {
		const { runtime, connects, streams, subscribe, send } = setup();
		try {
			const received: SyncEnvelope[] = [];
			const subscription = subscribe('client-a', received);
			await waitFor(() => connects.length === 1);
			await send(envelope('server-x', 'old-attempt'));
			streams[0]?.close();
			await vi.advanceTimersByTimeAsync(1000);
			expect(connects).toHaveLength(2);
			connects[0]?.resolve(confirmed('wrong-scope'));
			const value = envelope('server-x', 'new-attempt');
			await send(value);
			connects[1]?.resolve(confirmed('server-x'));
			expect((await subscription).isOk()).toBe(true);
			expect(received).toEqual([value]);
		} finally {
			runtime.dispose();
		}
	});

	it('discards buffers when the last subscriber aborts', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const received: SyncEnvelope[] = [];
			const abort = new AbortController();
			const first = subscribe('client-a', received, abort.signal);
			await waitFor(() => connects.length === 1);
			await send(envelope('server-x', 'aborted-attempt'));
			abort.abort();
			expect((await first).isErr()).toBe(true);
			const second = subscribe('client-a', received);
			await waitFor(() => connects.length === 2);
			connects[0]?.resolve(confirmed('server-x'));
			connects[1]?.resolve(confirmed('server-x'));
			expect((await second).isOk()).toBe(true);
			expect(received).toEqual([]);
		} finally {
			runtime.dispose();
		}
	});

	it('rejects a successful response without an authoritative scope', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const received: SyncEnvelope[] = [];
			const subscription = subscribe('client-a', received);
			await waitFor(() => connects.length === 1);
			await send(envelope('client-a'));
			connects[0]?.resolve(Response.json({ isOk: true, isError: false, value: {} }));
			expect((await subscription).isErr()).toBe(true);
			expect(received).toEqual([]);
		} finally {
			runtime.dispose();
		}
	});

	it('delivers one reset to every subscriber instead of the envelopes that overflowed the buffer', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const raw: SyncEnvelope[] = [];
			const storeLike: SyncEnvelope[] = [];
			let reconnects = 0;
			const onReconnect = () => {
				reconnects += 1;
			};
			const first = subscribe('client-a', raw, undefined, onReconnect, { getCursor: () => 'cursor-start' });
			const second = subscribe('client-a', storeLike, undefined, onReconnect, {
				getCursor: () => 'cursor-start'
			});
			await waitFor(() => connects.length === 1);
			const values = Array.from({ length: 257 }, (_, i) => envelope('server-x', `cursor-${i}`));
			await send(...values);
			connects[0]?.resolve(confirmed('server-x'));
			expect((await first).isOk() && (await second).isOk()).toBe(true);

			const reset: SyncEnvelope = {
				managerKey: 'notes',
				scope: 'server-x',
				cursor: 'cursor-start',
				changes: [{ type: 'reset', manifest: { scope: 'server-x', reason: 'retention_gap' } }],
				reset: { scope: 'server-x', reason: 'retention_gap' }
			};
			expect(raw).toEqual([reset]);
			expect(storeLike).toEqual([reset]);
			expect(reconnects).toBe(0);

			await send(envelope('server-x', 'cursor-after'));
			expect(raw).toEqual([reset, envelope('server-x', 'cursor-after')]);
		} finally {
			runtime.dispose();
		}
	});

	it('delivers the reset with an empty cursor when the registration carried none', async () => {
		const { runtime, connects, subscribe, send } = setup();
		try {
			const received: SyncEnvelope[] = [];
			const subscription = subscribe('client-a', received);
			await waitFor(() => connects.length === 1);
			await send(...Array.from({ length: 257 }, (_, i) => envelope('server-x', `cursor-${i}`)));
			connects[0]?.resolve(confirmed('server-x'));
			expect((await subscription).isOk()).toBe(true);

			expect(received.map((value) => [value.cursor, value.reset?.reason])).toEqual([['', 'retention_gap']]);
		} finally {
			runtime.dispose();
		}
	});
});

const afters = (urls: readonly string[]) =>
	urls.map((url) => new URL(url, 'http://sync.test').searchParams.get('after'));

describe('registration demand that arrives while a registration is in flight', () => {
	const held = (seq: number) => ({
		getCursor: () => `cursor-${seq}`,
		getPosition: (): SyncPosition => ['e', seq]
	});

	it('sends one more registration built after a join that holds a lower position', async () => {
		vi.useFakeTimers();
		const requests: string[] = [];
		const connects: Deferred<Response>[] = [];
		const fetchImpl: typeof fetch = async (input) => {
			const url = input instanceof Request ? input.url : String(input);
			if (url.endsWith('/stream')) {
				return new Response(new ReadableStream<Uint8Array>({ start() {} }), {
					headers: { 'content-type': 'text/event-stream' }
				});
			}
			requests.push(url);
			const response = new Deferred<Response>();
			connects.push(response);
			return response.promise;
		};
		const runtime = createRuntime({ cache: noopCache, batchConnect: false, fetch: fetchImpl });
		const options = (extras: object) => ({
			connectUrl: '/notes/connect',
			managerKey: 'notes',
			scope: 'client-a',
			signal: new AbortController().signal,
			onEnvelope() {},
			...extras
		});
		try {
			const first = runtime.transport.subscribe(options(held(5)));
			await waitFor(() => connects.length === 1);
			const second = runtime.transport.subscribe(options(held(3)));
			const third = runtime.transport.subscribe(options(held(2)));
			await vi.advanceTimersByTimeAsync(0);
			expect(connects).toHaveLength(1);

			connects[0]?.resolve(confirmed('server-x'));
			await waitFor(() => connects.length === 2);
			connects[1]?.resolve(confirmed('server-x'));
			expect((await Promise.all([first, second, third])).every((result) => result.isOk())).toBe(true);

			expect(afters(requests)).toEqual(['cursor-5', 'cursor-2']);
			expect(connects).toHaveLength(2);
		} finally {
			runtime.dispose();
		}
	});

	it('sends one more registration for replays requested while one is in flight, built after the request', async () => {
		vi.useFakeTimers();
		const requests: string[] = [];
		const connects: Deferred<Response>[] = [];
		const fetchImpl: typeof fetch = async (input) => {
			const url = input instanceof Request ? input.url : String(input);
			if (url.endsWith('/stream')) {
				return new Response(new ReadableStream<Uint8Array>({ start() {} }), {
					headers: { 'content-type': 'text/event-stream' }
				});
			}
			requests.push(url);
			const response = new Deferred<Response>();
			connects.push(response);
			return response.promise;
		};
		const runtime = createRuntime({ cache: noopCache, batchConnect: false, fetch: fetchImpl });
		let seq = 5;
		const identity = { connectUrl: '/notes/connect', managerKey: 'notes', scope: 'client-a' };
		try {
			const first = runtime.transport.subscribe({
				...identity,
				signal: new AbortController().signal,
				onEnvelope() {},
				getCursor: () => `cursor-${seq}`,
				getPosition: (): SyncPosition => ['e', seq]
			});
			await waitFor(() => connects.length === 1);
			runtime.transport.requestReplay?.(identity);
			seq = 3;
			runtime.transport.requestReplay?.(identity);
			await vi.advanceTimersByTimeAsync(0);
			expect(connects).toHaveLength(1);

			connects[0]?.resolve(confirmed('server-x'));
			await waitFor(() => connects.length === 2);
			connects[1]?.resolve(confirmed('server-x'));
			expect((await first).isOk()).toBe(true);
			await vi.advanceTimersByTimeAsync(0);

			expect(afters(requests)).toEqual(['cursor-5', 'cursor-3']);
			expect(connects).toHaveLength(2);
		} finally {
			runtime.dispose();
		}
	});

	it('waits for its backoff after a failed request, also when a replay was requested during every attempt', async () => {
		const { runtime, connects, subscribe } = setup();
		const identity = { connectUrl: '/notes/client-a/connect', managerKey: 'notes', scope: 'client-a' };
		try {
			const subscription = subscribe('client-a', [], undefined, undefined, held(1));
			await waitFor(() => connects.length === 1);
			runtime.transport.requestReplay?.(identity);
			connects[0]?.resolve(new Response('unavailable', { status: 503 }));
			await vi.advanceTimersByTimeAsync(999);
			expect(connects).toHaveLength(1);
			await vi.advanceTimersByTimeAsync(1);
			expect(connects).toHaveLength(2);

			runtime.transport.requestReplay?.(identity);
			connects[1]?.resolve(new Response('unavailable', { status: 503 }));
			await vi.advanceTimersByTimeAsync(1999);
			expect(connects).toHaveLength(2);
			await vi.advanceTimersByTimeAsync(1);
			expect(connects).toHaveLength(3);
			connects[2]?.resolve(confirmed('server-x'));
			expect((await subscription).isErr()).toBe(true);
		} finally {
			runtime.dispose();
		}
	});

	it('looks the entry up by the identity the subscriber used, not by the scope the server confirmed', async () => {
		const { runtime, connects, subscribe } = setup();
		try {
			const subscription = subscribe('client-a', []);
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			expect((await subscription).isOk()).toBe(true);

			runtime.transport.requestReplay?.({
				connectUrl: '/notes/client-a/connect',
				managerKey: 'notes',
				scope: 'client-a'
			});
			await waitFor(() => connects.length === 2);
			runtime.transport.requestReplay?.({
				connectUrl: '/notes/client-a/connect',
				managerKey: 'notes',
				scope: 'server-x'
			});
			await vi.advanceTimersByTimeAsync(0);
			expect(connects).toHaveLength(2);
		} finally {
			runtime.dispose();
		}
	});
});

describe('a subscriber the registration does not serve', () => {
	const identity = { connectUrl: '/notes/client-a/connect', managerKey: 'notes', scope: 'client-a' };
	const served = { getCursor: () => 'cursor-3', getPosition: (): SyncPosition => ['e', 3] };
	const stuck = { getCursor: () => 'old', getPosition: (): SyncPosition => ['old-epoch', 9] };
	const reasons = (received: SyncEnvelope[]) => received.map((value) => value.reset?.reason);

	it('receives one reset envelope at confirmation, alone, and no onReconnect', async () => {
		const { runtime, connects, subscribe } = setup();
		try {
			const first: SyncEnvelope[] = [];
			const second: SyncEnvelope[] = [];
			let reconnects = 0;
			const onReconnect = () => {
				reconnects += 1;
			};
			const a = subscribe('client-a', first, undefined, onReconnect, served);
			await waitFor(() => connects.length === 1);
			const b = subscribe('client-a', second, undefined, onReconnect, stuck);
			await vi.advanceTimersByTimeAsync(0);
			connects[0]?.resolve(confirmed('server-x'));
			expect((await Promise.all([a, b])).every((result) => result.isOk())).toBe(true);

			expect({ first: reasons(first), second: reasons(second), reconnects }).toEqual({
				first: [],
				second: ['retention_gap'],
				reconnects: 0
			});
		} finally {
			runtime.dispose();
		}
	});

	it('receives the reset when it joins a confirmed registration, and nothing again at the next one', async () => {
		const { runtime, connects, subscribe } = setup();
		try {
			const a = subscribe('client-a', [], undefined, undefined, served);
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			await a;
			const received: SyncEnvelope[] = [];
			expect((await subscribe('client-a', received, undefined, undefined, stuck)).isOk()).toBe(true);
			expect(reasons(received)).toEqual(['retention_gap']);
		} finally {
			runtime.dispose();
		}
	});

	it('does not tell a lease that a subscribe with the same handler replaced before the confirmation', async () => {
		const { runtime, connects, subscribe } = setup();
		try {
			const a = subscribe('client-a', [], undefined, undefined, served);
			await waitFor(() => connects.length === 1);
			const received: SyncEnvelope[] = [];
			const handler = (value: SyncEnvelope) => received.push(value);
			const options = (extras: object) => ({
				connectUrl: identity.connectUrl,
				managerKey: 'notes',
				scope: 'client-a',
				signal: new AbortController().signal,
				onEnvelope: handler,
				...extras
			});
			const first = runtime.transport.subscribe(options(stuck));
			const second = runtime.transport.subscribe(options(stuck));
			await vi.advanceTimersByTimeAsync(0);
			connects[0]?.resolve(confirmed('server-x'));
			expect(
				(await Promise.all([a, first, second])).every(
					(result) => result.isOk() || result.error.code === 'aborted'
				)
			).toBe(true);

			expect(reasons(received)).toEqual(['retention_gap']);
		} finally {
			runtime.dispose();
		}
	});

	it('is told after each confirmed request, also when a demanded request after it fails', async () => {
		const { runtime, connects, subscribe } = setup();
		try {
			const a = subscribe('client-a', [], undefined, undefined, served);
			await waitFor(() => connects.length === 1);
			const received: SyncEnvelope[] = [];
			const b = subscribe('client-a', received, undefined, undefined, stuck);
			runtime.transport.requestReplay?.(identity);
			await vi.advanceTimersByTimeAsync(0);
			connects[0]?.resolve(confirmed('server-x'));
			await waitFor(() => connects.length === 2);
			// The first request's notification does not wait for the end of the effort.
			expect(reasons(received)).toEqual(['retention_gap']);
			connects[1]?.resolve(new Response('unavailable', { status: 503 }));
			expect((await Promise.all([a, b])).every((result) => result.isErr())).toBe(true);
			expect(reasons(received)).toEqual(['retention_gap']);
		} finally {
			runtime.dispose();
		}
	});

	it('stops registering from a cursor the server refused and tells its subscriber to read again', async () => {
		const { runtime, connects, requests, subscribe, send } = setup();
		try {
			const stuckReceived: SyncEnvelope[] = [];
			const storeReceived: SyncEnvelope[] = [];
			const a = subscribe('client-a', stuckReceived, undefined, undefined, {
				getCursor: () => 'gone',
				getPosition: (): SyncPosition => ['e', 2]
			});
			await waitFor(() => connects.length === 1);
			const b = subscribe('client-a', storeReceived, undefined, undefined, {
				getCursor: () => 'c7',
				getPosition: (): SyncPosition => ['e', 7]
			});
			await vi.advanceTimersByTimeAsync(0);
			connects[0]?.resolve(confirmed('server-x'));
			await Promise.all([a, b]);
			// The server could not continue from 'gone'; the stuck subscriber ignores the reset and keeps reporting it.
			const manifest = { scope: 'server-x', reason: 'retention_gap' as const, previousCursor: 'gone' };
			await send({
				managerKey: 'notes',
				scope: 'server-x',
				cursor: 'c9',
				changes: [{ type: 'reset', manifest }],
				reset: manifest
			});
			runtime.transport.requestReplay?.(identity);
			await waitFor(() => connects.length === 2);
			connects[1]?.resolve(confirmed('server-x'));
			await vi.advanceTimersByTimeAsync(0);

			expect({
				afters: afters(requests),
				stuck: reasons(stuckReceived),
				store: reasons(storeReceived)
			}).toEqual({
				afters: ['gone', 'c7'],
				stuck: ['retention_gap', 'retention_gap'],
				store: ['retention_gap']
			});
		} finally {
			runtime.dispose();
		}
	});

	it('sends one more request for a joiner that arrives after the plan was captured', async () => {
		vi.useFakeTimers();
		const requests: string[] = [];
		const runtime = createRuntime({
			cache: noopCache,
			fetch: async (input, init) => {
				const request = new Request(
					input instanceof Request ? input : new URL(String(input), 'http://sync.test'),
					init
				);
				const { pathname } = new URL(request.url);
				if (pathname.endsWith('/stream')) {
					return new Response(new ReadableStream<Uint8Array>({ start() {} }), {
						headers: { 'content-type': 'text/event-stream' }
					});
				}
				const body: { connects: string[] } = await request.json();
				requests.push(...body.connects);
				return Response.json({
					results: body.connects.map(() => ({ status: 200, body: confirmedBody('server-x') }))
				});
			}
		});
		const base = { managerKey: 'notes', signal: new AbortController().signal, onEnvelope() {} };
		try {
			let reads = 0;
			const first = runtime.transport.subscribe({
				...base,
				connectUrl: '/a/connect',
				scope: 'client-a',
				getCursor: () => 'ca'
			});
			// The second entry's getter, run while the flush plans, joins the first entry whose plan is already captured.
			let joined: ReturnType<typeof runtime.transport.subscribe> | undefined;
			const second = runtime.transport.subscribe({
				...base,
				connectUrl: '/b/connect',
				scope: 'client-b',
				getCursor: () => {
					reads += 1;
					if (reads === 2) {
						joined = runtime.transport.subscribe({
							...base,
							onEnvelope: () => {},
							connectUrl: '/a/connect',
							scope: 'client-a',
							getCursor: () => 'ca2'
						});
					}
					return 'cb';
				}
			});
			expect((await Promise.all([first, second])).every((result) => result.isOk())).toBe(true);
			expect((await joined)?.isOk()).toBe(true);
			await vi.advanceTimersByTimeAsync(0);

			expect(requests.filter((path) => path.startsWith('/a/'))).toHaveLength(2);
		} finally {
			runtime.dispose();
		}
	});

	// A subscriber that reads again when told and then asks for a replay, as a store does.
	function rereading(received: SyncEnvelope[], start: SyncPosition, ask: () => void) {
		let position = start;
		return {
			onEnvelope(value: SyncEnvelope) {
				received.push(value);
				if (value.reset) {
					position = ['e', 6];
					ask();
				}
			},
			getCursor: () => `cursor-${position[1]}`,
			getPosition: () => position
		};
	}

	it('lets the subscriber it told to read again name the epoch of the next request, whatever the server answered', async () => {
		const { runtime, connects, requests, subscribe } = setup();
		try {
			const stuckReceived: SyncEnvelope[] = [];
			const storeReceived: SyncEnvelope[] = [];
			const a = subscribe('client-a', stuckReceived, undefined, undefined, stuck);
			await waitFor(() => connects.length === 1);
			const b = subscribe(
				'client-a',
				[],
				undefined,
				undefined,
				rereading(storeReceived, ['e', 3], () => runtime.transport.requestReplay?.(identity))
			);
			await vi.advanceTimersByTimeAsync(0);
			// The server never says whether it could continue from 'old': the next request must not ask it again.
			connects[0]?.resolve(confirmed('server-x'));
			await waitFor(() => connects.length === 2);
			connects[1]?.resolve(confirmed('server-x'));
			expect((await Promise.all([a, b])).every((result) => result.isOk())).toBe(true);
			await vi.advanceTimersByTimeAsync(1000);

			expect({ afters: afters(requests), stuck: reasons(stuckReceived), store: reasons(storeReceived) }).toEqual({
				afters: ['old', 'cursor-6'],
				stuck: ['retention_gap'],
				store: ['retention_gap']
			});
		} finally {
			runtime.dispose();
		}
	});

	it('does not tell a first subscriber that was current to read again after a later one caught up', async () => {
		const { runtime, connects, requests, subscribe } = setup();
		try {
			const servedReceived: SyncEnvelope[] = [];
			const lateReceived: SyncEnvelope[] = [];
			const a = subscribe('client-a', servedReceived, undefined, undefined, served);
			await waitFor(() => connects.length === 1);
			const b = subscribe(
				'client-a',
				[],
				undefined,
				undefined,
				rereading(lateReceived, ['old-epoch', 9], () => runtime.transport.requestReplay?.(identity))
			);
			await vi.advanceTimersByTimeAsync(0);
			connects[0]?.resolve(confirmed('server-x'));
			await waitFor(() => connects.length === 2);
			connects[1]?.resolve(confirmed('server-x'));
			expect((await Promise.all([a, b])).every((result) => result.isOk())).toBe(true);
			await vi.advanceTimersByTimeAsync(1000);

			expect({ afters: afters(requests), served: reasons(servedReceived), late: reasons(lateReceived) }).toEqual({
				afters: ['cursor-3', 'cursor-3'],
				served: [],
				late: ['retention_gap']
			});
		} finally {
			runtime.dispose();
		}
	});

	it('tells a joiner to read again when the server refused the cursor of the confirmed registration', async () => {
		const { connects, runtime, subscribe, send } = setup();
		try {
			const leaving = new AbortController();
			const a = subscribe('client-a', [], leaving.signal, undefined, {
				getCursor: () => 'gone',
				getPosition: (): SyncPosition => ['e', 0]
			});
			const keeper = subscribe('client-a', []);
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			await Promise.all([a, keeper]);
			const manifest = { scope: 'server-x', reason: 'retention_gap' as const, previousCursor: 'gone' };
			await send({
				managerKey: 'notes',
				scope: 'server-x',
				cursor: 'c4',
				changes: [{ type: 'reset', manifest }],
				reset: manifest
			});
			leaving.abort();
			// The replay from 'gone' never came, so the registration proves nothing about what a later joiner missed.
			const joined: SyncEnvelope[] = [];
			const joiner = subscribe('client-a', joined, undefined, undefined, served);
			expect((await joiner).isOk()).toBe(true);

			expect({ joined: reasons(joined), connects: connects.length }).toEqual({
				joined: ['retention_gap'],
				connects: 1
			});
		} finally {
			runtime.dispose();
		}
	});

	it('sends one more request for a replay asked while the subscribers of its own entry are being read', async () => {
		const { connects, requests, runtime, subscribe } = setup();
		try {
			let seq = 11;
			let reads = 0;
			const a = subscribe('client-a', [], undefined, undefined, {
				getCursor: () => `cursor-${seq}`,
				getPosition: (): SyncPosition => ['e', seq]
			});
			// The second subscriber's getter, on the read that builds the request (its first is at subscribe), runs after
			// the first subscriber was read: it moves the first back and asks for a replay.
			const b = subscribe('client-a', [], undefined, undefined, {
				getCursor: () => {
					reads += 1;
					if (reads === 2) {
						seq = 9;
						runtime.transport.requestReplay?.(identity);
					}
					return 'cursor-12';
				},
				getPosition: (): SyncPosition => ['e', 12]
			});
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			await waitFor(() => connects.length === 2);
			connects[1]?.resolve(confirmed('server-x'));
			expect((await Promise.all([a, b])).every((result) => result.isOk())).toBe(true);
			await vi.advanceTimersByTimeAsync(1000);

			expect(afters(requests)).toEqual(['cursor-11', 'cursor-9']);
		} finally {
			runtime.dispose();
		}
	});
});

describe('scope heads', () => {
	it('delivers a head to the confirmed subscribers of its scope', async () => {
		const { runtime, connects, subscribe, sendHead } = setup();
		try {
			const heads: SyncPosition[] = [];
			const other: SyncPosition[] = [];
			const first = subscribe('client-a', [], undefined, undefined, { onHead: (pos) => heads.push(pos) });
			const second = subscribe('client-b', [], undefined, undefined, { onHead: (pos) => other.push(pos) });
			await waitFor(() => connects.length === 2);
			connects[0]?.resolve(confirmed('server-x'));
			connects[1]?.resolve(confirmed('server-y'));
			await Promise.all([first, second]);

			await sendHead('notes', 'server-x', ['e', 7]);
			expect({ heads, other }).toEqual({ heads: [['e', 7]], other: [] });
		} finally {
			runtime.dispose();
		}
	});

	it('keeps the heads that arrive before the scope is confirmed and delivers the latest of its scope at confirmation', async () => {
		const { runtime, connects, subscribe, sendHead } = setup();
		try {
			const heads: SyncPosition[] = [];
			const other: SyncPosition[] = [];
			const first = subscribe('client-a', [], undefined, undefined, { onHead: (pos) => heads.push(pos) });
			const second = subscribe('client-b', [], undefined, undefined, { onHead: (pos) => other.push(pos) });
			await waitFor(() => connects.length === 2);
			await sendHead('notes', 'server-x', ['e', 1]);
			await sendHead('notes', 'server-y', ['f', 9]);
			await sendHead('notes', 'server-x', ['e', 2]);
			expect({ heads, other }).toEqual({ heads: [], other: [] });

			connects[0]?.resolve(confirmed('server-x'));
			connects[1]?.resolve(confirmed('server-y'));
			await Promise.all([first, second]);
			expect({ heads, other }).toEqual({ heads: [['e', 2]], other: [['f', 9]] });

			await sendHead('notes', 'server-x', ['e', 3]);
			expect(heads).toEqual([
				['e', 2],
				['e', 3]
			]);
		} finally {
			runtime.dispose();
		}
	});

	it('keeps the latest head that arrives while a registration of a confirmed entry is in flight and delivers it at confirmation', async () => {
		const { runtime, connects, subscribe, sendHead } = setup();
		try {
			const heads: SyncPosition[] = [];
			const subscription = subscribe('client-a', [], undefined, undefined, { onHead: (pos) => heads.push(pos) });
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			await subscription;

			runtime.transport.requestReplay?.({
				connectUrl: '/notes/client-a/connect',
				managerKey: 'notes',
				scope: 'client-a'
			});
			await waitFor(() => connects.length === 2);
			await sendHead('notes', 'server-x', ['e', 2]);
			await sendHead('notes', 'server-x', ['e', 3]);
			expect(heads).toEqual([]);
			connects[1]?.resolve(confirmed('server-x'));
			await vi.advanceTimersByTimeAsync(0);
			expect(heads).toEqual([['e', 3]]);

			await sendHead('notes', 'server-x', ['e', 4]);
			expect(heads).toEqual([
				['e', 3],
				['e', 4]
			]);
		} finally {
			runtime.dispose();
		}
	});

	it('delivers a head that arrived during a round that a demand extended once the last round is confirmed', async () => {
		const { runtime, connects, subscribe, sendHead } = setup();
		try {
			const heads: SyncPosition[] = [];
			const held = { getCursor: () => 'cursor-1', getPosition: (): SyncPosition => ['e', 1] };
			const subscription = subscribe('client-a', [], undefined, undefined, {
				...held,
				onHead: (pos) => heads.push(pos)
			});
			await waitFor(() => connects.length === 1);
			await sendHead('notes', 'client-a', ['e', 5]);
			runtime.transport.requestReplay?.({
				connectUrl: '/notes/client-a/connect',
				managerKey: 'notes',
				scope: 'client-a'
			});
			connects[0]?.resolve(confirmed('client-a'));
			await waitFor(() => connects.length === 2);
			expect(heads).toEqual([]);
			connects[1]?.resolve(confirmed('client-a'));
			expect((await subscription).isOk()).toBe(true);

			expect(heads).toEqual([['e', 5]]);
		} finally {
			runtime.dispose();
		}
	});

	it('keeps the head that arrived during a request that failed and delivers it once when the retry is confirmed', async () => {
		const { runtime, connects, subscribe, sendHead } = setup();
		try {
			const heads: SyncPosition[] = [];
			const subscription = subscribe('client-a', [], undefined, undefined, { onHead: (pos) => heads.push(pos) });
			await waitFor(() => connects.length === 1);
			await sendHead('notes', 'client-a', ['e', 5]);
			connects[0]?.resolve(new Response('unavailable', { status: 503 }));
			expect((await subscription).isErr()).toBe(true);
			await vi.advanceTimersByTimeAsync(1000);
			await waitFor(() => connects.length === 2);
			connects[1]?.resolve(confirmed('client-a'));
			await vi.advanceTimersByTimeAsync(0);

			expect(heads).toEqual([['e', 5]]);
		} finally {
			runtime.dispose();
		}
	});

	it('ignores a head that is malformed', async () => {
		const { runtime, connects, subscribe, sendHead } = setup();
		try {
			const heads: SyncPosition[] = [];
			const subscription = subscribe('client-a', [], undefined, undefined, { onHead: (pos) => heads.push(pos) });
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			await subscription;

			await sendHead('notes', 'server-x', ['e']);
			await sendHead('notes', 'server-x', ['e', -1]);
			await sendHead('notes', undefined, ['e', 1]);
			await sendHead('notes', 'server-x', 'e:1');
			await sendHead('notes', 'server-x', ['e', 4]);

			expect(heads).toEqual([['e', 4]]);
		} finally {
			runtime.dispose();
		}
	});
});

describe('a reset reaches every subscriber of the entry', () => {
	it.each(['retention_gap', 'replay_failed'] as const)(
		'delivers a %s reset from the server to subscribers holding different cursors and positions',
		async (reason) => {
			const { runtime, connects, subscribe, send } = setup();
			try {
				const received: SyncEnvelope[][] = [[], [], []];
				const holding = [
					{ getCursor: () => 'cursor-5', getPosition: (): SyncPosition => ['e', 5] },
					{ getCursor: () => 'cursor-3', getPosition: (): SyncPosition => ['e', 3] },
					{ getCursor: () => 'raw' }
				];
				const subscribed = holding.map((extras, index) =>
					subscribe('client-a', received[index] ?? [], undefined, undefined, extras)
				);
				await waitFor(() => connects.length > 0);
				connects.forEach((connect) => connect.resolve(confirmed('server-x')));
				await Promise.all(subscribed);

				const manifest = { scope: 'server-x', reason, previousCursor: 'cursor-3', nextCursor: 'cursor-reset' };
				const reset: SyncEnvelope = {
					managerKey: 'notes',
					scope: 'server-x',
					cursor: 'cursor-reset',
					changes: [{ type: 'reset', manifest }],
					reset: manifest
				};
				// The subscriber without a position was told at confirmation to read again, apart from the server's reset.
				const unserved = received[2]?.shift();
				expect(unserved?.reset?.reason).toBe('retention_gap');
				expect(received).toEqual([[], [], []]);
				await send(reset);

				expect(received).toEqual([[reset], [reset], [reset]]);
			} finally {
				runtime.dispose();
			}
		}
	);
});

describe('a subscriber callback that throws', () => {
	it('does not fail the registration or end the stream, and surfaces its error on its own', async () => {
		const errors = captureAsyncErrors();
		const { runtime, connects, streams, subscribe, send } = setup();
		try {
			const failure = new Error('onRegistered failed');
			const first = subscribe('client-a', [], undefined, undefined, {
				onRegistered() {
					throw failure;
				}
			});
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			expect((await first).isOk()).toBe(true);

			const received: SyncEnvelope[] = [];
			expect((await subscribe('client-a', received)).isOk()).toBe(true);
			// A persistent throw never closes the stream, so nothing reconnects or registers again however long it waits.
			await vi.advanceTimersByTimeAsync(5 * 60_000);
			const value = envelope('server-x', 'cursor-2');
			await send(value);

			expect({ streams: streams.length, connects: connects.length, received, errors }).toEqual({
				streams: 1,
				connects: 1,
				received: [value],
				errors: [failure]
			});
		} finally {
			runtime.dispose();
		}
	});

	it('does not stop the other subscribers from being called, for onRegistered, onHead and onReconnect', async () => {
		const errors = captureAsyncErrors();
		const { runtime, connects, streams, subscribe, sendHead } = setup();
		try {
			const calls: string[] = [];
			const failing = (name: string) => () => {
				calls.push(`${name} threw`);
				throw new Error(name);
			};
			const first = subscribe('client-a', [], undefined, failing('onReconnect'), {
				onRegistered: failing('onRegistered'),
				onHead: failing('onHead')
			});
			const second = subscribe('client-a', [], undefined, () => calls.push('onReconnect'), {
				onRegistered: () => calls.push('onRegistered'),
				onHead: () => calls.push('onHead')
			});
			await waitFor(() => connects.length === 1);
			await sendHead('notes', 'server-x', ['e', 1]);
			connects[0]?.resolve(confirmed('server-x'));
			expect((await Promise.all([first, second])).every((result) => result.isOk())).toBe(true);
			expect(calls).toEqual(['onHead threw', 'onHead', 'onRegistered threw', 'onRegistered']);

			// The stream drops: both reconnect callbacks run, and the registration is sent again.
			calls.length = 0;
			streams[0]?.close();
			await vi.advanceTimersByTimeAsync(1000);
			await waitFor(() => streams.length === 2 && connects.length === 2);
			expect(calls).toEqual(['onReconnect threw', 'onReconnect']);
			connects[1]?.resolve(confirmed('server-x'));
			await vi.advanceTimersByTimeAsync(0);
			await sendHead('notes', 'server-x', ['e', 2]);

			expect(calls.slice(2)).toEqual(['onRegistered threw', 'onRegistered', 'onHead threw', 'onHead']);
			expect(errors).toHaveLength(5);
		} finally {
			runtime.dispose();
		}
	});
});

describe('what an entry has delivered never goes backwards', () => {
	const positioned = (seq: number): SyncEnvelope => ({
		managerKey: 'notes',
		scope: 'server-x',
		cursor: `c${seq}`,
		changes: [],
		pos: ['e', seq]
	});

	// A subscriber that applies by position the way a store does: it takes held + 1 and ignores what it holds.
	function storeLike(held: number) {
		const applied: number[] = [];
		return {
			applied,
			options: {
				getCursor: () => `c${held}`,
				getPosition: (): SyncPosition => ['e', held],
				onEnvelope(value: SyncEnvelope) {
					const seq = value.pos?.[1];
					if (seq === held + 1) {
						held = seq;
						applied.push(seq);
					}
				}
			}
		};
	}

	it('registers a joiner that holds an older position after a duplicate of that position was delivered', async () => {
		const { runtime, connects, requests, streams, subscribe } = setup();
		try {
			const a = storeLike(9);
			const joinedA = subscribe('client-a', [], undefined, undefined, a.options);
			await waitFor(() => connects.length === 1);
			connects[0]?.resolve(confirmed('server-x'));
			expect((await joinedA).isOk()).toBe(true);
			for (const seq of [10, 11, 10]) {
				streams[0]?.enqueue(encodeSseFrame('sync', positioned(seq)));
			}
			await vi.advanceTimersByTimeAsync(0);
			expect(a.applied).toEqual([10, 11]);

			const b = storeLike(10);
			const joinedB = subscribe('client-a', [], undefined, undefined, b.options);
			await waitFor(() => connects.length === 2);
			// The server replays what follows the joiner's cursor.
			streams[0]?.enqueue(encodeSseFrame('sync', positioned(11)));
			connects[1]?.resolve(confirmed('server-x'));
			expect((await joinedB).isOk()).toBe(true);
			await vi.advanceTimersByTimeAsync(0);

			expect({ requests: afters(requests), a: a.applied, b: b.applied }).toEqual({
				requests: ['c9', 'c10'],
				a: [10, 11],
				b: [11]
			});
		} finally {
			runtime.dispose();
		}
	});
});
