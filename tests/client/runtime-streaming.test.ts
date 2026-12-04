import { afterEach, describe, expect, it, vi } from 'vite-plus/test';

import { createRuntime } from '../../src/client/core.ts';
import { readSseStream } from '../../src/client/runtime.ts';
import type { SyncEnvelope } from '../../src/shared/protocol.ts';
import {
	MAX_CHUNKED_SYNC_BYTES,
	MAX_SYNC_CHUNKS,
	encodeSseFrame,
	encodeSyncEnvelopeSseFrames
} from '../../src/shared/sse.ts';
import { nextMacrotask, waitFor } from '../fixtures/async.ts';
import { noopCache } from '../fixtures/clientRuntime.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

afterEach(() => {
	vi.useRealTimers();
	vi.restoreAllMocks();
});

function connectResponse(scope: string): Response {
	return Response.json({ isOk: true, isError: false, value: { scope } });
}

function sseResponse(onStart?: (controller: ReadableStreamDefaultController<Uint8Array>) => void): Response {
	return new Response(new ReadableStream<Uint8Array>({ start: (controller) => onStart?.(controller) }), {
		headers: { 'content-type': 'text/event-stream' }
	});
}

describe('browser runtime SSE transport', () => {
	it('reads ping plus fragmented SSE frames and cancels the stream on abort', async () => {
		let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
		let cancelled = 0;
		const reader = new ReadableStream<Uint8Array>({
			start(nextController) {
				controller = nextController;
			},
			cancel() {
				cancelled += 1;
			}
		}).getReader();
		const received: SyncEnvelope[] = [];
		const signal = new AbortController();
		const finished = readSseStream(
			reader,
			signal.signal,
			(envelope) => received.push(envelope),
			() => {}
		);

		controller?.enqueue(encodeSseFrame('ping', { now: 1 }));
		const envelope: SyncEnvelope = {
			managerKey: 'notes',
			scope: 'notes:workspace-1',
			cursor: 'cursor-2',
			changes: [{ type: 'itemAdded', id: 'note-1', value: { id: 'note-1' } }]
		};
		const frame = encodeSseFrame('sync', envelope);
		controller?.enqueue(frame.slice(0, 11));
		controller?.enqueue(frame.slice(11));
		await waitFor(() => received.length === 1);
		expect(received).toEqual([envelope]);

		signal.abort();
		await finished;
		expect(cancelled).toBe(1);
	});

	it('reports each well-formed head frame to onHead and ignores malformed ones, without ending the stream', async () => {
		const stream = new TransformStream<Uint8Array, Uint8Array>();
		const writer = stream.writable.getWriter();
		const heads: unknown[] = [];
		const envelopes: SyncEnvelope[] = [];
		const signal = new AbortController();
		const finished = readSseStream(
			stream.readable.getReader(),
			signal.signal,
			(envelope) => envelopes.push(envelope),
			() => {},
			(head) => heads.push(head)
		);
		const head = { managerKey: 'notes', scope: 'notes:ws', pos: ['e', 3] };
		await writer.write(encodeSseFrame('head', head));
		await writer.write(encodeSseFrame('head', { managerKey: 'notes', scope: 'notes:ws', pos: ['e'] }));
		await writer.write(encodeSseFrame('head', { managerKey: 'notes', pos: ['e', 3] }));
		await writer.write(new TextEncoder().encode('event: head\ndata: {not json\n\n'));
		await writer.write(
			encodeSseFrame('sync', { managerKey: 'notes', scope: 'notes:ws', cursor: 'c1', changes: [] })
		);
		await writer.write(encodeSseFrame('head', { ...head, pos: ['e', 4] }));
		await waitFor(() => heads.length === 2 && envelopes.length === 1);
		signal.abort();
		await finished;

		expect(heads).toEqual([head, { ...head, pos: ['e', 4] }]);
	});

	it('reassembles duplicate out-of-order sync chunks exactly once', async () => {
		let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
		const reader = new ReadableStream<Uint8Array>({
			start(nextController) {
				controller = nextController;
			}
		}).getReader();
		const received: SyncEnvelope[] = [];
		const signal = new AbortController();
		const finished = readSseStream(
			reader,
			signal.signal,
			(envelope) => received.push(envelope),
			() => {}
		);
		const envelope: SyncEnvelope = {
			managerKey: 'notes',
			scope: 'notes:workspace-1',
			cursor: 'cursor-large',
			changes: [{ type: 'itemAdded', id: 'large', value: { text: 'x'.repeat(300_000) } }]
		};
		const frames = encodeSyncEnvelopeSseFrames(envelope, MAX_CHUNKED_SYNC_BYTES);
		expect(frames?.length).toBeGreaterThan(2);
		const reversed = [...(frames ?? [])].reverse();
		controller?.enqueue(reversed[0]!);
		controller?.enqueue(reversed[0]!);
		for (const frame of reversed.slice(1)) {
			controller?.enqueue(frame);
		}
		await waitFor(() => received.length === 1);
		expect(received).toEqual([envelope]);

		signal.abort();
		await finished;
	});

	it('keeps a chunk set intact across pings, heads and unrelated events between its chunks', async () => {
		const envelope: SyncEnvelope = { managerKey: 'notes', scope: 'notes:ws', cursor: 'c2', changes: [] };
		const [first, second] = chunkSet('set', envelope);
		const received: SyncEnvelope[] = [];
		let terminalFailures = 0;
		const reader = new ReadableStream<Uint8Array>({
			start(controller) {
				for (const frame of [
					first!,
					encodeSseFrame('ping', { ts: 1 }),
					encodeSseFrame('head', { managerKey: 'notes', scope: 'notes:ws', pos: ['e', 1] }),
					encodeSseFrame('hello', { type: 'hello' }),
					second!
				]) {
					controller.enqueue(frame);
				}
				controller.close();
			}
		}).getReader();
		await readSseStream(
			reader,
			new AbortController().signal,
			(value) => received.push(value),
			() => {
				terminalFailures += 1;
			}
		);

		expect({ received, terminalFailures }).toEqual({ received: [envelope], terminalFailures: 0 });
	});

	describe('unusable sync frames end the stream', () => {
		const valid: SyncEnvelope = { managerKey: 'notes', scope: 'notes:workspace-1', cursor: 'after', changes: [] };
		// The first chunk of a two-chunk set holding the envelope-shaped text '{"a":1}' (7 bytes).
		const chunk = (fields: Record<string, unknown>) =>
			encodeSseFrame('sync-chunk', {
				type: 'sync-chunk',
				id: 'set',
				index: 0,
				total: 2,
				totalBytes: 7,
				data: '{"a":',
				...fields
			});
		const rawFrame = (text: string) => new TextEncoder().encode(text);
		const utf8Length = (text: string) => new TextEncoder().encode(text).byteLength;
		// The frames of the envelope-shaped `text` cut into `pieces`, declaring `totalBytes` for the whole.
		const pieceFrames = (text: string, pieces: readonly string[], totalBytes = utf8Length(text)) =>
			pieces.map((data, index) =>
				encodeSseFrame('sync-chunk', {
					type: 'sync-chunk',
					id: 'pieces',
					index,
					total: pieces.length,
					totalBytes,
					data
				})
			);
		const validText = JSON.stringify(valid);
		const half = Math.floor(validText.length / 2);
		// A cursor that holds an unpaired high surrogate (JSON.stringify would escape it), which encodes to 3 bytes
		// whatever follows it.
		const unpairedText = `{"managerKey":"notes","scope":"notes:workspace-1","cursor":"a\ud83db","changes":[]}`;
		const afterUnpaired = unpairedText.indexOf('\ud83d') + 1;

		const cases: [string, Uint8Array[]][] = [
			[
				'a sync-chunk whose totalBytes is over the protocol limit',
				[
					encodeSseFrame('sync-chunk', {
						type: 'sync-chunk',
						id: 'big',
						index: 0,
						total: 1,
						totalBytes: MAX_CHUNKED_SYNC_BYTES + 1,
						data: '{}'
					})
				]
			],
			['a sync-chunk that does not parse', [rawFrame('event: sync-chunk\ndata: {not json\n\n')]],
			['a sync-chunk with an index outside its total', [chunk({ index: 2 })]],
			[
				'a chunk whose total differs from its set',
				[chunk({ data: '{"a":' }), chunk({ index: 1, total: 3, data: '1}' })]
			],
			[
				'a chunk whose totalBytes differs from its set',
				[chunk({ data: '{"a":' }), chunk({ index: 1, totalBytes: 8, data: '1}' })]
			],
			['a repeated index with different data', [chunk({ data: '{"a":' }), chunk({ data: '"' })]],
			['a reassembled set that is not an envelope', [chunk({ data: '{"a":' }), chunk({ index: 1, data: '1}' })]],
			[
				'a chunk with empty data in a set that otherwise assembles to an envelope',
				pieceFrames(validText, [validText.slice(0, half), '', validText.slice(half)])
			],
			[
				'a set of more chunks than the encoder can produce for the largest envelope',
				pieceFrames(
					validText,
					Array.from({ length: MAX_SYNC_CHUNKS + 1 }, (_, index) =>
						validText.slice(
							Math.floor((index * validText.length) / (MAX_SYNC_CHUNKS + 1)),
							Math.floor(((index + 1) * validText.length) / (MAX_SYNC_CHUNKS + 1))
						)
					)
				)
			],
			[
				'a set that assembles to an envelope shorter than its totalBytes',
				pieceFrames(validText, [validText.slice(0, half), validText.slice(half)], utf8Length(validText) + 1)
			],
			[
				'a set whose unpaired surrogate hides one byte of its totalBytes',
				pieceFrames(
					unpairedText,
					[unpairedText.slice(0, afterUnpaired), unpairedText.slice(afterUnpaired)],
					utf8Length(unpairedText) - 1
				)
			],
			['a sync event that is not an envelope', [encodeSseFrame('sync', { a: 1 })]],
			['a sync event with no data', [rawFrame('event: sync\ndata: \n\n')]],
			[
				'a chunk of another set while a set is incomplete',
				[chunk({ data: '{"a":' }), chunk({ id: 'other', data: '{"a":' })]
			],
			['a whole sync envelope while a set is incomplete', [chunk({ data: '{"a":' })]]
		];

		it.each(cases)('%s', async (_name, frames) => {
			const reader = new ReadableStream<Uint8Array>({
				start(controller) {
					for (const frame of [...frames, encodeSseFrame('sync', valid)]) {
						controller.enqueue(frame);
					}
					controller.close();
				}
			}).getReader();
			const received: SyncEnvelope[] = [];
			let terminalFailures = 0;
			await readSseStream(
				reader,
				new AbortController().signal,
				(envelope) => received.push(envelope),
				() => {
					terminalFailures += 1;
				}
			);

			// The frame after the unusable one is never read.
			expect({ received: received.length, terminalFailures }).toEqual({ received: 0, terminalFailures: 1 });
		});
	});

	it('ends the stream as soon as the characters of an open set exceed its totalBytes, before any further frame', async () => {
		let cancelled = 0;
		const reader = new ReadableStream<Uint8Array>({
			start(controller) {
				// Seven bytes are declared, ten characters arrive, and the set is still short of its last chunk.
				for (const [index, data] of ['{"a":', '12345'].entries()) {
					controller.enqueue(
						encodeSseFrame('sync-chunk', {
							type: 'sync-chunk',
							id: 'set',
							index,
							total: 3,
							totalBytes: 7,
							data
						})
					);
				}
			},
			cancel() {
				cancelled += 1;
			}
		}).getReader();
		const received: SyncEnvelope[] = [];
		let terminalFailures = 0;
		await readSseStream(
			reader,
			new AbortController().signal,
			(value) => received.push(value),
			() => {
				terminalFailures += 1;
			}
		);

		expect({ received: received.length, terminalFailures, cancelled }).toEqual({
			received: 0,
			terminalFailures: 1,
			cancelled: 1
		});
	});

	it('assembles an envelope whose surrogate pair is split between two chunks', async () => {
		const envelope: SyncEnvelope = { managerKey: 'notes', scope: 'notes:ws', cursor: 'a\u{1f600}b', changes: [] };
		const json = JSON.stringify(envelope);
		const cut = json.indexOf('\u{1f600}') + 1;
		const frames = [json.slice(0, cut), json.slice(cut)].map((data, index) =>
			encodeSseFrame('sync-chunk', {
				type: 'sync-chunk',
				id: 'pair',
				index,
				total: 2,
				totalBytes: new TextEncoder().encode(json).byteLength,
				data
			})
		);
		const reader = new ReadableStream<Uint8Array>({
			start(controller) {
				for (const frame of frames) {
					controller.enqueue(frame);
				}
				controller.close();
			}
		}).getReader();
		const received: SyncEnvelope[] = [];
		let terminalFailures = 0;
		await readSseStream(
			reader,
			new AbortController().signal,
			(value) => received.push(value),
			() => {
				terminalFailures += 1;
			}
		);

		expect({ received, terminalFailures }).toEqual({ received: [envelope], terminalFailures: 0 });
	});

	it('reconnects and re-registers from the cursor when a sync-chunk set is over the protocol byte limit', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		const streamControllers: ReadableStreamDefaultController<Uint8Array>[] = [];
		const connectUrls: string[] = [];
		let streamRequests = 0;
		const fetchImpl: typeof fetch = async (input, init) => {
			const request = toRequest(input, init);
			if (request.url.endsWith('/api/sync-resource/stream')) {
				streamRequests += 1;
				return new Response(
					new ReadableStream<Uint8Array>({
						start(controller) {
							streamControllers.push(controller);
						}
					}),
					{ headers: { 'content-type': 'text/event-stream' } }
				);
			}
			connectUrls.push(request.url);
			return Response.json({ isOk: true, isError: false, value: { scope: 'notes:workspace-1' } });
		};
		let cursor = 'cursor-0';
		const received: SyncEnvelope[] = [];
		const runtime = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: fetchImpl,
			createId: (prefix) => `${prefix}-t3`
		});
		const abort = new AbortController();
		try {
			const subscription = await runtime.transport.subscribe({
				connectUrl: '/notes/connect',
				managerKey: 'notes',
				scope: 'client-scope',
				signal: abort.signal,
				getCursor: () => cursor,
				onEnvelope: (envelope) => received.push(envelope)
			});
			expect(subscription.isOk()).toBe(true);
			const initialRegistrations = connectUrls.length;
			streamControllers[0]?.enqueue(
				encodeSseFrame('sync-chunk', {
					type: 'sync-chunk',
					id: 'big',
					index: 0,
					total: 1,
					totalBytes: MAX_CHUNKED_SYNC_BYTES + 1,
					data: '{}'
				})
			);
			streamControllers[0]?.enqueue(
				encodeSseFrame('sync', {
					managerKey: 'notes',
					scope: 'notes:workspace-1',
					cursor: 'cursor-1',
					changes: []
				})
			);
			await vi.advanceTimersByTimeAsync(1_000);
			await waitFor(() => streamRequests === 2 && connectUrls.length > initialRegistrations);
			expect({
				received: received.length,
				reconnectCursor: new URL(connectUrls.at(-1) ?? '').searchParams.get('after')
			}).toEqual({ received: 0, reconnectCursor: 'cursor-0' });

			if (subscription.isOk()) {
				subscription.value();
			}
		} finally {
			runtime.dispose();
		}
	});

	describe.each([
		[
			'a chunk of another set',
			(later: SyncEnvelope) => [chunkSet('other', later)[0]!, encodeSseFrame('sync', later)]
		],
		['a whole sync envelope', (later: SyncEnvelope) => [encodeSseFrame('sync', later)]]
	])('when %s follows the first chunk of an envelope', (_name, followingFrames) => {
		it('ends the stream, registers after the last delivered cursor, and delivers the envelope once after reconnecting', async () => {
			vi.useFakeTimers();
			vi.spyOn(Math, 'random').mockReturnValue(0.5);
			const streamControllers: ReadableStreamDefaultController<Uint8Array>[] = [];
			const connectUrls: string[] = [];
			const fetchImpl: typeof fetch = async (input, init) => {
				const request = toRequest(input, init);
				if (request.url.endsWith('/api/sync-resource/stream')) {
					return sseResponse((controller) => streamControllers.push(controller));
				}
				connectUrls.push(request.url);
				return Response.json({ isOk: true, isError: false, value: { scope: 'notes:ws' } });
			};
			const envelopeAt = (cursor: string): SyncEnvelope => ({
				managerKey: 'notes',
				scope: 'notes:ws',
				cursor,
				changes: []
			});
			let cursor = 'c0';
			const received: string[] = [];
			const runtime = createRuntime({ batchConnect: false, cache: noopCache, fetch: fetchImpl });
			try {
				const subscription = await runtime.transport.subscribe({
					connectUrl: '/notes/connect',
					managerKey: 'notes',
					scope: 'client-scope',
					signal: new AbortController().signal,
					getCursor: () => cursor,
					onEnvelope: (envelope) => {
						received.push(envelope.cursor);
						cursor = envelope.cursor;
					}
				});
				expect(subscription.isOk()).toBe(true);
				const initialRegistrations = connectUrls.length;

				const interrupted = envelopeAt('c2');
				for (const frame of [
					encodeSseFrame('sync', envelopeAt('c1')),
					chunkSet('interrupted', interrupted)[0]!,
					...followingFrames(envelopeAt('c3'))
				]) {
					streamControllers[0]?.enqueue(frame);
				}
				await vi.advanceTimersByTimeAsync(1_000);
				await waitFor(() => streamControllers.length === 2 && connectUrls.length > initialRegistrations);
				expect({
					received,
					reconnectCursor: new URL(connectUrls.at(-1) ?? '').searchParams.get('after')
				}).toEqual({ received: ['c1'], reconnectCursor: 'c1' });

				for (const frame of chunkSet('interrupted', interrupted)) {
					streamControllers[1]?.enqueue(frame);
				}
				await waitFor(() => received.length === 2);
				expect(received).toEqual(['c1', 'c2']);
			} finally {
				runtime.dispose();
			}
		});
	});

	it('shares one physical stream and logical registration between duplicate stores', async () => {
		let streamController: ReadableStreamDefaultController<Uint8Array> | undefined;
		let streamRequests = 0;
		let connectRequests = 0;
		let streamCancelled = 0;
		const fetchImpl: typeof fetch = async (input, init) => {
			const request = toRequest(input, init);
			if (request.url.endsWith('/api/sync-resource/stream')) {
				streamRequests += 1;
				return new Response(
					new ReadableStream<Uint8Array>({
						start(controller) {
							streamController = controller;
						},
						cancel() {
							streamCancelled += 1;
						}
					}),
					{ headers: { 'content-type': 'text/event-stream' } }
				);
			}
			connectRequests += 1;
			return Response.json({
				isOk: true,
				isError: false,
				value: { scope: 'notes:workspace-1' }
			});
		};
		const runtime = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: fetchImpl,
			createId: (prefix) => `${prefix}-shared`
		});
		const first: SyncEnvelope[] = [];
		const second: SyncEnvelope[] = [];
		const firstAbort = new AbortController();
		const secondAbort = new AbortController();
		try {
			const firstSubscription = await runtime.transport.subscribe({
				connectUrl: '/notes/connect',
				managerKey: 'notes',
				scope: 'client-scope',
				signal: firstAbort.signal,
				onEnvelope: (envelope) => first.push(envelope)
			});
			const registrationsAfterFirst = connectRequests;
			const secondSubscription = await runtime.transport.subscribe({
				connectUrl: '/notes/connect',
				managerKey: 'notes',
				scope: 'client-scope',
				signal: secondAbort.signal,
				onEnvelope: (envelope) => second.push(envelope)
			});
			expect(firstSubscription.isOk()).toBe(true);
			expect(secondSubscription.isOk()).toBe(true);
			expect(streamRequests).toBe(1);
			expect(connectRequests).toBe(registrationsAfterFirst);

			const envelope: SyncEnvelope = {
				managerKey: 'notes',
				scope: 'notes:workspace-1',
				cursor: 'cursor-1',
				changes: []
			};
			streamController?.enqueue(encodeSseFrame('sync', envelope));
			await waitFor(() => first.length === 1 && second.length === 1);

			if (firstSubscription.isOk()) {
				firstSubscription.value();
			}
			expect(streamCancelled).toBe(0);
			if (secondSubscription.isOk()) {
				secondSubscription.value();
			}
			await waitFor(() => streamCancelled === 1);
		} finally {
			runtime.dispose();
		}
	});

	it('reopens the shared stream, re-registers the latest cursor, and requests catch-up hydration', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		const streamControllers: ReadableStreamDefaultController<Uint8Array>[] = [];
		const connectRequests: Request[] = [];
		const streamTransportIds: (string | null)[] = [];
		let streamRequests = 0;
		const fetchImpl: typeof fetch = async (input, init) => {
			const request = toRequest(input, init);
			if (request.url.endsWith('/api/sync-resource/stream')) {
				streamRequests += 1;
				streamTransportIds.push(request.headers.get('x-sync-transport-id'));
				return new Response(
					new ReadableStream<Uint8Array>({
						start(controller) {
							streamControllers.push(controller);
						}
					}),
					{ headers: { 'content-type': 'text/event-stream' } }
				);
			}
			connectRequests.push(request.clone());
			return Response.json({
				isOk: true,
				isError: false,
				value: { scope: 'notes:workspace-1' }
			});
		};
		let cursor = 'cursor-1';
		let catchUpHydrations = 0;
		let idIndex = 0;
		const runtime = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: fetchImpl,
			createId: (prefix) => `${prefix}-${(idIndex += 1)}`
		});
		const abort = new AbortController();
		try {
			const subscription = await runtime.transport.subscribe({
				connectUrl: '/notes/connect',
				managerKey: 'notes',
				scope: 'client-scope',
				signal: abort.signal,
				getCursor: () => cursor,
				onEnvelope() {},
				onReconnect() {
					catchUpHydrations += 1;
				}
			});
			expect(subscription.isOk()).toBe(true);
			const initialRegistrations = connectRequests.length;
			cursor = 'cursor-2';
			streamControllers[0]?.close();
			await vi.advanceTimersByTimeAsync(1_000);
			await waitFor(() => streamRequests === 2 && connectRequests.length > initialRegistrations);
			expect(catchUpHydrations).toBe(1);
			expect(streamTransportIds[1]).toBe(streamTransportIds[0]);
			expect(new URL(connectRequests.at(-1)?.url ?? '').searchParams.get('after')).toBe('cursor-2');

			if (subscription.isOk()) {
				subscription.value();
			}
		} finally {
			runtime.dispose();
		}
	});
});

describe('browser runtime registration order', () => {
	function subscribeTo(runtime: ReturnType<typeof createRuntime>, name: string, onReconnect?: () => void) {
		return runtime.transport.subscribe({
			connectUrl: `/${name}/connect`,
			managerKey: name,
			scope: `${name}-client-scope`,
			signal: new AbortController().signal,
			onEnvelope() {},
			onReconnect
		});
	}

	it('registers logical subscriptions only after the shared stream opens and does not re-send them', async () => {
		vi.useFakeTimers();
		const order: string[] = [];
		const streamOpened = new Deferred();
		let hydrations = 0;
		const fetchImpl: typeof fetch = async (input, init) => {
			const request = toRequest(input, init);
			if (request.url.endsWith('/api/sync-resource/stream')) {
				order.push('stream');
				await streamOpened.promise;
				return sseResponse();
			}
			order.push(new URL(request.url).pathname);
			return connectResponse(`${new URL(request.url).pathname}:scope`);
		};
		const runtime = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: fetchImpl,
			createId: (prefix) => `${prefix}-gate`
		});
		try {
			const subscriptions = Promise.all([
				subscribeTo(runtime, 'notes', () => (hydrations += 1)),
				subscribeTo(runtime, 'tasks', () => (hydrations += 1))
			]);
			await waitFor(() => order.length > 0);
			await vi.advanceTimersByTimeAsync(1_000);
			expect(order).toEqual(['stream']);
			streamOpened.resolve();
			const results = await subscriptions;
			expect(results.every((result) => result.isOk())).toBe(true);
			expect(order).toEqual(['stream', '/notes/connect', '/tasks/connect']);
			expect(hydrations).toBe(0);
		} finally {
			runtime.dispose();
		}
	});

	it('still registers when the first stream attempt fails, then re-registers and hydrates once it opens', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		let streamRequests = 0;
		let connects = 0;
		let hydrations = 0;
		const fetchImpl: typeof fetch = async (input, init) => {
			const request = toRequest(input, init);
			if (request.url.endsWith('/api/sync-resource/stream')) {
				streamRequests += 1;
				return streamRequests === 1 ? new Response('busy', { status: 429 }) : sseResponse();
			}
			connects += 1;
			return connectResponse('notes:scope');
		};
		const runtime = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: fetchImpl,
			createId: (prefix) => `${prefix}-failed`
		});
		try {
			const subscription = await subscribeTo(runtime, 'notes', () => (hydrations += 1));
			expect(subscription.isOk()).toBe(true);
			expect(connects).toBe(1);
			await vi.advanceTimersByTimeAsync(1_000);
			await waitFor(() => streamRequests === 2 && connects === 2);
			expect(hydrations).toBe(1);
		} finally {
			runtime.dispose();
		}
	});

	it('keeps refreshing the localStorage owner record while a tab without Web Locks owns the stream', async () => {
		const setItem = vi.fn();
		vi.stubGlobal('window', {
			addEventListener() {},
			removeEventListener() {},
			localStorage: { getItem: () => null, setItem }
		});
		vi.stubGlobal('navigator', {});
		vi.useFakeTimers();
		const fetchImpl: typeof fetch = async (input, init) =>
			toRequest(input, init).url.endsWith('/api/sync-resource/stream')
				? sseResponse()
				: connectResponse('notes:scope');
		const runtime = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: fetchImpl,
			createId: (prefix) => `${prefix}-storage-owner`
		});
		try {
			expect((await subscribeTo(runtime, 'notes')).isOk()).toBe(true);
			const writes = () => setItem.mock.calls.filter(([key]) => key === 'sync-resource:owner').length;
			expect(writes()).toBe(1);
			await vi.advanceTimersByTimeAsync(3000);
			expect(writes()).toBe(2);
		} finally {
			runtime.dispose();
			vi.unstubAllGlobals();
		}
	});

	describe('transport id per stream owner', () => {
		const STORAGE_KEY = 'sync-resource:transport-id';

		afterEach(() => {
			vi.unstubAllGlobals();
		});

		function browserStorage(initialTransportId?: string) {
			const items: Record<string, string> = initialTransportId ? { [STORAGE_KEY]: initialTransportId } : {};
			return {
				items,
				window: {
					addEventListener() {},
					removeEventListener() {},
					localStorage: {
						getItem: (key: string) => items[key] ?? null,
						setItem: (key: string, value: string) => {
							items[key] = value;
						}
					}
				}
			};
		}

		function recordingFetch(streamIds: string[], connectIds: string[]) {
			const fetchImpl: typeof fetch = async (input, init) => {
				const request = toRequest(input, init);
				const transportId = request.headers.get('x-sync-transport-id') ?? '';
				if (request.url.endsWith('/api/sync-resource/stream')) {
					streamIds.push(transportId);
					return sseResponse();
				}
				if (new URL(request.url).pathname === '/api/sync-resource/release') {
					return Response.json({ results: [] });
				}
				connectIds.push(transportId);
				return connectResponse('notes:scope');
			};
			return fetchImpl;
		}

		function idFactory() {
			let index = 0;
			return (prefix: string) => `${prefix}-${(index += 1)}`;
		}

		it('gives browsers that share stored state different stream ids', async () => {
			const browsers = [browserStorage('stored-shared'), browserStorage('stored-shared')];
			const streamIds: string[][] = [[], []];
			const runtimes: ReturnType<typeof createRuntime>[] = [];
			try {
				for (const [index, browser] of browsers.entries()) {
					vi.stubGlobal('window', browser.window);
					vi.stubGlobal('navigator', { locks: lockManager() });
					const runtime = createRuntime({
						batchConnect: false,
						cache: noopCache,
						fetch: recordingFetch(streamIds[index] ?? [], []),
						createId: (prefix) => `${prefix}-browser${index}`
					});
					runtimes.push(runtime);
					expect((await subscribeTo(runtime, 'notes')).isOk()).toBe(true);
				}
				expect(streamIds[0]).toEqual(['transport-browser0']);
				expect(streamIds[1]).toEqual(['transport-browser1']);
				expect(browsers.map((browser) => browser.items[STORAGE_KEY])).toEqual([
					'transport-browser0',
					'transport-browser1'
				]);
			} finally {
				for (const runtime of runtimes) {
					runtime.dispose();
				}
			}
		});

		it('mints a new id when a tab that lost stream ownership acquires it again', async () => {
			const browser = browserStorage();
			vi.stubGlobal('window', browser.window);
			vi.stubGlobal('navigator', { locks: lockManager() });
			const streamIds: string[] = [];
			const runtime = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: recordingFetch(streamIds, []),
				createId: idFactory()
			});
			try {
				const first = await subscribeTo(runtime, 'notes');
				if (first.isOk()) {
					first.value();
				}
				await waitFor(() => streamIds.length === 1);
				expect((await subscribeTo(runtime, 'notes')).isOk()).toBe(true);
				await waitFor(() => streamIds.length === 2);
				expect(new Set(streamIds).size).toBe(2);
				expect(browser.items[STORAGE_KEY]).toBe(streamIds[1]);
			} finally {
				runtime.dispose();
			}
		});

		it('releases the stream lock when the stream request aborts its only subscriber as it starts', async () => {
			const browser = browserStorage();
			vi.stubGlobal('window', browser.window);
			vi.stubGlobal('navigator', { locks: lockManager() });
			const streamIds: string[] = [];
			const recorded = recordingFetch(streamIds, []);
			const first = new AbortController();
			const runtime = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: (input, init) => {
					first.abort();
					return recorded(input, init);
				},
				createId: idFactory()
			});
			try {
				const aborted = await runtime.transport.subscribe({
					connectUrl: '/notes/connect',
					managerKey: 'notes',
					scope: 'notes-client-scope',
					signal: first.signal,
					onEnvelope() {}
				});
				expect(aborted.isErr() && aborted.error.code).toBe('aborted');
				expect((await subscribeTo(runtime, 'notes')).isOk()).toBe(true);
				await waitFor(() => streamIds.length === 2);
			} finally {
				runtime.dispose();
			}
		});

		// What aborts the subscriber while subscribe() is admitting it, before anything is installed. The option getter
		// is defined on the object itself: a spread would run it early.
		const admissionAborts: [
			string,
			(abort: AbortController) => { createId?: (prefix: string) => string; options?: object }
		][] = [
			[
				'createId',
				(abort) => ({
					createId: (prefix) => {
						if (prefix === 'subscription') {
							abort.abort();
						}
						return `${prefix}-i1`;
					}
				})
			],
			[
				'getCursor',
				(abort) => ({
					options: {
						getCursor: () => {
							abort.abort();
							return 'c0';
						}
					}
				})
			],
			[
				'reading an option',
				(abort) => ({
					options: Object.defineProperty({}, 'onRegistered', {
						enumerable: true,
						get() {
							abort.abort();
							return undefined;
						}
					})
				})
			]
		];

		it.each(admissionAborts)(
			'answers aborted, installs nothing and starts nothing when %s aborts the subscriber signal',
			async (_name, cause) => {
				const connectUrls: string[] = [];
				const streams: ReadableStreamDefaultController<Uint8Array>[] = [];
				const fetchImpl: typeof fetch = async (input, init) => {
					const request = toRequest(input, init);
					if (request.url.endsWith('/api/sync-resource/stream')) {
						return sseResponse((controller) => streams.push(controller));
					}
					connectUrls.push(request.url);
					return connectResponse('notes:scope');
				};
				const abort = new AbortController();
				const { createId, options } = cause(abort);
				const runtime = createRuntime({ batchConnect: false, cache: noopCache, fetch: fetchImpl, createId });
				const first: SyncEnvelope[] = [];
				const subscribeOptions = Object.defineProperties(
					{
						connectUrl: '/notes/connect',
						managerKey: 'notes',
						scope: 'notes-client-scope',
						signal: abort.signal,
						onEnvelope: (envelope: SyncEnvelope) => first.push(envelope)
					},
					Object.getOwnPropertyDescriptors(options ?? {})
				);
				try {
					const aborted = await runtime.transport.subscribe(subscribeOptions);
					await nextMacrotask();
					expect({
						code: aborted.isErr() ? aborted.error.code : 'ok',
						connectUrls,
						streams: streams.length
					}).toEqual({
						code: 'aborted',
						connectUrls: [],
						streams: 0
					});

					const received: SyncEnvelope[] = [];
					const later = await runtime.transport.subscribe({
						connectUrl: '/notes/connect',
						managerKey: 'notes',
						scope: 'notes-client-scope',
						signal: new AbortController().signal,
						onEnvelope: (envelope) => received.push(envelope)
					});
					expect(later.isOk()).toBe(true);
					expect(connectUrls).toHaveLength(1);
					await waitFor(() => streams.length === 1);
					streams[0]?.enqueue(
						encodeSseFrame('sync', {
							managerKey: 'notes',
							scope: 'notes:scope',
							cursor: 'live-1',
							changes: []
						})
					);
					await waitFor(() => received.length === 1);
					expect(first).toEqual([]);
				} finally {
					runtime.dispose();
				}
			}
		);

		it.each([false, true])(
			'sends no connect request when getCursor aborts the signal as the registration is built (batched: %s)',
			async (batchConnect) => {
				const requests: string[] = [];
				const fetchImpl: typeof fetch = async (input, init) => {
					const request = toRequest(input, init);
					if (request.url.endsWith('/api/sync-resource/stream')) {
						return sseResponse();
					}
					requests.push(request.url);
					return connectResponse('notes:scope');
				};
				const runtime = createRuntime({ batchConnect, cache: noopCache, fetch: fetchImpl });
				const abort = new AbortController();
				let calls = 0;
				try {
					const aborted = await runtime.transport.subscribe({
						connectUrl: '/notes/connect',
						managerKey: 'notes',
						scope: 'notes-client-scope',
						signal: abort.signal,
						getCursor: () => {
							// The first call is admission; the second builds the registration.
							calls += 1;
							if (calls === 2) {
								abort.abort();
							}
							return 'c0';
						},
						onEnvelope() {}
					});
					await nextMacrotask();
					expect({ code: aborted.isErr() ? aborted.error.code : 'ok', calls, requests }).toEqual({
						code: 'aborted',
						calls: 2,
						requests: []
					});
				} finally {
					runtime.dispose();
				}
			}
		);

		it.each([
			['without Web Locks', {}],
			['with Web Locks', { locks: lockManager() }]
		])(
			'publishes no transport id and starts no stream when createId ends the subscription (%s)',
			async (_name, navigatorStub) => {
				const browser = browserStorage();
				vi.stubGlobal('window', browser.window);
				vi.stubGlobal('navigator', navigatorStub);
				const streamIds: string[] = [];
				const abort = new AbortController();
				let ready = false;
				const runtime = createRuntime({
					batchConnect: false,
					cache: noopCache,
					fetch: recordingFetch(streamIds, []),
					createId: (prefix) => {
						if (ready && prefix === 'transport') {
							abort.abort();
						}
						return `${prefix}-abandoned`;
					}
				});
				ready = true;
				try {
					const aborted = await runtime.transport.subscribe({
						connectUrl: '/notes/connect',
						managerKey: 'notes',
						scope: 'notes-client-scope',
						signal: abort.signal,
						onEnvelope() {}
					});
					await nextMacrotask();
					expect({
						code: aborted.isErr() ? aborted.error.code : 'ok',
						stored: browser.items,
						streamIds
					}).toEqual({
						code: 'aborted',
						stored: {},
						streamIds: []
					});
				} finally {
					runtime.dispose();
				}
			}
		);

		it('starts nothing when Web Locks reject after the last subscriber left', async () => {
			const browser = browserStorage();
			vi.stubGlobal('window', browser.window);
			const rejection = new Deferred<void>();
			vi.stubGlobal('navigator', { locks: { request: () => rejection.promise } });
			const streamIds: string[] = [];
			const abort = new AbortController();
			const runtime = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: recordingFetch(streamIds, []),
				createId: idFactory()
			});
			try {
				const pending = runtime.transport.subscribe({
					connectUrl: '/notes/connect',
					managerKey: 'notes',
					scope: 'notes-client-scope',
					signal: abort.signal,
					onEnvelope() {}
				});
				abort.abort();
				expect((await pending).isErr()).toBe(true);

				rejection.reject(new Error('Web Locks are unavailable.'));
				await nextMacrotask();
				expect({ stored: browser.items, streamIds }).toEqual({ stored: {}, streamIds: [] });
			} finally {
				runtime.dispose();
			}
		});

		it('lets an abandoned ifAvailable lock request that answers no lock act on nothing of its successor', async () => {
			vi.useFakeTimers();
			vi.stubGlobal('window', { addEventListener() {}, removeEventListener() {}, localStorage: undefined });
			const lockRequests: { readonly ifAvailable: boolean; readonly answer: (lock: object | null) => void }[] =
				[];
			vi.stubGlobal('navigator', {
				locks: {
					request: (_name: string, ...rest: unknown[]) =>
						new Promise<void>((resolve) => {
							const callback = rest.at(-1) as (lock: object | null) => Promise<void> | undefined;
							lockRequests.push({
								ifAvailable: typeof rest[0] === 'object',
								answer: (lock) => resolve(callback(lock))
							});
						})
				}
			});
			const streamIds: string[] = [];
			const connectIds: string[] = [];
			const runtime = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: recordingFetch(streamIds, connectIds),
				createId: idFactory()
			});
			try {
				const abandoned = new AbortController();
				const pending = runtime.transport.subscribe({
					connectUrl: '/notes/connect',
					managerKey: 'notes',
					scope: 'notes-client-scope',
					signal: abandoned.signal,
					onEnvelope() {}
				});
				abandoned.abort();
				expect((await pending).isErr()).toBe(true);
				const successor = subscribeTo(runtime, 'notes');
				await vi.advanceTimersByTimeAsync(0);
				expect(lockRequests.map((request) => request.ifAvailable)).toEqual([true, true]);

				// The first request answers late: this tab no longer wants its lock, and the successor's gate is not its.
				lockRequests[0]?.answer(null);
				await vi.advanceTimersByTimeAsync(0);
				expect({ locks: lockRequests.length, connects: connectIds.length }).toEqual({ locks: 2, connects: 0 });

				lockRequests[1]?.answer({});
				expect((await successor).isOk()).toBe(true);
				expect({ streams: streamIds.length, connects: connectIds.length }).toEqual({ streams: 1, connects: 1 });
			} finally {
				runtime.dispose();
				vi.unstubAllGlobals();
			}
		});

		it('lets an onReconnect that ends the stream attempt keep the old response from settling the next attempt, from calling the successor, and from staying open', async () => {
			vi.useFakeTimers();
			vi.spyOn(Math, 'random').mockReturnValue(0.5);
			const streams: Deferred<Response>[] = [];
			const streamControllers: ReadableStreamDefaultController<Uint8Array>[] = [];
			const connects: string[] = [];
			const fetchImpl: typeof fetch = async (input, init) => {
				const request = toRequest(input, init);
				if (request.url.endsWith('/api/sync-resource/stream')) {
					const response = new Deferred<Response>();
					streams.push(response);
					return response.promise;
				}
				if (new URL(request.url).pathname.endsWith('/connect')) {
					connects.push(request.url);
				}
				return connectResponse('notes:scope');
			};
			const runtime = createRuntime({ batchConnect: false, cache: noopCache, fetch: fetchImpl });
			const open = (index: number) =>
				streams[index]?.resolve(sseResponse((controller) => streamControllers.push(controller)));
			try {
				const first = new AbortController();
				let replaced: ReturnType<typeof subscribeTo> | undefined;
				let successorReconnects = 0;
				let oldBodyCancelled = 0;
				const subscription = runtime.transport.subscribe({
					connectUrl: '/notes/connect',
					managerKey: 'notes',
					scope: 'notes-client-scope',
					signal: first.signal,
					onEnvelope() {},
					// The reconnect callback ends the only subscription, which ends the attempt, and subscribes again.
					onReconnect() {
						first.abort();
						replaced ??= subscribeTo(runtime, 'tasks', () => {
							successorReconnects += 1;
						});
					}
				});
				await waitFor(() => streams.length === 1);
				open(0);
				expect((await subscription).isOk()).toBe(true);
				streamControllers[0]?.close();
				await vi.advanceTimersByTimeAsync(1000);
				await waitFor(() => streams.length === 2);
				const connectsBefore = connects.length;
				// The fetch ignores the abort: only the transport can end this response.
				streams[1]?.resolve(
					new Response(
						new ReadableStream<Uint8Array>({
							cancel() {
								oldBodyCancelled += 1;
							}
						}),
						{ headers: { 'content-type': 'text/event-stream' } }
					)
				);
				await vi.advanceTimersByTimeAsync(0);
				expect({ successorReconnects, oldBodyCancelled }).toEqual({
					successorReconnects: 0,
					oldBodyCancelled: 1
				});

				// The old response must not open the gate of the attempt that replaced it: its stream is still unanswered.
				expect(streams).toHaveLength(3);
				expect(connects.length - connectsBefore).toBe(0);
				open(2);
				expect((await replaced)?.isOk()).toBe(true);
				expect(connects.length - connectsBefore).toBe(1);
				expect(successorReconnects).toBe(0);
			} finally {
				runtime.dispose();
			}
		});

		it('starts no owner heartbeat when createId aborts the subscriber while the tab takes stream ownership', async () => {
			vi.useFakeTimers();
			const setItem = vi.fn();
			vi.stubGlobal('window', {
				addEventListener() {},
				removeEventListener() {},
				localStorage: { getItem: () => null, setItem }
			});
			vi.stubGlobal('navigator', {});
			const abort = new AbortController();
			let runtimeReady = false;
			const runtime = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: async (input, init) =>
					toRequest(input, init).url.endsWith('/api/sync-resource/stream')
						? sseResponse()
						: connectResponse('notes:scope'),
				createId: (prefix) => {
					if (runtimeReady && prefix === 'transport') {
						abort.abort();
					}
					return `${prefix}-heartbeat`;
				}
			});
			runtimeReady = true;
			try {
				const aborted = await runtime.transport.subscribe({
					connectUrl: '/notes/connect',
					managerKey: 'notes',
					scope: 'notes-client-scope',
					signal: abort.signal,
					onEnvelope() {}
				});
				const ownerWrites = () => setItem.mock.calls.filter(([key]) => key === 'sync-resource:owner').length;
				const writesAfterAbort = ownerWrites();
				await vi.advanceTimersByTimeAsync(3000);
				expect({
					code: aborted.isErr() ? aborted.error.code : 'ok',
					writesAfterAbort,
					writesLater: ownerWrites()
				}).toEqual({ code: 'aborted', writesAfterAbort: 0, writesLater: 0 });
			} finally {
				runtime.dispose();
				vi.unstubAllGlobals();
			}
		});

		it('registers followers with the current stream owner id and re-registers a successor that takes over without hydrating', async () => {
			const browser = browserStorage();
			vi.stubGlobal('window', browser.window);
			vi.stubGlobal('navigator', { locks: lockManager() });
			vi.stubGlobal('BroadcastChannel', LoopbackBroadcastChannel);
			const createId = idFactory();
			const ownerStreams: string[] = [];
			const successorStreams: string[] = [];
			const followerConnects: string[] = [];
			const successorConnects: string[] = [];
			let successorHydrations = 0;
			const owner = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: recordingFetch(ownerStreams, []),
				createId
			});
			const successor = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: recordingFetch(successorStreams, successorConnects),
				createId
			});
			const follower = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: recordingFetch([], followerConnects),
				createId
			});
			try {
				expect((await subscribeTo(owner, 'notes')).isOk()).toBe(true);
				expect((await subscribeTo(successor, 'notes', () => (successorHydrations += 1))).isOk()).toBe(true);
				expect((await subscribeTo(follower, 'notes')).isOk()).toBe(true);
				expect(followerConnects).toEqual([ownerStreams[0]]);

				owner.dispose();
				await waitFor(() => successorStreams.length === 1 && followerConnects.length === 2);
				expect(successorStreams[0]).not.toBe(ownerStreams[0]);
				expect(followerConnects[1]).toBe(successorStreams[0]);
				expect(successorConnects).toEqual([ownerStreams[0], successorStreams[0]]);
				expect(successorHydrations).toBe(0);
			} finally {
				owner.dispose();
				successor.dispose();
				follower.dispose();
			}
		});
	});

	describe('with Web Locks ownership', () => {
		afterEach(() => {
			vi.unstubAllGlobals();
		});

		function stubBrowser(options: { readonly granted: boolean }) {
			const request = vi.fn(
				(_name: string, ...rest: unknown[]) =>
					new Promise<void>((resolve) => {
						const callback = rest.at(-1) as (lock: object | null) => Promise<void>;
						const ifAvailable = typeof rest[0] === 'object';
						if (ifAvailable) {
							callback(options.granted ? {} : null).then(resolve);
						}
					})
			);
			vi.stubGlobal('window', { addEventListener() {}, removeEventListener() {}, localStorage: undefined });
			vi.stubGlobal('navigator', { locks: { request } });
		}

		it('registers after the stream opens when the tab owns the Web Lock', async () => {
			vi.useFakeTimers();
			stubBrowser({ granted: true });
			const order: string[] = [];
			const streamOpened = new Deferred();
			const fetchImpl: typeof fetch = async (input, init) => {
				const request = toRequest(input, init);
				if (request.url.endsWith('/api/sync-resource/stream')) {
					order.push('stream');
					await streamOpened.promise;
					return sseResponse();
				}
				order.push('connect');
				return connectResponse('notes:scope');
			};
			const runtime = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: fetchImpl,
				createId: (prefix) => `${prefix}-owner`
			});
			try {
				const subscription = subscribeTo(runtime, 'notes');
				await waitFor(() => order.length > 0);
				await vi.advanceTimersByTimeAsync(1_000);
				expect(order).toEqual(['stream']);
				streamOpened.resolve();
				expect((await subscription).isOk()).toBe(true);
				expect(order).toEqual(['stream', 'connect']);
			} finally {
				runtime.dispose();
			}
		});

		it('does not write a localStorage owner record while the tab holds the Web Lock', async () => {
			stubBrowser({ granted: true });
			const setItem = vi.fn();
			vi.stubGlobal('window', {
				addEventListener() {},
				removeEventListener() {},
				localStorage: { getItem: () => null, setItem }
			});
			vi.useFakeTimers();
			const fetchImpl: typeof fetch = async (input, init) =>
				toRequest(input, init).url.endsWith('/api/sync-resource/stream')
					? sseResponse()
					: connectResponse('notes:scope');
			const runtime = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: fetchImpl,
				createId: (prefix) => `${prefix}-lock-owner`
			});
			try {
				expect((await subscribeTo(runtime, 'notes')).isOk()).toBe(true);
				await vi.advanceTimersByTimeAsync(30_000);
				expect(setItem).not.toHaveBeenCalledWith('sync-resource:owner', expect.anything());
			} finally {
				runtime.dispose();
			}
		});

		it('does not wait for a stream the follower tab will never open', async () => {
			stubBrowser({ granted: false });
			let streamRequests = 0;
			let connects = 0;
			const fetchImpl: typeof fetch = async (input, init) => {
				const request = toRequest(input, init);
				if (request.url.endsWith('/api/sync-resource/stream')) {
					streamRequests += 1;
					return sseResponse();
				}
				connects += 1;
				return connectResponse('notes:scope');
			};
			const runtime = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: fetchImpl,
				createId: (prefix) => `${prefix}-follower`
			});
			try {
				const subscription = await subscribeTo(runtime, 'notes');
				expect(subscription.isOk()).toBe(true);
				expect(connects).toBe(1);
				expect(streamRequests).toBe(0);
			} finally {
				runtime.dispose();
			}
		});

		it('relays every envelope the owner tab receives, chunked or not, to a follower tab', async () => {
			vi.stubGlobal('window', { addEventListener() {}, removeEventListener() {}, localStorage: undefined });
			vi.stubGlobal('navigator', { locks: lockManager() });
			vi.stubGlobal('BroadcastChannel', LoopbackBroadcastChannel);
			LoopbackBroadcastChannel.posted.length = 0;
			const streams: ReadableStreamDefaultController<Uint8Array>[] = [];
			const fetchImpl: typeof fetch = async (input, init) =>
				toRequest(input, init).url.endsWith('/api/sync-resource/stream')
					? sseResponse((controller) => streams.push(controller))
					: connectResponse('notes:scope');
			const owner = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: fetchImpl,
				createId: (p) => `${p}-owner`
			});
			const follower = createRuntime({
				batchConnect: false,
				cache: noopCache,
				fetch: fetchImpl,
				createId: (p) => `${p}-follower`
			});
			const ownerReceived: SyncEnvelope[] = [];
			const followerReceived: SyncEnvelope[] = [];
			const subscribe = (runtime: ReturnType<typeof createRuntime>, received: SyncEnvelope[]) =>
				runtime.transport.subscribe({
					connectUrl: '/notes/connect',
					managerKey: 'notes',
					scope: 'notes-client-scope',
					signal: new AbortController().signal,
					onEnvelope: (envelope) => received.push(envelope)
				});
			try {
				expect((await subscribe(owner, ownerReceived)).isOk()).toBe(true);
				expect((await subscribe(follower, followerReceived)).isOk()).toBe(true);
				expect(streams).toHaveLength(1);

				const sent = Array.from({ length: 4 }, (_, index): SyncEnvelope => ({
					managerKey: 'notes',
					scope: 'notes:scope',
					cursor: `cursor-${index}`,
					changes: [
						{
							type: 'itemAdded',
							id: `note-${index}`,
							value: { id: `note-${index}`, title: 'é😀'.repeat(index === 3 ? 50_000 : 1) }
						}
					]
				}));
				const chunked = encodeSyncEnvelopeSseFrames(sent[3] as SyncEnvelope, MAX_CHUNKED_SYNC_BYTES);
				expect(chunked?.length).toBeGreaterThan(1);
				for (const envelope of sent.slice(0, 3)) {
					streams[0]?.enqueue(encodeSseFrame('sync', envelope));
				}
				for (const frame of chunked ?? []) {
					streams[0]?.enqueue(frame);
				}
				await waitFor(() => followerReceived.length === sent.length);
				expect(ownerReceived).toEqual(sent);
				expect(followerReceived).toEqual(sent);
				const relayed = LoopbackBroadcastChannel.posted.filter(({ data }) => typeof data === 'string');
				expect(relayed.map(({ name, data }) => [name, data])).toEqual(
					sent.map((envelope) => ['sync-resource:v2:transport', JSON.stringify(envelope)])
				);
			} finally {
				owner.dispose();
				follower.dispose();
			}
		});
	});
});

describe('a stream attempt owns its response', () => {
	it('cancels the body of a response that arrives after its attempt ended, and leaves the current attempt alone', async () => {
		const responses: Deferred<Response>[] = [];
		let connects = 0;
		let staleBodyCancelled = 0;
		// A custom fetch that ignores its abort signal.
		const fetchImpl: typeof fetch = (input, init) => {
			if (toRequest(input, init).url.endsWith('/api/sync-resource/stream')) {
				const response = new Deferred<Response>();
				responses.push(response);
				return response.promise;
			}
			connects += 1;
			return Promise.resolve(connectResponse('notes:scope'));
		};
		const runtime = createRuntime({ batchConnect: false, cache: noopCache, fetch: fetchImpl });
		const subscribeWith = (signal: AbortSignal) =>
			runtime.transport.subscribe({
				connectUrl: '/notes/connect',
				managerKey: 'notes',
				scope: 'notes-client-scope',
				signal,
				onEnvelope() {}
			});
		try {
			const firstAbort = new AbortController();
			const first = subscribeWith(firstAbort.signal);
			await waitFor(() => responses.length === 1);
			firstAbort.abort();
			expect((await first).isErr()).toBe(true);
			const second = subscribeWith(new AbortController().signal);
			await waitFor(() => responses.length === 2);

			responses[0]?.resolve(
				new Response(
					new ReadableStream<Uint8Array>({
						cancel() {
							staleBodyCancelled += 1;
						}
					}),
					{ headers: { 'content-type': 'text/event-stream' } }
				)
			);
			await nextMacrotask();
			// The current attempt's registration still waits for its own stream.
			expect({ connects, staleBodyCancelled }).toEqual({ connects: 0, staleBodyCancelled: 1 });

			responses[1]?.resolve(sseResponse());
			expect((await second).isOk()).toBe(true);
			expect(connects).toBe(1);
		} finally {
			runtime.dispose();
		}
	});

	it('cancels the body of a stream that ends on an unusable frame, whether or not its fetch honours abort', async () => {
		let cancelled = 0;
		const reader = new ReadableStream<Uint8Array>({
			start(controller) {
				controller.enqueue(new TextEncoder().encode('event: sync\ndata: {not json\n\n'));
			},
			cancel() {
				cancelled += 1;
			}
		}).getReader();
		let terminalFailures = 0;
		await readSseStream(
			reader,
			new AbortController().signal,
			() => {},
			() => {
				terminalFailures += 1;
			}
		);

		expect({ cancelled, terminalFailures }).toEqual({ cancelled: 1, terminalFailures: 1 });
	});
});

describe('heads relayed to follower tabs', () => {
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it('relays the head the owner tab receives, and a follower tab can then request a replay with its own /connect', async () => {
		vi.stubGlobal('window', { addEventListener() {}, removeEventListener() {}, localStorage: undefined });
		vi.stubGlobal('navigator', { locks: lockManager() });
		vi.stubGlobal('BroadcastChannel', LoopbackBroadcastChannel);
		LoopbackBroadcastChannel.posted.length = 0;
		const streams: ReadableStreamDefaultController<Uint8Array>[] = [];
		const ownerConnects: string[] = [];
		const followerConnects: string[] = [];
		const recordingFetch =
			(connects: string[]): typeof fetch =>
			async (input, init) => {
				const request = toRequest(input, init);
				if (request.url.endsWith('/api/sync-resource/stream')) {
					return new Response(
						new ReadableStream<Uint8Array>({ start: (controller) => streams.push(controller) }),
						{
							headers: { 'content-type': 'text/event-stream' }
						}
					);
				}
				connects.push(new URL(request.url).searchParams.get('after') ?? '');
				return Response.json({ isOk: true, isError: false, value: { scope: 'notes:scope' } });
			};
		const owner = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: recordingFetch(ownerConnects),
			createId: (prefix) => `${prefix}-owner`
		});
		const follower = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: recordingFetch(followerConnects),
			createId: (prefix) => `${prefix}-follower`
		});
		const identity = { connectUrl: '/notes/connect', managerKey: 'notes', scope: 'notes-client-scope' };
		const ownerHeads: unknown[] = [];
		const followerHeads: unknown[] = [];
		const subscribe = (runtime: ReturnType<typeof createRuntime>, heads: unknown[]) =>
			runtime.transport.subscribe({
				...identity,
				signal: new AbortController().signal,
				getCursor: () => 'c2',
				getPosition: () => ['e', 2],
				onEnvelope() {},
				onHead: (pos) => heads.push(pos)
			});
		try {
			expect((await subscribe(owner, ownerHeads)).isOk()).toBe(true);
			expect((await subscribe(follower, followerHeads)).isOk()).toBe(true);

			streams[0]?.enqueue(encodeSseFrame('head', { managerKey: 'notes', scope: 'notes:scope', pos: ['e', 5] }));
			await waitFor(() => followerHeads.length === 1);
			expect({ ownerHeads, followerHeads }).toEqual({ ownerHeads: [['e', 5]], followerHeads: [['e', 5]] });

			follower.transport.requestReplay?.(identity);
			await waitFor(() => followerConnects.length === 2);
			expect(followerConnects).toEqual(['c2', 'c2']);
		} finally {
			owner.dispose();
			follower.dispose();
		}
	});

	it('keeps the head that reaches a follower tab during its failed registration until the retry is confirmed', async () => {
		vi.useFakeTimers();
		vi.spyOn(Math, 'random').mockReturnValue(0.5);
		vi.stubGlobal('window', { addEventListener() {}, removeEventListener() {}, localStorage: undefined });
		vi.stubGlobal('navigator', { locks: lockManager() });
		vi.stubGlobal('BroadcastChannel', LoopbackBroadcastChannel);
		const streams: ReadableStreamDefaultController<Uint8Array>[] = [];
		const followerConnects: Deferred<Response>[] = [];
		const stream = () =>
			new Response(new ReadableStream<Uint8Array>({ start: (controller) => streams.push(controller) }), {
				headers: { 'content-type': 'text/event-stream' }
			});
		const confirmed = () => Response.json({ isOk: true, isError: false, value: { scope: 'notes:scope' } });
		const owner = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: async (input, init) =>
				toRequest(input, init).url.endsWith('/api/sync-resource/stream') ? stream() : confirmed(),
			createId: (prefix) => `${prefix}-owner`
		});
		const follower = createRuntime({
			batchConnect: false,
			cache: noopCache,
			fetch: async (input, init) => {
				const response = new Deferred<Response>();
				followerConnects.push(response);
				return toRequest(input, init).url.endsWith('/api/sync-resource/stream') ? stream() : response.promise;
			},
			createId: (prefix) => `${prefix}-follower`
		});
		const identity = { connectUrl: '/notes/connect', managerKey: 'notes', scope: 'notes-client-scope' };
		const heads: unknown[] = [];
		try {
			expect(
				(
					await owner.transport.subscribe({
						...identity,
						signal: new AbortController().signal,
						onEnvelope() {}
					})
				).isOk()
			).toBe(true);
			const subscription = follower.transport.subscribe({
				...identity,
				signal: new AbortController().signal,
				onEnvelope() {},
				onHead: (pos) => heads.push(pos)
			});
			await waitFor(() => followerConnects.length === 1);
			streams[0]?.enqueue(encodeSseFrame('head', { managerKey: 'notes', scope: 'notes:scope', pos: ['e', 5] }));
			await vi.advanceTimersByTimeAsync(0);
			followerConnects[0]?.resolve(new Response('unavailable', { status: 503 }));
			expect((await subscription).isErr()).toBe(true);
			await vi.advanceTimersByTimeAsync(1000);
			await waitFor(() => followerConnects.length === 2);
			followerConnects[1]?.resolve(confirmed());
			await vi.advanceTimersByTimeAsync(0);

			expect(heads).toEqual([['e', 5]]);
		} finally {
			owner.dispose();
			follower.dispose();
		}
	});
});

// One lock universe per browser: the first requester owns it, later requesters queue until it is released.
function lockManager() {
	let held = false;
	const waiting: (() => void)[] = [];
	const run = (callback: (lock: object | null) => Promise<void>) => {
		held = true;
		return callback({}).finally(() => {
			held = false;
			waiting.shift()?.();
		});
	};
	return {
		request(_name: string, ...rest: unknown[]): Promise<void> {
			const callback = rest.at(-1) as (lock: object | null) => Promise<void>;
			if (!held) {
				return run(callback);
			}
			if (typeof rest[0] === 'object') {
				return callback(null);
			}
			return new Promise<void>((resolve) => waiting.push(() => resolve(run(callback))));
		}
	};
}

// The envelope as a two-chunk set, split in the middle of its JSON.
function chunkSet(id: string, envelope: SyncEnvelope): Uint8Array[] {
	const json = JSON.stringify(envelope);
	const middle = Math.floor(json.length / 2);
	const totalBytes = new TextEncoder().encode(json).byteLength;
	return [json.slice(0, middle), json.slice(middle)].map((data, index) =>
		encodeSseFrame('sync-chunk', { type: 'sync-chunk', id, index, total: 2, totalBytes, data })
	);
}

function toRequest(input: URL | RequestInfo, init?: RequestInit): Request {
	return new Request(input instanceof Request ? input : new URL(String(input), 'http://sync.test'), init);
}

class LoopbackBroadcastChannel {
	private static readonly open = new Set<LoopbackBroadcastChannel>();
	static readonly posted: { readonly name: string; readonly data: unknown }[] = [];
	onmessage: ((message: { readonly data: unknown }) => void) | null = null;

	private readonly name: string;

	constructor(name: string) {
		this.name = name;
		LoopbackBroadcastChannel.open.add(this);
	}

	postMessage(data: unknown): void {
		LoopbackBroadcastChannel.posted.push({ name: this.name, data });
		const copy = structuredClone(data);
		for (const peer of LoopbackBroadcastChannel.open) {
			if (peer !== this && peer.name === this.name) {
				queueMicrotask(() => peer.onmessage?.({ data: copy }));
			}
		}
	}

	close(): void {
		LoopbackBroadcastChannel.open.delete(this);
	}
}
