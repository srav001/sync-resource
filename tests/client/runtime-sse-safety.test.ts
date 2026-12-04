import { describe, expect, it } from 'vite-plus/test';

import { readSseStream } from '../../src/client/runtime.ts';
import type { SyncEnvelope } from '../../src/shared/protocol.ts';
import { encodeSseFrame, MAX_SSE_FRAME_BYTES } from '../../src/shared/sse.ts';
import { waitFor } from '../fixtures/async.ts';

const textEncoder = new TextEncoder();

describe('browser runtime SSE safety', () => {
	it('stops reading an oversized complete frame and a new stream can recover', async () => {
		await expectBoundedStreamRecovery(`event: sync\ndata: ${'x'.repeat(MAX_SSE_FRAME_BYTES + 1)}\n\n`);
	});

	it('stops reading a complete frame that is within the bound by characters but above it by UTF-8 bytes', async () => {
		await expectBoundedStreamRecovery(
			`event: sync\ndata: ${'\u20ac'.repeat(Math.ceil(MAX_SSE_FRAME_BYTES / 3))}\n\n`
		);
	});

	it('delivers a complete frame above a third of the bound by characters but within it by bytes', async () => {
		const stream = startStream();
		const large = envelope('cursor-large', 'x'.repeat(MAX_SSE_FRAME_BYTES / 4));
		stream.enqueue(encodeSseFrame('sync', large));
		await waitFor(() => stream.received.length === 1);
		expect(stream.received).toEqual([large]);
		await stream.stop();
	});

	it('stops reading an unterminated buffer above the frame bound and a new stream can recover', async () => {
		await expectBoundedStreamRecovery('x'.repeat(MAX_SSE_FRAME_BYTES + 1));
	});

	it('counts unterminated SSE buffers by UTF-8 bytes', async () => {
		await expectBoundedStreamRecovery('😀'.repeat(Math.floor(MAX_SSE_FRAME_BYTES / 4) + 1));
	});

	it('keeps stateful UTF-8 decoder state local to each concurrent stream', async () => {
		const first = startStream();
		const second = startStream();
		const firstEnvelope = envelope('cursor-first', 'first-😀');
		const secondEnvelope = envelope('cursor-second', 'second-😀');
		const firstFrame = encodeSseFrame('sync', firstEnvelope);
		const secondFrame = encodeSseFrame('sync', secondEnvelope);
		const firstSplit = firstFrame.indexOf(0xf0) + 2;
		const secondSplit = secondFrame.indexOf(0xf0) + 2;

		first.enqueue(firstFrame.slice(0, firstSplit));
		second.enqueue(secondFrame.slice(0, secondSplit));
		first.enqueue(firstFrame.slice(firstSplit));
		second.enqueue(secondFrame.slice(secondSplit));
		await waitFor(() => first.received.length === 1 && second.received.length === 1);
		expect(first.received).toEqual([firstEnvelope]);
		expect(second.received).toEqual([secondEnvelope]);
		await first.stop();
		await second.stop();
	});
});

interface TestStream {
	readonly received: SyncEnvelope[];
	readonly terminalFailures: () => number;
	readonly cancelled: () => number;
	enqueue(chunk: Uint8Array): void;
	finished(): Promise<void>;
	stop(): Promise<void>;
}

function startStream(): TestStream {
	let controller!: ReadableStreamDefaultController<Uint8Array>;
	const reader = new ReadableStream<Uint8Array>({
		start(nextController) {
			controller = nextController;
		},
		cancel() {
			cancelled += 1;
		}
	}).getReader();
	const received: SyncEnvelope[] = [];
	const abort = new AbortController();
	let terminalFailures = 0;
	let cancelled = 0;
	const finished = readSseStream(
		reader,
		abort.signal,
		(value) => received.push(value),
		() => {
			terminalFailures += 1;
		}
	);
	return {
		received,
		terminalFailures: () => terminalFailures,
		cancelled: () => cancelled,
		enqueue: (chunk) => controller.enqueue(chunk),
		finished: () => finished,
		async stop() {
			abort.abort();
			await finished;
		}
	};
}

function envelope(cursor: string, id: string): SyncEnvelope {
	return {
		managerKey: 'notes',
		scope: 'notes:workspace-1',
		cursor,
		changes: [{ type: 'itemAdded', id, value: { id } }]
	};
}

async function expectBoundedStreamRecovery(malformedInput: string): Promise<void> {
	const first = startStream();
	first.enqueue(textEncoder.encode(malformedInput));
	await first.finished();
	// The failed stream's body is cancelled, so nothing the server sends on it is read.
	expect({
		terminalFailures: first.terminalFailures(),
		cancelled: first.cancelled(),
		received: first.received
	}).toEqual({
		terminalFailures: 1,
		cancelled: 1,
		received: []
	});

	const second = startStream();
	const valid = envelope('cursor-recovered', 'recovered');
	second.enqueue(encodeSseFrame('sync', valid));
	await waitFor(() => second.received.length === 1);
	expect(second.received).toEqual([valid]);
	expect(second.terminalFailures()).toBe(0);
	await second.stop();
}
