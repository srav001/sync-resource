import { isRecord, isString } from './guards.ts';
import { isSyncEnvelope, type SyncEnvelope } from './protocol.ts';

const textEncoder = new TextEncoder();

export const MAX_SSE_FRAME_BYTES = 256 * 1024;
export const MAX_CHUNKED_SYNC_BYTES = 1024 * 1024;

// The encoder cuts an envelope into pieces of at most 64K UTF-16 units. Each takes at most 3 bytes per unit (192 KiB),
// plus the escape of a surrogate half cut at a piece's edge and a fixed handful of bytes of frame metadata, so every
// chunk frame stays under MAX_SSE_FRAME_BYTES whatever the envelope holds.
const SYNC_CHUNK_CHARS = 64 * 1024;
// The most chunks a set may have: the bound on the envelope's bytes divided into the encoder's pieces. The decoder
// accepts any set within it, whatever the size of its pieces.
export const MAX_SYNC_CHUNKS = Math.ceil(MAX_CHUNKED_SYNC_BYTES / SYNC_CHUNK_CHARS);
// A chunk set is identified by a short counter: a client only compares ids inside one stream.
let nextChunkSetId = 0;
const SYNC_FRAME_OVERHEAD_BYTES = 'event: sync\ndata: \n\n'.length;

export interface ParsedSseEvent {
	readonly eventName: string;
	readonly data: string;
}

export interface SyncEnvelopeChunk {
	readonly type: 'sync-chunk';
	readonly id: string;
	readonly index: number;
	readonly total: number;
	readonly totalBytes: number;
	readonly data: string;
}

export function parseSyncEnvelopeChunkJson(value: string): SyncEnvelopeChunk | undefined {
	try {
		const chunk = JSON.parse(value);
		return isSyncEnvelopeChunk(chunk) ? chunk : undefined;
	} catch {
		return undefined;
	}
}

function integerBetween(value: unknown, min: number, max: number): value is number {
	return typeof value === 'number' && Number.isInteger(value) && value >= min && value <= max;
}

// A chunk has a string id, nonempty data and integer fields within the accepted bounds: at most MAX_SYNC_CHUNKS pieces
// declaring at most MAX_CHUNKED_SYNC_BYTES bytes in all. Whether the frames agree with each other is up to whoever
// assembles them.
function isSyncEnvelopeChunk<TValue>(value: TValue): value is TValue & SyncEnvelopeChunk {
	return (
		isRecord(value) &&
		value.type === 'sync-chunk' &&
		isString(value.id) &&
		isString(value.data) &&
		value.data !== '' &&
		integerBetween(value.total, 1, MAX_SYNC_CHUNKS) &&
		integerBetween(value.index, 0, value.total - 1) &&
		integerBetween(value.totalBytes, 1, MAX_CHUNKED_SYNC_BYTES)
	);
}

export function encodeSseFrame<TPayload>(eventName: string, payload: TPayload): Uint8Array {
	return encodeSseFrameJson(eventName, JSON.stringify(payload));
}

export function encodeSyncEnvelopeSseFrames(
	envelope: SyncEnvelope,
	maxEnvelopeBytes: number
): readonly Uint8Array[] | undefined {
	const serialized = JSON.stringify(envelope);
	const fullFrame = encodeSseFrameJson('sync', serialized);
	const totalBytes = fullFrame.byteLength - SYNC_FRAME_OVERHEAD_BYTES;
	// The logical limit is the envelope's own size; framing does not count against it.
	if (totalBytes > maxEnvelopeBytes) {
		return undefined;
	}
	if (fullFrame.byteLength <= MAX_SSE_FRAME_BYTES) {
		return [fullFrame];
	}

	const id = String(nextChunkSetId++);
	const total = Math.ceil(serialized.length / SYNC_CHUNK_CHARS);
	return Array.from({ length: total }, (_, index) =>
		encodeSseFrame('sync-chunk', {
			type: 'sync-chunk',
			id,
			index,
			total,
			totalBytes,
			data: serialized.slice(index * SYNC_CHUNK_CHARS, (index + 1) * SYNC_CHUNK_CHARS)
		})
	);
}

export function parseSseEvent(eventText: string): ParsedSseEvent {
	const lines = eventText.split('\n');
	let eventName = '';
	let data = '';
	for (const line of lines) {
		if (line.startsWith('event:')) {
			eventName = line.slice('event:'.length).trim();
		}
		if (line.startsWith('data:')) {
			data += line.slice('data:'.length).trim();
		}
	}
	return { eventName, data };
}

export function parseSyncEnvelopeJson(value: string): SyncEnvelope | undefined {
	try {
		const parsed = JSON.parse(value);
		return isSyncEnvelope(parsed) ? parsed : undefined;
	} catch {
		return undefined;
	}
}

function encodeSseFrameJson(eventName: string, json: string): Uint8Array {
	return textEncoder.encode(`event: ${eventName}\ndata: ${json}\n\n`);
}
