import { appendedUtf8Bytes, byteLengthUtf8 } from './stableJson.ts';

export const DEFAULT_ROPE_MAX_BYTES = 2 * 1024 * 1024;
export const DEFAULT_ROPE_MAX_CHUNKS = 64;

export interface AppendInput {
	readonly textGen: number;
	readonly baseOffset: number;
	readonly chunk: string;
}

export interface TextRope {
	readonly textGen: number;
	readonly totalLength: number;
	readonly totalBytes: number;
	readonly maxBytes: number;
	readonly chunks: readonly string[];
}

export type RopeApplyResult =
	| { readonly ok: true; readonly rope: TextRope; readonly changed: boolean }
	| { readonly ok: false; readonly reason: 'gap' | 'stale_gen' | 'overflow' };

export function createRope(initialText: string, textGen: number, maxBytes = DEFAULT_ROPE_MAX_BYTES): TextRope {
	if (!isNonNegativeInteger(textGen) || !Number.isSafeInteger(maxBytes) || maxBytes <= 0) {
		throw new RangeError('Invalid rope generation or byte limit.');
	}
	const totalBytes = byteLengthUtf8(initialText);
	if (totalBytes > maxBytes) {
		throw new RangeError('Initial rope text exceeds its byte limit.');
	}
	return { textGen, totalLength: initialText.length, totalBytes, maxBytes, chunks: [initialText] };
}

function isNonNegativeInteger(value: number): boolean {
	return Number.isSafeInteger(value) && value >= 0;
}

export function applyAppendToRope(rope: TextRope, input: AppendInput): RopeApplyResult {
	if (!isNonNegativeInteger(input.textGen) || input.textGen < rope.textGen) {
		return { ok: false, reason: 'stale_gen' };
	}
	const newGeneration = input.textGen > rope.textGen;
	const previousLength = newGeneration ? 0 : rope.totalLength;
	if (!isNonNegativeInteger(input.baseOffset) || input.baseOffset > previousLength) {
		return { ok: false, reason: 'gap' };
	}
	if (!newGeneration && input.baseOffset + input.chunk.length <= previousLength) {
		return { ok: true, rope, changed: false };
	}

	const suffix = input.chunk.slice(previousLength - input.baseOffset);
	const previousChunks = newGeneration ? [] : rope.chunks;
	const totalBytes = (newGeneration ? 0 : rope.totalBytes) + appendedUtf8Bytes(previousChunks.at(-1) ?? '', suffix);
	if (totalBytes > rope.maxBytes) {
		return { ok: false, reason: 'overflow' };
	}
	const chunks = [...previousChunks, suffix];
	return {
		ok: true,
		changed: true,
		rope: {
			textGen: input.textGen,
			totalLength: previousLength + suffix.length,
			totalBytes,
			maxBytes: rope.maxBytes,
			// PERF: Compact only when the chunk limit is reached, not on every append.
			chunks: chunks.length > DEFAULT_ROPE_MAX_CHUNKS ? [chunks.join('')] : chunks
		}
	};
}

export function flattenRope(rope: TextRope): string {
	return rope.chunks.join('');
}
