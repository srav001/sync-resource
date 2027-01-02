import { byteLengthUtf8, encodeWireFrame } from '../shared/index.ts';
import type { AckItem, ClientWireFrame, CreditItem, SubAddSpec, SubRemoveSpec } from '../shared/index.ts';

type CompoundKind = 'ack' | 'credit' | 'subAdd' | 'subRemove';

const ENVELOPE_BYTES: Readonly<Record<CompoundKind, number>> = {
	ack: byteLengthUtf8(encodeWireFrame({ t: 'ack', items: [] })),
	credit: byteLengthUtf8(encodeWireFrame({ t: 'credit', items: [] })),
	subAdd: byteLengthUtf8(encodeWireFrame({ t: 'sub', add: [] })),
	subRemove: byteLengthUtf8(encodeWireFrame({ t: 'sub', remove: [] }))
};

interface ControlBudgetCallbacks {
	readonly onOversizedSub: (spec: SubAddSpec) => void;
	readonly onOversizedFrame: (frame: ClientWireFrame) => void;
}

function stripSubAdd(item: SubAddSpec): SubAddSpec {
	const { at: _at, epoch: _epoch, attachedRefs: _attachedRefs, cutGrant: _cutGrant, ...bare } = item;
	return bare;
}

type ActiveBatch =
	| { readonly kind: 'ack'; readonly items: AckItem[]; bytes: number }
	| { readonly kind: 'credit'; readonly items: CreditItem[]; bytes: number }
	| { readonly kind: 'subRemove'; readonly items: SubRemoveSpec[]; bytes: number }
	| { readonly kind: 'subAdd'; readonly items: SubAddSpec[]; bytes: number; readonly subIds: Set<string> };

function batchToFrame(batch: ActiveBatch): ClientWireFrame {
	switch (batch.kind) {
		case 'ack':
			return { t: 'ack', items: batch.items };
		case 'credit':
			return { t: 'credit', items: batch.items };
		case 'subRemove':
			return { t: 'sub', remove: batch.items };
		case 'subAdd':
			return { t: 'sub', add: batch.items };
	}
}

export function chunkControlFrames(
	frames: readonly ClientWireFrame[],
	maxBytes: number,
	arrayFramed: boolean,
	callbacks: ControlBudgetCallbacks
): readonly (readonly ClientWireFrame[])[] {
	if (!frames.length) {
		return [];
	}
	const wrapperBytes = arrayFramed ? 2 : 0;
	const maxFrameBytes = maxBytes - wrapperBytes;

	// PERF: Zero-closure fast path for the common single-frame control flush.
	if (frames.length === 1) {
		const frame = frames[0]!;
		const single =
			frame.t === 'sub'
				? (frame.add === undefined && frame.remove?.length === 1) ||
					(frame.remove === undefined && frame.add?.length === 1)
				: frame.t === 'ack' || frame.t === 'credit'
					? frame.items.length === 1
					: true;
		if (single) {
			if (byteLengthUtf8(encodeWireFrame(frame)) <= maxFrameBytes) {
				return [frames];
			}
			if (frame.t === 'sub' && frame.add) {
				const rawItem = frame.add[0]!;
				const stripped: ClientWireFrame = { t: 'sub', add: [stripSubAdd(rawItem)] };
				if (byteLengthUtf8(encodeWireFrame(stripped)) <= maxFrameBytes) {
					return [[stripped]];
				}
				callbacks.onOversizedSub(rawItem);
				return [];
			}
			callbacks.onOversizedFrame(frame);
			return [];
		}
	}

	const chunks: ClientWireFrame[][] = [];
	let currentChunk: ClientWireFrame[] = [];
	let chunkBytes = wrapperBytes;
	let active: ActiveBatch | undefined;

	function emitFrame(frame: ClientWireFrame, bytes: number): void {
		const nextBytes = chunkBytes + bytes + Number(currentChunk.length > 0);
		if (arrayFramed && currentChunk.length > 0 && nextBytes > maxBytes) {
			chunks.push(currentChunk);
			currentChunk = [frame];
			chunkBytes = wrapperBytes + bytes;
		} else {
			currentChunk.push(frame);
			chunkBytes = nextBytes;
		}
	}

	function seal(): void {
		if (active) {
			emitFrame(batchToFrame(active), active.bytes);
			active = undefined;
		}
	}

	function appendCompound<K extends 'ack' | 'credit' | 'subRemove'>(
		kind: K,
		items: readonly Extract<ActiveBatch, { readonly kind: K }>['items'][number][]
	): void {
		const envelope = ENVELOPE_BYTES[kind];
		for (const item of items) {
			const itemBytes = byteLengthUtf8(JSON.stringify(item));
			const singleBytes = envelope + itemBytes;
			if (singleBytes > maxFrameBytes) {
				// SAFETY: kind and item belong to the same discriminated ActiveBatch branch.
				callbacks.onOversizedFrame(batchToFrame({ kind, items: [item], bytes: singleBytes } as ActiveBatch));
				continue;
			}
			if (active && active.kind === kind && active.bytes + 1 + itemBytes <= maxFrameBytes) {
				// SAFETY: active.kind === kind narrows active.items to the matching array type for item.
				(active.items as (typeof item)[]).push(item);
				active.bytes += 1 + itemBytes;
			} else {
				seal();
				// SAFETY: kind and item belong to the same discriminated ActiveBatch branch.
				active = { kind, items: [item], bytes: singleBytes } as ActiveBatch;
			}
		}
	}

	function appendSubAdd(items: readonly SubAddSpec[]): void {
		const envelope = ENVELOPE_BYTES.subAdd;
		for (const rawItem of items) {
			let item = rawItem;
			let itemBytes = byteLengthUtf8(JSON.stringify(item));
			if (envelope + itemBytes > maxFrameBytes) {
				item = stripSubAdd(item);
				itemBytes = byteLengthUtf8(JSON.stringify(item));
				if (envelope + itemBytes > maxFrameBytes) {
					callbacks.onOversizedSub(rawItem);
					continue;
				}
			}
			const singleBytes = envelope + itemBytes;
			if (
				active?.kind === 'subAdd' &&
				!active.subIds.has(item.subId) &&
				active.bytes + 1 + itemBytes <= maxFrameBytes
			) {
				active.items.push(item);
				active.bytes += 1 + itemBytes;
				active.subIds.add(item.subId);
			} else {
				seal();
				active = { kind: 'subAdd', items: [item], bytes: singleBytes, subIds: new Set([item.subId]) };
			}
		}
	}

	for (const frame of frames) {
		if (frame.t === 'ack') {
			appendCompound('ack', frame.items);
		} else if (frame.t === 'credit') {
			appendCompound('credit', frame.items);
		} else if (frame.t === 'sub') {
			if (frame.remove) {
				appendCompound('subRemove', frame.remove);
			}
			if (frame.add) {
				appendSubAdd(frame.add);
			}
		} else {
			seal();
			const bytes = byteLengthUtf8(encodeWireFrame(frame));
			if (bytes > maxFrameBytes) {
				callbacks.onOversizedFrame(frame);
				continue;
			}
			emitFrame(frame, bytes);
		}
	}
	seal();
	if (currentChunk.length > 0) {
		chunks.push(currentChunk);
	}
	return chunks;
}
