import { byteLengthUtf8, encodeWireFrame } from '../shared/index.ts';
import type { AckItem, ClientWireFrame, CreditItem, SubAddSpec, SubRemoveSpec } from '../shared/index.ts';

const ENVELOPE_BYTES = { ack: 22, credit: 25, subAdd: 20, subRemove: 23 } as const;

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

type BatchItem<K extends ActiveBatch['kind']> = Extract<ActiveBatch, { readonly kind: K }>['items'][number];

function batchToFrame(batch: ActiveBatch): ClientWireFrame {
	return batch.kind === 'ack'
		? { t: 'ack', items: batch.items }
		: batch.kind === 'credit'
			? { t: 'credit', items: batch.items }
			: batch.kind === 'subRemove'
				? { t: 'sub', remove: batch.items }
				: { t: 'sub', add: batch.items };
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
				? (!frame.add && frame.remove?.length === 1) || (!frame.remove && frame.add?.length === 1)
				: frame.t === 'ack' || frame.t === 'credit'
					? frame.items.length === 1
					: true;
		if (single) {
			if (byteLengthUtf8(encodeWireFrame(frame)) <= maxFrameBytes) {
				return [frames];
			}
			if (frame.t === 'sub' && frame.add) {
				const stripped: ClientWireFrame = { t: 'sub', add: [stripSubAdd(frame.add[0]!)] };
				if (byteLengthUtf8(encodeWireFrame(stripped)) <= maxFrameBytes) {
					return [[stripped]];
				}
				callbacks.onOversizedSub(frame.add[0]!);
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

	function pushItem<K extends ActiveBatch['kind']>(
		kind: K,
		item: BatchItem<K>,
		itemBytes: number,
		singleBytes: number,
		subId?: string
	): void {
		if (
			active?.kind === kind &&
			active.bytes + 1 + itemBytes <= maxFrameBytes &&
			(subId === undefined || (active.kind === 'subAdd' && !active.subIds.has(subId)))
		) {
			// SAFETY: active.kind === kind narrows active.items to the matching array type for item.
			(active.items as BatchItem<K>[]).push(item);
			active.bytes += 1 + itemBytes;
			if (active.kind === 'subAdd' && subId !== undefined) {
				active.subIds.add(subId);
			}
		} else {
			seal();
			// SAFETY: kind and item belong to the same discriminated ActiveBatch branch.
			active = (
				kind === 'subAdd'
					? { kind, items: [item], bytes: singleBytes, subIds: new Set([subId!]) }
					: { kind, items: [item], bytes: singleBytes }
			) as ActiveBatch;
		}
	}

	function appendCompound<K extends 'ack' | 'credit' | 'subRemove'>(kind: K, items: readonly BatchItem<K>[]): void {
		const envelope = ENVELOPE_BYTES[kind];
		for (const item of items) {
			const itemBytes = byteLengthUtf8(JSON.stringify(item));
			const singleBytes = envelope + itemBytes;
			if (singleBytes > maxFrameBytes) {
				// SAFETY: kind and item belong to the same discriminated ActiveBatch branch.
				callbacks.onOversizedFrame(batchToFrame({ kind, items: [item], bytes: singleBytes } as ActiveBatch));
			} else {
				pushItem(kind, item, itemBytes, singleBytes);
			}
		}
	}

	for (const frame of frames) {
		if (frame.t === 'ack' || frame.t === 'credit') {
			appendCompound(frame.t, frame.items);
		} else if (frame.t === 'sub') {
			if (frame.remove) {
				appendCompound('subRemove', frame.remove);
			}
			if (frame.add) {
				for (const rawItem of frame.add) {
					let item = rawItem;
					let itemBytes = byteLengthUtf8(JSON.stringify(item));
					if (ENVELOPE_BYTES.subAdd + itemBytes > maxFrameBytes) {
						item = stripSubAdd(item);
						itemBytes = byteLengthUtf8(JSON.stringify(item));
						if (ENVELOPE_BYTES.subAdd + itemBytes > maxFrameBytes) {
							callbacks.onOversizedSub(rawItem);
							continue;
						}
					}
					pushItem('subAdd', item, itemBytes, ENVELOPE_BYTES.subAdd + itemBytes, item.subId);
				}
			}
		} else {
			seal();
			const bytes = byteLengthUtf8(encodeWireFrame(frame));
			if (bytes > maxFrameBytes) {
				callbacks.onOversizedFrame(frame);
			} else {
				emitFrame(frame, bytes);
			}
		}
	}
	seal();
	if (currentChunk.length) {
		chunks.push(currentChunk);
	}
	return chunks;
}
