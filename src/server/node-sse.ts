import { buildSseFrame } from '../core/router.ts';
import type { ConnectionSink } from '../core/router.ts';
import { DEFAULT_MAX_FRAME_BYTES, encodeUtf8, SSE_HEARTBEAT_BYTES, syncError } from '../shared/index.ts';

const SSE_DATA_PREFIX = encodeUtf8('data: ');
const SSE_TAB = encodeUtf8('\t');
const SSE_SUFFIX = encodeUtf8('\n\n');
const SSE_OPEN_BYTES = encodeUtf8(':ok\n\n');
const sseHeaders = {
	'content-type': 'text/event-stream; charset=utf-8',
	'cache-control': 'no-cache, no-transform',
	'x-accel-buffering': 'no'
};

export interface NodeSseResponseLike {
	writeHead(status: number, headers: Record<string, string>): void;
	write(chunk: Uint8Array | string): boolean;
	end(): void;
	destroy?(): void;
	readonly writableLength?: number;
	readonly writableEnded?: boolean;
	readonly destroyed?: boolean;
	readonly socket?: {
		setNoDelay?(noDelay?: boolean): void;
	} | null;
	on(event: 'close' | 'error', listener: () => void): void;
	off?(event: 'close' | 'error', listener: () => void): void;
	removeListener?(event: 'close' | 'error', listener: () => void): void;
}

export interface NodeRawSocketLike {
	write(chunk: Uint8Array | string): boolean;
	end(chunk?: Uint8Array | string): void;
	destroy?(): void;
	setNoDelay?(noDelay?: boolean): void;
	readonly writableLength?: number;
	readonly writableEnded?: boolean;
	readonly destroyed?: boolean;
	on(event: 'close' | 'error', listener: () => void): void;
	off?(event: 'close' | 'error', listener: () => void): void;
	removeListener?(event: 'close' | 'error', listener: () => void): void;
}

const RAW_SSE_HEAD =
	'HTTP/1.1 200 OK\r\ncontent-type: text/event-stream; charset=utf-8\r\ncache-control: no-cache, no-transform\r\nconnection: close\r\nx-accel-buffering: no\r\n';

abstract class NativeSseSink<Transport extends NodeSseResponseLike | NodeRawSocketLike> implements ConnectionSink {
	readonly transport: Transport;
	readonly #onClose: () => void;
	readonly #onTransportClose = () => this.close('transport_close');
	readonly #onTransportError = () => this.close('write_failure');
	#closed = false;

	constructor(transport: Transport, onClose: () => void) {
		this.transport = transport;
		this.#onClose = onClose;
	}

	protected abstract start(): void;

	open(beforeOpen?: (sink: ConnectionSink) => void): this {
		try {
			this.transport.on('close', this.#onTransportClose);
			this.transport.on('error', this.#onTransportError);
			if (!this.#active()) {
				throw syncError('Transport', 'SSE transport is closed');
			}
			beforeOpen?.(this);
			if (this.#active()) {
				this.start();
			}
			return this;
		} catch (cause) {
			this.close('write_failure');
			throw cause;
		}
	}

	#active(): boolean {
		return !this.#closed && !this.transport.writableEnded && !this.transport.destroyed;
	}

	writePreEncodedSse(bytes: Uint8Array): boolean {
		if (!this.#active()) {
			return false;
		}
		try {
			// EDGE_CASE: Node returns false for accepted writes queued above its high-water mark.
			this.transport.write(bytes);
			return this.#active();
		} catch {
			this.close('write_failure');
			return false;
		}
	}

	writeFrame(frameJson: string, frameBytes?: Uint8Array): boolean {
		return this.writePreEncodedSse(buildSseFrame(SSE_DATA_PREFIX, frameBytes ?? encodeUtf8(frameJson)));
	}

	writeCoalescedDelta(header: string, bodyBytes: Uint8Array): boolean {
		return this.writePreEncodedSse(buildSseFrame(encodeUtf8(`data: ${header}\t`), bodyBytes));
	}

	writeHeartbeat(): boolean {
		return this.writePreEncodedSse(SSE_HEARTBEAT_BYTES);
	}

	bufferedBytes(): number {
		return this.transport.writableLength ?? 0;
	}

	protected terminate(failed: boolean): void {
		if (failed && this.transport.destroy) {
			this.transport.destroy();
		} else if (!this.transport.writableEnded) {
			this.transport.end();
		}
	}

	close(reason?: string): void {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		const { transport } = this;
		try {
			const remove = transport.off ?? transport.removeListener;
			remove?.call(transport, 'close', this.#onTransportClose);
			remove?.call(transport, 'error', this.#onTransportError);
			if (!transport.destroyed && reason !== 'transport_close') {
				this.terminate(reason === 'slow_reader' || reason === 'heartbeat_failed' || reason === 'write_failure');
			}
		} finally {
			const onClose = this.#onClose;
			onClose();
		}
	}
}

class NodeSseSink extends NativeSseSink<NodeSseResponseLike> {
	protected start(): void {
		const res = this.transport;
		res.socket?.setNoDelay?.(true);
		res.writeHead(200, { ...sseHeaders, connection: 'keep-alive' });
		res.write(SSE_OPEN_BYTES);
	}

	protected override terminate(failed: boolean): void {
		try {
			super.terminate(false);
		} finally {
			// SAFETY: Ending alone waits for queued bytes on a backed-up socket.
			if (failed) {
				this.transport.destroy?.();
			}
		}
	}
}

class RawSseSink extends NativeSseSink<NodeRawSocketLike> {
	protected start(): void {
		this.transport.setNoDelay?.(true);
		this.transport.write(encodeUtf8(`${RAW_SSE_HEAD}date: ${new Date().toUTCString()}\r\n\r\n:ok\n\n`));
	}
}

export function createNodeSseSink(
	res: NodeSseResponseLike,
	onClose: () => void,
	beforeOpen?: (sink: ConnectionSink) => void
): ConnectionSink {
	return new NodeSseSink(res, onClose).open(beforeOpen);
}

export function createRawSseSink(
	socket: NodeRawSocketLike,
	onClose: () => void,
	beforeOpen?: (sink: ConnectionSink) => void
): ConnectionSink {
	return new RawSseSink(socket, onClose).open(beforeOpen);
}

export function createWebSseSink(
	onClose: () => void,
	maxPendingBytes = 2 * DEFAULT_MAX_FRAME_BYTES
): { readonly response: Response; readonly sink: ConnectionSink } {
	if (!Number.isSafeInteger(maxPendingBytes) || maxPendingBytes < SSE_OPEN_BYTES.byteLength) {
		throw new RangeError('Invalid SSE buffer limit');
	}
	let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
	function finish(): void {
		if (controller) {
			controller = undefined;
			onClose();
		}
	}
	function write(...parts: readonly Uint8Array[]): boolean {
		const target = controller;
		const bytes = parts.reduce((sum, part) => sum + part.byteLength, 0);
		if (!target || (target.desiredSize ?? 0) < bytes) {
			return false;
		}
		for (const part of parts) {
			target.enqueue(part);
		}
		return true;
	}
	const stream = new ReadableStream<Uint8Array>(
		{
			start(target) {
				controller = target;
				target.enqueue(SSE_OPEN_BYTES);
			},
			cancel: finish
		},
		new ByteLengthQueuingStrategy({ highWaterMark: maxPendingBytes })
	);
	return {
		response: new Response(stream, { headers: sseHeaders }),
		sink: {
			writeFrame: (json, bytes) => write(SSE_DATA_PREFIX, bytes ?? encodeUtf8(json), SSE_SUFFIX),
			writeCoalescedDelta: (header, body) =>
				write(SSE_DATA_PREFIX, encodeUtf8(header), SSE_TAB, body, SSE_SUFFIX),
			writeHeartbeat: () => write(SSE_HEARTBEAT_BYTES),
			bufferedBytes: () => (controller ? maxPendingBytes - (controller.desiredSize ?? 0) : 0),
			close(reason) {
				if (reason === 'slow_reader') {
					controller?.error(new Error('SSE reader exceeded its buffer limit'));
				} else {
					controller?.close();
				}
				finish();
			}
		}
	};
}
