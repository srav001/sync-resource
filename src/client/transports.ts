import { broadcastPort } from '../core/leader.ts';
import type { LockAdapter } from '../core/leader.ts';
import {
	byteLengthUtf8,
	decodeServerFrame,
	DEFAULT_MAX_FRAME_BYTES,
	encodeWireFrame,
	hasUpgradeHelloParam,
	isJsonObject,
	isString,
	normalizeSyncError,
	SseParser,
	syncError,
	UPGRADE_HELLO_MARKER,
	UPGRADE_HELLO_PREFIX
} from '../shared/index.ts';
import type {
	ActionReqFrame,
	ClientWireFrame,
	HelloFrame,
	JobStatusReqFrame,
	JsonObject,
	JsonValue,
	Port,
	ResFrame,
	ServerWireFrame,
	SnapshotReqFrame,
	WelcomeFrame
} from '../shared/index.ts';

export interface StreamHandlers {
	readonly onLine: (rawLine: string) => void;
	readonly onOpen: () => void;
	readonly onClose: (reason: string) => void;
}

export interface TransportConnection {
	readonly sendControl: (frames: readonly ClientWireFrame[]) => Promise<readonly ServerWireFrame[]>;
	readonly close: () => void;
}

export interface SyncTransport {
	readonly kind: 'httpSse' | 'ws';
	readonly responseLimits?: ResponseLimits & { readonly requestTimeoutMs?: number };
	connectStream(hello: HelloFrame, handlers: StreamHandlers): TransportConnection;
	snapshot(req: SnapshotReqFrame, signal?: AbortSignal): Promise<ResFrame>;
	action(req: ActionReqFrame, signal?: AbortSignal): Promise<ResFrame>;
	jobStatus(req: JobStatusReqFrame, signal?: AbortSignal): Promise<ResFrame>;
}

interface ResponseLimits {
	readonly maxSnapshotBytes?: number;
	readonly maxSnapshotItems?: number;
	readonly maxSnapshotChunks?: number;
}

const snapshotBytes = 8 * 1024 * 1024;
const snapshotItems = 100_000;
const snapshotChunks = 4096;

export interface HttpSseOptions extends ResponseLimits {
	readonly fetch?: typeof fetch;
	readonly headers?: () => Record<string, string> | Promise<Record<string, string>>;
}

function decodeFrame(raw: string, maxBytes?: number): ServerWireFrame {
	const decoded = decodeServerFrame(raw, maxBytes);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

async function boundedBody(response: Response, maxBytes: number, signal?: AbortSignal): Promise<string> {
	const reader = response.body?.getReader();
	if (!reader) {
		return '';
	}
	const cancel = () => {
		reader.cancel().catch(() => {});
	};
	signal?.addEventListener('abort', cancel, { once: true });
	const decoder = new TextDecoder();
	let bytes = 0;
	let text = '';
	try {
		while (!signal?.aborted) {
			const chunk = await reader.read();
			if (signal?.aborted) {
				break;
			}
			if (chunk.done) {
				return text + decoder.decode();
			}
			bytes += chunk.value.byteLength;
			if (bytes > maxBytes) {
				throw syncError('Protocol', 'HTTP sync response exceeded its byte budget.');
			}
			text += decoder.decode(chunk.value, { stream: true });
		}
		throw syncError('Cancelled', 'Sync request cancelled.');
	} finally {
		cancel();
		signal?.removeEventListener('abort', cancel);
		reader.releaseLock();
	}
}

function httpStatusError(status: number, raw: string) {
	let message: string | undefined;
	if (raw.trimStart().startsWith('{')) {
		try {
			const parsed: unknown = JSON.parse(raw);
			if (isJsonObject(parsed) && isString(parsed.message) && parsed.message) {
				message = parsed.message;
			}
		} catch {
			// Ignore non-JSON bodies from upstream proxies.
		}
	}
	switch (status) {
		case 401:
			return syncError('Unauthorized', message ?? 'Unauthorized.', { status });
		case 403:
			return syncError('Forbidden', message ?? 'Forbidden.', { status });
		case 404:
			return syncError('NotFound', message ?? 'Not found.', { status });
		case 409:
			return syncError('Conflict', message ?? 'Conflict.', { status });
		case 429:
			return syncError('RateLimited', message ?? 'Too many requests.', { status, retryable: true });
		default:
			if (status >= 500 && status <= 599) {
				return syncError('Unavailable', message ?? `HTTP ${status}.`, { status, retryable: status >= 502 });
			}
			return syncError(
				'Protocol',
				message ?? `Unexpected HTTP sync response (HTTP ${status}).`,
				status >= 400 && status <= 599 ? { status } : undefined
			);
	}
}

function helloParams(hello: HelloFrame, prefix = ''): URLSearchParams {
	const params = new URLSearchParams();
	if (prefix) {
		params.set(UPGRADE_HELLO_MARKER, '1');
	}
	for (const [key, value] of Object.entries(hello)) {
		if (key !== 't' && value !== undefined) {
			params.set(`${prefix}${key}`, String(value));
		}
	}
	return params;
}

function appendUpgradeHello(baseUrl: string, hello: HelloFrame): string {
	const hashIndex = baseUrl.indexOf('#');
	const beforeHash = hashIndex === -1 ? baseUrl : baseUrl.slice(0, hashIndex);
	const hash = hashIndex === -1 ? '' : baseUrl.slice(hashIndex);
	const queryIndex = beforeHash.indexOf('?');
	const existingQuery = queryIndex === -1 ? '' : beforeHash.slice(queryIndex + 1);
	if (existingQuery && hasUpgradeHelloParam(new URLSearchParams(existingQuery))) {
		throw syncError('Protocol', 'WebSocket URL cannot contain reserved _sr_* query parameters with upgradeHello.');
	}
	const encoded = helloParams(hello, UPGRADE_HELLO_PREFIX).toString();
	const separator = queryIndex === -1 ? '?' : existingQuery.length === 0 || existingQuery.endsWith('&') ? '' : '&';
	return `${beforeHash}${separator}${encoded}${hash}`;
}

export function httpSseTransport(baseUrl: string, options?: HttpSseOptions): SyncTransport {
	const base = baseUrl.replace(/\/+$/u, '');
	const fetcher = options?.fetch ?? globalThis.fetch.bind(globalThis);
	async function request(path: string, init: RequestInit): Promise<Response> {
		const headers = new Headers(await options?.headers?.());
		new Headers(init.headers).forEach((value, name) => headers.set(name, value));
		return fetcher(`${base}/${path}`, { ...init, headers });
	}
	const maxBytes = options?.maxSnapshotBytes ?? snapshotBytes;
	const post = (body: RequestFrame | readonly ClientWireFrame[], signal?: AbortSignal): RequestInit => ({
		method: 'POST',
		headers: { 'content-type': 'application/json' },
		body: JSON.stringify(body),
		signal
	});
	const sendRequest: SendRequest = async (req, signal) => {
		const feed = encodeURIComponent(req.feed);
		let path = feed;
		let init = post(req, signal);
		if (req.op === 'action') {
			path += `/actions/${encodeURIComponent(req.action)}`;
		} else if (req.op === 'jobStatus') {
			const query = new URLSearchParams({ params: JSON.stringify(req.params), reqId: req.reqId });
			path += `/jobs/${encodeURIComponent(req.action)}/${encodeURIComponent(req.jobId)}?${query}`;
			init = { signal };
		}
		const response = await request(path, init);
		const raw = await boundedBody(response, maxBytes, signal);
		const decoded = decodeServerFrame(raw, maxBytes);
		const frame = decoded.ok ? decoded.value : undefined;
		const validRes =
			frame !== undefined &&
			frame.t === 'res' &&
			(frame.reqId === req.reqId || (!frame.ok && frame.reqId === '')) &&
			!(frame.ok && (frame.chunkId !== undefined || frame.done !== undefined)) &&
			(response.ok || !frame.ok);
		if (!validRes) {
			if (!response.ok) {
				throw httpStatusError(response.status, raw);
			}
			throw decoded.ok ? syncError('Protocol', 'Unexpected HTTP sync response.') : decoded.error;
		}
		if (frame.ok && (req.op === 'snapshot' || req.op === 'extend')) {
			checkItems(itemCount(frame.data), options);
		}
		return { ...frame, reqId: req.reqId };
	};
	return {
		kind: 'httpSse',
		snapshot: sendRequest,
		action: sendRequest,
		jobStatus: sendRequest,
		connectStream(hello, handlers) {
			const controller = new AbortController();
			let welcome: WelcomeFrame | undefined;
			let watchdog: ReturnType<typeof setTimeout>;
			const monitor = () => {
				clearTimeout(watchdog);
				watchdog = setTimeout(
					() => ended('SSE stream timed out.'),
					welcome ? Math.max(1000, welcome.heartbeatMs * 3) : 15000
				);
			};
			const query = helloParams(hello);
			async function read(): Promise<void> {
				const result = await request(`stream?${query}`, {
					headers: { accept: 'text/event-stream' },
					signal: controller.signal
				});
				if (!result.ok || !result.body) {
					throw syncError('Transport', `Could not open sync stream (HTTP ${result.status}).`);
				}
				const reader = result.body.getReader();
				const stop = () => {
					reader.cancel().catch(() => {});
				};
				controller.signal.addEventListener('abort', stop, { once: true });
				const parser = new SseParser({ maxEventBytes: hello.maxFrameBytes });
				const decoder = new TextDecoder();
				try {
					if (!controller.signal.aborted) {
						handlers.onOpen();
					}
					while (!controller.signal.aborted) {
						const chunk = await reader.read();
						if (chunk.done) {
							break;
						}
						if (welcome) {
							monitor();
						}
						const parsed = parser.push(decoder.decode(chunk.value, { stream: true }));
						if (!parsed.ok) {
							throw parsed.error;
						}
						for (const line of parsed.value) {
							if (controller.signal.aborted) {
								break;
							}
							if (!welcome) {
								const frame = decodeFrame(line);
								if (frame.t !== 'welcome') {
									throw syncError('Protocol', 'Expected SSE welcome.');
								}
								welcome = frame;
								monitor();
							}
							handlers.onLine(line);
						}
					}
				} finally {
					controller.signal.removeEventListener('abort', stop);
					stop();
					reader.releaseLock();
				}
			}
			const ended = (reason: string) => {
				clearTimeout(watchdog);
				if (!controller.signal.aborted) {
					controller.abort();
					handlers.onClose(reason);
				}
			};
			monitor();
			read().then(
				() => ended('SSE stream ended.'),
				(cause) => ended(normalizeSyncError(cause).message)
			);
			let control = Promise.resolve();
			return {
				sendControl(frames) {
					const send = async () => {
						if (!welcome || controller.signal.aborted) {
							throw syncError('Transport', 'SSE session is not connected.');
						}
						const params = new URLSearchParams({
							sessionId: welcome.sessionId,
							term: String(welcome.term)
						});
						const result = await request(`control?${params}`, post(frames, controller.signal));
						const body: unknown = JSON.parse(await boundedBody(result, maxBytes, controller.signal));
						if (!result.ok || !isJsonObject(body) || body.ok !== true || !Array.isArray(body.frames)) {
							throw syncError('Transport', `Sync control request failed (HTTP ${result.status}).`);
						}
						return body.frames.map((frame: JsonValue) => decodeFrame(JSON.stringify(frame)));
					};
					const result = control.then(send);
					control = result.then(
						() => {},
						() => {}
					);
					return result;
				},
				close: () => {
					clearTimeout(watchdog);
					controller.abort();
				}
			};
		}
	};
}

export interface ClientWebSocketLike extends Pick<
	WebSocket,
	'send' | 'close' | 'addEventListener' | 'removeEventListener'
> {}

export interface WsOptions extends ResponseLimits {
	readonly createWebSocket?: (url: string) => ClientWebSocketLike;
	readonly requestTimeoutMs?: number;
	readonly upgradeHello?: boolean;
}

type WsHandshakeState =
	| { readonly kind: 'awaiting_open'; readonly sendHelloOnOpen: boolean }
	| { readonly kind: 'awaiting_welcome' }
	| { readonly kind: 'established' }
	| { readonly kind: 'closed' };

function itemCount(data: JsonValue): number {
	if (!isJsonObject(data)) {
		return 0;
	}
	let count = Array.isArray(data.items) ? data.items.length : 0;
	if (isJsonObject(data.attached)) {
		for (const rows of Object.values(data.attached)) {
			if (Array.isArray(rows)) {
				count += rows.length;
			}
		}
	}
	return count;
}

function checkItems(count: number, limits?: ResponseLimits): void {
	if (count > (limits?.maxSnapshotItems ?? snapshotItems)) {
		throw syncError('Protocol', 'Snapshot exceeded its item budget.');
	}
}

class ResponseChunks {
	readonly #items: JsonValue[] = [];
	#at?: number;
	#epoch?: string;
	#data?: JsonObject;
	#bytes = 0;
	#next = 0;

	readonly #limits?: ResponseLimits;
	readonly #snapshot: boolean;

	constructor(limits: ResponseLimits | undefined, snapshot: boolean) {
		this.#limits = limits;
		this.#snapshot = snapshot;
	}

	push(frame: ResFrame, bytes: number): ResFrame | undefined {
		this.#bytes += bytes;
		if (this.#bytes > (this.#limits?.maxSnapshotBytes ?? snapshotBytes)) {
			throw syncError('Protocol', 'Sync response exceeded its byte budget.');
		}
		if (!frame.ok) {
			return frame;
		}
		if (frame.chunkId === undefined && frame.done === undefined && !this.#next) {
			if (this.#snapshot) {
				checkItems(itemCount(frame.data), this.#limits);
			}
			return frame;
		}
		if (
			!this.#snapshot ||
			frame.chunkId !== this.#next ||
			frame.done === undefined ||
			(this.#next && (frame.at !== this.#at || frame.epoch !== this.#epoch)) ||
			!isJsonObject(frame.data) ||
			!Array.isArray(frame.data.items)
		) {
			throw syncError('Protocol', 'Invalid snapshot chunk.');
		}
		if (++this.#next > (this.#limits?.maxSnapshotChunks ?? snapshotChunks)) {
			throw syncError('Protocol', 'Snapshot exceeded its chunk budget.');
		}
		checkItems(this.#items.length + itemCount(frame.data), this.#limits);
		this.#at = frame.at;
		this.#epoch = frame.epoch;
		const { items, ...data } = frame.data;
		this.#data = { ...this.#data, ...data };
		for (const item of items as JsonValue[]) {
			this.#items.push(item);
		}
		if (frame.done) {
			const { done: _done, chunkId: _chunkId, ...rest } = frame;
			checkItems(itemCount({ ...this.#data, items: this.#items }), this.#limits);
			return { ...rest, data: { ...this.#data, items: this.#items } };
		}
		return undefined;
	}
}

type RequestFrame = SnapshotReqFrame | ActionReqFrame | JobStatusReqFrame;
type SendRequest = (req: RequestFrame, signal?: AbortSignal) => Promise<ResFrame>;

interface PendingResponse {
	readonly accept: (frame: ResFrame, bytes: number) => void;
	readonly reject: (cause: Error) => void;
}

export class ResponseWaiters {
	readonly #pending = new Map<string, PendingResponse>();

	readonly #limits?: SyncTransport['responseLimits'];

	constructor(limits?: SyncTransport['responseLimits']) {
		this.#limits = limits;
	}

	get size(): number {
		return this.#pending.size;
	}

	push(frame: ResFrame, bytes: number): boolean {
		const waiter = this.#pending.get(frame.reqId);
		waiter?.accept(frame, bytes);
		return waiter !== undefined;
	}

	close(reason: string): void {
		for (const waiter of this.#pending.values()) {
			waiter.reject(syncError('Transport', reason));
		}
	}

	async request(
		req: RequestFrame,
		send: (frame: ClientWireFrame) => void,
		signal?: AbortSignal,
		ready?: Promise<void>
	): Promise<ResFrame> {
		if (signal?.aborted) {
			throw syncError('Cancelled', 'Sync request cancelled.');
		}
		if (this.#pending.has(req.reqId)) {
			throw syncError('Protocol', 'Duplicate sync request id.');
		}
		return new Promise((resolve, reject) => {
			let sent = false;
			const chunks = new ResponseChunks(this.#limits, req.op === 'snapshot' || req.op === 'extend');
			const clean = () => {
				clearTimeout(timer);
				signal?.removeEventListener('abort', abort);
				this.#pending.delete(req.reqId);
			};
			const fail = (cause: Error) => {
				clean();
				reject(cause);
			};
			const cancel = (cause: Error) => {
				fail(cause);
				if (sent && req.op !== 'action') {
					try {
						send({ t: 'req', op: 'cancel', reqId: `${req.reqId}.cancel`, targetReqId: req.reqId });
					} catch {
						// EDGE_CASE: The connection can close before cancellation is sent.
					}
				}
			};
			const abort = () => cancel(syncError('Cancelled', 'Sync request cancelled.'));
			const timer = setTimeout(
				() => cancel(syncError('Transport', 'Sync request timed out.')),
				this.#limits?.requestTimeoutMs ?? 15000
			);
			const waiter: PendingResponse = {
				reject: fail,
				accept: (frame, bytes) => {
					try {
						const result = chunks.push(frame, bytes);
						if (result) {
							clean();
							resolve(result);
						}
					} catch (cause) {
						cancel(normalizeSyncError(cause));
					}
				}
			};
			this.#pending.set(req.reqId, waiter);
			signal?.addEventListener('abort', abort, { once: true });
			const start = () => {
				if (this.#pending.get(req.reqId) === waiter) {
					sent = true;
					send(req);
				}
			};
			(ready ?? Promise.resolve()).then(start).catch((cause) => {
				if (this.#pending.get(req.reqId) === waiter) {
					fail(normalizeSyncError(cause));
				}
			});
		});
	}
}

export function wsTransport(url: string, options?: WsOptions): SyncTransport {
	const create = options?.createWebSocket ?? ((address: string) => new WebSocket(address));
	let current: { readonly close: () => void; readonly request: SendRequest } | undefined;
	const sendRequest: SendRequest = async (req, signal) => {
		if (!current) {
			throw syncError('Transport', 'WebSocket is not connected.');
		}
		return current.request(req, signal);
	};
	return {
		kind: 'ws',
		responseLimits: options,
		snapshot: sendRequest,
		action: sendRequest,
		jobStatus: sendRequest,
		connectStream(hello, handlers) {
			current?.close();
			const upgradeHello = Boolean(options?.upgradeHello);
			const socket = create(upgradeHello ? appendUpgradeHello(url, hello) : url);
			const pending = new ResponseWaiters(options);
			const timeout = options?.requestTimeoutMs ?? 15000;
			let limit = Math.min(hello.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES, DEFAULT_MAX_FRAME_BYTES);
			let state: WsHandshakeState = { kind: 'awaiting_open', sendHelloOnOpen: !upgradeHello };
			let ready!: () => void;
			const handshake = new Promise<void>((resolve) => {
				ready = resolve;
			});
			const handshakeTimer = setTimeout(() => end('WebSocket welcome timed out.'), timeout);
			function end(reason: string, notify = true): void {
				if (state.kind === 'closed') {
					return;
				}
				state = { kind: 'closed' };
				clearTimeout(handshakeTimer);
				ready();
				socket.removeEventListener('open', opened);
				socket.removeEventListener('message', message);
				socket.removeEventListener('error', failed);
				socket.removeEventListener('close', disconnected);
				if (current === session) {
					current = undefined;
				}
				pending.close(reason);
				try {
					socket.close();
				} finally {
					if (notify) {
						handlers.onClose(reason);
					}
				}
			}
			const opened = () => {
				if (state.kind === 'closed') {
					return;
				}
				try {
					if (state.kind === 'awaiting_open') {
						const sendHello = state.sendHelloOnOpen;
						state = { kind: 'awaiting_welcome' };
						if (sendHello) {
							socket.send(encodeWireFrame(hello));
						}
					}
					handlers.onOpen();
				} catch (cause) {
					end(normalizeSyncError(cause).message);
				}
			};
			const failed = () => end('WebSocket failed.');
			const disconnected = (event: CloseEvent) => end(event.reason || 'WebSocket closed.');
			const message = (event: MessageEvent) => {
				const raw: unknown = event.data;
				const bytes = isString(raw) && raw.length <= limit ? byteLengthUtf8(raw) : Infinity;
				if (!isString(raw) || bytes > limit) {
					end('Invalid or oversized WebSocket message.');
					return;
				}
				const awaitingWelcome = state.kind === 'awaiting_open' || state.kind === 'awaiting_welcome';
				const header = /^\s*\{\s*"t"\s*:\s*"([^"]+)"/u.exec(raw)?.[1];
				if (
					awaitingWelcome ||
					header === 'res' ||
					(pending.size && !header && raw.trimStart().startsWith('{'))
				) {
					try {
						const frame = decodeFrame(raw, limit);
						if (awaitingWelcome) {
							if (frame.t !== 'welcome') {
								throw syncError('Protocol', 'Expected WebSocket welcome.');
							}
							state = { kind: 'established' };
							limit = Math.min(limit, frame.maxFrameBytes);
							clearTimeout(handshakeTimer);
							ready();
						} else if (frame.t === 'res' && pending.push(frame, bytes)) {
							return;
						}
					} catch (cause) {
						end(normalizeSyncError(cause).message);
						return;
					}
				}
				handlers.onLine(raw);
			};
			function sendFrame(frame: ClientWireFrame): void {
				socket.send(encodeWireFrame(frame));
			}
			const close = () => end('WebSocket disposed.', false);
			const session = {
				close,
				request: (req: RequestFrame, signal?: AbortSignal) => pending.request(req, sendFrame, signal, handshake)
			};
			current = session;
			socket.addEventListener('open', opened);
			socket.addEventListener('message', message);
			socket.addEventListener('error', failed);
			socket.addEventListener('close', disconnected);
			return {
				async sendControl(frames) {
					if (state.kind !== 'established' && state.kind !== 'closed') {
						await handshake;
					}
					if (state.kind === 'closed') {
						throw syncError('Transport', 'WebSocket is not connected.');
					}
					for (const frame of frames) {
						sendFrame(frame);
					}
					return [];
				},
				close
			};
		}
	};
}

export const createBroadcastChannelPort = broadcastPort;

export function createWebLockAdapter(): LockAdapter | undefined {
	const locks = globalThis.navigator?.locks;
	return (
		locks && {
			request: (name, options, callback) => locks.request(name, options, (lock) => callback(lock !== null))
		}
	);
}

interface MemoryLock {
	readonly shared: boolean;
	readonly run: () => void;
}

export interface MemoryMultiTabBus {
	readonly createTabPort: (tabId: string) => Port;
	readonly locks: LockAdapter;
}

export function createMemoryMultiTabBus(): MemoryMultiTabBus {
	const tabs = new Map<string, Set<(message: string) => void>>();
	const held = new Map<string, Set<MemoryLock>>();
	const queues = new Map<string, MemoryLock[]>();
	const canGrant = (name: string, shared: boolean, queued: boolean): boolean => {
		const active = held.get(name);
		if (!active || active.size === 0) {
			return true;
		}
		if (!shared || (!queued && (queues.get(name)?.length ?? 0) > 0)) {
			return false;
		}
		for (const lock of active) {
			if (!lock.shared) {
				return false;
			}
		}
		return true;
	};
	const drain = (name: string): void => {
		const queue = queues.get(name);
		while (queue?.length && canGrant(name, queue[0]!.shared, true)) {
			const next = queue.shift()!;
			if (!queue.length) {
				queues.delete(name);
			}
			next.run();
		}
	};
	return {
		createTabPort(tabId) {
			const listeners = new Set<(message: string) => void>();
			tabs.set(tabId, listeners);
			return {
				send(message) {
					if (tabs.get(tabId) === listeners) {
						for (const [id, receiving] of tabs) {
							if (id !== tabId) {
								queueMicrotask(() => {
									for (const listener of receiving) {
										listener(message);
									}
								});
							}
						}
					}
				},
				onMessage(listener) {
					listeners.add(listener);
					return () => listeners.delete(listener);
				},
				dispose() {
					listeners.clear();
					if (tabs.get(tabId) === listeners) {
						tabs.delete(tabId);
					}
				}
			};
		},
		locks: {
			request(name, options, callback) {
				return new Promise<void>((resolve, reject) => {
					const shared = options.mode === 'shared';
					const lock: MemoryLock = {
						shared,
						run() {
							let active = held.get(name);
							if (!active) {
								active = new Set();
								held.set(name, active);
							}
							active.add(lock);
							const release = () => {
								const current = held.get(name);
								if (!current?.delete(lock)) {
									return;
								}
								if (current.size === 0) {
									held.delete(name);
								}
								drain(name);
							};
							Promise.resolve()
								.then(() => callback(true))
								.then(
									() => {
										release();
										resolve();
									},
									(cause) => {
										release();
										reject(cause);
									}
								);
						}
					};
					if (options.steal) {
						held.delete(name);
						lock.run();
					} else if (canGrant(name, shared, false)) {
						lock.run();
					} else if (options.ifAvailable) {
						Promise.resolve()
							.then(() => callback(false))
							.then(resolve, reject);
					} else {
						const queue = queues.get(name) ?? [];
						queue.push(lock);
						queues.set(name, queue);
					}
				});
			}
		}
	};
}
