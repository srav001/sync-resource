import { httpSseTransport, memoryCacheAdapter } from '../../../src/client/core.ts';
import type { CacheAdapter, CachedWindowRecord, ClientWebSocketLike, SyncTransport } from '../../../src/client/core.ts';
import { collection, contract, defineCodec } from '../../../src/contract/index.ts';
import { readUpgradeHello, serve, txLog } from '../../../src/server/index.ts';
import type { PrincipalContext, SyncServer, WebSocketSession } from '../../../src/server/index.ts';
import {
	byteLengthUtf8,
	decodeClientFrame,
	decodeServerFrame,
	isJsonObject,
	syncError
} from '../../../src/shared/index.ts';
import type { ClientWireFrame, JsonObject, JsonValue, ServerWireFrame } from '../../../src/shared/index.ts';

export const base = 'https://sync.test/sync';

export const principal: PrincipalContext = {
	tenantId: 'tenant-1',
	principalId: 'principal-1',
	actorId: 'actor-1',
	authSession: 'auth-1'
};

export interface Row extends JsonObject {
	readonly id: string;
	readonly score: number;
	readonly title: string;
}

export interface BoardParams extends JsonObject {
	readonly board: string;
}

export const rowCodec = defineCodec<Row>({ decode: (input) => input, encode: (value) => value });

export const paramsCodec = defineCodec<BoardParams>({ decode: (input) => input, encode: (value) => value });

export function gate<T = void>() {
	let resolve!: (value: T | PromiseLike<T>) => void;
	const promise = new Promise<T>((res) => {
		resolve = res;
	});
	return { promise, resolve };
}

function decodeRaw(raw: string | Uint8Array): string {
	return typeof raw === 'string' ? raw : new TextDecoder().decode(raw);
}

export function decodeClient(raw: string | Uint8Array, maxBytes = 256 * 1024): ClientWireFrame {
	const decoded = decodeClientFrame(decodeRaw(raw), maxBytes);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

export function decodeServer(raw: string | Uint8Array, maxBytes = 256 * 1024): ServerWireFrame {
	const decoded = decodeServerFrame(decodeRaw(raw), maxBytes);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

export function decodeControlBody(raw: string): ClientWireFrame[] {
	const parsed: unknown = JSON.parse(raw);
	const items = Array.isArray(parsed) ? parsed : [parsed];
	return items.map((item) => decodeClient(JSON.stringify(item)));
}

export function readRowTitle(row: JsonValue | undefined): string | undefined {
	return isJsonObject(row) && typeof row.title === 'string' ? row.title : undefined;
}

export class TestPageTransitionEvent extends Event {
	readonly persisted: boolean;
	constructor(type: string, persisted: boolean) {
		super(type);
		this.persisted = persisted;
	}
}

export function stubGlobal(key: PropertyKey, value: unknown): Disposable {
	const original = Object.getOwnPropertyDescriptor(globalThis, key);
	Object.defineProperty(globalThis, key, { configurable: true, value });
	return {
		[Symbol.dispose]() {
			if (original) {
				Object.defineProperty(globalThis, key, original);
			} else {
				Reflect.deleteProperty(globalThis, key);
			}
		}
	};
}

interface TestSocketOptions {
	readonly onClientFrame?: (frame: ClientWireFrame) => void;
	readonly onServerFrame?: (frame: ServerWireFrame, bytes: number) => void;
	readonly useUpgradeHello?: boolean;
	readonly onUrl?: (url: string) => void;
}

class TestWebSocket extends EventTarget implements ClientWebSocketLike {
	#closed = false;
	#session: WebSocketSession | undefined;
	readonly #onClientFrame?: (frame: ClientWireFrame) => void;

	constructor(address: string, server: Pick<SyncServer<never>, 'attachWebSocket'>, options?: TestSocketOptions) {
		super();
		this.#onClientFrame = options?.onClientFrame;
		const hello = options?.useUpgradeHello ? readUpgradeHello(address) : undefined;
		queueMicrotask(() => {
			if (this.#closed) {
				return;
			}
			this.#session = server.attachWebSocket(
				{
					send: (raw: string | Uint8Array) => {
						if (this.#closed) {
							return;
						}
						const text = decodeRaw(raw);
						if (options?.onServerFrame && text.trimStart().startsWith('{')) {
							options.onServerFrame(decodeServer(text), byteLengthUtf8(text));
						}
						queueMicrotask(() => {
							if (!this.#closed) {
								this.dispatchEvent(new MessageEvent('message', { data: text }));
							}
						});
					},
					close: (code?: number, reason?: string) => {
						this.close(code ?? 1000, reason);
					}
				},
				principal,
				hello ? { hello } : undefined
			);
			this.dispatchEvent(new Event('open'));
		});
	}

	send(data: string | ArrayBufferLike | Blob | ArrayBufferView): void {
		if (this.#closed || typeof data !== 'string') {
			return;
		}
		this.#onClientFrame?.(decodeClient(data));
		queueMicrotask(() => {
			if (this.#closed) {
				return;
			}
			const result = this.#session?.onMessage(data);
			if (result) {
				result.catch((cause) => {
					throw cause;
				});
			}
		});
	}

	close(code?: number, reason?: string): void {
		if (this.#closed) {
			return;
		}
		this.#closed = true;
		this.#session?.onClose();
		this.dispatchEvent(new CloseEvent('close', { code: code ?? 1000, reason: reason ?? '' }));
	}
}

export function createTestSocket(server: Pick<SyncServer<never>, 'attachWebSocket'>, options?: TestSocketOptions) {
	return (address: string): ClientWebSocketLike => {
		options?.onUrl?.(address);
		return new TestWebSocket(address, server, options);
	};
}

export function recordingHttpTransport(
	server: Pick<SyncServer<never>, 'fetch'>,
	options?: {
		readonly frames?: ClientWireFrame[];
		readonly controlPosts?: ClientWireFrame[][];
		readonly controlStatuses?: number[];
		readonly controlBodies?: string[];
		readonly onRequest?: (req: Request, frames?: readonly ClientWireFrame[]) => Promise<Response | void> | void;
	}
): SyncTransport {
	return httpSseTransport(base, {
		async fetch(input, init) {
			const req = new Request(input, init);
			const pathname = new URL(req.url).pathname;
			const isControl = pathname.endsWith('/control') && req.method === 'POST';
			let decoded: ClientWireFrame[] | undefined;
			if (isControl) {
				const raw = await req.clone().text();
				options?.controlBodies?.push(raw);
				decoded = decodeControlBody(raw);
				options?.controlPosts?.push(decoded);
				if (options?.frames) {
					options.frames.push(...decoded);
				}
			}
			const override = await options?.onRequest?.(req, decoded);
			const response = override ?? (await server.fetch(req));
			if (isControl) {
				options?.controlStatuses?.push(response.status);
			}
			return response;
		}
	});
}

export function countingCache(
	inner: CacheAdapter = memoryCacheAdapter(),
	hooks?: {
		readonly beforeSave?: (key: string, record: CachedWindowRecord, callIndex: number) => Promise<void> | void;
		readonly afterSave?: (key: string, record: CachedWindowRecord, callIndex: number, accepted: boolean) => void;
		readonly onRevokeScope?: () => void;
	}
) {
	let attempted = 0;
	const attemptedEntries: { readonly key: string; readonly checkpoint: number }[] = [];
	const checkpoints: number[] = [];
	const keys: string[] = [];
	let lastTitle: string | undefined;
	const cache: CacheAdapter = {
		load: (key) => inner.load(key),
		delete: (key) => inner.delete(key),
		clearAll: () => inner.clearAll(),
		readForOpen: inner.readForOpen?.bind(inner),
		touchSavedAt: inner.touchSavedAt?.bind(inner),
		fence: inner.fence?.bind(inner),
		revokeScope: inner.revokeScope
			? async (fence) => {
					await inner.revokeScope?.(fence);
					hooks?.onRevokeScope?.();
				}
			: undefined,
		async saveAtomic(key, record, expectedVersion, permit) {
			const callIndex = ++attempted;
			attemptedEntries.push({ key, checkpoint: record.checkpoint });
			await hooks?.beforeSave?.(key, record, callIndex);
			const accepted = await inner.saveAtomic(key, record, expectedVersion, permit);
			if (accepted) {
				checkpoints.push(record.checkpoint);
				keys.push(key);
				lastTitle = readRowTitle(record.rows['r1']?.row);
			}
			hooks?.afterSave?.(key, record, callIndex, accepted);
			return accepted;
		}
	};
	return {
		inner,
		cache,
		writes: () => checkpoints.length,
		checkpoints: () => [...checkpoints],
		attemptedCheckpoints: (filterKey?: string) =>
			attemptedEntries
				.filter((entry) => filterKey === undefined || entry.key === filterKey)
				.map((entry) => entry.checkpoint),
		attemptedKeys: () => attemptedEntries.map((entry) => entry.key),
		keys: () => [...keys],
		lastAt: () => checkpoints.at(-1) ?? -1,
		lastTitle: () => lastTitle
	};
}

export function makeSimpleServer(options?: {
	readonly replay?: false;
	readonly maxFrameBytes?: number;
	readonly log?: ReturnType<typeof txLog>;
	readonly denyBoard?: string;
	readonly denyError?: () => Error;
	readonly attachedCount?: number;
}) {
	const log = options?.log ?? txLog();
	const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'init' }]]);
	const attachedCodec = defineCodec<{ readonly id: string }>({ decode: (input) => input, encode: (value) => value });
	const refsFeed = collection('refs', {
		params: paramsCodec,
		item: attachedCodec,
		key: (row) => row.id
	});
	const feed = collection('items', {
		params: paramsCodec,
		item: rowCodec,
		key: (row) => row.id,
		sort: (row) => [row.score, row.id],
		attached: { refs: refsFeed },
		replay: options?.replay
	});
	const c = contract({ items: feed });
	const server = serve(
		c,
		{
			items: {
				check({ params }) {
					if (options?.denyBoard && params.board === options.denyBoard) {
						throw options.denyError
							? options.denyError()
							: syncError('Forbidden', `denied ${params.board}`);
					}
				},
				snapshot({ after }) {
					const attached =
						options?.attachedCount && !after
							? {
									refs: Array.from({ length: options.attachedCount }, (_, i) => ({
										id: `00000000-0000-4000-8000-${String(i).padStart(12, '0')}`
									}))
								}
							: undefined;
					return {
						at: log.head(principal.tenantId),
						items: [...rows.values()],
						attached,
						range: {},
						next: after === 'page-2' ? 'end' : 'page-2'
					};
				}
			}
		},
		{
			log,
			authenticate: () => principal,
			limits: options?.maxFrameBytes !== undefined ? { maxFrameBytes: options.maxFrameBytes } : undefined
		}
	);
	const publish = (row: Row, board = 'x1') => {
		rows.set(row.id, row);
		return server.commit('items', { tenantId: principal.tenantId, params: { board } }, (emit) => {
			emit.upsert(row);
		});
	};
	return { c, log, rows, server, publish };
}

const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
export const makeMetaServer = (initialMeta: JsonValue | undefined, paginated = false) => {
	let currentMeta: JsonValue | undefined = initialMeta;
	let currentTitle = 'v0';
	let allow = true;
	const items = collection('items', {
		params: paramsCodec,
		item: rowCodec,
		key: (r) => r.id,
		sort: (r) => [r.score, r.id],
		meta: metaCodec
	});
	const c = contract({ items });
	const log = txLog();
	const server = serve(
		c,
		{
			items: {
				check: () => {
					if (!allow) {
						throw syncError('Forbidden', 'Scope revoked.');
					}
				},
				snapshot: ({ after }) => ({
					at: log.head(principal.tenantId),
					items:
						paginated && after
							? [{ id: '2', score: 2, title: 'v2' }]
							: [{ id: '1', score: 1, title: currentTitle }],
					range: {},
					next: paginated && !after ? 'p2' : 'end',
					meta: currentMeta
				})
			}
		},
		{ log, authenticate: () => principal }
	);
	return {
		c,
		log,
		server,
		setMeta: (next: JsonValue | undefined) => {
			currentMeta = next;
		},
		setTitle: (next: string) => {
			currentTitle = next;
		},
		setAllow: (next: boolean) => {
			allow = next;
		}
	};
};
