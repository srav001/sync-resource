import http from 'node:http';
import path from 'node:path';
import url from 'node:url';
import v8 from 'node:v8';
import vm from 'node:vm';
import { Worker } from 'node:worker_threads';

import { Context, Effect, Schema, SchemaIssue, SchemaTransformation } from 'effect';
import { batch, createEffect, createRoot } from 'solid-js';
import { describe, expect, it, vi } from 'vite-plus/test';

import {
	connect,
	createBroadcastChannelPort,
	createMemoryMultiTabBus,
	createWebLockAdapter,
	httpSseTransport,
	memoryCacheAdapter,
	setHandleBatch,
	wsTransport
} from '../../src/client/core.ts';
import type { CacheAdapter, CachedWindowRecord, ClientWebSocketLike, SyncTransport } from '../../src/client/core.ts';
import { connectEffect, effectClientCodecAdapter } from '../../src/client/effect.ts';
import { useValue, useWindow } from '../../src/client/solid.ts';
import type { SolidLensWindow } from '../../src/client/solid.ts';
import { collection, contract, defineCodec, lens, value } from '../../src/contract/index.ts';
import { ClientKernel } from '../../src/core/client-kernel.ts';
import { TransportLeader } from '../../src/core/leader.ts';
import type { LockAdapter } from '../../src/core/leader.ts';
import { ReplicaStore } from '../../src/core/replica.ts';
import { serveEffect } from '../../src/server/effect.ts';
import type { ServerImplEffect } from '../../src/server/effect.ts';
import {
	createMemoryTxLogAdapter,
	makeScopeKey,
	makeSourceScope,
	memoryLog,
	readUpgradeHello,
	serve,
	ServerKernel,
	txLog
} from '../../src/server/index.ts';
import type {
	PrincipalContext,
	SyncLog,
	SyncServer,
	TxLogStorageAdapter,
	WebSocketSession
} from '../../src/server/index.ts';
import {
	byteLengthUtf8,
	decodeClientFrame,
	decodeServerFrame,
	DEFAULT_MAX_FRAME_BYTES,
	encodeCoalescedDelta,
	encodeSseLine,
	encodeWireFrame,
	isJsonObject,
	parseSubTarget,
	parseWireLine,
	PROTOCOL_VERSION,
	SseParser,
	syncError,
	UPGRADE_HELLO_MARKER,
	UPGRADE_HELLO_PREFIX
} from '../../src/shared/index.ts';
import type {
	ClientWireFrame,
	JsonObject,
	JsonValue,
	ResFrame,
	ServerWireFrame,
	SubFrame
} from '../../src/shared/index.ts';

// EDGE_CASE: Node resolves Solid's nonreactive SSR entry by default. Both imports must use the same real reactive entry.
vi.mock('solid-js', () => vi.importActual('solid-js/dist/solid.js'));

const base = 'https://sync.test/sync';
const principal: PrincipalContext = {
	tenantId: 'tenant-1',
	principalId: 'principal-1',
	actorId: 'actor-1',
	authSession: 'auth-1'
};

interface Row extends JsonObject {
	readonly id: string;
	readonly score: number;
	readonly title: string;
}

interface BoardParams extends JsonObject {
	readonly board: string;
}

const rowCodec = defineCodec<Row>({ decode: (input) => input, encode: (value) => value });
const paramsCodec = defineCodec<BoardParams>({ decode: (input) => input, encode: (value) => value });
const valueCodec = defineCodec<{ readonly count: number }>({ decode: (input) => input, encode: (value) => value });

function gate<T = void>() {
	let resolve!: (value: T | PromiseLike<T>) => void;
	const promise = new Promise<T>((res) => {
		resolve = res;
	});
	return { promise, resolve };
}

function decodeRaw(raw: string | Uint8Array): string {
	return typeof raw === 'string' ? raw : new TextDecoder().decode(raw);
}

function decodeClient(raw: string | Uint8Array, maxBytes = 256 * 1024): ClientWireFrame {
	const decoded = decodeClientFrame(decodeRaw(raw), maxBytes);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

function decodeServer(raw: string | Uint8Array, maxBytes = 256 * 1024): ServerWireFrame {
	const decoded = decodeServerFrame(decodeRaw(raw), maxBytes);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

function decodeControlBody(raw: string): ClientWireFrame[] {
	const parsed: unknown = JSON.parse(raw);
	const items = Array.isArray(parsed) ? parsed : [parsed];
	return items.map((item) => decodeClient(JSON.stringify(item)));
}

function readRowTitle(row: JsonValue | undefined): string | undefined {
	return isJsonObject(row) && typeof row.title === 'string' ? row.title : undefined;
}

function readBoardParam(params: JsonValue): string | undefined {
	return isJsonObject(params) && typeof params.board === 'string' ? params.board : undefined;
}

class TestPageTransitionEvent extends Event {
	readonly persisted: boolean;
	constructor(type: string, persisted: boolean) {
		super(type);
		this.persisted = persisted;
	}
}

function stubGlobal(key: PropertyKey, value: unknown): Disposable {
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

function createTestSocket(server: Pick<SyncServer<never>, 'attachWebSocket'>, options?: TestSocketOptions) {
	return (address: string): ClientWebSocketLike => {
		options?.onUrl?.(address);
		return new TestWebSocket(address, server, options);
	};
}

function recordingHttpTransport(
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

function countingCache(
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

function createAsyncMultiTabBus() {
	const baseBus = createMemoryMultiTabBus();
	return {
		createTabPort(tabId: string) {
			const raw = baseBus.createTabPort(tabId);
			return {
				send(message: string) {
					setTimeout(() => raw.send(message), 0);
				},
				onMessage(listener: (message: string) => void) {
					return raw.onMessage((message) => {
						setTimeout(() => listener(message), 0);
					});
				},
				dispose() {
					setTimeout(() => raw.dispose(), 0);
				}
			};
		},
		locks: {
			request(
				name: string,
				options: {
					readonly steal?: boolean;
					readonly ifAvailable?: boolean;
					readonly signal?: AbortSignal;
				},
				callback: (acquired: boolean) => Promise<void>
			) {
				return baseBus.locks.request(name, options, async (acquired) => {
					await new Promise((resolve) => setTimeout(resolve, 0));
					await callback(acquired);
				});
			}
		}
	};
}

function createSseReader(body: ReadableStream<Uint8Array>) {
	const reader = body.getReader();
	const decoder = new TextDecoder();
	const parser = new SseParser();
	const queued: ServerWireFrame[] = [];
	return {
		async next(): Promise<ServerWireFrame> {
			while (queued.length === 0) {
				const chunk = await reader.read();
				if (chunk.done) {
					throw new Error('SSE stream ended unexpectedly');
				}
				const pushed = parser.push(decoder.decode(chunk.value, { stream: true }));
				if (!pushed.ok) {
					throw pushed.error;
				}
				for (const line of pushed.value) {
					queued.push(decodeServer(line));
				}
			}
			return queued.shift()!;
		},
		cancel: () => reader.cancel()
	};
}

function makeSimpleServer(options?: {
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
	const publish = (row: Row, board = 'b1') => {
		rows.set(row.id, row);
		return server.commit('items', { tenantId: principal.tenantId, params: { board } }, (emit) => {
			emit.upsert(row);
		});
	};
	return { c, log, rows, server, publish };
}

function makePickLensServer(options?: {
	readonly boards?: Readonly<Record<string, readonly Row[]>>;
	readonly canonicalize?: boolean;
	readonly encodeInput?: (input: { readonly id: string; readonly title: string }) => {
		readonly id: string;
		readonly title: string;
	};
	readonly beforeCommit?: () => Promise<void> | void;
	readonly beforeLensSnapshot?: (callCount: number) => Promise<void> | void;
	readonly resolveLensBoard?: (params: BoardParams) => string;
}) {
	type RenameInput = { readonly id: string; readonly title: string };
	const inputCodec = defineCodec<RenameInput, RenameInput>({
		decode: (v) => v,
		encode: (v) => (options?.encodeInput ? options.encodeInput(v) : v)
	});
	const items = collection('items', {
		params: paramsCodec,
		item: rowCodec,
		key: (r) => r.id,
		sort: (r) => [r.score, r.id],
		actions: (action) => ({
			rename: action({
				input: inputCodec,
				apply: (tx, input) => tx.patch(input.id, { title: input.title })
			})
		})
	});
	const summary = lens('summary', {
		from: items,
		params: paramsCodec,
		pick: ['id', 'title'],
		globallyUniqueKeys: true
	});
	const c = contract({ items, summary });
	const log = txLog();
	const boardRows = new Map<string, Map<string, Row>>(
		Object.entries(options?.boards ?? { b1: [{ id: 'r1', score: 1, title: 'initial' }] }).map(([board, list]) => [
			board,
			new Map(list.map((row) => [row.id, row]))
		])
	);
	let lensSnapshotCount = 0;
	const server = serve(
		c,
		{
			items: {
				check: () => {},
				snapshot: ({ params }) => ({
					at: log.head(principal.tenantId),
					items: [...(boardRows.get(params.board)?.values() ?? [])],
					range: {},
					next: 'end'
				}),
				actions: {
					rename: {
						check: () => {},
						commit: async ({ params, input, emit }) => {
							await options?.beforeCommit?.();
							const map = boardRows.get(params.board)!;
							const updated = {
								...map.get(input.id)!,
								title: options?.canonicalize ? input.title.toUpperCase() : input.title
							};
							map.set(input.id, updated);
							emit.upsert(updated);
						}
					}
				}
			},
			summary: {
				check: () => {},
				scopes: ({ params }) => [
					makeSourceScope(principal.tenantId, 'items', {
						board: options?.resolveLensBoard ? options.resolveLensBoard(params) : params.board
					})
				],
				snapshot: async ({ params }) => {
					await options?.beforeLensSnapshot?.(++lensSnapshotCount);
					const board = options?.resolveLensBoard ? options.resolveLensBoard(params) : params.board;
					const sourceScope = makeSourceScope(principal.tenantId, 'items', { board });
					const at = log.head(principal.tenantId);
					return {
						at,
						items: [...(boardRows.get(board)?.values() ?? [])].map(({ id, title }) => ({
							key: id,
							rev: at,
							sourceScope,
							row: { id, title }
						})),
						range: {},
						next: 'end'
					};
				}
			}
		},
		{ log, authenticate: () => principal }
	);
	return { c, log, boardRows, server };
}

describe('v3.4.0 performance and protocol fixes', () => {
	describe('Fix 1 & B1: snapshot confirmation, cursor snapshots, and missing-offer recovery', () => {
		it.each(['httpSse', 'ws'] as const)(
			'confirms initial cut via ack without gen++ re-sub and re-registers on reset (%s)',
			async (kind) => {
				const { c, rows, server, publish } = makeSimpleServer();
				const frames: ClientWireFrame[] = [];
				const transport: SyncTransport =
					kind === 'httpSse'
						? recordingHttpTransport(server, { frames })
						: wsTransport('ws://sync.test/ws', {
								createWebSocket: createTestSocket(server, {
									onClientFrame: (frame) => frames.push(frame)
								})
							});

				const app = connect(c, { transport, multiTab: false });
				const win = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => win.status()).toBe('live');
					expect(win.row('r1')?.title).toBe('init');

					const subAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
					const acks = frames.flatMap((f) => (f.t === 'ack' ? f.items : []));
					expect(subAdds).toHaveLength(1);
					expect(subAdds[0]?.gen).toBe(1);
					expect(acks).toHaveLength(1);
					expect(acks[0]?.gen).toBe(1);

					await publish({ id: 'r2', score: 2, title: 'live' });
					await expect.poll(() => win.row('r2')?.title).toBe('live');

					const r3: Row = { id: 'r3', score: 3, title: 'after-reset' };
					rows.set(r3.id, r3);
					await server.resetScope('items', { tenantId: principal.tenantId, params: { board: 'b1' } });
					await expect.poll(() => win.row('r3')?.title).toBe('after-reset');
					const postResetAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
					expect(postResetAdds.length).toBeGreaterThanOrEqual(2);
					expect(Math.max(...postResetAdds.map((s) => s.gen))).toBe(2);
				} finally {
					win.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}
		);

		it('confirms cut via ack and consumes snapshot grant on replay: false feeds', async () => {
			const { c, server, publish } = makeSimpleServer({ replay: false });
			const frames: ClientWireFrame[] = [];
			const app = connect(c, { transport: recordingHttpTransport(server, { frames }), multiTab: false });
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				expect(frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []))).toHaveLength(1);
				expect(frames.flatMap((f) => (f.t === 'ack' ? f.items : []))).toHaveLength(1);

				await publish({ id: 'r2', score: 2, title: 'no-replay-live' });
				await expect.poll(() => win.row('r2')?.title).toBe('no-replay-live');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('adopts a still-pending initial refresh and falls back to gen++ re-register when it raced subResult', async () => {
			const { c, server, publish } = makeSimpleServer();
			const snapEntered = gate();
			const releaseSnap = gate();
			const releaseSub = gate();
			let holdFirstSub = true;
			let snapshotCalls = 0;
			const frames: ClientWireFrame[] = [];
			const transport = recordingHttpTransport(server, {
				frames,
				async onRequest(req, decoded) {
					const path = new URL(req.url).pathname;
					if (path.endsWith('/items') && req.method === 'POST') {
						snapshotCalls++;
						const response = await server.fetch(req);
						snapEntered.resolve();
						await releaseSnap.promise;
						return response;
					} else if (holdFirstSub && decoded?.some((f) => f.t === 'sub')) {
						holdFirstSub = false;
						await releaseSub.promise;
					}
					return undefined;
				}
			});
			const app = connect(c, { transport, multiTab: false });
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const win = app.items({ board: 'b1' }).window();
				try {
					const pendingRefresh = win.refresh();
					await snapEntered.promise;
					releaseSub.resolve();
					await expect.poll(() => win.status()).toBe('repairing');
					releaseSnap.resolve();
					await pendingRefresh;

					expect(snapshotCalls).toBe(1);
					await expect.poll(() => win.status()).toBe('live');
					const subAdds = frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []));
					expect(Math.max(...subAdds.map((s) => s.gen))).toBe(2);

					await publish({ id: 'r2', score: 2, title: 'after-adopted' });
					await expect.poll(() => win.row('r2')?.title).toBe('after-adopted');
				} finally {
					releaseSnap.resolve();
					releaseSub.resolve();
					win.dispose();
				}
			} finally {
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B1: preserves explicit op: snapshot for cursor windows (after) and keeps receiving live updates', async () => {
			const { c, server, publish } = makeSimpleServer();
			const frames: ClientWireFrame[] = [];
			const snapshotOps: unknown[] = [];
			const transport = recordingHttpTransport(server, {
				frames,
				async onRequest(req) {
					if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
						const body: unknown = JSON.parse(await req.clone().text());
						if (isJsonObject(body)) {
							snapshotOps.push(body.op);
						}
					}
				}
			});
			const app = connect(c, { transport, multiTab: false });
			const win = app.items({ board: 'b1' }).window({ after: 'cursor-0' });
			try {
				await expect.poll(() => win.status()).toBe('live');
				expect(snapshotOps).toEqual(['snapshot']);
				expect(frames.flatMap((f) => (f.t === 'ack' ? f.items : []))).toHaveLength(1);

				await publish({ id: 'r2', score: 2, title: 'cursor-live' });
				await expect.poll(() => win.row('r2')?.title).toBe('cursor-live');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B1: recovers via reset + gen++ re-register when snapshot cut was offered on a separate server instance', async () => {
			const sharedLog = txLog();
			const sse = makeSimpleServer({ log: sharedLog });
			const snap = makeSimpleServer({ log: sharedLog });
			const frames: ClientWireFrame[] = [];
			const transport = httpSseTransport(base, {
				async fetch(input, init) {
					const req = new Request(input, init);
					const path = new URL(req.url).pathname;
					if (path.endsWith('/control') && req.method === 'POST') {
						frames.push(...decodeControlBody(await req.clone().text()));
						return sse.server.fetch(req);
					}
					if (path.endsWith('/stream')) {
						return sse.server.fetch(req);
					}
					return snap.server.fetch(req);
				}
			});
			const app = connect(sse.c, { transport, multiTab: false });
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect
					.poll(() => frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : [])).some((s) => s.gen >= 2))
					.toBe(true);

				await sse.publish({ id: 'r2', score: 2, title: 'recovered-live' });
				await expect.poll(() => win.row('r2')?.title).toBe('recovered-live');
			} finally {
				win.dispose();
				app.$client.dispose();
				sse.server.dispose();
				snap.server.dispose();
			}
		});

		it('P1.1: falls back to gen++ register against a 3.3 server omitting cutOffered and bounds split-instance replay: false loops', async () => {
			// Case 1: simulated 3.3 server omits cutOffered on cursor snapshot response -> falls back cleanly without ack.
			{
				const { c, server, publish } = makeSimpleServer();
				const frames: ClientWireFrame[] = [];
				const transport = recordingHttpTransport(server, {
					frames,
					async onRequest(req) {
						if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
							const upstream = await server.fetch(req);
							const body: unknown = await upstream.json();
							if (isJsonObject(body)) {
								const { cutOffered: _cut, ...legacy } = body;
								return Response.json(legacy, { status: upstream.status });
							}
							return upstream;
						}
						return undefined;
					}
				});
				const app = connect(c, { transport, multiTab: false });
				const win = app.items({ board: 'b1' }).window({ after: 'cursor-0' });
				try {
					await expect.poll(() => win.status()).toBe('live');
					await expect
						.poll(() =>
							frames.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : [])).some((s) => s.gen === 2)
						)
						.toBe(true);
					expect(frames.flatMap((f) => (f.t === 'ack' ? f.items : []))).toHaveLength(0);
					await publish({ id: 'r2', score: 2, title: 'legacy-33-live' });
					await expect.poll(() => win.row('r2')?.title).toBe('legacy-33-live');
				} finally {
					win.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}

			// Case 2: split HTTP snapshot & SSE servers with replay: false stop after bounded retries with Unavailable.
			{
				const sharedLog = txLog();
				const sse = makeSimpleServer({ log: sharedLog, replay: false });
				const snap = makeSimpleServer({ log: sharedLog, replay: false });
				let snapshotCalls = 0;
				const transport = httpSseTransport(base, {
					fetch(input, init) {
						const req = new Request(input, init);
						const path = new URL(req.url).pathname;
						if (path.endsWith('/stream') || path.endsWith('/control')) {
							return sse.server.fetch(req);
						}
						snapshotCalls++;
						return snap.server.fetch(req);
					}
				});
				const app = connect(sse.c, { transport, multiTab: false });
				const win = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => win.error()?._tag).toBe('Unavailable');
					expect(win.status()).toBe('repairing');
					expect(snapshotCalls).toBeLessThanOrEqual(2);
				} finally {
					win.dispose();
					app.$client.dispose();
					sse.server.dispose();
					snap.server.dispose();
				}
			}
		});

		it.each(['httpSse', 'ws'] as const)(
			'P2.1: extend() does not create a snapshot grant on replay: false feeds (%s)',
			async (kind) => {
				const { c, server, publish } = makeSimpleServer({ replay: false });
				let snapshots = 0;
				let extendsCount = 0;
				const transport: SyncTransport =
					kind === 'httpSse'
						? recordingHttpTransport(server, {
								async onRequest(req) {
									if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
										const body: unknown = JSON.parse(await req.clone().text());
										if (isJsonObject(body)) {
											if (body.op === 'extend') {
												extendsCount++;
											} else {
												snapshots++;
											}
										}
									}
								}
							})
						: wsTransport('ws://sync.test/ws', {
								createWebSocket: createTestSocket(server, {
									onClientFrame(frame) {
										if (frame.t === 'req' && frame.op === 'snapshot') {
											snapshots++;
										} else if (frame.t === 'req' && frame.op === 'extend') {
											extendsCount++;
										}
									}
								})
							});
				const app = connect(c, { transport, multiTab: false });
				const win = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => win.status()).toBe('live');
					expect(snapshots).toBe(1);
					await win.extend();
					expect(extendsCount).toBe(1);

					// Disconnect, advance the log while offline, then reconnect -> must fetch a fresh snapshot, not resume.
					app.$client.reconnect();
					await publish({ id: 'r2', score: 2, title: 'missed-while-offline' });
					await expect.poll(() => snapshots).toBe(2);
					await expect.poll(() => win.row('r2')?.title).toBe('missed-while-offline');
				} finally {
					win.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}
		);
	});

	describe('Fix 2, B2 & B3: control batching, compound item splitting, and split subResult responses', () => {
		it('coalesces same-tick control frames in FIFO order and flushes on dispose', async () => {
			const { c, server } = makeSimpleServer();
			const controlPosts: ClientWireFrame[][] = [];
			const app = connect(c, { transport: recordingHttpTransport(server, { controlPosts }), multiTab: false });
			const boot = app.items({ board: 'boot' }).window();
			try {
				await expect.poll(() => boot.status()).toBe('live');
				controlPosts.length = 0;

				const windows = Array.from({ length: 16 }, (_, i) => app.items({ board: `b-${i}` }).window());
				await expect.poll(() => windows.every((w) => w.status() === 'live')).toBe(true);
				expect(controlPosts.length).toBeLessThanOrEqual(3);
				const firstSubBatch = controlPosts.find((batch) => batch.some((f) => f.t === 'sub'));
				expect(firstSubBatch).toBeDefined();
				const orderedBoards = firstSubBatch!
					.flatMap((f) => (f.t === 'sub' ? (f.add ?? []) : []))
					.map((spec) => readBoardParam(spec.params));
				expect(orderedBoards).toEqual(Array.from({ length: 16 }, (_, i) => `b-${i}`));

				controlPosts.length = 0;
				for (const w of windows) {
					w.dispose();
				}
				await expect.poll(() => controlPosts.length).toBe(1);
				expect(controlPosts[0]!.flatMap((f) => (f.t === 'sub' ? (f.remove ?? []) : []))).toHaveLength(16);

				const wsSent: ClientWireFrame[] = [];
				const wsApp = connect(c, {
					transport: wsTransport('ws://sync.test/ws', {
						createWebSocket: createTestSocket(server, { onClientFrame: (frame) => wsSent.push(frame) })
					}),
					multiTab: false
				});
				const wsBoot = wsApp.items({ board: 'ws-boot' }).window();
				try {
					await expect.poll(() => wsBoot.status()).toBe('live');
					wsSent.length = 0;
					wsBoot.dispose();
					wsApp.$client.dispose();
					expect(wsSent.some((f) => f.t === 'sub' && (f.remove?.length ?? 0) === 1)).toBe(true);
				} finally {
					wsBoot.dispose();
					wsApp.$client.dispose();
				}
			} finally {
				boot.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('never exceeds exact maxFrameBytes including outer [] wrapper against a real server', async () => {
			const board = 'b-'.padEnd(200, '0');
			const emitted: SubFrame = {
				t: 'sub',
				add: [{ subId: 'tab-1.1', gen: 1, feed: 'items', params: { board }, window: {} }]
			};
			const singleBytes = byteLengthUtf8(encodeWireFrame(emitted));
			const mergedTwoBytes = byteLengthUtf8(
				encodeWireFrame({
					t: 'sub',
					add: [emitted.add![0]!, { ...emitted.add![0]!, subId: 'tab-1.2' }]
				})
			);
			const tightLimit = Math.max(singleBytes + 2, mergedTwoBytes + 1);
			const { c, server } = makeSimpleServer({ maxFrameBytes: tightLimit });
			const controlBodies: string[] = [];
			const controlStatuses: number[] = [];
			const app = connect(c, {
				transport: recordingHttpTransport(server, { controlBodies, controlStatuses }),
				tabId: 'tab-1',
				multiTab: false
			});
			try {
				await expect.poll(() => app.$client.isConnected()).toBe(true);
				const w1 = app.items({ board }).window();
				const w2 = app.items({ board }).window();
				try {
					await expect.poll(() => w1.status() === 'live' && w2.status() === 'live').toBe(true);
					expect(controlStatuses.every((status) => status === 200)).toBe(true);
					expect(controlBodies.length).toBeGreaterThanOrEqual(2);
					for (const body of controlBodies) {
						expect(byteLengthUtf8(body)).toBeLessThanOrEqual(tightLimit);
					}
				} finally {
					w1.dispose();
					w2.dispose();
				}
			} finally {
				app.$client.dispose();
				server.dispose();
			}
		});

		it.each(['httpSse', 'ws'] as const)(
			'B2: splits oversized subResult responses within maxFrameBytes on %s preserving order, denials, and replay release',
			async (kind) => {
				const limit = 1024;
				const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit, denyBoard: 'b-3' });
				const controlStatuses: number[] = [];
				const serverSubResultBytes: number[] = [];
				const transport: SyncTransport =
					kind === 'httpSse'
						? recordingHttpTransport(server, { controlStatuses })
						: wsTransport('ws://sync.test/ws', {
								createWebSocket: createTestSocket(server, {
									onServerFrame(frame, bytes) {
										if (frame.t === 'subResult') {
											serverSubResultBytes.push(bytes);
										}
									}
								})
							});
				const app = connect(c, { transport, multiTab: false });
				try {
					await expect.poll(() => app.$client.isConnected()).toBe(true);
					const wins = Array.from({ length: 8 }, (_, i) => app.items({ board: `b-${i}` }).window());
					try {
						await expect.poll(() => wins[3]!.status()).toBe('revoked');
						expect(wins[3]!.error()?._tag).toBe('Forbidden');
						await expect
							.poll(() => wins.filter((_, i) => i !== 3).every((w) => w.status() === 'live'))
							.toBe(true);

						if (kind === 'httpSse') {
							expect(controlStatuses.every((status) => status === 200)).toBe(true);
						} else {
							expect(serverSubResultBytes.length).toBeGreaterThan(1);
							for (const bytes of serverSubResultBytes) {
								expect(bytes).toBeLessThanOrEqual(limit);
							}
						}

						// Verify replay release worked on the last allowed window too.
						await publish({ id: 'r2', score: 2, title: 'after-split-subresult' }, 'b-7');
						await expect.poll(() => wins[7]!.row('r2')?.title).toBe('after-split-subresult');
					} finally {
						for (const w of wins) {
							w.dispose();
						}
					}
				} finally {
					app.$client.dispose();
					server.dispose();
				}
			}
		);

		it('B3: splits compound welcome manifests (20 cold opens) and reconnect manifests (8 live windows) without HTTP 413', async () => {
			const limit = 1024;
			const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit });
			const controlBodies: string[] = [];
			const controlStatuses: number[] = [];
			let streamOpens = 0;
			const transport = recordingHttpTransport(server, {
				controlBodies,
				controlStatuses,
				onRequest(req) {
					if (new URL(req.url).pathname.endsWith('/stream')) {
						streamOpens++;
					}
				}
			});
			const app = connect(c, { transport, multiTab: false });
			const coldWins = Array.from({ length: 20 }, (_, i) =>
				app.items({ board: `cold-window-board-${i}` }).window()
			);
			try {
				await expect.poll(() => coldWins.every((w) => w.status() === 'live'), { timeout: 3000 }).toBe(true);
				expect(controlStatuses.every((status) => status === 200)).toBe(true);
				for (const body of controlBodies) {
					expect(byteLengthUtf8(body)).toBeLessThanOrEqual(limit);
				}

				for (const w of coldWins.slice(8)) {
					w.dispose();
				}
				const liveWins = coldWins.slice(0, 8);
				await expect.poll(() => server.stats().router.subscriptions).toBe(8);

				const opensBefore = streamOpens;
				controlBodies.length = 0;
				controlStatuses.length = 0;
				app.$client.reconnect();
				await publish({ id: 'r2', score: 2, title: 'post-reconnect-live' }, 'cold-window-board-7');

				await expect.poll(() => streamOpens).toBeGreaterThan(opensBefore);
				await expect.poll(() => liveWins[7]!.row('r2')?.title, { timeout: 3000 }).toBe('post-reconnect-live');
				expect(controlStatuses.every((status) => status === 200)).toBe(true);
				for (const body of controlBodies) {
					expect(byteLengthUtf8(body)).toBeLessThanOrEqual(limit);
				}
			} finally {
				for (const w of coldWins) {
					w.dispose();
				}
				app.$client.dispose();
				server.dispose();
			}
		});

		it('P1.2: strips oversized attachedRefs on reconnect to recover via snapshot and marks unsplittable bare specs non-live', async () => {
			// Case 1: live window with 25 UUID attachedRefs exceeds 1024-byte frame on reconnect -> falls back to bare sub + snapshot.
			{
				const limit = 1024;
				const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit, attachedCount: 25 });
				const controlBodies: string[] = [];
				const controlStatuses: number[] = [];
				const app = connect(c, {
					transport: recordingHttpTransport(server, { controlBodies, controlStatuses }),
					multiTab: false
				});
				const win = app.items({ board: 'attached-heavy' }).window();
				try {
					await expect.poll(() => win.status()).toBe('live');
					controlBodies.length = 0;
					controlStatuses.length = 0;

					app.$client.reconnect();
					await publish({ id: 'r2', score: 2, title: 'recovered-attached' }, 'attached-heavy');
					await expect.poll(() => win.row('r2')?.title, { timeout: 3000 }).toBe('recovered-attached');
					expect(win.status()).toBe('live');
					expect(controlStatuses.every((status) => status === 200)).toBe(true);
					for (const body of controlBodies) {
						expect(byteLengthUtf8(body)).toBeLessThanOrEqual(limit);
					}
				} finally {
					win.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}

			// Case 2: unsplittable bare SubAddSpec against real server transitions window out of live without harming siblings.
			{
				const limit = 256;
				const { c, server, publish } = makeSimpleServer({ maxFrameBytes: limit });
				const controlStatuses: number[] = [];
				const app = connect(c, {
					transport: recordingHttpTransport(server, { controlStatuses }),
					multiTab: false
				});
				try {
					await expect.poll(() => app.$client.isConnected()).toBe(true);
					const okWin = app.items({ board: 'small' }).window();
					const hugeWin = app.items({ board: 'x'.repeat(400) }).window();
					try {
						await expect.poll(() => hugeWin.error()?._tag).toBe('Protocol');
						expect(hugeWin.status()).toBe('repairing');
						expect(app.$client.stats().lastError?._tag).toBe('Protocol');
						expect(app.$client.stats().reconnects).toBe(0);
						await expect.poll(() => okWin.status()).toBe('live');
						expect(controlStatuses.every((status) => status === 200)).toBe(true);
						await publish({ id: 'r2', score: 2, title: 'sibling-healthy' }, 'small');
						await expect.poll(() => okWin.row('r2')?.title).toBe('sibling-healthy');
					} finally {
						okWin.dispose();
						hugeWin.dispose();
					}
				} finally {
					app.$client.dispose();
					server.dispose();
				}
			}
		});

		it('P1.3: allows exact maxFrameBytes WS follower actions and fails oversized follower actions immediately with rollback', async () => {
			const limit = 1024;
			const log = txLog();
			const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'init' }]]);
			const inputCodec = defineCodec<{ readonly id: string; readonly title: string }>({
				decode: (input) => input,
				encode: (value) => value
			});
			const outCodec = defineCodec<boolean>({ decode: (input) => input, encode: (value) => value });
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id],
				actions: (action) => ({
					rename: action({
						input: inputCodec,
						output: outCodec,
						keys: (_, input) => [input.id],
						apply(tx, input) {
							tx.patch(input.id, { title: input.title });
						}
					})
				})
			});
			const c = contract({ items });
			const server = serve(
				c,
				{
					items: {
						check() {},
						snapshot() {
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()],
								range: {},
								next: 'end'
							};
						},
						actions: {
							rename: {
								check() {},
								commit({ input, emit }) {
									const next: Row = { id: input.id, score: 1, title: input.title };
									rows.set(next.id, next);
									emit.upsert(next);
									return true;
								}
							}
						}
					}
				},
				{ log, authenticate: () => principal, limits: { maxFrameBytes: limit } }
			);
			const bus = createMemoryMultiTabBus();
			const sentBytes: number[] = [];
			const makeWs = (tabId: string) =>
				connect(c, {
					tabId,
					transport: wsTransport('ws://sync.test/ws', {
						createWebSocket: createTestSocket(server, {
							onClientFrame(frame) {
								if (frame.t === 'req' && frame.op === 'action') {
									sentBytes.push(byteLengthUtf8(encodeWireFrame(frame)));
								}
							}
						})
					}),
					multiTab: { port: bus.createTabPort(tabId), locks: bus.locks }
				});
			const leader = makeWs('lead');
			const follower = makeWs('foll');
			const fw = follower.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => fw.status()).toBe('live');
				expect(leader.$client.role()).toBe('leader');
				expect(follower.$client.role()).toBe('follower');

				// First measure exact overhead with a short title so the second action hits exactly maxFrameBytes (1024).
				await follower.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'probe' });
				const probeBytes = sentBytes.at(-1)!;
				// Note: reqId/mutationId lengths match ('foll.m2' vs 'foll.m1', both 1-digit indices).
				const exactTitle = 'a'.repeat(5 + (limit - probeBytes));
				await follower.items({ board: 'b1' }).act.rename({ id: 'r1', title: exactTitle });
				expect(sentBytes.at(-1)).toBe(limit);
				expect(fw.row('r1')?.title).toBe(exactTitle);

				// Oversized action (> maxFrameBytes) must reject promptly with Protocol, roll back optimistic state, and clear pendingActions.
				const oversized = follower.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'z'.repeat(1200) });
				await expect(oversized).rejects.toMatchObject({ _tag: 'Protocol' });
				expect(fw.row('r1')?.title).toBe(exactTitle);
				expect(follower.$client.stats().pendingActions).toBe(0);
			} finally {
				fw.dispose();
				follower.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		});

		it.each(['httpSse', 'ws'] as const)(
			'P1.4: bounds oversized single subResult denial errors within maxFrameBytes on %s without 502 or disconnect',
			async (kind) => {
				const limit = 512;
				const { c, server, publish } = makeSimpleServer({
					maxFrameBytes: limit,
					denyBoard: 'denied-big',
					denyError: () =>
						syncError('Forbidden', `Denied: ${'z'.repeat(800)}`, {
							details: { blob: 'd'.repeat(1000) }
						})
				});
				const controlStatuses: number[] = [];
				const subResultBytes: number[] = [];
				const transport: SyncTransport =
					kind === 'httpSse'
						? recordingHttpTransport(server, { controlStatuses })
						: wsTransport('ws://sync.test/ws', {
								createWebSocket: createTestSocket(server, {
									onServerFrame(frame, bytes) {
										if (frame.t === 'subResult') {
											subResultBytes.push(bytes);
										}
									}
								})
							});
				const app = connect(c, { transport, multiTab: false });
				try {
					await expect.poll(() => app.$client.isConnected()).toBe(true);
					const okWin = app.items({ board: 'b-ok' }).window();
					const deniedWin = app.items({ board: 'denied-big' }).window();
					try {
						await expect.poll(() => deniedWin.status()).toBe('revoked');
						expect(deniedWin.error()?._tag).toBe('Forbidden');
						await expect.poll(() => okWin.status()).toBe('live');
						expect(app.$client.stats().reconnects).toBe(0);
						if (kind === 'httpSse') {
							expect(controlStatuses.every((status) => status === 200)).toBe(true);
						} else {
							expect(subResultBytes.length).toBeGreaterThanOrEqual(1);
							for (const bytes of subResultBytes) {
								expect(bytes).toBeLessThanOrEqual(limit);
							}
						}
						await publish({ id: 'r2', score: 2, title: 'sibling-after-bounded-denial' }, 'b-ok');
						await expect.poll(() => okWin.row('r2')?.title).toBe('sibling-after-bounded-denial');
					} finally {
						okWin.dispose();
						deniedWin.dispose();
					}
				} finally {
					app.$client.dispose();
					server.dispose();
				}
			}
		);
	});

	describe('Fix 3, B5 & B9: Solid outer batching, observer isolation, and atomic source + lens transitions', () => {
		it('runs Solid effects once per multi-row delta across useWindow, useValue, and connectEffect handles', async () => {
			const log = txLog();
			const rows = new Map<string, Row>(
				Array.from({ length: 50 }, (_, i) => [`r${i}`, { id: `r${i}`, score: i, title: `v0-${i}` }])
			);
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id]
			});
			const counter = value('counter', { params: paramsCodec, item: valueCodec });
			const c = contract({ items, counter });
			const server = serve(
				c,
				{
					items: {
						check() {},
						snapshot() {
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()],
								range: {},
								next: 'end'
							};
						}
					},
					counter: {
						check() {},
						snapshot() {
							return { at: log.head(principal.tenantId), item: { count: 1 } };
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const transport = httpSseTransport(base, {
				fetch: (input, init) => server.fetch(new Request(input, init))
			});
			const app = connect(c, { transport, multiTab: false });

			let windowRuns = 0;
			let valueRuns = 0;
			let disposeRoot!: () => void;
			let winView!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
			let valView!: ReturnType<typeof useValue<{ readonly count: number }>>;
			createRoot((dispose) => {
				disposeRoot = dispose;
				winView = useWindow(() => app.items({ board: 'b1' }).window());
				valView = useValue(() => app.counter({ board: 'b1' }).open());
				const rowSignals = Array.from({ length: 50 }, (_, i) => winView.row(`r${i}`));
				createEffect(() => {
					winView.ids();
					for (const sig of rowSignals) {
						sig();
					}
					windowRuns++;
				});
				createEffect(() => {
					valView.value();
					valueRuns++;
				});
			});

			try {
				await expect.poll(() => winView.status()).toBe('live');
				await expect.poll(() => valView.status()).toBe('live');
				windowRuns = 0;
				valueRuns = 0;

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					for (let i = 0; i < 50; i++) {
						const row: Row = { id: `r${i}`, score: 50 - i, title: `v1-${i}` };
						rows.set(row.id, row);
						emit.upsert(row);
					}
				});
				await server.commit('counter', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.set({ count: 99 });
				});

				await expect.poll(() => winView.row('r0')()?.title).toBe('v1-0');
				await expect.poll(() => valView.value()?.count).toBe(99);
				expect(windowRuns).toBe(1);
				expect(valueRuns).toBe(1);

				const effApp = connectEffect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					multiTab: false
				});
				const effWin = effApp.items({ board: 'b1' }).window();
				const unsubIds = effWin.subscribeIds(() => {});
				try {
					await expect.poll(() => effWin.status()).toBe('live');
					const batchCalls: number[] = [];
					setHandleBatch(effWin, (run) => {
						batchCalls.push(1);
						batch(run);
					});
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						for (let i = 0; i < 10; i++) {
							const row: Row = { id: `r${i}`, score: i, title: `v2-${i}` };
							rows.set(row.id, row);
							emit.upsert(row);
						}
					});
					await expect.poll(() => effWin.row('r0')?.title).toBe('v2-0');
					expect(batchCalls).toHaveLength(1);
				} finally {
					unsubIds();
					effWin.dispose();
					effApp.$client.dispose();
				}
			} finally {
				disposeRoot();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B5: isolates throwing Solid effects so snapshot ACKs drain and disposal removes client and server subscriptions', async () => {
			const { c, server, publish } = makeSimpleServer();
			const frames: ClientWireFrame[] = [];
			const app = connect(c, {
				transport: recordingHttpTransport(server, { frames }),
				multiTab: false
			});

			let throwOnSnapshot = true;
			let throwOnDispose = false;
			let disposeRoot!: () => void;
			const rawWin = app.items({ board: 'b1' }).window();
			let winView!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
			createRoot((dispose) => {
				disposeRoot = dispose;
				winView = useWindow(() => rawWin);
				createEffect(() => {
					const status = winView.status();
					winView.row('r1')();
					if (throwOnSnapshot && status === 'live') {
						throwOnSnapshot = false;
						throw new Error('snapshot render failure');
					}
					if (throwOnDispose && status === 'idle') {
						throw new Error('dispose render failure');
					}
				});
			});

			try {
				await expect.poll(() => winView.status()).toBe('live');
				// ACK must still be drained despite the Solid effect throwing during batch flush.
				await expect.poll(() => frames.flatMap((f) => (f.t === 'ack' ? f.items : [])).length).toBe(1);
				expect(app.$client.stats().lastError?.message).toContain('snapshot render failure');

				await publish({ id: 'r2', score: 2, title: 'after-throw' });
				await expect.poll(() => winView.row('r2')()?.title).toBe('after-throw');

				// Throwing while the Solid effect is still mounted during window disposal must still remove client & server subs.
				throwOnDispose = true;
				rawWin.dispose();
				await expect.poll(() => server.stats().router.subscriptions).toBe(0);
				expect(app.$client.stats().windows).toBe(0);
				expect(app.$client.stats().lastError?.message).toContain('dispose render failure');
			} finally {
				disposeRoot();
				rawWin.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('P2.2: isolates throwing public subscribeRow listeners so sibling listeners still fire on delta and revocation', async () => {
			const { c, server, publish } = makeSimpleServer();
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			const seen: (string | undefined)[] = [];
			const unsubBad = win.subscribeRow('r1', () => {
				throw new Error('listener #1 boom');
			});
			const unsubGood = win.subscribeRow('r1', () => {
				seen.push(win.row('r1')?.title);
			});
			try {
				await expect.poll(() => win.status()).toBe('live');
				seen.length = 0;

				await publish({ id: 'r1', score: 2, title: 'after-bad-listener' });
				await expect.poll(() => seen).toEqual(['after-bad-listener']);
				expect(app.$client.stats().lastError?.message).toContain('listener #1 boom');

				server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'b1' }));
				await expect.poll(() => win.status()).toBe('revoked');
				expect(seen).toEqual(['after-bad-listener', undefined]);
			} finally {
				unsubBad();
				unsubGood();
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B9 & P2.4: batches source + pick-lens transitions atomically on rollback and successful commit (even when source delta precedes lens delta)', async () => {
			const log = txLog();
			const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'old' }]]);
			const inputCodec = defineCodec<{ readonly id: string; readonly title: string }>({
				decode: (input) => input,
				encode: (value) => value
			});
			const outCodec = defineCodec<boolean>({ decode: (input) => input, encode: (value) => value });
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id],
				actions: (action) => ({
					rename: action({
						input: inputCodec,
						output: outCodec,
						keys: (_, input) => [input.id],
						apply(tx, input) {
							tx.patch(input.id, { title: input.title });
						}
					})
				})
			});
			const summary = lens('summary', {
				from: items,
				params: paramsCodec,
				pick: ['id', 'title'],
				globallyUniqueKeys: true
			});
			const c = contract({ items, summary });
			let rejectNext = true;
			const actionGate = gate();
			const server = serve(
				c,
				{
					items: {
						check() {},
						snapshot() {
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()],
								range: {},
								next: 'end'
							};
						},
						actions: {
							rename: {
								async check() {
									if (rejectNext) {
										await actionGate.promise;
										throw syncError('Forbidden', 'rejected rename');
									}
								},
								commit({ input, emit }) {
									const next: Row = { id: input.id, score: 1, title: input.title };
									rows.set(next.id, next);
									emit.upsert(next);
									return true;
								}
							}
						}
					},
					summary: {
						check() {},
						scopes: () => [makeSourceScope(principal.tenantId, 'items', { board: 'b1' })],
						snapshot() {
							const sourceScope = makeSourceScope(principal.tenantId, 'items', { board: 'b1' });
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()].map(({ id, title }) => ({
									key: id,
									rev: 0,
									sourceScope,
									row: { id, title }
								})),
								range: {},
								next: 'end'
							};
						}
					}
				},
				{ log, authenticate: () => principal }
			);

			// Part A: HTTP rollback + delayed lens delta on successful commit (source delta + receipt arrive before lens delta).
			let delayLensDelta = false;
			let lensSubId: string | undefined;
			const lensDeltaHeld = gate();
			const releaseLensDelta = gate();
			const app = connect(c, {
				transport: httpSseTransport(base, {
					async fetch(input, init) {
						const req = new Request(input, init);
						const pathname = new URL(req.url).pathname;
						if (pathname.endsWith('/control') && req.method === 'POST') {
							for (const frame of decodeControlBody(await req.clone().text())) {
								if (frame.t === 'sub') {
									const lensSpec = frame.add?.find((spec) => spec.feed === 'summary');
									if (lensSpec) {
										lensSubId = lensSpec.subId;
									}
								}
							}
						}
						const res = await server.fetch(req);
						if (!pathname.endsWith('/stream') || !res.body) {
							return res;
						}
						const reader = res.body.getReader();
						const decoder = new TextDecoder();
						const encoder = new TextEncoder();
						const sse = new SseParser();
						const body = new ReadableStream<Uint8Array>({
							start(controller) {
								const pump = async () => {
									try {
										for (;;) {
											const chunk = await reader.read();
											if (chunk.done) {
												controller.close();
												return;
											}
											const parsed = sse.push(decoder.decode(chunk.value, { stream: true }));
											if (!parsed.ok) {
												throw parsed.error;
											}
											const heldLines: string[] = [];
											for (const line of parsed.value) {
												const wire = parseWireLine(line);
												if (delayLensDelta && lensSubId !== undefined) {
													if (wire.kind === 'coalesced') {
														const lensTargets = wire.targets.filter(
															(token) => parseSubTarget(token)?.subId === lensSubId
														);
														const otherTargets = wire.targets.filter(
															(token) => parseSubTarget(token)?.subId !== lensSubId
														);
														if (lensTargets.length) {
															if (otherTargets.length) {
																controller.enqueue(
																	encoder.encode(
																		encodeSseLine(
																			encodeCoalescedDelta(
																				otherTargets,
																				wire.bodyJson
																			)
																		)
																	)
																);
															}
															heldLines.push(
																encodeCoalescedDelta(lensTargets, wire.bodyJson)
															);
															continue;
														}
													} else {
														const frame = decodeServer(wire.raw);
														if (frame.t === 'delta' && frame.subId === lensSubId) {
															heldLines.push(line);
															continue;
														}
													}
												}
												controller.enqueue(encoder.encode(encodeSseLine(line)));
											}
											if (heldLines.length) {
												delayLensDelta = false;
												lensDeltaHeld.resolve();
												void releaseLensDelta.promise.then(() => {
													for (const line of heldLines) {
														controller.enqueue(encoder.encode(encodeSseLine(line)));
													}
												});
											}
										}
									} catch {
										try {
											controller.close();
										} catch {
											// Already closed.
										}
									}
								};
								void pump();
							},
							cancel: () => reader.cancel()
						});
						return new Response(body, { status: res.status, headers: res.headers });
					}
				}),
				multiTab: false
			});

			const pairs: string[] = [];
			let disposeRoot!: () => void;
			let sourceView!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
			let lensView!: SolidLensWindow<Pick<Row, 'id' | 'title'>>;
			createRoot((dispose) => {
				disposeRoot = dispose;
				sourceView = useWindow(() => app.items({ board: 'b1' }).window());
				lensView = useWindow(() => app.summary({ board: 'b1' }).window());
				const sourceRow = sourceView.row('r1');
				const lensRow = lensView.row('r1');
				createEffect(() => {
					const s = sourceRow()?.title;
					const l = lensRow()?.title;
					if (s !== undefined && l !== undefined) {
						pairs.push(`${s}/${l}`);
					}
				});
			});

			try {
				await expect.poll(() => sourceView.status() === 'live' && lensView.status() === 'live').toBe(true);
				pairs.length = 0;

				// 1) Rollback case
				const pending = app.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'new' });
				await expect.poll(() => sourceView.row('r1')()?.title).toBe('new');
				actionGate.resolve();
				await expect(pending).rejects.toMatchObject({ _tag: 'Forbidden' });
				await expect.poll(() => sourceView.row('r1')()?.title).toBe('old');
				expect(pairs).toEqual(['new/new', 'old/old']);

				// 2) Successful commit where source delta + receipt settle BEFORE the lens delta arrives -> ZERO 'new/old' flicker!
				pairs.length = 0;
				rejectNext = false;
				delayLensDelta = true;
				await app.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'committed' });
				await lensDeltaHeld.promise;
				expect(sourceView.row('r1')()?.title).toBe('committed');
				expect(lensView.row('r1')()?.title).toBe('committed');
				releaseLensDelta.resolve();
				await expect.poll(() => app.$client.stats().pendingActions).toBe(0);
				expect(pairs.length).toBeGreaterThanOrEqual(1);
				expect(pairs.every((pair) => pair === 'committed/committed')).toBe(true);

				// 3) Successful commit over WebSocket -> also observes only atomic pair.
				const wsApp = connect(c, {
					transport: wsTransport('ws://sync.test/ws', { createWebSocket: createTestSocket(server) }),
					multiTab: false
				});
				const wsPairs: string[] = [];
				let disposeWsRoot!: () => void;
				let wsSource!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
				let wsLens!: SolidLensWindow<Pick<Row, 'id' | 'title'>>;
				createRoot((dispose) => {
					disposeWsRoot = dispose;
					wsSource = useWindow(() => wsApp.items({ board: 'b1' }).window());
					wsLens = useWindow(() => wsApp.summary({ board: 'b1' }).window());
					const sSig = wsSource.row('r1');
					const lSig = wsLens.row('r1');
					createEffect(() => {
						const s = sSig()?.title;
						const l = lSig()?.title;
						if (s !== undefined && l !== undefined) {
							wsPairs.push(`${s}/${l}`);
						}
					});
				});
				try {
					await expect.poll(() => wsSource.status() === 'live' && wsLens.status() === 'live').toBe(true);
					wsPairs.length = 0;
					await wsApp.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'ws-committed' });
					await expect.poll(() => wsLens.row('r1')()?.title).toBe('ws-committed');
					expect(wsPairs.length).toBeGreaterThanOrEqual(1);
					expect(wsPairs.every((pair) => pair === 'ws-committed/ws-committed')).toBe(true);
				} finally {
					disposeWsRoot();
					wsApp.$client.dispose();
				}
			} finally {
				actionGate.resolve();
				releaseLensDelta.resolve();
				disposeRoot();
				app.$client.dispose();
				server.dispose();
			}
		});
	});

	describe('Fix 4: parallel Effect applySub', () => {
		it('runs up to 16 checks concurrently, preserves order, isolates denials, and keeps single-sub in caller fiber', async () => {
			class ReqTag extends Context.Service<ReqTag, { readonly caller: number; readonly token: string }>()(
				'ReqTag'
			) {}
			const log = txLog();
			const feed = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id]
			});
			const c = contract({ items: feed });
			let active = 0;
			let maxActive = 0;
			const singleFibers: { fiber: number; caller: number }[] = [];
			const tokens: string[] = [];

			const server = Effect.runSync(
				serveEffect(
					c,
					{
						items: {
							check({ params }) {
								return Effect.gen(function* () {
									const ctx = yield* ReqTag;
									tokens.push(ctx.token);
									if (params.board === 'single') {
										singleFibers.push({ fiber: yield* Effect.fiberId, caller: ctx.caller });
										return;
									}
									active++;
									maxActive = Math.max(maxActive, active);
									return yield* Effect.sleep('25 millis').pipe(
										Effect.andThen(
											params.board === 'p-7'
												? Effect.fail(syncError('Forbidden', 'denied board 7'))
												: Effect.void
										),
										Effect.ensuring(
											Effect.sync(() => {
												active--;
											})
										)
									);
								});
							},
							snapshot() {
								return Effect.succeed({ at: 0, items: [], range: {}, next: 'end' });
							}
						}
					} satisfies ServerImplEffect<typeof c.feeds, ReqTag>,
					{ log, authenticate: () => Effect.succeed(principal) }
				).pipe(Effect.provideService(ReqTag, { caller: 0, token: 'startup' }))
			);

			const runReq = (req: Request, token: string) =>
				Effect.runPromise(
					Effect.flatMap(Effect.fiberId, (caller) =>
						Effect.provideService(server.handleRequestEffect(req), ReqTag, { caller, token })
					)
				);

			try {
				const sseRes = await runReq(
					new Request(
						`${base}/stream?v=${PROTOCOL_VERSION}&clientId=c1&contractVersion=${encodeURIComponent(c.version)}&term=1`
					),
					'tok-sse'
				);
				expect(sseRes.status).toBe(200);
				const sse = createSseReader(sseRes.body!);
				const first = await sse.next();
				if (first.t !== 'welcome') {
					throw new Error(`Expected welcome frame, got ${first.t}`);
				}
				const controlUrl = `${base}/control?sessionId=${encodeURIComponent(first.sessionId)}&term=${first.term}`;

				const singleRes = await runReq(
					new Request(controlUrl, {
						method: 'POST',
						headers: { 'content-type': 'application/json' },
						body: JSON.stringify([
							{
								t: 'sub',
								add: [{ subId: 's-single', gen: 1, feed: 'items', params: { board: 'single' } }]
							} satisfies SubFrame
						])
					}),
					'tok-single'
				);
				expect(singleRes.status).toBe(200);
				expect((await sse.next()).t).toBe('subResult');
				expect(singleFibers).toHaveLength(1);
				expect(singleFibers[0]!.fiber).toBe(singleFibers[0]!.caller);

				const add = Array.from({ length: 24 }, (_, i) => ({
					subId: `s-${i}`,
					gen: 1,
					feed: 'items',
					params: { board: `p-${i}` }
				}));
				const batchRes = await runReq(
					new Request(controlUrl, {
						method: 'POST',
						headers: { 'content-type': 'application/json' },
						body: JSON.stringify([{ t: 'sub', add } satisfies SubFrame])
					}),
					'tok-batch'
				);
				expect(batchRes.status).toBe(200);
				const next = await sse.next();
				if (next.t !== 'subResult') {
					throw new Error(`Expected subResult frame, got ${next.t}`);
				}
				const { results } = next;
				expect(maxActive).toBe(16);
				expect(results.map((r) => r.subId)).toEqual(add.map((s) => s.subId));
				expect(results[7]?.status).toBe('denied');
				expect(results[7]?.error?._tag).toBe('Forbidden');
				expect(results.filter((r, i) => i !== 7 && r.status === 'snapshot_required')).toHaveLength(23);
				expect(tokens.filter((t) => t === 'tok-batch')).toHaveLength(24);
				await sse.cancel();
			} finally {
				await Effect.runPromise(server.dispose());
			}
		});
	});

	describe('Fix 5: cached sortKey in ReplicaStore + synchronous Effect codec fast path', () => {
		it('avoids O(N*M) sort recomputation while re-sorting updated rows accurately', () => {
			let sortCalls = 0;
			const replica = new ReplicaStore();
			const config = {
				sort: (row: JsonValue) => {
					sortCalls++;
					if (!isJsonObject(row) || typeof row.score !== 'number' || typeof row.id !== 'string') {
						return [0, ''];
					}
					return [row.score, row.id];
				}
			};
			replica.openWindow({
				subId: 'w1',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			const initial = Array.from({ length: 500 }, (_, i) => ({
				key: `r${i}`,
				rev: 1,
				row: { id: `r${i}`, score: i * 10, title: `t-${i}` }
			}));
			replica.applySnapshot('w1', 1, { epoch: 'e1', at: 1, items: initial, range: {}, next: 'end' }, config);
			expect(sortCalls).toBe(0);

			for (let u = 0; u < 200; u++) {
				const id = `r${u}`;
				replica.applyDelta('w1', 1, {
					epoch: 'e1',
					fromExclusive: u + 1,
					throughInclusive: u + 2,
					ops: [{ op: 'upsert', key: id, rev: u + 2, row: { id, score: 10_000 - u, title: `u-${u}` } }]
				});
			}
			expect(sortCalls).toBeLessThanOrEqual(750);
			const ids = replica.readWindowIds('w1');
			expect(ids[0]).toBe('r200');
			expect(ids[ids.length - 1]).toBe('r0');
		});

		it('uses sync fast path for Effect schemas and falls back cleanly (single execution) for async schemas', async () => {
			const SyncSchema = Schema.Struct({ id: Schema.String, count: Schema.Number });
			const syncCompiled = effectClientCodecAdapter.compile(SyncSchema);
			const decoded = syncCompiled.decode({ id: 'a', count: 42 });
			expect(decoded).toEqual({ id: 'a', count: 42 });
			expect(decoded instanceof Promise).toBe(false);
			const encoded = syncCompiled.encode({ id: 'a', count: 42 });
			expect(encoded).toEqual({ id: 'a', count: 42 });
			expect(encoded instanceof Promise).toBe(false);
			expect(() => syncCompiled.decode({ id: 'a', count: 'bad' })).toThrowError();

			let decodeRuns = 0;
			const AsyncSchema = Schema.String.pipe(
				Schema.decodeTo(
					Schema.String,
					SchemaTransformation.transformEffect({
						decode: (s) =>
							Effect.sync(() => {
								decodeRuns++;
							}).pipe(
								Effect.andThen(Effect.sleep('5 millis')),
								Effect.andThen(
									s === 'invalid'
										? Effect.fail(new SchemaIssue.InvalidValue(undefined, { message: 'bad async' }))
										: Effect.succeed(`${s}:decoded`)
								)
							),
						encode: (s) =>
							Effect.sleep('5 millis').pipe(Effect.as(s.endsWith(':decoded') ? s.slice(0, -8) : s))
					})
				)
			);
			const asyncCompiled = effectClientCodecAdapter.compile(AsyncSchema);
			const first = asyncCompiled.decode('hello');
			expect(first instanceof Promise).toBe(true);
			expect(await first).toBe('hello:decoded');
			expect(decodeRuns).toBe(1);

			expect(await asyncCompiled.decode('world')).toBe('world:decoded');
			expect(decodeRuns).toBe(2);
			expect(await asyncCompiled.encode('world:decoded')).toBe('world');
			await expect(asyncCompiled.decode('invalid')).rejects.toMatchObject({ _tag: 'Validation' });
		});
	});

	describe('Fix 6 & B10: tombstone pruning correctness and non-quadratic scaling', () => {
		it('prunes tombstones safely on deltas and snapshots while protecting lagging siblings and rejecting stale caches', () => {
			const replica = new ReplicaStore();
			replica.openWindow({
				subId: 'w1',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.applySnapshot('w1', 1, { epoch: 'e1', at: 1, items: [], range: {}, next: 'end' });

			let seq = 1;
			for (let i = 0; i < 200; i++) {
				const k = `k${i}`;
				replica.applyDelta('w1', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'upsert', key: k, rev: seq, row: { id: k } }]
				});
				replica.applyDelta('w1', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'remove', key: k, rev: seq }]
				});
			}
			const scope = replica.replicas.get('scope-1')!;
			expect(scope.tombstones.size).toBe(0);
			expect(scope.prunedThrough).toBe(seq);

			replica.openWindow({
				subId: 'w2',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.applySnapshot('w2', 1, { epoch: 'e1', at: seq, items: [], range: {}, next: 'end' });
			replica.applyDelta('w1', 1, {
				epoch: 'e1',
				fromExclusive: seq,
				throughInclusive: ++seq,
				ops: [{ op: 'upsert', key: 'lag-key', rev: seq, row: { id: 'lag-key' } }]
			});
			replica.applyDelta('w1', 1, {
				epoch: 'e1',
				fromExclusive: seq,
				throughInclusive: ++seq,
				ops: [{ op: 'remove', key: 'lag-key', rev: seq }]
			});
			expect(scope.tombstones.has('lag-key')).toBe(true);
			expect(scope.prunedThrough).toBe(seq - 2);

			replica.applySnapshot('w2', 1, { epoch: 'e1', at: seq, items: [], range: {}, next: 'end' });
			expect(scope.tombstones.has('lag-key')).toBe(false);
			expect(scope.prunedThrough).toBe(seq);

			replica.openWindow({
				subId: 'w3',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			expect(
				replica.hydrate('w3', 1, { epoch: 'e1', at: seq - 5, items: [], range: {}, next: 'end' })
			).toBeUndefined();
		});

		it('B10 & P2.5: avoids quadratic tombstone scans when watermark is stationary and when catching up incrementally', () => {
			const replica = new ReplicaStore();
			replica.openWindow({
				subId: 'live',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.openWindow({
				subId: 'lagging',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.applySnapshot('live', 1, { epoch: 'e1', at: 0, items: [], range: {}, next: 'end' });
			replica.applySnapshot('lagging', 1, { epoch: 'e1', at: 0, items: [], range: {}, next: 'end' });

			const count = 4000;
			let seq = 0;
			for (let i = 0; i < count; i++) {
				const upsertSeq = ++seq;
				const removeSeq = ++seq;
				replica.applyDelta('live', 1, {
					epoch: 'e1',
					fromExclusive: upsertSeq - 1,
					throughInclusive: removeSeq,
					ops: [
						{ op: 'upsert', key: `t-${i}`, rev: upsertSeq, row: { id: `t-${i}` } },
						{ op: 'remove', key: `t-${i}`, rev: removeSeq }
					]
				});
			}
			const scope = replica.replicas.get('scope-1')!;
			expect(scope.tombstones.size).toBe(count);

			let tombstoneVisits = 0;
			const origGet = scope.tombstones.get.bind(scope.tombstones);
			const origValues = scope.tombstones.values.bind(scope.tombstones);
			const origEntries = scope.tombstones.entries.bind(scope.tombstones);
			const origIter = scope.tombstones[Symbol.iterator].bind(scope.tombstones);
			scope.tombstones.get = (key) => {
				if (key.startsWith('t-')) {
					tombstoneVisits++;
				}
				return origGet(key);
			};
			scope.tombstones.values = () => {
				tombstoneVisits += scope.tombstones.size;
				return origValues();
			};
			scope.tombstones.entries = () => {
				tombstoneVisits += scope.tombstones.size;
				return origEntries();
			};
			scope.tombstones[Symbol.iterator] = () => {
				tombstoneVisits += scope.tombstones.size;
				return origIter();
			};

			// 1) Stationary watermark: 4,000 deltas on 'live' must do 0 tombstone visits.
			for (let i = 0; i < count; i++) {
				replica.applyDelta('live', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'upsert', key: 'hot', rev: seq, row: { id: 'hot', n: i } }]
				});
			}
			expect(scope.tombstones.size).toBe(count);
			expect(tombstoneVisits).toBe(0);

			// 2) Incremental 1-by-1 catch-up on 'lagging': O(N) total visits (<= count), NOT O(N^2) (8,002,000).
			let lagSeq = 0;
			for (let i = 0; i < count; i++) {
				const nextLag = lagSeq + 2;
				replica.applyDelta('lagging', 1, {
					epoch: 'e1',
					fromExclusive: lagSeq,
					throughInclusive: nextLag,
					ops: []
				});
				lagSeq = nextLag;
			}
			expect(scope.tombstones.size).toBe(0);
			expect(scope.prunedThrough).toBe(count * 2);
			expect(tombstoneVisits).toBeLessThanOrEqual(count);
		});
	});

	describe('Fix 7, B6, B7 & B8: cache scheduling, teardown capture, revocation invalidation, and follower-only persistence', () => {
		it('writes snapshots immediately, debounces live deltas, flushes on visibilitychange/pagehide/dispose, and avoids duplicate multi-tab writes', async () => {
			const { c, log, server, publish } = makeSimpleServer();

			// Part A: single-tab debounce, visibilitychange flush, and dispose flush
			const c1 = countingCache();
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: c1.cache,
				cacheSaveDebounceMs: 120,
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => c1.writes()).toBe(1);

				for (let i = 0; i < 20; i++) {
					await publish({ id: 'r1', score: i, title: `d-${i}` });
				}
				await expect.poll(() => win.row('r1')?.title).toBe('d-19');
				expect(c1.writes()).toBe(1);
				await expect.poll(() => c1.writes(), { timeout: 1000 }).toBe(2);
				expect(c1.lastAt()).toBe(log.head(principal.tenantId));

				const visTarget = new EventTarget();
				let visState: DocumentVisibilityState = 'visible';
				{
					using _doc = stubGlobal('document', {
						get visibilityState() {
							return visState;
						},
						hasFocus: () => true,
						addEventListener: visTarget.addEventListener.bind(visTarget),
						removeEventListener: visTarget.removeEventListener.bind(visTarget)
					});
					const cVis = countingCache();
					const visApp = connect(c, {
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: cVis.cache,
						cacheSaveDebounceMs: 5000,
						multiTab: false
					});
					const visWin = visApp.items({ board: 'b1' }).window();
					try {
						await expect.poll(() => visWin.status()).toBe('live');
						await expect.poll(() => cVis.writes()).toBe(1);
						await publish({ id: 'r1', score: 98, title: 'before-hide' });
						await expect.poll(() => visWin.row('r1')?.title).toBe('before-hide');
						expect(cVis.writes()).toBe(1);
						visState = 'hidden';
						visTarget.dispatchEvent(new Event('visibilitychange'));
						await expect.poll(() => cVis.writes()).toBe(2);
						expect(cVis.lastAt()).toBe(log.head(principal.tenantId));
					} finally {
						visWin.dispose();
						visApp.$client.dispose();
					}
				}

				await publish({ id: 'r1', score: 99, title: 'on-dispose' });
				await expect.poll(() => win.row('r1')?.title).toBe('on-dispose');
				expect(c1.writes()).toBe(2);
				app.$client.dispose();
				await expect.poll(() => c1.writes()).toBe(3);
				expect(c1.lastAt()).toBe(log.head(principal.tenantId));
			} finally {
				win.dispose();
				app.$client.dispose();
			}

			// Part B: multiTab pagehide flush + follower promotion without duplicate shared-key writes
			const baseHead = log.head(principal.tenantId);
			const winTarget = new EventTarget();
			const bus = createMemoryMultiTabBus();
			const sharedStore = memoryCacheAdapter();
			const leaderCache = countingCache(sharedStore);
			const followerCache = countingCache(sharedStore);
			let leader!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', winTarget.addEventListener.bind(winTarget));
				using _rem = stubGlobal('removeEventListener', winTarget.removeEventListener.bind(winTarget));
				leader = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: leaderCache.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
			}
			const follower = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: followerCache.cache,
				cacheSaveDebounceMs: 30,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const lw = leader.items({ board: 'b1' }).window();
			const fw = follower.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
				await expect.poll(() => leaderCache.writes()).toBe(1);
				expect(leader.$client.role()).toBe('leader');
				expect(follower.$client.role()).toBe('follower');

				await publish({ id: 'r1', score: 100, title: 'before-pagehide' });
				await expect.poll(() => fw.row('r1')?.title).toBe('before-pagehide');
				expect(leaderCache.writes()).toBe(1);
				expect(followerCache.writes()).toBe(0);

				winTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				await expect.poll(() => leaderCache.writes()).toBe(2);
				expect(leaderCache.lastAt()).toBe(log.head(principal.tenantId));

				await expect.poll(() => follower.$client.role()).toBe('leader');
				// Promoted successor does not duplicate checkpoint 1 already persisted by the predecessor; it writes checkpoint 2.
				await publish({ id: 'r1', score: 101, title: 'after-promotion' });
				await expect.poll(() => fw.row('r1')?.title).toBe('after-promotion');
				await expect.poll(() => followerCache.checkpoints()).toEqual([baseHead + 2]);
				expect(leaderCache.checkpoints()).toEqual([baseHead, baseHead + 1]);
				expect(followerCache.writes()).toBe(1);
			} finally {
				lw.dispose();
				fw.dispose();
				leader.$client.dispose();
				follower.$client.dispose();
				server.dispose();
			}
		});

		it('coalesces a natural live delta onto a captured queued save behind a blocked write (no forced refresh)', async () => {
			const winTarget = new EventTarget();
			const { c, server, publish } = makeSimpleServer();
			const firstWrite = gate();
			const counted = countingCache(memoryCacheAdapter(), {
				async beforeSave(_key, _record, callIndex) {
					if (callIndex === 1) {
						await firstWrite.promise;
					}
				}
			});
			let app!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', winTarget.addEventListener.bind(winTarget));
				using _rem = stubGlobal('removeEventListener', winTarget.removeEventListener.bind(winTarget));
				app = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: false
				});
			}
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => counted.attemptedCheckpoints()).toEqual([0]);

				await publish({ id: 'r1', score: 2, title: 'v2' });
				await expect.poll(() => win.row('r1')?.title).toBe('v2');
				winTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));

				await publish({ id: 'r1', score: 3, title: 'v3' });
				await expect.poll(() => win.row('r1')?.title).toBe('v3');

				firstWrite.resolve();
				await expect.poll(() => counted.lastTitle()).toBe('v3');
				expect(counted.checkpoints()).toEqual([0, 2]);
			} finally {
				firstWrite.resolve();
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B6: persists debounced and queued checkpoints on window disposal alone, window+client disposal, and behind blocked writes', async () => {
			for (const disposeClient of [false, true]) {
				const { c, server, publish } = makeSimpleServer();
				const counted = countingCache();
				const app = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: false
				});
				const win = app.items({ board: 'b1' }).window();
				let disposedWin = false;
				let disposedApp = false;
				try {
					await expect.poll(() => win.status()).toBe('live');
					await expect.poll(() => counted.checkpoints()).toEqual([0]);
					await publish({ id: 'r1', score: 2, title: 'delta-1' });
					await expect.poll(() => win.row('r1')?.title).toBe('delta-1');
					win.dispose();
					disposedWin = true;
					if (disposeClient) {
						app.$client.dispose();
						disposedApp = true;
					}
					await expect.poll(() => counted.checkpoints()).toEqual([0, 1]);
				} finally {
					if (!disposedWin) {
						win.dispose();
					}
					if (!disposedApp) {
						app.$client.dispose();
					}
					server.dispose();
				}
			}

			// Case 2: blocked Write #1 with already-queued save (via visibilitychange flush) + win.dispose().
			const { c, server, publish } = makeSimpleServer();
			const firstWrite = gate();
			const counted = countingCache(memoryCacheAdapter(), {
				async beforeSave(_key, _record, callIndex) {
					if (callIndex === 1) {
						await firstWrite.promise;
					}
				}
			});
			const visTarget = new EventTarget();
			let visState: DocumentVisibilityState = 'visible';
			let app!: ReturnType<typeof connect<typeof c.feeds>>;
			using _doc = stubGlobal('document', {
				get visibilityState() {
					return visState;
				},
				hasFocus: () => true,
				addEventListener: visTarget.addEventListener.bind(visTarget),
				removeEventListener: visTarget.removeEventListener.bind(visTarget)
			});
			app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 5000,
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			let disposedWin = false;
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => counted.attemptedCheckpoints()).toEqual([0]);
				await publish({ id: 'r1', score: 2, title: 'queued-before-dispose' });
				await expect.poll(() => win.row('r1')?.title).toBe('queued-before-dispose');
				visState = 'hidden';
				visTarget.dispatchEvent(new Event('visibilitychange'));
				win.dispose();
				disposedWin = true;
				firstWrite.resolve();
				await expect.poll(() => counted.checkpoints()).toEqual([0, 1]);
			} finally {
				firstWrite.resolve();
				if (!disposedWin) {
					win.dispose();
				}
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B7: invalidates captured queued saves on scope revocation so revoked checkpoints never reach saveAtomic', async () => {
			const { c, server, publish } = makeSimpleServer();
			const firstWrite = gate();
			const revokedDone = gate();
			const counted = countingCache(memoryCacheAdapter(), {
				async beforeSave(_key, _record, callIndex) {
					if (callIndex === 1) {
						await firstWrite.promise;
					}
				},
				onRevokeScope: () => revokedDone.resolve()
			});
			const app = connect(c, {
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 5000,
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			let disposedWin = false;
			try {
				await expect.poll(() => win.status()).toBe('live');
				await expect.poll(() => counted.attemptedCheckpoints()).toEqual([0]);
				const winKey = counted.attemptedKeys()[0]!;
				await publish({ id: 'r1', score: 2, title: 'secret-delta' });
				await expect.poll(() => win.row('r1')?.title).toBe('secret-delta');

				const sibling = app.items({ board: 'b1' }).window({ limit: 5 });
				try {
					await expect.poll(() => sibling.status()).toBe('live');
					win.dispose();
					disposedWin = true;
					server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'b1' }));
					await expect.poll(() => sibling.status()).toBe('revoked');

					firstWrite.resolve();
					await revokedDone.promise;
					expect(counted.attemptedCheckpoints(winKey)).toEqual([0]);
				} finally {
					sibling.dispose();
				}
			} finally {
				firstWrite.resolve();
				if (!disposedWin) {
					win.dispose();
				}
				app.$client.dispose();
				server.dispose();
			}
		});

		it('B8 & P2.3: handles follower-only persistence, bfcache pageshow recovery, ownership transfer cancellation, and cache-incapable followers', async () => {
			const hasBoard = (key: string, board: string) => {
				const parsed: unknown = JSON.parse(key);
				return (
					Array.isArray(parsed) && typeof parsed[1] === 'string' && parsed[1].includes(`"board":"${board}"`)
				);
			};
			const countB = (counter: ReturnType<typeof countingCache>) =>
				counter.keys().filter((key) => hasBoard(key, 'B')).length;

			// Part A: shared multi-tab cache with leader + 2 cache-capable followers + handoff
			{
				const { c, server, publish } = makeSimpleServer();
				const sharedStore = memoryCacheAdapter();
				const leaderCount = countingCache(sharedStore);
				const f1Count = countingCache(sharedStore);
				const f2Count = countingCache(sharedStore);
				const bus = createMemoryMultiTabBus();

				const makeTab = (id: string, cache: CacheAdapter) =>
					connect(c, {
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache,
						cacheSaveDebounceMs: 25,
						multiTab: { port: bus.createTabPort(id), locks: bus.locks }
					});

				const leader = makeTab('leader', leaderCount.cache);
				const f1 = makeTab('f1', f1Count.cache);
				const f2 = makeTab('f2', f2Count.cache);
				const lwA = leader.items({ board: 'A' }).window();
				const f1A = f1.items({ board: 'A' }).window();
				const f1B = f1.items({ board: 'B' }).window();
				const f2B = f2.items({ board: 'B' }).window();
				try {
					await expect
						.poll(
							() =>
								lwA.status() === 'live' &&
								f1A.status() === 'live' &&
								f1B.status() === 'live' &&
								f2B.status() === 'live'
						)
						.toBe(true);
					expect(leader.$client.role()).toBe('leader');
					expect(f1.$client.role()).toBe('follower');
					expect(f2.$client.role()).toBe('follower');

					await publish({ id: 'r1', score: 2, title: 'board-a-live' }, 'A');
					await publish({ id: 'r1', score: 3, title: 'board-b-live' }, 'B');
					await expect.poll(() => f1A.row('r1')?.title).toBe('board-a-live');
					await expect.poll(() => f1B.row('r1')?.title).toBe('board-b-live');
					await expect.poll(() => f2B.row('r1')?.title).toBe('board-b-live');

					await expect.poll(() => leaderCount.writes()).toBeGreaterThanOrEqual(2);
					await expect.poll(() => countB(f1Count) + countB(f2Count)).toBeGreaterThanOrEqual(2);
					expect(f1Count.keys().some((key) => hasBoard(key, 'A'))).toBe(false);
					expect(countB(f1Count) > 0 !== countB(f2Count) > 0).toBe(true);

					const f1OwnedB = countB(f1Count) > 0;
					if (f1OwnedB) {
						f1A.dispose();
						f1B.dispose();
						f1.$client.dispose();
					} else {
						f2B.dispose();
						f2.$client.dispose();
					}
					await publish({ id: 'r1', score: 4, title: 'board-b-handoff' }, 'B');
					await expect.poll(() => (f1OwnedB ? f2B : f1B).row('r1')?.title).toBe('board-b-handoff');

					f1A.dispose();
					f1B.dispose();
					f1.$client.dispose();
					f2B.dispose();
					f2.$client.dispose();
					lwA.dispose();
					leader.$client.dispose();

					const keyA = leaderCount.keys().find((key) => hasBoard(key, 'A'))!;
					const keyB = [...f1Count.keys(), ...f2Count.keys()].find((key) => hasBoard(key, 'B'))!;
					await expect
						.poll(async () => readRowTitle((await sharedStore.load(keyA))?.rows['r1']?.row))
						.toBe('board-a-live');
					await expect
						.poll(async () => readRowTitle((await sharedStore.load(keyB))?.rows['r1']?.row))
						.toBe('board-b-handoff');
				} finally {
					f1A.dispose();
					f1B.dispose();
					f1.$client.dispose();
					f2B.dispose();
					f2.$client.dispose();
					lwA.dispose();
					leader.$client.dispose();
					server.dispose();
				}
			}

			// Part B (P2.3): follower bfcache pagehide -> pageshow without leader term change keeps persisting board B.
			{
				const { c, server, publish } = makeSimpleServer();
				const bus = createMemoryMultiTabBus();
				const leaderCount = countingCache();
				const followerCount = countingCache();
				const followerPage = new EventTarget();
				const leader = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: leaderCount.cache,
					cacheSaveDebounceMs: 15,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				let follower!: ReturnType<typeof connect<typeof c.feeds>>;
				{
					using _add = stubGlobal('addEventListener', followerPage.addEventListener.bind(followerPage));
					using _rem = stubGlobal('removeEventListener', followerPage.removeEventListener.bind(followerPage));
					follower = connect(c, {
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: followerCount.cache,
						cacheSaveDebounceMs: 15,
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
				}
				const lwA = leader.items({ board: 'A' }).window();
				const fwB = follower.items({ board: 'B' }).window();
				try {
					await expect.poll(() => lwA.status() === 'live' && fwB.status() === 'live').toBe(true);
					await expect.poll(() => followerCount.checkpoints()).toEqual([0]);
					const termBefore = leader.$client.term();

					followerPage.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
					followerPage.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
					expect(leader.$client.term()).toBe(termBefore);

					await publish({ id: 'r1', score: 2, title: 'after-bfcache' }, 'B');
					await expect.poll(() => fwB.row('r1')?.title).toBe('after-bfcache');
					await expect.poll(() => followerCount.checkpoints()).toEqual([0, 1]);
				} finally {
					lwA.dispose();
					fwB.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}

			// Part C (P2.3): ownership transfer cancels queued save behind a blocked write on the old owner (no duplicate checkpoint).
			{
				const { c, server, publish } = makeSimpleServer();
				const sharedStore = memoryCacheAdapter();
				const leaderCount = countingCache(sharedStore);
				const firstWrite = gate();
				const firstWriteFinished = gate();
				const followerCount = countingCache(sharedStore, {
					async beforeSave(_key, _record, callIndex) {
						if (callIndex === 1) {
							await firstWrite.promise;
						}
					},
					afterSave(_key, _record, callIndex) {
						if (callIndex === 1) {
							firstWriteFinished.resolve();
						}
					}
				});
				const bus = createMemoryMultiTabBus();
				const visTarget = new EventTarget();
				let visState: DocumentVisibilityState = 'visible';
				const leader = connect(c, {
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: leaderCount.cache,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				let follower!: ReturnType<typeof connect<typeof c.feeds>>;
				{
					using _doc = stubGlobal('document', {
						get visibilityState() {
							return visState;
						},
						hasFocus: () => true,
						addEventListener: visTarget.addEventListener.bind(visTarget),
						removeEventListener: visTarget.removeEventListener.bind(visTarget)
					});
					follower = connect(c, {
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: followerCount.cache,
						cacheSaveDebounceMs: 5000,
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
				}
				const lwA = leader.items({ board: 'A' }).window();
				const fwB = follower.items({ board: 'B' }).window();
				let lwB: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
				let fwC: ReturnType<ReturnType<typeof follower.items>['window']> | undefined;
				try {
					await expect.poll(() => lwA.status() === 'live' && fwB.status() === 'live').toBe(true);
					await expect.poll(() => followerCount.attemptedCheckpoints()).toEqual([0]);
					const keyB = followerCount.attemptedKeys()[0]!;

					// Queue checkpoint 1 behind blocked Write #1 on follower.
					await publish({ id: 'r1', score: 2, title: 'v1' }, 'B');
					await expect.poll(() => fwB.row('r1')?.title).toBe('v1');
					visState = 'hidden';
					visTarget.dispatchEvent(new Event('visibilitychange'));

					// Leader opens board B -> takes ownership, cancels follower's queued save, and writes checkpoint 1 once follower's lock releases.
					lwB = leader.items({ board: 'B' }).window();
					await expect.poll(() => lwB!.status()).toBe('live');

					firstWrite.resolve();
					await firstWriteFinished.promise;
					await expect.poll(() => leaderCount.attemptedCheckpoints(keyB)).toEqual([1]);
					// Flush an unrelated board C write through follower's cache scheduler as an observable completion barrier.
					fwC = follower.items({ board: 'C' }).window();
					await expect.poll(() => fwC!.status()).toBe('live');
					await expect.poll(() => followerCount.attemptedKeys().some((k) => k !== keyB)).toBe(true);
					expect(followerCount.attemptedCheckpoints(keyB)).toEqual([0]);
					expect(readRowTitle((await sharedStore.load(keyB))?.rows['r1']?.row)).toBe('v1');
				} finally {
					firstWrite.resolve();
					fwC?.dispose();
					lwB?.dispose();
					lwA.dispose();
					fwB.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}

			// Part D (P2.3): cache-incapable follower (even with lexicographically smaller tabId) never wins ownership over a cache-capable peer.
			{
				const { c, server, publish } = makeSimpleServer();
				const bus = createMemoryMultiTabBus();
				const leaderCount = countingCache();
				const cachedFollowerCount = countingCache();
				const leader = connect(c, {
					tabId: 'lead',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: leaderCount.cache,
					cacheSaveDebounceMs: 15,
					multiTab: { port: bus.createTabPort('lead'), locks: bus.locks }
				});
				const noCacheFollower = connect(c, {
					tabId: 'a-nocache',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					multiTab: { port: bus.createTabPort('a-nocache'), locks: bus.locks }
				});
				const cachedFollower = connect(c, {
					tabId: 'z-cached',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: cachedFollowerCount.cache,
					cacheSaveDebounceMs: 15,
					multiTab: { port: bus.createTabPort('z-cached'), locks: bus.locks }
				});
				const lwA = leader.items({ board: 'A' }).window();
				const fNoCacheB = noCacheFollower.items({ board: 'B' }).window();
				const fCachedB = cachedFollower.items({ board: 'B' }).window();
				try {
					await expect
						.poll(
							() =>
								lwA.status() === 'live' && fNoCacheB.status() === 'live' && fCachedB.status() === 'live'
						)
						.toBe(true);
					await expect.poll(() => cachedFollowerCount.checkpoints()).toEqual([0]);
					await publish({ id: 'r1', score: 2, title: 'cached-peer-wins' }, 'B');
					await expect.poll(() => cachedFollowerCount.checkpoints()).toEqual([0, 1]);
				} finally {
					lwA.dispose();
					fNoCacheB.dispose();
					fCachedB.dispose();
					leader.$client.dispose();
					noCacheFollower.$client.dispose();
					cachedFollower.$client.dispose();
					server.dispose();
				}
			}
		});
	});

	describe('Fix 8 & B4: WebSocket 32-read cap, non-HOL reads, legacy URL compatibility, and 0-RTT upgradeHello', () => {
		it('allows 32 concurrent WS reads, rejects 33rd with RateLimited, and never HOL-blocks reads behind a gated slow sub', async () => {
			const log = txLog();
			const feed = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (row) => row.id,
				sort: (row) => [row.score, row.id]
			});
			const c = contract({ items: feed });
			const snapGate = gate();
			const slowSubEntered = gate();
			const slowSubGate = gate();
			let entered = 0;
			const server = serve(
				c,
				{
					items: {
						async check({ params }) {
							if (params.board === 'slow-sub') {
								slowSubEntered.resolve();
								await slowSubGate.promise;
							}
						},
						async snapshot() {
							entered++;
							await snapGate.promise;
							return { at: 0, items: [], range: {}, next: 'end' };
						}
					}
				},
				{ log, authenticate: () => principal }
			);

			const sent: ServerWireFrame[] = [];
			const session = server.attachWebSocket(
				{
					send(raw) {
						sent.push(decodeServer(raw));
					},
					close() {}
				},
				principal
			);
			try {
				await session.onMessage(
					encodeWireFrame({
						t: 'hello',
						v: PROTOCOL_VERSION,
						contractVersion: c.version,
						clientId: 'ws-cap',
						term: 1
					})
				);

				const reads = Array.from({ length: 33 }, (_, i) =>
					session.onMessage(
						encodeWireFrame({
							t: 'req',
							op: 'snapshot',
							reqId: `req-${i}`,
							feed: 'items',
							params: { board: `b-${i}` },
							limit: 10
						})
					)
				);
				await expect.poll(() => entered).toBe(32);
				await expect
					.poll(() => sent.some((f) => f.t === 'res' && !f.ok && f.error._tag === 'RateLimited'))
					.toBe(true);
				snapGate.resolve();
				await Promise.all(reads);
				expect(sent.filter((f) => f.t === 'res' && f.ok)).toHaveLength(32);

				// Non-HOL: start gated slow sub, send snapshot req -> snapshot completes while slow sub is still blocked.
				const order: string[] = [];
				const subP = session
					.onMessage(
						encodeWireFrame({
							t: 'sub',
							add: [{ subId: 'slow', gen: 1, feed: 'items', params: { board: 'slow-sub' } }]
						})
					)
					.then(() => order.push('sub'));
				await slowSubEntered.promise;
				const snapP = session
					.onMessage(
						encodeWireFrame({
							t: 'req',
							op: 'snapshot',
							reqId: 'fast-snap',
							feed: 'items',
							params: { board: 'fast' },
							limit: 10
						})
					)
					.then(() => order.push('snap'));
				await snapP;
				expect(order).toEqual(['snap']);
				slowSubGate.resolve();
				await subP;
				expect(order).toEqual(['snap', 'sub']);
			} finally {
				snapGate.resolve();
				slowSubGate.resolve();
				session.onClose();
				server.dispose();
			}
		});

		it('B4: preserves legacy WebSocket URLs by default and with upgradeHello: false, even with multiTab + principalKey', async () => {
			const { c, server, publish } = makeSimpleServer();
			for (const upgradeHello of [undefined, false] as const) {
				const bus = createMemoryMultiTabBus();
				let capturedUrl = '';
				const sentFrames: ClientWireFrame[] = [];
				const inputUrl = 'ws://sync.test/ws?sig=a+b%2Fc&token=abc';
				const app = connect(c, {
					principalKey: 'secret-principal-key',
					multiTab: { port: bus.createTabPort('t1'), locks: bus.locks },
					transport: wsTransport(inputUrl, {
						upgradeHello,
						createWebSocket: createTestSocket(server, {
							useUpgradeHello: true,
							onUrl: (url) => {
								capturedUrl = url;
							},
							onClientFrame: (frame) => sentFrames.push(frame)
						})
					})
				});
				const win = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => win.status()).toBe('live');
					expect(capturedUrl).toBe(inputUrl);
					expect(capturedUrl).not.toContain('secret-principal-key');
					expect(sentFrames.filter((f) => f.t === 'hello')).toHaveLength(1);
					await publish({ id: 'r2', score: 2, title: 'legacy-ws-live' });
					await expect.poll(() => win.row('r2')?.title).toBe('legacy-ws-live');
				} finally {
					win.dispose();
					app.$client.dispose();
				}
			}
			server.dispose();
		});

		it('B4 & P1.5: namespaces upgradeHello under _sr_*, preserves app params/URLs/fragments, and ignores plain WS query params', async () => {
			const { c, server } = makeSimpleServer();
			try {
				// Ordinary app query params must NEVER be misinterpreted by readUpgradeHello; reserved _sr_* params are rejected by both client and server.
				expect(readUpgradeHello('/ws?clientId=mobile&term=summer&maxFrameBytes=4096&v=99')).toBeUndefined();
				expect(() =>
					readUpgradeHello(`/ws?${UPGRADE_HELLO_MARKER}=1&${UPGRADE_HELLO_PREFIX}v=${PROTOCOL_VERSION}`)
				).toThrowError(/Expected hello/i);
				expect(() => readUpgradeHello(`ws://sync.test/ws?${UPGRADE_HELLO_MARKER}=1&token=1`)).toThrowError(
					/Expected hello/i
				);
				expect(() => readUpgradeHello(`ws://sync.test/ws?${UPGRADE_HELLO_PREFIX}v=1&token=1`)).toThrowError(
					/Expected hello/i
				);

				const cases = [
					{ input: '//sync.example.test/api/ws', prefix: '//sync.example.test/api/ws?' },
					{ input: './ws?auth=x', prefix: './ws?auth=x&' },
					{ input: '../ws#frag', prefix: '../ws?', suffix: '#frag' },
					{
						input: 'ws://sync.test/ws?sig=a+b%2Fc',
						prefix: 'ws://sync.test/ws?sig=a+b%2Fc&'
					},
					{
						input: 'ws://sync.test/ws?v=99&clientId=mobile&term=summer&maxFrameBytes=4096',
						prefix: 'ws://sync.test/ws?v=99&clientId=mobile&term=summer&maxFrameBytes=4096&'
					}
				] as const;

				for (const item of cases) {
					let capturedUrl = '';
					const frames: ClientWireFrame[] = [];
					const app = connect(c, {
						multiTab: false,
						transport: wsTransport(item.input, {
							upgradeHello: true,
							createWebSocket: createTestSocket(server, {
								useUpgradeHello: true,
								onUrl: (url) => {
									capturedUrl = url;
								},
								onClientFrame: (frame) => frames.push(frame)
							})
						})
					});
					const win = app.items({ board: 'b1' }).window();
					try {
						await expect.poll(() => win.status()).toBe('live');
						expect(capturedUrl.startsWith(item.prefix)).toBe(true);
						expect(capturedUrl).toContain(`${UPGRADE_HELLO_MARKER}=1`);
						if ('suffix' in item) {
							expect(capturedUrl.endsWith(item.suffix)).toBe(true);
						}
						expect(frames.filter((f) => f.t === 'hello')).toHaveLength(0);
						expect(readUpgradeHello(capturedUrl)).toBeDefined();
					} finally {
						win.dispose();
						app.$client.dispose();
					}
				}

				// Client and configured server parser agree on rejecting reserved _sr_* params when upgradeHello is enabled.
				const reservedTransport = wsTransport(`ws://sync.test/ws?${UPGRADE_HELLO_MARKER}=1&token=1`, {
					upgradeHello: true,
					createWebSocket: createTestSocket(server, { useUpgradeHello: true })
				});
				expect(() =>
					reservedTransport.connectStream(
						{
							t: 'hello',
							v: PROTOCOL_VERSION,
							clientId: 'c1',
							contractVersion: c.version,
							term: 1
						},
						{ onOpen: () => {}, onLine: () => {}, onClose: () => {} }
					)
				).toThrowError(/reserved/i);

				// Echo absorption, duplicate-hello rejection, and echo racing with sync cancel
				const upgradeHello = readUpgradeHello(
					`/ws?${UPGRADE_HELLO_MARKER}=1&${UPGRADE_HELLO_PREFIX}v=${PROTOCOL_VERSION}&${UPGRADE_HELLO_PREFIX}clientId=dup&${UPGRADE_HELLO_PREFIX}contractVersion=${encodeURIComponent(c.version)}&${UPGRADE_HELLO_PREFIX}term=1`
				)!;
				const dupSent: ServerWireFrame[] = [];
				const dupSession = server.attachWebSocket(
					{
						send(raw) {
							dupSent.push(decodeServer(raw));
						},
						close() {}
					},
					principal,
					{ hello: upgradeHello }
				);
				try {
					expect(dupSent.some((f) => f.t === 'welcome')).toBe(true);
					await dupSession.onMessage(encodeWireFrame(upgradeHello));
					await expect(dupSession.onMessage(encodeWireFrame(upgradeHello))).rejects.toMatchObject({
						_tag: 'Protocol'
					});
				} finally {
					dupSession.onClose();
				}

				const raceHello = readUpgradeHello(
					`/ws?${UPGRADE_HELLO_MARKER}=1&${UPGRADE_HELLO_PREFIX}v=${PROTOCOL_VERSION}&${UPGRADE_HELLO_PREFIX}clientId=race&${UPGRADE_HELLO_PREFIX}contractVersion=${encodeURIComponent(c.version)}&${UPGRADE_HELLO_PREFIX}term=1`
				)!;
				const raceSession = server.attachWebSocket({ send() {}, close() {} }, principal, { hello: raceHello });
				try {
					const pHello = raceSession.onMessage(encodeWireFrame(raceHello));
					const pCancel = raceSession.onMessage(
						encodeWireFrame({ t: 'req', op: 'cancel', reqId: 'c1', targetReqId: 'missing' })
					);
					await expect(Promise.all([pHello, pCancel])).resolves.toBeDefined();
				} finally {
					raceSession.onClose();
				}
			} finally {
				server.dispose();
			}
		});
	});

	describe('R3 regressions (#1-#10)', () => {
		it('R3 #1 (P1): repeated refresh with oversized attachedRefs confirms every repair without stalling', async () => {
			const { c, server, publish } = makeSimpleServer({ maxFrameBytes: 1024, attachedCount: 25 });
			const frames: ClientWireFrame[] = [];
			let snapshotCalls = 0;
			const app = connect(c, {
				transport: recordingHttpTransport(server, {
					frames,
					onRequest(req) {
						if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
							snapshotCalls++;
						}
					}
				}),
				multiTab: false
			});
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				expect(snapshotCalls).toBe(1);

				// First, second, and third independent refreshes must each confirm cleanly with ACK and stay live.
				for (let cycle = 1; cycle <= 3; cycle++) {
					const ackBefore = frames.flatMap((f) => (f.t === 'ack' ? f.items : [])).length;
					await win.refresh();
					await expect.poll(() => win.status()).toBe('live');
					await expect
						.poll(() => frames.flatMap((f) => (f.t === 'ack' ? f.items : [])).length)
						.toBeGreaterThan(ackBefore);
					expect(win.error()).toBeUndefined();
				}

				await publish({ id: 'r2', score: 2, title: 'after-repeated-refresh' });
				await expect.poll(() => win.row('r2')?.title).toBe('after-repeated-refresh');
				expect(win.status()).toBe('live');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R3 #2 (P1): oversized follower query fails with Protocol without revoking healthy sibling windows', async () => {
			interface FilterQuery extends JsonObject {
				readonly ids: readonly string[];
			}
			const queryCodec = defineCodec<FilterQuery>({ decode: (v) => v, encode: (v) => v });
			const c = contract({
				items: collection('items', {
					params: paramsCodec,
					query: queryCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				})
			});
			const log = txLog();
			const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'initial' }]]);
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [...rows.values()],
							range: {},
							next: 'end'
						})
					}
				},
				{ log, authenticate: () => principal, limits: { maxFrameBytes: 512 } }
			);
			const bus = createMemoryMultiTabBus();
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const validWin = follower.items({ board: 'b1' }).window({ ids: ['ok'] });
			let oversizedWin: ReturnType<ReturnType<typeof follower.items>['window']> | undefined;
			try {
				await expect.poll(() => validWin.status()).toBe('live');
				expect(leader.$client.role()).toBe('leader');
				expect(follower.$client.role()).toBe('follower');
				expect(server.stats().router.subscriptions).toBe(1);

				oversizedWin = follower.items({ board: 'b1' }).window({
					ids: Array.from({ length: 30 }, () => crypto.randomUUID())
				});
				await expect.poll(() => oversizedWin!.error()?._tag).toBe('Protocol');

				// Existing valid sibling window MUST remain live with its 1 server subscription intact.
				expect(validWin.status()).toBe('live');
				expect(validWin.row('r1')?.title).toBe('initial');
				expect(server.stats().router.subscriptions).toBe(1);

				const next: Row = { id: 'r2', score: 2, title: 'still-live' };
				rows.set(next.id, next);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert(next);
				});
				await expect.poll(() => validWin.row('r2')?.title).toBe('still-live');
			} finally {
				oversizedWin?.dispose();
				validWin.dispose();
				follower.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		});

		it('R3 #3 (P1): 1 MiB WS follower action fails immediately with Protocol and rolls back with zero forwards', async () => {
			const inputCodec = defineCodec<{ readonly id: string; readonly title: string }>({
				decode: (v) => v,
				encode: (v) => v
			});
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				actions: (action) => ({
					rename: action({
						input: inputCodec,
						apply: (tx, input) => tx.patch(input.id, { title: input.title })
					})
				})
			});
			const c = contract({ items });
			const log = txLog();
			const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'initial' }]]);
			let commits = 0;
			let forwardedActions = 0;
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [...rows.values()],
							range: {},
							next: 'end'
						}),
						actions: {
							rename: {
								check: () => {},
								commit: ({ input, emit }) => {
									commits++;
									const updated = { ...rows.get(input.id)!, title: input.title };
									rows.set(input.id, updated);
									emit.upsert(updated);
								}
							}
						}
					}
				},
				{ log, authenticate: () => principal, limits: { maxFrameBytes: DEFAULT_MAX_FRAME_BYTES } }
			);
			const bus = createMemoryMultiTabBus();
			const makeWs = () =>
				wsTransport('ws://sync.test/ws', {
					createWebSocket: createTestSocket(server, {
						onClientFrame: (frame) => {
							if (frame.t === 'req' && frame.op === 'action') {
								forwardedActions++;
							}
						}
					})
				});
			const leader = connect(c, {
				tabId: 'leader',
				transport: makeWs(),
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c, {
				tabId: 'follower',
				transport: makeWs(),
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			const fw = follower.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => fw.status()).toBe('live');
				expect(leader.$client.role()).toBe('leader');
				expect(follower.$client.role()).toBe('follower');

				// 1 MiB text input + JSON frame envelope exceeds the 1 MiB negotiated maxFrameBytes.
				await expect(
					follower.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'x'.repeat(1024 * 1024) })
				).rejects.toMatchObject({ _tag: 'Protocol', retryable: false });

				expect(fw.row('r1')?.title).toBe('initial');
				expect(forwardedActions).toBe(0);
				expect(commits).toBe(0);
				expect(follower.$client.stats().pendingActions).toBe(0);
			} finally {
				fw.dispose();
				follower.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		});

		it('R3 #4 (P1): suspended follower enforces revocation on resume and re-registers after leader expiry', async () => {
			// (a) Revocation while suspended must be enforced immediately on resume even when leader term is unchanged.
			{
				let allowBoardB = true;
				const log = txLog();
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'secret' }]]);
				const server = serve(
					c,
					{
						items: {
							check: ({ params }) => {
								if (params.board === 'B' && !allowBoardB) {
									throw syncError('Forbidden', 'Board B revoked');
								}
							},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [...rows.values()],
								range: {},
								next: 'end'
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = createMemoryMultiTabBus();
				const followerPage = new EventTarget();
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				let follower!: ReturnType<typeof connect<typeof c.feeds>>;
				{
					using _add = stubGlobal('addEventListener', followerPage.addEventListener.bind(followerPage));
					using _rem = stubGlobal('removeEventListener', followerPage.removeEventListener.bind(followerPage));
					follower = connect(c, {
						tabId: 'follower',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
				}
				const lwA = leader.items({ board: 'A' }).window();
				const fwB = follower.items({ board: 'B' }).window();
				try {
					await expect.poll(() => lwA.status() === 'live' && fwB.status() === 'live').toBe(true);
					expect(fwB.row('r1')?.title).toBe('secret');
					const termBefore = leader.$client.term();

					followerPage.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
					allowBoardB = false;
					server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'B' }));

					followerPage.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
					expect(leader.$client.term()).toBe(termBefore);
					await expect.poll(() => fwB.status()).toBe('revoked');
					expect(fwB.row('r1')).toBeUndefined();
				} finally {
					lwA.dispose();
					fwB.dispose();
					follower.$client.dispose();
					leader.$client.dispose();
					server.dispose();
				}
			}

			// (b) Follower suspended past leader expiry re-registers on resume with 1 active server sub and receives updates.
			{
				const { c, server, publish } = makeSimpleServer();
				const bus = createMemoryMultiTabBus();
				const followerPage = new EventTarget();
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks, staleLeaderTimeoutMs: 120 }
				});
				let follower!: ReturnType<typeof connect<typeof c.feeds>>;
				{
					using _add = stubGlobal('addEventListener', followerPage.addEventListener.bind(followerPage));
					using _rem = stubGlobal('removeEventListener', followerPage.removeEventListener.bind(followerPage));
					follower = connect(c, {
						tabId: 'follower',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks, staleLeaderTimeoutMs: 120 }
					});
				}
				const lwA = leader.items({ board: 'A' }).window();
				const fwB = follower.items({ board: 'B' }).window();
				try {
					await expect.poll(() => lwA.status() === 'live' && fwB.status() === 'live').toBe(true);
					await expect.poll(() => server.stats().router.subscriptions).toBe(2);

					followerPage.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
					// Wait for leader to expire the silent suspended follower and drop its server subscription.
					await expect.poll(() => server.stats().router.subscriptions).toBe(1);

					followerPage.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
					await expect.poll(() => server.stats().router.subscriptions).toBe(2);
					await expect.poll(() => fwB.status()).toBe('live');

					await publish({ id: 'r2', score: 2, title: 'after-expiry-resume' }, 'B');
					await expect.poll(() => fwB.row('r2')?.title).toBe('after-expiry-resume');
				} finally {
					lwA.dispose();
					fwB.dispose();
					follower.$client.dispose();
					leader.$client.dispose();
					server.dispose();
				}
			}
		});

		it('R3 #5 (P2): abandoned replay: false grants are not reused on reconnect and 3.3 finalizeSnapshot stays compatible', async () => {
			// (a) Interrupted ACK -> disconnect -> offline edit -> reconnect with replay: false fetches 2 full snapshots.
			const { c, server, publish } = makeSimpleServer({ replay: false });
			let snapshotCalls = 0;
			const sharedCache = memoryCacheAdapter();
			const ackBlocked = gate();
			const app1 = connect(c, {
				tabId: 'tab-1',
				principalKey: 'p1',
				cache: sharedCache,
				multiTab: false,
				transport: recordingHttpTransport(server, {
					onRequest(req, decoded) {
						if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
							snapshotCalls++;
						}
						if (decoded?.some((f) => f.t === 'ack')) {
							ackBlocked.resolve();
							return Promise.resolve(new Response(null, { status: 503 }));
						}
						return undefined;
					}
				})
			});
			const win1 = app1.items({ board: 'b1' }).window();
			let app2: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let win2: ReturnType<ReturnType<typeof app1.items>['window']> | undefined;
			try {
				await ackBlocked.promise;
				await expect.poll(() => snapshotCalls).toBe(1);
				// Disconnect before ACK confirms the snapshot cut.
				win1.dispose();
				app1.$client.dispose();

				await publish({ id: 'r2', score: 2, title: 'offline-edit' });

				// Reconnect with the same cached checkpoint: abandoned grant must NOT allow resume.
				app2 = connect(c, {
					tabId: 'tab-1',
					principalKey: 'p1',
					cache: sharedCache,
					multiTab: false,
					transport: recordingHttpTransport(server, {
						onRequest(req) {
							if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
								snapshotCalls++;
							}
						}
					})
				});
				win2 = app2.items({ board: 'b1' }).window();
				await expect.poll(() => win2!.status()).toBe('live');
				expect(snapshotCalls).toBe(2);
				expect(win2.row('r2')?.title).toBe('offline-edit');
			} finally {
				win1.dispose();
				app1.$client.dispose();
				win2?.dispose();
				app2?.$client.dispose();
				server.dispose();
			}

			// (b) 3.3 ServerKernel.finalizeSnapshot(...) public compatibility without passing principalId.
			const directLog = txLog();
			const kernel = new ServerKernel(c, directLog);
			const sink = {
				writeFrame: () => true,
				writeCoalescedDelta: () => true,
				writeHeartbeat: () => true,
				bufferedBytes: () => 0,
				close: () => {}
			};
			kernel.handleHello(
				'conn-1',
				principal,
				{ t: 'hello', v: PROTOCOL_VERSION, clientId: 'c1', contractVersion: c.version, term: 1 },
				sink
			);
			const scopeKey = makeScopeKey('items', { board: 'b1' });
			const finalized = kernel.finalizeSnapshot(principal.tenantId, 'items', scopeKey, {
				at: directLog.head(principal.tenantId),
				items: [{ key: 'r1', rev: 1, row: { id: 'r1', score: 1, title: 'v33' }, sortKey: [1, 'r1'] }],
				range: {},
				next: 'end'
			});
			const applied = kernel.applySubResults(
				'conn-1',
				{
					t: 'sub',
					add: [
						{
							subId: 's1',
							gen: 1,
							feed: 'items',
							params: { board: 'b1' },
							at: finalized.at,
							epoch: finalized.epoch
						}
					]
				},
				[{ subId: 's1', gen: 1, sourceScopes: [makeSourceScope(principal.tenantId, 'items', { board: 'b1' })] }]
			);
			expect(applied.frame.results[0]).toMatchObject({ subId: 's1', gen: 1, status: 'resumed' });
		});

		it('R3 #6 (P2): cache handoff writes checkpoint 1 once across pagehide, dispose, and abdicate while accepting different records at the same checkpoint', async () => {
			for (const mode of ['pagehide', 'dispose', 'abdicate'] as const) {
				const log = txLog();
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const rows: Row[] = [
					{ id: 'r1', score: 1, title: 'initial' },
					{ id: 'r2', score: 2, title: 'page-2' }
				];
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: ({ after }) => {
								const items = after === 'p2' ? [rows[1]!] : [rows[0]!];
								return {
									at: log.head(principal.tenantId),
									items,
									range: {},
									next: after === 'p2' ? 'end' : 'p2'
								};
							}
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = createMemoryMultiTabBus();
				const sharedStore = memoryCacheAdapter();
				const leaderCache = countingCache(sharedStore);
				const followerCache = countingCache(sharedStore);
				const winTarget = new EventTarget();
				let leader!: ReturnType<typeof connect<typeof c.feeds>>;
				{
					using _add = stubGlobal('addEventListener', winTarget.addEventListener.bind(winTarget));
					using _rem = stubGlobal('removeEventListener', winTarget.removeEventListener.bind(winTarget));
					leader = connect(c, {
						tabId: 'leader',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: leaderCache.cache,
						cacheSaveDebounceMs: 5000,
						multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
					});
				}
				const follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: followerCache.cache,
					cacheSaveDebounceMs: 30,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				const lw = leader.items({ board: 'b1' }).window({ limit: 1 });
				const fw = follower.items({ board: 'b1' }).window({ limit: 1 });
				try {
					await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
					await expect.poll(() => leaderCache.checkpoints()).toEqual([0]);

					const updated: Row = { id: 'r1', score: 1, title: `cp1-${mode}` };
					rows[0] = updated;
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert(updated);
					});
					await expect.poll(() => fw.row('r1')?.title).toBe(`cp1-${mode}`);

					if (mode === 'pagehide') {
						winTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
					} else if (mode === 'dispose') {
						leader.$client.dispose();
					} else {
						leader.$client.abdicate();
					}

					await expect.poll(() => leaderCache.checkpoints()).toEqual([0, 1]);
					await expect.poll(() => follower.$client.role()).toBe('leader');

					// Extend at the SAME checkpoint 1: legitimate different record MUST be accepted, proving no false dedupe,
					// and checkpoint 1 was NOT written before extend() (so total follower writes === 1, for the extended record!).
					const key = leaderCache.keys()[0]!;
					await expect.poll(async () => (await sharedStore.load(key))?.ids).toEqual(['r1']);
					await fw.extend();
					await expect.poll(async () => (await sharedStore.load(key))?.ids).toEqual(['r1', 'r2']);
					expect(leaderCache.checkpoints()).toEqual([0, 1]);
					expect(followerCache.checkpoints()).toEqual([1]);
				} finally {
					lw.dispose();
					fw.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}
		});

		it('R3 #7 (P2): delayed action receipt does not hide authoritative canonicalized or subsequent lens updates', async () => {
			const { c, boardRows, server } = makePickLensServer({ canonicalize: true });
			const receiptHeld = gate();
			const releaseReceipt = gate();
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, {
					async fetch(input, init) {
						const req = new Request(input, init);
						const res = await server.fetch(req);
						if (new URL(req.url).pathname.includes('/actions/rename')) {
							receiptHeld.resolve();
							await releaseReceipt.promise;
						}
						return res;
					}
				})
			});
			const sourceWin = app.items({ board: 'b1' }).window();
			const lensWin = app.summary({ board: 'b1' }).window();
			try {
				await expect.poll(() => sourceWin.status() === 'live' && lensWin.status() === 'live').toBe(true);

				const pending = app.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'first' });
				await receiptHeld.promise;

				// Authoritative canonicalized delta ('FIRST') with mutationId retires optimistic 'first' BEFORE receipt arrives!
				await expect.poll(() => sourceWin.row('r1')?.title).toBe('FIRST');
				await expect.poll(() => lensWin.row('r1')?.title).toBe('FIRST');

				// Subsequent authoritative update ('second') ALSO appears immediately on both source and lens BEFORE receipt!
				const second: Row = { id: 'r1', score: 1, title: 'second' };
				boardRows.get('b1')!.set('r1', second);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert(second);
				});
				await expect.poll(() => sourceWin.row('r1')?.title).toBe('second');
				await expect.poll(() => lensWin.row('r1')?.title).toBe('second');

				releaseReceipt.resolve();
				await pending;
				expect(app.$client.stats().pendingActions).toBe(0);
			} finally {
				releaseReceipt.resolve();
				sourceWin.dispose();
				lensWin.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R3 #8 (P2): unrelated pick lens does not retain completed mutations for another scope', async () => {
			const { c, boardRows, server } = makePickLensServer({
				boards: {
					A: [{ id: 'ra1', score: 1, title: 'a-0' }],
					B: [{ id: 'rb1', score: 1, title: 'b-0' }]
				}
			});
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
			});
			const sourceA = app.items({ board: 'A' }).window();
			const lensB = app.summary({ board: 'B' }).window();
			try {
				await expect.poll(() => sourceA.status() === 'live' && lensB.status() === 'live').toBe(true);

				// Complete 300 optimistic edits on Board A while Board B's pick lens stays open.
				for (let i = 1; i <= 300; i++) {
					await app.items({ board: 'A' }).act.rename({ id: 'ra1', title: `a-${i}` });
				}
				await expect.poll(() => app.$client.stats().pendingActions).toBe(0);
				expect(sourceA.row('ra1')?.title).toBe('a-300');

				// If any Board A mutation remained in #lensMutations, any subsequent drain would call #notifyLenses()
				// and notify Board B's lens row subscriber. With 0/300 retained, Board B receives 0 spurious notifications.
				let spuriousLensNotifications = 0;
				const unsub = lensB.subscribeRow('rb1', () => {
					spuriousLensNotifications++;
				});
				try {
					const extra: Row = { id: 'ra2', score: 2, title: 'probe' };
					boardRows.get('A')!.set('ra2', extra);
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'A' } }, (emit) => {
						emit.upsert(extra);
					});
					await expect.poll(() => sourceA.row('ra2')?.title).toBe('probe');
					expect(spuriousLensNotifications).toBe(0);
				} finally {
					unsub();
				}
			} finally {
				sourceA.dispose();
				lensB.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R3 #9 (P2): async row decoding batches Solid notifications so two observers never tear', async () => {
			const asyncRowCodec = defineCodec<Row>({
				decode: async (input) => {
					if (
						!isJsonObject(input) ||
						typeof input.id !== 'string' ||
						typeof input.score !== 'number' ||
						typeof input.title !== 'string'
					) {
						throw syncError('Validation', 'Invalid row');
					}
					return { id: input.id, score: input.score, title: input.title };
				},
				encode: (value) => value
			});
			const items = collection('items', {
				params: paramsCodec,
				item: asyncRowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const rows = new Map<string, Row>();
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [...rows.values()],
							range: {},
							next: 'end'
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
			});
			const rawWin = app.items({ board: 'b1' }).window();
			const observed: string[] = [];
			let disposeRoot!: () => void;
			let viewA!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
			let viewB!: ReturnType<typeof useWindow<Row, undefined, Readonly<Record<never, never>>>>;
			createRoot((dispose) => {
				disposeRoot = dispose;
				viewA = useWindow(() => rawWin);
				viewB = useWindow(() => rawWin);
				const rowA = viewA.row('r1');
				const rowB = viewB.row('r1');
				createEffect(() => {
					observed.push(`${rowA()?.title ?? 'undefined'}/${rowB()?.title ?? 'undefined'}`);
				});
			});
			try {
				await expect.poll(() => viewA.status()).toBe('live');
				const next: Row = { id: 'r1', score: 1, title: 'next' };
				rows.set('r1', next);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert(next);
				});
				await expect.poll(() => observed.at(-1)).toBe('next/next');
				expect(observed).toEqual(['undefined/undefined', 'next/next']);
			} finally {
				disposeRoot();
				rawWin.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R3 #10 & R4 #10 (P2): tombstone heap stays bounded under both hot-key replacement and mixed pruning workloads', () => {
			const replica = new ReplicaStore();
			replica.openWindow({
				subId: 'live',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.openWindow({
				subId: 'lagging',
				feedName: 'items',
				scopeKey: 'scope-1',
				gen: 1,
				isValue: false,
				queryKey: ''
			});
			replica.applySnapshot('live', 1, { epoch: 'e1', at: 1, items: [], range: {}, next: 'end' });
			replica.applySnapshot('lagging', 1, { epoch: 'e1', at: 1, items: [], range: {}, next: 'end' });

			let seq = 1;
			// 4,000 distinct removals followed by 4,000 hot-row removals (mixed workload from R4 #10).
			for (let i = 0; i < 4000; i++) {
				replica.applyDelta('live', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'remove', key: `d-${i}`, rev: seq }]
				});
			}
			const distinctEnd = seq;
			for (let i = 0; i < 4000; i++) {
				replica.applyDelta('live', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'upsert', key: 'hot', rev: seq, row: { id: 'hot', i } }]
				});
				replica.applyDelta('live', 1, {
					epoch: 'e1',
					fromExclusive: seq,
					throughInclusive: ++seq,
					ops: [{ op: 'remove', key: 'hot', rev: seq }]
				});
			}

			const scope = replica.replicas.get('scope-1')!;
			expect(scope.tombstones.size).toBe(4001);
			expect(scope.tombstones.get('hot')?.at).toBe(seq);

			// Sibling catches up through all 4,000 distinct removals: only 'hot' remains AND heap must be compacted.
			replica.applyDelta('lagging', 1, {
				epoch: 'e1',
				fromExclusive: 1,
				throughInclusive: distinctEnd,
				ops: []
			});
			expect(scope.tombstones.size).toBe(1);

			// Advancing lagging from distinctEnd to seq - 1 must pop ZERO obsolete heap positions (would pop ~3,999 uncompacted).
			const popSpy = vi.spyOn(Array.prototype, 'pop');
			try {
				replica.applyDelta('lagging', 1, {
					epoch: 'e1',
					fromExclusive: distinctEnd,
					throughInclusive: seq - 1,
					ops: []
				});
				expect(popSpy).toHaveBeenCalledTimes(0);
			} finally {
				popSpy.mockRestore();
			}
			expect(scope.tombstones.size).toBe(1);

			// Advancing lagging to seq retires the final tombstone and advances prunedThrough.
			replica.applyDelta('lagging', 1, {
				epoch: 'e1',
				fromExclusive: seq - 1,
				throughInclusive: seq,
				ops: []
			});
			expect(scope.tombstones.size).toBe(0);
			expect(scope.prunedThrough).toBe(seq);
		});
	});

	describe('Round 4 Astra 6.3 regression fixes', () => {
		it('R4 #1 (P1): two back-to-back awaited refreshes with delayed registration keep window live and receiving commits', async () => {
			const { c, server, publish } = makeSimpleServer({ maxFrameBytes: 1024, attachedCount: 25 });
			const app = connect(c, {
				multiTab: false,
				transport: recordingHttpTransport(server, {
					async onRequest(_req, decoded) {
						if (decoded?.some((f) => f.t === 'sub' && (f.add?.length ?? 0) > 0)) {
							await new Promise((resolve) => setTimeout(resolve, 40));
						}
					}
				})
			});
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');

				// Two consecutive explicit refreshes completed before delayed registration replies arrive.
				await win.refresh();
				await win.refresh();

				await expect.poll(() => win.status()).toBe('live');
				expect(win.error()).toBeUndefined();

				await publish({ id: 'r2', score: 2, title: 'after-double-refresh' });
				await expect.poll(() => win.row('r2')?.title).toBe('after-double-refresh');
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R4 #2 (P1): silent follower heartbeat expiry re-establishes session and subscriptions on recovery', async () => {
			const { c, server, publish } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const rawFollowerPort = bus.createTabPort('follower');
			let suppressOutgoing = false;
			const followerPort = {
				send(message: string) {
					if (!suppressOutgoing) {
						rawFollowerPort.send(message);
					}
				},
				onMessage: (listener: (message: string) => void) => rawFollowerPort.onMessage(listener),
				dispose: () => rawFollowerPort.dispose()
			};
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: {
					port: bus.createTabPort('leader'),
					locks: bus.locks,
					staleLeaderTimeoutMs: 120
				}
			});
			const follower = connect(c, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: {
					port: followerPort,
					locks: bus.locks,
					staleLeaderTimeoutMs: 120
				}
			});
			const fw = follower.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => leader.$client.role()).toBe('leader');
				await expect.poll(() => fw.status()).toBe('live');
				expect(server.stats().router.subscriptions).toBe(1);
				const initialTerm = leader.$client.term();

				// Silently stall follower outgoing messages without any pagehide event until leader expires it.
				suppressOutgoing = true;
				await expect.poll(() => server.stats().router.subscriptions).toBe(0);

				// Commit while follower is silently expired.
				await publish({ id: 'r2', score: 2, title: 'missed-while-silent' });

				// Restore follower heartbeats: leader term is unchanged, yet follower must reset & re-register.
				suppressOutgoing = false;
				await expect.poll(() => server.stats().router.subscriptions).toBe(1);
				expect(leader.$client.term()).toBe(initialTerm);
				await expect.poll(() => fw.row('r2')?.title).toBe('missed-while-silent');

				await publish({ id: 'r3', score: 3, title: 'after-recovery' });
				await expect.poll(() => fw.row('r3')?.title).toBe('after-recovery');
			} finally {
				fw.dispose();
				follower.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		});

		it('R4 #3 (P1): cache handoff deduplicates running writes on close/abdicate, skips late-joiner duplicates, and recovers on failure/rejection', async () => {
			// (a) & (b): Running owner write during window close and abdication writes checkpoint 1 ONCE.
			for (const mode of ['close', 'abdicate'] as const) {
				const { c, server, publish } = makeSimpleServer();
				const bus = createMemoryMultiTabBus();
				const sharedStore = memoryCacheAdapter();
				const writeGate = gate();
				const writeStarted = gate();
				const leaderCache = countingCache(sharedStore, {
					async beforeSave(_key, record) {
						if (record.checkpoint === 1) {
							writeStarted.resolve();
							await writeGate.promise;
						}
					}
				});
				const followerCache = countingCache(sharedStore);
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: leaderCache.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: followerCache.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				const lw = leader.items({ board: 'b1' }).window();
				const fw = follower.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
					await expect.poll(() => leaderCache.checkpoints()).toEqual([0]);

					await publish({ id: 'r1', score: 1, title: `running-${mode}` });
					await expect.poll(() => fw.row('r1')?.title).toBe(`running-${mode}`);
					await writeStarted.promise;

					if (mode === 'close') {
						lw.dispose();
					} else {
						leader.$client.abdicate();
						await expect.poll(() => follower.$client.role()).toBe('leader');
					}

					// Let the running write complete and settle; follower must NOT duplicate checkpoint 1.
					writeGate.resolve();
					await expect.poll(() => leaderCache.checkpoints()).toEqual([0, 1]);
					await new Promise((resolve) => setTimeout(resolve, 60));
					expect(followerCache.checkpoints()).toEqual([]);
				} finally {
					writeGate.resolve();
					lw.dispose();
					fw.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}

			// (c): Late follower joining after initial save does not duplicate checkpoint 0 on handoff.
			{
				const { c, server } = makeSimpleServer();
				const bus = createMemoryMultiTabBus();
				const sharedStore = memoryCacheAdapter();
				const leaderCache = countingCache(sharedStore);
				const followerCache = countingCache(sharedStore);
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: leaderCache.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const lw = leader.items({ board: 'b1' }).window();
				let follower: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let fw: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
				try {
					await expect.poll(() => lw.status()).toBe('live');
					await expect.poll(() => leaderCache.checkpoints()).toEqual([0]);

					follower = connect(c, {
						tabId: 'follower',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: followerCache.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
					fw = follower.items({ board: 'b1' }).window();
					await expect.poll(() => fw!.status()).toBe('live');

					leader.$client.abdicate();
					await expect.poll(() => follower!.$client.role()).toBe('leader');
					await new Promise((resolve) => setTimeout(resolve, 60));
					expect(leaderCache.checkpoints()).toEqual([0]);
					expect(followerCache.checkpoints()).toEqual([]);
				} finally {
					lw.dispose();
					fw?.dispose();
					leader.$client.dispose();
					follower?.$client.dispose();
					server.dispose();
				}
			}

			// (d): Captured owner save throws OR returns false -> successor persists checkpoint 1 cleanly.
			for (const failure of ['throw', 'false'] as const) {
				const { c, server, publish } = makeSimpleServer();
				const bus = createMemoryMultiTabBus();
				const sharedStore = memoryCacheAdapter();
				const failingLeaderCache: CacheAdapter = {
					load: (k) => sharedStore.load(k),
					delete: (k) => sharedStore.delete(k),
					clearAll: () => sharedStore.clearAll(),
					async saveAtomic(key, record, expectedVersion) {
						if (record.checkpoint === 1) {
							if (failure === 'throw') {
								throw new Error('simulated storage write failure');
							}
							return false;
						}
						return sharedStore.saveAtomic(key, record, expectedVersion);
					}
				};
				const followerCache = countingCache(sharedStore);
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: failingLeaderCache,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: followerCache.cache,
					cacheSaveDebounceMs: 20,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				const lw = leader.items({ board: 'b1' }).window();
				const fw = follower.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
					await publish({ id: 'r1', score: 1, title: `saved-by-successor-${failure}` });
					await expect.poll(() => fw.row('r1')?.title).toBe(`saved-by-successor-${failure}`);

					leader.$client.dispose();
					await expect.poll(() => follower.$client.role()).toBe('leader');
					await expect.poll(() => followerCache.checkpoints()).toEqual([1]);
					const key = followerCache.keys()[0]!;
					expect((await sharedStore.load(key))?.checkpoint).toBe(1);
					expect(readRowTitle((await sharedStore.load(key))?.rows['r1']?.row)).toBe(
						`saved-by-successor-${failure}`
					);
				} finally {
					lw.dispose();
					fw.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}
		});

		it('R4 #4 (P1): re-subscribing inside a row listener does not repeat notification within the same change', async () => {
			const { c, server, publish } = makeSimpleServer();
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
			});
			const win = app.items({ board: 'b1' }).window();
			let invocations = 0;
			let unsubscribe: (() => void) | undefined;
			const keeper = win.subscribeRow('r1', () => {});
			const onRow = () => {
				invocations++;
				if (invocations < 10) {
					unsubscribe?.();
					unsubscribe = win.subscribeRow('r1', onRow);
				}
			};
			try {
				await expect.poll(() => win.status()).toBe('live');
				unsubscribe = win.subscribeRow('r1', onRow);
				invocations = 0;

				await publish({ id: 'r1', score: 1, title: 'single-update' });
				await expect.poll(() => win.row('r1')?.title).toBe('single-update');
				expect(invocations).toBe(1);
			} finally {
				keeper();
				unsubscribe?.();
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R4 #5 (P1): row key "__proto__" with caching enabled allows clean window and client disposal', async () => {
			const { c, server, publish } = makeSimpleServer();
			const cache = countingCache(memoryCacheAdapter());
			const app = connect(c, {
				multiTab: false,
				cache: cache.cache,
				cacheSaveDebounceMs: 5000,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
			});
			const win = app.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => win.status()).toBe('live');
				await publish({ id: '__proto__', score: 2, title: 'proto-safe' });
				await expect.poll(() => win.row('__proto__')?.title).toBe('proto-safe');

				expect(() => win.dispose()).not.toThrow();
				await expect.poll(() => server.stats().router.subscriptions).toBe(0);
				expect(() => app.$client.dispose()).not.toThrow();
				await expect.poll(() => cache.checkpoints()).toEqual([0, 1]);
				const saved = await cache.inner.load(cache.keys()[0]!);
				expect(saved && Object.hasOwn(saved.rows, '__proto__')).toBe(true);
			} finally {
				win.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R4 #6 (P2): cancelled follower refresh on replay: false feed does not leave a reusable grant', async () => {
			const { c, server, publish } = makeSimpleServer({ replay: false });
			const bus = createMemoryMultiTabBus();
			let snapshotCalls = 0;
			let interceptNextRefresh = false;
			const refreshAbort = new AbortController();
			const followerTarget = new EventTarget();
			const leader = connect(c, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			let follower!: ReturnType<typeof connect<typeof c.feeds>>;
			{
				using _add = stubGlobal('addEventListener', followerTarget.addEventListener.bind(followerTarget));
				using _rem = stubGlobal('removeEventListener', followerTarget.removeEventListener.bind(followerTarget));
				follower = connect(c, {
					tabId: 'follower',
					transport: recordingHttpTransport(server, {
						async onRequest(req) {
							if (new URL(req.url).pathname.endsWith('/items') && req.method === 'POST') {
								snapshotCalls++;
								if (interceptNextRefresh) {
									interceptNextRefresh = false;
									// Server finishes finalizing & granting the snapshot BEFORE client cancels.
									const response = await server.fetch(req);
									refreshAbort.abort();
									return response;
								}
							}
							return undefined;
						}
					}),
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
			}
			const fw = follower.items({ board: 'b1' }).window();
			try {
				await expect.poll(() => leader.$client.role()).toBe('leader');
				await expect.poll(() => fw.status()).toBe('live');
				expect(snapshotCalls).toBe(1);

				interceptNextRefresh = true;
				await expect(fw.refresh(refreshAbort.signal)).rejects.toMatchObject({ _tag: 'Cancelled' });
				expect(snapshotCalls).toBe(2);

				// Suspend follower, commit offline edit, resume on same leader connection: must fetch full snapshot #3.
				followerTarget.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
				await expect.poll(() => follower.$client.isConnected()).toBe(false);

				await publish({ id: 'r2', score: 2, title: 'offline-after-cancel' });

				followerTarget.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
				await expect.poll(() => fw.row('r2')?.title).toBe('offline-after-cancel');
				await expect.poll(() => fw.status()).toBe('live');
				expect(snapshotCalls).toBe(3);
			} finally {
				fw.dispose();
				follower.$client.dispose();
				leader.$client.dispose();
				server.dispose();
			}
		});

		it('R4 #7 (P2): repairing pick lens keeps optimistic overlay until replacement snapshot covers the mutation', async () => {
			const commitGate = gate();
			const lensRepairGate = gate();
			const lensRepairStarted = gate();
			const { c, server } = makePickLensServer({
				boards: { b1: [{ id: 'r1', score: 1, title: 'start' }] },
				canonicalize: true,
				beforeCommit: () => commitGate.promise,
				async beforeLensSnapshot(callCount) {
					if (callCount === 2) {
						lensRepairStarted.resolve();
						await lensRepairGate.promise;
					}
				}
			});
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
			});
			const sourceWin = app.items({ board: 'b1' }).window();
			const lensWin = app.summary({ board: 'b1' }).window();
			try {
				await expect.poll(() => sourceWin.status() === 'live' && lensWin.status() === 'live').toBe(true);
				expect(lensWin.row('r1')?.title).toBe('start');

				const actPromise = app.items({ board: 'b1' }).act.rename({ id: 'r1', title: 'fresh' });
				await expect.poll(() => sourceWin.row('r1')?.title).toBe('fresh');
				expect(lensWin.row('r1')?.title).toBe('fresh');

				// Reset ONLY the lens and hold its replacement snapshot while source settles.
				server.resetScope('summary', { tenantId: principal.tenantId, params: { board: 'b1' } });
				await lensRepairStarted.promise;
				expect(lensWin.status()).toBe('repairing');
				expect(lensWin.row('r1')?.title).toBe('fresh');

				commitGate.resolve();
				await actPromise;
				await expect.poll(() => sourceWin.row('r1')?.title).toBe('FRESH');
				// Repairing lens must keep its optimistic 'fresh' overlay (NOT drop back to 'start').
				expect(lensWin.row('r1')?.title).toBe('fresh');

				lensRepairGate.resolve();
				await expect.poll(() => lensWin.status()).toBe('live');
				expect(lensWin.row('r1')?.title).toBe('FRESH');
			} finally {
				commitGate.resolve();
				lensRepairGate.resolve();
				sourceWin.dispose();
				lensWin.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R4 #8 (P2): pick lens changing source scope from board A to board B releases completed board A mutations (0/300 retained)', async () => {
			v8.setFlagsFromString('--expose_gc');
			const runGc = vm.runInNewContext('gc') as () => void;
			const encodedInputs: WeakRef<object>[] = [];
			let activeBoard = 'board-a';
			const { c, server } = makePickLensServer({
				boards: {
					'board-a': [{ id: 'a1', score: 1, title: 'a-init' }],
					'board-b': [{ id: 'b1', score: 1, title: 'b-init' }]
				},
				encodeInput: (v) => {
					const boxed = { ...v, marker: { label: v.title } };
					encodedInputs.push(new WeakRef(boxed));
					return boxed;
				},
				resolveLensBoard: () => activeBoard
			});
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
			});
			const sourceA = app.items({ board: 'board-a' }).window();
			const lensWin = app.summary({ board: 'shared' }).window();
			try {
				await expect.poll(() => sourceA.status() === 'live' && lensWin.status() === 'live').toBe(true);
				expect(lensWin.ids()).toEqual(['a1']);

				// Switch lens from board A to board B via reset.
				activeBoard = 'board-b';
				server.resetScope('summary', { tenantId: principal.tenantId, params: { board: 'shared' } });
				await expect.poll(() => lensWin.status() === 'live' && lensWin.ids().join(',')).toBe('b1');

				for (let i = 0; i < 300; i++) {
					await app.items({ board: 'board-a' }).act.rename({ id: 'a1', title: `edit-${i}` });
				}
				await expect.poll(() => sourceA.row('a1')?.title).toBe('edit-299');
				expect(app.$client.stats().pendingActions).toBe(0);

				// Force GC while lensWin is STILL OPEN: 0/300 board-A mutations may be retained.
				for (let pass = 0; pass < 3; pass++) {
					runGc();
					await new Promise((resolve) => setTimeout(resolve, 10));
				}
				const retained = encodedInputs.filter((ref) => ref.deref() !== undefined).length;
				expect(retained).toBe(0);
			} finally {
				sourceA.dispose();
				lensWin.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R4 #9 (P2): cache preserves undefined vs null meta, re-persists after clearAll + reopen, and retires closed-window fingerprints', async () => {
			// (a) & (b): meta omitted -> null at the same checkpoint, and clearAll + reopen persists again.
			const log = txLog();
			const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				meta: metaCodec
			});
			const c = contract({ items });
			let currentMeta: JsonValue | undefined = undefined;
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: 'r1', score: 1, title: 'm1' }],
							meta: currentMeta,
							range: {},
							next: 'end'
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const sharedStore = memoryCacheAdapter();
			const cache = countingCache(sharedStore);
			const app = connect(c, {
				multiTab: false,
				cache: cache.cache,
				cacheSaveDebounceMs: 10,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
			});
			const w1 = app.items({ board: 'b1' }).window();
			let w2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
			try {
				await expect.poll(() => w1.status()).toBe('live');
				await expect.poll(() => cache.writes()).toBe(1);
				const key = cache.keys()[0]!;
				expect((await sharedStore.load(key))?.meta).toBeUndefined();

				// Change meta from omitted (undefined) to explicit null at the SAME checkpoint 0.
				currentMeta = null;
				await w1.refresh();
				await expect.poll(() => cache.writes()).toBe(2);
				expect((await sharedStore.load(key))?.meta).toBeNull();

				// clearAll() + reopen must persist again instead of being suppressed by stale in-memory fingerprint.
				w1.dispose();
				await sharedStore.clearAll();
				expect(await sharedStore.load(key)).toBeUndefined();

				w2 = app.items({ board: 'b1' }).window();
				await expect.poll(() => w2!.status()).toBe('live');
				await expect.poll(() => cache.writes()).toBe(3);
				expect((await sharedStore.load(key))?.meta).toBeNull();
			} finally {
				w1.dispose();
				w2?.dispose();
				app.$client.dispose();
				server.dispose();
			}

			// (c): Opening and closing 120 distinct windows leaves no stale fingerprint preventing re-persistence on either tab.
			const { c: c2, server: server2 } = makeSimpleServer();
			const bus = createMemoryMultiTabBus();
			const store2 = memoryCacheAdapter();
			const leaderCache = countingCache(store2);
			const followerCache = countingCache(store2);
			const leader = connect(c2, {
				tabId: 'leader',
				transport: httpSseTransport(base, { fetch: (i, init) => server2.fetch(new Request(i, init)) }),
				cache: leaderCache.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
			});
			const follower = connect(c2, {
				tabId: 'follower',
				transport: httpSseTransport(base, { fetch: (i, init) => server2.fetch(new Request(i, init)) }),
				cache: followerCache.cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
			});
			try {
				await expect.poll(() => leader.$client.role()).toBe('leader');
				for (let batchStart = 0; batchStart < 120; batchStart += 20) {
					const handles = Array.from({ length: 20 }, (_, offset) =>
						leader.items({ board: `b-${batchStart + offset}` }).window()
					);
					await expect.poll(() => handles.every((h) => h.status() === 'live')).toBe(true);
					for (const h of handles) {
						h.dispose();
					}
				}
				await expect.poll(() => leaderCache.writes()).toBe(120);
				// Clear store and open b-0 on the previously idle follower: must persist cleanly without stale fingerprint.
				await store2.clearAll();
				const fw = follower.items({ board: 'b-0' }).window();
				try {
					await expect.poll(() => fw.status()).toBe('live');
					await expect.poll(() => followerCache.writes()).toBe(1);
				} finally {
					fw.dispose();
				}
			} finally {
				leader.$client.dispose();
				follower.$client.dispose();
				server2.dispose();
			}
		});
	});

	describe('Round 5 Astra 6.3 regression fixes', () => {
		it('R5 #1 (P1): 3.3.0 clients (omitting cutGrant) open and refresh replay: false feeds in 1 snapshot over both HTTP/SSE and WebSocket', async () => {
			let snapshotCalls = 0;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				replay: false
			});
			const c = contract({ items });
			const log = txLog();
			const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'v0' }]]);
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => {
							snapshotCalls++;
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()],
								range: {},
								next: 'end'
							};
						}
					}
				},
				{ log, authenticate: () => principal }
			);

			const stripSubCutGrant = (frames: readonly ClientWireFrame[]): readonly ClientWireFrame[] =>
				frames.map((frame) =>
					frame.t === 'sub' && frame.add
						? { ...frame, add: frame.add.map(({ cutGrant: _cg, ...rest }) => rest) }
						: frame
				);
			const stripCutOffered = (res: ResFrame): ResFrame => {
				if (!res.ok) {
					return res;
				}
				const { cutOffered: _co, cutGrant: _cg, ...rest } = res;
				return rest;
			};
			const asLegacy33Transport = (inner: SyncTransport): SyncTransport => ({
				kind: inner.kind,
				responseLimits: inner.responseLimits,
				connectStream(hello, handlers) {
					const conn = inner.connectStream(hello, handlers);
					return {
						sendControl: (frames) => conn.sendControl(stripSubCutGrant(frames)),
						close: () => conn.close()
					};
				},
				snapshot: async (req, signal) => {
					const { cutGrant: _cg, ...legacyReq } = req;
					return stripCutOffered(await inner.snapshot(legacyReq, signal));
				},
				action: (req, signal) => inner.action(req, signal),
				jobStatus: (req, signal) => inner.jobStatus(req, signal)
			});

			try {
				// (a) HTTP/SSE 3.3.0 client
				snapshotCalls = 0;
				const sseApp = connect(c, {
					multiTab: false,
					transport: asLegacy33Transport(
						httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
					)
				});
				const sseWin = sseApp.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => sseWin.status()).toBe('live');
					expect(snapshotCalls).toBe(1);
					expect(sseWin.row('r1')?.title).toBe('v0');

					// Live commit still arrives cleanly.
					const v1: Row = { id: 'r1', score: 1, title: 'v1' };
					rows.set('r1', v1);
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert(v1);
					});
					await expect.poll(() => sseWin.row('r1')?.title).toBe('v1');

					// Explicit refresh on 3.3.0 SSE client also takes exactly 1 snapshot and stays live.
					await sseWin.refresh();
					await expect.poll(() => sseWin.status()).toBe('live');
					expect(snapshotCalls).toBe(2);
				} finally {
					sseWin.dispose();
					sseApp.$client.dispose();
				}

				// (b) WebSocket 3.3.0 client
				snapshotCalls = 0;
				const wsApp = connect(c, {
					multiTab: false,
					transport: asLegacy33Transport(
						wsTransport('ws://sync.test/ws', { createWebSocket: createTestSocket(server) })
					)
				});
				const wsWin = wsApp.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => wsWin.status()).toBe('live');
					expect(snapshotCalls).toBe(1);
					expect(wsWin.row('r1')?.title).toBe('v1');

					const v2: Row = { id: 'r1', score: 1, title: 'v2' };
					rows.set('r1', v2);
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert(v2);
					});
					await expect.poll(() => wsWin.row('r1')?.title).toBe('v2');

					await wsWin.refresh();
					await expect.poll(() => wsWin.status()).toBe('live');
					expect(snapshotCalls).toBe(2);
				} finally {
					wsWin.dispose();
					wsApp.$client.dispose();
				}
			} finally {
				server.dispose();
			}
		});

		it('R5 #2 (P1): per-key lock serializes multi-tab handoffs (0/8 abdication duplicates, late joiner, blocked extend, and unload on failure)', async () => {
			// Helper: async BroadcastChannel + Web Locks bus with macrotask jitter mimicking native browser primitives.
			const createAsyncBus = () => {
				const baseBus = createMemoryMultiTabBus();
				return {
					createTabPort(tabId: string) {
						const raw = baseBus.createTabPort(tabId);
						return {
							send: (msg: string) => {
								setTimeout(() => raw.send(msg), 0);
							},
							onMessage: (listener: (msg: string) => void) => raw.onMessage(listener),
							dispose: () => {
								setTimeout(() => raw.dispose(), 0);
							}
						};
					},
					locks: {
						request(
							name: string,
							options: {
								readonly steal?: boolean;
								readonly ifAvailable?: boolean;
								readonly signal?: AbortSignal;
							},
							callback: (acquired: boolean) => Promise<void>
						) {
							return baseBus.locks.request(name, options, async (acquired) => {
								await new Promise((resolve) => setTimeout(resolve, 0));
								await callback(acquired);
							});
						}
					}
				};
			};

			// (a) 8/8 async Web Locks / BroadcastChannel abdication runs produce 0 duplicate checkpoint-1 writes.
			let duplicateRuns = 0;
			for (let run = 0; run < 8; run++) {
				const { c, server, publish } = makeSimpleServer();
				const bus = createAsyncBus();
				const store = memoryCacheAdapter();
				const writes: number[] = [];
				const tracked: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						const ok = await store.saveAtomic(key, record, expected, permit);
						if (ok) {
							writes.push(record.checkpoint);
						}
						return ok;
					}
				};
				const tabA = connect(c, {
					tabId: `a-${run}`,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort(`a-${run}`), locks: bus.locks }
				});
				const tabB = connect(c, {
					tabId: `b-${run}`,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort(`b-${run}`), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window();
				const wB = tabB.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
					await expect.poll(() => writes.filter((cp) => cp === 0).length).toBe(1);
					await publish({ id: 'r1', score: 2, title: `v-${run}` });
					await expect
						.poll(() => wA.row('r1')?.title === `v-${run}` && wB.row('r1')?.title === `v-${run}`)
						.toBe(true);
					const leader = tabA.$client.role() === 'leader' ? tabA : tabB;
					const follower = leader === tabA ? tabB : tabA;
					leader.$client.abdicate();
					await expect.poll(() => follower.$client.role()).toBe('leader');
					await expect.poll(() => writes.filter((cp) => cp === 1).length).toBe(1);
					await new Promise((resolve) => setTimeout(resolve, 25));
					if (writes.filter((cp) => cp === 1).length !== 1) {
						duplicateRuns++;
					}
				} finally {
					wA.dispose();
					wB.dispose();
					tabA.$client.dispose();
					tabB.$client.dispose();
					server.dispose();
				}
			}
			expect(duplicateRuns).toBe(0);

			// (b) Follower joins DURING an in-flight owner save -> 1 accepted write total (not 2).
			{
				const { c, server } = makeSimpleServer();
				const bus = createMemoryMultiTabBus();
				const store = memoryCacheAdapter();
				const saveStarted = gate();
				const saveRelease = gate();
				let acceptedWrites = 0;
				let blockedOnce = false;
				const gatedCache: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						if (!blockedOnce) {
							blockedOnce = true;
							saveStarted.resolve();
							await saveRelease.promise;
						}
						const ok = await store.saveAtomic(key, record, expected, permit);
						if (ok) {
							acceptedWrites++;
						}
						return ok;
					}
				};
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: gatedCache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const lw = leader.items({ board: 'b1' }).window();
				let follower: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let fw: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
				try {
					await saveStarted.promise;
					// Join follower while leader's save is STILL in flight (storage empty).
					follower = connect(c, {
						tabId: 'follower',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: gatedCache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
					fw = follower.items({ board: 'b1' }).window();
					await expect.poll(() => fw!.status()).toBe('live');

					leader.$client.abdicate();
					await expect.poll(() => follower!.$client.role()).toBe('leader');
					saveRelease.resolve();
					await expect.poll(() => acceptedWrites).toBe(1);
					await new Promise((resolve) => setTimeout(resolve, 30));
					expect(acceptedWrites).toBe(1);
				} finally {
					saveRelease.resolve();
					fw?.dispose();
					lw.dispose();
					follower?.$client.dispose();
					leader.$client.dispose();
					server.dispose();
				}
			}

			// (c) Successor extends while predecessor save remains blocked -> extended 2-row record wins on reopen.
			{
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const log = txLog();
				const allRows: Row[] = [
					{ id: 'r1', score: 1, title: 'one' },
					{ id: 'r2', score: 2, title: 'two' }
				];
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: ({ limit, after }) => {
								const start = after ? Number(after) : 0;
								const size = limit ?? 1;
								const page = allRows.slice(start, start + size);
								const next = start + size < allRows.length ? String(start + size) : 'end';
								return { at: log.head(principal.tenantId), items: page, range: {}, next };
							}
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = createMemoryMultiTabBus();
				const store = memoryCacheAdapter();
				const predBlocked = gate();
				const predRelease = gate();
				let savedKey = '';
				const predCache: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						predBlocked.resolve();
						await predRelease.promise;
						return store.saveAtomic(key, record, expected, permit);
					}
				};
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: predCache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const tabB = connect(c, {
					tabId: 'tab-b',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window({ limit: 1 });
				const wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
				let reopenedClient: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				try {
					await predBlocked.promise;
					await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
					// Predecessor abdicates while its 1-row save is still blocked; successor extends to 2 rows.
					tabA.$client.abdicate();
					await expect.poll(() => tabB.$client.role()).toBe('leader');
					await wB.extend();
					expect(wB.ids()).toEqual(['r1', 'r2']);

					predRelease.resolve();
					await expect.poll(async () => (await store.load(savedKey))?.ids).toEqual(['r1', 'r2']);

					// Reopen window from cache: both cached rows must be preserved.
					reopenedClient = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: store
					});
					wReopen = reopenedClient.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wReopen!.ids()).toEqual(['r1', 'r2']);
				} finally {
					predRelease.resolve();
					wReopen?.dispose();
					reopenedClient?.$client.dispose();
					wA.dispose();
					wB.dispose();
					tabA.$client.dispose();
					tabB.$client.dispose();
					server.dispose();
				}
			}

			// (d) Owner unloads/disposes before its checkpoint-1 save fails -> successor persists checkpoint 1 (not stuck at 0).
			{
				const { c, server, publish } = makeSimpleServer();
				const bus = createMemoryMultiTabBus();
				const store = memoryCacheAdapter();
				const failGate = gate();
				const cp1Started = gate();
				let savedKey = '';
				const failingLeaderCache: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						if (record.checkpoint === 1) {
							cp1Started.resolve();
							await failGate.promise;
							return false;
						}
						return store.saveAtomic(key, record, expected, permit);
					}
				};
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: failingLeaderCache,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store,
					cacheSaveDebounceMs: 5000,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				const lw = leader.items({ board: 'b1' }).window();
				const fw = follower.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
					await expect
						.poll(async () => (savedKey ? (await store.load(savedKey))?.checkpoint : undefined))
						.toBe(0);
					await publish({ id: 'r1', score: 2, title: 'v1' });
					await expect.poll(() => lw.row('r1')?.title === 'v1' && fw.row('r1')?.title === 'v1').toBe(true);

					// Leader unloads (dispose closes its port immediately) while its checkpoint-1 save is blocked and then fails.
					leader.$client.dispose();
					await cp1Started.promise;
					await expect.poll(() => follower.$client.role()).toBe('leader');
					failGate.resolve();

					await expect.poll(async () => (await store.load(savedKey))?.checkpoint).toBe(1);
					expect(readRowTitle((await store.load(savedKey))?.rows['r1']?.row)).toBe('v1');
				} finally {
					failGate.resolve();
					lw.dispose();
					fw.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}
		});

		it('R5 #3 (P2): same-checkpoint metadata transitions (undefined -> delayed null -> undefined + dispose) persist latest undefined', async () => {
			let currentMeta: JsonValue | undefined = undefined;
			const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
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
						check: () => {},
						snapshot: () => ({
							at: log.head(principal.tenantId),
							items: [{ id: 'r1', score: 1, title: 'v0' }],
							range: {},
							next: 'end',
							...(currentMeta !== undefined ? { meta: currentMeta } : {})
						})
					}
				},
				{ log, authenticate: () => principal }
			);
			const store = memoryCacheAdapter();
			const nullSaveStarted = gate();
			const nullSaveRelease = gate();
			let savedKey = '';
			let blockedNull = false;
			const cache: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					if (record.meta === null && !blockedNull) {
						blockedNull = true;
						nullSaveStarted.resolve();
						await nullSaveRelease.promise;
					}
					return store.saveAtomic(key, record, expected, permit);
				}
			};
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache,
				cacheSaveDebounceMs: 10
			});
			const w1 = app.items({ board: 'b1' }).window();
			let w2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
			try {
				// 1. Persist omitted (undefined) metadata at checkpoint 0.
				await expect.poll(() => w1.status()).toBe('live');
				await expect.poll(() => savedKey.length > 0).toBe(true);
				expect((await store.load(savedKey))?.meta).toBeUndefined();

				// 2. Refresh to null metadata at the SAME checkpoint 0 and hold its save in flight.
				currentMeta = null;
				await w1.refresh();
				await nullSaveStarted.promise;

				// 3. While null save is still blocked, refresh back to omitted metadata and dispose immediately.
				currentMeta = undefined;
				await w1.refresh();
				w1.dispose();

				// 4. Release the delayed null save: the queued omitted-metadata save must run after it and win.
				nullSaveRelease.resolve();
				await expect.poll(async () => (await store.load(savedKey))?.meta).toBeUndefined();
				await new Promise((resolve) => setTimeout(resolve, 25));
				expect((await store.load(savedKey))?.meta).toBeUndefined();

				// 5. Reopen a window from cache: must hydrate undefined (never null).
				w2 = app.items({ board: 'b1' }).window();
				await expect.poll(() => w2!.status()).toBe('live');
				expect(w2.meta()).toBeUndefined();
			} finally {
				nullSaveRelease.resolve();
				w1.dispose();
				w2?.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R5 #4 (P2): normally disposing 120 tabs leaves 0 expired tab identifiers on remaining leader and follower', async () => {
			const bus = createMemoryMultiTabBus();
			const leaderPort = bus.createTabPort('leader');
			const resetTargets: string[] = [];
			const inspectedLeaderPort = {
				send(message: string) {
					if (message.startsWith('C\t')) {
						const parsed = JSON.parse(message.slice(2)) as { type?: string; target?: string };
						if (parsed.type === 'reset_session' && parsed.target) {
							resetTargets.push(parsed.target);
						}
					}
					leaderPort.send(message);
				},
				onMessage: (listener: (msg: string) => void) => leaderPort.onMessage(listener),
				dispose: () => leaderPort.dispose()
			};
			const leader = new TransportLeader({
				tabId: 'leader',
				channelName: 'r5-expired-test',
				port: inspectedLeaderPort,
				locks: bus.locks,
				staleLeaderTimeoutMs: 6000
			});
			const follower = new TransportLeader({
				tabId: 'follower',
				channelName: 'r5-expired-test',
				port: bus.createTabPort('follower'),
				locks: bus.locks,
				staleLeaderTimeoutMs: 6000
			});
			try {
				leader.start();
				follower.start();
				await expect.poll(() => leader.role).toBe('leader');

				// Open and normally dispose 120 tabs.
				for (let i = 0; i < 120; i++) {
					const tabId = `ephemeral-${i}`;
					const temp = new TransportLeader({
						tabId,
						channelName: 'r5-expired-test',
						port: bus.createTabPort(tabId),
						locks: bus.locks,
						staleLeaderTimeoutMs: 6000
					});
					temp.start();
					temp.dispose();
				}

				// If ANY normally closed tab entered #expiredTabs, a same-term ping from that tabId would trigger reset_session.
				const probePort = bus.createTabPort('probe');
				try {
					for (let i = 0; i < 120; i++) {
						probePort.send(
							`C\t${JSON.stringify({ type: 'ping', tab: `ephemeral-${i}`, term: leader.term })}`
						);
					}
					await new Promise((resolve) => setTimeout(resolve, 20));
					expect(resetTargets).toEqual([]);
				} finally {
					probePort.dispose();
				}
			} finally {
				follower.dispose();
				leader.dispose();
			}
		});

		it('R5.1 #1 (P1): multiTab: true persists extend() and publish() after dispose() + clearAll() + reopen', async () => {
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const rows = new Map<string, Row>([
				['1', { id: '1', score: 1, title: 'old' }],
				['2', { id: '2', score: 2, title: 'two' }]
			]);
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ limit, after }) => {
							const list = [...rows.values()];
							const start = after ? Number(after) : 0;
							const size = limit ?? 1;
							const page = list.slice(start, start + size);
							const next = start + size < list.length ? String(start + size) : 'end';
							return { at: log.head(principal.tenantId), items: page, range: {}, next };
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const accepted: number[] = [];
			let savedKey = '';
			const cache: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					const ok = await store.saveAtomic(key, record, expected, permit);
					if (ok) {
						accepted.push(record.checkpoint);
					}
					return ok;
				}
			};
			const app = connect(c, {
				tabId: 'a',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('a'), locks: bus.locks }
			});
			let x: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
			let y: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
			let z: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
			try {
				x = app.items({ board: 'b1' }).window({ limit: 1 });
				await expect.poll(() => x!.status()).toBe('live');
				await expect.poll(() => accepted).toEqual([0]);
				x.dispose();

				await store.clearAll();
				expect(await store.load(savedKey)).toBeUndefined();

				y = app.items({ board: 'b1' }).window({ limit: 1 });
				await expect.poll(() => y!.status()).toBe('live');
				await expect.poll(() => accepted).toEqual([0, 0]);

				await y.extend();
				expect(y.ids()).toEqual(['1', '2']);
				await expect.poll(async () => (await store.load(savedKey))?.ids).toEqual(['1', '2']);

				const updated: Row = { id: '1', score: 1, title: 'new' };
				rows.set('1', updated);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert(updated);
				});
				await expect.poll(() => y!.row('1')?.title).toBe('new');
				await expect.poll(async () => (await store.load(savedKey))?.checkpoint).toBe(1);
				const cached = await store.load(savedKey);
				expect(cached?.ids).toEqual(['1', '2']);
				expect(readRowTitle(cached?.rows['1']?.row)).toBe('new');
				expect(accepted).toEqual([0, 0, 0, 1]);
				y.dispose();

				z = app.items({ board: 'b1' }).window({ limit: 1 });
				await expect.poll(() => z!.status()).toBe('live');
				expect(z.ids()).toEqual(['1', '2']);
				expect(z.row('1')?.title).toBe('new');
			} finally {
				x?.dispose();
				y?.dispose();
				z?.dispose();
				app.$client.dispose();
				server.dispose();
			}
		});

		it('R5.1 #2 (P1): predecessor captured teardown save at checkpoint 1 never overwrites successor extended 2-row record written first', async () => {
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const rows = new Map<string, Row>([
				['1', { id: '1', score: 1, title: 'old' }],
				['2', { id: '2', score: 2, title: 'two' }]
			]);
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ limit, after }) => {
							const list = [...rows.values()];
							const start = after ? Number(after) : 0;
							const size = limit ?? 1;
							const page = list.slice(start, start + size);
							const next = start + size < list.length ? String(start + size) : 'end';
							return { at: log.head(principal.tenantId), items: page, range: {}, next };
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const writes: Array<readonly [string, number, number]> = [];
			let savedKey = '';

			// Delay tab A's cache lock acquisition for checkpoint-1 teardown so tab B acquires first and writes ['1', '2'].
			const delayALock = gate();
			let holdANextCacheLock = false;
			const delayedLocksForA = {
				request(
					name: string,
					options: {
						readonly steal?: boolean;
						readonly ifAvailable?: boolean;
						readonly signal?: AbortSignal;
					},
					callback: (acquired: boolean) => Promise<void>
				) {
					if (holdANextCacheLock && name.startsWith('sync-resource:cache:')) {
						holdANextCacheLock = false;
						return delayALock.promise.then(() => bus.locks.request(name, options, callback));
					}
					return bus.locks.request(name, options, callback);
				}
			};
			const trackedFor = (who: string): CacheAdapter => ({
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					const ok = await store.saveAtomic(key, record, expected, permit);
					if (ok) {
						writes.push([who, record.checkpoint, record.ids.length]);
					}
					return ok;
				}
			});
			const tabA = connect(c, {
				tabId: 'a',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: trackedFor('a'),
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort('a'), locks: delayedLocksForA }
			});
			const tabB = connect(c, {
				tabId: 'b',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: trackedFor('b'),
				cacheSaveDebounceMs: 5000,
				multiTab: { port: bus.createTabPort('b'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'b1' }).window({ limit: 1 });
			const wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
			let reopenClient: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
				await expect.poll(() => writes).toEqual([['a', 0, 1]]);

				// Commit checkpoint 1 (debounced on leader A, dirty on follower B).
				const v1: Row = { id: '1', score: 1, title: 'v1' };
				rows.set('1', v1);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert(v1);
				});
				await expect.poll(() => wA.row('1')?.title === 'v1' && wB.row('1')?.title === 'v1').toBe(true);

				// Hold tab A's teardown cache lock acquisition, then close A's window (A remains leader while B takes key ownership!).
				holdANextCacheLock = true;
				wA.dispose();

				// Successor B extends to 2 rows and persists checkpoint 1 with ['1', '2'] BEFORE A acquires the lock.
				await wB.extend();
				expect(wB.ids()).toEqual(['1', '2']);
				await expect.poll(async () => (await store.load(savedKey))?.ids).toEqual(['1', '2']);

				// Release A's delayed captured teardown save of ['1'] at checkpoint 1: it MUST NOT overwrite B's ['1', '2']!
				delayALock.resolve();
				await new Promise((resolve) => setTimeout(resolve, 40));

				expect((await store.load(savedKey))?.ids).toEqual(['1', '2']);
				expect(writes.filter(([who, cp]) => who === 'a' && cp === 1)).toEqual([]);
				expect(writes.at(-1)).toEqual(['b', 1, 2]);

				// Reopening from cache restores BOTH rows ['1', '2'].
				reopenClient = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store
				});
				wReopen = reopenClient.items({ board: 'b1' }).window({ limit: 1 });
				await expect.poll(() => wReopen!.ids()).toEqual(['1', '2']);
			} finally {
				delayALock.resolve();
				wReopen?.dispose();
				reopenClient?.$client.dispose();
				wA.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		});

		it('R5.2 #1 (P1): mixed-version tabs — 3.3.0 follower sharing a 3.4.0 leader opens and refreshes replay: false feeds in 1 snapshot over HTTP/SSE and WebSocket', async () => {
			let snapshotCalls = 0;
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id],
				replay: false
			});
			const c = contract({ items });
			const log = txLog();
			const rows = new Map<string, Row>([['r1', { id: 'r1', score: 1, title: 'v0' }]]);
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: () => {
							snapshotCalls++;
							return {
								at: log.head(principal.tenantId),
								items: [...rows.values()],
								range: {},
								next: 'end'
							};
						}
					}
				},
				{ log, authenticate: () => principal }
			);

			const stripCutOffered = (res: ResFrame): ResFrame => {
				if (!res.ok) {
					return res;
				}
				const { cutOffered: _co, cutGrant: _cg, ...rest } = res;
				return rest;
			};
			const asLegacy33FollowerPort = (
				rawPort: ReturnType<ReturnType<typeof createMemoryMultiTabBus>['createTabPort']>
			) => ({
				send(message: string) {
					if (message.startsWith('C\t')) {
						const envelope = JSON.parse(message.slice(2)) as {
							readonly type?: string;
							readonly raw?: string;
							readonly [k: string]: unknown;
						};
						if ((envelope.type === 'sub' || envelope.type === 'req') && typeof envelope.raw === 'string') {
							const frame = JSON.parse(envelope.raw) as Record<string, unknown>;
							if (frame.t === 'sub' && Array.isArray(frame.add)) {
								frame.add = frame.add.map((spec: Record<string, unknown>) => {
									const { cutGrant: _cg, ...rest } = spec;
									return rest;
								});
								rawPort.send(`C\t${JSON.stringify({ ...envelope, raw: JSON.stringify(frame) })}`);
								return;
							}
							if (frame.t === 'req' && frame.op === 'snapshot') {
								const { cutGrant: _cg, ...rest } = frame;
								rawPort.send(`C\t${JSON.stringify({ ...envelope, raw: JSON.stringify(rest) })}`);
								return;
							}
						}
					}
					rawPort.send(message);
				},
				onMessage(listener: (msg: string) => void) {
					return rawPort.onMessage((msg) => {
						if (msg.startsWith('L\t')) {
							const tabEnd = msg.indexOf('\t', msg.indexOf('\t', 2) + 1);
							if (tabEnd > 0) {
								const payload = msg.slice(tabEnd + 1);
								if (payload.startsWith('{"t":"res",')) {
									const frame = JSON.parse(payload) as ResFrame;
									listener(`${msg.slice(0, tabEnd + 1)}${JSON.stringify(stripCutOffered(frame))}`);
									return;
								}
							}
						}
						listener(msg);
					});
				},
				dispose: () => rawPort.dispose()
			});
			const asLegacy33SnapshotTransport = (inner: SyncTransport): SyncTransport => ({
				kind: inner.kind,
				responseLimits: inner.responseLimits,
				connectStream: (hello, handlers) => inner.connectStream(hello, handlers),
				snapshot: async (req, signal) => {
					const { cutGrant: _cg, ...legacyReq } = req;
					return stripCutOffered(await inner.snapshot(legacyReq, signal));
				},
				action: (req, signal) => inner.action(req, signal),
				jobStatus: (req, signal) => inner.jobStatus(req, signal)
			});

			try {
				for (const mode of ['httpSse', 'ws'] as const) {
					snapshotCalls = 0;
					const bus = createMemoryMultiTabBus();
					const makeTransport = () =>
						mode === 'httpSse'
							? httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
							: wsTransport('ws://sync.test/ws', { createWebSocket: createTestSocket(server) });
					const leader = connect(c, {
						tabId: `leader-${mode}`,
						transport: makeTransport(),
						multiTab: { port: bus.createTabPort(`leader-${mode}`), locks: bus.locks }
					});
					const follower33 = connect(c, {
						tabId: `follower33-${mode}`,
						transport: asLegacy33SnapshotTransport(makeTransport()),
						multiTab: {
							port: asLegacy33FollowerPort(bus.createTabPort(`follower33-${mode}`)),
							locks: bus.locks
						}
					});
					const lw = leader.items({ board: 'b1' }).window();
					const fw = follower33.items({ board: 'b2' }).window();
					try {
						await expect.poll(() => lw.status() === 'live' && fw.status() === 'live').toBe(true);
						expect(leader.$client.role()).toBe('leader');
						expect(follower33.$client.role()).toBe('follower');
						// 1 snapshot for 3.4.0 leader + 1 snapshot for 3.3.0 follower = 2 total (NOT 3).
						expect(snapshotCalls).toBe(2);

						// Live commits arrive on the 3.3.0 follower through the 3.4.0 leader's connection.
						const vNext: Row = { id: 'r1', score: 1, title: `live-${mode}` };
						rows.set('r1', vNext);
						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'b2' } },
							(emit) => {
								emit.upsert(vNext);
							}
						);
						await expect.poll(() => fw.row('r1')?.title).toBe(`live-${mode}`);

						// Refreshing the 3.3.0 follower takes exactly 1 snapshot and stays live.
						await fw.refresh();
						await expect.poll(() => fw.status()).toBe('live');
						expect(snapshotCalls).toBe(3);

						// Refreshing the 3.4.0 leader also takes exactly 1 tokened snapshot and stays live.
						await lw.refresh();
						await expect.poll(() => lw.status()).toBe('live');
						expect(snapshotCalls).toBe(4);
					} finally {
						lw.dispose();
						fw.dispose();
						leader.$client.dispose();
						follower33.$client.dispose();
					}
				}
			} finally {
				server.dispose();
			}
		});

		it('R5.2 #2 (P1): successor disposal before blocked predecessor save releases preserves both extended rows and metadata transitions', async () => {
			// Part A: blocked 1-row predecessor save -> ownership transfer -> successor extends to 2 rows and disposes BEFORE predecessor releases.
			{
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const log = txLog();
				const allRows: Row[] = [
					{ id: '1', score: 1, title: 'one' },
					{ id: '2', score: 2, title: 'two' }
				];
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: ({ limit, after }) => {
								const start = after ? Number(after) : 0;
								const size = limit ?? 1;
								const page = allRows.slice(start, start + size);
								const next = start + size < allRows.length ? String(start + size) : 'end';
								return { at: log.head(principal.tenantId), items: page, range: {}, next };
							}
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = createMemoryMultiTabBus();
				const store = memoryCacheAdapter();
				const predBlocked = gate();
				const predRelease = gate();
				let savedKey = '';
				const predCache: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						predBlocked.resolve();
						await predRelease.promise;
						return store.saveAtomic(key, record, expected, permit);
					}
				};
				const tabA = connect(c, {
					tabId: 'a',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: predCache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('a'), locks: bus.locks }
				});
				const tabB = connect(c, {
					tabId: 'b',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('b'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window({ limit: 1 });
				const wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				try {
					await predBlocked.promise;
					await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
					tabA.$client.abdicate();
					await expect.poll(() => tabB.$client.role()).toBe('leader');

					await wB.extend();
					expect(wB.ids()).toEqual(['1', '2']);
					// Dispose successor window AND client BEFORE predecessor's blocked 1-row save releases.
					wB.dispose();
					tabB.$client.dispose();

					predRelease.resolve();
					await expect.poll(async () => (await store.load(savedKey))?.ids).toEqual(['1', '2']);

					reopened = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: store
					});
					wReopen = reopened.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wReopen!.ids()).toEqual(['1', '2']);
				} finally {
					predRelease.resolve();
					wReopen?.dispose();
					reopened?.$client.dispose();
					wA.dispose();
					wB.dispose();
					tabA.$client.dispose();
					tabB.$client.dispose();
					server.dispose();
				}
			}

			// Part B: blocked meta: null predecessor save -> ownership transfer -> successor refreshes to meta: undefined and disposes BEFORE predecessor releases.
			{
				let currentMeta: JsonValue | undefined = null;
				const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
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
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = createMemoryMultiTabBus();
				const store = memoryCacheAdapter();
				const predBlocked = gate();
				const predRelease = gate();
				let savedKey = '';
				const predCache: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						if (record.meta === null) {
							predBlocked.resolve();
							await predRelease.promise;
						}
						return store.saveAtomic(key, record, expected, permit);
					}
				};
				const tabA = connect(c, {
					tabId: 'a',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: predCache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('a'), locks: bus.locks }
				});
				const tabB = connect(c, {
					tabId: 'b',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('b'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window();
				const wB = tabB.items({ board: 'b1' }).window();
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				try {
					await predBlocked.promise;
					await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
					tabA.$client.abdicate();
					await expect.poll(() => tabB.$client.role()).toBe('leader');

					currentMeta = undefined;
					await wB.refresh();
					expect(wB.meta()).toBeUndefined();
					// Dispose successor window AND client BEFORE predecessor's blocked meta: null save releases.
					wB.dispose();
					tabB.$client.dispose();

					predRelease.resolve();
					await expect
						.poll(async () => {
							const rec = await store.load(savedKey);
							return rec !== undefined && rec.meta === undefined;
						})
						.toBe(true);

					reopened = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: store
					});
					wReopen = reopened.items({ board: 'b1' }).window();
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBeUndefined();
				} finally {
					predRelease.resolve();
					wReopen?.dispose();
					reopened?.$client.dispose();
					wA.dispose();
					wB.dispose();
					tabA.$client.dispose();
					tabB.$client.dispose();
					server.dispose();
				}
			}
		});

		it('R5.2 #3 (P1): leadership change after follower skips overwriting an extended 2-row record preserves [1, 2] (never 1 -> 2 -> 1)', async () => {
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const allRows: Row[] = [
				{ id: '1', score: 1, title: 'one' },
				{ id: '2', score: 2, title: 'two' }
			];
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ limit, after }) => {
							const start = after ? Number(after) : 0;
							const size = limit ?? 1;
							const page = allRows.slice(start, start + size);
							const next = start + size < allRows.length ? String(start + size) : 'end';
							return { at: log.head(principal.tenantId), items: page, range: {}, next };
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const bus = createMemoryMultiTabBus();
			const store = memoryCacheAdapter();
			const savedLengths: number[] = [];
			let savedKey = '';
			const tracked: CacheAdapter = {
				...store,
				async saveAtomic(key, record, expected, permit) {
					savedKey = key;
					const ok = await store.saveAtomic(key, record, expected, permit);
					if (ok) {
						savedLengths.push(record.ids.length);
					}
					return ok;
				}
			};
			const tabA = connect(c, {
				tabId: 'a',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('a'), locks: bus.locks }
			});
			const tabB = connect(c, {
				tabId: 'b',
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: tracked,
				cacheSaveDebounceMs: 10,
				multiTab: { port: bus.createTabPort('b'), locks: bus.locks }
			});
			const wA = tabA.items({ board: 'b1' }).window({ limit: 1 });
			const wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
			let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
			let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
			try {
				await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
				await expect.poll(() => savedLengths).toEqual([1]);

				// Leader A extends to 2 rows -> persisted lengths become [1, 2].
				await wA.extend();
				expect(wA.ids()).toEqual(['1', '2']);
				await expect.poll(() => savedLengths).toEqual([1, 2]);

				// Step 1: A closes wA while remaining leader -> follower B takes ownership of the key and skips overwriting ['1', '2'] with its 1-row state.
				wA.dispose();
				await new Promise((resolve) => setTimeout(resolve, 30));
				expect((await store.load(savedKey))?.ids).toEqual(['1', '2']);
				expect(savedLengths).toEqual([1, 2]);

				// Step 2: A disposes -> follower B becomes leader and runs queueCacheSaves() for its 1-row window -> MUST NOT overwrite ['1', '2'] back to ['1']!
				tabA.$client.dispose();
				await expect.poll(() => tabB.$client.role()).toBe('leader');
				await expect.poll(() => wB.status()).toBe('live');
				await new Promise((resolve) => setTimeout(resolve, 40));

				expect((await store.load(savedKey))?.ids).toEqual(['1', '2']);
				expect(savedLengths).toEqual([1, 2]);

				// Reopening from cache restores BOTH rows ['1', '2'].
				reopened = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: store
				});
				wReopen = reopened.items({ board: 'b1' }).window({ limit: 1 });
				await expect.poll(() => wReopen!.ids()).toEqual(['1', '2']);
			} finally {
				wReopen?.dispose();
				reopened?.$client.dispose();
				wA.dispose();
				wB.dispose();
				tabA.$client.dispose();
				tabB.$client.dispose();
				server.dispose();
			}
		});

		it('R5.3 (P1): causal Lamport clock preserves newer same-checkpoint metadata across follower->leader blocked disposal (both directions) and unblocked ownership transfer', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
			const makeMetaServer = (initialMeta: JsonValue | undefined) => {
				let currentMeta = initialMeta;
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
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				return {
					c,
					server,
					setMeta: (next: JsonValue | undefined) => {
						currentMeta = next;
					}
				};
			};
			const makeBus = (asyncTransport: boolean) => {
				const baseBus = createMemoryMultiTabBus();
				if (!asyncTransport) {
					return baseBus;
				}
				return {
					createTabPort(tabId: string) {
						const raw = baseBus.createTabPort(tabId);
						return {
							send: (msg: string) => {
								setTimeout(() => raw.send(msg), 0);
							},
							onMessage: (listener: (msg: string) => void) => raw.onMessage(listener),
							dispose: () => {
								setTimeout(() => raw.dispose(), 0);
							}
						};
					},
					locks: {
						request(
							name: string,
							options: {
								readonly steal?: boolean;
								readonly ifAvailable?: boolean;
								readonly signal?: AbortSignal;
							},
							callback: (acquired: boolean) => Promise<void>
						) {
							return baseBus.locks.request(name, options, async (acquired) => {
								await new Promise((resolve) => setTimeout(resolve, 0));
								await callback(acquired);
							});
						}
					}
				};
			};

			// Scenarios 1 & 2 (both in-memory and async Web Locks / BroadcastChannel, both null -> undefined and undefined -> null):
			// Follower owns key and blocks its save -> leader opens same window, takes ownership, refreshes to nextMeta, and disposes BEFORE follower releases.
			for (const asyncTransport of [false, true]) {
				for (const [initialMeta, nextMeta] of [
					[null, undefined],
					[undefined, null]
				] as const) {
					const { c, server, setMeta } = makeMetaServer(initialMeta);
					const bus = makeBus(asyncTransport);
					const store = memoryCacheAdapter();
					const followerBlocked = gate();
					const followerRelease = gate();
					let savedKey = '';
					let blockedOnce = false;
					const followerCache: CacheAdapter = {
						...store,
						async saveAtomic(key, record, expected, permit) {
							savedKey = key;
							if (!blockedOnce && record.meta === initialMeta) {
								blockedOnce = true;
								followerBlocked.resolve();
								await followerRelease.promise;
							}
							return store.saveAtomic(key, record, expected, permit);
						}
					};
					const leader = connect(c, {
						tabId: 'leader',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: store,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
					});
					const follower = connect(c, {
						tabId: 'follower',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: followerCache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
					let wLeader: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
					let wFollower: ReturnType<ReturnType<typeof follower.items>['window']> | undefined;
					let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let wReopen: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
					try {
						await expect
							.poll(() => leader.$client.role() === 'leader' && follower.$client.role() === 'follower')
							.toBe(true);
						// Follower opens window first and owns key; its initialMeta save blocks on the per-key lock.
						wFollower = follower.items({ board: 'b1' }).window();
						await expect.poll(() => wFollower!.status()).toBe('live');
						await followerBlocked.promise;

						// Leader opens the same window (taking ownership), refreshes to nextMeta, and disposes BEFORE follower's save releases.
						wLeader = leader.items({ board: 'b1' }).window();
						await expect.poll(() => wLeader!.status()).toBe('live');
						setMeta(nextMeta);
						await wLeader.refresh();
						expect(wLeader.meta()).toBe(nextMeta);
						wLeader.dispose();
						leader.$client.dispose();

						// Release follower's blocked save: leader's causally newer nextMeta save MUST win!
						followerRelease.resolve();
						await expect
							.poll(async () => {
								const rec = await store.load(savedKey);
								return rec !== undefined && rec.meta === nextMeta;
							})
							.toBe(true);
						await new Promise((resolve) => setTimeout(resolve, 25));
						expect((await store.load(savedKey))?.meta).toBe(nextMeta);

						// Reopen from cache: must hydrate nextMeta (never rolled back to initialMeta).
						reopened = connect(c, {
							multiTab: false,
							transport: httpSseTransport(base, {
								fetch: (i, init) => server.fetch(new Request(i, init))
							}),
							cache: store
						});
						wReopen = reopened.items({ board: 'b1' }).window();
						await expect.poll(() => wReopen!.status()).toBe('live');
						expect(wReopen.meta()).toBe(nextMeta);
					} finally {
						followerRelease.resolve();
						wReopen?.dispose();
						reopened?.$client.dispose();
						wLeader?.dispose();
						wFollower?.dispose();
						leader.$client.dispose();
						follower.$client.dispose();
						server.dispose();
					}
				}
			}

			// Scenario 3: unblocked ownership transfer after refresh (both null -> undefined and undefined -> null) never rolls persisted meta back.
			for (const [initialMeta, nextMeta] of [
				[null, undefined],
				[undefined, null]
			] as const) {
				const { c, server, setMeta } = makeMetaServer(initialMeta);
				const bus = makeBus(false);
				const store = memoryCacheAdapter();
				let savedKey = '';
				const persistedMetas: Array<JsonValue | undefined> = [];
				const tracked: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						const ok = await store.saveAtomic(key, record, expected, permit);
						if (ok) {
							persistedMetas.push(record.meta);
						}
						return ok;
					}
				};
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				const wLeader = leader.items({ board: 'b1' }).window();
				const wFollower = follower.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => wLeader.status() === 'live' && wFollower.status() === 'live').toBe(true);
					await expect.poll(() => persistedMetas).toEqual([initialMeta]);

					// Leader refreshes to nextMeta (persisting nextMeta while follower still holds stale initialMeta).
					setMeta(nextMeta);
					await wLeader.refresh();
					await expect.poll(() => persistedMetas).toEqual([initialMeta, nextMeta]);

					// Transfer ownership (close leader window, then dispose leader so follower becomes leader).
					wLeader.dispose();
					await new Promise((resolve) => setTimeout(resolve, 25));
					expect((await store.load(savedKey))?.meta).toBe(nextMeta);
					expect(persistedMetas).toEqual([initialMeta, nextMeta]);

					leader.$client.dispose();
					await expect.poll(() => follower.$client.role()).toBe('leader');
					await expect.poll(() => wFollower.status()).toBe('live');
					await new Promise((resolve) => setTimeout(resolve, 35));

					// Persisted metadata must remain nextMeta (never rolling back initialMeta -> nextMeta -> initialMeta).
					expect((await store.load(savedKey))?.meta).toBe(nextMeta);
					expect(persistedMetas).toEqual([initialMeta, nextMeta]);
				} finally {
					wLeader.dispose();
					wFollower.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}
		});

		it('R5.4 (P1): server snapshotSeq orders delayed snapshots, preserves refresh freshness across identical fingerprints, and persists empty final extend()', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (v) => v, encode: (v) => v });
			const makeAsyncBus = (asyncTransport: boolean) => {
				const baseBus = createMemoryMultiTabBus();
				if (!asyncTransport) {
					return baseBus;
				}
				return {
					createTabPort(tabId: string) {
						const raw = baseBus.createTabPort(tabId);
						return {
							send: (msg: string) => {
								setTimeout(() => raw.send(msg), 0);
							},
							onMessage: (listener: (msg: string) => void) => raw.onMessage(listener),
							dispose: () => {
								setTimeout(() => raw.dispose(), 0);
							}
						};
					},
					locks: {
						request(
							name: string,
							options: {
								readonly steal?: boolean;
								readonly ifAvailable?: boolean;
								readonly signal?: AbortSignal;
							},
							callback: (acquired: boolean) => Promise<void>
						) {
							return baseBus.locks.request(name, options, async (acquired) => {
								await new Promise((resolve) => setTimeout(resolve, 0));
								await callback(acquired);
							});
						}
					}
				};
			};

			// Case 1: Delayed follower snapshot response arrives AFTER leader persisted newer metadata (both directions, in-memory + async bus).
			for (const asyncTransport of [false, true]) {
				for (const [staleMeta, freshMeta] of [
					[null, undefined],
					[undefined, null]
				] as const) {
					let currentMeta: JsonValue | undefined = staleMeta;
					const items = collection('items', {
						params: paramsCodec,
						item: rowCodec,
						key: (r) => r.id,
						sort: (r) => [r.score, r.id],
						meta: metaCodec
					});
					const c = contract({ items });
					const log = txLog();
					const followerSnapStarted = gate();
					const followerSnapRelease = gate();
					let delayFollowerSnap = false;
					const server = serve(
						c,
						{
							items: {
								check: () => {},
								snapshot: async () => {
									const capturedMeta = currentMeta;
									if (delayFollowerSnap) {
										delayFollowerSnap = false;
										followerSnapStarted.resolve();
										await followerSnapRelease.promise;
									}
									return {
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: 'one' }],
										range: {},
										next: 'end',
										meta: capturedMeta
									};
								}
							}
						},
						{ log, authenticate: () => principal }
					);
					const bus = makeAsyncBus(asyncTransport);
					const store = memoryCacheAdapter();
					let savedKey = '';
					const tracked: CacheAdapter = {
						...store,
						async saveAtomic(key, record, expected, permit) {
							savedKey = key;
							return store.saveAtomic(key, record, expected, permit);
						}
					};
					const leader = connect(c, {
						tabId: 'leader',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: tracked,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
					});
					const follower = connect(c, {
						tabId: 'follower',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: tracked,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
					const wLeader = leader.items({ board: 'b1' }).window();
					const wFollower = follower.items({ board: 'b1' }).window();
					let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let wReopen: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
					try {
						await expect
							.poll(() => wLeader.status() === 'live' && wFollower.status() === 'live')
							.toBe(true);
						await expect.poll(() => savedKey.length > 0).toBe(true);

						// Follower starts an older snapshot reading staleMeta, delayed before returning.
						delayFollowerSnap = true;
						const delayedFollowerRefresh = wFollower.refresh();
						await followerSnapStarted.promise;

						// Server advances to freshMeta; leader refreshes and persists freshMeta FIRST.
						currentMeta = freshMeta;
						await wLeader.refresh();
						await expect.poll(async () => (await store.load(savedKey))?.meta).toBe(freshMeta);

						// Delayed follower snapshot (staleMeta) now finishes AFTER leader persisted freshMeta.
						followerSnapRelease.resolve();
						await delayedFollowerRefresh;
						expect(wFollower.meta()).toBe(staleMeta);

						// Transfer ownership (close leader window + dispose leader -> follower becomes leader): storage MUST keep freshMeta!
						wLeader.dispose();
						leader.$client.dispose();
						await expect.poll(() => follower.$client.role()).toBe('leader');
						await expect.poll(() => wFollower.status()).toBe('live');
						await new Promise((resolve) => setTimeout(resolve, 35));
						expect((await store.load(savedKey))?.meta).toBe(freshMeta);

						reopened = connect(c, {
							multiTab: false,
							transport: httpSseTransport(base, {
								fetch: (i, init) => server.fetch(new Request(i, init))
							}),
							cache: store
						});
						wReopen = reopened.items({ board: 'b1' }).window();
						await expect.poll(() => wReopen!.status()).toBe('live');
						expect(wReopen.meta()).toBe(freshMeta);
					} finally {
						followerSnapRelease.resolve();
						wReopen?.dispose();
						reopened?.$client.dispose();
						wLeader.dispose();
						wFollower.dispose();
						leader.$client.dispose();
						follower.$client.dispose();
						server.dispose();
					}
				}
			}

			// Case 2: Identical-fingerprint refresh preserves newer freshness (null -> follower omitted -> leader null -> transfer keeps null).
			for (const asyncTransport of [false, true]) {
				let currentMeta: JsonValue | undefined = null;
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
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = makeAsyncBus(asyncTransport);
				const store = memoryCacheAdapter();
				let savedKey = '';
				const tracked: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						return store.saveAtomic(key, record, expected, permit);
					}
				};
				const leader = connect(c, {
					tabId: 'leader',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const follower = connect(c, {
					tabId: 'follower',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
				});
				const wLeader = leader.items({ board: 'b1' }).window();
				const wFollower = follower.items({ board: 'b1' }).window();
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
				try {
					await expect.poll(() => wLeader.status() === 'live' && wFollower.status() === 'live').toBe(true);
					await expect.poll(async () => (savedKey ? (await store.load(savedKey))?.meta : 'unset')).toBeNull();
					const initialSavedAt = (await store.load(savedKey))?.savedAt ?? 0;

					// Follower refreshes to omitted metadata (older than leader's upcoming refresh back to null).
					currentMeta = undefined;
					await wFollower.refresh();
					expect(wFollower.meta()).toBeUndefined();

					// Leader refreshes BACK to null: identical content fingerprint, but MUST advance stored savedAt!
					currentMeta = null;
					await wLeader.refresh();
					await expect
						.poll(async () => (await store.load(savedKey))?.savedAt ?? 0)
						.toBeGreaterThan(initialSavedAt);
					expect((await store.load(savedKey))?.meta).toBeNull();

					// Ownership transfers to follower (still holding stale omitted): storage MUST stay null!
					wLeader.dispose();
					leader.$client.dispose();
					await expect.poll(() => follower.$client.role()).toBe('leader');
					await expect.poll(() => wFollower.status()).toBe('live');
					await new Promise((resolve) => setTimeout(resolve, 35));
					expect((await store.load(savedKey))?.meta).toBeNull();

					reopened = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: store
					});
					wReopen = reopened.items({ board: 'b1' }).window();
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBeNull();
				} finally {
					wReopen?.dispose();
					reopened?.$client.dispose();
					wLeader.dispose();
					wFollower.dispose();
					leader.$client.dispose();
					follower.$client.dispose();
					server.dispose();
				}
			}

			// Case 3: Empty final extend() returning 0 additional rows, meta: null, and next: 'end' persists cleanly.
			for (const multiTab of [false, true]) {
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
							check: () => {},
							snapshot: ({ after }) =>
								after
									? {
											at: log.head(principal.tenantId),
											items: [],
											range: {},
											next: 'end',
											meta: null
										}
									: {
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: 'one' }],
											range: { to: [1, '1'] },
											next: 'cursor-1'
										}
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = createMemoryMultiTabBus();
				const store = memoryCacheAdapter();
				let savedKey = '';
				const tracked: CacheAdapter = {
					...store,
					async saveAtomic(key, record, expected, permit) {
						savedKey = key;
						return store.saveAtomic(key, record, expected, permit);
					}
				};
				const app = connect(c, {
					tabId: 'tab-a',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: tracked,
					cacheSaveDebounceMs: 10,
					multiTab: multiTab ? { port: bus.createTabPort('tab-a'), locks: bus.locks } : false
				});
				const win = app.items({ board: 'b1' }).window({ limit: 1 });
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
				try {
					await expect.poll(() => win.status()).toBe('live');
					await expect
						.poll(async () => (savedKey ? (await store.load(savedKey))?.next : undefined))
						.toBe('cursor-1');
					expect(win.hasMore()).toBe(true);
					expect(win.meta()).toBeUndefined();

					await win.extend();
					expect(win.ids()).toEqual(['1']);
					expect(win.hasMore()).toBe(false);
					expect(win.meta()).toBeNull();

					await expect.poll(async () => (await store.load(savedKey))?.next).toBe('end');
					expect((await store.load(savedKey))?.meta).toBeNull();

					// Reopen from cache: must hydrate meta === null and hasMore() === false!
					win.dispose();
					app.$client.dispose();
					reopened = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: store
					});
					wReopen = reopened.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBeNull();
					expect(wReopen.hasMore()).toBe(false);
				} finally {
					wReopen?.dispose();
					reopened?.$client.dispose();
					win.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}
		});

		it('R5.5 #1 (P1): allocates snapshotSeq at read boundary (check/scopes, Promise & Effect, SSE & WS), orders competing handles, and avoids duplicate snapshot exports', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
			const transportFor = (server: Pick<SyncServer<never>, 'fetch' | 'attachWebSocket'>, kind: 'sse' | 'ws') =>
				kind === 'ws'
					? wsTransport('ws://sync.test/ws', { createWebSocket: createTestSocket(server) })
					: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

			// Part A: Slow check() (non-speculative & speculativeRead) + lens scopes() across Promise & Effect servers, SSE & WS.
			for (const [driver, transportKind] of [
				['promise', 'sse'],
				['effect', 'ws']
			] as const) {
				for (const speculativeRead of [false, true]) {
					let currentMeta: JsonValue | undefined = null;
					const items = collection('items', {
						params: paramsCodec,
						item: rowCodec,
						key: (r) => r.id,
						sort: (r) => [r.score, r.id],
						meta: metaCodec
					});
					const summary = lens('summary', {
						from: items,
						params: paramsCodec,
						pick: ['id', 'title'],
						globallyUniqueKeys: true
					});
					const c = contract({ items, summary });
					const log = txLog();
					const checkEntered = gate();
					const checkRelease = gate();
					const scopesEntered = gate();
					const scopesRelease = gate();
					let delayCheck = false;
					let delayScopes = false;
					const scope = makeSourceScope(principal.tenantId, 'items', { board: 'b1' });
					const server =
						driver === 'promise'
							? serve(
									c,
									{
										items: {
											speculativeRead,
											check: async () => {
												if (delayCheck) {
													delayCheck = false;
													checkEntered.resolve();
													await checkRelease.promise;
												}
											},
											snapshot: () => ({
												at: log.head(principal.tenantId),
												items: [{ id: '1', score: 1, title: 'one' }],
												range: {},
												next: 'end',
												meta: currentMeta
											})
										},
										summary: {
											check: () => {},
											scopes: async () => {
												if (delayScopes) {
													delayScopes = false;
													scopesEntered.resolve();
													await scopesRelease.promise;
												}
												return [scope];
											},
											snapshot: () => ({
												at: log.head(principal.tenantId),
												items: [
													{
														key: '1',
														rev: 0,
														sourceScope: scope,
														row: { id: '1', title: 'one' }
													}
												],
												range: {},
												next: 'end'
											})
										}
									},
									{ log, authenticate: () => principal }
								)
							: Effect.runSync(
									serveEffect(
										c,
										{
											items: {
												speculativeRead,
												check: () =>
													delayCheck
														? Effect.promise(async () => {
																delayCheck = false;
																checkEntered.resolve();
																await checkRelease.promise;
															})
														: Effect.void,
												snapshot: () =>
													Effect.sync(() => ({
														at: log.head(principal.tenantId),
														items: [{ id: '1', score: 1, title: 'one' }],
														range: {},
														next: 'end',
														meta: currentMeta
													}))
											},
											summary: {
												check: () => Effect.void,
												scopes: () =>
													delayScopes
														? Effect.promise(async () => {
																delayScopes = false;
																scopesEntered.resolve();
																await scopesRelease.promise;
																return [scope];
															})
														: Effect.succeed([scope]),
												snapshot: () =>
													Effect.sync(() => ({
														at: log.head(principal.tenantId),
														items: [
															{
																key: '1',
																rev: 0,
																sourceScope: scope,
																row: { id: '1', title: 'one' }
															}
														],
														range: {},
														next: 'end'
													}))
											}
										},
										{ log, authenticate: () => Effect.succeed(principal) }
									)
								);
					const store = memoryCacheAdapter();
					const counted = countingCache(store);
					const bus = createAsyncMultiTabBus();
					const leader = connect(c, {
						tabId: 'leader',
						transport: transportFor(server, transportKind),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
					});
					const follower = connect(c, {
						tabId: 'follower',
						transport: transportFor(server, transportKind),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
					const wL = leader.items({ board: 'b1' }).window();
					const wF = follower.items({ board: 'b1' }).window();
					const lL = !speculativeRead ? leader.summary({ board: 'b1' }).window() : undefined;
					const lF = !speculativeRead ? follower.summary({ board: 'b1' }).window() : undefined;
					try {
						await expect.poll(() => wL.status() === 'live' && wF.status() === 'live').toBe(true);
						await expect.poll(() => counted.keys().find((k) => k.includes('items'))).toBeDefined();
						const key = counted.keys().find((k) => k.includes('items'))!;

						// Non-speculative: slow check() runs BEFORE cut(), so follower reads null(S1), leader reads omitted(S2 > S1).
						// Speculative: cut() runs at read entry BEFORE slow check(), so leader reads null(S1), follower reads omitted(S2 > S1).
						delayCheck = true;
						const delayedLeader = wL.refresh();
						await checkEntered.promise;
						if (speculativeRead) {
							currentMeta = undefined;
							await wF.refresh();
							checkRelease.resolve();
							await delayedLeader;
						} else {
							await wF.refresh();
							currentMeta = undefined;
							checkRelease.resolve();
							await delayedLeader;
						}
						await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();

						// Lens slow scopes() allocates snapshotSeq AFTER scopes() completes.
						if (lL && lF) {
							await expect.poll(() => lL.status() === 'live' && lF.status() === 'live').toBe(true);
							await expect.poll(() => counted.keys().find((k) => k.includes('summary'))).toBeDefined();
							const lensKey = counted.keys().find((k) => k.includes('summary'))!;
							delayScopes = true;
							const delayedLens = lL.refresh();
							await scopesEntered.promise;
							await lF.refresh();
							const afterFollower = (await store.load(lensKey))?.savedAt ?? 0;
							scopesRelease.resolve();
							await delayedLens;
							await expect
								.poll(async () => (await store.load(lensKey))?.savedAt ?? 0)
								.toBeGreaterThan(afterFollower);
						}

						wL.dispose();
						lL?.dispose();
						leader.$client.dispose();
						await expect.poll(() => follower.$client.role()).toBe('leader');
						await expect.poll(() => wF.status()).toBe('live');
						expect((await store.load(key))?.meta).toBeUndefined();
					} finally {
						checkRelease.resolve();
						scopesRelease.resolve();
						lL?.dispose();
						lF?.dispose();
						wL.dispose();
						wF.dispose();
						leader.$client.dispose();
						follower.$client.dispose();
						server.dispose();
					}
				}
			}

			// Part B: Two handles on the same cache key in one client (multiTab false & true, blocked & unblocked, both metadata directions).
			for (const multiTab of [false, true]) {
				for (const blockedPredecessor of [false, true]) {
					for (const [staleMeta, freshMeta] of [
						[null, undefined],
						[undefined, null]
					] as const) {
						let currentMeta: JsonValue | undefined = staleMeta;
						const items = collection('items', {
							params: paramsCodec,
							item: rowCodec,
							key: (r) => r.id,
							sort: (r) => [r.score, r.id],
							meta: metaCodec
						});
						const c = contract({ items });
						const log = txLog();
						const checkEntered = gate();
						const checkRelease = gate();
						const blockSaveStarted = gate();
						const blockSaveRelease = gate();
						let delayCheck = false;
						let blockNextSave = false;
						const server = serve(
							c,
							{
								items: {
									speculativeRead: true,
									check: async () => {
										if (delayCheck) {
											delayCheck = false;
											checkEntered.resolve();
											await checkRelease.promise;
										}
									},
									snapshot: () => ({
										at: log.head(principal.tenantId),
										items: [{ id: '1', score: 1, title: 'one' }],
										range: {},
										next: 'end',
										meta: currentMeta
									})
								}
							},
							{ log, authenticate: () => principal }
						);
						const store = memoryCacheAdapter();
						const counted = countingCache(store, {
							async beforeSave() {
								if (blockNextSave) {
									blockNextSave = false;
									blockSaveStarted.resolve();
									await blockSaveRelease.promise;
								}
							}
						});
						const bus = createMemoryMultiTabBus();
						const app = connect(c, {
							tabId: 'single-client',
							transport: httpSseTransport(base, {
								fetch: (i, init) => server.fetch(new Request(i, init))
							}),
							cache: counted.cache,
							cacheSaveDebounceMs: 10,
							multiTab: multiTab ? { port: bus.createTabPort('single-client'), locks: bus.locks } : false
						});
						const h1 = app.items({ board: 'b1' }).window();
						const h2 = app.items({ board: 'b1' }).window();
						let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
						let wReopen: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
						try {
							await expect.poll(() => h1.status() === 'live' && h2.status() === 'live').toBe(true);
							await expect.poll(() => counted.keys().length > 0).toBe(true);
							const key = counted.keys()[0]!;

							if (blockedPredecessor) {
								blockNextSave = true;
								await h1.refresh();
								await blockSaveStarted.promise;
							}

							// h1 starts an older speculative read (staleMeta) whose check() finishes LAST.
							delayCheck = true;
							const staleRead = h1.refresh();
							await checkEntered.promise;

							// h2 reads freshMeta (higher snapshotSeq) and queues/persists it FIRST.
							currentMeta = freshMeta;
							await h2.refresh();

							// h1's older response arrives last and MUST NOT discard or overwrite h2's freshMeta!
							checkRelease.resolve();
							await staleRead;
							blockSaveRelease.resolve();

							await expect.poll(async () => (await store.load(key))?.meta).toBe(freshMeta);
							const settledWrites = counted.writes();
							h1.dispose();
							h2.dispose();
							app.$client.dispose();

							reopened = connect(c, {
								multiTab: false,
								transport: httpSseTransport(base, {
									fetch: (i, init) => server.fetch(new Request(i, init))
								}),
								cache: store
							});
							wReopen = reopened.items({ board: 'b1' }).window();
							await expect.poll(() => wReopen!.status()).toBe('live');
							expect(wReopen.meta()).toBe(freshMeta);
							expect(settledWrites).toBeGreaterThanOrEqual(1);
						} finally {
							checkRelease.resolve();
							blockSaveRelease.resolve();
							wReopen?.dispose();
							reopened?.$client.dispose();
							h1.dispose();
							h2.dispose();
							app.$client.dispose();
							server.dispose();
						}
					}
				}
			}

			// Part C: Hot-path serialization count — single-tab snapshot exports once (not twice) and cache hydration exports 0 times.
			{
				const exportSpy = vi.spyOn(ClientKernel.prototype, 'exportCacheRecord');
				const { c, server } = makeSimpleServer();
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert({ id: 'r1', score: 1, title: 'v1' });
				});
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const app1 = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 10
				});
				const w1 = app1.items({ board: 'b1' }).window();
				let app2: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let w2: ReturnType<ReturnType<typeof app1.items>['window']> | undefined;
				const releaseApp2 = gate();
				try {
					await expect.poll(() => w1.status()).toBe('live');
					await expect.poll(() => counted.writes()).toBe(1);
					expect(exportSpy).toHaveBeenCalledTimes(1);

					w1.dispose();
					app1.$client.dispose();
					exportSpy.mockClear();

					app2 = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, {
							fetch: async (input, init) => {
								await releaseApp2.promise;
								return server.fetch(new Request(input, init));
							}
						}),
						cache: counted.cache,
						cacheSaveDebounceMs: 10
					});
					w2 = app2.items({ board: 'b1' }).window();
					await expect.poll(() => w2!.status() === 'loading' && w2!.row('r1')?.title === 'init').toBe(true);
					expect(exportSpy).toHaveBeenCalledTimes(0);

					releaseApp2.resolve();
					await expect.poll(() => w2!.status()).toBe('live');
					expect(counted.writes()).toBe(1);
				} finally {
					releaseApp2.resolve();
					exportSpy.mockRestore();
					w2?.dispose();
					app2?.$client.dispose();
					w1.dispose();
					app1.$client.dispose();
					server.dispose();
				}
			}
		});

		it('R5.5 #2 (P1): preserves 3-tab handoffs (A->B->C, A->C), aliased feeds, non-meta pagination, terminal-page ordering, and in-flight joiner dedup', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });

			// Part A: 3-tab A:null(1) -> C:omitted(2) -> B:null(3) across all 3 handoffs x 3 delta placements using an ALIASED metadata collection!
			for (const handoff of ['A->B->C', 'A->C-B-closed', 'A->C-A-window-closed'] as const) {
				for (const deltaMode of ['none', 'between-C-and-B', 'after-B'] as const) {
					let currentMeta: JsonValue | undefined = null;
					let rowTitle = 'one';
					// Contract key 'items' differs from wire name 'articles' (explicitly testing aliased lookup).
					const articles = collection('articles', {
						params: paramsCodec,
						item: rowCodec,
						key: (r) => r.id,
						sort: (r) => [r.score, r.id],
						meta: metaCodec
					});
					const c = contract({ items: articles });
					const log = txLog();
					const server = serve(
						c,
						{
							items: {
								check: () => {},
								snapshot: () => ({
									at: log.head(principal.tenantId),
									items: [{ id: '1', score: 1, title: rowTitle }],
									range: {},
									next: 'end',
									meta: currentMeta
								})
							}
						},
						{ log, authenticate: () => principal }
					);
					const makeTransport = () =>
						httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
					const bus = createAsyncMultiTabBus();
					const store = memoryCacheAdapter();
					const counted = countingCache(store);
					const tabA = connect(c, {
						tabId: 'tab-a',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
					});
					const wA = tabA.items({ board: 'b1' }).window();
					let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let tabC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
					let wC: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
					let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
					try {
						await expect.poll(() => wA.status()).toBe('live');
						await expect.poll(() => counted.keys().length > 0).toBe(true);
						const key = counted.keys()[0]!;
						await expect.poll(async () => (await store.load(key))?.meta).toBeNull();

						tabB = connect(c, {
							tabId: 'tab-b',
							transport: makeTransport(),
							cache: counted.cache,
							cacheSaveDebounceMs: 10,
							multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
						});
						wB = tabB.items({ board: 'b1' }).window();
						await expect.poll(() => wB!.status()).toBe('live');

						tabC = connect(c, {
							tabId: 'tab-c',
							transport: makeTransport(),
							cache: counted.cache,
							cacheSaveDebounceMs: 10,
							multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
						});
						wC = tabC.items({ board: 'b1' }).window();
						await expect.poll(() => wC!.status()).toBe('live');

						const publishDelta = async (title: string) => {
							rowTitle = title;
							await server.commit(
								'items',
								{ tenantId: principal.tenantId, params: { board: 'b1' } },
								(emit) => {
									emit.upsert({ id: '1', score: 1, title });
								}
							);
							await expect
								.poll(
									() =>
										wA.row('1')?.title === title &&
										wB!.row('1')?.title === title &&
										wC!.row('1')?.title === title
								)
								.toBe(true);
						};

						// C refreshes to omitted(2).
						currentMeta = undefined;
						await wC.refresh();
						if (deltaMode === 'between-C-and-B') {
							await publishDelta('mid');
						}

						// B refreshes to null(3).
						currentMeta = null;
						await wB.refresh();
						if (deltaMode === 'after-B') {
							await publishDelta('after');
						}

						if (handoff === 'A->B->C') {
							wA.dispose();
							tabA.$client.dispose();
							await expect.poll(() => tabB!.$client.role()).toBe('leader');
							await expect.poll(async () => (await store.load(key))?.meta).toBeNull();
							wB.dispose();
							tabB.$client.dispose();
							await expect.poll(() => tabC!.$client.role()).toBe('leader');
							await expect.poll(() => wC!.status()).toBe('live');
						} else if (handoff === 'A->C-B-closed') {
							wB.dispose();
							tabB.$client.dispose();
							wA.dispose();
							tabA.$client.dispose();
							await expect.poll(() => tabC!.$client.role()).toBe('leader');
							await expect.poll(() => wC!.status()).toBe('live');
						} else {
							// A closes only its window while B stays open.
							wA.dispose();
							await expect.poll(async () => (await store.load(key))?.meta).toBeNull();
							wB.dispose();
							tabB.$client.dispose();
							tabA.$client.dispose();
							await expect.poll(() => tabC!.$client.role()).toBe('leader');
							await expect.poll(() => wC!.status()).toBe('live');
						}

						// Flush an observable barrier on C via another board before asserting storage & reopen.
						const wBarrier = tabC.items({ board: 'barrier' }).window();
						await expect.poll(() => wBarrier.status()).toBe('live');
						await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
						wBarrier.dispose();

						expect((await store.load(key))?.meta).toBeNull();
						reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
						wReopen = reopened.items({ board: 'b1' }).window();
						await expect.poll(() => wReopen!.status()).toBe('live');
						expect(wReopen.meta()).toBeNull();
					} finally {
						wReopen?.dispose();
						reopened?.$client.dispose();
						wA.dispose();
						wB?.dispose();
						wC?.dispose();
						tabA.$client.dispose();
						tabB?.$client.dispose();
						tabC?.$client.dispose();
						server.dispose();
					}
				}
			}

			// Part B: Non-meta collection pagination A -> B -> C and A -> C (with & without delta between reads) preserves hasMore() === false.
			for (const [handoff, withDelta] of [
				['A->B->C', false],
				['A->C', false],
				['A->C', true]
			] as const) {
				let rowTitle = 'one';
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const log = txLog();
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: ({ after }) =>
								after
									? { at: log.head(principal.tenantId), items: [], range: {}, next: 'end' }
									: {
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: rowTitle }],
											range: { to: [1, '1'] },
											next: 'cursor-1'
										}
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window({ limit: 1 });
				let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let tabC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let wC: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				try {
					await expect.poll(() => wA.status()).toBe('live');
					await wA.extend();
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.next).toBe('end');

					tabB = connect(c, {
						tabId: 'tab-b',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
					});
					wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wB!.status()).toBe('live');

					tabC = connect(c, {
						tabId: 'tab-c',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
					});
					wC = tabC.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wC!.status()).toBe('live');

					await wC.refresh();
					expect(wC.hasMore()).toBe(true);
					if (withDelta) {
						rowTitle = 'two';
						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'b1' } },
							(emit) => {
								emit.upsert({ id: '1', score: 1, title: 'two' });
							}
						);
						await expect
							.poll(() => wC!.row('1')?.title === 'two' && wB!.row('1')?.title === 'two')
							.toBe(true);
					}
					await wB.refresh();
					await wB.extend();
					expect(wB.hasMore()).toBe(false);

					if (handoff === 'A->B->C') {
						wA.dispose();
						tabA.$client.dispose();
						await expect.poll(() => tabB!.$client.role()).toBe('leader');
						wB.dispose();
						tabB.$client.dispose();
					} else {
						wB.dispose();
						tabB.$client.dispose();
						wA.dispose();
						tabA.$client.dispose();
					}
					await expect.poll(() => tabC!.$client.role()).toBe('leader');
					await expect.poll(() => wC!.status()).toBe('live');

					const wBarrier = tabC.items({ board: 'barrier' }).window({ limit: 1 });
					await expect.poll(() => wBarrier.status()).toBe('live');
					await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
					wBarrier.dispose();

					expect((await store.load(key))?.next).toBe('end');
					reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
					wReopen = reopened.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.hasMore()).toBe(false);
				} finally {
					wReopen?.dispose();
					reopened?.$client.dispose();
					wA.dispose();
					wB?.dispose();
					wC?.dispose();
					tabA.$client.dispose();
					tabB?.$client.dispose();
					tabC?.$client.dispose();
					server.dispose();
				}
			}

			// Part C: Older terminal empty-extend() (B: next:'end', null) MUST NOT overwrite newer refresh (A: next:'cursor-1', omitted).
			{
				let page1Meta: JsonValue | undefined = null;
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
							check: () => {},
							snapshot: ({ after }) =>
								after
									? {
											at: log.head(principal.tenantId),
											items: [],
											range: {},
											next: 'end',
											meta: null
										}
									: {
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: 'one' }],
											range: { to: [1, '1'] },
											next: 'cursor-1',
											meta: page1Meta
										}
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const tabB = connect(c, {
					tabId: 'tab-b',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window({ limit: 1 });
				const wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
				try {
					await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;

					// B completes older empty terminal extend() with meta: null.
					await wB.extend();
					await expect.poll(async () => (await store.load(key))?.next).toBe('end');
					const afterB = (await store.load(key))?.savedAt ?? 0;

					// A subsequently refreshes to newer page 1 (cursor-1, omitted metadata).
					page1Meta = undefined;
					await wA.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
					const afterA = (await store.load(key))?.savedAt ?? 0;
					expect(afterA).toBeGreaterThan(afterB);

					// Ownership transfers A -> B: B's older terminal record MUST NOT overwrite A!
					wA.dispose();
					tabA.$client.dispose();
					await expect.poll(() => tabB.$client.role()).toBe('leader');
					const wBarrier = tabB.items({ board: 'barrier' }).window({ limit: 1 });
					await expect.poll(() => wBarrier.status()).toBe('live');
					await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
					wBarrier.dispose();

					const finalRecord = await store.load(key);
					expect(finalRecord?.meta).toBeUndefined();
					expect(finalRecord?.next).toBe('cursor-1');
					expect(finalRecord?.savedAt).toBe(afterA);
				} finally {
					wA.dispose();
					wB.dispose();
					tabA.$client.dispose();
					tabB.$client.dispose();
					server.dispose();
				}
			}

			// Part D: In-flight joiner deduplication writes ONCE for BOTH non-meta AND meta-bearing collections.
			for (const withMeta of [false, true]) {
				const items = withMeta
					? collection('items', {
							params: paramsCodec,
							item: rowCodec,
							key: (r) => r.id,
							sort: (r) => [r.score, r.id],
							meta: metaCodec
						})
					: collection('items', {
							params: paramsCodec,
							item: rowCodec,
							key: (r) => r.id,
							sort: (r) => [r.score, r.id]
						});
				const c = contract({ items });
				const log = txLog();
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: withMeta ? null : undefined
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const bus = createMemoryMultiTabBus();
				const store = memoryCacheAdapter();
				const saveStarted = gate();
				const saveRelease = gate();
				let blockedOnce = false;
				const counted = countingCache(store, {
					async beforeSave() {
						if (!blockedOnce) {
							blockedOnce = true;
							saveStarted.resolve();
							await saveRelease.promise;
						}
					}
				});
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const leader = connect(c, {
					tabId: 'leader',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('leader'), locks: bus.locks }
				});
				const lw = leader.items({ board: 'b1' }).window();
				let follower: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let fw: ReturnType<ReturnType<typeof leader.items>['window']> | undefined;
				try {
					await saveStarted.promise;
					follower = connect(c, {
						tabId: 'follower',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('follower'), locks: bus.locks }
					});
					fw = follower.items({ board: 'b1' }).window();
					await expect.poll(() => fw!.status()).toBe('live');

					leader.$client.abdicate();
					await expect.poll(() => follower!.$client.role()).toBe('leader');
					saveRelease.resolve();
					await expect.poll(() => counted.writes()).toBe(1);
					const key = counted.keys()[0]!;
					const wBarrier = follower.items({ board: 'barrier' }).window();
					await expect.poll(() => wBarrier.status()).toBe('live');
					await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
					wBarrier.dispose();
					expect(counted.keys().filter((k) => k === key)).toHaveLength(1);
				} finally {
					saveRelease.resolve();
					fw?.dispose();
					lw.dispose();
					follower?.$client.dispose();
					leader.$client.dispose();
					server.dispose();
				}
			}

			// Part E: Follower cache_owner claim (savedAt > 0) notifies only the leader; sibling followers ignore it until the leader publishes (savedAt === undefined).
			{
				const bus = createMemoryMultiTabBus();
				const leader = new TransportLeader({
					tabId: 'tab-a',
					channelName: 'r55-claim-filter',
					port: bus.createTabPort('tab-a'),
					locks: bus.locks,
					staleLeaderTimeoutMs: 6000
				});
				const followerB = new TransportLeader({
					tabId: 'tab-b',
					channelName: 'r55-claim-filter',
					port: bus.createTabPort('tab-b'),
					locks: bus.locks,
					staleLeaderTimeoutMs: 6000
				});
				const followerC = new TransportLeader({
					tabId: 'tab-c',
					channelName: 'r55-claim-filter',
					port: bus.createTabPort('tab-c'),
					locks: bus.locks,
					staleLeaderTimeoutMs: 6000
				});
				const leaderClaims: Array<{ readonly key: string; readonly tab: string; readonly savedAt: number }> =
					[];
				const followerCOwners: Array<{ readonly key: string; readonly owner: string | undefined }> = [];
				leader.onCacheOwnerClaim((key, tab, savedAt) => leaderClaims.push({ key, tab, savedAt }));
				followerC.onCacheOwner((key, owner) => followerCOwners.push({ key, owner }));
				try {
					leader.start();
					await expect.poll(() => leader.role === 'leader' && leader.term > 0).toBe(true);
					followerB.start();
					followerC.start();
					await expect
						.poll(
							() =>
								followerB.role === 'follower' &&
								followerC.role === 'follower' &&
								followerB.term === leader.term &&
								followerC.term === leader.term
						)
						.toBe(true);

					followerB.claimCacheOwner('k1', 42);
					await expect.poll(() => leaderClaims).toEqual([{ key: 'k1', tab: 'tab-b', savedAt: 42 }]);
					expect(followerCOwners).toEqual([]);

					leader.publishCacheOwner('k1', 'tab-b');
					await expect.poll(() => followerCOwners).toEqual([{ key: 'k1', owner: 'tab-b' }]);
				} finally {
					followerC.dispose();
					followerB.dispose();
					leader.dispose();
				}
			}
		}, 15_000);

		it('R5.5 #3 (P1): keeps journal-owned snapshotSeq strictly monotonic across fresh ServerKernel restarts and frozen clocks', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
			const nowSpy = vi.spyOn(Date, 'now').mockReturnValue(1_750_000_000_000);
			try {
				// Part A: Independent ServerKernel instances sharing memoryLog & txLog keep nextSnapshotSeq strictly increasing under frozen Date.now without advancing log.head.
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id],
					meta: metaCodec
				});
				const c = contract({ items });
				for (const sharedLog of [memoryLog({ epoch: 'e-mem' }), txLog()]) {
					const k1 = new ServerKernel(c, sharedLog);
					const s1 = k1.nextSnapshotSeq();
					const s2 = k1.nextSnapshotSeq();
					const k2 = new ServerKernel(c, sharedLog);
					const s3 = k2.nextSnapshotSeq();
					expect(s2).toBeGreaterThan(s1);
					expect(s3).toBeGreaterThan(s2);
					expect(sharedLog.head(principal.tenantId)).toBe(0);
				}

				// Part B: End-to-end restart sharing exact journal & epoch under frozen clock persists final empty extend() AND accepts same-ms metadata refresh in both multiTab modes.
				for (const multiTab of [false, true]) {
					let page1Meta: JsonValue | undefined = undefined;
					let endMeta: JsonValue | undefined = null;
					const log = txLog();
					const handlers = {
						items: {
							check: () => {},
							snapshot: ({ after }: { readonly after?: string }) =>
								after
									? {
											at: log.head(principal.tenantId),
											items: [],
											range: {},
											next: 'end',
											meta: endMeta
										}
									: {
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: 'one' }],
											range: { to: [1, '1'] as const },
											next: 'cursor-1',
											meta: page1Meta
										}
						}
					};
					const server1 = serve(c, handlers, { log, authenticate: () => principal });
					let activeServer = server1;
					let server2: ReturnType<typeof serve<typeof c.feeds>> | undefined;
					const bus = createMemoryMultiTabBus();
					const store = memoryCacheAdapter();
					const counted = countingCache(store);
					const app = connect(c, {
						tabId: 'tab-restart',
						transport: httpSseTransport(base, {
							fetch: (i, init) => activeServer.fetch(new Request(i, init))
						}),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: multiTab ? { port: bus.createTabPort('tab-restart'), locks: bus.locks } : false
					});
					const win = app.items({ board: 'b1' }).window({ limit: 1 });
					let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let wReopen: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
					try {
						await expect.poll(() => win.status()).toBe('live');
						await expect.poll(() => counted.keys().length > 0).toBe(true);
						const key = counted.keys()[0]!;
						const seq1 = (await store.load(key))?.savedAt ?? 0;
						expect(seq1).toBeGreaterThan(0);

						// Restart with a fresh ServerKernel sharing the exact same journal & epoch at the EXACT same frozen Date.now()!
						server2 = serve(c, handlers, { log, authenticate: () => principal });
						activeServer = server2;
						server1.dispose();

						await win.extend();
						await expect.poll(async () => (await store.load(key))?.next).toBe('end');
						const afterExtend = await store.load(key);
						expect(afterExtend?.meta).toBeNull();
						expect(afterExtend?.savedAt ?? 0).toBeGreaterThan(seq1);

						// Same-ms metadata refresh after restart (null -> 'fresh') is also accepted and advances savedAt!
						page1Meta = 'fresh';
						await win.refresh();
						await expect.poll(async () => (await store.load(key))?.meta).toBe('fresh');
						const afterRefresh = await store.load(key);
						expect(afterRefresh?.savedAt ?? 0).toBeGreaterThan(afterExtend?.savedAt ?? 0);

						// And a second empty extend() returns to next:'end', meta:null and persists cleanly for reopen!
						endMeta = null;
						await win.extend();
						await expect.poll(async () => (await store.load(key))?.next).toBe('end');
						expect((await store.load(key))?.meta).toBeNull();

						win.dispose();
						app.$client.dispose();
						reopened = connect(c, {
							multiTab: false,
							transport: httpSseTransport(base, {
								fetch: (i, init) => activeServer.fetch(new Request(i, init))
							}),
							cache: store
						});
						wReopen = reopened.items({ board: 'b1' }).window({ limit: 1 });
						await expect.poll(() => wReopen!.status()).toBe('live');
						expect(wReopen.meta()).toBeNull();
						expect(wReopen.hasMore()).toBe(false);
					} finally {
						wReopen?.dispose();
						reopened?.$client.dispose();
						win.dispose();
						app.$client.dispose();
						server1.dispose();
						server2?.dispose();
					}
				}
			} finally {
				nowSpy.mockRestore();
			}
		});

		it('R5.6 #1 (P1): delta after handoff never regresses newer snapshot metadata, pagination, competing handles, or terminal ordering', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });

			// Part A: 3-tab metadata A:null(1) -> C:omitted(2) -> B:null(3), handoff A->B->C & A->C (B closed first), then delta on C.
			for (const handoff of ['A->B->C', 'A->C'] as const) {
				let currentMeta: JsonValue | undefined = null;
				let rowTitle = 'init';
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
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: rowTitle }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window();
				let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let tabC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let wC: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				try {
					await expect.poll(() => wA.status()).toBe('live');
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBeNull();

					tabB = connect(c, {
						tabId: 'tab-b',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
					});
					wB = tabB.items({ board: 'b1' }).window();
					await expect.poll(() => wB!.status()).toBe('live');

					tabC = connect(c, {
						tabId: 'tab-c',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
					});
					wC = tabC.items({ board: 'b1' }).window();
					await expect.poll(() => wC!.status()).toBe('live');

					currentMeta = undefined;
					await wC.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
					currentMeta = null;
					await wB.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeNull();
					const savedBeforeHandoff = (await store.load(key))?.savedAt ?? 0;

					if (handoff === 'A->B->C') {
						wA.dispose();
						tabA.$client.dispose();
						await expect.poll(() => tabB!.$client.role()).toBe('leader');
						wB.dispose();
						tabB.$client.dispose();
					} else {
						wB.dispose();
						tabB.$client.dispose();
						wA.dispose();
						tabA.$client.dispose();
					}
					await expect.poll(() => tabC!.$client.role()).toBe('leader');
					await expect.poll(() => wC!.status()).toBe('live');

					// Post-handoff live deltas (cp=1, cp=2) on stale snapshot window C MUST advance storage checkpoint & row while preserving newer meta & savedAt!
					rowTitle = 'v1';
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(() => wC!.row('1')?.title).toBe('v1');
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

					rowTitle = 'v2';
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v2' });
					});
					await expect.poll(() => wC!.row('1')?.title).toBe('v2');

					// Dispose surviving client and inspect storage BEFORE online reopen/replay.
					wC!.dispose();
					tabC!.$client.dispose();
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

					const stored = await store.load(key);
					expect(stored?.checkpoint).toBe(2);
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
					expect(stored?.meta).toBeNull();
					expect(stored?.savedAt).toBe(savedBeforeHandoff);

					reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
					wReopen = reopened.items({ board: 'b1' }).window();
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.meta()).toBeNull();
					expect(wReopen.row('1')?.title).toBe('v2');
				} finally {
					wReopen?.dispose();
					reopened?.$client.dispose();
					wA.dispose();
					wB?.dispose();
					wC?.dispose();
					tabA.$client.dispose();
					tabB?.$client.dispose();
					tabC?.$client.dispose();
					server.dispose();
				}
			}

			// Part B: 3-tab non-meta pagination A:end -> C:cursor-1 -> B:end, handoff A->B->C & A->C, then delta on C.
			for (const handoff of ['A->B->C', 'A->C'] as const) {
				let rowTitle = 'one';
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const log = txLog();
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: ({ after }) =>
								after
									? { at: log.head(principal.tenantId), items: [], range: {}, next: 'end' }
									: {
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: rowTitle }],
											range: { to: [1, '1'] },
											next: 'cursor-1'
										}
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window({ limit: 1 });
				let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let tabC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				let wC: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				try {
					await expect.poll(() => wA.status()).toBe('live');
					await wA.extend();
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.next).toBe('end');

					tabB = connect(c, {
						tabId: 'tab-b',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
					});
					wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wB!.status()).toBe('live');

					tabC = connect(c, {
						tabId: 'tab-c',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
					});
					wC = tabC.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wC!.status()).toBe('live');

					await wC.refresh();
					await expect.poll(async () => (await store.load(key))?.next).toBe('cursor-1');
					await wB.refresh();
					await wB.extend();
					await expect.poll(async () => (await store.load(key))?.next).toBe('end');
					const savedBeforeHandoff = (await store.load(key))?.savedAt ?? 0;

					if (handoff === 'A->B->C') {
						wA.dispose();
						tabA.$client.dispose();
						await expect.poll(() => tabB!.$client.role()).toBe('leader');
						wB.dispose();
						tabB.$client.dispose();
					} else {
						wB.dispose();
						tabB.$client.dispose();
						wA.dispose();
						tabA.$client.dispose();
					}
					await expect.poll(() => tabC!.$client.role()).toBe('leader');
					await expect.poll(() => wC!.status()).toBe('live');

					rowTitle = 'v1';
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(() => wC!.row('1')?.title).toBe('v1');
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

					rowTitle = 'v2';
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v2' });
					});
					await expect.poll(() => wC!.row('1')?.title).toBe('v2');

					wC!.dispose();
					tabC!.$client.dispose();
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

					const stored = await store.load(key);
					expect(stored?.checkpoint).toBe(2);
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
					expect(stored?.next).toBe('end');
					expect(stored?.savedAt).toBe(savedBeforeHandoff);
				} finally {
					wA.dispose();
					wB?.dispose();
					wC?.dispose();
					tabA.$client.dispose();
					tabB?.$client.dispose();
					tabC?.$client.dispose();
					server.dispose();
				}
			}

			// Part C: Competing handles in one client (multiTab false & true) + older terminal vs newer refresh + post-handoff delta.
			for (const multiTab of [false, true]) {
				let currentMeta: JsonValue | undefined = null;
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
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const bus = createMemoryMultiTabBus();
				const app = connect(c, {
					tabId: 'single',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: multiTab ? { port: bus.createTabPort('single'), locks: bus.locks } : false
				});
				const h1 = app.items({ board: 'b1' }).window();
				const h2 = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => h1.status() === 'live' && h2.status() === 'live').toBe(true);
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					currentMeta = undefined;
					await h2.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
					const savedBeforeDispose = (await store.load(key))?.savedAt ?? 0;
					h2.dispose();

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(() => h1.row('1')?.title).toBe('v1');
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v2' });
					});
					await expect.poll(() => h1.row('1')?.title).toBe('v2');

					h1.dispose();
					app.$client.dispose();
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

					const stored = await store.load(key);
					expect(stored?.checkpoint).toBe(2);
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
					expect(stored?.meta).toBeUndefined();
					expect(stored?.savedAt).toBe(savedBeforeDispose);
				} finally {
					h1.dispose();
					h2.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}

			// Part D: Older terminal empty-extend() (B: next:'end', null) vs newer refresh (A: next:'cursor-1', omitted) + delta after A->B handoff.
			{
				let page1Meta: JsonValue | undefined = null;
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
							check: () => {},
							snapshot: ({ after }) =>
								after
									? {
											at: log.head(principal.tenantId),
											items: [],
											range: {},
											next: 'end',
											meta: null
										}
									: {
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: 'one' }],
											range: { to: [1, '1'] },
											next: 'cursor-1',
											meta: page1Meta
										}
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const tabB = connect(c, {
					tabId: 'tab-b',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
				});
				const wA = tabA.items({ board: 'b1' }).window({ limit: 1 });
				const wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
				try {
					await expect.poll(() => wA.status() === 'live' && wB.status() === 'live').toBe(true);
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;

					await wB.extend();
					await expect.poll(async () => (await store.load(key))?.next).toBe('end');
					page1Meta = undefined;
					await wA.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
					const savedBeforeHandoff = (await store.load(key))?.savedAt ?? 0;

					wA.dispose();
					tabA.$client.dispose();
					await expect.poll(() => tabB.$client.role()).toBe('leader');

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(() => wB.row('1')?.title).toBe('v1');
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v2' });
					});
					await expect.poll(() => wB.row('1')?.title).toBe('v2');

					wB.dispose();
					tabB.$client.dispose();
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

					const finalRecord = await store.load(key);
					expect(finalRecord?.checkpoint).toBe(2);
					expect(readRowTitle(finalRecord?.rows['1']?.row)).toBe('v2');
					expect(finalRecord?.meta).toBeUndefined();
					expect(finalRecord?.next).toBe('cursor-1');
					expect(finalRecord?.savedAt).toBe(savedBeforeHandoff);
				} finally {
					wA.dispose();
					wB.dispose();
					tabA.$client.dispose();
					tabB.$client.dispose();
					server.dispose();
				}
			}
		}, 15_000);

		it('R5.6 #2 (P1): identical-content joiner deduplication durably touches savedAt against slow speculative refresh whether joiner closes after or while queued', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
			for (const closeWhileQueued of [false, true]) {
				for (const [initialMeta, staleMeta] of [
					[null, undefined],
					[undefined, null]
				] as const) {
					let currentMeta: JsonValue | undefined = initialMeta;
					const items = collection('items', {
						params: paramsCodec,
						item: rowCodec,
						key: (r) => r.id,
						sort: (r) => [r.score, r.id],
						meta: metaCodec
					});
					const c = contract({ items });
					const log = txLog();
					let delayCheck = false;
					const checkEntered = gate();
					const checkRelease = gate();
					const server = serve(
						c,
						{
							items: {
								speculativeRead: true,
								check: async () => {
									if (delayCheck) {
										delayCheck = false;
										checkEntered.resolve();
										await checkRelease.promise;
									}
								},
								snapshot: () => ({
									at: log.head(principal.tenantId),
									items: [{ id: '1', score: 1, title: 'one' }],
									range: {},
									next: 'end',
									meta: currentMeta
								})
							}
						},
						{ log, authenticate: () => principal }
					);
					const makeTransport = () =>
						httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
					const bus = createAsyncMultiTabBus();
					const store = memoryCacheAdapter();
					const saveStarted = gate();
					const saveRelease = gate();
					let blockInitial = true;
					let initialSavedAt = 0;
					const counted = countingCache(store, {
						async beforeSave(_key, record) {
							if (blockInitial) {
								blockInitial = false;
								initialSavedAt = record.savedAt ?? 0;
								saveStarted.resolve();
								await saveRelease.promise;
							}
						}
					});
					const tabA = connect(c, {
						tabId: 'tab-a',
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
					});
					const wA = tabA.items({ board: 'b1' }).window();
					let tabB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let wB: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
					let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
					let staleRefresh: Promise<void> | undefined;
					try {
						await saveStarted.promise;

						// A starts a slow speculative refresh reading staleMeta (snapshotSeq = 2).
						currentMeta = staleMeta;
						delayCheck = true;
						staleRefresh = wA.refresh();
						await checkEntered.promise;

						// B joins and reads initialMeta (snapshotSeq = 3), identical content to A's blocked initial write (1).
						currentMeta = initialMeta;
						tabB = connect(c, {
							tabId: 'tab-b',
							transport: makeTransport(),
							cache: counted.cache,
							cacheSaveDebounceMs: 10,
							multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
						});
						wB = tabB.items({ board: 'b1' }).window();
						await expect.poll(() => wB!.status()).toBe('live');

						if (closeWhileQueued) {
							// Case (b): Close B WHILE B's deduplication is still queued behind A's blocked save!
							wB.dispose();
							tabB.$client.dispose();
							saveRelease.resolve();
							await expect.poll(() => counted.writes()).toBe(1);
						} else {
							// Case (a): Release A's initial write (1); B deduplicates via touchSavedAt (0 extra saveAtomic writes), then B closes.
							saveRelease.resolve();
							await expect.poll(() => counted.writes()).toBe(1);
							const keyBeforeClose = counted.keys()[0]!;
							const wBarrierB = tabB.items({ board: 'barrier-b' }).window();
							await expect.poll(() => wBarrierB.status()).toBe('live');
							await expect.poll(() => counted.keys().some((k) => k !== keyBeforeClose)).toBe(true);
							wBarrierB.dispose();
							wB.dispose();
							tabB.$client.dispose();
						}

						const key = counted.keys()[0]!;
						// Wait for B's touchSavedAt to durably bump storage savedAt past A's initial write (1 -> 3).
						await expect
							.poll(async () => (await store.load(key))?.savedAt ?? 0)
							.toBeGreaterThan(initialSavedAt);

						// Release A's slow speculative refresh (2) — must be rejected by storage's durably touched savedAt (3)!
						checkRelease.resolve();
						await staleRefresh;

						const wBarrierA = tabA.items({ board: 'barrier-a' }).window();
						await expect.poll(() => wBarrierA.status()).toBe('live');
						await expect
							.poll(() => counted.keys().filter((k) => k !== key).length)
							.toBeGreaterThanOrEqual(closeWhileQueued ? 1 : 2);
						wBarrierA.dispose();

						expect(counted.keys().filter((k) => k === key)).toHaveLength(1);
						expect((await store.load(key))?.meta).toBe(initialMeta);

						reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
						wReopen = reopened.items({ board: 'b1' }).window();
						await expect.poll(() => wReopen!.status()).toBe('live');
						expect(wReopen.meta()).toBe(initialMeta);
					} finally {
						saveRelease.resolve();
						checkRelease.resolve();
						await staleRefresh?.catch(() => {});
						wReopen?.dispose();
						reopened?.$client.dispose();
						wB?.dispose();
						wA.dispose();
						tabB?.$client.dispose();
						tabA.$client.dispose();
						server.dispose();
					}
				}
			}
		});

		it('R5.6 #3 (P1): delayed readForOpen hydration never resets newer persisted freshness in multiTab false or true', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
			for (const multiTab of [false, true]) {
				for (const delayedUndefined of [false, true]) {
					let currentMeta: JsonValue | undefined = null;
					const items = collection('items', {
						params: paramsCodec,
						item: rowCodec,
						key: (r) => r.id,
						sort: (r) => [r.score, r.id],
						meta: metaCodec
					});
					const c = contract({ items });
					const log = txLog();
					let delayCheck = false;
					const checkEntered = gate();
					const checkRelease = gate();
					const server = serve(
						c,
						{
							items: {
								speculativeRead: true,
								check: async () => {
									if (delayCheck) {
										delayCheck = false;
										checkEntered.resolve();
										await checkRelease.promise;
									}
								},
								snapshot: () => ({
									at: log.head(principal.tenantId),
									items: [{ id: '1', score: 1, title: 'one' }],
									range: {},
									next: 'end',
									meta: currentMeta
								})
							}
						},
						{ log, authenticate: () => principal }
					);
					const store = memoryCacheAdapter();
					let pauseNextRead = false;
					const readPaused = gate();
					const readRelease = gate();
					const delayedCache: CacheAdapter = {
						...store,
						async readForOpen(key, identity) {
							const result = store.readForOpen
								? await store.readForOpen(key, identity)
								: { record: await store.load(key), permit: { scopeToken: 't' } };
							if (pauseNextRead) {
								pauseNextRead = false;
								readPaused.resolve();
								await readRelease.promise;
								return delayedUndefined ? { record: undefined, permit: result.permit } : result;
							}
							return result;
						}
					};
					const counted = countingCache(delayedCache);
					const bus = createMemoryMultiTabBus();
					const app = connect(c, {
						tabId: 'single',
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: counted.cache,
						cacheSaveDebounceMs: 10,
						multiTab: multiTab ? { port: bus.createTabPort('single'), locks: bus.locks } : false
					});
					const h1 = app.items({ board: 'b1' }).window();
					let h2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
					let h3: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
					try {
						await expect.poll(() => h1.status()).toBe('live');
						await expect.poll(() => counted.keys().length > 0).toBe(true);
						const key = counted.keys()[0]!;
						await expect.poll(async () => (await store.load(key))?.meta).toBeNull();

						// Start h2 whose readForOpen captures the older record (or undefined) and pauses.
						pauseNextRead = true;
						h2 = app.items({ board: 'b1' }).window();
						let h2SawStaleMeta = false;
						const stopH2 = h2.subscribeIds(() => {
							if (h2!.meta() === null) {
								h2SawStaleMeta = true;
							}
						});
						await readPaused.promise;

						// Start slow older speculative refresh on h1 (stale null), then complete newer refresh on h3 (omitted).
						delayCheck = true;
						const olderRefresh = h1.refresh();
						await checkEntered.promise;

						currentMeta = undefined;
						h3 = app.items({ board: 'b1' }).window();
						await expect.poll(() => h3!.status()).toBe('live');
						await h3.refresh();
						await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();

						// Release h2's delayed readForOpen (older record / undefined) — must neither hydrate stale meta nor clobber #persisted!
						readRelease.resolve();
						await expect.poll(() => h2!.status()).toBe('live');
						stopH2();
						expect(h2SawStaleMeta).toBe(false);
						expect(h2.meta()).toBeUndefined();

						// Now release older speculative refresh — must still be rejected!
						checkRelease.resolve();
						await olderRefresh;
						const wBarrier = app.items({ board: 'barrier' }).window();
						await expect.poll(() => wBarrier.status()).toBe('live');
						await expect.poll(() => counted.keys().some((k) => k !== key)).toBe(true);
						wBarrier.dispose();

						expect((await store.load(key))?.meta).toBeUndefined();
					} finally {
						readRelease.resolve();
						checkRelease.resolve();
						h1.dispose();
						h2?.dispose();
						h3?.dispose();
						app.$client.dispose();
						server.dispose();
					}
				}
			}
		});

		it('R5.6 #4 (P1): custom SyncLog and custom TxLogStorageAdapter without nextSnapshotSeq stay strictly monotonic across fresh ESM imports and frozen clocks', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
			const nowSpy = vi.spyOn(Date, 'now').mockReturnValue(1_750_000_000_000);
			try {
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id],
					meta: metaCodec
				});
				const c = contract({ items });

				// Custom SyncLog omitting nextSnapshotSeq entirely.
				const baseMem = memoryLog({ epoch: 'e-custom-log' });
				const customSyncLog: SyncLog = {
					_tier: 'memory',
					get epoch() {
						return baseMem.epoch;
					},
					head: (t) => baseMem.head(t),
					append: (input) => baseMem.append(input),
					replay: (...args) => baseMem.replay(...args),
					replaySources: baseMem.replaySources ? (...args) => baseMem.replaySources!(...args) : undefined,
					getReceipt: (...args) => baseMem.getReceipt(...args),
					beginReceipt: (...args) => baseMem.beginReceipt(...args),
					finishReceipt: (...args) => baseMem.finishReceipt(...args),
					isNamespaceRetired: (...args) => baseMem.isNamespaceRetired(...args),
					retireNamespace: (...args) => baseMem.retireNamespace(...args),
					stats: () => baseMem.stats()
				};

				// Custom TxLogStorageAdapter omitting nextSnapshotSeq entirely, freshly wrapped in txLog(adapter) on each restart.
				const baseTx = createMemoryTxLogAdapter({ epoch: 'e-custom-tx' });
				const customTxAdapter: TxLogStorageAdapter = {
					get epoch() {
						return baseTx.epoch;
					},
					head: (t) => baseTx.head(t),
					append: (input) => baseTx.append(input),
					replay: (...args) => baseTx.replay(...args),
					replaySources: baseTx.replaySources ? (...args) => baseTx.replaySources!(...args) : undefined,
					getReceipt: (...args) => baseTx.getReceipt(...args),
					beginReceipt: (...args) => baseTx.beginReceipt(...args),
					finishReceipt: (...args) => baseTx.finishReceipt(...args),
					isNamespaceRetired: (...args) => baseTx.isNamespaceRetired(...args),
					retireNamespace: (...args) => baseTx.retireNamespace(...args),
					putJob: (record) => baseTx.putJob(record),
					getJob: (t, id) => baseTx.getJob(t, id),
					stats: () => baseTx.stats()
				};

				// Part A: Independently imported fresh ESM modules under frozen Date.now stay strictly monotonic with 0 head advance.
				const freshUrl = (rel: string, tag: string) => new URL(`${rel}?fresh=${tag}`, import.meta.url).href;
				const skMod1 = (await import(freshUrl('../../src/core/server-kernel.ts', 'r56-1'))) as {
					ServerKernel: typeof ServerKernel;
				};
				const skMod2 = (await import(freshUrl('../../src/core/server-kernel.ts', 'r56-2'))) as {
					ServerKernel: typeof ServerKernel;
				};
				const logMod1 = (await import(freshUrl('../../src/core/log.ts', 'r56-1'))) as { txLog: typeof txLog };
				const logMod2 = (await import(freshUrl('../../src/core/log.ts', 'r56-2'))) as { txLog: typeof txLog };

				const kLog1 = new skMod1.ServerKernel(c, customSyncLog);
				const kLog2 = new skMod2.ServerKernel(c, customSyncLog);
				const sLog1 = kLog1.nextSnapshotSeq();
				const sLog2 = kLog2.nextSnapshotSeq();
				expect(sLog2).toBeGreaterThan(sLog1);
				expect(customSyncLog.head(principal.tenantId)).toBe(0);

				const frozenSyncLog = Object.freeze({ ...customSyncLog });
				const kFrozen1 = new skMod1.ServerKernel(c, frozenSyncLog);
				const kFrozen2 = new skMod2.ServerKernel(c, frozenSyncLog);
				const sFrozen1 = kFrozen1.nextSnapshotSeq();
				const sFrozen2 = kFrozen2.nextSnapshotSeq();
				expect(sFrozen2).toBeGreaterThan(sFrozen1);

				// Freezing customSyncLog & customTxAdapter AFTER first allocation must remain strictly monotonic across fresh ESM imports!
				const lateFrozenLog = { ...customSyncLog };
				const lateFrozenTx = { ...customTxAdapter };
				const skMod3 = (await import(freshUrl('../../src/core/server-kernel.ts', 'r56-3'))) as {
					ServerKernel: typeof ServerKernel;
				};
				const logMod3 = (await import(freshUrl('../../src/core/log.ts', 'r56-3'))) as { txLog: typeof txLog };
				const sLateLog1 = new skMod1.ServerKernel(c, lateFrozenLog).nextSnapshotSeq();
				const sLateTx1 = new skMod1.ServerKernel(c, logMod1.txLog(lateFrozenTx)).nextSnapshotSeq();
				Object.freeze(lateFrozenLog);
				Object.freeze(lateFrozenTx);
				const sLateLog2 = new skMod3.ServerKernel(c, lateFrozenLog).nextSnapshotSeq();
				const sLateTx2 = new skMod3.ServerKernel(c, logMod3.txLog(lateFrozenTx)).nextSnapshotSeq();
				expect(sLateLog2).toBeGreaterThan(sLateLog1);
				expect(sLateTx2).toBeGreaterThan(sLateTx1);
				expect(lateFrozenLog.head(principal.tenantId)).toBe(0);
				expect(lateFrozenTx.head(principal.tenantId)).toBe(0);

				const kTx1 = new skMod1.ServerKernel(c, logMod1.txLog(customTxAdapter));
				const kTx2 = new skMod2.ServerKernel(c, logMod2.txLog(customTxAdapter));
				const sTx1 = kTx1.nextSnapshotSeq();
				const sTx2 = kTx2.nextSnapshotSeq();
				expect(sTx2).toBeGreaterThan(sTx1);
				expect(customTxAdapter.head(principal.tenantId)).toBe(0);

				// Part B: End-to-end serve() restart across both custom SyncLog and fresh txLog(customTxAdapter) in multiTab false & true.
				for (const kind of ['customLog', 'customTx'] as const) {
					for (const multiTab of [false, true]) {
						let page1Meta: JsonValue | undefined = undefined;
						const makeLog = (): SyncLog => (kind === 'customLog' ? customSyncLog : txLog(customTxAdapter));
						const makeHandlers = (log: SyncLog) => ({
							items: {
								check: () => {},
								snapshot: ({ after }: { readonly after?: string }) =>
									after
										? {
												at: log.head(principal.tenantId),
												items: [],
												range: {},
												next: 'end' as const,
												meta: null
											}
										: {
												at: log.head(principal.tenantId),
												items: [{ id: '1', score: 1, title: 'one' }],
												range: { to: [1, '1'] as const },
												next: 'cursor-1',
												meta: page1Meta
											}
							}
						});
						const log1 = makeLog();
						const server1 = serve(c, makeHandlers(log1), { log: log1, authenticate: () => principal });
						let server2: ReturnType<typeof serve<typeof c.feeds>> | undefined;
						let activeServer = server1;
						const store = memoryCacheAdapter();
						const counted = countingCache(store);
						const bus = createMemoryMultiTabBus();
						const app = connect(c, {
							tabId: `tab-${kind}-${String(multiTab)}`,
							transport: httpSseTransport(base, {
								fetch: (i, init) => activeServer.fetch(new Request(i, init))
							}),
							cache: counted.cache,
							cacheSaveDebounceMs: 10,
							multiTab: multiTab
								? { port: bus.createTabPort(`tab-${kind}-${String(multiTab)}`), locks: bus.locks }
								: false
						});
						const win = app.items({ board: 'b1' }).window({ limit: 1 });
						try {
							await expect.poll(() => win.status()).toBe('live');
							await expect.poll(() => counted.keys().length > 0).toBe(true);
							const key = counted.keys()[0]!;
							const seq1 = (await store.load(key))?.savedAt ?? 0;

							const log2 = makeLog();
							server2 = serve(c, makeHandlers(log2), { log: log2, authenticate: () => principal });
							activeServer = server2;
							server1.dispose();

							await win.extend();
							await expect.poll(async () => (await store.load(key))?.next).toBe('end');
							const afterExtend = await store.load(key);
							expect(afterExtend?.meta).toBeNull();
							expect(afterExtend?.savedAt ?? 0).toBeGreaterThan(seq1);

							page1Meta = undefined;
							await win.refresh();
							await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
							const afterRefresh = await store.load(key);
							expect(afterRefresh?.savedAt ?? 0).toBeGreaterThan(afterExtend?.savedAt ?? 0);
						} finally {
							win.dispose();
							app.$client.dispose();
							server1.dispose();
							server2?.dispose();
						}
					}
				}
			} finally {
				nowSpy.mockRestore();
			}
		});

		it('R5.7 (P1): guards wider-sibling merges, removal+update advancement, in-flight load disposal, queued snapshot deltas, last-sibling delayed readForOpen, and touchSavedAt fallback', async () => {
			const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });

			// 1) Wider sibling + narrow paginated window + out-of-range insert + update: must NOT persist checkpoint: 2 missing row '3'; reopen recovers [1, 2, 3].
			{
				const db = new Map<string, { id: string; score: number; title: string }>([
					['1', { id: '1', score: 1, title: 'one' }],
					['2', { id: '2', score: 2, title: 'two' }]
				]);
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const log = txLog();
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: ({ limit, after }) => {
								const ordered = [...db.values()].sort((a, b) => a.score - b.score);
								if (limit === 1 && !after) {
									const first = ordered[0]!;
									return {
										at: log.head(principal.tenantId),
										items: [first],
										range: { to: [first.score, first.id] },
										bound: [first.score, first.id],
										next: 'cursor-1'
									};
								}
								return {
									at: log.head(principal.tenantId),
									items: after ? ordered.slice(1) : ordered,
									range: {},
									next: 'end'
								};
							}
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const tabA = connect(c, {
					tabId: 'tab-a',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-a'), locks: bus.locks }
				});
				const tabB = connect(c, {
					tabId: 'tab-b',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
				});
				const wWide = tabA.items({ board: 'b1' }).window({ limit: 10 });
				const wNarrowA = tabA.items({ board: 'b1' }).window({ limit: 1 });
				const wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
				let reopened: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let wReopen: ReturnType<ReturnType<typeof tabA.items>['window']> | undefined;
				try {
					await expect
						.poll(() => wWide.status() === 'live' && wNarrowA.status() === 'live' && wB.status() === 'live')
						.toBe(true);
					await wB.extend();
					await expect.poll(() => new Set(counted.keys()).size).toBe(2);
					let narrowKey = '';
					for (const k of new Set(counted.keys())) {
						if ((await store.load(k))?.queryKey === '[null,1,null]') {
							narrowKey = k;
						}
					}
					expect(narrowKey).not.toBe('');
					await expect.poll(async () => (await store.load(narrowKey))?.ids).toEqual(['1', '2']);

					wB.dispose();
					tabB.$client.dispose();

					// Commit row 3 (outside wNarrowA.range, inside wWide.range -> present in replica.rows!) then update row 1.
					db.set('3', { id: '3', score: 3, title: 'three' });
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert(db.get('3')!);
					});
					await expect.poll(() => wWide.row('3')?.title).toBe('three');

					db.set('1', { id: '1', score: 1, title: 'one-v2' });
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert(db.get('1')!);
					});
					await expect.poll(() => wNarrowA.row('1')?.title).toBe('one-v2');

					wNarrowA.dispose();
					wWide.dispose();
					tabA.$client.dispose();
					await new Promise((resolve) => setTimeout(resolve, 40));

					const stored = await store.load(narrowKey);
					expect(stored?.checkpoint).toBe(0);
					expect(stored?.ids).toEqual(['1', '2']);

					reopened = connect(c, { multiTab: false, transport: makeTransport(), cache: store });
					wReopen = reopened.items({ board: 'b1' }).window({ limit: 1 });
					await expect.poll(() => wReopen!.status()).toBe('live');
					expect(wReopen.ids()).toEqual(['1', '2', '3']);
				} finally {
					wReopen?.dispose();
					reopened?.$client.dispose();
					wNarrowA.dispose();
					wWide.dispose();
					wB.dispose();
					tabA.$client.dispose();
					tabB.$client.dispose();
					server.dispose();
				}
			}

			// 2) Row removal (cp=1) + update (cp=2) after mismatched handoff (matching & non-matching pagination envelopes).
			for (const matchingCoverage of [true, false]) {
				let currentMeta: JsonValue | undefined = null;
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
							check: () => {},
							snapshot: ({ after }) =>
								matchingCoverage || after
									? {
											at: log.head(principal.tenantId),
											items: after
												? [{ id: '2', score: 2, title: 'two' }]
												: [
														{ id: '1', score: 1, title: 'one' },
														{ id: '2', score: 2, title: 'two' }
													],
											range: {},
											next: 'end',
											meta: currentMeta
										}
									: {
											at: log.head(principal.tenantId),
											items: [{ id: '1', score: 1, title: 'one' }],
											range: { to: [1, '1'] },
											bound: [1, '1'],
											next: 'cursor-1',
											meta: currentMeta
										}
						}
					},
					{ log, authenticate: () => principal }
				);
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				const bus = createAsyncMultiTabBus();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const tabB = connect(c, {
					tabId: 'tab-b',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-b'), locks: bus.locks }
				});
				const tabC = connect(c, {
					tabId: 'tab-c',
					transport: makeTransport(),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: { port: bus.createTabPort('tab-c'), locks: bus.locks }
				});
				const wB = tabB.items({ board: 'b1' }).window({ limit: 1 });
				const wC = tabC.items({ board: 'b1' }).window({ limit: 1 });
				try {
					await expect.poll(() => wB.status() === 'live' && wC.status() === 'live').toBe(true);
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;

					currentMeta = undefined;
					await wC.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();

					currentMeta = null;
					await wB.refresh();
					if (!matchingCoverage) {
						await wB.extend();
					}
					await expect
						.poll(async () => {
							const rec = await store.load(key);
							return rec?.meta === null && rec.next === 'end' && rec.ids.length === 2;
						})
						.toBe(true);

					wB.dispose();
					tabB.$client.dispose();
					await expect.poll(() => tabC.$client.role()).toBe('leader');

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.remove('2');
					});
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'one-v2' });
					});
					await expect.poll(() => wC.row('1')?.title).toBe('one-v2');

					wC.dispose();
					tabC.$client.dispose();
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);

					const stored = await store.load(key);
					expect(stored?.checkpoint).toBe(2);
					expect(stored?.ids).toEqual(['1']);
					expect(stored?.rows['2']).toBeUndefined();
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('one-v2');
					expect(stored?.meta).toBeNull();
					expect(stored?.next).toBe('end');
				} finally {
					wB.dispose();
					wC.dispose();
					tabB.$client.dispose();
					tabC.$client.dispose();
					server.dispose();
				}
			}

			// 3) Disposal during asynchronous cache.load() on delta cp=2: storage holds checkpoint: 2 before replay.
			{
				let currentMeta: JsonValue | undefined = null;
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
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const store = memoryCacheAdapter();
				let pauseLoad = false;
				const loadEntered = gate();
				const loadRelease = gate();
				const gatedStore: CacheAdapter = {
					...store,
					async load(key) {
						if (pauseLoad) {
							pauseLoad = false;
							loadEntered.resolve();
							await loadRelease.promise;
						}
						return store.load(key);
					}
				};
				const counted = countingCache(gatedStore);
				const app = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 10
				});
				const h1 = app.items({ board: 'b1' }).window();
				const h2 = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => h1.status() === 'live' && h2.status() === 'live').toBe(true);
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;

					currentMeta = undefined;
					await h2.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
					h2.dispose();

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

					pauseLoad = true;
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v2' });
					});
					await loadEntered.promise;

					// Dispose while cache.load() for delta cp=2 is in flight!
					h1.dispose();
					app.$client.dispose();
					loadRelease.resolve();

					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);
					const stored = await store.load(key);
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
					expect(stored?.meta).toBeUndefined();
				} finally {
					loadRelease.resolve();
					h1.dispose();
					h2.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}

			// 4) Newer captured snapshot queued behind blocked write + 2 deltas arriving before unblock.
			{
				let currentMeta: JsonValue | undefined = null;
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
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const store = memoryCacheAdapter();
				let blockNextSave = false;
				const saveStarted = gate();
				const saveRelease = gate();
				const counted = countingCache(store, {
					async beforeSave() {
						if (blockNextSave) {
							blockNextSave = false;
							saveStarted.resolve();
							await saveRelease.promise;
						}
					}
				});
				const app = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 10
				});
				const h1 = app.items({ board: 'b1' }).window();
				const h2 = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => h1.status() === 'live' && h2.status() === 'live').toBe(true);
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;

					// Block a write from h1, then queue h2's newer captured snapshot behind it.
					blockNextSave = true;
					await h1.refresh();
					await saveStarted.promise;

					currentMeta = undefined;
					await h2.refresh();
					h2.dispose();

					// Commit 2 deltas on h1 while h2's captured snapshot is still queued behind the blocked write.
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v2' });
					});
					await expect.poll(() => h1.row('1')?.title).toBe('v2');

					saveRelease.resolve();
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);
					h1.dispose();
					app.$client.dispose();

					const stored = await store.load(key);
					expect(stored?.checkpoint).toBe(2);
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
					expect(stored?.meta).toBeUndefined();
				} finally {
					saveRelease.resolve();
					h1.dispose();
					h2.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}

			// 5) Delayed readForOpen() when last installed sibling closes BEFORE readForOpen() resolves, followed by a delta.
			for (const multiTab of [false, true]) {
				let currentMeta: JsonValue | undefined = null;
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
							check: () => {},
							snapshot: () => ({
								at: log.head(principal.tenantId),
								items: [{ id: '1', score: 1, title: 'one' }],
								range: {},
								next: 'end',
								meta: currentMeta
							})
						}
					},
					{ log, authenticate: () => principal }
				);
				const store = memoryCacheAdapter();
				let pauseNextRead = false;
				const readPaused = gate();
				const readRelease = gate();
				const delayedCache: CacheAdapter = {
					...store,
					async readForOpen(key, identity) {
						const result = store.readForOpen
							? await store.readForOpen(key, identity)
							: { record: await store.load(key), permit: { scopeToken: 't' } };
						if (pauseNextRead) {
							pauseNextRead = false;
							readPaused.resolve();
							await readRelease.promise;
						}
						return result;
					}
				};
				const counted = countingCache(delayedCache);
				const bus = createMemoryMultiTabBus();
				const app = connect(c, {
					tabId: 'single',
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 10,
					multiTab: multiTab ? { port: bus.createTabPort('single'), locks: bus.locks } : false
				});
				const h1 = app.items({ board: 'b1' }).window();
				let h2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
				let h3: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
				try {
					await expect.poll(() => h1.status()).toBe('live');
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBeNull();

					pauseNextRead = true;
					h2 = app.items({ board: 'b1' }).window();
					let sawStaleNull = false;
					const stop = h2.subscribeIds(() => {
						if (h2!.meta() === null) {
							sawStaleNull = true;
						}
					});
					await readPaused.promise;

					currentMeta = undefined;
					h3 = app.items({ board: 'b1' }).window();
					await expect.poll(() => h3!.status()).toBe('live');
					await h3.refresh();
					await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
					const savedByH3 = (await store.load(key))?.savedAt ?? 0;

					// Close ALL installed siblings BEFORE h2's readForOpen() resolves!
					h1.dispose();
					h3.dispose();
					readRelease.resolve();
					await expect.poll(() => h2!.status()).toBe('live');
					stop();
					expect(sawStaleNull).toBe(false);
					expect(h2.meta()).toBeUndefined();

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(() => h2!.row('1')?.title).toBe('v1');
					h2.dispose();
					app.$client.dispose();
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);

					const stored = await store.load(key);
					expect(stored?.meta).toBeUndefined();
					expect(stored?.savedAt ?? 0).toBeGreaterThanOrEqual(savedByH3);
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
				} finally {
					readRelease.resolve();
					h1.dispose();
					h2?.dispose();
					h3?.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}

			// 6) Single-tab custom adapter omitting touchSavedAt advances durable savedAt on identical-content dedup.
			{
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const log = txLog();
				let snapshotCalls = 0;
				const secondSnapEntered = gate();
				const secondSnapRelease = gate();
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: async () => {
								if (++snapshotCalls === 2) {
									secondSnapEntered.resolve();
									await secondSnapRelease.promise;
								}
								return {
									at: log.head(principal.tenantId),
									items: [{ id: '1', score: 1, title: 'one' }],
									range: {},
									next: 'end'
								};
							}
						}
					},
					{ log, authenticate: () => principal }
				);
				const inner = memoryCacheAdapter();
				const minimalCache: CacheAdapter = {
					load: (key) => inner.load(key),
					saveAtomic: (key, rec, ver, permit) => inner.saveAtomic(key, rec, ver, permit),
					delete: (key) => inner.delete(key),
					clearAll: () => inner.clearAll(),
					readForOpen: inner.readForOpen?.bind(inner),
					fence: inner.fence?.bind(inner),
					revokeScope: inner.revokeScope?.bind(inner)
				};
				const counted = countingCache(minimalCache);
				const app = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 10
				});
				// Open h1 and h2 concurrently so both pass readForOpen on the empty cache; h1 persists S1 first, then h2 deduplicates S2 > S1 via fallback saveAtomic.
				const h1 = app.items({ board: 'b1' }).window();
				const h2 = app.items({ board: 'b1' }).window();
				try {
					await secondSnapEntered.promise;
					await expect.poll(() => counted.writes()).toBe(1);
					const key = counted.keys()[0]!;
					const saved1 = (await inner.load(key))?.savedAt ?? 0;

					secondSnapRelease.resolve();
					await expect.poll(() => h2.status()).toBe('live');
					await expect.poll(async () => (await inner.load(key))?.savedAt ?? 0).toBeGreaterThan(saved1);
				} finally {
					secondSnapRelease.resolve();
					h1.dispose();
					h2.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}
		}, 15_000);

		const metaCodec = defineCodec<JsonValue>({ decode: (input) => input, encode: (value) => value });
		const makeMetaServer = (initialMeta: JsonValue | undefined, paginated = false) => {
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

		it('R5.8a (P1): guards out-of-range append when wider sibling closes before update', async () => {
			for (const debounceMs of [10, 250]) {
				const items = collection('items', {
					params: paramsCodec,
					item: rowCodec,
					key: (r) => r.id,
					sort: (r) => [r.score, r.id]
				});
				const c = contract({ items });
				const log = txLog();
				const backing = [
					{ id: '1', score: 1, title: 'r1' },
					{ id: '2', score: 2, title: 'r2' }
				];
				const server = serve(
					c,
					{
						items: {
							check: () => {},
							snapshot: ({ limit, after }) => {
								const at = log.head(principal.tenantId);
								if (limit === 1) {
									if (after === 'cursor-1') {
										return {
											at,
											items: [backing[1]!],
											range: { from: [1, '1'], fromInclusive: false },
											next: 'end'
										};
									}
									return {
										at,
										items: [backing[0]!],
										range: { to: [1, '1'] },
										bound: [1, '1'],
										next: 'cursor-1'
									};
								}
								return { at, items: [...backing], range: {}, next: 'end' };
							}
						}
					},
					{ log, authenticate: () => principal }
				);
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const app = connect(c, {
					multiTab: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: debounceMs
				});
				const wide = app.items({ board: 'b1' }).window();
				const narrow = app.items({ board: 'b1' }).window({ limit: 1 });
				const narrowExt = app.items({ board: 'b1' }).window({ limit: 1 });
				try {
					await expect
						.poll(
							() =>
								wide.status() === 'live' && narrow.status() === 'live' && narrowExt.status() === 'live'
						)
						.toBe(true);
					await narrowExt.extend();
					const narrowKey = counted.keys().find((k) => k.includes('[null,1,null]'))!;
					await expect.poll(async () => (await store.load(narrowKey))?.ids).toEqual(['1', '2']);
					narrowExt.dispose();

					backing[1] = { id: '2', score: 2, title: 'r2!' };
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.append({ key: '2', field: 'title', textGen: 0, baseOffset: 2, chunk: '!' });
					});
					await expect.poll(() => wide.row('2')?.title).toBe('r2!');
					wide.dispose();

					backing[0] = { id: '1', score: 1, title: 'r1-updated' };
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'r1-updated' });
					});
					await expect.poll(() => narrow.row('1')?.title).toBe('r1-updated');
					await new Promise((resolve) => setTimeout(resolve, debounceMs + 40));
					narrow.dispose();
					app.$client.dispose();

					const beforeReplay = await store.load(narrowKey);
					expect(beforeReplay?.checkpoint).toBe(0);
					expect(readRowTitle(beforeReplay?.rows['2']?.row)).toBe('r2');

					const app2 = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: store,
						cacheSaveDebounceMs: debounceMs
					});
					const reopened = app2.items({ board: 'b1' }).window({ limit: 1 });
					try {
						await expect.poll(() => reopened.status()).toBe('live');
						await expect.poll(() => reopened.row('2')?.title).toBe('r2!');
						expect(reopened.row('1')?.title).toBe('r1-updated');
					} finally {
						reopened.dispose();
						app2.$client.dispose();
					}
				} finally {
					wide.dispose();
					narrow.dispose();
					narrowExt.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}
		}, 15_000);

		it('R5.8b (P1): preserves newer cross-tab snapshot metadata under queued local deltas', async () => {
			const { c, server, setMeta, setTitle } = makeMetaServer('m0');
			const store = memoryCacheAdapter();
			const bus = createMemoryMultiTabBus();
			let pauseA = false;
			const aEntered = gate();
			const aRelease = gate();
			const cacheA: CacheAdapter = {
				...store,
				async saveAtomic(key, record, version, permit) {
					if (pauseA) {
						pauseA = false;
						aEntered.resolve();
						await aRelease.promise;
					}
					return store.saveAtomic(key, record, version, permit);
				}
			};
			const countedA = countingCache(cacheA);
			const appA = connect(c, {
				tabId: 'tab-a',
				multiTab: { channelName: 'r58-cross-tab', port: bus.createTabPort('tab-a'), locks: bus.locks },
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: countedA.cache,
				cacheSaveDebounceMs: 10
			});
			const appB = connect(c, {
				tabId: 'tab-b',
				multiTab: { channelName: 'r58-cross-tab', port: bus.createTabPort('tab-b'), locks: bus.locks },
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: store,
				cacheSaveDebounceMs: 10
			});
			const hA = appA.items({ board: 'b1' }).window();
			const hA2 = appA.items({ board: 'b1' }).window();
			const hB = appB.items({ board: 'b1' }).window();
			try {
				await expect
					.poll(() => hA.status() === 'live' && hA2.status() === 'live' && hB.status() === 'live')
					.toBe(true);
				await expect.poll(() => countedA.keys().length > 0).toBe(true);
				const key = countedA.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.meta).toBe('m0');

				pauseA = true;
				setMeta('m-pred');
				await hA.refresh();
				await aEntered.promise;

				setMeta('mA');
				await hA2.refresh();
				hA2.dispose();

				setMeta(undefined);
				await hB.refresh();
				hB.dispose();

				setTitle('v1');
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				setTitle('v2');
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v2' });
				});
				await expect.poll(() => hA.row('1')?.title).toBe('v2');

				aRelease.resolve();
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);
				const stored = await store.load(key);
				expect(stored?.meta).toBeUndefined();
				expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
			} finally {
				aRelease.resolve();
				hA.dispose();
				hA2.dispose();
				hB.dispose();
				appA.$client.dispose();
				appB.$client.dispose();
				server.dispose();
			}
		}, 15_000);

		it('R5.8c (P1): guards delayed readForOpen hydration against local in-flight and cross-tab newer snapshots', async () => {
			for (const mode of ['local-in-flight', 'cross-tab'] as const) {
				const { c, server, setMeta } = makeMetaServer(null);
				const store = memoryCacheAdapter();
				const bus = createMemoryMultiTabBus();
				let pauseRead = false;
				let pauseSave = false;
				const readEntered = gate();
				const readRelease = gate();
				const saveEntered = gate();
				const saveRelease = gate();
				const gatedCache: CacheAdapter = {
					...store,
					async readForOpen(key, identity) {
						const res = store.readForOpen
							? await store.readForOpen(key, identity)
							: { record: await store.load(key), permit: { scopeToken: 't' } };
						if (pauseRead) {
							pauseRead = false;
							readEntered.resolve();
							await readRelease.promise;
						}
						return res;
					},
					async saveAtomic(key, record, version, permit) {
						if (pauseSave) {
							pauseSave = false;
							saveEntered.resolve();
							await saveRelease.promise;
						}
						return store.saveAtomic(key, record, version, permit);
					}
				};
				const counted = countingCache(gatedCache);
				const appA = connect(c, {
					tabId: 'tab-a',
					multiTab:
						mode === 'cross-tab'
							? { channelName: `r58-hyd-${mode}`, port: bus.createTabPort('tab-a'), locks: bus.locks }
							: false,
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: counted.cache,
					cacheSaveDebounceMs: 10
				});
				const appB =
					mode === 'cross-tab'
						? connect(c, {
								tabId: 'tab-b',
								multiTab: {
									channelName: `r58-hyd-${mode}`,
									port: bus.createTabPort('tab-b'),
									locks: bus.locks
								},
								transport: httpSseTransport(base, {
									fetch: (i, init) => server.fetch(new Request(i, init))
								}),
								cache: store,
								cacheSaveDebounceMs: 10
							})
						: undefined;
				const h1 = appA.items({ board: 'b1' }).window();
				let h2: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
				let h3: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
				try {
					await expect.poll(() => h1.status()).toBe('live');
					await expect.poll(() => counted.keys().length > 0).toBe(true);
					const key = counted.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBeNull();
					h1.dispose();

					pauseRead = true;
					h2 = appA.items({ board: 'b1' }).window();
					await readEntered.promise;

					setMeta(undefined);
					if (mode === 'local-in-flight') {
						h3 = appA.items({ board: 'b1' }).window();
						await expect.poll(() => h3!.status()).toBe('live');
						pauseSave = true;
						await h3.refresh();
						await saveEntered.promise;
					} else {
						h3 = appB!.items({ board: 'b1' }).window();
						await expect.poll(() => h3!.status()).toBe('live');
						await h3.refresh();
						await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
						h3.dispose();
					}

					readRelease.resolve();
					await expect.poll(() => h2!.status()).toBe('live');
					expect(h2.meta()).toBeUndefined();

					saveRelease.resolve();
					if (mode === 'local-in-flight') {
						await expect.poll(async () => (await store.load(key))?.meta).toBeUndefined();
						h3.dispose();
					}

					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
					expect(h2.meta()).toBeUndefined();
					expect((await store.load(key))?.meta).toBeUndefined();
				} finally {
					readRelease.resolve();
					saveRelease.resolve();
					h1.dispose();
					h2?.dispose();
					h3?.dispose();
					appA.$client.dispose();
					appB?.$client.dispose();
					server.dispose();
				}
			}
		}, 15_000);

		it('R5.8d (P1): triggers repair and persists cleanly on >256 removals with mismatched pagination', async () => {
			const items = collection('items', {
				params: paramsCodec,
				item: rowCodec,
				key: (r) => r.id,
				sort: (r) => [r.score, r.id]
			});
			const c = contract({ items });
			const log = txLog();
			const backing = new Map<string, { id: string; score: number; title: string }>(
				Array.from({ length: 258 }, (_, i) => {
					const n = i + 1;
					const id = String(n).padStart(3, '0');
					return [id, { id, score: n, title: `row-${id}` }];
				})
			);
			const server = serve(
				c,
				{
					items: {
						check: () => {},
						snapshot: ({ limit, after }) => {
							const at = log.head(principal.tenantId);
							const all = [...backing.values()].sort((a, b) => a.score - b.score);
							if (limit === 129) {
								if (after === 'cursor-129') {
									return {
										at,
										items: all.slice(129),
										range: { from: [129, '129'], fromInclusive: false },
										next: 'end'
									};
								}
								const page = all.slice(0, 129);
								const hasMore = all.length > 129;
								const last = page[page.length - 1];
								return {
									at,
									items: page,
									range: hasMore && last ? { to: [last.score, last.id] } : {},
									...(hasMore && last ? { bound: [last.score, last.id] as const } : {}),
									next: hasMore ? 'cursor-129' : 'end'
								};
							}
							return { at, items: all, range: {}, next: 'end' };
						}
					}
				},
				{ log, authenticate: () => principal }
			);
			const store = memoryCacheAdapter();
			const counted = countingCache(store);
			const app = connect(c, {
				multiTab: false,
				transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
				cache: counted.cache,
				cacheSaveDebounceMs: 10
			});
			const hPage = app.items({ board: 'b1' }).window({ limit: 129 });
			const hExt = app.items({ board: 'b1' }).window({ limit: 129 });
			try {
				await expect.poll(() => hPage.status() === 'live' && hExt.status() === 'live').toBe(true);
				await hExt.extend();
				const key = counted.keys()[0]!;
				await expect.poll(async () => (await store.load(key))?.ids.length).toBe(258);
				hExt.dispose();

				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					for (let n = 2; n <= 258; n++) {
						const id = String(n).padStart(3, '0');
						backing.delete(id);
						emit.remove(id);
					}
				});
				backing.set('001', { id: '001', score: 1, title: 'updated-001' });
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert({ id: '001', score: 1, title: 'updated-001' });
				});

				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(2);
				const stored = await store.load(key);
				expect(stored?.ids).toEqual(['001']);
				expect(readRowTitle(stored?.rows['001']?.row)).toBe('updated-001');
				expect(stored?.next).toBe('end');
			} finally {
				hPage.dispose();
				hExt.dispose();
				app.$client.dispose();
				server.dispose();
			}
		}, 15_000);

		it('R5.9a (P1 #1): server-capped collection without client limit never resurrects deleted rows on extended-vs-capped merge', async () => {
			for (const kind of ['http', 'ws'] as const) {
				for (const multi of [false, true] as const) {
					for (const immediate of [false, true] as const) {
						const items = collection('items', {
							params: paramsCodec,
							item: rowCodec,
							key: (r) => r.id,
							sort: (r) => [r.score, r.id]
						});
						const c = contract({ items });
						const log = txLog();
						const backing = new Map<string, Row>(
							Array.from({ length: 101 }, (_, i) => {
								const n = i + 1;
								const id = String(n).padStart(3, '0');
								return [id, { id, score: n, title: `row-${id}` }];
							})
						);
						const server = serve(
							c,
							{
								items: {
									check: () => {},
									snapshot: ({ after }) => {
										const at = log.head(principal.tenantId);
										const all = [...backing.values()].sort((a, b) => a.score - b.score);
										if (after === 'cursor-100') {
											return {
												at,
												items: all.slice(100),
												range: { from: [100, '100'], fromInclusive: false },
												next: 'end'
											};
										}
										const page = all.slice(0, 100);
										const hasMore = all.length > 100;
										const last = page[page.length - 1];
										return {
											at,
											items: page,
											range: hasMore && last ? { to: [last.score, last.id] } : {},
											...(hasMore && last ? { bound: [last.score, last.id] as const } : {}),
											next: hasMore ? 'cursor-100' : 'end'
										};
									}
								}
							},
							{ log, authenticate: () => principal }
						);
						const makeTransport = () =>
							kind === 'http'
								? httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
								: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });
						const store = memoryCacheAdapter();
						const counted = countingCache(store);
						const bus = createMemoryMultiTabBus();
						const app = connect(c, {
							tabId: 'tab-a',
							multiTab: multi
								? {
										channelName: `r59a-${kind}-${String(immediate)}`,
										port: bus.createTabPort('tab-a'),
										locks: bus.locks
									}
								: false,
							transport: makeTransport(),
							cache: counted.cache,
							cacheSaveDebounceMs: immediate ? 5000 : 10
						});
						const h1 = app.items({ board: 'b1' }).window();
						let h2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
						try {
							await expect.poll(() => h1.status()).toBe('live');
							await h1.extend();
							expect(h1.ids().length).toBe(101);
							await expect.poll(() => counted.keys().length > 0).toBe(true);
							const key = counted.keys()[0]!;
							await expect.poll(async () => (await store.load(key))?.ids.length).toBe(101);

							h2 = app.items({ board: 'b1' }).window();
							await expect.poll(() => h2!.status()).toBe('live');
							await h2.refresh();
							await expect.poll(async () => (await store.load(key))?.ids.length).toBe(100);
							h2.dispose();

							backing.delete('001');
							await server.commit(
								'items',
								{ tenantId: principal.tenantId, params: { board: 'b1' } },
								(emit) => {
									emit.remove('001');
								}
							);
							await expect.poll(() => h1.row('001')).toBeUndefined();
							expect(h1.ids().length).toBe(100);

							if (!immediate) {
								await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
							}
							h1.dispose();
							app.$client.dispose();

							await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
							const stored = await store.load(key);
							expect(stored?.ids).not.toContain('001');
							expect(stored?.rows['001']).toBeUndefined();

							const bus2 = createMemoryMultiTabBus();
							const app2 = connect(c, {
								tabId: 'tab-reopen',
								multiTab: multi
									? {
											channelName: `r59a-reopen-${kind}-${String(immediate)}`,
											port: bus2.createTabPort('tab-reopen'),
											locks: bus2.locks
										}
									: false,
								transport: makeTransport(),
								cache: store,
								cacheSaveDebounceMs: 10
							});
							const reopened = app2.items({ board: 'b1' }).window();
							try {
								await expect.poll(() => reopened.status()).toBe('live');
								expect(reopened.row('001')).toBeUndefined();
								expect(reopened.row('002')?.title).toBe('row-002');
							} finally {
								reopened.dispose();
								app2.$client.dispose();
							}
						} finally {
							h1.dispose();
							h2?.dispose();
							app.$client.dispose();
							server.dispose();
						}
					}
				}
			}
		}, 25_000);

		it('R5.9b (P1 #2): hydrates normal cache hits with exactly 1 storage read', async () => {
			for (const withReadForOpen of [true, false] as const) {
				for (const multi of [false, true] as const) {
					const { c, server } = makeMetaServer('seed');
					const inner = memoryCacheAdapter();
					let reads = 0;
					let saves = 0;
					const adapter: CacheAdapter = {
						load: async (key) => {
							reads++;
							return inner.load(key);
						},
						saveAtomic: async (key, rec, ver, permit) => {
							const ok = await inner.saveAtomic(key, rec, ver, permit);
							if (ok) {
								saves++;
							}
							return ok;
						},
						delete: (key) => inner.delete(key),
						clearAll: () => inner.clearAll(),
						...(withReadForOpen
							? {
									readForOpen: async (key, id) => {
										reads++;
										return inner.readForOpen!(key, id);
									}
								}
							: {})
					};
					let gateNetwork = false;
					const releaseNetwork = gate();
					const makeApp = (tabId: string) => {
						const bus = createMemoryMultiTabBus();
						return connect(c, {
							tabId,
							multiTab: multi
								? {
										channelName: `r59b-reads-${tabId}-${String(withReadForOpen)}`,
										port: bus.createTabPort(tabId),
										locks: bus.locks
									}
								: false,
							transport: httpSseTransport(base, {
								fetch: async (i, init) => {
									if (gateNetwork) {
										await releaseNetwork.promise;
									}
									return server.fetch(new Request(i, init));
								}
							}),
							cache: adapter,
							cacheSaveDebounceMs: 10
						});
					};
					const seedApp = makeApp('seed');
					const seedWin = seedApp.items({ board: 'b1' }).window();
					try {
						await expect.poll(() => seedWin.status() === 'live' && saves === 1).toBe(true);
						seedWin.dispose();
						seedApp.$client.dispose();

						reads = 0;
						gateNetwork = true;
						const openApp = makeApp('opener');
						const openWin = openApp.items({ board: 'b1' }).window();
						try {
							await expect.poll(() => openWin.dataState()).toBe('cached');
							expect(openWin.meta()).toBe('seed');
							expect(reads).toBe(1);
							releaseNetwork.resolve();
							await expect.poll(() => openWin.status()).toBe('live');
							expect(openWin.meta()).toBe('seed');
						} finally {
							releaseNetwork.resolve();
							openWin.dispose();
							openApp.$client.dispose();
						}
					} finally {
						releaseNetwork.resolve();
						seedWin.dispose();
						seedApp.$client.dispose();
						server.dispose();
					}
				}
			}
		}, 15_000);

		it('R5.9c (P1 #2): coordinates cross-tab delayed hydration freshness across memory bus and BroadcastChannel', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const busMode of modes) {
				for (const closeB of [false, true] as const) {
					const { c, server, setMeta } = makeMetaServer('old');
					const store = memoryCacheAdapter();
					const bus = createMemoryMultiTabBus();
					const channel = `r59c-cross-${busMode}-${String(closeB)}-${crypto.randomUUID()}`;
					let pauseRead = false;
					const readEntered = gate();
					const readRelease = gate();
					const cacheA: CacheAdapter = {
						...store,
						async readForOpen(key, identity) {
							const res = await store.readForOpen!(key, identity);
							if (pauseRead) {
								pauseRead = false;
								readEntered.resolve();
								await readRelease.promise;
							}
							return res;
						}
					};
					const countedA = countingCache(cacheA);
					const makePort = (tabId: string) =>
						busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
					const appA = connect(c, {
						tabId: 'tab-a',
						multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: countedA.cache,
						cacheSaveDebounceMs: 10
					});
					const appB = connect(c, {
						tabId: 'tab-b',
						multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: store,
						cacheSaveDebounceMs: 10
					});
					const hSeed = appA.items({ board: 'b1' }).window();
					let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
					let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
					try {
						await expect.poll(() => hSeed.status()).toBe('live');
						await expect.poll(() => countedA.keys().length > 0).toBe(true);
						const key = countedA.keys()[0]!;
						await expect.poll(async () => (await store.load(key))?.meta).toBe('old');
						hSeed.dispose();

						pauseRead = true;
						hA = appA.items({ board: 'b1' }).window();
						await readEntered.promise;

						setMeta('new');
						hB = appB.items({ board: 'b1' }).window();
						await expect.poll(() => hB!.status()).toBe('live');
						await hB.refresh();
						await expect.poll(async () => (await store.load(key))?.meta).toBe('new');
						if (closeB) {
							hB.dispose();
							appB.$client.dispose();
						}

						readRelease.resolve();
						await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);

						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'b1' } },
							(emit) => {
								emit.upsert({ id: '1', score: 1, title: 'v1' });
							}
						);
						await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
						expect(hA.meta()).toBe('new');
						expect((await store.load(key))?.meta).toBe('new');
					} finally {
						readRelease.resolve();
						hSeed.dispose();
						hA?.dispose();
						hB?.dispose();
						appA.$client.dispose();
						appB.$client.dispose();
						server.dispose();
					}
				}
			}
		}, 20_000);

		it('R5.9d (P1 #3): cross-tab revocation and eviction restarts delayed hydration with a fresh cache permit (including 0ms immediate resume)', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const busMode of modes) {
				const { c, server, setMeta, setAllow } = makeMetaServer('before-revoke');
				const store = memoryCacheAdapter();
				const bus = createMemoryMultiTabBus();
				const channel = `r59d-evict-${busMode}-${crypto.randomUUID()}`;
				let pauseRead = false;
				const readEntered = gate();
				const readRelease = gate();
				const revokedEvicted = gate();
				const saveResults: boolean[] = [];
				const observedMetas: (JsonValue | undefined)[] = [];
				const cacheA: CacheAdapter = {
					...store,
					async readForOpen(key, identity) {
						const res = await store.readForOpen!(key, identity);
						if (pauseRead) {
							pauseRead = false;
							readEntered.resolve();
							await readRelease.promise;
						}
						return res;
					},
					async saveAtomic(key, record, version, permit) {
						const ok = await store.saveAtomic(key, record, version, permit);
						saveResults.push(ok);
						return ok;
					}
				};
				const cacheB: CacheAdapter = {
					...store,
					async revokeScope(identity) {
						await store.revokeScope!(identity);
						revokedEvicted.resolve();
					}
				};
				const countedA = countingCache(cacheA);
				const makePort = (tabId: string) =>
					busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
				const appA = connect(c, {
					tabId: 'tab-a',
					multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: countedA.cache,
					cacheSaveDebounceMs: 10
				});
				const appB = connect(c, {
					tabId: 'tab-b',
					multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
					transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
					cache: cacheB,
					cacheSaveDebounceMs: 10
				});
				const hSeed = appA.items({ board: 'b1' }).window();
				let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
				let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
				let unsubA: (() => void) | undefined;
				try {
					await expect.poll(() => hSeed.status()).toBe('live');
					await expect.poll(() => countedA.keys().length > 0).toBe(true);
					const key = countedA.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBe('before-revoke');
					hSeed.dispose();

					hB = appB.items({ board: 'b1' }).window();
					await expect.poll(() => hB!.status()).toBe('live');

					// Delay Tab A's cache opening after reading the pre-revocation record & permit.
					pauseRead = true;
					hA = appA.items({ board: 'b1' }).window();
					unsubA = hA.subscribeIds(() => {
						observedMetas.push(hA!.meta());
					});
					await readEntered.promise;

					// Revoke scope while Tab B holds the active subscription; resume Tab A immediately (0ms) after storage eviction.
					setAllow(false);
					server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'b1' }));
					await revokedEvicted.promise;
					expect(await store.load(key)).toBeUndefined();

					saveResults.length = 0;
					setMeta('after-revoke');
					setAllow(true);
					readRelease.resolve();

					await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'after-revoke').toBe(true);
					expect(observedMetas).not.toContain('before-revoke');
					await expect.poll(async () => (await store.load(key))?.meta).toBe('after-revoke');
					expect(saveResults.every(Boolean)).toBe(true);

					// Subsequent delta also persists cleanly under the refreshed CachePermit.
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'after-delta' });
					});
					await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
					const stored = await store.load(key);
					expect(stored?.meta).toBe('after-revoke');
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('after-delta');
					expect(saveResults.length).toBeGreaterThanOrEqual(2);
					expect(saveResults.every(Boolean)).toBe(true);
				} finally {
					readRelease.resolve();
					unsubA?.();
					hSeed.dispose();
					hB?.dispose();
					hA?.dispose();
					appA.$client.dispose();
					appB.$client.dispose();
					server.dispose();
				}
			}
		}, 20_000);

		it('R5.10a (P1): revoking tab disposing inside revoked callback (logout) never exposes revoked cached metadata or stalls permits', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const kind of ['http', 'ws'] as const) {
				for (const busMode of modes) {
					for (const reauthorize of [false, true] as const) {
						const { c, server, setMeta, setAllow } = makeMetaServer('before-logout');
						const store = memoryCacheAdapter();
						const bus = createMemoryMultiTabBus();
						const channel = `r510a-${kind}-${busMode}-${String(reauthorize)}-${crypto.randomUUID()}`;
						let pauseRead = false;
						const readEntered = gate();
						const readRelease = gate();
						const revokedEvicted = gate();
						const saveResults: boolean[] = [];
						const observedMetas: (JsonValue | undefined)[] = [];
						const cacheA: CacheAdapter = {
							...store,
							async readForOpen(key, identity) {
								const res = await store.readForOpen!(key, identity);
								if (pauseRead) {
									pauseRead = false;
									readEntered.resolve();
									await readRelease.promise;
								}
								return res;
							},
							async saveAtomic(key, record, version, permit) {
								const ok = await store.saveAtomic(key, record, version, permit);
								saveResults.push(ok);
								return ok;
							}
						};
						const cacheB: CacheAdapter = {
							...store,
							async revokeScope(identity) {
								await store.revokeScope!(identity);
								revokedEvicted.resolve();
							}
						};
						const countedA = countingCache(cacheA);
						const makePort = (tabId: string) =>
							busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
						const makeTransport = () =>
							kind === 'http'
								? httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
								: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });
						const appA = connect(c, {
							tabId: 'tab-a',
							multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
							transport: makeTransport(),
							cache: countedA.cache,
							cacheSaveDebounceMs: 10
						});
						const appB = connect(c, {
							tabId: 'tab-b',
							multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
							transport: makeTransport(),
							cache: cacheB,
							cacheSaveDebounceMs: 10
						});
						const hSeed = appA.items({ board: 'b1' }).window();
						let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
						let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
						let unsubA: (() => void) | undefined;
						let unsubB: (() => void) | undefined;
						try {
							await expect.poll(() => hSeed.status()).toBe('live');
							await expect.poll(() => countedA.keys().length > 0).toBe(true);
							const key = countedA.keys()[0]!;
							await expect.poll(async () => (await store.load(key))?.meta).toBe('before-logout');
							hSeed.dispose();

							hB = appB.items({ board: 'b1' }).window();
							await expect.poll(() => hB!.status()).toBe('live');

							pauseRead = true;
							hA = appA.items({ board: 'b1' }).window();
							unsubA = hA.subscribeIds(() => {
								observedMetas.push(hA!.meta());
							});
							await readEntered.promise;

							// Dispose Tab B directly inside its revoked callback (logout pattern).
							unsubB = hB.subscribeIds(() => {
								if (hB!.status() === 'revoked') {
									hB!.dispose();
									appB.$client.dispose();
								}
							});
							setAllow(false);
							server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'b1' }));
							await revokedEvicted.promise;
							expect(await store.load(key)).toBeUndefined();

							saveResults.length = 0;
							if (reauthorize) {
								setMeta('after-login');
								setAllow(true);
							}
							readRelease.resolve();

							if (!reauthorize) {
								await expect.poll(() => hA!.status()).toBe('revoked');
								expect(hA.meta()).toBeUndefined();
								expect(observedMetas).not.toContain('before-logout');
							} else {
								await expect
									.poll(() => hA!.status() === 'live' && hA!.meta() === 'after-login')
									.toBe(true);
								expect(observedMetas).not.toContain('before-logout');
								await expect.poll(async () => (await store.load(key))?.meta).toBe('after-login');
								await server.commit(
									'items',
									{ tenantId: principal.tenantId, params: { board: 'b1' } },
									(emit) => {
										emit.upsert({ id: '1', score: 1, title: 'v1' });
									}
								);
								await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
								const stored = await store.load(key);
								expect(stored?.meta).toBe('after-login');
								expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
								expect(saveResults.length).toBeGreaterThanOrEqual(2);
								expect(saveResults.every(Boolean)).toBe(true);
							}
						} finally {
							readRelease.resolve();
							unsubA?.();
							unsubB?.();
							hSeed.dispose();
							hB?.dispose();
							hA?.dispose();
							appA.$client.dispose();
							appB.$client.dispose();
							server.dispose();
						}
					}
				}
			}
		}, 25_000);

		it('R5.10b (P1): Tab B disposing during unfinished saveAtomic before Tab A opens never leaves Tab A on stale metadata', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const withReadForOpen of [true, false] as const) {
				for (const busMode of modes) {
					const { c, server, setMeta } = makeMetaServer('old');
					const store = memoryCacheAdapter();
					const bus = createMemoryMultiTabBus();
					const channel = `r510b-${String(withReadForOpen)}-${busMode}-${crypto.randomUUID()}`;
					let pauseSaveB = false;
					let pauseReadA = false;
					const saveEntered = gate();
					const saveRelease = gate();
					const readEntered = gate();
					const readRelease = gate();
					const cacheA: CacheAdapter = {
						load: async (key) => {
							const rec = await store.load(key);
							if (!withReadForOpen && pauseReadA) {
								pauseReadA = false;
								readEntered.resolve();
								await readRelease.promise;
							}
							return rec;
						},
						saveAtomic: (key, rec, ver, permit) => store.saveAtomic(key, rec, ver, permit),
						delete: (key) => store.delete(key),
						clearAll: () => store.clearAll(),
						...(withReadForOpen
							? {
									readForOpen: async (key, id) => {
										const res = await store.readForOpen!(key, id);
										if (pauseReadA) {
											pauseReadA = false;
											readEntered.resolve();
											await readRelease.promise;
										}
										return res;
									}
								}
							: {})
					};
					const cacheB: CacheAdapter = {
						...store,
						async saveAtomic(key, record, version, permit) {
							if (pauseSaveB) {
								pauseSaveB = false;
								saveEntered.resolve();
								await saveRelease.promise;
							}
							return store.saveAtomic(key, record, version, permit);
						}
					};
					const countedA = countingCache(cacheA);
					const makePort = (tabId: string) =>
						busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
					const appA = connect(c, {
						tabId: 'tab-a',
						multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: countedA.cache,
						cacheSaveDebounceMs: 10
					});
					const appB = connect(c, {
						tabId: 'tab-b',
						multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: cacheB,
						cacheSaveDebounceMs: 10
					});
					const hSeed = appA.items({ board: 'b1' }).window();
					const hB = appB.items({ board: 'b1' }).window();
					let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
					try {
						await expect.poll(() => hSeed.status() === 'live' && hB.status() === 'live').toBe(true);
						await expect.poll(() => countedA.keys().length > 0).toBe(true);
						const key = countedA.keys()[0]!;
						await expect.poll(async () => (await store.load(key))?.meta).toBe('old');
						hSeed.dispose();

						// 1) B refreshes old -> new; pause its storage commit.
						pauseSaveB = true;
						setMeta('new');
						await hB.refresh();
						await saveEntered.promise;

						// 2) Dispose B while saveAtomic is unfinished, allowing teardown notification to deliver.
						hB.dispose();
						appB.$client.dispose();

						// 3) A begins opening AFTER B disposed and reads 'old'.
						pauseReadA = true;
						hA = appA.items({ board: 'b1' }).window();
						await readEntered.promise;

						// 4) Complete B's save and confirm storage holds 'new'.
						saveRelease.resolve();
						await expect.poll(async () => (await store.load(key))?.meta).toBe('new');

						// 5) Release A's delayed read and deliver another delta.
						readRelease.resolve();
						await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'b1' } },
							(emit) => {
								emit.upsert({ id: '1', score: 1, title: 'v1' });
							}
						);
						await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
						expect(hA.meta()).toBe('new');
						expect((await store.load(key))?.meta).toBe('new');
					} finally {
						saveRelease.resolve();
						readRelease.resolve();
						hSeed.dispose();
						hB.dispose();
						hA?.dispose();
						appA.$client.dispose();
						appB.$client.dispose();
						server.dispose();
					}
				}
			}
		}, 25_000);

		it('R5.10c (P1): BFCache pagehide/pageshow during delayed hydration re-reads fresh metadata even when Tab B closes', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const withReadForOpen of [true, false] as const) {
				for (const busMode of modes) {
					for (const closeB of [false, true] as const) {
						const { c, server, setMeta } = makeMetaServer('old');
						const store = memoryCacheAdapter();
						const bus = createMemoryMultiTabBus();
						const channel = `r510c-${String(withReadForOpen)}-${busMode}-${String(closeB)}-${crypto.randomUUID()}`;
						let pauseRead = false;
						const readEntered = gate();
						const readRelease = gate();
						const cacheA: CacheAdapter = {
							load: async (key) => {
								const rec = await store.load(key);
								if (!withReadForOpen && pauseRead) {
									pauseRead = false;
									readEntered.resolve();
									await readRelease.promise;
								}
								return rec;
							},
							saveAtomic: (key, rec, ver, permit) => store.saveAtomic(key, rec, ver, permit),
							delete: (key) => store.delete(key),
							clearAll: () => store.clearAll(),
							...(withReadForOpen
								? {
										readForOpen: async (key, id) => {
											const res = await store.readForOpen!(key, id);
											if (pauseRead) {
												pauseRead = false;
												readEntered.resolve();
												await readRelease.promise;
											}
											return res;
										}
									}
								: {})
						};
						const countedA = countingCache(cacheA);
						const makePort = (tabId: string) =>
							busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
						const targetA = new EventTarget();
						let appA!: ReturnType<typeof connect<typeof c.feeds>>;
						{
							using _add = stubGlobal('addEventListener', targetA.addEventListener.bind(targetA));
							using _rem = stubGlobal('removeEventListener', targetA.removeEventListener.bind(targetA));
							appA = connect(c, {
								tabId: 'tab-a',
								multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
								transport: httpSseTransport(base, {
									fetch: (i, init) => server.fetch(new Request(i, init))
								}),
								cache: countedA.cache,
								cacheSaveDebounceMs: 10
							});
						}
						const appB = connect(c, {
							tabId: 'tab-b',
							multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
							transport: httpSseTransport(base, {
								fetch: (i, init) => server.fetch(new Request(i, init))
							}),
							cache: store,
							cacheSaveDebounceMs: 10
						});
						const hSeed = appA.items({ board: 'b1' }).window();
						const hB = appB.items({ board: 'b1' }).window();
						let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
						try {
							await expect.poll(() => hSeed.status() === 'live' && hB.status() === 'live').toBe(true);
							await expect.poll(() => countedA.keys().length > 0).toBe(true);
							const key = countedA.keys()[0]!;
							await expect.poll(async () => (await store.load(key))?.meta).toBe('old');
							hSeed.dispose();

							// 1) Tab A begins opening and pauses after reading 'old'.
							pauseRead = true;
							hA = appA.items({ board: 'b1' }).window();
							await readEntered.promise;

							// 2) Suspend Tab A via persisted pagehide (BFCache).
							targetA.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
							await expect.poll(() => appA.$client.isConnected()).toBe(false);

							// 3) While Tab A is suspended, Tab B refreshes old -> new (and optionally closes).
							setMeta('new');
							await hB.refresh();
							await expect.poll(async () => (await store.load(key))?.meta).toBe('new');
							if (closeB) {
								hB.dispose();
								appB.$client.dispose();
							}

							// 4) Resume Tab A via persisted pageshow and release its pre-suspend read.
							targetA.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
							readRelease.resolve();

							await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
							await server.commit(
								'items',
								{ tenantId: principal.tenantId, params: { board: 'b1' } },
								(emit) => {
									emit.upsert({ id: '1', score: 1, title: 'v1' });
								}
							);
							await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
							expect(hA.meta()).toBe('new');
							expect((await store.load(key))?.meta).toBe('new');
						} finally {
							readRelease.resolve();
							hSeed.dispose();
							hB.dispose();
							hA?.dispose();
							appA.$client.dispose();
							appB.$client.dispose();
							server.dispose();
						}
					}
				}
			}
		}, 30_000);

		it('R5.11a (P1): busy tab blocked on Atomics.wait across two real worker_threads never exposes revoked cached rows', async () => {
			if (typeof BroadcastChannel !== 'function') {
				return;
			}
			const coreUrl = url.pathToFileURL(path.resolve('src/client/core.ts')).href;
			const contractUrl = url.pathToFileURL(path.resolve('src/contract/index.ts')).href;

			for (const reauthorize of [false, true] as const) {
				const { server, setMeta, setAllow } = makeMetaServer('old');
				const store = memoryCacheAdapter();
				const bus = createMemoryMultiTabBus();
				const channel = `r511a-${String(reauthorize)}-${crypto.randomUUID()}`;
				const sab = new Int32Array(new SharedArrayBuffer(16));
				const evictedGate = gate();
				const trackedKeys = new Set<string>();

				// Real local HTTP server forwarding to server.fetch() so two OS worker threads use real httpSseTransport.
				const httpServer = http.createServer(async (req, res) => {
					try {
						const chunks: Buffer[] = [];
						for await (const chunk of req) {
							chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
						}
						const target = new URL(req.url ?? '/', 'http://127.0.0.1');
						const init: RequestInit = {
							method: req.method,
							headers: req.headers as Record<string, string>,
							body:
								req.method !== 'GET' && req.method !== 'HEAD' && chunks.length
									? Buffer.concat(chunks)
									: undefined
						};
						const response = await server.fetch(new Request(target, init));
						res.statusCode = response.status;
						response.headers.forEach((value, key) => res.setHeader(key, value));
						if (!response.body) {
							res.end();
							return;
						}
						const reader = response.body.getReader();
						req.on('close', () => {
							reader.cancel().catch(() => {});
						});
						while (true) {
							const { done, value } = await reader.read();
							if (done) {
								break;
							}
							if (!res.writableEnded) {
								res.write(value);
							}
						}
						if (!res.writableEnded) {
							res.end();
						}
					} catch {
						if (!res.writableEnded) {
							res.statusCode = 500;
							res.end();
						}
					}
				});

				await new Promise<void>((resolve) => httpServer.listen(0, '127.0.0.1', resolve));
				const addr = httpServer.address();
				const port = typeof addr === 'object' && addr ? addr.port : 0;
				const httpBase = `http://127.0.0.1:${String(port)}/sync`;

				const attachRpc = (worker: Worker) => {
					const lockReleases = new Map<number, () => void>();
					worker.on('message', (raw: unknown) => {
						if (!isJsonObject(raw) || raw.kind !== 'rpc' || typeof raw.op !== 'string') {
							return;
						}
						const id = Number(raw.id);
						const op = raw.op;
						const args = Array.isArray(raw.args) ? raw.args : [];
						if (op === 'lockAcquire') {
							const name = String(args[0]);
							const opts = isJsonObject(args[1]) ? args[1] : {};
							void bus.locks
								.request(
									name,
									{
										ifAvailable: opts.ifAvailable === true,
										steal: opts.steal === true
									},
									async (acquired) => {
										if (!acquired) {
											worker.postMessage({ kind: 'rpc_res', id, value: false });
											return;
										}
										await new Promise<void>((release) => {
											lockReleases.set(id, release);
											worker.postMessage({ kind: 'rpc_res', id, value: true });
										});
									}
								)
								.catch(() => {});
							return;
						}
						if (op === 'lockRelease') {
							const lockId = Number(args[0]);
							lockReleases.get(lockId)?.();
							lockReleases.delete(lockId);
							return;
						}
						const run = async (): Promise<unknown> => {
							switch (op) {
								case 'load':
									return store.load(String(args[0]));
								case 'readForOpen': {
									const key = String(args[0]);
									trackedKeys.add(key);
									return store.readForOpen!(
										key,
										args[1] as Parameters<NonNullable<CacheAdapter['readForOpen']>>[1]
									);
								}
								case 'saveAtomic': {
									const key = String(args[0]);
									trackedKeys.add(key);
									return store.saveAtomic(
										key,
										args[1] as CachedWindowRecord,
										String(args[2]),
										args[3] as Parameters<CacheAdapter['saveAtomic']>[3]
									);
								}
								case 'touchSavedAt':
									return store.touchSavedAt!(
										String(args[0]),
										args[1] as Parameters<NonNullable<CacheAdapter['touchSavedAt']>>[1],
										args[2] as Parameters<NonNullable<CacheAdapter['touchSavedAt']>>[2]
									);
								case 'delete':
									return store.delete(String(args[0]));
								case 'clearAll':
									return store.clearAll();
								case 'revokeScope': {
									await store.revokeScope!(
										args[0] as Parameters<NonNullable<CacheAdapter['revokeScope']>>[0]
									);
									evictedGate.resolve();
									return undefined;
								}
								default:
									return undefined;
							}
						};
						run().then(
							(value) => worker.postMessage({ kind: 'rpc_res', id, value }),
							(cause) => worker.postMessage({ kind: 'rpc_res', id, error: String(cause) })
						);
					});
				};

				const workerCode = `
					const { parentPort, workerData } = require('node:worker_threads');
					(async () => {
						const [{ connect, createBroadcastChannelPort, httpSseTransport }, { collection, contract, defineCodec }] =
							await Promise.all([import(workerData.coreUrl), import(workerData.contractUrl)]);
						const sab = new Int32Array(workerData.sab);
						let nextRpc = 1;
						const pending = new Map();
						parentPort.on('message', (msg) => {
							if (msg && msg.kind === 'rpc_res') {
								const entry = pending.get(msg.id);
								if (entry) {
									pending.delete(msg.id);
									if (msg.error !== undefined) entry.reject(new Error(msg.error));
									else entry.resolve(msg.value);
								}
							}
						});
						const rpc = (op, ...args) => new Promise((resolve, reject) => {
							const id = nextRpc++;
							pending.set(id, { resolve, reject });
							parentPort.postMessage({ kind: 'rpc', id, op, args });
						});
						const locks = {
							async request(name, options, callback) {
								const id = nextRpc++;
								const acquired = await new Promise((resolve, reject) => {
									pending.set(id, { resolve, reject });
									parentPort.postMessage({
										kind: 'rpc',
										id,
										op: 'lockAcquire',
										args: [name, { ifAvailable: Boolean(options?.ifAvailable), steal: Boolean(options?.steal) }]
									});
								});
								try {
									await callback(acquired);
								} finally {
									if (acquired) {
										parentPort.postMessage({ kind: 'rpc', id: 0, op: 'lockRelease', args: [id] });
									}
								}
							}
						};
						const jsonCodec = (fn) => defineCodec({ decode: fn, encode: (v) => v });
						const itemCodec = jsonCodec((v) => v);
						const metaCodec = jsonCodec((v) => v);
						const c = contract({
							items: collection('items', {
								params: jsonCodec((v) => v),
								item: itemCodec,
								key: (r) => r.id,
								sort: (r) => [r.score, r.id],
								meta: metaCodec
							})
						});
						let blockedOnce = false;
						const cache = {
							load: (key) => rpc('load', key),
							readForOpen: async (key, identity) => {
								const res = await rpc('readForOpen', key, identity);
								if (workerData.role === 'A' && !blockedOnce && res && res.record) {
									blockedOnce = true;
									Atomics.store(sab, 0, 1);
									Atomics.notify(sab, 0);
									// Keep Worker A's thread synchronously busy while Worker B revokes, evicts, posts BroadcastChannel, and releases evictLock.
									Atomics.wait(sab, 1, 0, 8000);
								}
								return res;
							},
							saveAtomic: (key, rec, ver, permit) => rpc('saveAtomic', key, rec, ver, permit),
							touchSavedAt: (key, target, permit) => rpc('touchSavedAt', key, target, permit),
							delete: (key) => rpc('delete', key),
							clearAll: () => rpc('clearAll'),
							revokeScope: (identity) => rpc('revokeScope', identity)
						};
						const app = connect(c, {
							tabId: workerData.tabId,
							multiTab: {
								channelName: workerData.channel,
								port: createBroadcastChannelPort(workerData.channel),
								locks
							},
							transport: httpSseTransport(workerData.httpBase),
							cache,
							cacheSaveDebounceMs: 10
						});
						const h = app.items({ board: 'b1' }).window();
						const observedMetas = [];
						const unsub = h.subscribeIds(() => {
							observedMetas.push(h.meta());
							if (workerData.role === 'B' && h.status() === 'revoked') {
								h.dispose();
								app.$client.dispose();
							}
						});
						if (workerData.role === 'B') {
							const deadline = Date.now() + 8000;
							while (Date.now() < deadline && !(h.status() === 'live' && h.meta() === 'old')) {
								await new Promise((r) => setTimeout(r, 15));
							}
							parentPort.postMessage({ kind: 'seeded' });
							await new Promise((resolve) => {
								parentPort.on('message', (m) => { if (m && m.kind === 'stop') resolve(); });
							});
						} else {
							const deadline = Date.now() + 8000;
							const done = () => workerData.reauthorize
								? h.status() === 'live' && h.meta() === 'new'
								: h.status() === 'revoked';
							while (Date.now() < deadline && !done()) {
								await new Promise((r) => setTimeout(r, 15));
							}
							parentPort.postMessage({
								kind: 'result',
								status: h.status(),
								meta: h.meta(),
								observedMetas
							});
						}
						unsub();
						h.dispose();
						app.$client.dispose();
					})().catch((cause) => parentPort.postMessage({ kind: 'fatal', error: String(cause) }));
				`;

				const workerB = new Worker(workerCode, {
					eval: true,
					workerData: {
						role: 'B',
						tabId: 'worker-b',
						channel,
						httpBase,
						coreUrl,
						contractUrl,
						sab: sab.buffer,
						reauthorize
					}
				});
				attachRpc(workerB);
				let workerA: Worker | undefined;
				try {
					const seeded = new Promise<void>((resolve, reject) => {
						workerB.on('message', (m: unknown) => {
							if (isJsonObject(m) && m.kind === 'seeded') {
								resolve();
							} else if (isJsonObject(m) && m.kind === 'fatal') {
								reject(new Error(typeof m.error === 'string' ? m.error : 'workerB fatal'));
							}
						});
						workerB.on('error', reject);
					});
					await seeded;
					await expect
						.poll(async () => {
							const k = [...trackedKeys][0];
							return k ? (await store.load(k))?.meta : undefined;
						})
						.toBe('old');
					const key = [...trackedKeys][0]!;

					workerA = new Worker(workerCode, {
						eval: true,
						workerData: {
							role: 'A',
							tabId: 'worker-a',
							channel,
							httpBase,
							coreUrl,
							contractUrl,
							sab: sab.buffer,
							reauthorize
						}
					});
					attachRpc(workerA);
					let resolveResult!: (value: {
						readonly status: string;
						readonly meta: unknown;
						readonly observedMetas: readonly unknown[];
					}) => void;
					let rejectResult!: (reason: Error) => void;
					const resultPromise = new Promise<{
						readonly status: string;
						readonly meta: unknown;
						readonly observedMetas: readonly unknown[];
					}>((resolve, reject) => {
						resolveResult = resolve;
						rejectResult = reject;
					});
					workerA.on('message', (m: unknown) => {
						if (isJsonObject(m) && m.kind === 'result' && typeof m.status === 'string') {
							resolveResult({
								status: m.status,
								meta: m.meta,
								observedMetas: Array.isArray(m.observedMetas) ? m.observedMetas : []
							});
						} else if (isJsonObject(m) && m.kind === 'fatal') {
							rejectResult(new Error(typeof m.error === 'string' ? m.error : 'worker fatal'));
						}
					});

					// Wait until Worker A has read 'old' and blocked its thread on Atomics.wait.
					await expect.poll(() => Atomics.load(sab, 0)).toBe(1);

					// Revoke scope while Worker A's thread is blocked; wait until Worker B evicts storage and releases evictLock.
					const scopeKey = makeScopeKey('items', { board: 'b1' });
					setAllow(false);
					server.revokeScope(principal.principalId, scopeKey);
					await evictedGate.promise;
					await bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});
					expect(await store.load(key)).toBeUndefined();

					if (reauthorize) {
						setMeta('new');
						setAllow(true);
					}
					// Wake Worker A after eviction and lock release so it resumes on microtasks before queued BroadcastChannel delivery.
					Atomics.store(sab, 1, 1);
					Atomics.notify(sab, 1);

					const result = await resultPromise;
					expect(result.observedMetas).not.toContain('old');
					if (!reauthorize) {
						expect(result.status).toBe('revoked');
						expect(result.meta).toBeUndefined();
					} else {
						expect(result.status).toBe('live');
						expect(result.meta).toBe('new');
					}
				} finally {
					Atomics.store(sab, 1, 1);
					Atomics.notify(sab, 1);
					workerB.postMessage({ kind: 'stop' });
					await Promise.allSettled([workerA?.terminate(), workerB.terminate()]);
					httpServer.closeAllConnections();
					await new Promise<void>((resolve) => httpServer.close(() => resolve()));
					server.dispose();
				}
			}
		}, 30_000);

		it('R5.11b (P1): BFCache restoration revalidates already-mounted hydrated and server-loaded windows and renews cache permits', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const initialSource of ['hydrated', 'server'] as const) {
				for (const kind of ['http', 'ws'] as const) {
					for (const busMode of modes) {
						const { c, server, setMeta, setAllow } = makeMetaServer('old');
						const store = memoryCacheAdapter();
						const bus = createMemoryMultiTabBus();
						const channel = `r511b-${initialSource}-${kind}-${busMode}-${crypto.randomUUID()}`;
						const targetA = new EventTarget();
						const saveResults: boolean[] = [];
						const cacheA: CacheAdapter = {
							...store,
							async saveAtomic(key, record, version, permit) {
								const ok = await store.saveAtomic(key, record, version, permit);
								saveResults.push(ok);
								return ok;
							}
						};
						const countedA = countingCache(cacheA);
						const makePort = (tabId: string) =>
							busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
						const makeTransport = () =>
							kind === 'http'
								? httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
								: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });

						const countedB = countingCache(store);
						const appB = connect(c, {
							tabId: 'tab-b',
							multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
							transport: makeTransport(),
							cache: countedB.cache,
							cacheSaveDebounceMs: 10
						});
						let appA!: ReturnType<typeof connect<typeof c.feeds>>;
						{
							using _add = stubGlobal('addEventListener', targetA.addEventListener.bind(targetA));
							using _rem = stubGlobal('removeEventListener', targetA.removeEventListener.bind(targetA));
							appA = connect(c, {
								tabId: 'tab-a',
								multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
								transport: makeTransport(),
								cache: countedA.cache,
								cacheSaveDebounceMs: 10
							});
						}
						let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
						let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
						try {
							if (initialSource === 'hydrated') {
								// Seed cache first so Tab A hydrates from cache on initial open.
								const seeder = connect(c, {
									tabId: 'seeder',
									multiTab: false,
									transport: makeTransport(),
									cache: countedB.cache,
									cacheSaveDebounceMs: 10
								});
								const hs = seeder.items({ board: 'b1' }).window();
								await expect.poll(() => hs.status()).toBe('live');
								await expect.poll(() => countedB.keys().length > 0).toBe(true);
								hs.dispose();
								seeder.$client.dispose();
							}

							hA = appA.items({ board: 'b1' }).window();
							hB = appB.items({ board: 'b1' }).window();
							await expect.poll(() => hA!.status() === 'live' && hB!.status() === 'live').toBe(true);
							await expect.poll(() => countedA.keys().length + countedB.keys().length > 0).toBe(true);
							const key = (countedA.keys()[0] ?? countedB.keys()[0])!;
							await expect.poll(async () => (await store.load(key))?.meta).toBe('old');

							// 1) Suspend already-mounted Tab A via persisted pagehide (BFCache).
							targetA.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
							await expect.poll(() => appA.$client.isConnected()).toBe(false);

							// 2) While Tab A is suspended, Tab B revokes scope and evicts storage (invalidating Tab A's permit).
							setAllow(false);
							server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'b1' }));
							await expect.poll(async () => await store.load(key)).toBeUndefined();

							// 3) Reauthorize with new metadata and close Tab B.
							setMeta('new');
							setAllow(true);
							hB.dispose();
							appB.$client.dispose();
							saveResults.length = 0;

							// 4) Restore Tab A via persisted pageshow -> revalidates window and renews permit.
							targetA.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
							await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
							await expect.poll(async () => (await store.load(key))?.meta).toBe('new');

							// 5) Explicit refresh and authoritative delta both persist with renewed permit.
							await hA.refresh();
							await server.commit(
								'items',
								{ tenantId: principal.tenantId, params: { board: 'b1' } },
								(emit) => {
									emit.upsert({ id: '1', score: 1, title: 'v1' });
								}
							);
							await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
							const stored = await store.load(key);
							expect(stored?.meta).toBe('new');
							expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
							expect(saveResults.length).toBeGreaterThanOrEqual(2);
							expect(saveResults.every(Boolean)).toBe(true);
						} finally {
							hA?.dispose();
							hB?.dispose();
							appA.$client.dispose();
							appB.$client.dispose();
							server.dispose();
						}
					}
				}
			}
		}, 35_000);

		it('R5.11c (P1): exclusive-only 3.3.0 LockAdapter opens concurrent cached windows cleanly with 1 read each and zero livelock', async () => {
			// Unmodified 3.3.0-style exclusive-only LockAdapter (ignores any optional mode property).
			const createLegacyExclusiveLocks = (): LockAdapter => {
				const held = new Map<string, () => void>();
				const queues = new Map<string, (() => void)[]>();
				return {
					request(name, options, callback) {
						return new Promise<void>((resolve, reject) => {
							const run = () => {
								held.set(name, run);
								const release = () => {
									if (held.get(name) !== run) {
										return;
									}
									held.delete(name);
									const queue = queues.get(name);
									const next = queue?.shift();
									if (!queue?.length) {
										queues.delete(name);
									}
									next?.();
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
							};
							if (options.steal || !held.has(name)) {
								run();
							} else if (options.ifAvailable) {
								Promise.resolve()
									.then(() => callback(false))
									.then(resolve, reject);
							} else {
								const queue = queues.get(name) ?? [];
								queue.push(run);
								queues.set(name, queue);
							}
						});
					}
				};
			};

			const { c, server } = makeMetaServer('cached-v1');
			const store = memoryCacheAdapter();
			const legacyLocks = createLegacyExclusiveLocks();
			const bus = createMemoryMultiTabBus();
			const makeTransport = () =>
				httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

			// Seed cache first.
			const seederCount = countingCache(store);
			const seeder = connect(c, {
				tabId: 'seeder',
				multiTab: false,
				transport: makeTransport(),
				cache: seederCount.cache,
				cacheSaveDebounceMs: 10
			});
			const hs = seeder.items({ board: 'b1' }).window();
			await expect.poll(() => hs.status()).toBe('live');
			await expect.poll(() => seederCount.keys().length > 0).toBe(true);
			const key = seederCount.keys()[0]!;
			await expect.poll(async () => (await store.load(key))?.meta).toBe('cached-v1');
			hs.dispose();
			seeder.$client.dispose();

			let openReadsA = 0;
			let openReadsB = 0;
			const countOpenReads = (inc: () => void): CacheAdapter => ({
				...store,
				readForOpen: async (k, id) => {
					inc();
					return store.readForOpen!(k, id);
				}
			});
			const appA = connect(c, {
				tabId: 'tab-a',
				multiTab: { port: bus.createTabPort('tab-a'), locks: legacyLocks },
				transport: makeTransport(),
				cache: countOpenReads(() => {
					openReadsA++;
				}),
				cacheSaveDebounceMs: 10
			});
			const appB = connect(c, {
				tabId: 'tab-b',
				multiTab: { port: bus.createTabPort('tab-b'), locks: legacyLocks },
				transport: makeTransport(),
				cache: countOpenReads(() => {
					openReadsB++;
				}),
				cacheSaveDebounceMs: 10
			});

			// Open two identical windows concurrently on one client AND a third concurrently on a second tab.
			const hA1 = appA.items({ board: 'b1' }).window();
			const hA2 = appA.items({ board: 'b1' }).window();
			const hB1 = appB.items({ board: 'b1' }).window();
			try {
				await expect
					.poll(() => hA1.meta() === 'cached-v1' && hA2.meta() === 'cached-v1' && hB1.meta() === 'cached-v1')
					.toBe(true);
				expect(openReadsA).toBe(2);
				expect(openReadsB).toBe(1);
				await expect
					.poll(() => hA1.status() === 'live' && hA2.status() === 'live' && hB1.status() === 'live')
					.toBe(true);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'v1' });
				});
				await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
			} finally {
				hA1.dispose();
				hA2.dispose();
				hB1.dispose();
				appA.$client.dispose();
				appB.$client.dispose();
				server.dispose();
			}
		}, 15_000);

		it('R5.12a (P1): late-opening tab after cache_evict announcement waits for active eviction lock before reading record or permit', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const lateClient of [false, true] as const) {
				for (const reauthorize of [false, true] as const) {
					for (const kind of ['http', 'ws'] as const) {
						for (const busMode of modes) {
							const { c, server, setMeta, setAllow } = makeMetaServer('old');
							const store = memoryCacheAdapter();
							const bus = createMemoryMultiTabBus();
							const channel = `r512a-${String(lateClient)}-${String(reauthorize)}-${kind}-${busMode}-${crypto.randomUUID()}`;
							const unrelatedEntered = gate();
							const unrelatedRelease = gate();
							let pauseUnrelated = false;
							const saveResults: boolean[] = [];
							const makePort = (tabId: string) =>
								busMode === 'broadcast'
									? createBroadcastChannelPort(channel)
									: bus.createTabPort(tabId);
							const makeTransport = () =>
								kind === 'http'
									? httpSseTransport(base, {
											fetch: (i, init) => server.fetch(new Request(i, init))
										})
									: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });

							const cacheB: CacheAdapter = {
								...store,
								readForOpen: async (k, id) => {
									const res = await store.readForOpen!(k, id);
									if (pauseUnrelated && id.scopeKey.includes('"other"')) {
										pauseUnrelated = false;
										unrelatedEntered.resolve();
										await unrelatedRelease.promise;
									}
									return res;
								}
							};
							const countedB = countingCache(cacheB);
							const cacheA: CacheAdapter = {
								...store,
								async saveAtomic(k, record, version, permit) {
									const ok = await store.saveAtomic(k, record, version, permit);
									saveResults.push(ok);
									return ok;
								}
							};
							const appB = connect(c, {
								tabId: 'tab-b',
								multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
								transport: makeTransport(),
								cache: countedB.cache,
								cacheSaveDebounceMs: 10
							});
							let appA: ReturnType<typeof connect<typeof c.feeds>> | undefined = lateClient
								? undefined
								: connect(c, {
										tabId: 'tab-a',
										multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
										transport: makeTransport(),
										cache: cacheA,
										cacheSaveDebounceMs: 10
									});
							const hB = appB.items({ board: 'b1' }).window();
							let hOther: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
							let hA: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
							try {
								await expect.poll(() => hB.status() === 'live').toBe(true);
								await expect.poll(() => countedB.keys().length > 0).toBe(true);
								const key = countedB.keys()[0]!;
								await expect.poll(async () => (await store.load(key))?.meta).toBe('old');

								// Hold Tab B's CacheWorkQueue open with an unrelated cache read so B's eviction acquires evictLock and waits.
								pauseUnrelated = true;
								hOther = appB.items({ board: 'other' }).window();
								await unrelatedEntered.promise;

								// Synchronous logout disposal on revocation.
								const revokedB = gate();
								const unsubB = hB.subscribeIds(() => {
									if (hB.status() === 'revoked') {
										revokedB.resolve();
										hB.dispose();
										appB.$client.dispose();
									}
								});
								const scopeKey = makeScopeKey('items', { board: 'b1' });
								setAllow(false);
								server.revokeScope(principal.principalId, scopeKey);
								await revokedB.promise;
								unsubB();

								// Confirm B holds evictLock and storage still contains the pre-eviction record.
								let evictLockFree = true;
								await bus.locks.request(
									`sync-resource:evict:${scopeKey}`,
									{ ifAvailable: true },
									async (acquired) => {
										evictLockFree = acquired;
									}
								);
								expect(evictLockFree).toBe(false);
								expect((await store.load(key))?.meta).toBe('old');

								if (reauthorize) {
									setMeta('new');
									setAllow(true);
								}
								saveResults.length = 0;

								// Late opener A arrives AFTER cache_evict was broadcast while evictLock is still held.
								if (!appA) {
									appA = connect(c, {
										tabId: 'tab-a',
										multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
										transport: makeTransport(),
										cache: cacheA,
										cacheSaveDebounceMs: 10
									});
								}
								hA = appA.items({ board: 'b1' }).window();
								const observedMetas: unknown[] = [hA.meta()];
								const unsubA = hA.subscribeIds(() => {
									observedMetas.push(hA!.meta());
								});
								await new Promise((r) => setTimeout(r, 15));
								expect(observedMetas).not.toContain('old');

								// Release unrelated read so B completes eviction and releases evictLock.
								unrelatedRelease.resolve();
								if (!reauthorize) {
									await expect.poll(() => hA!.status()).toBe('revoked');
									expect(hA.meta()).toBeUndefined();
									expect(await store.load(key)).toBeUndefined();
								} else {
									await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
									await hA.refresh();
									await server.commit(
										'items',
										{ tenantId: principal.tenantId, params: { board: 'b1' } },
										(emit) => {
											emit.upsert({ id: '1', score: 1, title: 'v1' });
										}
									);
									await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
									const stored = await store.load(key);
									expect(stored?.meta).toBe('new');
									expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
									expect(saveResults.length).toBeGreaterThanOrEqual(2);
									expect(saveResults.every(Boolean)).toBe(true);
								}
								expect(observedMetas).not.toContain('old');
								unsubA();
							} finally {
								unrelatedRelease.resolve();
								hA?.dispose();
								hOther?.dispose();
								hB.dispose();
								appA?.$client.dispose();
								appB.$client.dispose();
								server.dispose();
							}
						}
					}
				}
			}
		}, 45_000);

		it('R5.12b (P1): BFCache restoration during unfinished cross-tab eviction waits for eviction before renewing permit and persisting', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const initialSource of ['hydrated', 'server'] as const) {
				for (const closeB of [false, true] as const) {
					for (const kind of ['http', 'ws'] as const) {
						for (const busMode of modes) {
							const { c, server, setMeta, setAllow } = makeMetaServer('old');
							const store = memoryCacheAdapter();
							const bus = createMemoryMultiTabBus();
							const channel = `r512b-${initialSource}-${String(closeB)}-${kind}-${busMode}-${crypto.randomUUID()}`;
							const targetA = new EventTarget();
							const unrelatedEntered = gate();
							const unrelatedRelease = gate();
							let pauseUnrelated = false;
							const saveResults: boolean[] = [];
							const makePort = (tabId: string) =>
								busMode === 'broadcast'
									? createBroadcastChannelPort(channel)
									: bus.createTabPort(tabId);
							const makeTransport = () =>
								kind === 'http'
									? httpSseTransport(base, {
											fetch: (i, init) => server.fetch(new Request(i, init))
										})
									: wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) });

							const cacheB: CacheAdapter = {
								...store,
								readForOpen: async (k, id) => {
									const res = await store.readForOpen!(k, id);
									if (pauseUnrelated && id.scopeKey.includes('"other"')) {
										pauseUnrelated = false;
										unrelatedEntered.resolve();
										await unrelatedRelease.promise;
									}
									return res;
								}
							};
							const countedB = countingCache(cacheB);
							const cacheA: CacheAdapter = {
								...store,
								async saveAtomic(k, record, version, permit) {
									const ok = await store.saveAtomic(k, record, version, permit);
									saveResults.push(ok);
									return ok;
								}
							};
							const countedA = countingCache(cacheA);
							const appB = connect(c, {
								tabId: 'tab-b',
								multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
								transport: makeTransport(),
								cache: countedB.cache,
								cacheSaveDebounceMs: 10
							});
							let appA!: ReturnType<typeof connect<typeof c.feeds>>;
							{
								using _add = stubGlobal('addEventListener', targetA.addEventListener.bind(targetA));
								using _rem = stubGlobal(
									'removeEventListener',
									targetA.removeEventListener.bind(targetA)
								);
								appA = connect(c, {
									tabId: 'tab-a',
									multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
									transport: makeTransport(),
									cache: countedA.cache,
									cacheSaveDebounceMs: 10
								});
							}
							let hA: ReturnType<ReturnType<typeof appA.items>['window']> | undefined;
							let hB: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
							let hOther: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
							try {
								if (initialSource === 'hydrated') {
									const seeder = connect(c, {
										tabId: 'seeder',
										multiTab: false,
										transport: makeTransport(),
										cache: countedB.cache,
										cacheSaveDebounceMs: 10
									});
									const hs = seeder.items({ board: 'b1' }).window();
									await expect.poll(() => hs.status()).toBe('live');
									await expect.poll(() => countedB.keys().length > 0).toBe(true);
									hs.dispose();
									seeder.$client.dispose();
								}

								hA = appA.items({ board: 'b1' }).window();
								hB = appB.items({ board: 'b1' }).window();
								await expect.poll(() => hA!.status() === 'live' && hB!.status() === 'live').toBe(true);
								await expect.poll(() => countedA.keys().length + countedB.keys().length > 0).toBe(true);
								const key = (countedA.keys()[0] ?? countedB.keys()[0])!;
								await expect.poll(async () => (await store.load(key))?.meta).toBe('old');

								// 1) Suspend mounted Tab A via persisted pagehide.
								targetA.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
								await expect.poll(() => appA.$client.isConnected()).toBe(false);

								// 2) Hold B's eviction on evictLock behind an unrelated read.
								pauseUnrelated = true;
								hOther = appB.items({ board: 'other' }).window();
								await unrelatedEntered.promise;

								const scopeKey = makeScopeKey('items', { board: 'b1' });
								setAllow(false);
								server.revokeScope(principal.principalId, scopeKey);
								await expect.poll(() => hB!.status()).toBe('revoked');

								let evictLockFree = true;
								await bus.locks.request(
									`sync-resource:evict:${scopeKey}`,
									{ ifAvailable: true },
									async (acquired) => {
										evictLockFree = acquired;
									}
								);
								expect(evictLockFree).toBe(false);
								expect((await store.load(key))?.meta).toBe('old');

								if (closeB) {
									hB.dispose();
									appB.$client.dispose();
								}
								setMeta('new');
								setAllow(true);
								saveResults.length = 0;

								// 3) Resume Tab A BEFORE B's eviction finishes.
								targetA.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
								await expect.poll(() => hA!.status()).toBe('repairing');

								// 4) Release B's unrelated read so eviction completes, then refresh & commit delta on A.
								unrelatedRelease.resolve();
								await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
								await expect.poll(async () => (await store.load(key))?.meta).toBe('new');

								await hA.refresh();
								await server.commit(
									'items',
									{ tenantId: principal.tenantId, params: { board: 'b1' } },
									(emit) => {
										emit.upsert({ id: '1', score: 1, title: 'v1' });
									}
								);
								await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
								const stored = await store.load(key);
								expect(stored?.meta).toBe('new');
								expect(readRowTitle(stored?.rows['1']?.row)).toBe('v1');
								expect(saveResults.length).toBeGreaterThanOrEqual(2);
								expect(saveResults.every(Boolean)).toBe(true);
							} finally {
								unrelatedRelease.resolve();
								hA?.dispose();
								hOther?.dispose();
								hB?.dispose();
								appA.$client.dispose();
								appB.$client.dispose();
								server.dispose();
							}
						}
					}
				}
			}
		}, 45_000);

		it('R5.12c (P1): newly created client A opening after Tab B disposed during unfinished saveAtomic never retains stale metadata', async () => {
			const modes: ('memory' | 'broadcast')[] =
				typeof BroadcastChannel === 'function' ? ['memory', 'broadcast'] : ['memory'];
			for (const adapterMode of ['delayed-readForOpen', 'delayed-load', 'unmodified-memory'] as const) {
				for (const busMode of modes) {
					const { c, server, setMeta } = makeMetaServer('old');
					const store = memoryCacheAdapter();
					const bus = createMemoryMultiTabBus();
					const channel = `r512c-${adapterMode}-${busMode}-${crypto.randomUUID()}`;
					let pauseSaveB = false;
					let pauseReadA = false;
					const saveEntered = gate();
					const saveRelease = gate();
					const readEntered = gate();
					const readRelease = gate();
					const cacheB: CacheAdapter = {
						...store,
						async saveAtomic(k, record, version, permit) {
							if (pauseSaveB) {
								pauseSaveB = false;
								saveEntered.resolve();
								await saveRelease.promise;
							}
							return store.saveAtomic(k, record, version, permit);
						}
					};
					const countedB = countingCache(cacheB);
					const cacheA: CacheAdapter =
						adapterMode === 'unmodified-memory'
							? store
							: {
									load: async (k) => {
										const rec = await store.load(k);
										if (adapterMode === 'delayed-load' && pauseReadA) {
											pauseReadA = false;
											readEntered.resolve();
											await readRelease.promise;
										}
										return rec;
									},
									saveAtomic: (k, rec, ver, permit) => store.saveAtomic(k, rec, ver, permit),
									delete: (k) => store.delete(k),
									clearAll: () => store.clearAll(),
									...(adapterMode === 'delayed-readForOpen'
										? {
												readForOpen: async (k, id) => {
													const res = await store.readForOpen!(k, id);
													if (pauseReadA) {
														pauseReadA = false;
														readEntered.resolve();
														await readRelease.promise;
													}
													return res;
												}
											}
										: {})
								};
					const makePort = (tabId: string) =>
						busMode === 'broadcast' ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
					const makeTransport = () =>
						httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

					const appB = connect(c, {
						tabId: 'tab-b',
						multiTab: { channelName: channel, port: makePort('tab-b'), locks: bus.locks },
						transport: makeTransport(),
						cache: countedB.cache,
						cacheSaveDebounceMs: 10
					});
					const hB = appB.items({ board: 'b1' }).window();
					let appA: ReturnType<typeof connect<typeof c.feeds>> | undefined;
					let hA: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
					try {
						await expect.poll(() => hB.status()).toBe('live');
						await expect.poll(() => countedB.keys().length > 0).toBe(true);
						const key = countedB.keys()[0]!;
						await expect.poll(async () => (await store.load(key))?.meta).toBe('old');

						// 1) B refreshes old -> new with storage commit paused.
						pauseSaveB = true;
						setMeta('new');
						await hB.refresh();
						await saveEntered.promise;

						// 2) Dispose B BEFORE A is even constructed (A never receives teardown cache_saved).
						hB.dispose();
						appB.$client.dispose();
						await bus.locks.request(channel, {}, async () => {});

						// 3) Create brand-new client A and open the cached window while B's saveAtomic holds cacheLock.
						pauseReadA = adapterMode !== 'unmodified-memory';
						appA = connect(c, {
							tabId: 'tab-a',
							multiTab: { channelName: channel, port: makePort('tab-a'), locks: bus.locks },
							transport: makeTransport(),
							cache: cacheA,
							cacheSaveDebounceMs: 10
						});
						hA = appA.items({ board: 'b1' }).window();
						if (adapterMode !== 'unmodified-memory') {
							await readEntered.promise;
						} else {
							await new Promise((r) => setTimeout(r, 15));
						}

						// 4) Complete B's commit and release A's read (if delayed).
						saveRelease.resolve();
						await expect.poll(async () => (await store.load(key))?.meta).toBe('new');
						readRelease.resolve();

						// 5) Deliver authoritative row delta; A must show 'new' metadata and persist checkpoint 1.
						await expect.poll(() => hA!.status() === 'live' && hA!.meta() === 'new').toBe(true);
						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'b1' } },
							(emit) => {
								emit.upsert({ id: '1', score: 1, title: 'v1' });
							}
						);
						await expect.poll(async () => (await store.load(key))?.checkpoint).toBe(1);
						expect(hA.meta()).toBe('new');
						expect((await store.load(key))?.meta).toBe('new');
					} finally {
						saveRelease.resolve();
						readRelease.resolve();
						hA?.dispose();
						hB.dispose();
						appA?.$client.dispose();
						appB.$client.dispose();
						server.dispose();
					}
				}
			}
		}, 35_000);

		it('R5.12d: persisted pagehide emits a single teardown cache_saved broadcast with zero duplicates in multi-tab and flushes once in standalone', async () => {
			// Part A: Multi-tab persisted pagehide emits 1 teardown cache_saved (never 2 identical) and zero duplicates.
			{
				const { c, server, publish } = makeSimpleServer();
				const store = memoryCacheAdapter();
				const bus = createMemoryMultiTabBus();
				const target = new EventTarget();
				const savedAts: number[] = [];
				const rawPort = bus.createTabPort('tab-a');
				const port = {
					send(message: string) {
						if (message.startsWith('C\t')) {
							const parsed: unknown = JSON.parse(message.slice(2));
							if (
								isJsonObject(parsed) &&
								parsed.type === 'cache_saved' &&
								typeof parsed.savedAt === 'number'
							) {
								savedAts.push(parsed.savedAt);
							}
						}
						rawPort.send(message);
					},
					onMessage: (listener: (message: string) => void) => rawPort.onMessage(listener),
					dispose: () => rawPort.dispose()
				};
				const counted = countingCache(store);
				let app!: ReturnType<typeof connect<typeof c.feeds>>;
				{
					using _add = stubGlobal('addEventListener', target.addEventListener.bind(target));
					using _rem = stubGlobal('removeEventListener', target.removeEventListener.bind(target));
					app = connect(c, {
						tabId: 'tab-a',
						multiTab: { port, locks: bus.locks },
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: counted.cache,
						cacheSaveDebounceMs: 5000
					});
				}
				const h = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => h.status() === 'live' && counted.writes() === 1).toBe(true);
					await publish({ id: 'r1', score: 2, title: 'before-hide' });
					await expect.poll(() => h.row('r1')?.title).toBe('before-hide');
					savedAts.length = 0;

					target.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
					// Exactly 1 teardown notification synchronously (role-change alone, not doubled by #pageHide).
					expect(savedAts.length).toBe(1);
					await expect.poll(() => counted.writes()).toBe(2);
					await new Promise((r) => setTimeout(r, 20));
					// Total cache_saved broadcasts across pagehide + storage completion must remain 1.
					expect(savedAts.length).toBe(1);
				} finally {
					h.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}

			// Part B: Standalone persisted pagehide flushes pending debounced save once.
			{
				const { c, server, publish } = makeSimpleServer();
				const store = memoryCacheAdapter();
				const counted = countingCache(store);
				const target = new EventTarget();
				let app!: ReturnType<typeof connect<typeof c.feeds>>;
				{
					using _add = stubGlobal('addEventListener', target.addEventListener.bind(target));
					using _rem = stubGlobal('removeEventListener', target.removeEventListener.bind(target));
					app = connect(c, {
						multiTab: false,
						transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
						cache: counted.cache,
						cacheSaveDebounceMs: 5000
					});
				}
				const h = app.items({ board: 'b1' }).window();
				try {
					await expect.poll(() => h.status() === 'live' && counted.writes() === 1).toBe(true);
					await publish({ id: 'r1', score: 2, title: 'standalone-hide' });
					await expect.poll(() => h.row('r1')?.title).toBe('standalone-hide');
					expect(counted.writes()).toBe(1);

					target.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
					await expect.poll(() => counted.writes()).toBe(2);
				} finally {
					h.dispose();
					app.$client.dispose();
					server.dispose();
				}
			}
		}, 15_000);

		it('R5.13a (P1): reauthorized non-hydrating openers and BFCache-resumed tabs preserve cache accessGen after another tab repopulates storage', async () => {
			// Minimal load-only CacheAdapter enforcing monotonic accessGen without readForOpen.
			const createLoadOnlyCache = (): CacheAdapter => {
				const records = new Map<string, CachedWindowRecord>();
				return {
					async load(k) {
						return structuredClone(records.get(k));
					},
					async saveAtomic(k, rec, expected) {
						if (rec.contractVersion !== expected) {
							return false;
						}
						const existing = records.get(k);
						const gen = rec.accessGen ?? 0;
						const prev = existing?.accessGen ?? 0;
						if (gen < prev) {
							return false;
						}
						if (
							existing &&
							gen === prev &&
							existing.epoch === rec.epoch &&
							rec.checkpoint < existing.checkpoint
						) {
							return false;
						}
						records.set(k, structuredClone(rec));
						return true;
					},
					async delete(k) {
						records.delete(k);
					},
					async clearAll() {
						records.clear();
					}
				};
			};

			// Sequence A: Revoke + evict -> reauth -> B populates at accessGen 1 -> B refreshes & disposes in-flight ->
			// A opens with unmodified memory cache (or load-only adapter) -> A refreshes & receives 2 deltas -> reopen sees 'from-A' at checkpoint 2.
			for (const adapterKind of ['memory', 'load-only'] as const) {
				const { c, server, setMeta, setAllow } = makeMetaServer('initial');
				const store = adapterKind === 'memory' ? memoryCacheAdapter() : createLoadOnlyCache();
				const bus = createMemoryMultiTabBus();
				const channel = `r513a-seqA-${adapterKind}-${crypto.randomUUID()}`;
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

				// 1) Seed, revoke, and complete eviction (creating accessGen 1 tombstone).
				const countedSeed = countingCache(store);
				const seeder = connect(c, {
					tabId: 'seeder',
					multiTab: { channelName: channel, port: bus.createTabPort('seeder'), locks: bus.locks },
					transport: makeTransport(),
					cache: countedSeed.cache,
					cacheSaveDebounceMs: 10
				});
				const hs = seeder.items({ board: 'b1' }).window();
				let appB: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let appA: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let appReopen: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let hB: ReturnType<ReturnType<typeof seeder.items>['window']> | undefined;
				let hA: ReturnType<ReturnType<typeof seeder.items>['window']> | undefined;
				let hReopen: ReturnType<ReturnType<typeof seeder.items>['window']> | undefined;
				const saveRelease = gate();
				try {
					await expect.poll(() => hs.status()).toBe('live');
					await expect.poll(() => countedSeed.keys().length > 0).toBe(true);
					const key = countedSeed.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBe('initial');

					const scopeKey = makeScopeKey('items', { board: 'b1' });
					setAllow(false);
					server.revokeScope(principal.principalId, scopeKey);
					await expect.poll(() => hs.status()).toBe('revoked');
					await expect.poll(async () => await store.load(key)).toBeUndefined();
					hs.dispose();
					if (adapterKind === 'load-only') {
						// Load-only adapters have no tombstone readForOpen, so let the revoked seeder
						// repopulate storage at its kernel's incremented accessGen (1) before closing.
						await bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});
						setMeta('from-B-0');
						setAllow(true);
						const hs2 = seeder.items({ board: 'b1' }).window();
						try {
							await expect.poll(() => hs2.status()).toBe('live');
							await expect.poll(async () => (await store.load(key))?.accessGen).toBe(1);
						} finally {
							hs2.dispose();
						}
					}
					seeder.$client.dispose();
					await bus.locks.request(channel, {}, async () => {});
					await bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});

					// 2) Reauthorize and let B populate storage at accessGen 1.
					setMeta('from-B-0');
					setAllow(true);
					let pauseSaveB = false;
					const saveEntered = gate();
					const cacheB: CacheAdapter = {
						...store,
						async saveAtomic(k, record, version, permit) {
							if (pauseSaveB) {
								pauseSaveB = false;
								saveEntered.resolve();
								await saveRelease.promise;
							}
							return store.saveAtomic(k, record, version, permit);
						}
					};
					appB = connect(c, {
						tabId: 'tab-b',
						multiTab: { channelName: channel, port: bus.createTabPort('tab-b'), locks: bus.locks },
						transport: makeTransport(),
						cache: cacheB,
						cacheSaveDebounceMs: 10
					});
					hB = appB.items({ board: 'b1' }).window();
					await expect.poll(() => hB!.status()).toBe('live');
					await expect.poll(async () => (await store.load(key))?.meta).toBe('from-B-0');
					expect((await store.load(key))?.accessGen).toBeGreaterThanOrEqual(1);

					// 3) B refreshes to 'from-B' and disposes while saveAtomic is still in flight.
					pauseSaveB = true;
					setMeta('from-B');
					await hB.refresh();
					await saveEntered.promise;
					hB.dispose();
					appB.$client.dispose();
					await bus.locks.request(channel, {}, async () => {});

					// 4) A opens with unmodified memory cache (or load-only adapter) while B's saveAtomic holds cacheLock.
					appA = connect(c, {
						tabId: 'tab-a',
						multiTab: { channelName: channel, port: bus.createTabPort('tab-a'), locks: bus.locks },
						transport: makeTransport(),
						cache: store,
						cacheSaveDebounceMs: 10
					});
					hA = appA.items({ board: 'b1' }).window();
					await new Promise((r) => setTimeout(r, 15));
					saveRelease.resolve();
					await expect.poll(() => hA!.status()).toBe('live');

					// 5) A refreshes to 'from-A' and receives two authoritative deltas.
					setMeta('from-A');
					await hA.refresh();
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'v1' });
					});
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 2, title: 'v2' });
					});
					await expect.poll(() => hA!.meta() === 'from-A' && hA!.row('1')?.title === 'v2').toBe(true);
					await expect
						.poll(async () => {
							const rec = await store.load(key);
							return rec?.meta === 'from-A' && rec.checkpoint === 2;
						})
						.toBe(true);

					// 6) Close A and reopen; reopened window must hydrate 'from-A' and latest row.
					hA.dispose();
					appA.$client.dispose();
					await bus.locks.request(channel, {}, async () => {});

					appReopen = connect(c, {
						tabId: 'tab-reopen',
						multiTab: { channelName: channel, port: bus.createTabPort('tab-reopen'), locks: bus.locks },
						transport: makeTransport(),
						cache: store,
						cacheSaveDebounceMs: 10
					});
					hReopen = appReopen.items({ board: 'b1' }).window();
					await expect.poll(() => hReopen!.status() === 'live' && hReopen!.meta() === 'from-A').toBe(true);
					expect(hReopen.row('1')?.title).toBe('v2');
					expect((await store.load(key))?.checkpoint).toBe(2);
				} finally {
					saveRelease.resolve();
					hs.dispose();
					hB?.dispose();
					hA?.dispose();
					hReopen?.dispose();
					seeder.$client.dispose();
					appB?.$client.dispose();
					appA?.$client.dispose();
					appReopen?.$client.dispose();
					server.dispose();
				}
			}

			// Sequence B: BFCache restoration after another tab revokes and repopulates storage at accessGen 1.
			for (const adapterKind of ['memory', 'load-only'] as const) {
				const { c, server, setMeta, setAllow } = makeMetaServer('before-hide');
				const store = adapterKind === 'memory' ? memoryCacheAdapter() : createLoadOnlyCache();
				const bus = createMemoryMultiTabBus();
				const channel = `r513a-seqB-${adapterKind}-${crypto.randomUUID()}`;
				const targetA = new EventTarget();
				const makeTransport = () =>
					httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });

				const countedB = countingCache(store);
				const appB = connect(c, {
					tabId: 'tab-b',
					multiTab: { channelName: channel, port: bus.createTabPort('tab-b'), locks: bus.locks },
					transport: makeTransport(),
					cache: countedB.cache,
					cacheSaveDebounceMs: 10
				});
				let appA!: ReturnType<typeof connect<typeof c.feeds>>;
				{
					using _add = stubGlobal('addEventListener', targetA.addEventListener.bind(targetA));
					using _rem = stubGlobal('removeEventListener', targetA.removeEventListener.bind(targetA));
					appA = connect(c, {
						tabId: 'tab-a',
						multiTab: { channelName: channel, port: bus.createTabPort('tab-a'), locks: bus.locks },
						transport: makeTransport(),
						cache: store,
						cacheSaveDebounceMs: 10
					});
				}
				const hA = appA.items({ board: 'b1' }).window();
				const hB = appB.items({ board: 'b1' }).window();
				let appC: ReturnType<typeof connect<typeof c.feeds>> | undefined;
				let hC: ReturnType<ReturnType<typeof appB.items>['window']> | undefined;
				try {
					await expect.poll(() => hA.status() === 'live' && hB.status() === 'live').toBe(true);
					await expect.poll(() => countedB.keys().length > 0).toBe(true);
					const key = countedB.keys()[0]!;
					await expect.poll(async () => (await store.load(key))?.meta).toBe('before-hide');

					// 1) Suspend Tab A via persisted pagehide.
					targetA.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
					await expect.poll(() => appA.$client.isConnected()).toBe(false);

					// 2) Tab B revokes access and evicts storage, then closes.
					const scopeKey = makeScopeKey('items', { board: 'b1' });
					setAllow(false);
					server.revokeScope(principal.principalId, scopeKey);
					await expect.poll(() => hB.status()).toBe('revoked');
					await expect.poll(async () => await store.load(key)).toBeUndefined();
					hB.dispose();
					if (adapterKind === 'load-only') {
						await bus.locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {});
						setMeta('from-C');
						setAllow(true);
						hC = appB.items({ board: 'b1' }).window();
						await expect.poll(() => hC!.status()).toBe('live');
						await expect.poll(async () => (await store.load(key))?.meta).toBe('from-C');
						expect((await store.load(key))?.accessGen).toBeGreaterThanOrEqual(1);
						hC.dispose();
						appB.$client.dispose();
						await bus.locks.request(channel, {}, async () => {});
					} else {
						appB.$client.dispose();
						await bus.locks.request(channel, {}, async () => {});

						// 3) Reauthorized Tab C repopulates storage at accessGen 1 (replacing tombstone), then closes.
						setMeta('from-C');
						setAllow(true);
						appC = connect(c, {
							tabId: 'tab-c',
							multiTab: { channelName: channel, port: bus.createTabPort('tab-c'), locks: bus.locks },
							transport: makeTransport(),
							cache: store,
							cacheSaveDebounceMs: 10
						});
						hC = appC.items({ board: 'b1' }).window();
						await expect.poll(() => hC!.status()).toBe('live');
						await expect.poll(async () => (await store.load(key))?.meta).toBe('from-C');
						expect((await store.load(key))?.accessGen).toBeGreaterThanOrEqual(1);
						hC.dispose();
						appC.$client.dispose();
						await bus.locks.request(channel, {}, async () => {});
					}

					// 4) Tab A returns from BFCache, refreshes to 'from-A', and receives an authoritative delta.
					setMeta('from-A');
					targetA.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
					await expect.poll(() => hA.status() === 'live' && hA.meta() === 'from-A').toBe(true);
					await hA.refresh();
					await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
						emit.upsert({ id: '1', score: 1, title: 'after-resume' });
					});
					await expect
						.poll(async () => {
							const rec = await store.load(key);
							return rec?.meta === 'from-A' && rec.checkpoint === 1;
						})
						.toBe(true);
					expect(readRowTitle((await store.load(key))?.rows['1']?.row)).toBe('after-resume');
				} finally {
					hA.dispose();
					hB.dispose();
					hC?.dispose();
					appA.$client.dispose();
					appB.$client.dispose();
					appC?.$client.dispose();
					server.dispose();
				}
			}
		}, 35_000);

		function permitFixture(
			options: {
				kind?: 'http' | 'ws';
				native?: boolean;
				broadcast?: boolean;
				loadOnly?: boolean;
				touch?: boolean;
				paginated?: boolean;
				onStreamLine?: (line: string, deliver: () => void) => void;
			} = {}
		) {
			const { c, server, setMeta, setTitle, setAllow } = makeMetaServer('alpha', options.paginated);
			const scopeKey = makeScopeKey('items', { board: 'b1' });
			const evictLock = `sync-resource:evict:${scopeKey}`;
			const store = memoryCacheAdapter();
			const bus = createMemoryMultiTabBus();
			const locks = (options.native && createWebLockAdapter()) || bus.locks;
			const channel = `permit-${crypto.randomUUID()}`;
			const target = new EventTarget();
			const cleanups = new Set<() => void>();
			const saves: { key: string; record: CachedWindowRecord; accepted: boolean }[] = [];
			const activity = { adds: 0, snapshots: 0, broadcasts: 0, writes: 0 };
			const pause = () => {
				const entered = gate();
				const release = gate();
				const exited = gate();
				cleanups.add(release.resolve);
				return {
					entered: entered.promise,
					release: release.resolve,
					exited: exited.promise,
					async wait() {
						entered.resolve();
						await release.promise;
						exited.resolve();
					}
				};
			};
			let beforeRead: ReturnType<typeof pause> | undefined;
			let afterRead: ReturnType<typeof pause> | undefined;
			let beforeWrite: ReturnType<typeof pause> | undefined;
			let beforeEvict: ReturnType<typeof pause> | undefined;
			let opener: ReturnType<typeof pause> | undefined;
			let beforeSnapshot: ReturnType<typeof pause> | undefined;
			const pauseWrite = async () => {
				const block = beforeWrite;
				beforeWrite = undefined;
				activity.writes++;
				await block?.wait();
			};
			const cacheA: CacheAdapter = {
				...store,
				readForOpen: options.loadOnly
					? undefined
					: async (key, identity) => {
							const before = beforeRead;
							const after = afterRead;
							beforeRead = afterRead = undefined;
							await before?.wait();
							const result = await store.readForOpen!(key, identity);
							await after?.wait();
							return result;
						},
				async load(key) {
					const block = options.loadOnly ? beforeRead : undefined;
					if (block) {
						beforeRead = undefined;
						await block.wait();
					}
					return store.load(key);
				},
				async saveAtomic(key, record, version, permit) {
					await pauseWrite();
					const accepted = await store.saveAtomic(key, record, version, permit);
					saves.push({ key, record, accepted });
					return accepted;
				},
				touchSavedAt: options.touch
					? async (key, touch, permit) => {
							await pauseWrite();
							return store.touchSavedAt!(key, touch, permit);
						}
					: undefined
			};
			const cacheB: CacheAdapter = {
				...store,
				async revokeScope(identity) {
					const block = beforeEvict;
					beforeEvict = undefined;
					await block?.wait();
					await store.revokeScope!(identity);
				}
			};
			const locksB: LockAdapter = {
				request(name, options, callback) {
					return locks.request(name, options, async (acquired) => {
						if (acquired && name === evictLock && opener) {
							const block = opener;
							opener = undefined;
							await block.wait();
						}
						await callback(acquired);
					});
				}
			};
			const makeTransport = (): SyncTransport => {
				const transport =
					options.kind === 'ws'
						? wsTransport('wss://sync.test/ws', { createWebSocket: createTestSocket(server) })
						: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) });
				return {
					...transport,
					connectStream(hello, handlers) {
						const connection = transport.connectStream(hello, {
							...handlers,
							onLine(line) {
								if (options.onStreamLine) {
									options.onStreamLine(line, () => handlers.onLine(line));
								} else {
									handlers.onLine(line);
								}
							}
						});
						return {
							...connection,
							sendControl(frames) {
								for (const frame of frames) {
									if (frame.t === 'sub') {
										activity.adds +=
											frame.add?.filter((add) => add.subId === 'tab-a.1').length ?? 0;
									}
								}
								return connection.sendControl(frames);
							}
						};
					},
					async snapshot(req, signal) {
						if (req.subId === 'tab-a.1') {
							activity.snapshots++;
							const block = beforeSnapshot;
							beforeSnapshot = undefined;
							await block?.wait();
						}
						return transport.snapshot(req, signal);
					}
				};
			};
			const open = (tabId: 'tab-a' | 'tab-b' | 'tab-c') => {
				const isA = tabId === 'tab-a';
				const raw = options.broadcast ? createBroadcastChannelPort(channel) : bus.createTabPort(tabId);
				const port = {
					...raw,
					send(message: string) {
						if (isA && message.startsWith('C\t')) {
							const frame: unknown = JSON.parse(message.slice(2));
							if (isJsonObject(frame) && frame.type === 'cache_saved') {
								activity.broadcasts++;
							}
						}
						raw.send(message);
					}
				};
				using _add = stubGlobal('addEventListener', isA ? target.addEventListener.bind(target) : undefined);
				using _remove = stubGlobal(
					'removeEventListener',
					isA ? target.removeEventListener.bind(target) : undefined
				);
				const app = connect(c, {
					tabId,
					multiTab: { channelName: channel, port, locks: isA ? locks : locksB },
					transport: makeTransport(),
					cache: isA ? cacheA : cacheB,
					cacheSaveDebounceMs: 60_000
				});
				cleanups.add(app.$client.dispose);
				return app;
			};
			const delta = async (title = 'v2') => {
				setTitle(title);
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'b1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title });
				});
			};
			const hide = () => target.dispatchEvent(new TestPageTransitionEvent('pagehide', true));
			const resume = () => target.dispatchEvent(new TestPageTransitionEvent('pageshow', true));
			const revoke = () => {
				setAllow(false);
				server.revokeScope(principal.principalId, scopeKey);
			};
			return {
				target,
				store,
				open,
				hide,
				resume,
				revoke,
				setAllow,
				setMeta,
				delta,
				saves,
				activity,
				pauseRead: (when: 'before' | 'after' = 'before') =>
					when === 'before' ? (beforeRead = pause()) : (afterRead = pause()),
				pauseWrite: () => (beforeWrite = pause()),
				pauseEviction: () => (beforeEvict = pause()),
				pauseOpener: () => (opener = pause()),
				pauseSnapshot: () => (beforeSnapshot = pause()),
				awaitLeaderRelease: () => locks.request(channel, {}, async () => {}),
				awaitEviction: () => locks.request(evictLock, {}, async () => {}),
				awaitWrites: (key: string) => locks.request(`sync-resource:cache:${key}`, {}, async () => {}),
				[Symbol.dispose]() {
					for (const cleanup of cleanups) {
						cleanup();
					}
					server.dispose();
				}
			};
		}

		type PermitFixture = ReturnType<typeof permitFixture>;
		type Teardown = 'dispose' | 'pagehide' | 'window';

		async function openPermitPair(f: PermitFixture) {
			const b = f.open('tab-b');
			const hB = b.items({ board: 'b1' }).window({ limit: 2 });
			await expect.poll(() => hB.status()).toBe('live');
			const a = f.open('tab-a');
			const hA = a.items({ board: 'b1' }).window();
			await expect.poll(() => hA.status()).toBe('live');
			await expect.poll(() => f.saves.at(-1)?.accepted).toBe(true);
			const key = f.saves.at(-1)!.key;
			expect((await f.store.load(key))?.meta).toBe('alpha');
			return {
				a,
				b,
				hA,
				hB,
				key,
				async suspend() {
					f.hide();
					await expect.poll(() => a.$client.isConnected()).toBe(false);
				},
				async expectHeld(adds: number, snapshots: number) {
					await expect.poll(() => a.$client.isConnected()).toBe(true);
					expect(hA.status()).toBe('repairing');
					expect(f.activity).toMatchObject({ adds, snapshots });
				},
				teardown(kind: Teardown) {
					if (kind === 'pagehide') {
						f.hide();
					} else if (kind === 'window') {
						hA.dispose();
					} else {
						a.$client.dispose();
					}
				}
			};
		}

		it.each([
			{ teardown: 'dispose', kind: 'http', abort: false },
			{ teardown: 'pagehide', kind: 'ws', abort: false },
			{ teardown: 'dispose', kind: 'ws', abort: true }
		] as const)(
			'R5.13b: active eviction holds subscription ($kind, $teardown, abort=$abort)',
			async ({ teardown, kind, abort }) => {
				using f = permitFixture({ kind });
				const pair = await openPermitPair(f);
				const { hA, hB, key } = pair;
				await pair.suspend();
				const eviction = f.pauseEviction();
				f.revoke();
				await eviction.entered;
				expect(hB.status()).toBe('revoked');

				f.setAllow(true);
				f.setMeta('new');
				const { adds, snapshots, writes } = f.activity;
				f.resume();
				await pair.expectHeld(adds, snapshots);
				if (abort) {
					pair.teardown(teardown);
					eviction.release();
					await f.awaitEviction();
					await f.awaitWrites(key);
					expect(f.activity).toMatchObject({ adds, snapshots, writes });
					expect(await f.store.load(key)).toBeUndefined();
					return;
				}
				eviction.release();
				await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'new']);
				await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, checkpoint: 0 });
				await f.delta('before-teardown');
				await expect.poll(() => hA.row('1')?.title).toBe('before-teardown');
				pair.teardown(teardown);
				await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, checkpoint: 1, meta: 'new' });
				expect(f.saves.at(-1)?.accepted).toBe(true);
				expect(readRowTitle((await f.store.load(key))?.rows['1']?.row)).toBe('before-teardown');
			}
		);

		it.each(['dispose', 'pagehide', 'window'] as const)(
			'R5.14b: teardown (%s) while readForOpen is paused does not subscribe or write',
			async (teardown) => {
				using f = permitFixture();
				const pair = await openPermitPair(f);
				await pair.suspend();
				const read = f.pauseRead();
				const { adds, snapshots, writes } = f.activity;
				f.resume();
				await read.entered;
				await pair.expectHeld(adds, snapshots);
				pair.teardown(teardown);
				f.revoke();
				await expect.poll(() => pair.hB.status()).toBe('revoked');
				await f.awaitEviction();
				read.release();
				await read.exited;
				await f.awaitWrites(pair.key);
				expect(f.activity).toMatchObject({ adds, snapshots, writes });
				expect(await f.store.load(pair.key)).toBeUndefined();
			}
		);

		it.each([
			{ mode: 'no contention', native: false },
			{ mode: 'competing open', native: false },
			{ mode: 'competing open', native: true },
			{ mode: 'second eviction', native: false }
		] as const)('R5.14b: $mode (native=$native) cannot restore a revoked snapshot', async ({ mode, native }) => {
			if (native && !createWebLockAdapter()) {
				return;
			}
			using f = permitFixture({ native, broadcast: native });
			const pair = await openPermitPair(f);
			const { b, hA, key } = pair;
			await pair.suspend();
			let hB = pair.hB;
			if (mode === 'second eviction') {
				f.revoke();
				await expect.poll(() => hB.status()).toBe('revoked');
				await f.awaitEviction();
				f.setAllow(true);
				hB = b.items({ board: 'b1' }).window({ limit: 2 });
				await expect.poll(() => hB.status()).toBe('live');
			}
			const read = f.pauseRead();
			const open = mode === 'competing open' ? f.pauseOpener() : undefined;
			if (open) {
				b.items({ board: 'b1' }).window({ limit: 3 });
				await open.entered;
			}
			const { adds, snapshots } = f.activity;
			f.setMeta('beta');
			f.resume();
			await pair.expectHeld(adds, snapshots);
			open?.release();
			await read.entered;
			await pair.expectHeld(adds, snapshots);
			read.release();
			await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'beta']);
			await expect.poll(() => f.store.load(key)).toMatchObject({ meta: 'beta', checkpoint: 0 });

			await f.delta();
			await expect.poll(() => hA.row('1')?.title).toBe('v2');
			const write = f.pauseWrite();
			pair.teardown('dispose');
			await write.entered;
			f.revoke();
			await expect.poll(() => hB.status()).toBe('revoked');
			await f.awaitEviction();
			expect(await f.store.load(key)).toBeUndefined();
			write.release();
			await expect.poll(() => f.saves.at(-1)).toMatchObject({ accepted: false, record: { checkpoint: 1 } });
			expect(await f.store.load(key)).toBeUndefined();

			const hC = f.open('tab-c').items({ board: 'b1' }).window();
			const views = [hC.dataState()];
			hC.subscribeIds(() => views.push(hC.dataState()));
			await expect.poll(() => hC.status()).toBe('revoked');
			expect(views).not.toContain('cached');
			expect(hC.ids()).toEqual([]);
		});

		it('R5.14b: a load-only adapter cannot write while renewal is held across teardown and revocation', async () => {
			using f = permitFixture({ loadOnly: true });
			const pair = await openPermitPair(f);
			await pair.suspend();
			const read = f.pauseRead();
			const { adds, snapshots, writes } = f.activity;
			f.resume();
			await read.entered;
			await pair.expectHeld(adds, snapshots);
			await f.delta();
			pair.teardown('pagehide');
			f.revoke();
			await expect.poll(() => pair.hB.status()).toBe('revoked');
			await f.awaitEviction();
			read.release();
			await read.exited;
			await f.awaitWrites(pair.key);
			expect(f.activity).toMatchObject({ adds, snapshots, writes });
			expect(await f.store.load(pair.key)).toBeUndefined();
		});

		describe.each(['before', 'after'] as const)('renewal paused %s the cache read', (when) => {
			it.each(['dispose', 'pagehide', 'window'] as const)(
				'completed eviction does not lose valid updates on %s',
				async (teardown) => {
					using f = permitFixture();
					const pair = await openPermitPair(f);
					const { hA, hB, key } = pair;
					await pair.suspend();
					f.revoke();
					await expect.poll(() => hB.status()).toBe('revoked');
					await f.awaitEviction();
					expect(await f.store.load(key)).toBeUndefined();

					f.setAllow(true);
					f.setMeta('beta');
					const read = f.pauseRead(when);
					const { adds, snapshots } = f.activity;
					f.resume();
					await read.entered;
					await pair.expectHeld(adds, snapshots);
					read.release();
					await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'beta']);
					await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, checkpoint: 0 });
					await f.delta();
					await expect.poll(() => hA.row('1')?.title).toBe('v2');
					pair.teardown(teardown);
					await expect
						.poll(() => f.saves.at(-1))
						.toMatchObject({
							accepted: true,
							record: { accessGen: 1, checkpoint: 1, meta: 'beta' }
						});
					const stored = await f.store.load(key);
					expect(stored).toMatchObject({ accessGen: 1, checkpoint: 1, meta: 'beta' });
					expect(readRowTitle(stored?.rows['1']?.row)).toBe('v2');
				}
			);
		});

		it('explicit refresh waits for permit renewal and supports cancellation while held', async () => {
			using f = permitFixture({ kind: 'ws' });
			const pair = await openPermitPair(f);
			const { hA, hB, key } = pair;
			await pair.suspend();
			f.revoke();
			await expect.poll(() => hB.status()).toBe('revoked');
			await f.awaitEviction();
			f.setAllow(true);
			f.setMeta('beta');
			const read = f.pauseRead('after');
			const { adds, snapshots } = f.activity;
			f.resume();
			await read.entered;
			const controller = new AbortController();
			const cancelled = hA.refresh(controller.signal);
			const rejection = expect(cancelled).rejects.toMatchObject({ _tag: 'Cancelled' });
			const refresh = hA.refresh();
			refresh.catch(() => {});
			await pair.expectHeld(adds, snapshots);
			controller.abort();
			await rejection;
			expect(f.activity).toMatchObject({ adds, snapshots });
			read.release();
			await refresh;
			await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, meta: 'beta' });
		});

		it('explicit extend waits for permit renewal and a fresh first page before using its cursor', async () => {
			using f = permitFixture({ paginated: true });
			const pair = await openPermitPair(f);
			const { hA, hB, key } = pair;
			await pair.suspend();
			f.revoke();
			await expect.poll(() => hB.status()).toBe('revoked');
			await f.awaitEviction();
			f.setAllow(true);
			f.setMeta('beta');
			const read = f.pauseRead();
			const { adds, snapshots } = f.activity;
			f.resume();
			await read.entered;
			const extend = hA.extend();
			extend.catch(() => {});
			await pair.expectHeld(adds, snapshots);
			read.release();
			await extend;
			expect(hA.ids()).toEqual(['1', '2']);
			await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, ids: ['1', '2'], meta: 'beta' });
		});

		it('explicit reads survive a welcome after permit renewal', async () => {
			for (const op of ['refresh', 'extend'] as const) {
				const welcome = gate();
				const registration = gate();
				let delayed = false;
				using f = permitFixture({
					kind: 'ws',
					paginated: op === 'extend',
					onStreamLine(line, deliver) {
						if (!delayed || !line.startsWith('{')) {
							deliver();
							return;
						}
						const frame = decodeServer(line);
						if (frame.t === 'welcome') {
							welcome.promise.then(deliver);
						} else {
							deliver();
							if (
								frame.t === 'subResult' &&
								frame.results.some((r) => r.status === 'snapshot_required')
							) {
								registration.resolve();
							}
						}
					}
				});
				const a = f.open('tab-a');
				const hA = a.items({ board: 'b1' }).window();
				await expect.poll(() => hA.status()).toBe('live');
				f.hide();
				await f.awaitLeaderRelease();
				f.setMeta('beta');
				delayed = true;
				const read = f.pauseRead();
				const snapshot = f.pauseSnapshot();
				f.resume();
				await read.entered;
				const result = hA[op]();
				result.catch(() => {});
				read.release();
				await snapshot.entered;
				expect(a.$client.isConnected()).toBe(false);
				welcome.resolve();
				await registration.promise;
				snapshot.release();
				await result;
				expect(hA.meta()).toBe('beta');
				if (op === 'extend') {
					expect(hA.ids()).toEqual(['1', '2']);
				}
				expect(hA.error()).toBeUndefined();
			}
		});

		it('a denied registration in another tab renews a live window cache permit', async () => {
			using f = permitFixture();
			const a = f.open('tab-a');
			const hA = a.items({ board: 'b1' }).window();
			await expect.poll(() => f.saves.at(-1)?.accepted).toBe(true);
			const key = f.saves.at(-1)!.key;
			expect(hA.status()).toBe('live');

			const eviction = f.pauseEviction();
			f.setAllow(false);
			const hC = f.open('tab-c').items({ board: 'b1' }).window({ limit: 2 });
			await eviction.entered;
			expect(hC.status()).toBe('revoked');
			f.setAllow(true);
			f.setMeta('beta');
			eviction.release();
			await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'beta']);
			await f.delta();
			await expect.poll(() => hA.row('1')?.title).toBe('v2');
			hA.dispose();
			await expect.poll(() => f.store.load(key)).toMatchObject({ accessGen: 1, checkpoint: 1 });
		});

		it('re-suspending cancels explicit reads held for permit renewal', async () => {
			using f = permitFixture({ paginated: true });
			const pair = await openPermitPair(f);
			const { hA } = pair;
			await pair.suspend();
			const read = f.pauseRead();
			const { adds, snapshots } = f.activity;
			f.resume();
			await read.entered;
			await pair.expectHeld(adds, snapshots);
			const cancelled = Promise.all(
				[hA.refresh(), hA.extend()].map((result) => expect(result).rejects.toMatchObject({ _tag: 'Cancelled' }))
			);
			await Promise.resolve();
			f.hide();
			read.release();
			await cancelled;
			expect(hA.error()).toBeUndefined();
			expect(f.activity.snapshots).toBe(snapshots);
			f.setMeta('beta');
			f.resume();
			await expect.poll(() => [hA.status(), hA.meta()]).toEqual(['live', 'beta']);
			await hA.extend();
			expect(hA.ids()).toEqual(['1', '2']);
			expect(hA.error()).toBeUndefined();
		});

		it.each(['delta', 'touch', 'fallback'] as const)(
			'R5.14a: pagehide and app disposal announce and persist a pending %s exactly once',
			async (operation) => {
				using f = permitFixture({ touch: operation === 'touch' });
				const app = f.open('tab-a');
				const h = app.items({ board: 'b1' }).window();
				await expect.poll(() => h.status()).toBe('live');
				await expect.poll(() => f.saves.at(-1)?.accepted).toBe(true);
				const key = f.saves.at(-1)!.key;
				const initial = await f.store.load(key);
				const before = { ...f.activity };
				const write = f.pauseWrite();
				if (operation === 'delta') {
					await f.delta();
					await expect.poll(() => h.row('1')?.title).toBe('v2');
				} else {
					f.hide();
					await expect.poll(() => app.$client.isConnected()).toBe(false);
					f.resume();
					await write.entered;
				}
				f.target.addEventListener('pagehide', app.$client.dispose, { once: true });
				f.hide();
				expect(f.activity.broadcasts - before.broadcasts).toBe(1);
				await write.entered;
				write.release();
				await f.awaitWrites(key);
				expect((await f.store.load(key))?.savedAt).toBeGreaterThan(initial?.savedAt ?? 0);
				expect(f.activity.writes - before.writes).toBe(1);
				expect(f.activity.broadcasts - before.broadcasts).toBe(1);
			}
		);
	});
});
