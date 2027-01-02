import v8 from 'node:v8';
import vm from 'node:vm';

import { Context, Effect, Schema, SchemaIssue, SchemaTransformation } from 'effect';
import { batch, createEffect, createRoot } from 'solid-js';
import { describe, expect, it, vi } from 'vite-plus/test';

import {
	connect,
	createMemoryMultiTabBus,
	httpSseTransport,
	memoryCacheAdapter,
	setHandleBatch,
	wsTransport
} from '../../src/client/core.ts';
import { connectEffect, effectClientCodecAdapter } from '../../src/client/effect.ts';
import { useValue, useWindow } from '../../src/client/solid.ts';
import type { SolidLensWindow } from '../../src/client/solid.ts';
import { collection, contract, defineCodec, lens, value } from '../../src/contract/index.ts';
import { createMemoryTxLogAdapter, memoryLog } from '../../src/core/log.ts';
import { ReplicaStore } from '../../src/core/replica.ts';
import { serveEffect } from '../../src/server/effect.ts';
import type { ServerImplEffect } from '../../src/server/effect.ts';
import { makeScopeKey, makeSourceScope, serve, txLog } from '../../src/server/index.ts';
import {
	encodeCoalescedDelta,
	encodeSseLine,
	isJsonObject,
	parseSubTarget,
	parseWireLine,
	PROTOCOL_VERSION,
	SseParser,
	syncError
} from '../../src/shared/index.ts';
import type { ClientWireFrame, JsonValue, ServerWireFrame, SubFrame } from '../../src/shared/index.ts';
import {
	base,
	principal,
	rowCodec,
	paramsCodec,
	gate,
	decodeServer,
	decodeControlBody,
	readRowTitle,
	createTestSocket,
	recordingHttpTransport,
	countingCache,
	makeSimpleServer
} from './helpers/integration-fixtures.ts';
import type { BoardParams, Row } from './helpers/integration-fixtures.ts';

const valueCodec = defineCodec<{ readonly count: number }>({ decode: (input) => input, encode: (value) => value });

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
	const boardRows = new Map<string, Map<string, Row>>();
	for (const [board, list] of Object.entries(options?.boards ?? { x1: [{ id: 'r1', score: 1, title: 'initial' }] })) {
		const rows = new Map<string, Row>();
		for (const row of list) {
			rows.set(row.id, row);
		}
		boardRows.set(board, rows);
	}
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
					const items = [];
					for (const { id, title } of boardRows.get(board)?.values() ?? []) {
						items.push({ key: id, rev: at, sourceScope, row: { id, title } });
					}
					return {
						at,
						items,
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

// EDGE_CASE: Node resolves Solid's nonreactive SSR entry by default. Both imports must use the same real reactive entry.
vi.mock('solid-js', () => vi.importActual('solid-js/dist/solid.js'));

describe('Solid batching and observer isolation', () => {
	it('runs Solid effects once per multi-row delta across useWindow, useValue, and connectEffect handles', async () => {
		const log = txLog();
		const rows = new Map<string, Row>();
		for (let i = 0; i < 50; i++) {
			rows.set(`r${i}`, { id: `r${i}`, score: i, title: `v0-${i}` });
		}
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
			winView = useWindow(() => app.items({ board: 'x1' }).window());
			valView = useValue(() => app.counter({ board: 'x1' }).open());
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

			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				for (let i = 0; i < 50; i++) {
					const row: Row = { id: `r${i}`, score: 50 - i, title: `v1-${i}` };
					rows.set(row.id, row);
					emit.upsert(row);
				}
			});
			await server.commit('counter', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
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
			const effWin = effApp.items({ board: 'x1' }).window();
			const unsubIds = effWin.subscribeIds(() => {});
			try {
				await expect.poll(() => effWin.status()).toBe('live');
				const batchCalls: number[] = [];
				setHandleBatch(effWin, (run) => {
					batchCalls.push(1);
					batch(run);
				});
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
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

	it('isolates throwing Solid effects so snapshot ACKs drain and disposal removes client and server subscriptions', async () => {
		const { c, server, publish } = makeSimpleServer();
		const frames: ClientWireFrame[] = [];
		const app = connect(c, {
			transport: recordingHttpTransport(server, { frames }),
			multiTab: false
		});

		let throwOnSnapshot = true;
		let throwOnDispose = false;
		let disposeRoot!: () => void;
		const rawWin = app.items({ board: 'x1' }).window();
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
			// EDGE_CASE: the ACK must still be drained even though the Solid effect throws during batch flush.
			await expect.poll(() => frames.flatMap((f) => (f.t === 'ack' ? f.items : []))).toHaveLength(1);
			expect(app.$client.stats().lastError?.message).toContain('snapshot render failure');

			await publish({ id: 'r2', score: 2, title: 'after-throw' });
			await expect.poll(() => winView.row('r2')()?.title).toBe('after-throw');

			// EDGE_CASE: throwing while the Solid effect is still mounted during window disposal must still remove client and server subs.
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

	it('isolates throwing public subscribeRow listeners so sibling listeners still fire on delta and revocation', async () => {
		const { c, server, publish } = makeSimpleServer();
		const app = connect(c, {
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) }),
			multiTab: false
		});
		const win = app.items({ board: 'x1' }).window();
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

			server.revokeScope(principal.principalId, makeScopeKey('items', { board: 'x1' }));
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

	it('async row decoding batches Solid notifications so two observers never tear', async () => {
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
		const rawWin = app.items({ board: 'x1' }).window();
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
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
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

	it('re-subscribing inside a row listener does not repeat notification within the same change', async () => {
		const { c, server, publish } = makeSimpleServer();
		const app = connect(c, {
			multiTab: false,
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
		});
		const win = app.items({ board: 'x1' }).window();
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
});

describe('Effect subscriptions and codecs', () => {
	it('runs up to 16 checks concurrently, preserves order, isolates denials, and keeps single-sub in caller fiber', async () => {
		class ReqTag extends Context.Service<ReqTag, { readonly caller: number; readonly token: string }>()('ReqTag') {}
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
					encode: (s) => Effect.sleep('5 millis').pipe(Effect.as(s.endsWith(':decoded') ? s.slice(0, -8) : s))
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

describe('Replica ordering and tombstones', () => {
	const openReplicaWindow = (replica: ReplicaStore, subId: string, queryKey = '') =>
		replica.openWindow({ subId, feedName: 'items', scopeKey: 'scope-1', gen: 1, isValue: false, queryKey });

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
		openReplicaWindow(replica, 'w1');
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

	it('prunes tombstones safely on deltas and snapshots while protecting lagging siblings and rejecting stale caches', () => {
		const replica = new ReplicaStore();
		openReplicaWindow(replica, 'w1');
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

		openReplicaWindow(replica, 'w2');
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

		openReplicaWindow(replica, 'w3');
		expect(
			replica.hydrate('w3', 1, { epoch: 'e1', at: seq - 5, items: [], range: {}, next: 'end' })
		).toBeUndefined();
	});

	it('avoids quadratic tombstone scans when watermark is stationary and when catching up incrementally', () => {
		const replica = new ReplicaStore();
		openReplicaWindow(replica, 'live');
		openReplicaWindow(replica, 'lagging');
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

		// PERF: incremental 1-by-1 catch-up on 'lagging' visits O(N) nodes in total (<= count), not O(N^2) (8,002,000).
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

	it('tombstone heap stays bounded under both hot-key replacement and mixed pruning workloads', () => {
		const replica = new ReplicaStore();
		openReplicaWindow(replica, 'live');
		openReplicaWindow(replica, 'lagging');
		replica.applySnapshot('live', 1, { epoch: 'e1', at: 1, items: [], range: {}, next: 'end' });
		replica.applySnapshot('lagging', 1, { epoch: 'e1', at: 1, items: [], range: {}, next: 'end' });

		let seq = 1;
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

		// PERF: after the sibling catches up through all 4,000 distinct removals, only 'hot' remains and the heap is compacted.
		replica.applyDelta('lagging', 1, {
			epoch: 'e1',
			fromExclusive: 1,
			throughInclusive: distinctEnd,
			ops: []
		});
		expect(scope.tombstones.size).toBe(1);

		// PERF: advancing lagging from distinctEnd to seq - 1 must pop ZERO obsolete heap positions (uncompacted, it would pop ~3,999).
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

		replica.applyDelta('lagging', 1, {
			epoch: 'e1',
			fromExclusive: seq - 1,
			throughInclusive: seq,
			ops: []
		});
		expect(scope.tombstones.size).toBe(0);
		expect(scope.prunedThrough).toBe(seq);
	});

	it('preserves sorted order on removal-only deltas without re-sorting or filtering unaffected siblings', () => {
		let sortCalls = 0;
		const replica = new ReplicaStore();
		const config = {
			match: (_query: JsonValue | undefined, row: JsonValue) => isJsonObject(row) && row.active !== false,
			sort: (row: JsonValue) => {
				sortCalls++;
				if (!isJsonObject(row) || typeof row.score !== 'number' || typeof row.id !== 'string') {
					return [0, ''];
				}
				return [row.score, row.id];
			}
		};
		openReplicaWindow(replica, 'w1', 'q1');
		openReplicaWindow(replica, 'w2', 'q2');
		const initial = Array.from({ length: 100 }, (_, i) => ({
			key: `r${i}`,
			rev: 1,
			row: { id: `r${i}`, score: i * 10, active: true }
		}));
		const siblingRows = Array.from({ length: 10 }, (_, i) => ({
			key: `s${i}`,
			rev: 1,
			row: { id: `s${i}`, score: i * 10, active: true }
		}));
		replica.applySnapshot('w1', 1, { epoch: 'e1', at: 1, items: initial, range: {}, next: 'end' }, config);
		replica.applySnapshot('w2', 1, { epoch: 'e1', at: 1, items: siblingRows, range: {}, next: 'end' }, config);
		const siblingIdsBefore = replica.readWindowIds('w2');
		sortCalls = 0;

		replica.applyDelta('w1', 1, {
			epoch: 'e1',
			fromExclusive: 1,
			throughInclusive: 2,
			ops: [
				{ op: 'remove', key: 'r10', rev: 2 },
				{ op: 'remove', key: 'r50', rev: 3 },
				{ op: 'remove', key: 'r90', rev: 4 }
			]
		});
		expect(sortCalls).toBe(0);
		expect(replica.readWindowIds('w2')).toBe(siblingIdsBefore);

		replica.applyDelta('w1', 1, {
			epoch: 'e1',
			fromExclusive: 2,
			throughInclusive: 3,
			ops: [{ op: 'upsert', key: 'r20', rev: 5, row: { id: 'r20', score: 200, active: false } }]
		});
		expect(sortCalls).toBe(0);
		const expected: string[] = [];
		for (const { key } of initial) {
			if (key !== 'r10' && key !== 'r20' && key !== 'r50' && key !== 'r90') {
				expected.push(key);
			}
		}
		expect(replica.readWindowIds('w1')).toEqual(expected);
	});
});

describe('Memory log receipts and adapter', () => {
	const key = (mutationId: string, tenantId = 't1') => ({
		tenantId,
		actorId: 'a1',
		clientNamespace: 'ns1',
		mutationId
	});
	const meta = (now: number) => ({
		contractVersion: 'v1',
		action: 'save',
		paramsHash: 'p',
		inputHash: 'i',
		now
	});

	it('evicts old completed receipts to admit a fitting outcome while preserving existing receipts on impossible outcomes', () => {
		const log = memoryLog();
		const beginReceipt = log.beginReceipt.bind(undefined);
		const finishReceipt = log.finishReceipt.bind(undefined);

		expect(beginReceipt(key('m1'), meta(1))).toEqual({ kind: 'started' });
		finishReceipt(key('m1'), { status: 'committed', output: 'a'.repeat(10_000_000), now: 2 });
		expect(log.getReceipt(key('m1'))?.status).toBe('committed');

		expect(beginReceipt(key('m2'), meta(3))).toEqual({ kind: 'started' });
		finishReceipt(key('m2'), { status: 'committed', output: 'b'.repeat(10_000_000), now: 4 });
		expect(log.getReceipt(key('m1'))).toBeUndefined();
		expect(log.getReceipt(key('m2'))?.status).toBe('committed');

		expect(beginReceipt(key('m3'), meta(5))).toEqual({ kind: 'started' });
		expect(() => finishReceipt(key('m3'), { status: 'committed', output: 'c'.repeat(17_000_000), now: 6 })).toThrow(
			expect.objectContaining({ _tag: 'OutcomeUnknown' })
		);
		expect(log.getReceipt(key('m2'))?.status).toBe('committed');
		expect(log.getReceipt(key('m3'))?.status).toBe('failed');

		const adapter = createMemoryTxLogAdapter();
		expect('_tier' in adapter).toBe(false);
	});

	it('preserves all 100 completed receipts and serializes once when finishReceipt exceeds MAX_RECORD_BYTES or evicts under pressure', () => {
		const log = memoryLog();
		for (let i = 0; i < 100; i++) {
			const tenant = i < 50 ? 't1' : 't2';
			expect(log.beginReceipt(key(`c-${i}`, tenant), meta(i * 2 + 1))).toEqual({ kind: 'started' });
			log.finishReceipt(key(`c-${i}`, tenant), { status: 'committed', output: `ok-${i}`, now: i * 2 + 2 });
		}

		expect(log.beginReceipt(key('m-huge', 't1'), meta(300))).toEqual({ kind: 'started' });
		const stringify = vi.spyOn(JSON, 'stringify');
		try {
			expect(() =>
				log.finishReceipt(key('m-huge', 't1'), {
					status: 'committed',
					output: 'x'.repeat(17_000_000),
					now: 301
				})
			).toThrow(expect.objectContaining({ _tag: 'OutcomeUnknown' }));
			const outputSerializations = stringify.mock.calls.filter(
				([value]) => isJsonObject(value) && 'output' in value
			);
			expect(outputSerializations).toHaveLength(1);
		} finally {
			stringify.mockRestore();
		}

		expect(log.getReceipt(key('m-huge', 't1'))?.status).toBe('failed');
		for (let i = 0; i < 100; i++) {
			const tenant = i < 50 ? 't1' : 't2';
			expect(log.getReceipt(key(`c-${i}`, tenant))?.status).toBe('committed');
		}

		// PERF: evicting multiple completed receipts to admit a valid large output must still serialize that output once.
		const pressured = memoryLog();
		const chunk = 'v'.repeat(400_000);
		for (let i = 0; i < 40; i++) {
			expect(pressured.beginReceipt(key(`p-${i}`), meta(i * 2 + 1))).toEqual({ kind: 'started' });
			pressured.finishReceipt(key(`p-${i}`), { status: 'committed', output: chunk, now: i * 2 + 2 });
		}
		expect(pressured.beginReceipt(key('m-fit'), meta(200))).toEqual({ kind: 'started' });
		const pressureSpy = vi.spyOn(JSON, 'stringify');
		try {
			pressured.finishReceipt(key('m-fit'), {
				status: 'committed',
				output: 'f'.repeat(2_000_000),
				now: 201
			});
			const outputSerializations = pressureSpy.mock.calls.filter(
				([value]) => isJsonObject(value) && 'output' in value
			);
			expect(outputSerializations).toHaveLength(1);
		} finally {
			pressureSpy.mockRestore();
		}
		expect(pressured.getReceipt(key('m-fit'))?.status).toBe('committed');
		expect(pressured.getReceipt(key('p-0'))).toBeUndefined();
		expect(pressured.getReceipt(key('p-39'))?.status).toBe('committed');
	});
});

describe('Pick lens overlays and scope changes', () => {
	it('batches source + pick-lens transitions atomically on rollback and successful commit (even when source delta precedes lens delta)', async () => {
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
					scopes: () => [makeSourceScope(principal.tenantId, 'items', { board: 'x1' })],
					snapshot() {
						const sourceScope = makeSourceScope(principal.tenantId, 'items', { board: 'x1' });
						const items = [];
						for (const { id, title } of rows.values()) {
							items.push({ key: id, rev: 0, sourceScope, row: { id, title } });
						}
						return {
							at: log.head(principal.tenantId),
							items,
							range: {},
							next: 'end'
						};
					}
				}
			},
			{ log, authenticate: () => principal }
		);

		// EDGE_CASE: the source delta and receipt arrive before the delayed lens delta on a successful commit.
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
										// EDGE_CASE: the stream may already be closed, so close() throws and the error is expected.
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
			sourceView = useWindow(() => app.items({ board: 'x1' }).window());
			lensView = useWindow(() => app.summary({ board: 'x1' }).window());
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

			const pending = app.items({ board: 'x1' }).act.rename({ id: 'r1', title: 'new' });
			await expect.poll(() => sourceView.row('r1')()?.title).toBe('new');
			actionGate.resolve();
			await expect(pending).rejects.toMatchObject({ _tag: 'Forbidden' });
			await expect.poll(() => sourceView.row('r1')()?.title).toBe('old');
			expect(pairs).toEqual(['new/new', 'old/old']);

			// EDGE_CASE: the source delta and receipt settle before the lens delta arrives, so the pairs show zero 'new/old' flicker.
			pairs.length = 0;
			rejectNext = false;
			delayLensDelta = true;
			await app.items({ board: 'x1' }).act.rename({ id: 'r1', title: 'committed' });
			await lensDeltaHeld.promise;
			expect(sourceView.row('r1')()?.title).toBe('committed');
			expect(lensView.row('r1')()?.title).toBe('committed');
			releaseLensDelta.resolve();
			await expect.poll(() => app.$client.stats().pendingActions).toBe(0);
			expect(pairs.length).toBeGreaterThanOrEqual(1);
			expect(pairs.every((pair) => pair === 'committed/committed')).toBe(true);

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
				wsSource = useWindow(() => wsApp.items({ board: 'x1' }).window());
				wsLens = useWindow(() => wsApp.summary({ board: 'x1' }).window());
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
				await wsApp.items({ board: 'x1' }).act.rename({ id: 'r1', title: 'ws-committed' });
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

	it('delayed action receipt does not hide authoritative canonicalized or subsequent lens updates', async () => {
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
		const sourceWin = app.items({ board: 'x1' }).window();
		const lensWin = app.summary({ board: 'x1' }).window();
		try {
			await expect.poll(() => sourceWin.status() === 'live' && lensWin.status() === 'live').toBe(true);

			const pending = app.items({ board: 'x1' }).act.rename({ id: 'r1', title: 'first' });
			await receiptHeld.promise;

			// EDGE_CASE: the authoritative delta ('FIRST') with mutationId retires optimistic 'first' before the receipt arrives.
			await expect.poll(() => sourceWin.row('r1')?.title).toBe('FIRST');
			await expect.poll(() => lensWin.row('r1')?.title).toBe('FIRST');

			// EDGE_CASE: a later authoritative update ('second') also appears on source and lens before the receipt.
			const second: Row = { id: 'r1', score: 1, title: 'second' };
			boardRows.get('x1')!.set('r1', second);
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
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

	it('unrelated pick lens does not retain completed mutations for another scope', async () => {
		const { c, boardRows, server } = makePickLensServer({
			boards: {
				A: [{ id: 'ra1', score: 1, title: 'a-0' }],
				B: [{ id: 'row-b', score: 1, title: 'b-0' }]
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

			for (let i = 1; i <= 300; i++) {
				await app.items({ board: 'A' }).act.rename({ id: 'ra1', title: `a-${i}` });
			}
			await expect.poll(() => app.$client.stats().pendingActions).toBe(0);
			expect(sourceA.row('ra1')?.title).toBe('a-300');

			// EDGE_CASE: if any Board A mutation remained in #lensMutations, a later drain would call #notifyLenses()
			// and notify Board B's lens row subscriber. With 0/300 retained, Board B receives 0 spurious notifications.
			let spuriousLensNotifications = 0;
			const unsub = lensB.subscribeRow('row-b', () => {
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

	it('omits picked fields a source row lacks and unpicked fields from a live pick-lens row', async () => {
		const item = defineCodec<{
			readonly id: string;
			readonly title: string;
			readonly note?: string;
			readonly secret: string;
		}>({
			decode: (input) => input,
			encode: (value) => value
		});
		const items = collection('items', { params: paramsCodec, item, key: (row) => row.id, sort: (row) => [row.id] });
		const summary = lens('summary', {
			from: items,
			params: paramsCodec,
			pick: ['title', 'note'],
			globallyUniqueKeys: true
		});
		const c = contract({ items, summary });
		const log = txLog();
		const params = { board: 'x1' };
		const empty = {
			check: () => {},
			snapshot: () => ({ at: log.head(principal.tenantId), items: [], range: {}, next: 'end' })
		};
		const server = serve(
			c,
			{
				items: empty,
				summary: { ...empty, scopes: () => [makeSourceScope(principal.tenantId, 'items', params)] }
			},
			{ log, authenticate: () => principal }
		);
		const app = connect(c, { multiTab: false, transport: recordingHttpTransport(server) });
		const window = app.summary(params).window();
		try {
			await expect.poll(() => window.status()).toBe('live');
			await server.commit('items', { tenantId: principal.tenantId, params }, (emit) => {
				emit.upsert({ id: 'r1', title: 'present', secret: 'hidden' });
			});
			await expect.poll(() => window.row('r1')).toBeDefined();
			expect(window.row('r1')).toStrictEqual({ title: 'present' });
		} finally {
			window.dispose();
			app.$client.dispose();
			server.dispose();
		}
	});

	it('repairing pick lens keeps optimistic overlay until replacement snapshot covers the mutation', async () => {
		const commitGate = gate();
		const lensRepairGate = gate();
		const lensRepairStarted = gate();
		const { c, server } = makePickLensServer({
			boards: { x1: [{ id: 'r1', score: 1, title: 'start' }] },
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
		const sourceWin = app.items({ board: 'x1' }).window();
		const lensWin = app.summary({ board: 'x1' }).window();
		try {
			await expect.poll(() => sourceWin.status() === 'live' && lensWin.status() === 'live').toBe(true);
			expect(lensWin.row('r1')?.title).toBe('start');

			const actPromise = app.items({ board: 'x1' }).act.rename({ id: 'r1', title: 'fresh' });
			await expect.poll(() => sourceWin.row('r1')?.title).toBe('fresh');
			expect(lensWin.row('r1')?.title).toBe('fresh');

			void server.resetScope('summary', { tenantId: principal.tenantId, params: { board: 'x1' } });
			await lensRepairStarted.promise;
			expect(lensWin.status()).toBe('repairing');
			expect(lensWin.row('r1')?.title).toBe('fresh');

			commitGate.resolve();
			await actPromise;
			await expect.poll(() => sourceWin.row('r1')?.title).toBe('FRESH');
			// EDGE_CASE: the repairing lens must keep its optimistic 'fresh' overlay, not drop back to 'start'.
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

	it('pick lens changing source scope from board A to board B releases completed board A mutations (0/300 retained)', async () => {
		v8.setFlagsFromString('--expose_gc');
		// SAFETY: the --expose_gc flag set above makes the new context's `gc` a function.
		const runGc = vm.runInNewContext('gc') as () => void;
		const encodedInputs: WeakRef<object>[] = [];
		let activeBoard = 'board-a';
		const { c, server } = makePickLensServer({
			boards: {
				'board-a': [{ id: 'a1', score: 1, title: 'a-init' }],
				'board-b': [{ id: 'x1', score: 1, title: 'b-init' }]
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

			activeBoard = 'board-b';
			void server.resetScope('summary', { tenantId: principal.tenantId, params: { board: 'shared' } });
			await expect.poll(() => lensWin.status() === 'live' && lensWin.ids().join(',')).toBe('x1');

			for (let i = 0; i < 300; i++) {
				await app.items({ board: 'board-a' }).act.rename({ id: 'a1', title: `edit-${i}` });
			}
			await expect.poll(() => sourceA.row('a1')?.title).toBe('edit-299');
			expect(app.$client.stats().pendingActions).toBe(0);

			// EDGE_CASE: force GC while lensWin is still open; 0 of the 300 board-A mutations may be retained.
			for (let pass = 0; pass < 3; pass++) {
				runGc();
				await new Promise((resolve) => setTimeout(resolve, 10));
			}
			expect(encodedInputs.filter((ref) => ref.deref() !== undefined)).toHaveLength(0);
		} finally {
			sourceA.dispose();
			lensWin.dispose();
			app.$client.dispose();
			server.dispose();
		}
	});
});

describe('Replica coverage across cached windows', () => {
	it('row key "__proto__" with caching enabled allows clean window and client disposal', async () => {
		const { c, server, publish } = makeSimpleServer();
		const cache = countingCache(memoryCacheAdapter());
		const app = connect(c, {
			multiTab: false,
			cache: cache.cache,
			cacheSaveDebounceMs: 5000,
			transport: httpSseTransport(base, { fetch: (i, init) => server.fetch(new Request(i, init)) })
		});
		const win = app.items({ board: 'x1' }).window();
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

	it('guards out-of-range append when wider sibling closes before update', async () => {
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
			const wide = app.items({ board: 'x1' }).window();
			const narrow = app.items({ board: 'x1' }).window({ limit: 1 });
			const narrowExt = app.items({ board: 'x1' }).window({ limit: 1 });
			try {
				await expect
					.poll(() => wide.status() === 'live' && narrow.status() === 'live' && narrowExt.status() === 'live')
					.toBe(true);
				await narrowExt.extend();
				const narrowKey = counted.keys().find((k) => k.includes('[null,1,null]'))!;
				await expect.poll(async () => (await store.load(narrowKey))?.ids).toEqual(['1', '2']);
				narrowExt.dispose();

				backing[1] = { id: '2', score: 2, title: 'r2!' };
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.append({ key: '2', field: 'title', textGen: 0, baseOffset: 2, chunk: '!' });
				});
				await expect.poll(() => wide.row('2')?.title).toBe('r2!');
				wide.dispose();

				backing[0] = { id: '1', score: 1, title: 'first-row-updated' };
				await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
					emit.upsert({ id: '1', score: 1, title: 'first-row-updated' });
				});
				await expect.poll(() => narrow.row('1')?.title).toBe('first-row-updated');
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
				const reopened = app2.items({ board: 'x1' }).window({ limit: 1 });
				try {
					await expect.poll(() => reopened.status()).toBe('live');
					await expect.poll(() => reopened.row('2')?.title).toBe('r2!');
					expect(reopened.row('1')?.title).toBe('first-row-updated');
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

	it('triggers repair and persists cleanly on >256 removals with mismatched pagination', async () => {
		const items = collection('items', {
			params: paramsCodec,
			item: rowCodec,
			key: (r) => r.id,
			sort: (r) => [r.score, r.id]
		});
		const c = contract({ items });
		const log = txLog();
		const backing = new Map<string, { id: string; score: number; title: string }>();
		for (let i = 0; i < 258; i++) {
			const n = i + 1;
			const id = String(n).padStart(3, '0');
			backing.set(id, { id, score: n, title: `row-${id}` });
		}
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
		const hPage = app.items({ board: 'x1' }).window({ limit: 129 });
		const hExt = app.items({ board: 'x1' }).window({ limit: 129 });
		try {
			await expect.poll(() => hPage.status() === 'live' && hExt.status() === 'live').toBe(true);
			await hExt.extend();
			const key = counted.keys()[0]!;
			await expect.poll(async () => (await store.load(key))?.ids.length).toBe(258);
			hExt.dispose();

			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
				for (let n = 2; n <= 258; n++) {
					const id = String(n).padStart(3, '0');
					backing.delete(id);
					emit.remove(id);
				}
			});
			backing.set('001', { id: '001', score: 1, title: 'updated-001' });
			await server.commit('items', { tenantId: principal.tenantId, params: { board: 'x1' } }, (emit) => {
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

	it('server-capped collection without client limit never resurrects deleted rows on extended-vs-capped merge', async () => {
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
					const backing = new Map<string, Row>();
					for (let i = 0; i < 101; i++) {
						const n = i + 1;
						const id = String(n).padStart(3, '0');
						backing.set(id, { id, score: n, title: `row-${id}` });
					}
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
									channelName: `capped-merge-${kind}-${String(immediate)}`,
									port: bus.createTabPort('tab-a'),
									locks: bus.locks
								}
							: false,
						transport: makeTransport(),
						cache: counted.cache,
						cacheSaveDebounceMs: immediate ? 5000 : 10
					});
					const h1 = app.items({ board: 'x1' }).window();
					let h2: ReturnType<ReturnType<typeof app.items>['window']> | undefined;
					try {
						await expect.poll(() => h1.status()).toBe('live');
						await h1.extend();
						expect(h1.ids().length).toBe(101);
						await expect.poll(() => counted.keys().length > 0).toBe(true);
						const key = counted.keys()[0]!;
						await expect.poll(async () => (await store.load(key))?.ids.length).toBe(101);

						h2 = app.items({ board: 'x1' }).window();
						await expect.poll(() => h2!.status()).toBe('live');
						await h2.refresh();
						await expect.poll(async () => (await store.load(key))?.ids.length).toBe(100);
						h2.dispose();

						backing.delete('001');
						await server.commit(
							'items',
							{ tenantId: principal.tenantId, params: { board: 'x1' } },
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
										channelName: `capped-merge-reopen-${kind}-${String(immediate)}`,
										port: bus2.createTabPort('tab-reopen'),
										locks: bus2.locks
									}
								: false,
							transport: makeTransport(),
							cache: store,
							cacheSaveDebounceMs: 10
						});
						const reopened = app2.items({ board: 'x1' }).window();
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
});
