import { Context, DateTime, Deferred, Effect, Exit, Fiber, Schema, Stream } from 'effect';
import { createMemo, createRoot } from 'solid-js';
import { describe, expect, it, vi } from 'vite-plus/test';

import { connect, httpSseTransport } from '../../src/client/core.ts';
import {
	connectEffect,
	effectClientCodecAdapter,
	eventsStream,
	rowStream,
	scoped,
	windowIdsStream
} from '../../src/client/effect.ts';
import { useEvents, useValue, useWindow } from '../../src/client/solid.ts';
import { ACTOR_FEED_NAME, collection, contract, defineCodec, events, lens, value } from '../../src/contract/index.ts';
import type { CodecAdapter } from '../../src/contract/index.ts';
import {
	decodeWithEffect,
	effectCodecAdapter,
	encodeWithEffect,
	serveEffect,
	serveEffectScoped
} from '../../src/server/effect.ts';
import type { EffectSyncServer, ServerImplEffect } from '../../src/server/effect.ts';
import {
	createMemoryTxLogAdapter,
	makeScopeKey,
	makeSourceScope,
	memoryLog,
	serve,
	txLog
} from '../../src/server/index.ts';
import type { TxLogStorageAdapter } from '../../src/server/index.ts';
import {
	decodeDeltaBody,
	decodeServerFrame,
	encodeWireFrame,
	parseWireLine,
	PROTOCOL_VERSION,
	syncError
} from '../../src/shared/index.ts';
import type { ClientWireFrame, DeltaBody, DeltaOp, JsonValue, ServerWireFrame } from '../../src/shared/index.ts';

// EDGE_CASE: Node resolves Solid's nonreactive SSR entry by default. Both imports must use the same real reactive entry.
vi.mock('solid-js', () => vi.importActual('solid-js/dist/solid.js'));

const base = 'http://sync.test/sync';
const principal = { tenantId: 'tenant', principalId: 'reader', actorId: 'reader', authSession: 'session' };
const params = { board: 'main' };
const board = Schema.Struct({ board: Schema.String });
const notice = events('notices', { params: board, event: Schema.String });
const textRow = Schema.Struct({ id: Schema.String, text: Schema.String });
const noticeScope = makeSourceScope(principal.tenantId, 'notices', params);

function post(path: string, body: JsonValue, signal?: AbortSignal): Request {
	return new Request(base + path, { method: 'POST', body: JSON.stringify(body), signal });
}

function wireResponse(raw: string): ServerWireFrame {
	const decoded = decodeServerFrame(raw);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

async function observeTaskDeltas(
	server: Pick<EffectSyncServer<typeof effectContract.feeds>, 'attachWebSocket'>,
	epoch: string,
	observe: (delta: DeltaBody) => void
) {
	const socket = server.attachWebSocket(
		{
			send(raw) {
				const line = parseWireLine(typeof raw === 'string' ? raw : new TextDecoder().decode(raw));
				if (line.kind === 'coalesced') {
					const body = decodeDeltaBody(line.bodyJson);
					if (!body.ok) {
						throw body.error;
					}
					observe(body.value);
				}
			},
			close() {}
		},
		principal
	);
	const send = (frame: ClientWireFrame) => socket.onMessage(encodeWireFrame(frame));
	await send({
		t: 'hello',
		v: PROTOCOL_VERSION,
		contractVersion: effectContract.version,
		clientId: 'observer',
		term: 1
	});
	await send({ t: 'sub', add: [{ subId: 'tasks', gen: 1, feed: 'tasks', params, epoch, at: 0 }] });
}

class TenantClock extends Context.Service<TenantClock, { now: DateTime.Utc; caller?: number }>()('TenantClock') {}

class QuotaExceeded extends Schema.TaggedError<QuotaExceeded>()('QuotaExceeded', { limit: Schema.Number }) {}

const timestamp = Schema.DateTimeUtcFromString;
const taskRow = Schema.Struct({ id: Schema.String, due: timestamp });
const tasks = collection('tasks', {
	params: board,
	item: taskRow,
	key: (row) => row.id,
	sort: (row) => [row.id],
	actions: (action) => ({
		schedule: action({
			input: taskRow,
			output: timestamp,
			error: Schema.toCodecJson(QuotaExceeded),
			outcome: timestamp
		})
	})
});
const agenda = lens('agenda', { from: tasks, params: board, pick: ['id'] });
const effectContract = contract({ tasks, agenda, notices: notice });
const startupTime = DateTime.makeUnsafe('2026-01-01T00:00:00Z');
const requestTime = DateTime.makeUnsafe('2026-01-02T00:00:00Z');
const due = DateTime.makeUnsafe('2026-01-03T00:00:00Z');

function effectFixture(log = txLog()) {
	const calls: { step: string; fiber: number; caller: number | undefined; now: DateTime.Utc }[] = [];
	const clock = (step: string) =>
		Effect.gen(function* () {
			const { now, caller } = yield* TenantClock;
			calls.push({ step, fiber: yield* Effect.fiberId, caller, now });
			return now;
		});
	const rows = new Map([['r1', { id: 'r1', due: startupTime }]]);
	const impl = {
		tasks: {
			check: () => Effect.asVoid(clock('check')),
			snapshot: () =>
				Effect.map(clock('snapshot'), () => ({
					at: log.head(principal.tenantId),
					items: [...rows.values()],
					range: {},
					next: 'end'
				})),
			actions: {
				schedule: {
					check: ({ input }) =>
						Effect.flatMap(clock('actionCheck'), () =>
							input.id === 'over-quota' ? Effect.fail(new QuotaExceeded({ limit: 3 })) : Effect.void
						),
					commit: ({ input, emit }) =>
						Effect.map(clock('commit'), (now) => {
							rows.set(input.id, input);
							emit.upsert(input);
							return { output: now, jobId: 'job-' + input.id };
						}),
					status: () => Effect.map(clock('status'), (now) => ({ status: 'done', outcome: now }))
				}
			}
		},
		agenda: {
			check: () => Effect.asVoid(clock('lensCheck')),
			scopes: () => Effect.map(clock('scopes'), () => [makeSourceScope(principal.tenantId, 'tasks', params)]),
			snapshot: () => Effect.succeed({ at: log.head(principal.tenantId), items: [], range: {}, next: 'end' })
		},
		notices: { check: () => Effect.void }
	} satisfies ServerImplEffect<typeof effectContract.feeds, TenantClock>;
	const options = { log, authenticate: () => Effect.succeed(principal) };
	return { log, calls, impl, options };
}

function effectClient(server: { handleRequestEffect(request: Request): Effect.Effect<Response> }) {
	return connectEffect(effectContract, {
		multiTab: false,
		transport: httpSseTransport(base, {
			fetch(input, init) {
				const request = new Request(input, init);
				return Effect.runPromise(
					Effect.flatMap(Effect.fiberId, (caller) =>
						Effect.provideService(server.handleRequestEffect(request), TenantClock, {
							now: requestTime,
							caller
						})
					),
					{ signal: request.signal }
				);
			}
		})
	});
}

describe('native Effect server and client', () => {
	it('runs handlers in the caller fiber and round-trips Effect codecs and typed action errors', async () => {
		const { calls, impl, options } = effectFixture();
		const startup = serveEffectScoped(effectContract, impl, options);
		const { server, window } = await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const server = yield* startup;
					const app = effectClient(server);
					yield* scoped(() => app.$client);
					const bound = app.tasks(params);
					const window = yield* scoped(() => bound.window({ limit: 2 }));
					yield* Effect.promise(() => expect.poll(() => window.row('r1')?.due).toEqual(startupTime));
					const agendaWindow = yield* scoped(() => app.agenda(params).window());
					yield* Effect.promise(() => expect.poll(() => agendaWindow.status()).toBe('live'));

					const job = yield* bound.act.schedule({ id: 'r2', due });
					expect(job.output).toEqual(requestTime);
					expect(job.jobId).toBe('job-r2');
					expect(yield* job.outcome).toEqual(requestTime);
					yield* Effect.promise(() => expect.poll(() => window.row('r2')?.due).toEqual(due));

					const rejection = yield* bound.act.schedule({ id: 'over-quota', due }).pipe(
						Effect.catchTag('QuotaExceeded', (error) => {
							expect(error).toBeInstanceOf(QuotaExceeded);
							const limit: number = error.limit;
							return Effect.succeed(limit);
						})
					);
					expect(rejection).toBe(3);
					return { server, window };
				})
			).pipe(Effect.provideService(TenantClock, { now: startupTime }))
		);
		expect(window.status()).toBe('idle');
		expect(calls.map(({ step }) => step)).toEqual(
			expect.arrayContaining(['check', 'snapshot', 'lensCheck', 'scopes', 'actionCheck', 'commit', 'status'])
		);
		for (const { fiber, caller, now } of calls) {
			expect(fiber).toBe(caller);
			expect(now).toEqual(requestTime);
		}
		expect((await Effect.runPromise(server.handleRequestEffect(post('/tasks', { params })))).status).toBe(503);
	});

	it.each([
		{ driver: 'Effect schema', native: true, promise: false },
		{ driver: 'Promise Standard Schema', native: false, promise: true },
		{ driver: 'Effect Standard Schema', native: false, promise: false }
	] as const)('replays filtered snapshots with $driver', async ({ native, promise }) => {
		function asyncStandard<S extends Parameters<typeof Schema.toStandardSchemaV1>[0]>(schema: S) {
			const standard = Schema.toStandardSchemaV1(schema)['~standard'];
			return {
				'~standard': {
					...standard,
					async validate(value: JsonValue) {
						return standard.validate(value);
					}
				}
			};
		}
		const item = Schema.Struct({ id: Schema.String, text: Schema.String, due: timestamp });
		const parameters = native ? board : asyncStandard(board);
		const rowCodec = native ? item : asyncStandard(item);
		const query = native ? timestamp : asyncStandard(timestamp);
		const filtered = collection<'filtered', typeof parameters, typeof rowCodec, typeof query>('filtered', {
			params: parameters,
			item: rowCodec,
			key: (row) => row.id,
			query,
			match: (cut, row) => row.text === 'match' && DateTime.toEpochMillis(row.due) >= DateTime.toEpochMillis(cut)
		});
		const definition = contract({ filtered });
		const log = memoryLog();
		const late = DateTime.formatIso(due);
		const snapshot = () => {
			log.append({
				tenantId: principal.tenantId,
				feedName: filtered.name,
				scopeKey: makeScopeKey(filtered.name, params),
				sourceScope: makeSourceScope(principal.tenantId, filtered.name, params),
				ops: [
					{ op: 'upsert', key: 'leaves', row: { id: 'leaves', text: 'match', due: late }, rev: 1 },
					{
						op: 'append',
						key: 'leaves',
						field: 'text',
						textGen: 1,
						baseOffset: 5,
						chunk: ' no longer',
						rev: 2
					},
					{ op: 'upsert', key: 'stays', row: { id: 'stays', text: 'match', due: late }, rev: 3 },
					{
						op: 'upsert',
						key: 'early',
						row: { id: 'early', text: 'match', due: DateTime.formatIso(startupTime) },
						rev: 4
					},
					{ op: 'upsert', key: 'excluded', row: { id: 'excluded', text: 'other', due: late }, rev: 5 }
				],
				now: Date.now()
			});
			return { at: 0, items: [], range: {}, next: 'end' };
		};
		const request = post('/filtered', { params, query: DateTime.formatIso(requestTime) });
		const check = async (response: Response) => {
			expect(response.status).toBe(200);
			expect(wireResponse(await response.text())).toMatchObject({
				ok: true,
				at: 1,
				data: { items: [{ key: 'stays', rev: 3, row: { id: 'stays', text: 'match', due: late } }] }
			});
		};
		if (promise) {
			using server = serve(
				definition,
				{ filtered: { check() {}, actions: {}, snapshot } },
				{ log, authenticate: () => principal }
			);
			await check(await server.fetch(request));
		} else {
			await Effect.runPromise(
				Effect.scoped(
					Effect.gen(function* () {
						const server = yield* serveEffectScoped(
							definition,
							{
								filtered: {
									check: () => Effect.void,
									actions: {},
									snapshot: ({ query }) =>
										DateTime.toEpochMillis(query) === DateTime.toEpochMillis(due)
											? Effect.fail(syncError('Forbidden', 'Query denied'))
											: Effect.sync(snapshot)
								}
							},
							{ log, authenticate: () => Effect.succeed(principal) }
						);
						yield* Effect.promise(async () => {
							for (let i = 0; i < (native ? 2 : 0); i++) {
								const denied = await server.fetch(post('/filtered', { params, query: late }));
								expect(denied.status).toBe(403);
								expect(wireResponse(await denied.text())).toMatchObject({
									ok: false,
									error: { _tag: 'Forbidden', message: 'Query denied' }
								});
								expect(log.head(principal.tenantId)).toBe(0);
							}
							await check(await server.fetch(request));
						});
					})
				)
			);
		}
	});

	it('commits through the Effect transaction and preserves the caller fiber across an adapter retry', async () => {
		const tx = createMemoryTxLogAdapter();
		const key = {
			tenantId: principal.tenantId,
			actorId: principal.actorId,
			clientNamespace: 'writer',
			mutationId: 'transaction'
		};
		const outer = createMemoryTxLogAdapter({ epoch: tx.epoch });
		const discarded = createMemoryTxLogAdapter({ epoch: tx.epoch });
		let opened = 0;
		let active = false;
		const adapter: TxLogStorageAdapter = {
			...outer,
			async withTransaction(work) {
				opened++;
				active = true;
				try {
					if (opened === 1) {
						await work(discarded);
						expect(tx.getReceipt(key)).toBeUndefined();
					}
					const result = await work(tx);
					expect(tx.getReceipt(key)).toMatchObject({ status: 'committed', at: 1, jobId: 'job-r2' });
					expect(tx.head(principal.tenantId)).toBe(1);
					return result;
				} finally {
					active = false;
				}
			}
		};
		const { calls, impl, options } = effectFixture(txLog(adapter));
		const schedule = impl.tasks.actions.schedule;
		const server = Effect.runSync(
			serveEffect(
				effectContract,
				{
					...impl,
					tasks: {
						...impl.tasks,
						actions: {
							schedule: {
								...schedule,
								commit: (ctx) =>
									Effect.suspend(() => {
										expect(active).toBe(true);
										expect([tx, discarded]).toContain(ctx.transaction);
										return schedule.commit(ctx);
									})
							}
						}
					}
				},
				options
			).pipe(Effect.provideService(TenantClock, { now: startupTime }))
		);
		const write = () =>
			Effect.runPromise(
				Effect.flatMap(Effect.fiberId, (caller) =>
					server
						.handleRequestEffect(
							post('/tasks/actions/schedule', {
								params,
								input: { id: 'r2', due: DateTime.formatIso(due) },
								mutationId: key.mutationId,
								clientNamespace: key.clientNamespace,
								attempt: 1
							})
						)
						.pipe(Effect.provideService(TenantClock, { now: requestTime, caller }))
				)
			);
		try {
			const response = await write();
			expect(response.status).toBe(200);
			const committed = wireResponse(await response.text());
			expect(committed).toMatchObject({
				ok: true,
				at: 1,
				data: { jobId: 'job-r2', output: DateTime.formatIso(requestTime) }
			});
			expect((await write()).status).toBe(200);
			expect(opened).toBe(2);
			expect(outer.getReceipt(key)).toBeUndefined();
			const commits = calls.filter(({ step }) => step === 'commit');
			expect(commits).toHaveLength(2);
			for (const { fiber, caller } of commits) {
				expect(fiber).toBe(caller);
			}
		} finally {
			await Effect.runPromise(server.dispose());
		}
	});

	it.each([undefined, true])('honors check ordering with speculativeRead=%s', async (speculativeRead) => {
		const checked = Deferred.makeUnsafe<void>();
		const { impl, options } = effectFixture();
		const steps: string[] = [];
		const handlers = {
			...impl,
			tasks: {
				...impl.tasks,
				check: () =>
					Effect.sync(() => {
						steps.push('check');
					}).pipe(
						Effect.andThen(Deferred.await(checked)),
						Effect.andThen(Effect.fail(syncError('Forbidden', 'Access denied')))
					),
				snapshot: () =>
					Effect.sync(() => {
						steps.push('snapshot');
					}).pipe(Effect.andThen(impl.tasks.snapshot()))
			}
		};
		const implementation = { ...handlers, tasks: { ...handlers.tasks, speculativeRead } };
		const server = Effect.runSync(
			serveEffect(effectContract, implementation, options).pipe(
				Effect.provideService(TenantClock, { now: startupTime })
			)
		);
		const reading = Effect.runFork(server.handleRequestEffect(post('/tasks', { params })));
		try {
			await expect.poll(() => steps).toEqual(speculativeRead ? ['check', 'snapshot'] : ['check']);
		} finally {
			await Effect.runPromise(Deferred.succeed(checked, undefined));
			await Effect.runPromise(server.dispose());
		}
		expect((await Effect.runPromise(Fiber.join(reading))).status).toBe(403);
		expect(steps).toEqual(speculativeRead ? ['check', 'snapshot'] : ['check']);
	});

	it('interrupts snapshot IO but completes an in-flight commit and persists its receipt', async () => {
		const { impl, log, options } = effectFixture();
		const continueCommit = Deferred.makeUnsafe<void>();
		const continueRead = Deferred.makeUnsafe<void>();
		const phases: string[] = [];
		const note = (phase: string) =>
			Effect.sync(() => {
				phases.push(phase);
			});
		const server = Effect.runSync(
			serveEffect(
				effectContract,
				{
					...impl,
					tasks: {
						...impl.tasks,
						snapshot: () =>
							Effect.gen(function* () {
								yield* note('reading');
								yield* Deferred.await(continueRead);
								yield* note('read completed');
								return { at: 0, items: [], range: {}, next: 'end' };
							}).pipe(Effect.onInterrupt(() => note('read interrupted'))),
						actions: {
							schedule: {
								...impl.tasks.actions.schedule,
								commit: (ctx) =>
									note('committing').pipe(
										Effect.andThen(Deferred.await(continueCommit)),
										Effect.andThen(impl.tasks.actions.schedule.commit(ctx)),
										Effect.tap(() => note('commit completed'))
									)
							}
						}
					}
				},
				options
			).pipe(Effect.provideService(TenantClock, { now: startupTime }))
		);
		const publications: { delta: DeltaBody; fiber: number | undefined }[] = [];
		const abort = new AbortController();
		const receiptKey = {
			tenantId: principal.tenantId,
			actorId: principal.actorId,
			mutationId: 'mutation-1',
			clientNamespace: 'client'
		};
		const action = {
			reqId: 'action-1',
			mutationId: receiptKey.mutationId,
			clientNamespace: receiptKey.clientNamespace,
			params,
			input: { id: 'r2', due: DateTime.formatIso(due) },
			attempt: 1
		};
		const readingAbort = new AbortController();
		const read = Effect.runFork(server.handleRequestEffect(post('/tasks', { params }, readingAbort.signal)));
		try {
			await observeTaskDeltas(server, log.epoch, (delta) =>
				publications.push({ delta, fiber: Fiber.getCurrent()?.id })
			);
			await expect.poll(() => phases).toEqual(['reading']);
			readingAbort.abort();
			expect(Exit.hasInterrupts(await Effect.runPromise(Fiber.await(read)))).toBe(true);
			expect(phases).toEqual(['reading', 'read interrupted']);

			const cancelled = await Effect.runPromise(
				server.handleRequestEffect(post('/tasks', { params }, readingAbort.signal))
			);
			expect(cancelled.status).toBe(499);
			expect(phases).toEqual(['reading', 'read interrupted']);
			const commit = Effect.runFork(
				server.handleRequestEffect(post('/tasks/actions/schedule', action, abort.signal))
			);
			await expect.poll(() => phases.at(-1)).toBe('committing');
			expect(log.getReceipt(receiptKey)?.status).toBe('in_flight');
			abort.abort();
			expect(commit.pollUnsafe()).toBeUndefined();
			await Effect.runPromise(Deferred.succeed(continueCommit, undefined));
			expect(Exit.hasInterrupts(await Effect.runPromise(Fiber.await(commit)))).toBe(true);
			expect(phases.at(-1)).toBe('commit completed');
			expect(log.getReceipt(receiptKey)).toMatchObject({ status: 'committed', jobId: 'job-r2', at: 1 });
			await expect
				.poll(() => publications)
				.toMatchObject([
					{ delta: { throughInclusive: 1, ops: [{ op: 'upsert', key: 'r2' }] }, fiber: expect.any(Number) }
				]);
			expect(publications[0]?.fiber).not.toBe(commit.id);
			const replay = await Effect.runPromise(server.handleRequestEffect(post('/tasks/actions/schedule', action)));
			expect(wireResponse(await replay.text())).toMatchObject({
				t: 'res',
				ok: true,
				at: 1,
				data: { jobId: 'job-r2', output: DateTime.formatIso(startupTime) }
			});
			expect(publications).toHaveLength(1);
			expect(phases.filter((phase) => phase === 'committing')).toHaveLength(1);
		} finally {
			await Effect.runPromise(
				Effect.all([
					Deferred.succeed(continueRead, undefined),
					Deferred.succeed(continueCommit, undefined),
					server.dispose()
				])
			);
		}
	});

	it('interrupts client reads and reference-counts cancellable job waiters', async () => {
		const { impl, options } = effectFixture();
		const server = Effect.runSync(
			serveEffect(effectContract, impl, options).pipe(Effect.provideService(TenantClock, { now: startupTime }))
		);
		const active: AbortSignal[] = [];
		let block = false;
		const app = connectEffect(effectContract, {
			transport: httpSseTransport(base, {
				fetch(input, init) {
					const request = new Request(input, init);
					if (block && new URL(request.url).pathname.includes('/tasks')) {
						active.push(request.signal);
						return new Promise((_, reject) => {
							request.signal.addEventListener('abort', () => reject(request.signal.reason), {
								once: true
							});
						});
					}
					return Effect.runPromise(
						server
							.handleRequestEffect(request)
							.pipe(Effect.provideService(TenantClock, { now: requestTime })),
						{ signal: request.signal }
					);
				}
			})
		});
		using _client = app.$client;
		const bound = app.tasks(params);
		using window = bound.window();
		try {
			await expect.poll(() => window.status()).toBe('live');
			block = true;
			const read = Effect.runFork(window.refresh());
			await expect.poll(() => active.length).toBe(1);
			await Effect.runPromise(Fiber.interrupt(read));
			expect(active[0]?.aborted).toBe(true);

			const first = Effect.runFork(bound.job.schedule('pending'));
			const second = Effect.runFork(bound.job.schedule('pending'));
			await expect.poll(() => active.length).toBe(2);
			await Effect.runPromise(Fiber.interrupt(first));
			expect(active[1]?.aborted).toBe(false);
			await Effect.runPromise(Fiber.interrupt(second));
			expect(active[1]?.aborted).toBe(true);
		} finally {
			app.$client.dispose();
			await Effect.runPromise(server.dispose());
		}
	});

	it('scopes lazy windows and interrupts live ID, row and event streams independently', async () => {
		const { impl, options } = effectFixture();
		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const server = yield* serveEffectScoped(effectContract, impl, options);
					const app = effectClient(server);
					yield* scoped(() => app.$client);
					const bound = app.tasks(params);
					const open = vi.fn(() => bound.window({ limit: 4 }));
					const acquire = scoped(open);
					expect(open).not.toHaveBeenCalled();
					const window = yield* Effect.scoped(
						Effect.gen(function* () {
							const window = yield* acquire;
							yield* Effect.promise(() => expect.poll(() => window.status()).toBe('live'));
							expect((yield* server.stats()).router.subscriptions).toBe(1);
							const ids: (readonly string[])[] = [];
							const rows: (DateTime.Utc | undefined)[] = [];
							const notices: string[] = [];
							const readIds = vi.fn(window.ids);
							const readRow = vi.fn(window.row);
							const collect = <A>(stream: Stream.Stream<A>, record: (value: A) => void) =>
								Effect.forkScoped(
									Stream.runForEach(stream, (value) => Effect.sync(() => record(value)))
								);
							const fibers = [
								yield* collect(windowIdsStream({ ...window, ids: readIds }), (value) =>
									ids.push(value)
								),
								yield* collect(rowStream({ ...window, row: readRow }, 'r1'), (value) =>
									rows.push(value?.due)
								),
								yield* collect(
									eventsStream<string>((emit) => app.notices(params).on(emit)),
									(value) => notices.push(value)
								)
							];

							yield* Effect.promise(() => expect.poll(() => ids.at(-1)).toEqual(['r1']));
							yield* Effect.promise(() => expect.poll(() => rows.at(-1)).toEqual(startupTime));
							yield* Effect.promise(() =>
								expect.poll(() => Effect.runSync(server.stats()).router.subscriptions).toBe(2)
							);
							yield* bound.act.schedule({ id: 'r1', due });
							yield* bound.act.schedule({ id: 'r2', due });
							yield* server.publish('notices', noticeScope, 'live');
							yield* Effect.promise(() =>
								expect
									.poll(() => [ids.at(-1), rows.at(-1), notices])
									.toEqual([['r1', 'r2'], due, ['live']])
							);

							yield* Fiber.interruptAll(fibers);
							yield* Effect.promise(() =>
								expect
									.poll(() => Effect.runSync(server.stats()).router)
									.toMatchObject({ subscriptions: 2, actorKeys: 1 })
							);
							readIds.mockClear();
							readRow.mockClear();
							yield* bound.act.schedule({ id: 'r1', due: requestTime });
							yield* bound.act.schedule({ id: 'r3', due });
							yield* server.publish('notices', noticeScope, 'after interruption');
							yield* Effect.promise(() =>
								expect
									.poll(() => [window.ids(), window.row('r1')?.due])
									.toEqual([['r1', 'r2', 'r3'], requestTime])
							);
							expect(readIds).not.toHaveBeenCalled();
							expect(readRow).not.toHaveBeenCalled();
							expect(notices).toEqual(['live']);
							return window;
						})
					);
					expect(open).toHaveBeenCalledOnce();
					expect(window.status()).toBe('idle');
					expect(app.$client.isConnected()).toBe(true);
					yield* Effect.promise(() =>
						expect
							.poll(() => Effect.runSync(server.stats()).router)
							.toMatchObject({ subscriptions: 1, actorKeys: 1 })
					);
				})
			).pipe(Effect.provideService(TenantClock, { now: startupTime }))
		);
	});
});

// EDGE_CASE: type-only assertions; this function must not run.
export function effectTypeAssertions(app: ReturnType<typeof effectClient>) {
	const { impl, options } = effectFixture();
	// @ts-expect-error Durable outcomes require a transactional log.
	serveEffect(effectContract, impl, { ...options, log: memoryLog() });
	// @ts-expect-error The startup Effect requires TenantClock.
	void Effect.runPromise(serveEffect(effectContract, impl, options));
	// @ts-expect-error Lenses are read-only.
	return app.agenda(params).act;
}

const attachment = collection('attachments', { params: board, item: textRow, key: (row) => row.id });
const articles = collection('articles', {
	params: board,
	item: textRow,
	key: (row) => row.id,
	sort: (row) => [row.id],
	meta: Schema.Number,
	attached: { refs: attachment }
});
const settings = value('settings', {
	params: Schema.Struct({ board: Schema.NonEmptyString }),
	item: Schema.String,
	actions: (action) => ({
		setTitle: action({ input: Schema.String, output: Schema.String, apply: (tx, title) => tx.put(title) })
	})
});
const solidContract = contract({ articles, settings, notices: notice });
const articleScope = makeScopeKey(articles.name, params);
const articleSource = makeSourceScope(principal.tenantId, articles.name, params);

it('normalizes Effect codec failures and uses a custom adapter on server requests', async () => {
	const denied = syncError('Forbidden', 'Reserved title');
	const title = defineCodec<string>({
		decode: (wire) => wire.trim(),
		encode: async (value) => value.toUpperCase()
	});
	const adapter: CodecAdapter = {
		compile(schema) {
			const codec = effectCodecAdapter.compile(schema);
			return {
				decode(wire) {
					if (wire === 'bad') {
						return Promise.reject(Error('Rejected input'));
					}
					if (wire === 'reserved') {
						throw denied;
					}
					return codec.decode(wire);
				},
				encode: codec.encode
			};
		}
	};
	const date = DateTime.formatIso(due);
	const compiled = effectCodecAdapter.compile(timestamp);
	expect(await compiled.decode(date)).toEqual(due);
	expect(await compiled.encode(due)).toBe(date);
	await expect(Effect.runPromise(decodeWithEffect(timestamp, 42))).rejects.toMatchObject({ _tag: 'Validation' });
	expect(Effect.runSync(decodeWithEffect(title, ' hello ', adapter))).toBe('hello');
	expect(await Effect.runPromise(encodeWithEffect(title, 'hello', adapter))).toBe('HELLO');
	await expect(Effect.runPromise(decodeWithEffect(title, 'bad', adapter))).rejects.toMatchObject({
		_tag: 'Validation',
		message: 'Rejected input'
	});
	await expect(Effect.runPromise(decodeWithEffect(title, 'reserved', adapter))).rejects.toBe(denied);
	const nonJson = defineCodec<number>({ decode: (wire) => wire, encode: () => NaN });
	await expect(Effect.runPromise(encodeWithEffect(nonJson, 1, adapter))).rejects.toMatchObject({
		_tag: 'Protocol',
		message: 'Codec produced a non-JSON value'
	});

	const greeting = value('greeting', { params: title, item: title });
	const server = Effect.runSync(
		serveEffect(
			contract({ greeting }),
			{
				greeting: {
					check: () => Effect.void,
					actions: {},
					snapshot: ({ params }) => Effect.succeed({ at: 0, item: params })
				}
			},
			{ codecs: adapter, log: memoryLog(), authenticate: () => Effect.succeed(principal) }
		)
	);
	try {
		const response = await server.fetch(post('/greeting', { params: ' hello ' }));
		expect(wireResponse(await response.text())).toMatchObject({
			ok: true,
			data: { items: [{ key: '$value', row: 'HELLO' }] }
		});
		const invalid = await server.fetch(post('/greeting', { params: 'bad' }));
		expect(invalid.status).toBe(400);
		expect(wireResponse(await invalid.text())).toMatchObject({ ok: false, error: { _tag: 'Validation' } });
	} finally {
		await Effect.runPromise(server.dispose());
	}
});

it('rolls back Effect commit and adapter failures and releases the pending mutation slot', async () => {
	const storage = createMemoryTxLogAdapter();
	const jobId = 'schedule-job';
	const getJob = (adapter: TxLogStorageAdapter) => adapter.getJob(principal.tenantId, jobId);
	const journal = () =>
		storage.replay(principal.tenantId, 'tasks', makeScopeKey('tasks', params), storage.epoch, 0, Date.now());
	const deltas: DeltaBody[] = [];
	const receiptKey = (mutationId: string) => ({
		tenantId: principal.tenantId,
		actorId: principal.actorId,
		clientNamespace: 'writer',
		mutationId
	});
	const staged = vi.fn((tx: TxLogStorageAdapter, mutationId: string) => ({
		head: tx.head(principal.tenantId),
		receipt: tx.getReceipt(receiptKey(mutationId)),
		job: getJob(tx)
	}));
	let mode: 'typed' | 'rejected' | 'persistence' | 'success' = 'typed';
	const adapter: TxLogStorageAdapter = {
		...storage,
		async withTransaction(work) {
			const staging = mode === 'success' ? storage : createMemoryTxLogAdapter({ epoch: storage.epoch });
			const tx: TxLogStorageAdapter =
				mode === 'persistence'
					? {
							...staging,
							append() {
								throw Error('Journal unavailable');
							}
						}
					: staging;
			const result = await work(tx);
			if (mode === 'rejected') {
				staged(staging, mode);
				throw Error('Transaction rejected');
			}
			return result;
		}
	};
	const { impl, options } = effectFixture(txLog(adapter));
	const schedule = impl.tasks.actions.schedule;
	const commit = vi.fn((ctx: Parameters<typeof schedule.commit>[0]) => {
		return Effect.suspend(() => {
			ctx.emit.upsert(ctx.input);
			return mode === 'typed'
				? Effect.fail(new QuotaExceeded({ limit: 3 }))
				: Effect.succeed({ output: startupTime, jobId });
		});
	});
	const server = Effect.runSync(
		serveEffect(
			effectContract,
			{
				...impl,
				tasks: { ...impl.tasks, actions: { schedule: { ...schedule, commit } } }
			},
			{ ...options, limits: { maxPendingWritesPerPrincipal: 1 } }
		).pipe(Effect.provideService(TenantClock, { now: startupTime }))
	);
	const write = async (mutationId: string) =>
		wireResponse(
			await (
				await server.fetch(
					post('/tasks/actions/schedule', {
						params,
						input: { id: mutationId, due: DateTime.formatIso(due) },
						clientNamespace: receiptKey(mutationId).clientNamespace,
						mutationId,
						attempt: 1
					})
				)
			).text()
		);
	try {
		await observeTaskDeltas(server, storage.epoch, (delta) => deltas.push(delta));
		for (const [failure, error] of [
			['typed', 'Conflict'],
			['rejected', 'Unavailable'],
			['persistence', 'OutcomeUnknown']
		] as const) {
			mode = failure;
			const result = await write(failure);
			expect(result).toMatchObject({ ok: false, error: { _tag: error } });
			if (failure === 'typed') {
				expect(result).toMatchObject({ actionError: { _tag: 'QuotaExceeded', limit: 3 } });
			}
			if (failure === 'persistence') {
				expect(result).toMatchObject({ outcomeUnknown: true });
			}
			expect(storage.getReceipt(receiptKey(failure))).toBeUndefined();
			expect(getJob(storage)).toBeUndefined();
			expect(journal()).toMatchObject({ ok: true, head: 0, entries: [] });
			expect(deltas).toEqual([]);
		}
		expect(staged).toHaveBeenCalledOnce();
		expect(staged.mock.results[0]?.value).toMatchObject({
			head: 1,
			receipt: { status: 'committed', at: 1 },
			job: { jobId, status: 'pending', action: 'schedule' }
		});
		mode = 'success';
		expect(await write(mode)).toMatchObject({ ok: true, at: 1 });
		expect(storage.getReceipt(receiptKey(mode))).toMatchObject({ status: 'committed', at: 1 });
		expect(getJob(storage)).toMatchObject({ jobId, status: 'pending', action: 'schedule' });
		expect(journal()).toMatchObject({
			ok: true,
			head: 1,
			entries: [{ seq: 1, ops: [{ op: 'upsert', key: 'success' }] }]
		});
		await expect
			.poll(() => deltas)
			.toMatchObject([{ throughInclusive: 1, ops: [{ op: 'upsert', key: 'success' }] }]);
		expect(commit).toHaveBeenCalledTimes(4);
	} finally {
		await Effect.runPromise(server.dispose());
	}
});

it('runs Effect WebSocket actions, lens replay and HTTP control against the same session', async () => {
	const { impl, options } = effectFixture();
	const started = gate();
	const interrupted = vi.fn();
	const server = Effect.runSync(
		serveEffect(
			effectContract,
			{
				...impl,
				tasks: {
					...impl.tasks,
					snapshot(ctx) {
						if (ctx.params.board !== 'held') {
							return impl.tasks.snapshot();
						}
						return Effect.sync(started.resolve).pipe(
							Effect.andThen(Effect.never),
							Effect.onInterrupt(() => Effect.sync(interrupted))
						);
					}
				},
				agenda: {
					...impl.agenda,
					snapshot: () => Effect.succeed({ at: 0, items: [], range: {}, next: 'end' })
				}
			},
			{ ...options, limits: { defaultCredit: 0, heartbeatMs: 20 } }
		).pipe(Effect.provideService(TenantClock, { now: startupTime }))
	);
	const frames: ServerWireFrame[] = [];
	const deltas: DeltaBody[] = [];
	const close = vi.fn();
	const socket = server.attachWebSocket(
		{
			send(data) {
				const line = parseWireLine(typeof data === 'string' ? data : new TextDecoder().decode(data));
				if (line.kind === 'frame') {
					frames.push(wireResponse(line.raw));
				} else {
					const body = decodeDeltaBody(line.bodyJson);
					if (!body.ok) {
						throw body.error;
					}
					deltas.push(body.value);
				}
			},
			close
		},
		principal
	);
	const send = (frame: ClientWireFrame) => socket.onMessage(encodeWireFrame(frame));
	const projectedKey = JSON.stringify([makeSourceScope(principal.tenantId, 'tasks', params), 'r2']);
	const target = { subId: 'agenda', gen: 1 };
	const path = '/control?sessionId=' + socket.connId + '&term=1';
	const abort = new AbortController();
	try {
		await send({
			t: 'hello',
			v: PROTOCOL_VERSION,
			contractVersion: effectContract.version,
			clientId: 'effect-peer',
			term: 1
		});
		await send({
			t: 'sub',
			add: [
				{ ...target, feed: 'agenda', params },
				{ subId: 'actor', gen: 1, feed: ACTOR_FEED_NAME, params: null }
			]
		});
		expect(frames.at(-1)).toMatchObject({
			t: 'subResult',
			results: [
				{ ...target, status: 'snapshot_required' },
				{ subId: 'actor', status: 'resumed' }
			]
		});
		await send({ t: 'req', op: 'snapshot', reqId: 'cut', feed: 'agenda', params, ...target });
		expect(frames.at(-1)).toMatchObject({ t: 'res', ok: true, reqId: 'cut', at: 0 });
		const action = {
			t: 'req',
			op: 'action',
			reqId: 'write',
			feed: 'tasks',
			action: 'schedule',
			params,
			input: { id: 'r2', due: DateTime.formatIso(due) },
			mutationId: 'ws-write',
			clientNamespace: 'effect-peer',
			attempt: 1
		} as const;
		await send(action);
		expect(frames.at(-1)).toMatchObject({ ok: true, reqId: 'write', at: 1, data: { jobId: 'job-r2' } });
		expect(deltas).toEqual([]);
		expect((await server.fetch(post(path, { t: 'ack', items: [{ ...target, seq: 0 }] }))).status).toBe(200);
		expect(deltas).toEqual([]);
		expect(
			(
				await server.fetch(
					post(path, {
						t: 'credit',
						items: [
							{ ...target, add: 1 },
							{ subId: 'actor', gen: 1, add: 1 }
						]
					})
				)
			).status
		).toBe(200);
		expect(deltas).toMatchObject([
			{ fromExclusive: 0, throughInclusive: 1, ops: [{ op: 'upsert', key: projectedKey, row: { id: 'r2' } }] }
		]);
		const replay = await server.fetch(post('/agenda', { params }));
		expect(wireResponse(await replay.text())).toMatchObject({
			ok: true,
			at: 1,
			data: { items: [{ key: projectedKey, row: { id: 'r2' } }] }
		});
		const denied = await server.fetch(post('/notices', { params }));
		expect(denied.status).toBe(404);
		expect(wireResponse(await denied.text())).toMatchObject({ ok: false, error: { _tag: 'NotFound' } });
		const blocked = server.fetch(post('/tasks', { params: { board: 'held' } }, abort.signal));
		await started.promise;
		abort.abort();
		expect((await blocked).status).toBe(499);
		expect(interrupted).toHaveBeenCalledOnce();
		await Effect.runPromise(server.publishActor(principal.tenantId, principal.actorId, 'actor message'));
		expect(frames.at(-1)).toMatchObject({ t: 'event', subId: 'actor', payload: 'actor message' });
		await Effect.runPromise(server.revokeScope(principal.principalId, makeScopeKey('agenda', params)));
		expect(frames.at(-1)).toMatchObject({ t: 'revoked', ...target });
		expect((await Effect.runPromise(server.stats())).router).toMatchObject({ connections: 1, subscriptions: 1 });
		await Effect.runPromise(server.startHeartbeat());
		await expect.poll(() => frames.at(-1)?.t).toBe('ping');
		await Effect.runPromise(server.stopHeartbeat());
	} finally {
		abort.abort();
		await Effect.runPromise(server.dispose());
	}
	expect(close).toHaveBeenCalledOnce();
});

function appendUnannouncedTitle(log: ReturnType<typeof memoryLog>, title: string) {
	log.append({
		tenantId: principal.tenantId,
		feedName: 'settings',
		scopeKey: makeScopeKey('settings', params),
		sourceScope: makeSourceScope(principal.tenantId, 'settings', params),
		ops: [{ op: 'upsert', key: '$value', row: title, rev: 1 }],
		now: Date.now()
	});
}

it('refreshes a plain Effect value and returns non-durable action results and validation failures', async () => {
	const log = memoryLog();
	const definition = contract({ settings });
	let title = 'initial';
	const commit = vi.fn((input: string) => input.trim());
	const server = Effect.runSync(
		serveEffect(
			definition,
			{
				settings: {
					check: () => Effect.void,
					snapshot: () => Effect.succeed({ at: log.head(principal.tenantId), item: title }),
					actions: {
						setTitle: {
							check: () => Effect.void,
							commit: ({ input, emit }) =>
								Effect.sync(() => {
									title = commit(input);
									emit.set(title);
									return title;
								})
						}
					}
				}
			},
			{ log, authenticate: () => Effect.succeed(principal) }
		)
	);
	const app = connectEffect(definition, {
		multiTab: false,
		transport: httpSseTransport(base, { fetch: (input, init) => server.fetch(new Request(input, init)) })
	});
	try {
		const bound = app.settings(params);
		using handle = bound.open();
		await expect.poll(handle.value).toBe('initial');
		title = 'refreshed';
		appendUnannouncedTitle(log, title);
		await Effect.runPromise(handle.refresh());
		expect(handle.value()).toBe('refreshed');
		expect(await Effect.runPromise(bound.act.setTitle(' revised '))).toBe('revised');
		await expect(Effect.runPromise(app.settings({ board: '' }).act.setTitle('invalid'))).rejects.toMatchObject({
			_tag: 'Validation'
		});
		expect(commit).toHaveBeenCalledOnce();
		const missing = await server.fetch(
			new Request(base + '/settings/jobs/setTitle/unknown?params=' + encodeURIComponent(JSON.stringify(params)))
		);
		expect(missing.status).toBe(404);
		expect(wireResponse(await missing.text())).toMatchObject({ ok: false, error: { _tag: 'NotFound' } });
	} finally {
		app.$client.dispose();
		await Effect.runPromise(server.dispose());
	}
});

function gate() {
	let resolve!: () => void;
	const promise = new Promise<void>((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

function publishArticles(server: { kernel: ReturnType<typeof serve>['kernel'] }, ops: readonly DeltaOp[]) {
	return server.kernel.publishCommit({
		tenantId: principal.tenantId,
		feedName: articles.name,
		scopeKey: articleScope,
		sourceScope: articleSource,
		ops,
		now: Date.now()
	});
}

describe('Solid reactive ownership', () => {
	it('releases row and attachment observers when their consuming owner closes', () => {
		let text = 'initial';
		const subscribeRow = vi.fn<(listener: () => void) => void>();
		const subscribeAttached = vi.fn<(listener: () => void) => void>();
		const stopRow = vi.fn();
		const stopAttached = vi.fn();
		const stopIds = vi.fn();
		const close = vi.fn();
		const root = createRoot((dispose) => {
			const window = useWindow<string, number, { refs: typeof attachment }>(() => ({
				ids: () => ['r1'],
				row: () => text,
				attached: () => ({ id: 'a1', text }),
				status: () => 'live',
				dataState: () => 'live',
				error: () => undefined,
				meta: () => 1,
				hasMore: () => false,
				extend: async () => {},
				refresh: async () => {},
				subscribeIds: () => stopIds,
				subscribeRow: (_id, listener) => {
					subscribeRow(listener);
					return stopRow;
				},
				subscribeAttached: (_kind, _id, listener) => {
					subscribeAttached(listener);
					return stopAttached;
				},
				dispose: close,
				[Symbol.dispose]: close
			}));
			const disposeRow = createRoot((stop) => {
				return { stop, row: window.row('r1'), attached: window.attached('refs', 'a1') };
			});
			return { dispose, disposeRow, window };
		});
		try {
			const readRow = root.window.row('r1');
			const readAttached = root.window.attached('refs', 'a1');
			expect(subscribeRow).toHaveBeenCalledTimes(1);
			expect(subscribeAttached).toHaveBeenCalledTimes(1);
			expect([readRow(), readAttached()?.text]).toEqual(['initial', 'initial']);
			text = 'current';
			expect([readRow(), readAttached()?.text]).toEqual(['current', 'current']);
			expect([root.disposeRow.row(), root.disposeRow.attached()?.text]).toEqual(['initial', 'initial']);
			subscribeRow.mock.lastCall?.[0]();
			subscribeAttached.mock.lastCall?.[0]();
			expect([root.disposeRow.row(), root.disposeRow.attached()?.text]).toEqual(['current', 'current']);
			root.disposeRow.stop();
			expect(stopRow).toHaveBeenCalledOnce();
			expect(stopAttached).toHaveBeenCalledOnce();
			expect(stopIds).not.toHaveBeenCalled();
			expect(close).not.toHaveBeenCalled();
		} finally {
			root.disposeRow.stop();
			root.dispose();
		}
		expect(stopIds).toHaveBeenCalledOnce();
		expect(close).toHaveBeenCalledOnce();
	});

	it('streams 50 appends without rerunning the unaffected row or ID effects, and cleans up the root', async () => {
		const log = memoryLog();
		const releaseTitle = gate();
		const incomingTitle = gate();
		const original = 'original';
		let title = original;
		let reference = 'reference';
		using server = serve(
			solidContract,
			{
				articles: {
					check() {},
					snapshot({ after }) {
						const extended = after !== undefined;
						return {
							at: log.head(principal.tenantId),
							items: extended
								? [{ id: 'r3', text: 'third' }]
								: [
										{ id: 'r1', text: '' },
										{ id: 'r2', text: 'untouched' }
									],
							attached: { refs: [{ id: 'a1', text: extended ? 'updated reference' : reference }] },
							meta: extended ? 3 : 2,
							range: extended ? { from: ['r2'], fromInclusive: false } : { to: ['r2'] },
							bound: extended ? undefined : ['r2'],
							next: extended ? 'end' : 'r2'
						};
					},
					actions: {}
				},
				settings: {
					check() {},
					snapshot: () => ({ at: log.head(principal.tenantId), item: title }),
					actions: {
						setTitle: {
							check() {},
							async commit({ input, emit }) {
								incomingTitle.resolve();
								await releaseTitle.promise;
								title = input.trim();
								emit.set(title);
								return title;
							}
						}
					}
				},
				notices: { check() {} }
			},
			{ log, authenticate: () => principal, codecs: effectClientCodecAdapter }
		);
		const app = connect(solidContract, {
			multiTab: false,
			codecs: effectClientCodecAdapter,
			transport: httpSseTransport(base, { fetch: (input, init) => server.fetch(new Request(input, init)) })
		});
		using client = app.$client;
		const { window, setting, seen, dispose } = createRoot((dispose) => {
			const window = useWindow(() => app.articles(params).window({ limit: 2 }));
			const setting = useValue(() => app.settings(params).open());
			const seen = {
				ids: vi.fn(),
				first: vi.fn(),
				second: vi.fn(),
				attached: vi.fn(),
				page: vi.fn(),
				title: vi.fn(),
				event: vi.fn()
			};
			useEvents(() => app.notices(params).on(seen.event));
			createMemo(() => seen.ids(window.ids()));
			const firstRow = window.row('r1');
			const secondRow = window.row('r2');
			const firstAttached = window.attached('refs', 'a1');
			createMemo(() => seen.first(firstRow()?.text));
			createMemo(() => seen.second(secondRow()?.text));
			createMemo(() => seen.attached(firstAttached()?.text));
			createMemo(() => seen.page(window.meta(), window.status(), window.hasMore()));
			createMemo(() => seen.title(setting.value(), setting.status()));
			return { window, setting, seen, dispose };
		});
		try {
			await expect.poll(() => seen.page.mock.lastCall).toEqual([2, 'live', true]);
			expect(seen.page).toHaveBeenCalledWith(undefined, 'loading', false);
			expect(seen.ids).toHaveBeenLastCalledWith(['r1', 'r2']);
			expect(seen.first).toHaveBeenLastCalledWith('');
			expect(seen.second).toHaveBeenLastCalledWith('untouched');
			expect(seen.attached).toHaveBeenLastCalledWith('reference');
			await expect.poll(() => seen.title.mock.lastCall).toEqual([original, 'live']);
			await expect.poll(() => server.stats().router.subscriptions).toBe(3);

			seen.ids.mockClear();
			seen.first.mockClear();
			seen.second.mockClear();
			for (let index = 0; index < 50; index++) {
				publishArticles(server, [
					{
						op: 'append',
						key: 'r1',
						field: 'text',
						baseOffset: index,
						textGen: 1,
						chunk: 'x',
						rev: index + 1
					}
				]);
			}
			await expect.poll(() => seen.first.mock.lastCall).toEqual(['x'.repeat(50)]);
			expect(seen.first.mock.calls.map(([text]) => text)).toEqual(
				Array.from({ length: 50 }, (_, index) => 'x'.repeat(index + 1))
			);
			expect(seen.second).not.toHaveBeenCalled();
			expect(seen.ids).not.toHaveBeenCalled();

			await window.extend();
			await expect.poll(() => seen.ids.mock.lastCall).toEqual([['r1', 'r2', 'r3']]);
			expect(seen.page).toHaveBeenLastCalledWith(3, 'live', false);
			expect(seen.attached).toHaveBeenLastCalledWith('updated reference');

			const mutation = app.settings(params).act.setTitle(' revised ');
			mutation.catch(() => {});
			await incomingTitle.promise;
			expect(title).toBe(original);
			expect(setting.value()).toBe(' revised ');
			expect(seen.title).toHaveBeenLastCalledWith(' revised ', 'live');
			releaseTitle.resolve();
			expect(await mutation).toBe('revised');
			await expect.poll(() => seen.title.mock.lastCall).toEqual(['revised', 'live']);
			await server.publish('notices', noticeScope, 'while live');
			await expect.poll(() => seen.event.mock.lastCall?.[0]).toBe('while live');

			reference = 'refreshed reference';
			title = 'refreshed title';
			appendUnannouncedTitle(log, title);
			await window.refresh();
			await setting.refresh();
			expect(seen.attached).toHaveBeenLastCalledWith(reference);
			expect(seen.title).toHaveBeenLastCalledWith(title, 'live');

			dispose();
			await expect.poll(() => server.stats().router.subscriptions).toBe(0);
			expect(client.stats().windows).toBe(0);
			await server.publish('notices', noticeScope, 'after disposal');
			expect(seen.event).toHaveBeenCalledTimes(1);
		} finally {
			releaseTitle.resolve();
			dispose();
		}
	});

	it('supports lenses on Promise serve() with effectCodecAdapter', async () => {
		const source = collection('source', {
			params: board,
			item: textRow,
			key: (row) => row.id,
			sort: (row) => [row.id]
		});
		const summarySchema = Schema.Struct({ id: Schema.String, upper: Schema.String });
		const pickedLens = lens('picked', {
			from: source,
			params: board,
			pick: ['id', 'text']
		});
		const mappedLens = lens('mapped', {
			from: source,
			params: board,
			item: summarySchema,
			map: (row) => ({ id: row.id, upper: row.text.toUpperCase() })
		});
		const c = contract({ source, pickedLens, mappedLens });
		const sourceScope = makeSourceScope(principal.tenantId, source.name, params);
		const rows = new Map<string, { id: string; text: string }>([['r1', { id: 'r1', text: 'hello' }]]);
		const server = serve(
			c,
			{
				source: {
					check: () => {},
					snapshot: () => ({ at: 0, items: [...rows.values()], range: {}, next: 'end' }),
					actions: {}
				},
				pickedLens: {
					check: () => {},
					scopes: () => [sourceScope],
					snapshot: () => ({
						at: 0,
						items: Array.from(rows.values(), (row) => ({
							key: JSON.stringify([sourceScope, row.id]),
							rev: 0,
							row,
							sourceScope
						}))
					})
				},
				mappedLens: {
					check: () => {},
					scopes: () => [sourceScope],
					snapshot: () => ({
						at: 0,
						items: Array.from(rows.values(), (row) => ({
							key: JSON.stringify([sourceScope, row.id]),
							rev: 0,
							row: { id: row.id, upper: row.text.toUpperCase() },
							sourceScope
						}))
					})
				}
			},
			{ log: memoryLog(), codecs: effectCodecAdapter, authenticate: () => principal }
		);
		const app = connect(c, {
			multiTab: false,
			codecs: effectClientCodecAdapter,
			transport: httpSseTransport(base, { fetch: (input, init) => server.fetch(new Request(input, init)) })
		});
		const pickedWin = app.pickedLens(params).window();
		const mappedWin = app.mappedLens(params).window();
		try {
			await expect.poll(() => pickedWin.status() === 'live' && mappedWin.status() === 'live').toBe(true);
			const key = JSON.stringify([sourceScope, 'r1']);
			expect(pickedWin.row(key)).toEqual({ id: 'r1', text: 'hello' });
			expect(mappedWin.row(key)).toEqual({ id: 'r1', upper: 'HELLO' });

			rows.set('r1', { id: 'r1', text: 'world' });
			await server.commit('source', { tenantId: principal.tenantId, params }, (emit) => {
				emit.upsert({ id: 'r1', text: 'world' });
			});
			await expect.poll(() => pickedWin.row(key)?.text).toBe('world');
			await expect.poll(() => mappedWin.row(key)?.upper).toBe('WORLD');
		} finally {
			pickedWin.dispose();
			mappedWin.dispose();
			app.$client.dispose();
			server.dispose();
		}
	});

	it('rejects unbounded JSON depth and overflow numbers on HTTP POST', async () => {
		const source = collection('source', {
			params: board,
			item: textRow,
			key: (row) => row.id
		});
		using server = serve(
			contract({ source }),
			{
				source: {
					check: () => {},
					snapshot: () => ({ at: 0, items: [], range: {}, next: 'end' }),
					actions: {}
				}
			},
			{ log: memoryLog(), codecs: effectCodecAdapter, authenticate: () => principal }
		);
		const deepBody = `{"params":${'['.repeat(129)}1${']'.repeat(129)}}`;
		const deepRes = await server.fetch(new Request(`${base}/source`, { method: 'POST', body: deepBody }));
		expect(deepRes.status).toBe(400);
		const overflowRes = await server.fetch(
			new Request(`${base}/source`, { method: 'POST', body: '{"params":1e309}' })
		);
		expect(overflowRes.status).toBe(400);
	});

	it.each(['promise', 'effect'] as const)(
		'bounds async %s batch encoding concurrency to 16 in order with zero partial commits on failure',
		async (driver) => {
			type Row = { readonly id: string; readonly order: number };
			const count = 40;
			const limit = 16;
			let inFlight = 0;
			let peak = 0;
			let started = 0;
			let failId: string | undefined;
			let syncThrowId: string | undefined;
			let syncTail = false;
			const pending: { readonly id: string; readonly release: (reject?: boolean) => void }[] = [];
			const asyncRow = defineCodec<Row, Row>({
				decode: (wire) => wire,
				encode(row) {
					started++;
					if (row.id === syncThrowId) {
						throw new Error(`sync encode failed for ${row.id}`);
					}
					if (syncTail && row.order > 0) {
						return row;
					}
					inFlight++;
					peak = Math.max(peak, inFlight);
					return new Promise<Row>((resolve, reject) => {
						pending.push({
							id: row.id,
							release(forceReject = false) {
								inFlight--;
								if (forceReject || row.id === failId) {
									reject(new Error(`encode failed for ${row.id}`));
								} else {
									resolve(row);
								}
							}
						});
					});
				}
			});
			const plainParams = defineCodec<{ readonly board: string }>({ decode: (w) => w, encode: (v) => v });
			const countInput = defineCodec<number>({ decode: (w) => w, encode: (v) => v });
			const batch = collection('batch', {
				params: plainParams,
				item: asyncRow,
				key: (row) => row.id,
				actions: (action) => ({ bulk: action({ input: countInput }) })
			});
			const log = memoryLog();
			const emitRows = (emit: { upsert(row: Row): void }, prefix: string, total: number) => {
				for (let i = 0; i < total; i++) {
					emit.upsert({ id: `${prefix}-${i}`, order: i });
				}
			};
			const createDriver = () => {
				if (driver === 'promise') {
					const s = serve(
						contract({ batch }),
						{
							batch: {
								check: () => {},
								snapshot: () => ({ at: 0, items: [], range: {}, next: 'end' }),
								actions: { bulk: { commit: ({ input, emit }) => emitRows(emit, 'row', input) } }
							}
						},
						{ log, authenticate: () => principal }
					);
					return {
						fetch: s.fetch,
						commit: () =>
							s.commit('batch', { tenantId: principal.tenantId, params }, (emit) =>
								emitRows(emit, 'commit', count)
							),
						dispose: s.dispose
					};
				}
				const s = Effect.runSync(
					serveEffect(
						contract({ batch }),
						{
							batch: {
								check: () => Effect.void,
								snapshot: () => Effect.succeed({ at: 0, items: [], range: {}, next: 'end' }),
								actions: {
									bulk: {
										commit: ({ input, emit }) => Effect.sync(() => emitRows(emit, 'row', input))
									}
								}
							}
						},
						{ log, authenticate: () => Effect.succeed(principal) }
					)
				);
				return {
					fetch: s.fetch,
					commit: () =>
						Effect.runPromise(
							s.commit('batch', { tenantId: principal.tenantId, params }, (emit) =>
								emitRows(emit, 'commit', count)
							)
						),
					dispose: () => Effect.runSync(s.dispose())
				};
			};
			const target = createDriver();
			const postBulk = (mutationId: string) =>
				target.fetch(
					post('/batch/actions/bulk', { params, input: count, mutationId, attempt: 1, clientNamespace: 'ns' })
				);
			const replayKeys = (from: number) => {
				const r = log.replay(
					principal.tenantId,
					batch.name,
					makeScopeKey(batch.name, params),
					log.epoch,
					from,
					Date.now()
				);
				return r.ok ? r.entries[0]?.ops.map((op) => ('key' in op ? op.key : '')) : undefined;
			};
			const reset = () => {
				peak = started = 0;
				failId = syncThrowId = undefined;
				syncTail = false;
			};
			const runBounded = async <T>(work: Promise<T>): Promise<T> => {
				await expect.poll(() => pending.length).toBe(limit);
				expect([peak, started]).toEqual([limit, limit]);
				for (const item of pending.splice(0, 8)) {
					item.release();
				}
				await expect.poll(() => pending.length).toBe(limit);
				while (started < count || pending.length > 0) {
					for (const item of pending.splice(0)) {
						item.release();
					}
					await Promise.resolve();
				}
				return work;
			};
			try {
				expect((await runBounded(postBulk('m-concurrent'))).status).toBe(200);
				expect([peak, inFlight]).toEqual([limit, 0]);
				expect(replayKeys(0)).toEqual(Array.from({ length: count }, (_, i) => `row-${i}`));

				reset();
				await runBounded(target.commit());
				expect([peak, log.head(principal.tenantId)]).toEqual([limit, 2]);
				expect(replayKeys(1)).toEqual(Array.from({ length: count }, (_, i) => `commit-${i}`));

				reset();
				failId = 'row-5';
				const failed = postBulk('m-fail');
				await expect.poll(() => pending.length).toBe(limit);
				pending
					.splice(
						pending.findIndex((item) => item.id === failId),
						1
					)[0]!
					.release();
				await Promise.resolve();
				for (const item of pending.splice(0)) {
					item.release();
				}
				expect(await (await failed).json()).toMatchObject({ ok: false, error: { _tag: 'OutcomeUnknown' } });
				expect([started, inFlight, log.head(principal.tenantId)]).toEqual([limit, 0, 2]);

				reset();
				syncTail = true;
				syncThrowId = 'row-5';
				const syncFailed = postBulk('m-sync-fail');
				await expect.poll(() => pending.length).toBe(1);
				pending.splice(0)[0]!.release(true);
				expect(await (await syncFailed).json()).toMatchObject({ ok: false, error: { _tag: 'OutcomeUnknown' } });
				expect([inFlight, log.head(principal.tenantId)]).toEqual([0, 2]);
			} finally {
				for (const item of pending.splice(0)) {
					item.release();
				}
				target.dispose();
			}
		}
	);
});
