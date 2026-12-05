import { Context, DateTime, Deferred, Effect, Exit, Fiber, Schema, Stream } from 'effect';
import { createEffect, createRoot } from 'solid-js';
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
import { collection, contract, events, lens, value } from '../../src/contract/index.ts';
import { serveEffect, serveEffectScoped } from '../../src/server/effect.ts';
import type { ServerImplEffect } from '../../src/server/effect.ts';
import {
	createMemoryTxLogAdapter,
	createNodeSseSink,
	createWsSink,
	sendChunkedSnapshot,
	makeScopeKey,
	makeSourceScope,
	memoryLog,
	serve,
	txLog
} from '../../src/server/index.ts';
import type { NodeSseResponseLike, TxLogStorageAdapter, WebSocketLike } from '../../src/server/index.ts';
import { decodeServerFrame, syncError } from '../../src/shared/index.ts';
import type { DeltaOp, JsonValue, ServerWireFrame } from '../../src/shared/index.ts';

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
					yield* scoped(() => app.agenda(params).window());
					yield* Effect.promise(() => expect.poll(() => window.row('r1')?.due).toEqual(startupTime));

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
			expect.arrayContaining(['check', 'snapshot', 'scopes', 'actionCheck', 'commit', 'status'])
		);
		for (const { fiber, caller, now } of calls) {
			expect(fiber).toBe(caller);
			expect(now).toEqual(requestTime);
		}
		expect((await Effect.runPromise(server.handleRequestEffect(post('/tasks', { params })))).status).toBe(503);
	});

	it('replays a filtered snapshot with decoded Effect-schema queries and rows', async () => {
		const filtered = collection('filtered', {
			params: board,
			item: taskRow,
			key: (row) => row.id,
			query: timestamp,
			match: (cut, row) => DateTime.toEpochMillis(row.due) >= DateTime.toEpochMillis(cut)
		});
		const log = memoryLog();
		const scopeKey = makeScopeKey(filtered.name, params);
		const server = Effect.runSync(
			serveEffect(
				contract({ filtered }),
				{
					filtered: {
						actions: {},
						check: () => Effect.void,
						snapshot: () =>
							Effect.sync(() => {
								log.append({
									tenantId: principal.tenantId,
									feedName: filtered.name,
									scopeKey,
									sourceScope: makeSourceScope(principal.tenantId, filtered.name, params),
									ops: [
										{
											op: 'upsert',
											key: 'early',
											rev: 1,
											row: { id: 'early', due: DateTime.formatIso(startupTime) }
										},
										{
											op: 'upsert',
											key: 'late',
											rev: 1,
											row: { id: 'late', due: DateTime.formatIso(due) }
										}
									],
									now: Date.now()
								});
								return { at: 0, items: [], range: {}, next: 'end' };
							})
					}
				},
				{ log, authenticate: () => Effect.succeed(principal) }
			)
		);
		try {
			const response = await server.fetch(post('/filtered', { params, query: DateTime.formatIso(requestTime) }));
			expect(response.status).toBe(200);
			expect(wireResponse(await response.text())).toMatchObject({
				ok: true,
				at: 1,
				data: { items: [{ key: 'late', rev: 1, row: { id: 'late', due: DateTime.formatIso(due) } }] }
			});
		} finally {
			await Effect.runPromise(server.dispose());
		}
	});

	it.each(['Promise', 'Effect'] as const)(
		'replays filtered snapshots with async Standard Schema in the %s driver',
		async (driver) => {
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
			const filtered = collection('filtered', {
				params: asyncStandard(board),
				item: asyncStandard(textRow),
				key: (row) => row.id,
				query: asyncStandard(Schema.String),
				match: (query, row) => row.text === query
			});
			const definition = contract({ filtered });
			const log = memoryLog();
			const snapshot = () => {
				log.append({
					tenantId: principal.tenantId,
					feedName: filtered.name,
					scopeKey: makeScopeKey(filtered.name, params),
					sourceScope: makeSourceScope(principal.tenantId, filtered.name, params),
					ops: [
						{ op: 'upsert', key: 'leaves', row: { id: 'leaves', text: 'match' }, rev: 1 },
						{
							op: 'append',
							key: 'leaves',
							field: 'text',
							textGen: 1,
							baseOffset: 5,
							chunk: ' no longer',
							rev: 2
						},
						{ op: 'upsert', key: 'stays', row: { id: 'stays', text: 'match' }, rev: 3 },
						{ op: 'upsert', key: 'excluded', row: { id: 'excluded', text: 'other' }, rev: 4 }
					],
					now: Date.now()
				});
				return { at: 0, items: [], range: {}, next: 'end' };
			};
			const request = post('/filtered', { params, query: 'match' });
			const check = async (response: Response) => {
				expect(response.status).toBe(200);
				expect(wireResponse(await response.text())).toMatchObject({
					ok: true,
					at: 1,
					data: { items: [{ key: 'stays', rev: 3, row: { id: 'stays', text: 'match' } }] }
				});
			};
			if (driver === 'Promise') {
				using server = serve(
					definition,
					{ filtered: { check() {}, actions: {}, snapshot } },
					{
						log,
						authenticate: () => principal
					}
				);
				await check(await server.fetch(request));
			} else {
				const server = Effect.runSync(
					serveEffect(
						definition,
						{
							filtered: { check: () => Effect.void, actions: {}, snapshot: () => Effect.sync(snapshot) }
						},
						{ log, authenticate: () => Effect.succeed(principal) }
					)
				);
				try {
					await check(await server.fetch(request));
				} finally {
					await Effect.runPromise(server.dispose());
				}
			}
		}
	);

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

	it('acquires a window lazily and releases it while the client is still open', async () => {
		const { impl, options } = effectFixture();
		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const server = yield* serveEffectScoped(effectContract, impl, options);
					const app = effectClient(server);
					yield* scoped(() => app.$client);
					const open = vi.fn(() => app.tasks(params).window({ limit: 2 }));
					const acquire = scoped(open);
					expect(open).not.toHaveBeenCalled();
					const window = yield* Effect.scoped(
						Effect.gen(function* () {
							const handle = yield* acquire;
							yield* Effect.promise(() => expect.poll(() => handle.status()).toBe('live'));
							expect(server.kernel.stats().router.subscriptions).toBe(1);
							return handle;
						})
					);
					expect(open).toHaveBeenCalledTimes(1);
					expect(window.status()).toBe('idle');
					expect(app.$client.isConnected()).toBe(true);
					yield* Effect.promise(() => expect.poll(() => server.kernel.stats().router.subscriptions).toBe(0));
				})
			).pipe(Effect.provideService(TenantClock, { now: startupTime }))
		);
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
		const broadcastDelta = server.kernel.router.broadcastDelta.bind(server.kernel.router);
		const publicationFibers: (number | undefined)[] = [];
		vi.spyOn(server.kernel.router, 'broadcastDelta').mockImplementation((input) => {
			publicationFibers.push(Fiber.getCurrent()?.id);
			return broadcastDelta(input);
		});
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
			const replay = await Effect.runPromise(server.handleRequestEffect(post('/tasks/actions/schedule', action)));
			expect(wireResponse(await replay.text())).toMatchObject({
				t: 'res',
				ok: true,
				at: 1,
				data: { jobId: 'job-r2', output: DateTime.formatIso(startupTime) }
			});
			await expect.poll(() => publicationFibers).toEqual([expect.any(Number)]);
			expect(publicationFibers[0]).not.toBe(commit.id);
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

	it('streams live IDs, rows and events and releases their listeners on interruption', async () => {
		const { impl, options } = effectFixture();
		const server = Effect.runSync(
			serveEffect(effectContract, impl, options).pipe(Effect.provideService(TenantClock, { now: startupTime }))
		);
		const app = effectClient(server);
		const bound = app.tasks(params);
		using window = bound.window();
		const ids: (readonly string[])[] = [];
		const rows: (DateTime.Utc | undefined)[] = [];
		const notices: string[] = [];
		const readIds = vi.fn(window.ids);
		const readRow = vi.fn(window.row);
		const fibers = [
			Effect.runFork(
				Stream.runForEach(windowIdsStream({ ...window, ids: readIds }), (value) =>
					Effect.sync(() => {
						ids.push(value);
					})
				)
			),
			Effect.runFork(
				Stream.runForEach(rowStream({ ...window, row: readRow }, 'r1'), (value) =>
					Effect.sync(() => {
						rows.push(value?.due);
					})
				)
			),
			Effect.runFork(
				Stream.runForEach(
					eventsStream<string>((emit) => app.notices(params).on(emit)),
					(value) =>
						Effect.sync(() => {
							notices.push(value);
						})
				)
			)
		];
		try {
			await expect.poll(() => ids.at(-1)).toEqual(['r1']);
			await expect.poll(() => rows.at(-1)).toEqual(startupTime);
			await expect.poll(() => server.kernel.stats().router.subscriptions).toBe(2);
			await Effect.runPromise(bound.act.schedule({ id: 'r1', due }));
			await Effect.runPromise(bound.act.schedule({ id: 'r2', due }));
			await Effect.runPromise(server.publish('notices', noticeScope, 'live'));
			await expect.poll(() => [ids.at(-1), rows.at(-1), notices]).toEqual([['r1', 'r2'], due, ['live']]);

			await Effect.runPromise(Fiber.interruptAll(fibers));
			await expect.poll(() => server.kernel.stats().router).toMatchObject({ subscriptions: 2, actorKeys: 1 });
			readIds.mockClear();
			readRow.mockClear();
			await Effect.runPromise(bound.act.schedule({ id: 'r1', due: requestTime }));
			await Effect.runPromise(bound.act.schedule({ id: 'r3', due }));
			await Effect.runPromise(server.publish('notices', noticeScope, 'after interruption'));
			await expect.poll(() => [window.ids(), window.row('r1')?.due]).toEqual([['r1', 'r2', 'r3'], requestTime]);
			expect(readIds).not.toHaveBeenCalled();
			expect(readRow).not.toHaveBeenCalled();
			expect(notices).toEqual(['live']);
		} finally {
			await Effect.runPromise(Fiber.interruptAll(fibers));
			app.$client.dispose();
			await Effect.runPromise(server.dispose());
		}
	});
});

// SAFETY: Type-only assertions; this function must not run.
export function effectTypeAssertions(app: ReturnType<typeof effectClient>) {
	const { impl, options } = effectFixture();
	// @ts-expect-error Durable outcomes require a transactional log.
	serveEffect(effectContract, impl, { ...options, log: memoryLog() });
	// @ts-expect-error The startup Effect requires TenantClock.
	Effect.runPromise(serveEffect(effectContract, impl, options));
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
	params: board,
	item: Schema.String,
	actions: (action) => ({
		setTitle: action({ input: Schema.String, output: Schema.String, apply: (tx, title) => tx.put(title) })
	})
});
const solidContract = contract({ articles, settings, notices: notice });
const articleScope = makeScopeKey(articles.name, params);
const articleSource = makeSourceScope(principal.tenantId, articles.name, params);

it('runs the Promise commit and writes its receipt inside the log transaction', async () => {
	const tx = createMemoryTxLogAdapter();
	const key = {
		tenantId: principal.tenantId,
		actorId: principal.actorId,
		clientNamespace: 'writer',
		mutationId: 'title'
	};
	let inTransaction = false;
	let calls = 0;
	const adapter: TxLogStorageAdapter = {
		...tx,
		async withTransaction(work) {
			inTransaction = true;
			try {
				const result = await work(tx);
				expect(tx.getReceipt(key)).toMatchObject({ status: 'committed', at: 1 });
				expect(tx.head(principal.tenantId)).toBe(1);
				return result;
			} finally {
				inTransaction = false;
			}
		}
	};
	using server = serve(
		contract({ settings }),
		{
			settings: {
				check() {},
				snapshot: () => ({ at: tx.head(principal.tenantId), item: 'Changed!' }),
				actions: {
					setTitle: {
						check: () => {
							expect(inTransaction).toBe(false);
						},
						commit: ({ transaction, input, emit }) => {
							expect(inTransaction).toBe(true);
							expect(transaction).toBe(tx);
							calls++;
							emit.set(input);
							emit.set(input + '!');
							return input;
						}
					}
				}
			}
		},
		{ log: txLog(adapter), codecs: effectClientCodecAdapter, authenticate: () => principal }
	);
	const write = () =>
		server.fetch(
			post('/settings/actions/setTitle', {
				params,
				input: 'Changed',
				mutationId: key.mutationId,
				clientNamespace: key.clientNamespace,
				attempt: 1
			})
		);
	expect((await write()).status).toBe(200);
	expect((await write()).status).toBe(200);
	expect(calls).toBe(1);
	const snapshot = await server.fetch(post('/settings', { params }));
	expect(wireResponse(await snapshot.text())).toMatchObject({
		ok: true,
		at: 1,
		data: { items: [{ key: '$value', rev: 4096, row: 'Changed!' }] }
	});
	const replay = tx.replay(
		principal.tenantId,
		settings.name,
		makeScopeKey(settings.name, params),
		tx.epoch,
		0,
		Date.now()
	);
	expect(replay.ok && replay.entries[0]?.ops.map((op) => 'rev' in op && op.rev)).toEqual([1, 2]);
});

it('releases both Node response listeners and destroys a failed heartbeat transport', () => {
	const listeners = new Map<string, () => void>();
	const closed = vi.fn();
	const destroy = vi.fn();
	const res: NodeSseResponseLike = {
		writeHead() {},
		write: vi
			.fn()
			.mockReturnValueOnce(true)
			.mockImplementation(() => {
				throw Error('Socket write failed');
			}),
		end() {},
		destroy,
		on: (event, listener) => {
			listeners.set(event, listener);
		},
		off: (event, listener) => {
			if (listeners.get(event) === listener) {
				listeners.delete(event);
			}
		}
	};
	const sink = createNodeSseSink(res, closed);
	expect(sink.writeHeartbeat()).toBe(false);
	sink.close();
	expect(listeners.size).toBe(0);
	expect(destroy).toHaveBeenCalledOnce();
	expect(closed).toHaveBeenCalledOnce();
});

it('sends contiguous snapshot chunks with metadata only once and lets cancellation preempt the next chunk', async () => {
	const frames: ServerWireFrame[] = [];
	const send: WebSocketLike['send'] = (raw) => {
		if (typeof raw !== 'string') {
			throw new Error('Expected a text frame');
		}
		frames.push(wireResponse(raw));
	};
	const frame = {
		t: 'res',
		reqId: 'read',
		ok: true,
		data: { items: ['one', 'two', 'three'], attached: { refs: [] }, next: 'cursor' }
	} as const;
	const sink = createWsSink({ send, close() {} }, () => {});
	expect(await sendChunkedSnapshot(sink, frame, { maxChunkItems: 1 })).toBe(true);
	expect(frames).toMatchObject([
		{ chunkId: 0, done: false, data: { items: ['one'], attached: { refs: [] }, next: 'cursor' } },
		{ chunkId: 1, done: false, data: { items: ['two'] } },
		{ chunkId: 2, done: true, data: { items: ['three'] } }
	]);
	expect(frames[1]).not.toHaveProperty('data.attached');
	expect(frames[2]).not.toHaveProperty('data.next');
	frames.length = 0;
	const abort = new AbortController();
	const interrupted = createWsSink(
		{
			send(raw) {
				send(raw);
				queueMicrotask(() => abort.abort());
			},
			close() {}
		},
		() => {}
	);
	expect(
		await sendChunkedSnapshot(interrupted, frame, { maxChunkItems: 1, active: () => !abort.signal.aborted })
	).toBe(false);
	expect(frames).toHaveLength(1);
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
		const stopRow = vi.fn();
		const stopAttached = vi.fn();
		const stopIds = vi.fn();
		const close = vi.fn();
		const root = createRoot((dispose) => {
			const window = useWindow<string, number, { refs: typeof attachment }>(() => ({
				ids: () => ['r1'],
				row: () => 'row',
				attached: () => undefined,
				status: () => 'live',
				meta: () => 1,
				hasMore: () => false,
				extend: async () => {},
				refresh: async () => {},
				subscribeIds: () => stopIds,
				subscribeRow: () => stopRow,
				subscribeAttached: () => stopAttached,
				dispose: close,
				[Symbol.dispose]: close
			}));
			const disposeRow = createRoot((stop) => {
				window.row('r1');
				window.attached('refs', 'a1');
				return stop;
			});
			return { dispose, disposeRow };
		});
		try {
			root.disposeRow();
			expect(stopRow).toHaveBeenCalledOnce();
			expect(stopAttached).toHaveBeenCalledOnce();
			expect(stopIds).not.toHaveBeenCalled();
			expect(close).not.toHaveBeenCalled();
		} finally {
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
							attached: { refs: [{ id: 'a1', text: extended ? 'updated reference' : 'reference' }] },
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
			createEffect(() => seen.ids(window.ids()));
			createEffect(() => seen.first(window.row('r1')()?.text));
			createEffect(() => seen.second(window.row('r2')()?.text));
			createEffect(() => seen.attached(window.attached('refs', 'a1')()?.text));
			createEffect(() => seen.page(window.meta(), window.status(), window.hasMore()));
			createEffect(() => seen.title(setting.value(), setting.status()));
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
});
