import { afterEach, describe, expect, it, vi } from 'vite-plus/test';

import {
	httpSharedSyncRelease,
	manager,
	resource,
	type ManagerSyncPersistence,
	type SyncEnvelope
} from '../../src/server/index.ts';
import {
	getSharedStreamConfig,
	publishSharedStreamEnvelope,
	registerSharedStreamManager,
	registerSharedStreamSubscription,
	resetSharedStreamForTests
} from '../../src/server/streamMultiplexer.ts';
import {
	encodeSyncEnvelopeSseFrames,
	MAX_CHUNKED_SYNC_BYTES,
	MAX_SSE_FRAME_BYTES,
	parseSseEvent,
	parseSyncEnvelopeChunkJson
} from '../../src/shared/sse.ts';
import { nextMacrotask } from '../fixtures/async.ts';
import { idSchema, workspaceParams } from '../fixtures/schemas.ts';
import {
	openStream,
	outboxReading,
	readCursorsUntil,
	readSyncEnvelope,
	registerStreamSubscription,
	STREAM_SCOPE,
	streamEnvelope
} from '../fixtures/sharedStream.ts';
import { Deferred } from '../fixtures/syncSystem.ts';

afterEach(() => {
	resetSharedStreamForTests();
	vi.useRealTimers();
});

function sizedEnvelope(cursor: string, bodyBytes: number, scope = STREAM_SCOPE): SyncEnvelope {
	return {
		...streamEnvelope(cursor, scope),
		changes: [{ type: 'itemAdded', id: cursor, value: { id: cursor, body: 'x'.repeat(bodyBytes) } }]
	};
}

// A replay read that never answers by itself and ends when the stream aborts it.
function stalledReplay() {
	const started = new Deferred();
	const aborted = new Deferred();
	const persistence = outboxReading((_scope, _cursor, _limit, execution) => {
		started.resolve();
		return new Promise((_resolve, reject) => {
			execution?.signal.addEventListener(
				'abort',
				() => {
					aborted.resolve();
					reject(execution.signal.reason);
				},
				{ once: true }
			);
		});
	});
	return { persistence, started: started.promise, aborted: aborted.promise };
}

// One logical subscription (holder) of a scope on a transport; its replay reads through `persistence`.
function holderRegistration(
	transportId: string,
	holder: string,
	scope: string,
	persistence: ManagerSyncPersistence,
	afterCursor?: string,
	replayLimit = 100
) {
	const url = new URL('http://sync.test/connect');
	url.searchParams.set('subscription', holder);
	return registerSharedStreamSubscription({
		request: new Request(url, { headers: { 'x-sync-transport-id': transportId } }),
		managerKey: 'notes',
		scope,
		afterCursor,
		replayLimit,
		persistence,
		nextCursor: () => 'reset'
	});
}

// A replay read that reports it started and answers when the test resolves the returned deferred.
function gatedReplay() {
	const started = new Deferred();
	const answer = new Deferred<{ cursorFound: boolean; retainedEnvelopeCount: number; envelopes: SyncEnvelope[] }>();
	const persistence = outboxReading(() => {
		started.resolve();
		return answer.promise;
	});
	return {
		persistence,
		started: started.promise,
		answer: (envelopes: SyncEnvelope[], cursorFound = true) =>
			answer.resolve({ cursorFound, retainedEnvelopeCount: envelopes.length, envelopes })
	};
}

function releaseHolders(transportId: string, holders: string[]): Promise<Response> {
	return httpSharedSyncRelease(
		new Request('http://sync.test/release', {
			method: 'POST',
			headers: { 'x-sync-transport-id': transportId },
			body: JSON.stringify({ releases: holders })
		})
	);
}

async function countFramesUntilClosed(reader: ReadableStreamDefaultReader<Uint8Array>): Promise<number> {
	let frames = 0;
	while (!(await reader.read()).done) {
		frames += 1;
	}
	return frames;
}

// Reads one envelope off the wire, whole or as its sync-chunk set; every frame must fit the frame bound.
async function readWholeEnvelope(reader: ReadableStreamDefaultReader<Uint8Array>): Promise<SyncEnvelope> {
	const chunks = new Map<number, string>();
	for (;;) {
		const next = await reader.read();
		if (next.done) {
			throw new Error('The stream closed before the envelope arrived.');
		}
		expect(next.value.byteLength).toBeLessThanOrEqual(MAX_SSE_FRAME_BYTES);
		const event = parseSseEvent(decoder.decode(next.value));
		if (event.eventName === 'sync') {
			return JSON.parse(event.data) as SyncEnvelope;
		}
		const chunk = parseSyncEnvelopeChunkJson(event.data);
		if (event.eventName === 'sync-chunk' && chunk) {
			chunks.set(chunk.index, chunk.data);
			if (chunks.size === chunk.total) {
				const ordered = [...chunks].sort(([first], [second]) => first - second);
				return JSON.parse(ordered.map(([, data]) => data).join('')) as SyncEnvelope;
			}
		}
	}
}

describe('shared stream backpressure is bounded in bytes', () => {
	it('closes a stream whose reader never reads once more than 16 MiB is queued', async () => {
		const idle = new Deferred();
		registerSharedStreamManager({ key: 'notes', idleTtlMs: 0, onScopeIdle: () => idle.resolve() });
		const reader = await openStream('bytes-closed');
		registerStreamSubscription('bytes-closed', outboxReading());

		for (let index = 0; index < 120; index += 1) {
			publishSharedStreamEnvelope(sizedEnvelope(`c${index}`, 150 * 1024));
		}

		await idle.promise;
		expect(await countFramesUntilClosed(reader)).toBeLessThan(120);
	});

	it('keeps a stream open for many small frames that total far less than 16 MiB', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('frames-open');
		registerStreamSubscription('frames-open', outboxReading());

		for (let index = 0; index < 4500; index += 1) {
			publishSharedStreamEnvelope(sizedEnvelope(`c${index}`, 300));
		}

		const cursors = await readCursorsUntil(reader, 'c4499');
		expect(cursors).toHaveLength(4500);
		expect(cursors[0]).toBe('c0');
	});

	it('closes a stream when live envelopes buffered behind a stalled replay exceed 16 MiB', async () => {
		const idle = new Deferred();
		registerSharedStreamManager({ key: 'notes', idleTtlMs: 0, onScopeIdle: () => idle.resolve() });
		const reader = await openStream('buffer-closed');
		const replay = stalledReplay();
		registerStreamSubscription('buffer-closed', replay.persistence, 'c0');
		await replay.started;

		for (let index = 0; index < 120; index += 1) {
			publishSharedStreamEnvelope(sizedEnvelope(`live${index}`, 150 * 1024));
		}

		await idle.promise;
		expect((await reader.read()).done).toBe(true);
	});

	it('closes the stream at once for an envelope over the event size limit published during a replay', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('oversize-closed');
		const unrelated = await openStream('oversize-unrelated');
		registerStreamSubscription('oversize-unrelated', outboxReading(), undefined, 'notes:other');
		const replay = stalledReplay();
		registerStreamSubscription('oversize-closed', replay.persistence, 'c0');
		await replay.started;

		let closed = false;
		const reading = reader.read().then((next) => {
			closed = next.done;
		});
		publishSharedStreamEnvelope(sizedEnvelope('oversize', 300 * 1024));
		await nextMacrotask();

		expect(closed).toBe(true);
		await reading;
		await replay.aborted;
		publishSharedStreamEnvelope(streamEnvelope('other', 'notes:other'));
		expect(await readCursorsUntil(unrelated, 'other')).toEqual(['other']);
	});

	it('closes a stream at the frame whose bytes would pass 16 MiB, before queueing it', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('limit-exact');
		registerStreamSubscription('limit-exact', outboxReading());
		const frameBytes = (cursor: string) =>
			encodeSyncEnvelopeSseFrames(sizedEnvelope(cursor, 100 * 1024), 256 * 1024)![0]!.byteLength;
		const queuedFrames = Math.floor((16 * 1024 * 1024) / frameBytes('c000'));

		for (let index = 0; index <= queuedFrames; index += 1) {
			publishSharedStreamEnvelope(sizedEnvelope(`c${String(index).padStart(3, '0')}`, 100 * 1024));
		}

		expect(await countFramesUntilClosed(reader)).toBe(queuedFrames);
	});
});

describe('shared stream replay waits for the reader', () => {
	it('keeps the stream open and delivers in order a replay over 16 MiB that its reader reads late', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('replay-paced');
		const replayed = Array.from({ length: 100 }, (_, index) => sizedEnvelope(`r${index}`, 200 * 1024));
		const readDone = new Deferred();
		registerStreamSubscription(
			'replay-paced',
			outboxReading(() => {
				readDone.resolve();
				return { cursorFound: true, retainedEnvelopeCount: replayed.length, envelopes: replayed };
			}),
			'c0'
		);
		await readDone.promise;
		await nextMacrotask();

		const cursors = await readCursorsUntil(reader, 'r99');
		expect(cursors).toEqual(replayed.map((envelope) => envelope.cursor));
	});

	it('delivers a replay, then the live envelopes published during it, in order without duplicates', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('replay-live');
		const replay = new Deferred<{ cursorFound: true; retainedEnvelopeCount: number; envelopes: SyncEnvelope[] }>();
		const replayed = Array.from({ length: 20 }, (_, index) => sizedEnvelope(`r${index}`, 100 * 1024));
		const readStarted = new Deferred();
		registerStreamSubscription(
			'replay-live',
			outboxReading(() => {
				readStarted.resolve();
				return replay.promise;
			}),
			'c0'
		);
		await readStarted.promise;

		publishSharedStreamEnvelope(sizedEnvelope('r19', 100 * 1024));
		for (let index = 0; index < 5; index += 1) {
			publishSharedStreamEnvelope(sizedEnvelope(`live${index}`, 100 * 1024));
		}
		replay.resolve({ cursorFound: true, retainedEnvelopeCount: replayed.length, envelopes: replayed });
		await nextMacrotask();
		// Published while the replay waits for the reader; it must stay behind the buffered envelopes.
		publishSharedStreamEnvelope(sizedEnvelope('live5', 100 * 1024));
		publishSharedStreamEnvelope(sizedEnvelope('live6', 100 * 1024));

		const live = ['live0', 'live1', 'live2', 'live3', 'live4', 'live5', 'live6'];
		expect(await readCursorsUntil(reader, 'live6')).toEqual([
			...replayed.map((envelope) => envelope.cursor),
			...live
		]);
	});

	it('does not send a buffered live copy again when its replayed cursor has left the dedup window', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('replay-window');
		const replay = gatedReplay();
		holderRegistration('replay-window', 'a', STREAM_SCOPE, replay.persistence, 'c0', 5000);
		await replay.started;
		publishSharedStreamEnvelope(streamEnvelope('r0'));
		// More than the 4,096 sent cursors the stream remembers, so r0 is forgotten once the replay is sent.
		const replayed = Array.from({ length: 4200 }, (_, index) => streamEnvelope(`r${index}`));
		replay.answer(replayed);
		await nextMacrotask();
		publishSharedStreamEnvelope(streamEnvelope('marker'));

		expect(await readCursorsUntil(reader, 'marker')).toEqual([
			...replayed.map((envelope) => envelope.cursor),
			'marker'
		]);
	});

	it("keeps another scope's frame ahead of buffered live envelopes the replay has not yet taken", async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('replay-tail');
		const replay = gatedReplay();
		registerStreamSubscription('replay-tail', replay.persistence, 'c0');
		registerStreamSubscription('replay-tail', outboxReading(), undefined, 'notes:other');
		await replay.started;
		publishSharedStreamEnvelope(sizedEnvelope('live0', 100 * 1024));
		publishSharedStreamEnvelope(sizedEnvelope('live1', 100 * 1024));

		// live0 fills the stream's queue, so the replay waits for the reader before it sends live1.
		replay.answer([]);
		await nextMacrotask();
		publishSharedStreamEnvelope(streamEnvelope('marker', 'notes:other'));
		publishSharedStreamEnvelope(sizedEnvelope('tail', 100 * 1024));

		expect(await readCursorsUntil(reader, 'tail')).toEqual(['live0', 'marker', 'live1', 'tail']);
	});
});

describe('shared stream replay ownership', () => {
	it("sends a newer replay's envelopes before the live ones buffered across its start", async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('handoff');
		const first = gatedReplay();
		holderRegistration('handoff', 'a', STREAM_SCOPE, first.persistence, 'c0');
		await first.started;
		publishSharedStreamEnvelope(sizedEnvelope('live0', 100 * 1024));
		publishSharedStreamEnvelope(sizedEnvelope('live1', 100 * 1024));
		// live0 fills the queue, so the first replay waits for the reader with live1 still buffered.
		first.answer([]);
		await nextMacrotask();

		const second = gatedReplay();
		holderRegistration('handoff', 'b', STREAM_SCOPE, second.persistence, 'c0');
		await second.started;
		publishSharedStreamEnvelope(streamEnvelope('live2'));
		expect((await readSyncEnvelope(reader)).cursor).toBe('live0');
		await nextMacrotask();
		second.answer([streamEnvelope('r0')]);

		expect(await readCursorsUntil(reader, 'live2')).toEqual(['r0', 'live1', 'live2']);
	});

	it('ends a replay waiting for the reader when its scope is released', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('released');
		holderRegistration('released', 'keeper', 'notes:other', outboxReading());
		const envelopes = [sizedEnvelope('r0', 100 * 1024), sizedEnvelope('r1', 100 * 1024)];
		const replay = gatedReplay();
		holderRegistration('released', 'a', STREAM_SCOPE, replay.persistence, 'c0');
		await replay.started;
		replay.answer(envelopes);
		await nextMacrotask();

		// r0 fills the queue, so the replay is waiting for the reader to send r1; the reader has not pulled.
		await releaseHolders('released', ['a']);

		const next = gatedReplay();
		holderRegistration('released', 'b', STREAM_SCOPE, next.persistence, 'c0');
		await next.started;
		next.answer([streamEnvelope('n0')]);
		// Only r0, queued before the release, arrives from the released replay; r1 never does.
		expect(await readCursorsUntil(reader, 'n0')).toEqual(['r0', 'n0']);
	});

	it('sends overlapping replays of one scope in the order they started, then the live envelopes', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('chain-order');
		const replays = ['a', 'b', 'c'].map((holder, index) => {
			const replay = gatedReplay();
			holderRegistration('chain-order', holder, STREAM_SCOPE, replay.persistence, `c${index * 2}`);
			return replay;
		});
		await Promise.all(replays.map((replay) => replay.started));
		publishSharedStreamEnvelope(streamEnvelope('live'));

		// The later replays' reads answer first, in the same turn; each still waits for the ones started before it.
		replays[2]!.answer([streamEnvelope('c5'), streamEnvelope('c6')]);
		replays[1]!.answer([streamEnvelope('c3'), streamEnvelope('c4'), streamEnvelope('c5')]);
		replays[0]!.answer([streamEnvelope('c1'), streamEnvelope('c2'), streamEnvelope('c3'), streamEnvelope('c4')]);

		expect(await readCursorsUntil(reader, 'live')).toEqual(['c1', 'c2', 'c3', 'c4', 'c5', 'c6', 'live']);
	});

	it('resets and closes the stream when a later replay read fails, before any live envelope and without the error hook', async () => {
		const hook = new Deferred();
		const errors: string[] = [];
		registerSharedStreamManager({
			key: 'notes',
			handleError: (error) => {
				errors.push(error.code);
				return hook.promise;
			}
		});
		const reader = await openStream('chain-failed');
		const first = gatedReplay();
		holderRegistration('chain-failed', 'a', STREAM_SCOPE, first.persistence, 'c0');
		const failed = new Deferred<never>();
		const readStarted = new Deferred();
		const failing = outboxReading(() => {
			readStarted.resolve();
			return failed.promise;
		});
		holderRegistration('chain-failed', 'b', STREAM_SCOPE, failing, 'c1');
		await Promise.all([first.started, readStarted.promise]);
		publishSharedStreamEnvelope(streamEnvelope('c3'));

		failed.reject(new Error('read failed'));
		await nextMacrotask();
		first.answer([streamEnvelope('c1')]);

		expect(await readCursorsUntil(reader, 'reset')).toEqual(['reset']);
		expect(await countFramesUntilClosed(reader)).toBe(0);
		expect(errors).toEqual(['internal']);
		hook.resolve();
	});

	it('ends every replay of a scope released while a later one waits for an earlier one', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('chain-released');
		holderRegistration('chain-released', 'keeper', 'notes:other', outboxReading());
		const first = gatedReplay();
		const stalled = stalledReplay();
		const third = gatedReplay();
		holderRegistration('chain-released', 'a', STREAM_SCOPE, first.persistence, 'c0');
		holderRegistration('chain-released', 'b', STREAM_SCOPE, stalled.persistence, 'c0');
		holderRegistration('chain-released', 'c', STREAM_SCOPE, third.persistence, 'c0');
		await Promise.all([first.started, stalled.started, third.started]);
		first.answer([sizedEnvelope('r0', 100 * 1024), sizedEnvelope('r1', 100 * 1024)]);
		third.answer([sizedEnvelope('r2', 100 * 1024)]);
		await nextMacrotask();

		// r0 fills the queue, so the first replay waits for the reader, the third behind it, and the second for its read.
		await releaseHolders('chain-released', ['a', 'b', 'c']);
		await stalled.aborted;
		const next = gatedReplay();
		holderRegistration('chain-released', 'd', STREAM_SCOPE, next.persistence, 'c0');
		await next.started;
		next.answer([streamEnvelope('n0')]);

		expect(await readCursorsUntil(reader, 'n0')).toEqual(['r0', 'n0']);
	});

	it('alternates the replays of two scopes as the reader pulls, one envelope per pull', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('one-pull');
		const first = gatedReplay();
		const second = gatedReplay();
		holderRegistration('one-pull', 'a', 'notes:one', first.persistence, 'c0');
		holderRegistration('one-pull', 'b', 'notes:two', second.persistence, 'c0');
		await first.started;
		await second.started;
		first.answer([sizedEnvelope('a0', 100 * 1024), sizedEnvelope('a1', 100 * 1024)]);
		second.answer([sizedEnvelope('b0', 100 * 1024), sizedEnvelope('b1', 100 * 1024)]);
		await nextMacrotask();

		expect(await readCursorsUntil(reader, 'b1')).toEqual(['a0', 'b0', 'a1', 'b1']);
	});

	it('sends the reset for a retention gap only once the reader has room', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('reset-paced');
		registerStreamSubscription('reset-paced', outboxReading(), undefined, 'notes:other');
		publishSharedStreamEnvelope(sizedEnvelope('big', 100 * 1024, 'notes:other'));
		const replay = gatedReplay();
		holderRegistration('reset-paced', 'a', STREAM_SCOPE, replay.persistence, 'c0');
		await replay.started;
		replay.answer([], false);
		await nextMacrotask();

		expect(await readCursorsUntil(reader, 'reset')).toEqual(['big', 'reset']);
	});
});

describe('shared stream event size limit', () => {
	it('refuses a manager whose maxEventBytes is above the protocol limit, naming both sizes', () => {
		expect(() => registerSharedStreamManager({ key: 'notes', maxEventBytes: 2 * 1024 * 1024 })).toThrow(
			new Error('Stream maxEventBytes 2097152 exceeds the protocol limit 1048576 bytes.')
		);
	});

	it('delivers an envelope of exactly the protocol limit whole, and closes the stream for one byte more', async () => {
		registerSharedStreamManager({ key: 'notes', maxEventBytes: MAX_CHUNKED_SYNC_BYTES });
		const jsonBytes = (value: SyncEnvelope) => new TextEncoder().encode(JSON.stringify(value)).byteLength;
		const bodyForBytes = (bytes: number) => bytes - jsonBytes(sizedEnvelope('ceiling', 0));
		const atLimit = sizedEnvelope('ceiling', bodyForBytes(MAX_CHUNKED_SYNC_BYTES));
		const oneOver = sizedEnvelope('ceiling', bodyForBytes(MAX_CHUNKED_SYNC_BYTES + 1));
		expect([jsonBytes(atLimit), jsonBytes(oneOver)]).toEqual([MAX_CHUNKED_SYNC_BYTES, MAX_CHUNKED_SYNC_BYTES + 1]);
		const reader = await openStream('ceiling');
		registerStreamSubscription('ceiling', outboxReading());

		publishSharedStreamEnvelope(atLimit);
		expect(await readWholeEnvelope(reader)).toEqual(atLimit);
		publishSharedStreamEnvelope(oneOver);
		expect(await countFramesUntilClosed(reader)).toBe(0);
	});

	it.each([Number.NaN, Number.POSITIVE_INFINITY, 0, -1])(
		'refuses a manager whose maxEventBytes is %s and leaves the shared limits untouched',
		(maxEventBytes) => {
			const before = getSharedStreamConfig();
			expect(() =>
				manager({
					key: 'notes',
					resource: resource(workspaceParams, (method) => ({
						get: method.get({ output: idSchema, handler: ({ ctx }) => ctx.ok({ id: 'x' }) })
					})),
					authorize: () => true,
					scope: (params) => params.workspaceId,
					stream: { maxEventBytes }
				})
			).toThrow(/maxEventBytes/);
			expect(getSharedStreamConfig()).toEqual(before);
		}
	);

	// A frame is `event: ...\ndata: ...\n\n`: a sync-chunk set must stay within the frame limit however long the
	// envelope's own cursor or scope is, and the logical limit applies to the envelope, not to its frames.
	describe.each(['cursor', 'scope'] as const)('an envelope with a 200 KiB %s under maxEventBytes', (field) => {
		const long = 'k'.repeat(200 * 1024);
		const scope = field === 'scope' ? `notes:${long}` : STREAM_SCOPE;
		const envelope = (): SyncEnvelope => ({
			...sizedEnvelope(field === 'cursor' ? long : 'big', 100 * 1024, scope)
		});

		it('delivers a live envelope whole', async () => {
			registerSharedStreamManager({ key: 'notes', maxEventBytes: MAX_CHUNKED_SYNC_BYTES });
			const reader = await openStream(`long-live-${field}`);
			registerStreamSubscription(`long-live-${field}`, outboxReading(), undefined, scope);
			publishSharedStreamEnvelope(envelope());

			expect(await readWholeEnvelope(reader)).toEqual(envelope());
		});

		it('delivers a replayed envelope whole', async () => {
			registerSharedStreamManager({ key: 'notes', maxEventBytes: MAX_CHUNKED_SYNC_BYTES });
			const reader = await openStream(`long-replay-${field}`);
			registerStreamSubscription(
				`long-replay-${field}`,
				outboxReading(() => ({ cursorFound: true, retainedEnvelopeCount: 1, envelopes: [envelope()] })),
				'c0',
				scope
			);

			expect(await readWholeEnvelope(reader)).toEqual(envelope());
		});
	});
});

const decoder = new TextDecoder();

function positioned(cursor: string, seq: number, scope = STREAM_SCOPE): SyncEnvelope {
	return { ...streamEnvelope(cursor, scope), pos: ['e', seq] };
}

interface WireEvent {
	readonly name: string;
	readonly data: unknown;
}

async function readWire(
	reader: ReadableStreamDefaultReader<Uint8Array>,
	isLast: (event: WireEvent) => boolean
): Promise<WireEvent[]> {
	const events: WireEvent[] = [];
	do {
		const next = await reader.read();
		if (next.done) {
			throw new Error('Stream closed before the expected frame arrived.');
		}
		const text = decoder.decode(next.value);
		const name = /^event: (.*)$/m.exec(text)?.[1] ?? '';
		const data = /^data: (.*)$/m.exec(text)?.[1];
		events.push({ name, data: data === undefined ? undefined : JSON.parse(data) });
	} while (!isLast(events.at(-1)!));
	return events;
}

const cursorOf = (event: WireEvent) => (event.data as { cursor?: string }).cursor;
const syncCursors = (events: readonly WireEvent[]) =>
	events.filter((event) => event.name === 'sync').map((event) => cursorOf(event));
const isSync = (cursor: string) => (event: WireEvent) => event.name === 'sync' && cursorOf(event) === cursor;

describe('shared stream replays positioned envelopes to every registration', () => {
	it('sends a replayed envelope again to a registration behind it, also when the stream carried it for another holder', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('pos-replay');
		const first = gatedReplay();
		const second = gatedReplay();
		holderRegistration('pos-replay', 'a', STREAM_SCOPE, first.persistence, 'c0');
		holderRegistration('pos-replay', 'b', STREAM_SCOPE, second.persistence, 'c1');
		await Promise.all([first.started, second.started]);
		first.answer([positioned('c1', 1), positioned('c2', 2)]);
		second.answer([positioned('c2', 2)]);
		publishSharedStreamEnvelope(positioned('end', 3));

		expect(syncCursors(await readWire(reader, isSync('end')))).toEqual(['c1', 'c2', 'c2', 'end']);
	});

	it('keeps the sent-cursor window for envelopes without a position', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('plain-replay');
		const first = gatedReplay();
		const second = gatedReplay();
		holderRegistration('plain-replay', 'a', STREAM_SCOPE, first.persistence, 'c0');
		holderRegistration('plain-replay', 'b', STREAM_SCOPE, second.persistence, 'c1');
		await Promise.all([first.started, second.started]);
		first.answer([streamEnvelope('c1'), streamEnvelope('c2')]);
		second.answer([streamEnvelope('c2')]);
		publishSharedStreamEnvelope(streamEnvelope('end'));

		expect(syncCursors(await readWire(reader, isSync('end')))).toEqual(['c1', 'c2', 'end']);
	});

	it('replays a registration that asks after an envelope the stream already sent live', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('pos-live');
		registerStreamSubscription('pos-live', outboxReading());
		publishSharedStreamEnvelope(positioned('c1', 1));
		expect(syncCursors(await readWire(reader, isSync('c1')))).toEqual(['c1']);

		const replay = gatedReplay();
		holderRegistration('pos-live', 'late', STREAM_SCOPE, replay.persistence, 'c0');
		await replay.started;
		replay.answer([positioned('c1', 1)]);
		publishSharedStreamEnvelope(positioned('end', 2));

		expect(syncCursors(await readWire(reader, isSync('end')))).toEqual(['c1', 'end']);
	});

	it('sends the replayed copy and drops the buffered live copy of the same positioned envelope', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('pos-buffered');
		const replay = gatedReplay();
		holderRegistration('pos-buffered', 'a', STREAM_SCOPE, replay.persistence, 'c0');
		await replay.started;
		publishSharedStreamEnvelope(positioned('c1', 1));
		publishSharedStreamEnvelope(positioned('c2', 2));
		replay.answer([positioned('c1', 1)]);
		publishSharedStreamEnvelope(positioned('end', 3));

		expect(syncCursors(await readWire(reader, isSync('end')))).toEqual(['c1', 'c2', 'end']);
	});

	it('does not send a buffered positioned envelope again after a replay larger than the sent-cursor window', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('pos-large');
		const replay = gatedReplay();
		holderRegistration('pos-large', 'a', STREAM_SCOPE, replay.persistence, 'c0', 6000);
		await replay.started;
		publishSharedStreamEnvelope(positioned('r0', 1));
		const replayed = Array.from({ length: 4200 }, (_, index) => positioned(`r${index}`, index + 1));
		replay.answer(replayed);
		await nextMacrotask();
		publishSharedStreamEnvelope(positioned('end', 4201));

		const cursors = syncCursors(await readWire(reader, isSync('end')));
		expect(cursors).toEqual([...replayed.map((envelope) => envelope.cursor), 'end']);
	});

	it('starts a replay for each registration that carries a cursor, also when the scope is already held', async () => {
		registerSharedStreamManager({ key: 'notes' });
		await openStream('held-twice');
		registerStreamSubscription('held-twice', outboxReading());
		const first = gatedReplay();
		const second = gatedReplay();
		holderRegistration('held-twice', 'a', STREAM_SCOPE, first.persistence, 'c1');
		holderRegistration('held-twice', 'b', STREAM_SCOPE, second.persistence, 'c1');

		await Promise.all([first.started, second.started]);
	});
});

describe('shared stream replay belongs to the holder that asked for it', () => {
	it('aborts the read of a holder that releases while another holder keeps the scope, and still runs the other replay', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('holder-owned');
		const first = stalledReplay();
		const second = gatedReplay();
		holderRegistration('holder-owned', 'h1', STREAM_SCOPE, first.persistence, 'c0');
		holderRegistration('holder-owned', 'h2', STREAM_SCOPE, second.persistence, 'c0');
		await Promise.all([first.started, second.started]);
		publishSharedStreamEnvelope(positioned('live', 3));

		await releaseHolders('holder-owned', ['h1']);
		await first.aborted;
		second.answer([positioned('c1', 1), positioned('c2', 2)]);

		expect(syncCursors(await readWire(reader, isSync('live')))).toEqual(['c1', 'c2', 'live']);
	});

	it('delivers the live envelopes buffered behind the replay of a holder that released while others keep the scope', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('holder-drain');
		const only = stalledReplay();
		holderRegistration('holder-drain', 'h1', STREAM_SCOPE, only.persistence, 'c0');
		registerStreamSubscription('holder-drain', outboxReading());
		await only.started;
		publishSharedStreamEnvelope(positioned('live', 1));

		await releaseHolders('holder-drain', ['h1']);
		await only.aborted;

		expect(syncCursors(await readWire(reader, isSync('live')))).toEqual(['live']);
	});

	it('aborts the read of a registration that a newer registration of the same holder replaces', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('holder-replaced');
		const old = stalledReplay();
		const next = gatedReplay();
		holderRegistration('holder-replaced', 'h1', STREAM_SCOPE, old.persistence, 'c0');
		await old.started;
		holderRegistration('holder-replaced', 'h1', STREAM_SCOPE, next.persistence, 'c1');
		await old.aborted;
		await next.started;
		next.answer([positioned('c2', 2)]);
		publishSharedStreamEnvelope(positioned('end', 3));

		expect(syncCursors(await readWire(reader, isSync('end')))).toEqual(['c2', 'end']);
	});
});

describe('shared stream heads', () => {
	const head = (pos: [string, number], cursor = 'head') => ({ cursor, pos });

	function withHead(
		persistence: ManagerSyncPersistence,
		read: ManagerSyncPersistence['head']
	): ManagerSyncPersistence {
		return { ...persistence, head: read };
	}

	const headsOf = (events: readonly WireEvent[]) =>
		events.filter((event) => event.name === 'head').map((e) => e.data);

	it('sends the scope head when its replay ends', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('head-replay');
		const replay = gatedReplay();
		holderRegistration(
			'head-replay',
			'a',
			STREAM_SCOPE,
			withHead(replay.persistence, () => head(['e', 2])),
			'c0'
		);
		await replay.started;
		replay.answer([positioned('c1', 1), positioned('c2', 2)]);

		const events = await readWire(reader, (event) => event.name === 'head');
		expect(events.map((event) => event.name)).toEqual(['sync', 'sync', 'head']);
		expect(events.at(-1)?.data).toEqual({ managerKey: 'notes', scope: STREAM_SCOPE, pos: ['e', 2] });
	});

	it('sends the head after the live envelopes buffered behind the replay', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('head-buffered');
		const replay = gatedReplay();
		holderRegistration(
			'head-buffered',
			'a',
			STREAM_SCOPE,
			withHead(replay.persistence, async () => head(['e', 3])),
			'c0'
		);
		await replay.started;
		publishSharedStreamEnvelope(positioned('c3', 3));
		replay.answer([positioned('c1', 1)]);

		const events = await readWire(reader, (event) => event.name === 'head');
		expect(events.map((event) => event.name)).toEqual(['sync', 'sync', 'head']);
	});

	it('sends no head for a scope released while its replay ran, and none for a persistence without head', async () => {
		registerSharedStreamManager({ key: 'notes' });
		const reader = await openStream('head-released');
		const released = gatedReplay();
		const plain = gatedReplay();
		holderRegistration('head-released', 'keeper', 'notes:plain', plain.persistence, 'c0');
		holderRegistration(
			'head-released',
			'a',
			STREAM_SCOPE,
			withHead(released.persistence, () => head(['e', 1])),
			'c0'
		);
		await Promise.all([released.started, plain.started]);
		await releaseHolders('head-released', ['a']);
		released.answer([positioned('c1', 1)]);
		plain.answer([positioned('p1', 1, 'notes:plain')]);
		publishSharedStreamEnvelope(streamEnvelope('end', 'notes:plain'));

		const events = await readWire(reader, isSync('end'));
		expect(headsOf(events)).toEqual([]);
		expect(syncCursors(events)).toEqual(['p1', 'end']);
	});

	it('skips a head whose frame would exceed the frame bound and keeps the stream and its other scopes open', async () => {
		registerSharedStreamManager({ key: 'notes', maxEventBytes: MAX_CHUNKED_SYNC_BYTES });
		const reader = await openStream('head-long-scope');
		// A scope this long fits a chunked sync envelope but not the unchunked head frame.
		const longScope = `notes:${'s'.repeat(MAX_SSE_FRAME_BYTES)}`;
		const replay = gatedReplay();
		holderRegistration(
			'head-long-scope',
			'long',
			longScope,
			withHead(replay.persistence, () => head(['e', 1])),
			'c0'
		);
		holderRegistration('head-long-scope', 'short', STREAM_SCOPE, outboxReading());
		await replay.started;
		replay.answer([]);
		await nextMacrotask();
		publishSharedStreamEnvelope(streamEnvelope('after', STREAM_SCOPE));

		expect(headsOf(await readWire(reader, isSync('after')))).toEqual([]);
		// Only the head was skipped: the long scope's envelope is chunked to fit the frame bound and still arrives whole.
		publishSharedStreamEnvelope(streamEnvelope('long-after', longScope));
		expect(await readWholeEnvelope(reader)).toEqual(streamEnvelope('long-after', longScope));
	});

	describe('on the heartbeat', () => {
		function heartbeatHeads(readHead: ManagerSyncPersistence['head']) {
			vi.useFakeTimers();
			registerSharedStreamManager({ key: 'notes', heartbeatMs: 1000 });
			return withHead(outboxReading(), readHead);
		}

		it('sends the head of every held scope that has no replay running, and the ping does not wait for a head', async () => {
			const gate = new Deferred<{ cursor: string; pos: [string, number] }>();
			const persistence = heartbeatHeads((scope) => (scope === STREAM_SCOPE ? head(['e', 5]) : gate.promise));
			const reader = await openStream('head-beat');
			holderRegistration('head-beat', 'a', STREAM_SCOPE, persistence);
			holderRegistration('head-beat', 'b', 'notes:slow', persistence);
			const replay = gatedReplay();
			holderRegistration(
				'head-beat',
				'c',
				'notes:replaying',
				withHead(replay.persistence, () => head(['e', 9])),
				'c0'
			);
			await vi.advanceTimersByTimeAsync(0);
			await replay.started;

			await vi.advanceTimersByTimeAsync(1000);
			// The ping is on the wire although the head of notes:slow is still unresolved.
			expect((await readWire(reader, (event) => event.name === 'ping')).map((event) => event.name)).toEqual([
				'ping'
			]);
			expect(headsOf(await readWire(reader, (event) => event.name === 'head'))).toEqual([
				{ managerKey: 'notes', scope: STREAM_SCOPE, pos: ['e', 5] }
			]);
			gate.resolve(head(['e', 7]));
			expect(headsOf(await readWire(reader, (event) => event.name === 'head'))).toEqual([
				{ managerKey: 'notes', scope: 'notes:slow', pos: ['e', 7] }
			]);
		});

		it('keeps one sample in flight per scope', async () => {
			const gate = new Deferred<{ cursor: string; pos: [string, number] }>();
			const reads = vi.fn(() => gate.promise);
			const persistence = heartbeatHeads(reads);
			const reader = await openStream('head-one');
			holderRegistration('head-one', 'a', STREAM_SCOPE, persistence);

			await vi.advanceTimersByTimeAsync(3000);
			expect(reads).toHaveBeenCalledTimes(1);
			gate.resolve(head(['e', 1]));
			await vi.advanceTimersByTimeAsync(0);
			await reader.cancel();
		});

		it('discards a sample that resolves after its scope was released and held again', async () => {
			const gate = new Deferred<{ cursor: string; pos: [string, number] }>();
			let reads = 0;
			const persistence = heartbeatHeads(() => (reads++ === 0 ? gate.promise : head(['e', 2])));
			const reader = await openStream('head-again');
			holderRegistration('head-again', 'a', STREAM_SCOPE, persistence);
			await vi.advanceTimersByTimeAsync(1000);
			expect(reads).toBe(1);

			await releaseHolders('head-again', ['a']);
			holderRegistration('head-again', 'a2', STREAM_SCOPE, persistence);
			gate.resolve(head(['e', 1]));
			await vi.advanceTimersByTimeAsync(0);
			await vi.advanceTimersByTimeAsync(1000);

			const events = await readWire(reader, (event) => event.name === 'head');
			expect(headsOf(events)).toEqual([{ managerKey: 'notes', scope: STREAM_SCOPE, pos: ['e', 2] }]);
		});

		it('discards a sample that resolves after a replay of its scope started', async () => {
			const gate = new Deferred<{ cursor: string; pos: [string, number] }>();
			let reads = 0;
			const persistence = heartbeatHeads(() => (reads++ === 0 ? gate.promise : head(['e', 3])));
			const reader = await openStream('head-replay-started');
			holderRegistration('head-replay-started', 'a', STREAM_SCOPE, persistence);
			await vi.advanceTimersByTimeAsync(1000);
			const replay = gatedReplay();
			holderRegistration(
				'head-replay-started',
				'b',
				STREAM_SCOPE,
				withHead(replay.persistence, () => head(['e', 3])),
				'c0'
			);
			await vi.advanceTimersByTimeAsync(0);
			await replay.started;
			gate.resolve(head(['e', 1]));
			await vi.advanceTimersByTimeAsync(0);
			replay.answer([positioned('c1', 1)]);

			const events = await readWire(reader, (event) => event.name === 'head');
			expect(headsOf(events)).toEqual([{ managerKey: 'notes', scope: STREAM_SCOPE, pos: ['e', 3] }]);
		});
	});
});
