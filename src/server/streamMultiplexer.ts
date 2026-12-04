import { isRecord, isString, isUnrefableTimer } from '../shared/guards.ts';
import {
	normalizeSyncError,
	syncError,
	syncErrorToHttpStatus,
	type ResetManifest,
	type SyncEnvelope,
	type SyncError
} from '../shared/index.ts';
import { waitUnlessAborted } from '../shared/order.ts';
import { MAX_BATCH_CONNECTS, syncHttpError } from '../shared/protocol.ts';
import { err, ok, type SyncResult } from '../shared/result.ts';
import {
	encodeSseFrame,
	encodeSyncEnvelopeSseFrames,
	MAX_CHUNKED_SYNC_BYTES,
	MAX_SSE_FRAME_BYTES
} from '../shared/sse.ts';
import type { ManagerOutboxRead, ManagerSyncPersistence } from './types.ts';

// The durable outbox remains the correctness source; this module only multiplexes live delivery and replay.
const MAX_BACKPRESSURE_BYTES = 16 * 1024 * 1024;
// Replayed and buffered live envelopes are sent only while the stream's queue is below this size.
const STREAM_HIGH_WATER_BYTES = 64 * 1024;
const DEFAULT_IDLE_TTL_MS = 60_000;
const JSON_HEADERS = {
	'content-type': 'application/json; charset=utf-8',
	'cache-control': 'no-store'
};

interface SharedStreamConfig {
	readonly heartbeatMs: number;
	readonly maxConnectionsPerIp: number;
	readonly maxEventBytes: number;
}

interface RegisteredManager {
	readonly idleTtlMs: number;
	readonly key: string;
	onScopeIdle?(this: void, scope: string): void;
	handleError?(
		this: void,
		error: SyncError,
		context: {
			readonly manager: string;
			readonly method: string;
			readonly scope: string;
		}
	): Promise<void> | void;
}

// A live envelope encoded once for fanout, with the total size of its frames.
interface BufferedFrames {
	readonly frames: readonly Uint8Array[];
	readonly bytes: number;
	readonly positioned: boolean;
}

// A scope's replays on one stream. Releasing the scope or closing the stream ends the record.
interface ScopeReplay {
	// Replays of the scope started and not finished.
	running: number;
	// Settles when the latest started replay has finished sending; the next replay sends after it.
	sending: Promise<void>;
	// Live frames published meanwhile, by cursor in publish order.
	readonly buffered: Map<string, BufferedFrames>;
	readonly ended: AbortController;
}

interface StreamState {
	readonly signal: AbortSignal;
	readonly sentCursors: Set<string>;
	readonly sentCursorOrder: string[];
	sentCursorStart: number;
	readonly replays: Map<string, ScopeReplay>;
	// The head read in flight for a scope; aborting it discards its result.
	readonly headSamples: Map<string, AbortController>;
	bufferedBytes: number;
	safeEnqueue(chunk: Uint8Array): void;
	writable(): boolean;
	// Resolves on the next pull, or when the signal aborts.
	pulled(signal: AbortSignal): Promise<void>;
	close(): void;
}

interface SubscriptionDetail {
	readonly managerKey: string;
	readonly scope: string;
	readonly afterCursor?: string;
	readonly replayLimit: number;
	readonly persistence: ManagerSyncPersistence;
	nextCursor(this: void): string;
}

export interface RegisterSharedStreamManagerOptions {
	readonly key: string;
	readonly heartbeatMs?: number;
	readonly idleTtlMs?: number;
	readonly maxConnectionsPerIp?: number;
	readonly maxEventBytes?: number;
	onScopeIdle?(this: void, scope: string): void;
	handleError?(
		this: void,
		error: SyncError,
		context: {
			readonly manager: string;
			readonly method: string;
			readonly scope: string;
		}
	): Promise<void> | void;
}

// One registration of a holder. Its replay belongs to it: releasing the holder or replacing the registration aborts it.
interface Holder {
	readonly afterCursor?: string;
	replay?: AbortController;
}

interface HeldSubscription extends Omit<SubscriptionDetail, 'afterCursor'> {
	readonly holders: Map<string, Holder>;
}

export interface RegisterSharedStreamSubscriptionOptions extends SubscriptionDetail {
	readonly request: Request;
}

const registeredManagers = new Map<string, RegisteredManager>();
const streamsByTransportId = new Map<string, StreamState>();
const transportIdsByScope = new Map<string, Set<string>>();
const scopesByTransportId = new Map<string, Set<string>>();
const subscriptionDetails = new Map<string, HeldSubscription>();
const holderScopes = new Map<string, Map<string, string>>();
// One unref'd timer per transport and per idle scope; it is replaced on activity and cleared on teardown.
const transportTimers = new Map<string, ReturnType<typeof setTimeout>>();
// Limit duplicate physical streams per browser transport id and IP, not all users behind one IP.
const connectionsPerTransport = new Map<string, Map<string, number>>();
const idleTimers = new Map<string, ReturnType<typeof setTimeout>>();

let cachedManagerKeys: readonly string[] | undefined;

const DEFAULT_CONFIG: SharedStreamConfig = {
	heartbeatMs: 60_000,
	maxConnectionsPerIp: 2,
	maxEventBytes: 256 * 1024
};

let config: SharedStreamConfig = DEFAULT_CONFIG;

export function registerSharedStreamManager(options: RegisterSharedStreamManagerOptions): void {
	// An envelope above the protocol limit could never be delivered, and a limit that is not a positive finite number
	// would poison the shared maximum, so the configuration is refused before anything is registered.
	const { maxEventBytes } = options;
	if (maxEventBytes !== undefined) {
		if (!Number.isFinite(maxEventBytes) || maxEventBytes <= 0) {
			throw new Error(`Stream maxEventBytes ${maxEventBytes} must be a finite number above 0.`);
		}
		if (maxEventBytes > MAX_CHUNKED_SYNC_BYTES) {
			throw new Error(
				`Stream maxEventBytes ${maxEventBytes} exceeds the protocol limit ${MAX_CHUNKED_SYNC_BYTES} bytes.`
			);
		}
	}
	if (registeredManagers.has(options.key)) {
		return;
	}

	registeredManagers.set(options.key, {
		key: options.key,
		onScopeIdle: options.onScopeIdle,
		idleTtlMs: options.idleTtlMs ?? DEFAULT_IDLE_TTL_MS,
		handleError: options.handleError
	});
	cachedManagerKeys = undefined;

	if (options.heartbeatMs !== undefined) {
		config = { ...config, heartbeatMs: Math.min(config.heartbeatMs, options.heartbeatMs) };
	}
	if (options.maxConnectionsPerIp !== undefined) {
		config = { ...config, maxConnectionsPerIp: Math.max(config.maxConnectionsPerIp, options.maxConnectionsPerIp) };
	}
	if (maxEventBytes !== undefined) {
		config = { ...config, maxEventBytes: Math.max(config.maxEventBytes, maxEventBytes) };
	}
}

export function registerSharedStreamSubscription(
	options: RegisterSharedStreamSubscriptionOptions
): SyncResult<void, SyncError> {
	const transportId = getTransportId(options.request);
	if (!transportId) {
		return err('bad_request', 'Missing required header: x-sync-transport-id.');
	}

	clearIdle(options.scope);
	touchTransport(transportId);

	const scopeTransports = transportIdsByScope.get(options.scope) ?? new Set<string>();
	scopeTransports.add(transportId);
	transportIdsByScope.set(options.scope, scopeTransports);

	const transportScopes = scopesByTransportId.get(transportId) ?? new Set<string>();
	transportScopes.add(options.scope);
	scopesByTransportId.set(transportId, transportScopes);

	const detailKey = subscriptionKey(transportId, options.scope);
	const holders = subscriptionDetails.get(detailKey)?.holders ?? new Map<string, Holder>();
	const holderId = new URL(options.request.url).searchParams.get('subscription') ?? '';
	holders.get(holderId)?.replay?.abort();
	const holder: Holder = { afterCursor: options.afterCursor };
	holders.set(holderId, holder);
	if (holderId) {
		const scopes = holderScopes.get(transportId) ?? new Map<string, string>();
		scopes.set(holderId, options.scope);
		holderScopes.set(transportId, scopes);
	}
	const detail: HeldSubscription = {
		holders,
		managerKey: options.managerKey,
		scope: options.scope,
		replayLimit: options.replayLimit,
		persistence: options.persistence,
		nextCursor: options.nextCursor
	};
	subscriptionDetails.set(detailKey, detail);

	const stream = streamsByTransportId.get(transportId);
	if (stream) {
		// Replays are per logical scope even though the physical stream is shared by the whole browser session.
		// Defer replay until after /connect can return the authoritative scope, otherwise the SSE event can race the client response.
		startReplay(stream, detail, holder, true);
	}

	return ok();
}

export function releaseSharedStreamSubscriptions(
	request: Request,
	holderIds: readonly string[]
): SyncResult<void, SyncError> {
	const transportId = getTransportId(request);
	if (!transportId) {
		return err('bad_request', 'Missing required header: x-sync-transport-id.');
	}
	const scopes = holderScopes.get(transportId);
	for (const holderId of holderIds) {
		const scope = scopes?.get(holderId);
		if (scope === undefined) {
			continue;
		}
		scopes?.delete(holderId);
		const detail = subscriptionDetails.get(subscriptionKey(transportId, scope));
		detail?.holders.get(holderId)?.replay?.abort();
		detail?.holders.delete(holderId);
		if (detail?.holders.size === 0) {
			removeSubscription(transportId, scope);
		}
	}
	if (scopes?.size === 0) {
		holderScopes.delete(transportId);
	}
	return ok();
}

export function publishSharedStreamEnvelope(envelope: SyncEnvelope): void {
	const transportIds = transportIdsByScope.get(envelope.scope);
	if (!transportIds || transportIds.size === 0) {
		return;
	}

	// Encode once per committed envelope. Fanout can be very hot when many tabs/stores watch the same scope.
	const frames = encodeSyncEnvelopeSseFrames(envelope, config.maxEventBytes);
	const positioned = envelope.pos !== undefined;
	let encoded: BufferedFrames | undefined;
	for (const transportId of transportIds) {
		const stream = streamsByTransportId.get(transportId);
		if (!stream) {
			continue;
		}
		// An envelope over the event size limit is never buffered: sending it below closes the stream at once.
		const buffered = stream.replays.get(envelope.scope)?.buffered;
		if (frames && buffered) {
			if (!buffered.has(envelope.cursor)) {
				encoded ??= { frames, bytes: frames.reduce((total, frame) => total + frame.byteLength, 0), positioned };
				buffered.set(envelope.cursor, encoded);
				stream.bufferedBytes += encoded.bytes;
				if (stream.bufferedBytes > MAX_BACKPRESSURE_BYTES) {
					stream.close();
				}
			}
			continue;
		}
		if (positioned || !stream.sentCursors.has(envelope.cursor)) {
			sendFrames(stream, frames);
		}
	}
}

export async function httpSharedSyncRelease(request: Request): Promise<Response> {
	const body: unknown = await request.json().catch(() => undefined);
	const releases = isRecord(body) ? body.releases : undefined;
	if (
		!Array.isArray(releases) ||
		releases.length === 0 ||
		releases.length > MAX_BATCH_CONNECTS ||
		!releases.every((id) => isString(id) && id.length > 0)
	) {
		return errorResponse(
			syncError(
				'bad_request',
				`Body must be { releases: [...] } with 1 to ${MAX_BATCH_CONNECTS} non-empty holder ids.`
			)
		);
	}
	const result = releaseSharedStreamSubscriptions(request, releases);
	return result.isErr() ? errorResponse(result.error) : jsonResponse({ isOk: true, isError: false, value: null });
}

export async function httpSharedSyncStream(request: Request): Promise<Response> {
	let heartbeat: ReturnType<typeof setInterval> | undefined;
	let streamState: StreamState | undefined;
	const pullWaiters = new Set<() => void>();
	const streamController = new AbortController();
	const streamSignal = AbortSignal.any([request.signal, streamController.signal]);

	const transportId = getTransportId(request);
	if (!transportId) {
		return errorResponse(syncError('bad_request', 'Missing required header: x-sync-transport-id.'));
	}
	const resolvedTransportId = transportId;

	const ip = getClientIp(request);
	if (!incrementIp(resolvedTransportId, ip)) {
		return errorResponse(syncError('rate_limited', 'Too many sync streams for this IP.'));
	}

	streamsByTransportId.get(resolvedTransportId)?.close();
	touchTransport(resolvedTransportId);

	const stream = new ReadableStream<Uint8Array>(
		{
			start(controller) {
				// The stream's own signal is its closed flag: teardown runs once, and `start` is only reached after the
				// connection was counted.
				function close(): void {
					if (streamController.signal.aborted) {
						return;
					}
					streamController.abort();
					request.signal.removeEventListener('abort', close);
					clearInterval(heartbeat);
					decrementIp(resolvedTransportId, ip);
					const ownsTransport = streamsByTransportId.get(resolvedTransportId) === state;
					if (ownsTransport) {
						streamsByTransportId.delete(resolvedTransportId);
					}
					clearStreamState(state);
					if (ownsTransport) {
						clearTransportTimer(resolvedTransportId);
						removeTransportSubscriptions(resolvedTransportId);
					}
					try {
						controller.close();
					} catch {}
				}

				function safeEnqueue(chunk: Uint8Array): void {
					if (streamController.signal.aborted) {
						return;
					}
					const queued = STREAM_HIGH_WATER_BYTES - (controller.desiredSize ?? STREAM_HIGH_WATER_BYTES);
					if (chunk.byteLength > MAX_SSE_FRAME_BYTES || queued + chunk.byteLength > MAX_BACKPRESSURE_BYTES) {
						close();
						return;
					}
					try {
						controller.enqueue(chunk);
					} catch {
						close();
					}
				}

				const state: StreamState = {
					signal: streamSignal,
					sentCursors: new Set(),
					sentCursorOrder: [],
					sentCursorStart: 0,
					replays: new Map(),
					headSamples: new Map(),
					bufferedBytes: 0,
					safeEnqueue,
					writable: () => (controller.desiredSize ?? 0) > 0,
					pulled: (signal) =>
						new Promise<void>((resolve) => {
							function wake(): void {
								pullWaiters.delete(wake);
								signal.removeEventListener('abort', wake);
								resolve();
							}
							pullWaiters.add(wake);
							signal.addEventListener('abort', wake, { once: true });
						}),
					close
				};
				streamState = state;
				streamsByTransportId.set(resolvedTransportId, state);

				safeEnqueue(
					encodeSseFrame('hello', {
						type: 'hello',
						transportId: resolvedTransportId,
						protocol: 1,
						heartbeatMs: config.heartbeatMs,
						managers: getRegisteredSharedStreamManagerKeys()
					})
				);
				// A hello that cannot be sent ended the stream: nothing of its lifetime is installed.
				if (streamController.signal.aborted) {
					return;
				}

				const ping = { type: 'ping' as const, transportId: resolvedTransportId, ts: 0 };
				heartbeat = setInterval(() => {
					// Reuse the heartbeat object; only the timestamp changes on this hot timer path.
					ping.ts = Date.now();
					touchTransport(resolvedTransportId);
					safeEnqueue(encodeSseFrame('ping', ping));
					sampleHeads(state, resolvedTransportId);
				}, config.heartbeatMs);
				unrefTimer(heartbeat);

				request.signal.addEventListener('abort', close, { once: true });
				if (request.signal.aborted) {
					close();
					return;
				}

				for (const scope of scopesByTransportId.get(resolvedTransportId) ?? []) {
					const detail = subscriptionDetails.get(subscriptionKey(resolvedTransportId, scope));
					if (detail) {
						for (const holder of detail.holders.values()) {
							startReplay(state, detail, holder, false);
						}
					}
				}
			},
			pull() {
				for (const wake of pullWaiters) {
					wake();
				}
			},
			cancel() {
				streamState?.close();
			}
		},
		{ highWaterMark: STREAM_HIGH_WATER_BYTES, size: (chunk) => chunk.byteLength }
	);

	return new Response(stream, {
		headers: {
			'content-type': 'text/event-stream; charset=utf-8',
			'cache-control': 'no-cache, no-transform',
			connection: 'keep-alive',
			'x-accel-buffering': 'no'
		}
	});
}

export function getSharedStreamConfig(): SharedStreamConfig {
	return config;
}

function getRegisteredSharedStreamManagerKeys(): readonly string[] {
	if (!cachedManagerKeys) {
		cachedManagerKeys = [...registeredManagers.keys()];
	}
	return cachedManagerKeys;
}

/** @internal Test isolation for the maintained source-level Vitest suite. */
export function resetSharedStreamForTests(): void {
	for (const stream of streamsByTransportId.values()) {
		stream.close();
	}
	for (const timer of [...transportTimers.values(), ...idleTimers.values()]) {
		clearTimeout(timer);
	}
	registeredManagers.clear();
	streamsByTransportId.clear();
	transportIdsByScope.clear();
	scopesByTransportId.clear();
	subscriptionDetails.clear();
	holderScopes.clear();
	transportTimers.clear();
	connectionsPerTransport.clear();
	idleTimers.clear();
	cachedManagerKeys = undefined;
	config = DEFAULT_CONFIG;
}

function sendFrames(stream: StreamState, frames: readonly Uint8Array[] | undefined): void {
	if (!frames) {
		stream.close();
		return;
	}
	for (const frame of frames) {
		stream.safeEnqueue(frame);
	}
}

function startReplay(stream: StreamState, held: HeldSubscription, holder: Holder, deferred: boolean): void {
	const { afterCursor } = holder;
	const { scope } = held;
	if (!afterCursor || stream.signal.aborted) {
		return;
	}

	// Register the replay now so live publishes buffer from registration and its sends queue behind the scope's
	// earlier replays. Reads run at once; only the sends are ordered.
	const record = stream.replays.get(scope) ?? {
		running: 0,
		sending: Promise.resolve(),
		buffered: new Map(),
		ended: new AbortController()
	};
	stream.replays.set(scope, record);
	record.running += 1;
	// A head read before the replay may predate what the replay sends.
	dropHeadSample(stream, scope);
	// The replay's one lifetime: its physical stream, its scope on that stream and its holder. Reading, sending and
	// failing all act only while it lasts.
	const owner = new AbortController();
	holder.replay = owner;
	const signal = AbortSignal.any([stream.signal, record.ended.signal, owner.signal]);
	const readOutbox = async () =>
		signal.aborted ? undefined : held.persistence.readAfter(scope, afterCursor, held.replayLimit + 1, { signal });
	const read = deferred
		? new Promise<void>((resolve) => unrefTimer(setTimeout(resolve, 0))).then(readOutbox)
		: readOutbox();
	record.sending = replaySubscription(stream, held, afterCursor, record, signal, record.sending, read);
}

async function replaySubscription(
	stream: StreamState,
	held: HeldSubscription,
	afterCursor: string,
	record: ScopeReplay,
	signal: AbortSignal,
	previous: Promise<void>,
	read: Promise<ManagerOutboxRead | undefined>
): Promise<void> {
	try {
		const [, replay] = await Promise.all([previous, waitUnlessAborted(read, signal)]);
		const envelopes = !replay
			? []
			: !replay.cursorFound || replay.envelopes.length > held.replayLimit
				? [buildResetEnvelope(held.managerKey, held.scope, afterCursor, held.nextCursor())]
				: replay.envelopes;
		for (const envelope of envelopes) {
			// A replayed envelope supersedes the live copy buffered meanwhile, whether or not the stream already sent it.
			const sent = await sendWhenWritable(stream, signal, () => {
				dropBuffered(stream, record, envelope.cursor, record.buffered.get(envelope.cursor));
				sendEnvelope(stream, envelope);
			});
			if (!sent) {
				break;
			}
		}
		// Only the last running replay of a scope sends its buffer, also when its own holder left meanwhile; one that
		// starts meanwhile takes over the rest. Live envelopes published while this loop waits join the buffer, and the
		// record ends in the turn the loop does.
		while (record.running === 1 && record.buffered.size > 0) {
			if (!(await sendWhenWritable(stream, record.ended.signal, () => sendFirstBuffered(stream, record)))) {
				return;
			}
		}
	} catch (cause) {
		// Terminal in the turn the failure is seen, before the slot is given up: no live envelope follows it.
		return failReplay(stream, held, afterCursor, signal, cause);
	} finally {
		if (!record.ended.signal.aborted) {
			record.running -= 1;
			if (record.running === 0) {
				endReplay(stream, held.scope);
				// The last running replay of a scope samples its head even when its own holder was cancelled. The sample
				// belongs to the scope, which other holders may still keep; the cancelled replay itself sends nothing more.
				await sampleHead(stream, held);
			}
		}
	}
}

// Sends when the stream can take a frame and the signal has not aborted; false when it aborted first.
async function sendWhenWritable(stream: StreamState, signal: AbortSignal, send: () => void): Promise<boolean> {
	while (!signal.aborted) {
		if (stream.writable()) {
			send();
			return true;
		}
		await stream.pulled(signal);
	}
	return false;
}

// An envelope with a position is always sent: stores order and deduplicate it by position, so the stream never has to
// know who received it. One without a position keeps the 2.2.0 window: the stream sends a cursor once after a replay
// carried it. Live sends only consult the window; replayed and drained sends also enter it.
function sendEnvelope(stream: StreamState, envelope: SyncEnvelope): void {
	if (envelope.pos !== undefined || rememberSentCursor(stream, envelope.cursor)) {
		sendFrames(stream, encodeSyncEnvelopeSseFrames(envelope, config.maxEventBytes));
	}
}

function sendFirstBuffered(stream: StreamState, record: ScopeReplay): void {
	if (record.running !== 1) {
		return;
	}
	for (const [cursor, buffered] of record.buffered) {
		dropBuffered(stream, record, cursor, buffered);
		if (buffered.positioned || rememberSentCursor(stream, cursor)) {
			sendFrames(stream, buffered.frames);
		}
		return;
	}
}

function dropBuffered(
	stream: StreamState,
	record: ScopeReplay,
	cursor: string,
	buffered: BufferedFrames | undefined
): void {
	if (buffered) {
		record.buffered.delete(cursor);
		stream.bufferedBytes -= buffered.bytes;
	}
}

// Ends the scope's replay and resets and closes the stream, then reports; the application's hook never gates recovery.
function failReplay(
	stream: StreamState,
	held: HeldSubscription,
	afterCursor: string,
	signal: AbortSignal,
	cause: unknown
): Promise<void> | undefined {
	// A replay whose holder, scope or stream already ended has nobody left to recover.
	if (signal.aborted) {
		return undefined;
	}
	endReplay(stream, held.scope);
	sendEnvelope(
		stream,
		buildResetEnvelope(held.managerKey, held.scope, afterCursor, held.nextCursor(), 'replay_failed')
	);
	stream.close();
	return reportSharedStreamError(held.managerKey, held.scope, 'stream.replay', normalizeSyncError(cause));
}

function endReplay(stream: StreamState, scope: string): void {
	const record = stream.replays.get(scope);
	if (!record) {
		return;
	}
	for (const { bytes } of record.buffered.values()) {
		stream.bufferedBytes -= bytes;
	}
	record.buffered.clear();
	stream.replays.delete(scope);
	record.ended.abort();
}

function dropHeadSample(stream: StreamState, scope: string): void {
	stream.headSamples.get(scope)?.abort();
	stream.headSamples.delete(scope);
}

// Samples the head of every held scope with no replay running; the last running replay of a scope samples it when it ends.
function sampleHeads(stream: StreamState, transportId: string): void {
	for (const scope of scopesByTransportId.get(transportId) ?? []) {
		const held = subscriptionDetails.get(subscriptionKey(transportId, scope));
		if (held && !stream.replays.has(scope)) {
			sampleHead(stream, held).catch(() => undefined);
		}
	}
}

// Sends the scope's head unless the scope was released, a replay of it started or the stream closed meanwhile.
async function sampleHead(stream: StreamState, held: HeldSubscription): Promise<void> {
	const { managerKey, persistence, scope } = held;
	if (!persistence.head || stream.headSamples.has(scope)) {
		return;
	}
	const sample = new AbortController();
	stream.headSamples.set(scope, sample);
	try {
		const head = await persistence.head(scope, { signal: AbortSignal.any([stream.signal, sample.signal]) });
		if (head && !sample.signal.aborted) {
			const frame = encodeSseFrame('head', { managerKey, scope, pos: head.pos });
			// The head is only a hint: a long scope that makes its frame exceed the bound skips it instead of closing the
			// stream (the scope's chunked envelopes are bounded by their chunks, not by the scope).
			if (frame.byteLength <= MAX_SSE_FRAME_BYTES) {
				stream.safeEnqueue(frame);
			}
		}
	} catch (cause) {
		await reportSharedStreamError(managerKey, scope, 'stream.head', normalizeSyncError(cause));
	} finally {
		if (stream.headSamples.get(scope) === sample) {
			stream.headSamples.delete(scope);
		}
	}
}

function rememberSentCursor(stream: StreamState, cursor: string): boolean {
	if (stream.sentCursors.has(cursor)) {
		return false;
	}
	stream.sentCursors.add(cursor);
	stream.sentCursorOrder.push(cursor);
	if (stream.sentCursorOrder.length - stream.sentCursorStart > 4096) {
		const staleCursor = stream.sentCursorOrder[stream.sentCursorStart];
		stream.sentCursorStart += 1;
		if (staleCursor !== undefined) {
			stream.sentCursors.delete(staleCursor);
		}
	}
	if (stream.sentCursorStart > 1024 && stream.sentCursorStart * 2 > stream.sentCursorOrder.length) {
		stream.sentCursorOrder.splice(0, stream.sentCursorStart);
		stream.sentCursorStart = 0;
	}
	return true;
}

function clearStreamState(stream: StreamState): void {
	stream.sentCursors.clear();
	stream.sentCursorOrder.length = 0;
	stream.sentCursorStart = 0;
	for (const scope of stream.replays.keys()) {
		endReplay(stream, scope);
	}
	for (const sample of stream.headSamples.values()) {
		sample.abort();
	}
	stream.headSamples.clear();
}

function buildResetEnvelope(
	managerKey: string,
	scope: string,
	previousCursor: string,
	cursor: string,
	reason: ResetManifest['reason'] = 'retention_gap'
): SyncEnvelope {
	const manifest: ResetManifest = {
		scope,
		reason,
		previousCursor,
		nextCursor: cursor
	};
	return {
		managerKey,
		scope,
		cursor,
		changes: [
			{
				type: 'reset',
				manifest
			}
		],
		reset: manifest
	};
}

function getTransportId(request: Request): string | null {
	return request.headers.get('x-sync-transport-id');
}

function getClientIp(request: Request): string {
	const forwarded = request.headers.get('x-forwarded-for') ?? request.headers.get('x-real-ip');
	if (forwarded) {
		const first = forwarded.split(',')[0]?.trim();
		if (first) {
			return first;
		}
	}
	return new URL(request.url).hostname || 'unknown';
}

function subscriptionKey(transportId: string, scope: string): string {
	return JSON.stringify([transportId, scope]);
}

function getTransportTtlMs(): number {
	return Math.max(config.heartbeatMs * 3, 60_000);
}

function touchTransport(transportId: string): void {
	clearTimeout(transportTimers.get(transportId));
	transportTimers.set(transportId, unrefTimer(setTimeout(() => evictTransport(transportId), getTransportTtlMs())));
}

function clearTransportTimer(transportId: string): void {
	clearTimeout(transportTimers.get(transportId));
	transportTimers.delete(transportId);
}

function incrementIp(transportId: string, ip: string): boolean {
	const connections = connectionsPerTransport.get(transportId) ?? new Map<string, number>();
	const current = connections.get(ip) ?? 0;
	if (current >= config.maxConnectionsPerIp) {
		connectionsPerTransport.set(transportId, connections);
		return false;
	}
	connections.set(ip, current + 1);
	connectionsPerTransport.set(transportId, connections);
	return true;
}

function decrementIp(transportId: string, ip: string): void {
	const connections = connectionsPerTransport.get(transportId);
	if (!connections) {
		return;
	}
	const current = connections.get(ip) ?? 0;
	if (current <= 1) {
		connections.delete(ip);
	} else {
		connections.set(ip, current - 1);
	}
	if (connections.size === 0) {
		connectionsPerTransport.delete(transportId);
	}
}

function evictTransport(transportId: string): void {
	streamsByTransportId.get(transportId)?.close();
	streamsByTransportId.delete(transportId);
	clearTransportTimer(transportId);
	removeTransportSubscriptions(transportId);
}

function removeTransportSubscriptions(transportId: string): void {
	for (const scope of scopesByTransportId.get(transportId) ?? []) {
		removeSubscription(transportId, scope);
	}
	holderScopes.delete(transportId);
}

function removeSubscription(transportId: string, scope: string): void {
	const detailKey = subscriptionKey(transportId, scope);
	const detail = subscriptionDetails.get(detailKey);
	subscriptionDetails.delete(detailKey);
	if (detail) {
		for (const [holderId, holder] of detail.holders) {
			holder.replay?.abort();
			holderScopes.get(transportId)?.delete(holderId);
		}
		detail.holders.clear();
	}
	const stream = streamsByTransportId.get(transportId);
	if (stream) {
		endReplay(stream, scope);
		dropHeadSample(stream, scope);
	}
	const scopes = scopesByTransportId.get(transportId);
	scopes?.delete(scope);
	if (scopes?.size === 0) {
		scopesByTransportId.delete(transportId);
		holderScopes.delete(transportId);
	}
	const transportIds = transportIdsByScope.get(scope);
	transportIds?.delete(transportId);
	if (transportIds && transportIds.size > 0) {
		return;
	}
	transportIdsByScope.delete(scope);
	if (detail) {
		markIdle(detail.managerKey, scope);
	}
}

function markIdle(managerKey: string, scope: string): void {
	clearIdle(scope);
	const manager = registeredManagers.get(managerKey);
	if (!manager?.onScopeIdle) {
		return;
	}
	if (manager.idleTtlMs <= 0) {
		notifyScopeIdle(managerKey, scope);
		return;
	}
	idleTimers.set(scope, unrefTimer(setTimeout(() => notifyScopeIdle(managerKey, scope), manager.idleTtlMs)));
}

function clearIdle(scope: string): void {
	clearTimeout(idleTimers.get(scope));
	idleTimers.delete(scope);
}

function notifyScopeIdle(managerKey: string, scope: string): void {
	idleTimers.delete(scope);
	try {
		registeredManagers.get(managerKey)?.onScopeIdle?.(scope);
	} catch (cause) {
		reportSharedStreamError(managerKey, scope, 'stream.onScopeIdle', normalizeSyncError(cause)).catch(
			() => undefined
		);
	}
}

async function reportSharedStreamError(
	managerKey: string,
	scope: string,
	method: string,
	errorValue: SyncError
): Promise<void> {
	try {
		await registeredManagers.get(managerKey)?.handleError?.(errorValue, {
			manager: managerKey,
			method,
			scope
		});
	} catch {}
}

function unrefTimer<TTimer extends ReturnType<typeof setTimeout>>(timer: TTimer): TTimer {
	if (isUnrefableTimer(timer)) {
		timer.unref();
	}
	return timer;
}

export function jsonResponse<TBody>(body: TBody, status = 200): Response {
	return new Response(JSON.stringify(body), {
		status,
		headers: JSON_HEADERS
	});
}

export function errorResponse(error: SyncError): Response {
	return jsonResponse(syncHttpError(error), syncErrorToHttpStatus(error));
}
