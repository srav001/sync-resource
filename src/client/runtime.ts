import { isFiniteNumber, isRecord, isString } from '../shared/guards.ts';
import {
	isSyncHttpResult,
	normalizeSyncError,
	type ResetManifest,
	type SyncEnvelope,
	type SyncError,
	type SyncHttpOk,
	type SyncPosition
} from '../shared/index.ts';
import { waitUnlessAborted } from '../shared/order.ts';
import { isSyncPosition, MAX_BATCH_CONNECTS, syncErrorCodeFromHttpStatus } from '../shared/protocol.ts';
import { err, ok } from '../shared/result.ts';
import type { SyncResult } from '../shared/result.ts';
import {
	MAX_SSE_FRAME_BYTES,
	parseSseEvent,
	parseSyncEnvelopeChunkJson,
	parseSyncEnvelopeJson,
	type SyncEnvelopeChunk
} from '../shared/sse.ts';
import type { RuntimeTransport, SubscriptionIdentity, SyncCacheConfiguration, SyncRuntime } from './types.ts';

export interface CreateRuntimeOptions {
	readonly fetch?: typeof fetch;
	readonly cache: SyncRuntime['cache'];
	readonly streamUrl?: string;
	readonly connectUrl?: string;
	readonly releaseUrl?: string;
	readonly batchConnect?: boolean;
	now?(this: void): number;
	createId?(this: void, prefix: string): string;
	readonly transport?: RuntimeTransport;
}

export interface ConfigureSyncOptions extends Omit<CreateRuntimeOptions, 'cache'> {
	readonly cache: SyncCacheConfiguration;
}

interface RuntimeTransportWithDispose extends RuntimeTransport {
	dispose?(): void;
}

type SubscribeOptions = Parameters<RuntimeTransport['subscribe']>[0];

// One subscribe() call's place in an entry. Subscribers are keyed by their envelope handler, so a store's retried
// registration replaces its earlier lease instead of adding a second subscriber.
interface SubscriberLease extends Pick<
	SubscribeOptions,
	'onEnvelope' | 'onReconnect' | 'onRegistered' | 'onHead' | 'getCursor' | 'getPosition'
> {
	detach(): void;
}

// What the entry registered with: the cursor it replays from and, when a subscriber held a position, that position (the
// lowest of its epoch among the subscribers).
interface RegistrationPlan {
	readonly cursor: string | undefined;
	readonly position: SyncPosition | undefined;
}

// One registration effort of an entry, from its first request to the answer that settles it. A demand that arrives
// while its requests are in flight sets `again`: the effort builds and sends once more before it settles.
interface Round {
	controller: AbortController;
	again: boolean;
	readonly result: Promise<SyncResult<void, SyncError>>;
	settle(this: void, result: SyncResult<void, SyncError>): void;
}

// The registration of an entry, whole: `queued` has not built its plan yet (the round reads the subscribers when it
// builds, which answers every demand made before that), `planned` has its plan captured and not yet sent (a demand then
// needs one more request), `sent` has it in flight, `confirmed` was answered, and `retrying` failed and waits for its
// timer (the request that follows reads the subscribers when it builds).
type Registration =
	| { readonly tag: 'idle' }
	| { readonly tag: 'queued'; readonly round: Round }
	| { readonly tag: 'planned'; readonly round: Round; readonly planned: PlannedRegistration }
	| {
			readonly tag: 'sent';
			readonly round: Round;
			readonly plan: RegistrationPlan;
			// The subscribers the registration does not serve; each is told to read again once the request is confirmed.
			readonly refresh: Set<SubscriberLease>;
	  }
	| { readonly tag: 'confirmed'; readonly plan: RegistrationPlan }
	| { readonly tag: 'retrying'; readonly timer: ReturnType<typeof setTimeout> };

// What the server announces about a scope: its newest position.
interface SyncHead {
	readonly managerKey: string;
	readonly scope: string;
	readonly pos: SyncPosition;
}

// The one entry of a (manager key, requested scope, connect url): every subscriber of that scope shares it, and it
// holds one registration with the server, under the holder id `id`.
interface LogicalSubscription {
	readonly id: string;
	readonly key: string;
	requests: number;
	// Whether the server holds a registration of the entry that a release must remove.
	held: boolean;
	readonly connectUrl: string;
	readonly managerKey: string;
	readonly subscribers: Map<SubscribeOptions['onEnvelope'], SubscriberLease>;
	registration: Registration;
	// What the entry covers, for deciding whether a joiner is served by its registration. The highest position delivered
	// per epoch (a duplicate or older envelope never lowers it, and a new registration only raises it), and, for
	// envelopes without a position, the cursor of the last one in arrival order, starting from the registration's.
	readonly positions: Map<string, number>;
	lastCursor: string | undefined;
	// The cursors the server refused to continue from (a retention gap named them): a subscriber that still reports one
	// neither decides a registration nor fits it. Only cursors a current subscriber reports are kept.
	readonly refused: Set<string>;
	// The cursors of the registrations that left a subscriber unserved: a subscriber that still reports one names the
	// epoch only when no other can. The subscriber that was told to read again decides the next registration, so one
	// that holds an epoch the server no longer has cannot decide every time. Only cursors a subscriber reports are kept.
	readonly passed: Set<string>;
	// The scope the server confirmed (the requested one until then); envelopes are routed by it.
	scope: string;
	scopeConfirmed: boolean;
	// Envelopes received before the server confirms the scope; 'overflowed' once more arrived than the buffer holds.
	pending: SyncEnvelope[] | 'overflowed';
	// The newest head per scope received before the server confirms the scope; delivered at confirmation.
	readonly heads: Map<string, SyncPosition>;
	retryAttempt: number;
}

// An entry waiting for the next flush, which builds its registration from the subscribers it holds then.
type ConnectResult = SyncResult<SyncHttpOk<{ readonly scope?: unknown }>, SyncError>;

interface QueuedConnect {
	readonly entry: LogicalSubscription;
	readonly round: Round;
	readonly signal: AbortSignal;
	resolve(this: void, result: ConnectResult): void;
	reject(this: void, cause: unknown): void;
}

interface BatchedConnect extends Pick<QueuedConnect, 'entry' | 'resolve' | 'reject'> {
	readonly path: string;
}

// The chunks of the one envelope being assembled, with the characters they hold so far.
interface ChunkSet {
	readonly id: string;
	readonly chunks: string[];
	readonly total: number;
	readonly totalBytes: number;
	received: number;
	chars: number;
}

// This tab's attempt to own the shared stream. Everything that belongs to it lives here, so a continuation that
// outlived its attempt can only reach its own members: it re-checks `this.attempt === attempt` after each callback or
// await and acts on nothing of the attempt that replaced it.
interface OwnershipAttempt {
	// Settles once the attempt knows whether this tab streams (after its first stream attempt, when another tab owns
	// it, or when the attempt ends); registrations wait for it.
	readonly gate: Promise<void>;
	openGate(this: void): void;
	// The stream request in flight or open, and the relay that shares it with the other tabs.
	controller?: AbortController;
	broadcast?: BroadcastChannel;
	// Ends the Web Lock the attempt holds.
	releaseLock?: () => void;
}

const TRANSPORT_ID_STORAGE_KEY = 'sync-resource:transport-id';
const OWNER_STORAGE_KEY = 'sync-resource:owner';
const OWNER_HEARTBEAT_MS = 3000;
const OWNER_EXPIRES_MS = 10_000;
const LOGICAL_CONNECT_TIMEOUT_MS = 30_000;
const MAX_REGISTRATION_HOLD_MS = 2_000;
const MAX_STREAM_RECONNECT_MS = 60_000;
const MAX_REGISTRATION_RETRY_MS = 30_000;
const BROADCAST_CHANNEL = 'sync-resource:v2:transport';
const CACHE_SWEEP_DELAY_MS = 60_000;
const LOCK_NAME = 'sync-resource:transport';
const MAX_PENDING_SCOPE_ENVELOPES = 256;
const sseTextEncoder = new TextEncoder();
function backoffDelay(attempt: number, maxMs: number): number {
	const baseDelay = Math.min(1000 * Math.pow(2, attempt), maxMs);
	const jitteredDelay = baseDelay + (Math.random() * 2 - 1) * baseDelay * 0.2;
	return Math.max(0, Math.min(maxMs, Math.round(jitteredDelay)));
}

function isConnectScope<TValue>(value: TValue): value is TValue & { readonly scope: string } {
	return isRecord(value) && isString(value.scope);
}

function isBatchPayload<TValue>(value: TValue): value is TValue & { readonly results: readonly unknown[] } {
	return isRecord(value) && Array.isArray(value.results);
}

function isBatchResult<TValue>(value: TValue): value is TValue & { readonly status: number; readonly body?: unknown } {
	return (
		isRecord(value) && Number.isInteger(value.status) && Number(value.status) >= 200 && Number(value.status) <= 599
	);
}

function isOwnerRecord<TValue>(
	value: TValue
): value is TValue & { readonly ownerId: string; readonly expires: number } {
	return isRecord(value) && isString(value.ownerId) && isFiniteNumber(value.expires);
}

// Default runtime transport uses one browser-session stream,
// plus logical manager/scope subscriptions registered through manager-specific /connect routes.
class BrowserSessionRuntimeTransport implements RuntimeTransportWithDispose {
	private readonly fetchImpl: typeof fetch;
	private readonly streamUrl: string;
	private readonly connectUrl: string;
	private readonly releaseUrl: string;
	private readonly batchConnect: boolean;
	private transportId: string;
	private readonly clientId: string;
	private readonly subscriptions = new Map<string, LogicalSubscription>();
	// Closed entries whose registration request is still in flight: a late answer must not recreate a holder.
	private readonly retired = new Set<LogicalSubscription>();
	private queuedConnects: QueuedConnect[] = [];
	private queuedReleases: string[] = [];
	private readonly pagehide = (event: PageTransitionEvent) => {
		if (!event.persisted) {
			this.releaseOnExit();
		}
	};
	private registrationHolds = 0;
	private registrationHoldTimer: ReturnType<typeof setTimeout> | undefined;
	private readonly tabId: string;
	private readonly createId: (prefix: string) => string;
	// The live ownership attempt; callbacks of an attempt that ended act on nothing.
	private attempt: OwnershipAttempt | undefined;
	private disposed = false;
	private isOwner = false;

	private reconnectAttempt = 0;
	private reconnectTimer: ReturnType<typeof setTimeout> | undefined;
	private ownerHeartbeatTimer: ReturnType<typeof setInterval> | undefined;

	constructor(
		fetchImpl: typeof fetch,
		streamUrl: string,
		connectUrl: string,
		releaseUrl: string,
		batchConnect: boolean,
		clientId: string,
		createId: (prefix: string) => string
	) {
		this.fetchImpl = fetchImpl;
		this.streamUrl = streamUrl;
		this.connectUrl = connectUrl;
		this.releaseUrl = releaseUrl;
		this.batchConnect = batchConnect;
		this.clientId = clientId;
		this.createId = createId;
		this.tabId = createId('tab');
		this.transportId = createId('transport');
	}

	async subscribe(options: SubscribeOptions): Promise<SyncResult<() => void, SyncError>> {
		// The caller's object is read once, here; nothing below reads it again.
		const {
			connectUrl,
			managerKey,
			scope,
			signal,
			getCursor,
			getPosition,
			onEnvelope,
			onReconnect,
			onRegistered,
			onHead
		} = options;
		if (signal.aborted) {
			return subscriptionAborted();
		}
		// Caller callbacks run before anything is installed; an abort they cause answers aborted.
		const cursor = getCursor?.();
		const position = getPosition?.();
		const key = subscriptionKey({ managerKey, scope, connectUrl });
		const joined = this.subscriptions.get(key);
		const entry: LogicalSubscription = joined ?? {
			id: this.createId('subscription'),
			key,
			requests: 0,
			held: false,
			connectUrl,
			managerKey,
			registration: { tag: 'idle' },
			positions: new Map(),
			lastCursor: undefined,
			refused: new Set(),
			passed: new Set(),
			scope,
			scopeConfirmed: false,
			pending: [],
			heads: new Map(),
			retryAttempt: 0,
			subscribers: new Map<SubscribeOptions['onEnvelope'], SubscriberLease>()
		};
		if (signal.aborted) {
			return subscriptionAborted();
		}
		this.subscriptions.set(key, entry);
		const unsubscribe = () => this.unsubscribe(entry, lease);
		const lease: SubscriberLease = {
			onEnvelope,
			onReconnect,
			onRegistered,
			onHead,
			getCursor,
			getPosition,
			detach: () => signal.removeEventListener('abort', unsubscribe)
		};
		// The installed subscriber lives until its signal aborts or a same-handler subscribe() replaces it.
		entry.subscribers.get(onEnvelope)?.detach();
		entry.subscribers.set(onEnvelope, lease);
		// Armed before the transport starts: a fetch may abort the signal synchronously, and that removes the lease.
		signal.addEventListener('abort', unsubscribe, { once: true });
		this.start();
		if (signal.aborted) {
			return subscriptionAborted();
		}
		if (joined) {
			this.admitJoiner(entry, lease, cursor, position);
		}

		const ready = await waitUnlessAborted(this.registered(entry), signal);
		// An abort removes the installed subscriber through its own listener, unless a replacement already owns it.
		if (!ready || signal.aborted) {
			return subscriptionAborted();
		}
		if (ready.isOk()) {
			return ok(unsubscribe);
		}
		// A failed registration keeps its subscriber so the transport retries it; the store's abort signal removes it.
		if (ready.error.code === 'aborted') {
			unsubscribe();
		}
		return ready;
	}

	dispose(): void {
		if (this.disposed) {
			return;
		}
		this.releaseOnExit();
		this.disposed = true;
		clearTimeout(this.registrationHoldTimer);
		this.endAttempt();
		for (const entry of this.subscriptions.values()) {
			if (entry.requests > 0) {
				this.retired.add(entry);
			}
			cancelRegistration(entry);
			for (const lease of entry.subscribers.values()) {
				lease.detach();
			}
		}
		this.subscriptions.clear();
		this.flushConnects();
	}

	// Registers the scope again from its subscribers' lowest position. Safe to call at any time: a request that arrives
	// while one is in flight is never dropped, and one that arrives before the next registration is built is covered
	// by it.
	requestReplay(subscription: SubscriptionIdentity): void {
		const entry = this.subscriptions.get(subscriptionKey(subscription));
		if (entry) {
			this.demandRegistration(entry);
		}
	}

	private isActive(entry: LogicalSubscription): boolean {
		return this.subscriptions.get(entry.key) === entry;
	}

	private isLive(entry: LogicalSubscription): boolean {
		return !this.disposed && this.isActive(entry);
	}

	// A joiner the registration does not serve is told to read again, once the request that is in flight is confirmed;
	// one that is served but holds a lower position than the entry delivered needs the entry to register once more
	// from it.
	private admitJoiner(
		entry: LogicalSubscription,
		lease: SubscriberLease,
		cursor: string | undefined,
		position: SyncPosition | undefined
	): void {
		const { registration } = entry;
		if (registration.tag === 'planned') {
			// Its plan was captured without this joiner: one more request reads it.
			registration.round.again = true;
			return;
		}
		if (registration.tag !== 'sent' && registration.tag !== 'confirmed') {
			return;
		}
		// A registration whose own cursor the server refused replayed nothing, so it proves nothing about a joiner.
		const { plan } = registration;
		const refused =
			cursor !== undefined &&
			(entry.refused.has(cursor) || (plan.cursor !== undefined && entry.refused.has(plan.cursor)));
		if (refused || !fits(plan.position?.[0], entry.lastCursor, cursor, position)) {
			if (registration.tag === 'sent') {
				registration.refresh.add(lease);
			} else {
				notify(() => lease.onEnvelope(resetEnvelope(entry)));
			}
		} else if (position && position[1] < (entry.positions.get(position[0]) ?? 0)) {
			this.demandRegistration(entry);
		}
	}

	private demandRegistration(entry: LogicalSubscription): void {
		const { registration } = entry;
		switch (registration.tag) {
			// Reading the subscribers clears the mark, so only a demand made while or after they are read costs a request.
			case 'queued':
			case 'planned':
			case 'sent':
				registration.round.again = true;
				break;
			case 'idle':
			case 'confirmed':
				this.startRegistration(entry);
		}
	}

	// Starts a registration nobody awaits. It settles with a result and never rejects, so the handler only ends the chain.
	private startRegistration(entry: LogicalSubscription): void {
		this.register(entry).catch(() => undefined);
	}

	// The result of the entry's registration: the answer that confirmed it, or else that of the round in flight or of one
	// that starts now.
	private registered(entry: LogicalSubscription): Promise<SyncResult<void, SyncError>> {
		return entry.registration.tag === 'confirmed' ? Promise.resolve(ok(undefined)) : this.register(entry);
	}

	private register(entry: LogicalSubscription): Promise<SyncResult<void, SyncError>> {
		const { registration } = entry;
		switch (registration.tag) {
			case 'queued':
			case 'planned':
			case 'sent':
				return registration.round.result;
			case 'retrying':
				clearTimeout(registration.timer);
		}
		let settle: Round['settle'] = () => {};
		const result = new Promise<SyncResult<void, SyncError>>((resolve) => {
			settle = resolve;
		});
		const round: Round = { controller: new AbortController(), again: false, result, settle };
		this.runRound(entry, round).catch((cause) =>
			round.settle(err('internal', cause instanceof Error ? cause.message : String(cause), { cause }))
		);
		return result;
	}

	// Sends the entry's registration until no demand is left, then records how it ended. A failed round is retried with
	// backoff, which builds from the subscribers as well.
	private async runRound(entry: LogicalSubscription, round: Round): Promise<void> {
		let result: SyncResult<void, SyncError> = subscriptionAborted();
		while (this.isLive(entry)) {
			round.again = false;
			round.controller = new AbortController();
			entry.pending = [];
			entry.registration = { tag: 'queued', round };
			result = await this.sendRound(entry, round);
			if (result.isOk()) {
				this.resetUnservedSubscribers(entry);
			}
			// A physical reconnect aborts its request, and a demand that arrived after the request was built needs another
			// one. A request that failed waits for its backoff instead: the retry reads the subscribers when it builds.
			if (!round.again || !this.isLive(entry) || (result.isErr() && result.error.code !== 'aborted')) {
				break;
			}
		}
		if (!this.isLive(entry)) {
			round.settle(subscriptionAborted());
			return;
		}
		const { registration } = entry;
		if (result.isOk() && registration.tag === 'sent') {
			entry.registration = { tag: 'confirmed', plan: registration.plan };
			entry.retryAttempt = 0;
			const head = entry.heads.get(entry.scope);
			entry.heads.clear();
			if (head) {
				for (const lease of entry.subscribers.values()) {
					notify(() => lease.onHead?.(head));
				}
			}
			for (const lease of entry.subscribers.values()) {
				notify(() => lease.onRegistered?.());
			}
		} else if (result.isErr() && result.error.code !== 'aborted') {
			entry.registration = {
				tag: 'retrying',
				timer: setTimeout(
					() => this.startRegistration(entry),
					backoffDelay(entry.retryAttempt++, MAX_REGISTRATION_RETRY_MS)
				)
			};
		} else {
			entry.registration = { tag: 'idle' };
		}
		round.settle(result);
	}

	// The request is confirmed: the subscribers it does not serve that are still installed read everything again.
	private resetUnservedSubscribers(entry: LogicalSubscription): void {
		const { registration } = entry;
		if (registration.tag !== 'sent') {
			return;
		}
		if (registration.refresh.size > 0 && registration.plan.cursor !== undefined) {
			entry.passed.add(registration.plan.cursor);
		}
		for (const lease of registration.refresh) {
			if (entry.subscribers.get(lease.onEnvelope) === lease) {
				notify(() => lease.onEnvelope(resetEnvelope(entry)));
			}
		}
	}

	// One request of the round, ended by its answer, its abort or its timeout.
	private sendRound(entry: LogicalSubscription, round: Round): Promise<SyncResult<void, SyncError>> {
		const { controller } = round;
		const timeoutError = err('timeout', 'Realtime subscription timed out.');
		const timer = setTimeout(() => controller.abort(timeoutError), LOGICAL_CONNECT_TIMEOUT_MS);
		return waitUnlessAborted(this.connectLogicalSubscription(entry, round, controller.signal), controller.signal)
			.then(
				(result) => result ?? (controller.signal.reason === timeoutError ? timeoutError : subscriptionAborted())
			)
			.finally(() => clearTimeout(timer));
	}

	private async connectLogicalSubscription(
		entry: LogicalSubscription,
		round: Round,
		signal: AbortSignal
	): Promise<SyncResult<void, SyncError>> {
		try {
			// The server drops a transport's registrations when its stream is replaced or closed, so the owner registers
			// after its first stream attempt; opening the stream would otherwise abort and re-send every registration.
			await this.attempt?.gate;
			if (signal.aborted) {
				return subscriptionAborted();
			}
			let connected: ConnectResult;
			if (isBatchable(entry.connectUrl, this.connectUrl) && this.batchConnect) {
				connected = await this.sendBatchedConnect(entry, round, signal);
			} else {
				const url = this.registrationUrl(entry, round, signal);
				if (!url) {
					return subscriptionAborted();
				}
				connected = await this.sendDirectConnect(entry, url);
			}
			if (signal.aborted) {
				return subscriptionAborted();
			}
			if (connected.isErr()) {
				return connected;
			}
			// Only the server can confirm scope: manager.scope(params) can differ from frontend params.
			if (!isConnectScope(connected.value.value)) {
				return err('internal', 'Sync connect response must include a scope.');
			}
			entry.scope = connected.value.value.scope;
			entry.scopeConfirmed = true;
			const { pending } = entry;
			entry.pending = [];
			if (pending === 'overflowed') {
				// Envelopes of the entry were dropped, so every subscriber learns it the way a retention gap tells it.
				this.deliver(entry, resetEnvelope(entry));
			} else {
				for (const envelope of pending) {
					if (envelope.scope === entry.scope) {
						this.deliver(entry, envelope);
					}
				}
			}
			return ok(undefined);
		} catch (cause) {
			if (signal.aborted) {
				return subscriptionAborted();
			}
			return err('internal', cause instanceof Error ? cause.message : String(cause), { cause });
		}
	}

	// The registration that brings every subscriber of the entry current: reads what they hold now, which may end the
	// round (a cursor getter may have removed the last subscriber), then marks it sent. A demand that arrives after
	// this point needs one more round. Undefined when the round ended.
	private registrationUrl(entry: LogicalSubscription, round: Round, signal: AbortSignal): string | undefined {
		const planned = planRegistration(entry, round);
		if (signal.aborted) {
			return undefined;
		}
		this.markSent(entry, round, planned);
		return urlWithCursor(entry.connectUrl, planned.plan.cursor, entry.id);
	}

	// Records the registration the round sends. No caller code runs here: nothing can end the round between the
	// check that admitted it and the request.
	private markSent(entry: LogicalSubscription, round: Round, { plan, refresh }: PlannedRegistration): void {
		entry.registration = { tag: 'sent', round, plan, refresh };
		entry.held = true;
		if (plan.position) {
			const [epoch, seq] = plan.position;
			entry.positions.set(epoch, Math.max(seq, entry.positions.get(epoch) ?? seq));
		}
		entry.lastCursor = plan.cursor;
	}

	// Stores hold registrations while they read, so the registrations that follow a burst of reads go out together.
	holdRegistrations(): () => void {
		this.registrationHolds += 1;
		let released = false;
		return () => {
			if (released) {
				return;
			}
			released = true;
			this.registrationHolds -= 1;
			if (this.registrationHolds === 0) {
				// A task later, so the registration a store queues right after its read joins this batch.
				setTimeout(() => this.flushConnects(), 0);
			}
		};
	}

	private async request<T>(
		url: string,
		init: Omit<RequestInit, 'signal' | 'headers'>,
		read: (response: Response) => Promise<T>
	): Promise<T> {
		const controller = new AbortController();
		const timer = setTimeout(() => controller.abort(), LOGICAL_CONNECT_TIMEOUT_MS);
		try {
			return await read(
				await this.fetchImpl(url, { ...init, headers: this.connectHeaders(), signal: controller.signal })
			);
		} finally {
			clearTimeout(timer);
		}
	}

	private async sendDirectConnect(entry: LogicalSubscription, url: string): Promise<ConnectResult> {
		entry.requests += 1;
		try {
			return await this.request(url, { method: 'POST' }, (response) =>
				readSyncResponse<{ readonly scope?: unknown }>(response)
			);
		} finally {
			this.settleRequest(entry);
		}
	}

	private async sendBatchedConnect(
		entry: LogicalSubscription,
		round: Round,
		signal: AbortSignal
	): Promise<ConnectResult> {
		return new Promise<ConnectResult>((resolve, reject) => {
			this.queuedConnects.push({ entry, round, signal, resolve, reject });
			this.scheduleFlush();
		});
	}

	private scheduleFlush(): void {
		if (this.queuedConnects.length + this.queuedReleases.length !== 1) {
			return;
		}
		if (this.registrationHolds === 0 || this.disposed) {
			queueMicrotask(() => this.flushConnects());
		} else {
			this.registrationHoldTimer = setTimeout(() => this.flushConnects(), MAX_REGISTRATION_HOLD_MS);
		}
	}

	private settleRequest(entry: LogicalSubscription): void {
		entry.requests -= 1;
		this.releaseIfClosed(entry);
	}

	private releaseIfClosed(entry: LogicalSubscription): void {
		if (!this.isActive(entry) && entry.requests === 0 && entry.held) {
			this.queuedReleases.push(entry.id);
			entry.held = false;
			this.retired.delete(entry);
			this.scheduleFlush();
			this.stopOwnerStreamIfIdle();
		}
	}

	private connectHeaders(): Record<string, string> {
		return {
			'content-type': 'application/json',
			'x-sync-transport-id': this.currentTransportId(),
			'x-client-id': this.clientId
		};
	}

	private releaseOnExit(): void {
		const releases = this.queuedReleases;
		this.queuedReleases = [];
		for (const entry of [...this.subscriptions.values(), ...this.retired]) {
			if (entry.held) {
				releases.push(entry.id);
				// An in-flight registration still needs a release after its network response arrives.
				if (entry.requests === 0) {
					entry.held = false;
				}
			}
		}
		this.sendReleases(releases);
	}

	private sendReleases(releases: readonly string[]): void {
		for (let start = 0; start < releases.length; start += MAX_BATCH_CONNECTS) {
			this.request(
				this.releaseUrl,
				{
					method: 'POST',
					body: JSON.stringify({ releases: releases.slice(start, start + MAX_BATCH_CONNECTS) }),
					keepalive: true
				},
				async (response) => {
					await response.body?.cancel();
				}
			).catch(() => undefined);
		}
	}

	private flushConnects(): void {
		clearTimeout(this.registrationHoldTimer);
		const releases = this.queuedReleases;
		this.queuedReleases = [];
		const queued = this.queuedConnects;
		this.queuedConnects = [];
		// Phase 1 reads every subscriber's cursor, which runs caller code that may end another entry's round or demand
		// another registration. Each plan it captures is recorded, so a demand after it is known.
		const planned: QueuedConnect[] = [];
		for (const item of queued) {
			const { entry } = item;
			if (item.signal.aborted) {
				item.reject(new DOMException('Realtime subscription was aborted.', 'AbortError'));
				continue;
			}
			try {
				const registration = planRegistration(entry, item.round);
				if (
					!item.signal.aborted &&
					entry.registration.tag === 'queued' &&
					entry.registration.round === item.round
				) {
					entry.registration = { tag: 'planned', round: item.round, planned: registration };
				}
				planned.push(item);
			} catch (cause) {
				// A subscriber's cursor getter failed: its entry retries, and the other entries of the flush still register.
				item.reject(cause);
			}
		}
		// Phase 2 runs no caller code: an entry whose plan was invalidated in phase 1 sends nothing, and every request that
		// goes out is counted before any of them can reach caller code (a fetch), so a release waits for it.
		const connects: BatchedConnect[] = [];
		for (const item of planned) {
			const { entry, round } = item;
			const { registration } = entry;
			if (item.signal.aborted || registration.tag !== 'planned' || registration.round !== round) {
				item.reject(new DOMException('Realtime subscription was aborted.', 'AbortError'));
				continue;
			}
			this.markSent(entry, round, registration.planned);
			entry.requests += 1;
			connects.push({
				entry,
				path: batchPath(
					urlWithCursor(entry.connectUrl, registration.planned.plan.cursor, entry.id),
					this.connectUrl
				),
				resolve: item.resolve,
				reject: item.reject
			});
		}
		for (let start = 0; start < connects.length; start += MAX_BATCH_CONNECTS) {
			this.sendConnects(connects.slice(start, start + MAX_BATCH_CONNECTS)).catch(() => undefined);
		}
		this.sendReleases(releases);
		this.stopOwnerStreamIfIdle();
	}

	private async sendConnects(items: readonly BatchedConnect[]): Promise<void> {
		try {
			await this.request(
				this.connectUrl,
				{
					method: 'POST',
					body: JSON.stringify({ connects: items.map((item) => item.path) })
				},
				async (response) => {
					if (!response.ok) {
						const failed = await readSyncResponse<{ readonly scope?: unknown }>(response);
						for (const item of items) {
							item.resolve(failed);
						}
						return;
					}
					const payload: unknown = await response.json();
					const results = isBatchPayload(payload) ? payload.results : [];
					items.forEach((item, index) => {
						const result = results[index];
						item.resolve(
							isBatchResult(result)
								? decodeSyncResult(result.body ?? null, result.status)
								: decodeSyncResult(null, response.status)
						);
					});
				}
			);
		} catch (cause) {
			for (const item of items) {
				item.reject(cause);
			}
		} finally {
			for (const { entry } of items) {
				this.settleRequest(entry);
			}
		}
	}

	private unsubscribe(entry: LogicalSubscription, lease: SubscriberLease): void {
		lease.detach();
		// An earlier attempt of the same store must not remove the registration that replaced it.
		if (entry.subscribers.get(lease.onEnvelope) === lease) {
			entry.subscribers.delete(lease.onEnvelope);
		}
		if (entry.subscribers.size > 0 || !this.isActive(entry)) {
			return;
		}
		this.subscriptions.delete(entry.key);
		if (entry.requests > 0) {
			this.retired.add(entry);
		}
		this.releaseIfClosed(entry);
		cancelRegistration(entry);
		this.stopOwnerStreamIfIdle();
	}

	private stopOwnerStreamIfIdle(): void {
		if (this.subscriptions.size > 0) {
			return;
		}
		// Do not keep a server subscription consuming cursors when no local store can observe the events.
		this.isOwner = false;
		this.reconnectAttempt = 0;
		this.endAttempt();
	}

	// Ends the attempt: its stream, relay and lock go, and whatever of it is still waiting finds it gone.
	private endAttempt(): void {
		if (isBrowserRuntime() && (this.disposed || (this.retired.size === 0 && this.queuedReleases.length === 0))) {
			window.removeEventListener('pagehide', this.pagehide);
		}
		clearTimeout(this.reconnectTimer);
		this.reconnectTimer = undefined;
		clearInterval(this.ownerHeartbeatTimer);
		this.ownerHeartbeatTimer = undefined;
		const { attempt } = this;
		this.attempt = undefined;
		attempt?.controller?.abort();
		attempt?.broadcast?.close();
		attempt?.releaseLock?.();
		attempt?.openGate();
	}

	private start(): void {
		if (this.attempt || this.disposed) {
			return;
		}
		let openGate = () => {};
		const gate = new Promise<void>((resolve) => {
			openGate = resolve;
		});
		const attempt: OwnershipAttempt = { gate, openGate };
		this.attempt = attempt;
		this.openBroadcastChannel(attempt);
		if (!isBrowserRuntime()) {
			this.isOwner = true;
			this.connectOwnerStream(attempt);
			return;
		}
		window.addEventListener('pagehide', this.pagehide);
		const locks = navigator.locks;
		if (locks) {
			const ownStream = async () => {
				if (this.attempt !== attempt) {
					return;
				}
				this.isOwner = true;
				// Held before the stream starts: a fetch that ends the last subscription as it starts must release the lock.
				const held = new Promise<void>((resolve) => {
					attempt.releaseLock = resolve;
				});
				if (this.takeOwnership(attempt)) {
					this.connectOwnerStream(attempt);
				}
				return held;
			};
			locks
				.request(LOCK_NAME, { ifAvailable: true }, (lock) => {
					if (lock) {
						return ownStream();
					}
					attempt.openGate();
					// Another tab owns the stream; this tab waits for it only while its attempt lives.
					return this.attempt === attempt ? locks.request(LOCK_NAME, ownStream) : undefined;
				})
				.catch(() => this.startLocalStorageOwnership(attempt));
			return;
		}
		this.startLocalStorageOwnership(attempt);
	}

	private openBroadcastChannel(attempt: OwnershipAttempt): void {
		if (!isBrowserRuntime() || !globalThis.BroadcastChannel) {
			return;
		}
		const broadcast = new BroadcastChannel(BROADCAST_CHANNEL);
		attempt.broadcast = broadcast;
		// Followers receive the owner's envelope JSON, a string copy that is cheaper than a structured clone of the object.
		broadcast.onmessage = (message) => {
			const data: unknown = message.data;
			if (isString(data)) {
				const envelope = parseSyncEnvelopeJson(data);
				if (envelope) {
					this.dispatchEnvelope(envelope);
				}
			} else if (isRecord(data) && data.type === 'reconnected') {
				this.handleReconnect(data.hydrate !== false, attempt);
			} else if (isRecord(data) && data.type === 'head' && isSyncHead(data)) {
				this.dispatchHead(data);
			}
		};
	}

	private startLocalStorageOwnership(attempt: OwnershipAttempt): void {
		if (this.attempt !== attempt || this.isOwner) {
			return;
		}
		const owner = readOwner();
		if (owner && owner.ownerId !== this.tabId && owner.expires > Date.now()) {
			attempt.openGate();
			this.ownerHeartbeatTimer = setTimeout(() => this.startLocalStorageOwnership(attempt), OWNER_EXPIRES_MS);
			return;
		}
		this.isOwner = true;
		if (this.takeOwnership(attempt)) {
			this.writeOwnerHeartbeat();
			this.startOwnerHeartbeat();
			this.connectOwnerStream(attempt);
		}
	}

	private currentTransportId(): string {
		if (this.isOwner || !isBrowserRuntime()) {
			return this.transportId;
		}
		try {
			return window.localStorage.getItem(TRANSPORT_ID_STORAGE_KEY) || this.transportId;
		} catch {
			return this.transportId;
		}
	}

	// The server keeps one stream per transport id, so each owner mints its own: browsers that share stored state
	// never share an id. Storage hands the owner's id to follower tabs, which read it at each registration. Minting
	// calls out to createId, which may end the attempt; an ended attempt publishes nothing.
	private takeOwnership(attempt: OwnershipAttempt): boolean {
		const transportId = this.createId('transport');
		if (this.attempt !== attempt) {
			return false;
		}
		this.transportId = transportId;
		try {
			window.localStorage.setItem(TRANSPORT_ID_STORAGE_KEY, transportId);
		} catch {}
		return true;
	}

	private startOwnerHeartbeat(): void {
		if (!isBrowserRuntime()) {
			return;
		}
		if (this.ownerHeartbeatTimer) {
			clearInterval(this.ownerHeartbeatTimer);
		}
		this.ownerHeartbeatTimer = setInterval(() => this.writeOwnerHeartbeat(), OWNER_HEARTBEAT_MS);
	}

	private writeOwnerHeartbeat(): void {
		try {
			window.localStorage.setItem(
				OWNER_STORAGE_KEY,
				JSON.stringify({
					ownerId: this.tabId,
					expires: Date.now() + OWNER_EXPIRES_MS
				})
			);
		} catch {}
	}

	private async connectOwnerStream(attempt: OwnershipAttempt): Promise<void> {
		if (this.attempt !== attempt || !this.isOwner) {
			return;
		}
		const controller = new AbortController();
		attempt.controller = controller;
		// The stream request belongs to its attempt: once the attempt ended or opened a newer request, it does nothing
		// more, also when a custom fetch ignored the abort and answers late or a callback ended it.
		const isCurrent = () => this.attempt === attempt && attempt.controller === controller;
		try {
			const response = await this.fetchImpl(this.streamUrl, {
				method: 'POST',
				headers: {
					accept: 'text/event-stream',
					'x-sync-transport-id': this.currentTransportId(),
					'x-client-id': this.clientId
				},
				signal: controller.signal
			});
			// A response that never reached the reader is cancelled, whatever ended its attempt.
			const abandon = async () => {
				controller.abort();
				await response.body?.cancel();
			};
			if (!isCurrent()) {
				await abandon();
				return;
			}
			if (!response.ok || !response.body) {
				throw new Error(`Sync stream failed: ${response.status}`);
			}

			const wasReconnect = this.reconnectAttempt > 0;
			this.reconnectAttempt = 0;
			this.handleReconnect(wasReconnect, attempt);
			if (!isCurrent()) {
				// A subscriber's onReconnect ended the attempt.
				await abandon();
				return;
			}
			attempt.openGate();
			attempt.broadcast?.postMessage({ type: 'reconnected', hydrate: wasReconnect });

			await readSseStream(
				response.body.getReader(),
				controller.signal,
				(envelope, json) => {
					this.dispatchEnvelope(envelope);
					if (this.attempt === attempt) {
						attempt.broadcast?.postMessage(json);
					}
				},
				() => controller.abort(),
				(head) => {
					this.dispatchHead(head);
					if (this.attempt === attempt) {
						attempt.broadcast?.postMessage({ type: 'head', ...head });
					}
				}
			);
		} catch {
			if (isCurrent()) {
				attempt.openGate();
			}
		}
		if (isCurrent() && this.isOwner) {
			this.scheduleReconnect(attempt);
		}
	}

	private scheduleReconnect(attempt: OwnershipAttempt): void {
		if (this.reconnectTimer || this.attempt !== attempt || !this.isOwner) {
			return;
		}
		this.reconnectTimer = setTimeout(
			() => {
				this.reconnectTimer = undefined;
				this.connectOwnerStream(attempt);
			},
			backoffDelay(this.reconnectAttempt++, MAX_STREAM_RECONNECT_MS)
		);
	}

	// The server dropped this transport's registrations: every entry registers again, one that is registering restarts.
	// The traversal belongs to its attempt and stops when a callback ends it.
	private handleReconnect(hydrate: boolean, attempt: OwnershipAttempt): void {
		for (const entry of Array.from(this.subscriptions.values())) {
			if (this.attempt !== attempt) {
				return;
			}
			const { registration } = entry;
			// What the old stream announced may be of an epoch the server no longer has.
			entry.heads.clear();
			if (registration.tag === 'queued' || registration.tag === 'planned' || registration.tag === 'sent') {
				registration.round.again = true;
				registration.round.controller.abort();
			} else {
				this.startRegistration(entry);
			}
			if (!hydrate) {
				continue;
			}
			for (const subscriber of entry.subscribers.values()) {
				if (this.attempt !== attempt) {
					return;
				}
				notify(() => subscriber.onReconnect?.());
			}
		}
	}

	private dispatchEnvelope(envelope: SyncEnvelope): void {
		for (const entry of this.subscriptions.values()) {
			if (entry.managerKey !== envelope.managerKey) {
				continue;
			}
			if (!entry.scopeConfirmed) {
				if (entry.pending === 'overflowed') {
					continue;
				}
				if (entry.pending.length === MAX_PENDING_SCOPE_ENVELOPES) {
					entry.pending = 'overflowed';
				} else {
					entry.pending.push(envelope);
				}
			} else if (entry.scope === envelope.scope) {
				this.deliver(entry, envelope);
			}
		}
	}

	// Records what the entry has delivered, then hands the envelope to every subscriber.
	private deliver(entry: LogicalSubscription, envelope: SyncEnvelope): void {
		if (envelope.pos) {
			const [epoch, seq] = envelope.pos;
			entry.positions.set(epoch, Math.max(seq, entry.positions.get(epoch) ?? seq));
		} else {
			entry.lastCursor = envelope.cursor;
		}
		const previous = envelope.reset?.reason === 'retention_gap' ? envelope.reset.previousCursor : undefined;
		if (previous) {
			entry.refused.add(previous);
		}
		for (const subscriber of entry.subscribers.values()) {
			subscriber.onEnvelope(envelope);
		}
	}

	// A head that arrives before the scope is confirmed, or while a registration of the entry is in flight, is kept (the
	// latest of its scope) and delivered when the registration is confirmed.
	private dispatchHead(head: SyncHead): void {
		for (const entry of this.subscriptions.values()) {
			if (entry.managerKey !== head.managerKey) {
				continue;
			}
			const { registration } = entry;
			if (
				!entry.scopeConfirmed ||
				registration.tag === 'queued' ||
				registration.tag === 'planned' ||
				registration.tag === 'sent'
			) {
				entry.heads.set(head.scope, head.pos);
			} else if (entry.scope === head.scope) {
				for (const subscriber of entry.subscribers.values()) {
					notify(() => subscriber.onHead?.(head.pos));
				}
			}
		}
	}
}

// A sync error body carries the server's error code; a response without one, such as a proxy failure, is classified by its status.
export async function readSyncResponse<TValue>(response: Response): Promise<SyncResult<SyncHttpOk<TValue>, SyncError>> {
	return decodeSyncResult(await response.json().catch(() => undefined), response.status);
}

function decodeSyncResult<TValue, TPayload>(
	payload: TPayload,
	status: number
): SyncResult<SyncHttpOk<TValue>, SyncError> {
	if (isSyncHttpResult<TValue>(payload)) {
		return payload.isError ? err(normalizeSyncError(payload.error)) : ok(payload);
	}
	return status >= 200 && status < 300
		? err('validation', 'Sync response payload was malformed.', { details: payload })
		: err(syncErrorCodeFromHttpStatus(status), `Sync request failed: ${status}`);
}

export function createRuntime(options: CreateRuntimeOptions): SyncRuntime {
	const now = options.now ?? (() => Date.now());
	const cache = options.cache;
	// A snapshot is otherwise deleted only when its own store reads it after expiry, so scopes never opened again stay
	// stored. The adapter removes expired entries once per runtime start.
	const deleteExpired = cache.deleteExpired?.bind(cache);
	const sweepTimer =
		deleteExpired &&
		setTimeout(async () => {
			try {
				await deleteExpired(now());
			} catch {}
		}, CACHE_SWEEP_DELAY_MS);
	const fetchImpl = options.fetch ?? fetch;
	const createId = options.createId ?? ((prefix: string) => `${prefix}_${randomId()}`);
	const clientId = createId('client');
	const transport: RuntimeTransportWithDispose =
		options.transport ??
		new BrowserSessionRuntimeTransport(
			fetchImpl,
			options.streamUrl ?? '/api/sync-resource/stream',
			options.connectUrl ?? '/api/sync-resource/connect',
			options.releaseUrl ?? '/api/sync-resource/release',
			options.batchConnect ?? true,
			clientId,
			createId
		);
	return {
		fetch: fetchImpl,
		cache,
		transport,
		clientId,
		now,
		createId,
		dispose() {
			clearTimeout(sweepTimer);
			transport.dispose?.();
		}
	};
}

let configuredRuntime: SyncRuntime | undefined;
let configuredCache: SyncCacheConfiguration | undefined;

export function configureSync(options: ConfigureSyncOptions): void {
	configuredRuntime?.dispose();
	configuredCache = options.cache;
	configuredRuntime = createRuntime({
		...options,
		cache: options.cache.adapter
	});
}

export function getSyncRuntime(): SyncRuntime {
	if (!configuredRuntime) {
		throw new Error('Sync runtime is not configured. Call configureSync(...) before creating sync stores.');
	}
	return configuredRuntime;
}

export function resetSyncConfiguration(): void {
	configuredRuntime?.dispose();
	configuredRuntime = undefined;
	configuredCache = undefined;
}

export function getSyncCacheOptions(): SyncCacheConfiguration {
	if (!configuredCache) {
		throw new Error('Sync cache is not configured. Call configureSync(...) before creating sync stores.');
	}
	return configuredCache;
}

function connectBase(connectUrl: string): URL {
	return new URL(connectUrl, globalThis.location?.href ?? 'http://sync.local');
}

// The batch route dispatches each item on its own origin, so a store URL on another origin connects directly.
function isBatchable(urlText: string, connectUrl: string): boolean {
	const base = connectBase(connectUrl);
	return new URL(urlText, base).origin === base.origin;
}

function batchPath(urlText: string, connectUrl: string): string {
	const url = new URL(urlText, connectBase(connectUrl));
	return url.pathname + url.search;
}

// A subscriber callback that throws changes nothing in the transport: the registration keeps its result and the stream
// stays open. The error is not swallowed: it surfaces on its own, outside the transport's turn.
function notify(call: () => void): void {
	try {
		call();
	} catch (error) {
		queueMicrotask(() => {
			throw error;
		});
	}
}

function subscriptionAborted() {
	return err('aborted', 'Realtime subscription was aborted.');
}

interface PlannedRegistration {
	readonly plan: RegistrationPlan;
	// The subscribers the plan does not serve.
	readonly refresh: Set<SubscriberLease>;
}

// What the entry registers with, from what its subscribers hold now, copied into values the plan owns. A subscriber
// whose cursor the server refused neither decides nor fits. Among the others a position decides: the first positioned
// subscriber names the epoch and the registration replays from the lowest position of that epoch (replaying from it
// brings every holder of the epoch current). Without any position it replays from the first subscriber's cursor, or
// from none. The first positioned subscriber is one whose cursor no registration passed over, when there is one.
// `refused` and `passed` keep only the cursors a subscriber still reports. A demand made before the subscribers are
// read is answered by this plan; one a getter makes while they are read is not.
function planRegistration({ subscribers, refused, passed }: LogicalSubscription, round: Round): PlannedRegistration {
	round.again = false;
	const held = Array.from(subscribers.values(), (lease) => {
		const cursor = lease.getCursor?.();
		const checkpoint = cursor ? lease.getPosition?.() : undefined;
		const position: SyncPosition | undefined = checkpoint && [checkpoint[0], checkpoint[1]];
		return { lease, cursor, position, isRefused: cursor !== undefined && refused.has(cursor) };
	});
	for (const cursors of [refused, passed]) {
		for (const cursor of cursors) {
			if (!held.some((subscriber) => subscriber.cursor === cursor)) {
				cursors.delete(cursor);
			}
		}
	}
	const deciding = held.filter((subscriber) => !subscriber.isRefused);
	const positioned = deciding.filter((subscriber) => subscriber.position);
	const epoch = (positioned.find((subscriber) => !passed.has(subscriber.cursor ?? '')) ?? positioned[0])
		?.position?.[0];
	let cursor = deciding[0]?.cursor;
	let position: SyncPosition | undefined;
	for (const subscriber of deciding) {
		if (
			subscriber.position &&
			subscriber.position[0] === epoch &&
			(!position || subscriber.position[1] < position[1])
		) {
			position = subscriber.position;
			cursor = subscriber.cursor;
		}
	}
	const refresh = new Set<SubscriberLease>();
	for (const subscriber of held) {
		if (subscriber.isRefused || !fits(position?.[0], cursor, subscriber.cursor, subscriber.position)) {
			refresh.add(subscriber.lease);
		}
	}
	return { plan: { cursor, position }, refresh };
}

// What a subscriber is told when the entry cannot continue what it holds: read every view again.
function resetEnvelope(entry: LogicalSubscription): SyncEnvelope {
	const manifest: ResetManifest = { scope: entry.scope, reason: 'retention_gap' };
	return {
		managerKey: entry.managerKey,
		scope: entry.scope,
		cursor: entry.lastCursor ?? '',
		changes: [{ type: 'reset', manifest }],
		reset: manifest
	};
}

// Whether a registration of this epoch (none when it holds no positions) and cursor of its last unpositioned envelope
// serves a subscriber that holds this cursor and position. One that holds nothing is served by live delivery alone; a
// positioned one when the epoch is the same (the store drops what it already has by sequence); one without a position
// only when the registration has none either and the cursors agree.
function fits(
	epoch: string | undefined,
	lastCursor: string | undefined,
	cursor: string | undefined,
	position: SyncPosition | undefined
): boolean {
	if (!cursor) {
		return true;
	}
	return position ? position[0] === epoch : epoch === undefined && cursor === lastCursor;
}

// Ends whatever the entry's registration is doing: the round in flight, or the wait for its retry.
function cancelRegistration({ registration }: LogicalSubscription): void {
	if (registration.tag === 'queued' || registration.tag === 'planned' || registration.tag === 'sent') {
		registration.round.controller.abort();
	} else if (registration.tag === 'retrying') {
		clearTimeout(registration.timer);
	}
}

function subscriptionKey({ managerKey, scope, connectUrl }: SubscriptionIdentity): string {
	return JSON.stringify([managerKey, scope, connectUrl]);
}

function isSyncHead(value: unknown): value is SyncHead {
	return isRecord(value) && isString(value.managerKey) && isString(value.scope) && isSyncPosition(value.pos);
}

function parseSyncHeadJson(json: string): SyncHead | undefined {
	try {
		const head: unknown = JSON.parse(json);
		return isSyncHead(head) ? head : undefined;
	} catch {
		return undefined;
	}
}

export function urlWithCursor(urlText: string, cursor: string | undefined, subscription?: string): string {
	if (!cursor && !subscription) {
		return urlText;
	}

	const isAbsolute = /^https?:\/\//.test(urlText);
	const url = new URL(urlText, 'http://sync.local');
	if (cursor) {
		url.searchParams.set('after', cursor);
	}
	if (subscription) {
		url.searchParams.set('subscription', subscription);
	}
	return isAbsolute ? url.href : url.pathname + url.search;
}

function isBrowserRuntime(): boolean {
	return globalThis.window !== undefined && globalThis.navigator !== undefined;
}

function randomId(): string {
	// randomUUID exists only in secure contexts; getRandomValues also works on plain-http pages.
	return Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) => byte.toString(16).padStart(2, '0')).join(
		''
	);
}

function readOwner(): { readonly ownerId: string; readonly expires: number } | undefined {
	if (!isBrowserRuntime()) {
		return undefined;
	}
	try {
		const parsed: unknown = JSON.parse(window.localStorage.getItem(OWNER_STORAGE_KEY) ?? 'null');
		return isOwnerRecord(parsed) ? parsed : undefined;
	} catch {
		return undefined;
	}
}

export async function readSseStream(
	reader: ReadableStreamDefaultReader<Uint8Array>,
	signal: AbortSignal,
	onEnvelope: (envelope: SyncEnvelope, json: string) => void,
	onTerminalFailure: () => void,
	onHead?: (head: SyncHead) => void
): Promise<void> {
	let buffer = '';
	let terminalFailure = false;
	const textDecoder = new TextDecoder('utf-8', { fatal: true });
	// The server sends an envelope's chunks as one contiguous group, so at most one set is open.
	let assembling: ChunkSet | undefined;
	const cancelReader = () => {
		reader.cancel().catch(() => undefined);
	};
	signal.addEventListener('abort', cancelReader, { once: true });
	try {
		while (!signal.aborted) {
			const chunk = await reader.read();
			if (chunk.done) {
				return;
			}
			buffer += textDecoder.decode(chunk.value, { stream: true });
			let eventEnd = buffer.indexOf('\n\n');
			while (eventEnd >= 0 && !signal.aborted) {
				const eventText = buffer.slice(0, eventEnd);
				buffer = buffer.slice(eventEnd + 2);
				if (exceedsFrameBound(eventText, 2)) {
					return unusableSyncFrame();
				}
				const event = parseSseEvent(eventText);
				let json: string | undefined;
				if (event.eventName === 'sync') {
					json = assembling ? unusableSyncFrame() : event.data;
				} else if (event.eventName === 'sync-chunk') {
					assembling = addSyncChunk(assembling, parseSyncEnvelopeChunkJson(event.data));
					if (assembling.received === assembling.total) {
						// The declared size is exact: the JSON is rejected unless its UTF-8 length is the declared one.
						const joined = assembling.chunks.join('');
						json =
							sseTextEncoder.encode(joined).byteLength === assembling.totalBytes
								? joined
								: unusableSyncFrame();
						assembling = undefined;
					}
				} else if (event.eventName === 'head') {
					const head = parseSyncHeadJson(event.data);
					if (head) {
						onHead?.(head);
					}
				}
				if (json !== undefined) {
					onEnvelope(parseSyncEnvelopeJson(json) ?? unusableSyncFrame(), json);
				}
				eventEnd = buffer.indexOf('\n\n');
			}
			if (exceedsFrameBound(buffer, 0)) {
				// Bound malformed or stalled streams so a broken SSE response cannot grow memory without limit.
				return unusableSyncFrame();
			}
		}
	} catch {
		terminalFailure = !signal.aborted;
	} finally {
		signal.removeEventListener('abort', cancelReader);
		// Every exit ends the body, also when the fetch behind it ignores its abort signal.
		cancelReader();
		if (terminalFailure) {
			onTerminalFailure();
		}
	}
}

// UTF-8 takes at most 3 bytes per UTF-16 unit, so only a text above a third of the bound needs its exact byte length.
function exceedsFrameBound(text: string, extraBytes: number): boolean {
	return (
		text.length * 3 + extraBytes > MAX_SSE_FRAME_BYTES &&
		sseTextEncoder.encode(text).byteLength + extraBytes > MAX_SSE_FRAME_BYTES
	);
}

// Adds a chunk to the open set, or opens one. The parser already bounded each chunk, so an open set holds at most
// MAX_SYNC_CHUNKS frames of MAX_SSE_FRAME_BYTES. A chunk that cannot belong to a usable set throws, which ends the
// stream: a set that is dropped silently would lose its envelope while the stream keeps reading.
function addSyncChunk(open: ChunkSet | undefined, chunk: SyncEnvelopeChunk | undefined): ChunkSet {
	if (!chunk) {
		return unusableSyncFrame();
	}
	const set = open ?? {
		id: chunk.id,
		chunks: [],
		total: chunk.total,
		totalBytes: chunk.totalBytes,
		received: 0,
		chars: 0
	};
	if (set.id !== chunk.id || set.total !== chunk.total || set.totalBytes !== chunk.totalBytes) {
		return unusableSyncFrame();
	}
	// A repeated chunk is harmless only when it repeats the stored data.
	const previous = set.chunks[chunk.index];
	if (previous !== undefined) {
		return previous === chunk.data ? set : unusableSyncFrame();
	}
	set.chunks[chunk.index] = chunk.data;
	set.received += 1;
	set.chars += chunk.data.length;
	// Every character takes at least one byte, so a set with more characters than totalBytes can only be unusable.
	return set.chars > set.totalBytes ? unusableSyncFrame() : set;
}

function unusableSyncFrame(): never {
	throw new Error('Unusable sync frame.');
}
