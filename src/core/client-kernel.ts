import { ACTOR_FEED_NAME } from '../contract/index.ts';
import type { AnyFeed, Contract } from '../contract/index.ts';
import {
	byteLengthUtf8,
	decodeDeltaBody,
	decodeServerFrame,
	DEFAULT_CREDIT,
	DEFAULT_MAX_FRAME_BYTES,
	fromWireError,
	normalizeSyncError,
	parseSubTarget,
	stableJson,
	syncError
} from '../shared/index.ts';
import type {
	ClientWireFrame,
	DeltaBody,
	EventFrame,
	JsonValue,
	ResFrame,
	ServerWireFrame,
	SortKey,
	SortRange,
	SubAddSpec,
	SubResultEntry,
	SyncError
} from '../shared/index.ts';
import { EventPresenter } from './leader.ts';
import { PendingLedger } from './ledger.ts';
import type { LedgerChanges, MutationSpec, PendingMutation } from './ledger.ts';
import {
	authoritativeRow,
	createWindow,
	flattenRow,
	hasActiveWindow,
	hasFullWindowCoverage,
	markLive,
	ReplicaStore,
	sameIds,
	sameWindowCoverage,
	textGenerationMap,
	VALUE_KEY
} from './replica.ts';
import type { ReplicaChanges, ReplicaFeedConfig, RowRecord, ScopeReplica, Snapshot, WindowState } from './replica.ts';

interface CachedRow {
	readonly row: JsonValue;
	readonly rev: number;
	readonly sortKey?: SortKey;
	readonly sourceScope?: string;
	readonly textGenerations?: Readonly<Record<string, number>>;
}

export interface CachedWindowRecord {
	readonly contractVersion: string;
	readonly principalKey: string;
	readonly feedName: string;
	readonly scopeKey: string;
	readonly queryKey: string;
	readonly epoch: string;
	readonly checkpoint: number;
	readonly accessGen?: number;
	readonly savedAt?: number;
	readonly ids: readonly string[];
	readonly rows: Readonly<Record<string, CachedRow>>;
	readonly range: SortRange;
	readonly bound?: SortKey;
	readonly next: string;
	readonly meta?: JsonValue;
	readonly attached?: Readonly<Record<string, Readonly<Record<string, CachedRow>>>>;
}

type CacheIdentity = Pick<CachedWindowRecord, 'contractVersion' | 'feedName' | 'scopeKey' | 'queryKey'> &
	Partial<Pick<CachedWindowRecord, 'principalKey'>>;

export function cacheIdentityMismatch(
	cached: CachedWindowRecord,
	identity: CacheIdentity
): 'version_mismatch' | 'identity_mismatch' | undefined {
	if (cached.contractVersion !== identity.contractVersion) {
		return 'version_mismatch';
	}
	if (
		cached.feedName !== identity.feedName ||
		cached.scopeKey !== identity.scopeKey ||
		cached.queryKey !== identity.queryKey ||
		(identity.principalKey !== undefined && cached.principalKey !== identity.principalKey)
	) {
		return 'identity_mismatch';
	}
	return undefined;
}

export interface CacheAdapter {
	load(key: string): Promise<CachedWindowRecord | undefined>;
	saveAtomic(key: string, record: CachedWindowRecord, expectedContractVersion: string): Promise<boolean>;
	delete(key: string): Promise<void>;
	clearAll(): Promise<void>;
}

interface Presenter {
	shouldPresentEvent(eventId: string, mode: 'one' | 'all', activeSubscriberTabs: readonly string[]): boolean;
}

export interface ClientKernelOptions {
	readonly tabId: string;
	readonly maxPendingWrites?: number;
	readonly hasCache?: boolean;
	readonly presenter?: Presenter;
	readonly principalKey?: string;
	readonly batch?: (run: () => void) => void;
	readonly onObserverError?: (cause: unknown) => void;
	readonly onMutationCoverage?: (subId: string, mutationIds: readonly string[]) => void;
}

export interface OpenWindowSpec {
	readonly feedName: string;
	readonly params: JsonValue;
	readonly query?: JsonValue;
	readonly scopeKey?: string;
	readonly queryKey?: string;
	readonly limit?: number;
	readonly after?: string;
	readonly tabs?: 'one' | 'all';
	readonly config?: ReplicaFeedConfig;
}

interface CacheCheckpoint {
	readonly subId: string;
	readonly gen: number;
	readonly scopeKey: string;
	readonly epoch: string;
	readonly accessGen: number;
}

export type CacheAdvanceResult =
	| { readonly status: 'advanced'; readonly record: CachedWindowRecord }
	| { readonly status: 'skip' | 'overflow' };

export type ClientCommand =
	| { readonly type: 'send'; readonly frame: ClientWireFrame }
	| {
			readonly type: 'needSnapshot';
			readonly subId: string;
			readonly gen: number;
			readonly repairGen: number;
			readonly adoptRepairGen?: number;
			readonly expectedEpoch?: string;
	  }
	| (CacheCheckpoint & { readonly type: 'saveCache'; readonly immediate: boolean })
	| {
			readonly type: 'evictCache';
			readonly scopeKey: string;
			readonly contractVersion: string;
			readonly principalKey?: string;
			readonly accessGen: number;
			readonly retiredEpoch?: string;
	  }
	| { readonly type: 'mutationReceipt'; readonly mutationId: string; readonly response: ResFrame }
	| { readonly type: 'mutationFailed'; readonly mutationId: string; readonly error: SyncError }
	| { readonly type: 'error'; readonly error: SyncError };

type Listener = () => void;
type EventListener = (payload: JsonValue, event: EventFrame) => void;

const defaultBatch = (run: () => void): void => run();

type SubLifecycle =
	| { readonly phase: 'held' }
	| { readonly phase: 'released'; readonly gen: number }
	| {
			readonly phase: 'snapshot';
			readonly repairGen: number;
			readonly confirmSession?: string;
			readonly unconfirmedCount: number;
			readonly unconfirmedEpoch?: string;
	  }
	| {
			readonly phase: 'registering';
			readonly unconfirmedCount: number;
			readonly unconfirmedEpoch: string;
			readonly cutGrant?: string;
	  };

interface Subscription {
	readonly window: WindowState;
	readonly params: JsonValue;
	readonly tabs: 'one' | 'all';
	readonly events: boolean;
	remainingCredit: number;
	lifecycle?: SubLifecycle;
}

interface WindowView {
	readonly ids: readonly string[];
	readonly status: WindowState['status'];
	readonly dataState: WindowState['dataState'];
	readonly error?: SyncError;
	readonly meta?: JsonValue;
	readonly hasMore: boolean;
}

interface WindowListeners {
	readonly listeners: Set<Listener>;
	view: WindowView;
}

function mapGet<V>(parent: Map<string, Map<string, V>>, key: string): Map<string, V> {
	let child = parent.get(key);
	if (!child) {
		child = new Map();
		parent.set(key, child);
	}
	return child;
}

function subscribe<T>(registry: Map<string, Set<T>>, key: string, listener: T): () => void {
	const listeners = registry.get(key) ?? new Set<T>();
	listeners.add(listener);
	registry.set(key, listeners);
	return () => {
		if (listeners.delete(listener) && !listeners.size && registry.get(key) === listeners) {
			registry.delete(key);
		}
	};
}

function cacheRow(row: RowRecord): CachedRow {
	const generations = textGenerationMap(row.textGenerations);
	for (const [field, rope] of row.ropes ?? []) {
		generations.set(field, rope.textGen);
	}
	return {
		row: flattenRow(row),
		rev: row.rev,
		sortKey: row.sortKey,
		sourceScope: row.sourceScope,
		textGenerations: generations.size ? Object.fromEntries(generations) : undefined
	};
}

export class ClientKernel {
	readonly replica = new ReplicaStore();
	readonly ledger: PendingLedger;
	readonly #subscriptions = new Map<string, Subscription>();
	readonly #windowListeners = new Map<string, WindowListeners>();
	readonly #rowListeners = new Map<string, Map<string, Set<Listener>>>();
	readonly #attachedListeners = new Map<string, Map<string, Map<string, Set<Listener>>>>();
	readonly #eventListeners = new Map<string, Set<EventListener>>();
	readonly #requests = new Map<string, PendingMutation>();
	readonly #accessGens = new Map<string, number>();
	readonly #presenter: Presenter;
	readonly #commands: ClientCommand[] = [];
	#batch: (run: () => void) => void;
	#transactionDepth = 0;
	#flushing = false;
	#pendingListeners?: Set<Listener>;
	#seq = 0;
	#reqSeq = 0;
	#defaultCredit = DEFAULT_CREDIT;
	#maxFrameBytes = DEFAULT_MAX_FRAME_BYTES;
	#session?: string;

	readonly contract: Contract<Record<string, AnyFeed>>;
	readonly options: ClientKernelOptions;

	constructor(contract: Contract<Record<string, AnyFeed>>, options: ClientKernelOptions) {
		this.contract = contract;
		this.options = options;
		this.#batch = options.batch ?? defaultBatch;
		this.ledger = new PendingLedger(options.maxPendingWrites);
		this.#presenter = options.presenter ?? new EventPresenter(options.tabId);
	}

	get maxFrameBytes(): number {
		return this.#maxFrameBytes;
	}

	scopeAccessGen(scopeKey: string): number {
		return this.#accessGens.get(scopeKey) ?? 0;
	}

	setBatch(batch: (run: () => void) => void): void {
		this.#batch = batch;
	}

	transaction<T>(run: () => T): T {
		this.#transactionDepth++;
		try {
			return run();
		} finally {
			if (--this.#transactionDepth === 0) {
				const pending = this.#pendingListeners;
				this.#pendingListeners = undefined;
				if (pending?.size) {
					this.#flushListeners(pending);
				}
			}
		}
	}

	enqueueListeners(listeners: Iterable<Listener>): void {
		if (this.#transactionDepth > 0) {
			const target = (this.#pendingListeners ??= new Set());
			for (const listener of listeners) {
				target.add(listener);
			}
			return;
		}
		this.#enqueueOwned(new Set(listeners));
	}

	#enqueueOwned(listeners: Set<Listener>): void {
		if (!listeners.size) {
			return;
		}
		if (this.#transactionDepth > 0) {
			if (!this.#pendingListeners) {
				this.#pendingListeners = listeners;
				return;
			}
			for (const listener of listeners) {
				this.#pendingListeners.add(listener);
			}
			return;
		}
		this.#flushListeners(listeners);
	}

	queueCacheSaves(): void {
		for (const window of this.replica.windowsBySubId.values()) {
			this.#queueSave(window, true);
		}
	}

	drainCommands(): readonly ClientCommand[] {
		return this.#commands.splice(0).filter((command) => {
			if (command.type === 'needSnapshot' || command.type === 'saveCache') {
				const window = this.#active(command.subId, command.gen)?.window;
				if (!window) {
					return false;
				}
				return command.type === 'needSnapshot'
					? window.status === 'repairing' && window.repairGen === command.repairGen
					: window.status === 'live' &&
							window.epoch === command.epoch &&
							this.scopeAccessGen(window.scopeKey) === command.accessGen;
			}
			return (
				command.type !== 'send' ||
				command.frame.t !== 'req' ||
				command.frame.op !== 'action' ||
				this.#requests.has(command.frame.reqId)
			);
		});
	}

	openWindow(spec: OpenWindowSpec): WindowState {
		const feed = this.contract.feedByName.get(spec.feedName)?.feed;
		if (!feed && spec.feedName !== ACTOR_FEED_NAME) {
			throw syncError('Protocol', `Unknown feed "${spec.feedName}".`);
		}
		const subId = `${this.options.tabId}.${++this.#seq}`;
		const { feedName, params, query, limit, after } = spec;
		const events = !feed || feed._kind === 'events';
		const identity = {
			subId,
			gen: 1,
			feedName,
			query,
			limit,
			after,
			isValue: feed?._kind === 'value',
			scopeKey: spec.scopeKey ?? `${feedName}\0${stableJson(params)}`,
			queryKey: spec.queryKey ?? stableJson([query ?? null, limit ?? null, after ?? null])
		};
		const window = events ? createWindow(identity) : this.replica.openWindow(identity);
		window.status = 'loading';
		// SAFETY: Without spec.config the replica calls a collection's sort and match on stored wire rows, so this fallback assumes they accept the wire shape.
		window.config = spec.config ?? (feed?._kind === 'collection' ? (feed as ReplicaFeedConfig) : undefined);
		this.#subscriptions.set(subId, {
			window,
			params,
			tabs: spec.tabs ?? 'all',
			remainingCredit: this.#defaultCredit,
			events
		});
		return window;
	}

	registerWindow(subId: string): void {
		const sub = this.#subscriptions.get(subId);
		if (this.#session !== undefined && sub && sub.lifecycle?.phase !== 'held' && sub.window.status !== 'revoked') {
			this.#send({ t: 'sub', add: [this.#manifestEntry(sub)] });
		}
	}

	closeWindow(subId: string): void {
		const sub = this.#subscriptions.get(subId);
		if (!sub) {
			return;
		}
		if (this.#session !== undefined && sub.lifecycle?.phase !== 'held' && sub.window.status !== 'revoked') {
			this.#send({ t: 'sub', remove: [{ subId, gen: sub.window.gen }] });
		}
		this.#subscriptions.delete(subId);
		this.#windowListeners.delete(subId);
		this.#eventListeners.delete(subId);
		const { window } = sub;
		const replica = this.replica.replicas.get(window.scopeKey);
		const update = this.replica.closeWindow(subId);
		if (replica && update) {
			this.#notify(window.scopeKey, update, this.ledger.reconcileCoverage(replica, update.changedRowKeys));
			this.replica.releaseUnused(replica);
		}
	}

	manifest(): readonly SubAddSpec[] {
		const entries: SubAddSpec[] = [];
		for (const sub of this.#subscriptions.values()) {
			if (sub.lifecycle?.phase !== 'held' && sub.window.status !== 'revoked') {
				entries.push(this.#manifestEntry(sub));
			}
		}
		return entries;
	}

	nextRequestId(): string {
		return `${this.options.tabId}.r${++this.#reqSeq}`;
	}

	disconnected(invalidateSubs = false): void {
		this.#session = undefined;
		this.#requests.clear();
		for (const sub of this.#subscriptions.values()) {
			const phase = sub.lifecycle?.phase;
			if (phase === 'snapshot' || phase === 'registering' || (invalidateSubs && phase === 'released')) {
				sub.lifecycle = undefined;
			}
			if (invalidateSubs && sub.window.status !== 'revoked') {
				sub.window.gen++;
			}
		}
		for (let i = this.#commands.length - 1; i >= 0; i--) {
			const command = this.#commands[i];
			if (command?.type === 'send' || command?.type === 'needSnapshot') {
				this.#commands.splice(i, 1);
			}
		}
		this.ledger.markRetryAfterReconnect();
	}

	enqueueMutation(spec: MutationSpec): PendingMutation {
		const replica = this.replica.getOrCreateReplica(spec.feedName, spec.scopeKey, spec.isValue);
		if (replica.windows.size && !hasActiveWindow(replica)) {
			throw syncError('Revoked', 'Scope access revoked.');
		}
		try {
			const { mutation, affectedKeys } = this.ledger.enqueue(spec, replica);
			this.#dispatch();
			this.#notify(spec.scopeKey, undefined, { affectedKeys, cancelled: [] });
			return mutation;
		} finally {
			this.replica.releaseUnused(replica);
		}
	}

	onReceipt(mutationId: string, response: ResFrame): void {
		const mutation = this.#requests.get(response.reqId);
		if (!mutation || mutation.mutationId !== mutationId || (response.ok && response.done === false)) {
			return;
		}
		this.#requests.delete(response.reqId);
		const replica = this.replica.getOrCreateReplica(mutation.feedName, mutation.scopeKey, mutation.isValue);
		const changes = this.ledger.onReceipt(mutationId, response, replica);
		this.replica.releaseUnused(replica);
		this.#commands.push({ type: 'mutationReceipt', mutationId, response });
		this.#dispatch();
		this.#notify(mutation.scopeKey, undefined, changes);
	}

	windowView(subId: string): WindowView | undefined {
		return this.#windowListeners.get(subId)?.view;
	}

	setWindowError(window: WindowState, error?: SyncError): void {
		if (this.#active(window.subId, window.gen)?.window === window && window.error !== error) {
			window.error = error;
			this.#notifyWindow(window);
		}
	}

	requestRepair(subId: string): void {
		const sub = this.#subscriptions.get(subId);
		if (
			!sub ||
			sub.lifecycle?.phase === 'held' ||
			sub.window.status === 'revoked' ||
			sub.window.status === 'repairing'
		) {
			return;
		}
		if (this.#session !== undefined || sub.events) {
			this.#needSnapshot(sub);
		} else if (this.replica.applyReset(subId, sub.window.gen)) {
			this.#notifyWindow(sub.window);
		}
	}

	isHeld(subId: string): boolean {
		return this.#subscriptions.get(subId)?.lifecycle?.phase === 'held';
	}

	holdRepair(subId: string): void {
		const sub = this.#subscriptions.get(subId);
		if (!sub || sub.events || sub.window.status === 'revoked') {
			return;
		}
		const wasHeld = sub.lifecycle?.phase === 'held';
		sub.lifecycle = { phase: 'held' };
		const { window } = sub;
		if (!wasHeld && this.#session !== undefined) {
			this.#send({ t: 'sub', remove: [{ subId, gen: window.gen }] });
		}
		const changed = this.replica.applyReset(subId, window.gen);
		window.gen++;
		if (changed) {
			this.#notifyWindow(window);
		}
	}

	releaseRepair(subId: string): void {
		const sub = this.#subscriptions.get(subId);
		if (sub?.lifecycle?.phase === 'held') {
			sub.lifecycle = { phase: 'released', gen: sub.window.gen };
			sub.remainingCredit = this.#defaultCredit;
			this.registerWindow(subId);
		}
	}

	failRegistration(subId: string, error: SyncError, gen: number): void {
		const sub = this.#active(subId, gen);
		if (!sub) {
			return;
		}
		const { window } = sub;
		sub.lifecycle = undefined;
		if (sub.events) {
			window.status = 'loading';
		} else {
			this.replica.applyReset(window.subId, window.gen);
		}
		window.error = error;
		this.#notifyWindow(window);
	}

	subscribeWindowIds(subId: string, listener: Listener): () => void {
		const window = this.#subscriptions.get(subId)?.window;
		if (!window) {
			return () => {};
		}
		const state = this.#windowListeners.get(subId) ?? {
			listeners: new Set<Listener>(),
			view: this.#windowView(window)
		};
		this.#windowListeners.set(subId, state);
		state.listeners.add(listener);
		return () => {
			if (
				state.listeners.delete(listener) &&
				!state.listeners.size &&
				this.#windowListeners.get(subId) === state
			) {
				this.#windowListeners.delete(subId);
			}
		};
	}

	subscribeRow(scopeKey: string, rowKey: string, listener: Listener): () => void {
		const byRow = mapGet(this.#rowListeners, scopeKey);
		const unsubscribe = subscribe(byRow, rowKey, listener);
		return () => {
			unsubscribe();
			if (!byRow.size && this.#rowListeners.get(scopeKey) === byRow) {
				this.#rowListeners.delete(scopeKey);
			}
		};
	}

	subscribeAttached(scopeKey: string, kind: string, rowKey: string, listener: Listener): () => void {
		const byKind = mapGet(this.#attachedListeners, scopeKey);
		const byRow = mapGet(byKind, kind);
		const unsubscribe = subscribe(byRow, rowKey, listener);
		return () => {
			unsubscribe();
			if (!byRow.size && byKind.get(kind) === byRow) {
				byKind.delete(kind);
				if (!byKind.size && this.#attachedListeners.get(scopeKey) === byKind) {
					this.#attachedListeners.delete(scopeKey);
				}
			}
		};
	}

	subscribeEvents(subId: string, listener: EventListener): () => void {
		return subscribe(this.#eventListeners, subId, listener);
	}

	handleLine(raw: string): void {
		const limit = this.#maxFrameBytes;
		const separator = raw.charCodeAt(0) === 123 ? -1 : raw.indexOf('\t');
		if (separator <= 0) {
			const frame = decodeServerFrame(raw, limit);
			if (frame.ok) {
				this.handleFrame(frame.value);
			} else {
				this.#fail(frame.error);
			}
			return;
		}
		if (raw.length > limit) {
			this.#fail(syncError('Protocol', 'Wire payload exceeds its byte limit.'));
			return;
		}
		const header = raw.slice(0, separator);
		const body = decodeDeltaBody(raw.slice(separator + 1), limit - 1 - byteLengthUtf8(header));
		if (!body.ok) {
			this.#fail(body.error);
			return;
		}
		const notifications = new Set<Listener>();
		if (header.includes(',')) {
			for (const token of new Set(header.split(','))) {
				const target = parseSubTarget(token);
				if (target) {
					this.#delta(target.subId, target.gen, body.value, notifications);
				}
			}
		} else {
			const target = parseSubTarget(header);
			if (target) {
				this.#delta(target.subId, target.gen, body.value, notifications);
			}
		}
		this.#enqueueOwned(notifications);
	}

	handleFrame(frame: ServerWireFrame): void {
		switch (frame.t) {
			case 'welcome': {
				if (frame.contractVersion !== this.contract.version) {
					this.disconnected();
					this.#fail(syncError('Protocol', 'Server contract version mismatch.'));
					break;
				}
				const session = `${frame.term}\0${frame.sessionGen}\0${frame.sessionId}`;
				if (session === this.#session) {
					break;
				}
				this.disconnected();
				this.#session = session;
				this.#defaultCredit = Math.max(1, Math.floor(frame.defaultCredit));
				this.#maxFrameBytes = Math.max(1, Math.min(DEFAULT_MAX_FRAME_BYTES, frame.maxFrameBytes));
				for (const sub of this.#subscriptions.values()) {
					sub.remainingCredit = this.#defaultCredit;
				}
				const add = this.manifest();
				if (add.length) {
					this.#send({ t: 'sub', add });
				}
				this.#dispatch();
				break;
			}
			case 'subResult': {
				const denials = new Map<WindowState, SyncError>();
				for (const entry of frame.results) {
					if (entry.status !== 'denied') {
						continue;
					}
					const window = this.#subscriptions.get(entry.subId)?.window;
					if (!window || window.gen !== entry.gen || (window.status === 'revoked' && !entry.error)) {
						continue;
					}
					const error = entry.error ? fromWireError(entry.error) : syncError('Revoked', 'Access revoked.');
					denials.set(window, error);
					if (entry.error) {
						this.#fail(error);
					}
				}
				for (const [window, error] of denials) {
					if (window.status !== 'revoked') {
						this.#revokeScope(window.scopeKey, error, denials);
					} else if (window.error !== error) {
						window.error = error;
						this.#notifyWindow(window);
					}
				}
				for (const entry of frame.results) {
					const sub = this.#active(entry.subId, entry.gen);
					if (!sub || entry.status === 'denied') {
						continue;
					}
					const { window } = sub;
					if (sub.events) {
						window.status = 'live';
						this.#notifyWindow(window);
					} else if (
						entry.status !== 'resumed' ||
						window.status === 'repairing' ||
						entry.epoch === undefined ||
						window.epoch !== entry.epoch ||
						entry.at === undefined ||
						window.at < entry.at
					) {
						this.#needSnapshot(sub, entry);
					} else {
						sub.lifecycle = undefined;
						if (window.status !== 'live') {
							markLive(window);
							this.#transition(window);
						} else {
							this.setWindowError(window);
						}
					}
				}
				break;
			}
			case 'delta': {
				const listeners = new Set<Listener>();
				this.#delta(frame.subId, frame.gen, frame, listeners);
				this.#enqueueOwned(listeners);
				break;
			}
			case 'reset': {
				const sub = this.#active(frame.subId, frame.gen);
				if (sub) {
					this.#needSnapshot(sub);
				}
				break;
			}
			case 'revoked': {
				const sub = this.#active(frame.subId, frame.gen);
				if (sub) {
					this.#revokeScope(sub.window.scopeKey, syncError('Revoked', frame.reason ?? 'Access revoked.'));
				}
				break;
			}
			case 'event': {
				const sub = this.#active(frame.subId, frame.gen);
				const listeners = this.#eventListeners.get(frame.subId);
				if (
					sub &&
					listeners?.size &&
					this.#presenter.shouldPresentEvent(frame.eventId, sub.tabs, [this.options.tabId])
				) {
					for (const listener of Array.from(listeners)) {
						listener(frame.payload, frame);
					}
				}
				break;
			}
			case 'res': {
				const mutation = this.#requests.get(frame.reqId);
				if (mutation) {
					this.onReceipt(mutation.mutationId, frame);
				}
				break;
			}
			case 'ping':
				this.#send({ t: 'pong', ts: frame.ts });
				break;
			case 'pong':
				break;
		}
	}

	applySnapshot(
		subId: string,
		gen: number,
		snapshot: Snapshot,
		expectedRepairGen?: number,
		cutOffered = false,
		fromRepair = false,
		cutGrant?: string
	): boolean {
		const sub = this.#active(subId, gen);
		return sub && !sub.events
			? this.#applyPage(sub, snapshot, false, expectedRepairGen, cutOffered, fromRepair, cutGrant)
			: false;
	}

	applyExtend(subId: string, gen: number, page: Snapshot): boolean {
		const sub = this.#active(subId, gen);
		return sub && !sub.events ? this.#applyPage(sub, page, true) : false;
	}

	hydrateFromCache(
		subId: string,
		cached: CachedWindowRecord
	):
		| { readonly accepted: true }
		| { readonly accepted: false; readonly reason: 'version_mismatch' | 'identity_mismatch' | 'obsolete' } {
		const sub = this.#subscriptions.get(subId);
		if (!sub || sub.events) {
			return { accepted: false, reason: 'obsolete' };
		}
		const { window } = sub;
		const { feedName, scopeKey, queryKey } = window;
		const mismatch = cacheIdentityMismatch(cached, {
			feedName,
			scopeKey,
			queryKey,
			contractVersion: this.contract.version,
			principalKey: this.options.principalKey
		});
		if (mismatch) {
			return { accepted: false, reason: mismatch };
		}
		if ((cached.accessGen ?? 0) < this.scopeAccessGen(scopeKey)) {
			return { accepted: false, reason: 'obsolete' };
		}
		const items: RowRecord[] = [];
		for (const key of cached.ids) {
			const row = Object.hasOwn(cached.rows, key) ? cached.rows[key] : undefined;
			if (!row) {
				return { accepted: false, reason: 'obsolete' };
			}
			items.push({ ...row, key });
		}
		const attached: Record<string, RowRecord[]> = {};
		for (const [kind, rows] of Object.entries(cached.attached ?? {})) {
			const records: RowRecord[] = [];
			for (const key in rows) {
				if (Object.hasOwn(rows, key)) {
					records.push({ ...rows[key]!, key });
				}
			}
			attached[kind] = records;
		}
		const update = this.replica.hydrate(subId, window.gen, { ...cached, items, attached, at: cached.checkpoint });
		if (!update) {
			return { accepted: false, reason: 'obsolete' };
		}
		this.#accessGens.set(window.scopeKey, cached.accessGen ?? 0);
		this.#transition(window, update, undefined, cached.checkpoint);
		return { accepted: true };
	}

	#cacheWindow(subId: string, expected?: CacheCheckpoint, principalKey?: string) {
		const window = this.replica.windowsBySubId.get(subId);
		if (!this.options.hasCache || window?.status !== 'live' || window.epoch === undefined) {
			return undefined;
		}
		const replica = this.replica.replicas.get(window.scopeKey);
		const accessGen = this.scopeAccessGen(window.scopeKey);
		if (
			!replica ||
			replica.epoch !== window.epoch ||
			replica.at > window.at ||
			(principalKey !== undefined &&
				this.options.principalKey !== undefined &&
				principalKey !== this.options.principalKey) ||
			(expected &&
				(expected.subId !== subId ||
					expected.gen !== window.gen ||
					expected.epoch !== window.epoch ||
					expected.accessGen !== accessGen))
		) {
			return undefined;
		}
		return { window, replica, epoch: window.epoch, accessGen };
	}

	windowCachePosition(
		subId: string,
		expected?: CacheCheckpoint
	):
		| {
				readonly accessGen: number;
				readonly epoch: string;
				readonly checkpoint: number;
				readonly rowCount: number;
		  }
		| undefined {
		const resolved = this.#cacheWindow(subId, expected);
		if (!resolved) {
			return undefined;
		}
		const { window, replica, epoch, accessGen } = resolved;
		return {
			accessGen,
			epoch,
			checkpoint: window.at,
			rowCount: window.isValue ? (replica.valueRow ? 1 : 0) : window.ids.length
		};
	}

	exportCacheRecord(subId: string, principalKey: string, expected?: CacheCheckpoint): CachedWindowRecord | undefined {
		const resolved = this.#cacheWindow(subId, expected, principalKey);
		return (
			resolved &&
			this.#materializeWindow(resolved.window, resolved.replica, principalKey, resolved.epoch, resolved.accessGen)
		);
	}

	advanceCachedRecord(
		subId: string,
		principalKey: string,
		base: CachedWindowRecord,
		expected?: CacheCheckpoint
	): CacheAdvanceResult {
		const resolved = this.#cacheWindow(subId, expected, principalKey);
		return resolved
			? this.#advanceRecord(
					resolved.window,
					resolved.replica,
					principalKey,
					resolved.epoch,
					resolved.accessGen,
					base
				)
			: { status: 'skip' };
	}

	captureCacheAdvancer(
		subId: string,
		principalKey: string,
		expected?: CacheCheckpoint
	): ((base: CachedWindowRecord) => CacheAdvanceResult) | undefined {
		const resolved = this.#cacheWindow(subId, expected, principalKey);
		if (!resolved) {
			return undefined;
		}
		const { window, replica, epoch, accessGen } = resolved;
		const fullCoverage = hasFullWindowCoverage(window);
		const pick = <V>(map: ReadonlyMap<string, V>, keys: Iterable<string>): Map<string, V> => {
			const out = new Map<string, V>();
			for (const k of keys) {
				const v = map.get(k);
				if (v !== undefined) {
					out.set(k, v);
				}
			}
			return out;
		};
		const attachedRefs = new Map<string, Set<string>>();
		const attached: ScopeReplica['attached'] = new Map();
		for (const [kind, refs] of window.attachedRefs) {
			attachedRefs.set(kind, new Set(refs));
			const byKind = replica.attached.get(kind);
			if (byKind) {
				attached.set(kind, pick(byKind, refs));
			}
		}
		const snapWindow = {
			...window,
			ids: [...window.ids],
			attachedRefs,
			removedRevs: window.removedRevs && new Map(window.removedRevs)
		};
		const snapReplica = {
			isValue: replica.isValue,
			rows: fullCoverage ? pick(replica.rows, window.ids) : new Map(replica.rows),
			tombstones: fullCoverage ? new Map() : new Map(replica.tombstones),
			valueRow: replica.valueRow,
			attached
		};
		return (base) => this.#advanceRecord(snapWindow, snapReplica, principalKey, epoch, accessGen, base);
	}

	#materializeWindow(
		window: WindowState,
		replica: Pick<ScopeReplica, 'isValue' | 'rows' | 'valueRow' | 'attached'>,
		principalKey: string,
		epoch: string,
		accessGen: number
	): CachedWindowRecord | undefined {
		const ids = window.isValue ? (replica.valueRow ? [VALUE_KEY] : []) : [...window.ids];
		const rows = new Map<string, CachedRow>();
		for (const key of ids) {
			const row = authoritativeRow(replica, key);
			if (!row) {
				return undefined;
			}
			rows.set(key, cacheRow(row));
		}
		const attached = new Map<string, Readonly<Record<string, CachedRow>>>();
		for (const [kind, refs] of window.attachedRefs) {
			const records = new Map<string, CachedRow>();
			for (const key of refs) {
				const row = replica.attached.get(kind)?.get(key);
				if (row) {
					records.set(key, { row: row.row, rev: row.rev });
				}
			}
			attached.set(kind, Object.fromEntries(records));
		}
		return {
			contractVersion: this.contract.version,
			principalKey,
			feedName: window.feedName,
			scopeKey: window.scopeKey,
			queryKey: window.queryKey,
			epoch,
			checkpoint: window.at,
			accessGen,
			ids,
			rows: Object.fromEntries(rows),
			range: window.range,
			bound: window.bound,
			next: window.next,
			meta: window.meta,
			attached: Object.fromEntries(attached)
		};
	}

	#advanceRecord(
		window: WindowState,
		replica: Pick<ScopeReplica, 'isValue' | 'rows' | 'tombstones' | 'valueRow' | 'attached'>,
		principalKey: string,
		epoch: string,
		accessGen: number,
		base: CachedWindowRecord
	): CacheAdvanceResult {
		if (
			base.contractVersion !== this.contract.version ||
			base.principalKey !== principalKey ||
			base.feedName !== window.feedName ||
			base.scopeKey !== window.scopeKey ||
			base.queryKey !== window.queryKey ||
			base.epoch !== epoch ||
			(base.accessGen ?? 0) < accessGen ||
			window.at <= base.checkpoint ||
			window.pageAt > base.checkpoint
		) {
			return { status: 'skip' };
		}
		if (window.isValue || sameWindowCoverage(window, base)) {
			const record = this.#materializeWindow(window, replica, principalKey, epoch, accessGen);
			return record
				? {
						status: 'advanced',
						record: {
							...record,
							accessGen: base.accessGen ?? 0,
							meta: base.meta,
							next: base.next,
							savedAt: base.savedAt,
							attached: window.isValue ? (base.attached ?? {}) : record.attached
						}
					}
				: { status: 'skip' };
		}
		const advanced = this.replica.advanceCachedWindow(window, replica, base);
		return advanced.status === 'advanced'
			? {
					status: 'advanced',
					record: {
						...base,
						checkpoint: advanced.checkpoint,
						accessGen: base.accessGen ?? 0,
						ids: advanced.ids,
						// oxlint-disable-next-line code-rules/no-array-copy-chains -- EDGE_CASE: Object.fromEntries keeps a "__proto__" key as an own property.
						rows: Object.fromEntries(advanced.ids.map((key) => [key, cacheRow(advanced.rows.get(key)!)])),
						attached: advanced.attached
					}
				}
			: advanced;
	}

	#manifestEntry({ window, params, events, lifecycle }: Subscription): SubAddSpec {
		const usable = window.status !== 'repairing' && window.epoch !== undefined;
		let attachedRefs: Record<string, string[]> | undefined;
		if (usable && window.attachedRefs.size) {
			attachedRefs = {};
			for (const [kind, refs] of window.attachedRefs) {
				attachedRefs[kind] = [...refs];
			}
		}
		return {
			subId: window.subId,
			gen: window.gen,
			feed: window.feedName,
			params,
			query: window.query,
			window: window.isValue || events ? undefined : { limit: window.limit, after: window.after },
			at: usable ? window.at : undefined,
			epoch: usable ? window.epoch : undefined,
			cutGrant: usable && lifecycle?.phase === 'registering' ? lifecycle.cutGrant : undefined,
			attachedRefs
		};
	}

	#active(subId: string, gen: number): Subscription | undefined {
		const sub = this.#subscriptions.get(subId);
		return sub && sub.lifecycle?.phase !== 'held' && sub.window.gen === gen && sub.window.status !== 'revoked'
			? sub
			: undefined;
	}

	#send(frame: ClientWireFrame): void {
		this.#commands.push({ type: 'send', frame });
	}

	#fail(error: SyncError): void {
		this.#commands.push({ type: 'error', error });
	}

	#dispatch(): void {
		if (this.#session === undefined) {
			return;
		}
		for (const mutation of this.ledger.nextDispatchable()) {
			const { mutationId, clientNamespace, feedName, actionName, params, input } = mutation;
			const attempt = this.ledger.markInFlight(mutation);
			const reqId = `${this.options.tabId}.m${++this.#reqSeq}`;
			this.#requests.set(reqId, mutation);
			this.#send({
				t: 'req',
				op: 'action',
				reqId,
				mutationId,
				clientNamespace,
				feed: feedName,
				action: actionName,
				params,
				input,
				attempt
			});
		}
	}

	#needSnapshot(sub: Subscription, registration?: SubResultEntry): void {
		const { window } = sub;
		if (sub.events) {
			sub.lifecycle = undefined;
			window.gen++;
			window.status = 'loading';
			this.registerWindow(window.subId);
			this.#notifyWindow(window);
			return;
		}
		const snapshotRequired = registration?.status === 'snapshot_required';
		if (
			snapshotRequired &&
			registration.epoch !== undefined &&
			sub.lifecycle?.phase === 'registering' &&
			sub.lifecycle.unconfirmedCount >= 2 &&
			sub.lifecycle.unconfirmedEpoch === registration.epoch
		) {
			const error = syncError('Unavailable', 'Snapshot could not be confirmed by the stream server.');
			this.#fail(error);
			this.failRegistration(window.subId, error, window.gen);
			return;
		}
		// EDGE_CASE: An explicit refresh may start after permit release but before the registration reply.
		const adoptRepairGen =
			snapshotRequired &&
			((sub.lifecycle?.phase === 'released' && sub.lifecycle.gen === window.gen) ||
				(window.status === 'loading' && window.repairGen === 0))
				? window.repairGen
				: undefined;
		const changed = this.replica.applyReset(window.subId, window.gen);
		this.#startRepair(sub, snapshotRequired ? this.#session : undefined, adoptRepairGen, registration?.epoch);
		if (changed) {
			this.#notifyWindow(window);
		}
	}

	#startRepair(sub: Subscription, confirmSession?: string, adoptRepairGen?: number, expectedEpoch?: string): void {
		const { subId, gen, repairGen } = sub.window;
		const previous = sub.lifecycle;
		const tracking = previous?.phase === 'snapshot' || previous?.phase === 'registering' ? previous : undefined;
		sub.lifecycle = {
			phase: 'snapshot',
			repairGen,
			confirmSession,
			unconfirmedCount: tracking?.unconfirmedCount ?? 0,
			unconfirmedEpoch: tracking?.unconfirmedEpoch
		};
		const command = { type: 'needSnapshot', subId, gen, repairGen } as const;
		this.#commands.push(adoptRepairGen === undefined ? command : { ...command, adoptRepairGen, expectedEpoch });
	}

	#queueSave(window: WindowState, immediate: boolean): void {
		if (this.options.hasCache && window.status === 'live' && window.epoch !== undefined) {
			this.#commands.push({
				type: 'saveCache',
				subId: window.subId,
				gen: window.gen,
				scopeKey: window.scopeKey,
				epoch: window.epoch,
				accessGen: this.scopeAccessGen(window.scopeKey),
				immediate
			});
		}
	}

	#evictCache(scopeKey: string, retiredEpoch?: string): void {
		const accessGen = this.scopeAccessGen(scopeKey) + 1;
		this.#accessGens.set(scopeKey, accessGen);
		if (this.options.hasCache) {
			this.#commands.push({
				type: 'evictCache',
				scopeKey,
				contractVersion: this.contract.version,
				principalKey: this.options.principalKey,
				accessGen,
				retiredEpoch
			});
		}
	}

	#revokeScope(scopeKey: string, fallback: SyncError, denials?: ReadonlyMap<WindowState, SyncError>): void {
		const replica = this.replica.replicas.get(scopeKey);
		const listeners = new Set<Listener>();
		const remove: { subId: string; gen: number }[] = [];
		for (const sub of this.#subscriptions.values()) {
			const { window, events } = sub;
			if (window.scopeKey !== scopeKey || window.status === 'revoked') {
				continue;
			}
			const wasHeld = sub.lifecycle?.phase === 'held';
			sub.lifecycle = undefined;
			const error = denials?.get(window) ?? fallback;
			if (events) {
				window.status = 'revoked';
				window.error = error;
				this.#collectWindow(window, listeners);
			} else {
				this.#collect(
					scopeKey,
					this.replica.applyRevoked(window.subId, window.gen, error),
					undefined,
					listeners
				);
			}
			if (!wasHeld) {
				remove.push({ subId: window.subId, gen: window.gen });
			}
		}
		for (const [reqId, mutation] of this.#requests) {
			if (mutation.scopeKey === scopeKey) {
				this.#requests.delete(reqId);
			}
		}
		this.#evictCache(scopeKey);
		if (remove.length && this.#session !== undefined) {
			this.#send({ t: 'sub', remove });
		}
		if (replica) {
			this.#collect(scopeKey, undefined, this.ledger.purgeScope(replica), listeners);
		}
		this.#dispatch();
		this.#enqueueOwned(listeners);
	}

	#delta(subId: string, gen: number, delta: DeltaBody, listeners: Set<Listener>): void {
		const sub = this.#active(subId, gen);
		if (!sub || sub.events) {
			return;
		}
		const { window } = sub;
		const update = this.replica.applyDelta(subId, gen, delta);
		sub.remainingCredit--;
		if (update?.needsRepair) {
			this.#startRepair(sub);
		} else if (update && (sub.lifecycle?.phase === 'snapshot' || sub.lifecycle?.phase === 'registering')) {
			sub.lifecycle = undefined;
		}
		if (sub.remainingCredit * 2 < this.#defaultCredit) {
			if (window.status !== 'repairing') {
				this.#send({ t: 'ack', items: [{ subId, gen, seq: window.at }] });
			}
			this.#send({ t: 'credit', items: [{ subId, gen, add: this.#defaultCredit - sub.remainingCredit }] });
			sub.remainingCredit = this.#defaultCredit;
		}
		if (update) {
			this.#transition(window, update, listeners);
		}
	}

	#applyPage(
		sub: Subscription,
		page: Snapshot,
		extend: boolean,
		expectedRepairGen?: number,
		cutOffered = false,
		fromRepair = false,
		cutGrant?: string
	): boolean {
		const { window } = sub;
		const { subId, gen, scopeKey } = window;
		const priorEpoch = this.replica.replicas.get(scopeKey)?.epoch;
		const update = extend
			? this.replica.applyExtend(subId, gen, page)
			: this.replica.applySnapshot(subId, gen, page, undefined, expectedRepairGen);
		if (!update) {
			return false;
		}
		if (priorEpoch !== undefined && priorEpoch !== page.epoch) {
			this.#evictCache(scopeKey, priorEpoch);
		}
		if (!extend && this.#session !== undefined) {
			const active = sub.lifecycle;
			const confirm =
				cutOffered &&
				active?.phase === 'snapshot' &&
				active.repairGen === window.repairGen &&
				active.confirmSession === this.#session;
			if (confirm) {
				sub.lifecycle = undefined;
				this.#send({ t: 'ack', items: [{ subId, gen, seq: page.at }] });
			} else {
				// EDGE_CASE: Reset or unoffered cut unlinks the server slot; restart replay at the installed cut.
				const unconfirmedCount = fromRepair
					? active?.phase === 'snapshot' && active.unconfirmedEpoch === page.epoch
						? active.unconfirmedCount + 1
						: 1
					: 0;
				sub.lifecycle = { phase: 'registering', unconfirmedCount, unconfirmedEpoch: page.epoch, cutGrant };
				window.gen++;
				sub.remainingCredit = this.#defaultCredit;
				this.registerWindow(subId);
			}
		}
		for (const id of update.changedWindows) {
			const sibling = this.#subscriptions.get(id);
			if (
				sibling &&
				sibling !== sub &&
				sibling.lifecycle?.phase !== 'held' &&
				sibling.window.status === 'repairing'
			) {
				this.#startRepair(sibling);
			}
		}
		this.#transition(window, update, undefined, page.at);
		return true;
	}

	#transition(window: WindowState, update?: ReplicaChanges, batch?: Set<Listener>, snapshotAt?: number): void {
		const { epoch, scopeKey } = window;
		const replica = this.replica.replicas.get(scopeKey)!;
		let ledger: LedgerChanges | undefined;
		if (!update?.needsRepair && epoch !== undefined) {
			if (update?.coveredMutations.length) {
				this.options.onMutationCoverage?.(window.subId, update.coveredMutations);
			}
			this.#queueSave(window, snapshotAt !== undefined);
			const snapshot = snapshotAt === undefined ? undefined : { at: snapshotAt, epoch };
			const reconcile = window.status === 'live' || Boolean(update?.coveredMutations.length);
			if (reconcile || update) {
				ledger = this.ledger.reconcileCoverage(
					replica,
					update?.changedRowKeys,
					update?.coveredMutations,
					snapshot,
					reconcile
				);
			}
		}
		const listeners = batch ?? new Set<Listener>();
		this.#collect(scopeKey, update, ledger, listeners);
		if (!update) {
			this.#collectWindow(window, listeners);
		}
		if (!batch) {
			this.#enqueueOwned(listeners);
		}
	}

	#windowView(window: WindowState, previous?: WindowView): WindowView {
		const ids = this.replica.readWindowIds(window.subId);
		return {
			ids: previous && sameIds(previous.ids, ids) ? previous.ids : ids,
			status: window.status,
			dataState: window.dataState,
			error: window.error,
			meta: window.meta,
			hasMore: Boolean(window.next) && window.next !== 'end' && window.status !== 'revoked'
		};
	}

	#collectWindow(window: WindowState, listeners: Set<Listener>): void {
		const registered = this.#windowListeners.get(window.subId);
		if (!registered) {
			return;
		}
		const previous = registered.view;
		const next = this.#windowView(window, previous);
		if (
			previous.ids !== next.ids ||
			previous.status !== next.status ||
			previous.dataState !== next.dataState ||
			previous.error !== next.error ||
			previous.meta !== next.meta ||
			previous.hasMore !== next.hasMore
		) {
			registered.view = next;
			for (const listener of registered.listeners) {
				listeners.add(listener);
			}
		}
	}

	#notifyWindow(window: WindowState): void {
		const listeners = new Set<Listener>();
		this.#collectWindow(window, listeners);
		this.#enqueueOwned(listeners);
	}

	#flushListeners(listeners: Set<Listener>): void {
		const invoke = () => {
			for (const listener of listeners) {
				try {
					listener();
				} catch (cause) {
					this.#reportObserverError(cause);
				}
			}
		};
		if (this.#flushing) {
			invoke();
			return;
		}
		this.#flushing = true;
		try {
			this.#batch(invoke);
		} catch (cause) {
			this.#reportObserverError(cause);
		} finally {
			this.#flushing = false;
		}
	}

	#reportObserverError(cause: unknown): void {
		if (this.options.onObserverError) {
			this.options.onObserverError(cause);
		} else {
			this.#fail(normalizeSyncError(cause));
		}
	}

	#collect(
		scopeKey: string,
		update: ReplicaChanges | undefined,
		ledger: LedgerChanges | undefined,
		listeners: Set<Listener>
	): void {
		for (const { mutationId, error } of ledger?.cancelled ?? []) {
			this.#commands.push({ type: 'mutationFailed', mutationId, error });
		}
		const scopeRows = this.#rowListeners.get(scopeKey);
		if (scopeRows) {
			const changedRowKeys = update?.changedRowKeys;
			for (const keys of [changedRowKeys, ledger?.affectedKeys]) {
				if (!keys) {
					continue;
				}
				for (const key of keys) {
					if (keys === changedRowKeys || !changedRowKeys?.has(key)) {
						const rowListeners = scopeRows.get(key);
						if (rowListeners) {
							for (const listener of rowListeners) {
								listeners.add(listener);
							}
						}
					}
				}
			}
		}
		const scopeAttached = this.#attachedListeners.get(scopeKey);
		if (scopeAttached && update?.changedAttached.length) {
			for (const { kind, key } of update.changedAttached) {
				const attachedListeners = scopeAttached.get(kind)?.get(key);
				if (attachedListeners) {
					for (const listener of attachedListeners) {
						listeners.add(listener);
					}
				}
			}
		}
		const replica = this.replica.replicas.get(scopeKey);
		const windows = replica?.windows;
		let overlayHit = false;
		if (replica?.overlayRows.size && update?.changedRowKeys.size) {
			for (const key of update.changedRowKeys) {
				if (replica.overlayRows.has(key)) {
					overlayHit = true;
					break;
				}
			}
		}
		const candidates = ledger?.affectedKeys.size || overlayHit ? windows?.keys() : update?.changedWindows;
		for (const subId of candidates ?? []) {
			const window = windows?.get(subId);
			if (window) {
				this.#collectWindow(window, listeners);
			}
		}
	}

	#notify(scopeKey: string, update?: ReplicaChanges, ledger?: LedgerChanges): void {
		const listeners = new Set<Listener>();
		this.#collect(scopeKey, update, ledger, listeners);
		this.#enqueueOwned(listeners);
	}
}
