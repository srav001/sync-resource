import { createCodecCache } from '../contract/codec.ts';
import { ACTOR_FEED_NAME, standardCodecAdapter } from '../contract/index.ts';
import type {
	ActionSpec,
	AnyCollectionContract,
	AnyFeed,
	AnyLensContract,
	Contract,
	Tx,
	ValueTx,
	WindowOptions
} from '../contract/index.ts';
import { cacheIdentityMismatch, ClientKernel } from '../core/client-kernel.ts';
import type { CachedWindowRecord, ClientCommand, OpenWindowSpec } from '../core/client-kernel.ts';
import { TransportLeader } from '../core/leader.ts';
import type { LeaderRole, LockAdapter, ServerLineRoute } from '../core/leader.ts';
import { projectPickRow } from '../core/ledger.ts';
import type { PendingMutation } from '../core/ledger.ts';
import { authoritativeRow, VALUE_KEY } from '../core/replica.ts';
import type {
	ReplicaFeedConfig,
	RowRecord,
	ScopeReplica,
	Snapshot,
	WindowDataState,
	WindowState,
	WindowStatus
} from '../core/replica.ts';
import {
	byteLengthUtf8,
	decodeServerFrame,
	encodeWireFrame,
	fromWireError,
	isBoolean,
	isFiniteNumber,
	isJsonObject,
	isJsonValue,
	isString,
	isSyncWireError,
	normalizeSyncError,
	PROTOCOL_VERSION,
	stableJson,
	syncError
} from '../shared/index.ts';
import type {
	ActionReqFrame,
	ClientWireFrame,
	EventFrame,
	JobStatusReqFrame,
	JsonObject,
	JsonValue,
	ResFrame,
	ResOkFrame,
	ServerWireFrame,
	SnapshotReqFrame,
	SortKey,
	SortRange,
	SubAddSpec,
	SubFrame,
	SyncError
} from '../shared/index.ts';
import * as StableJson from '../shared/stableJson.ts';
import { CacheSaveScheduler, flushMessages, isValidCachedWindowRecord, resetMessageFlush } from './cache-scheduler.ts';
import type { SaveSource } from './cache-scheduler.ts';
import { CacheWorkQueue } from './cache.ts';
import type { CachePermit } from './cache.ts';
import { chunkControlFrames } from './control-frames.ts';
import type { ClientStats, ClientTree, ConnectOptions, EventOptions, EventsHandle, SyncClientControl } from './core.ts';
import { createBroadcastChannelPort, createWebLockAdapter, ResponseWaiters } from './transports.ts';
import type { SyncTransport, TransportConnection } from './transports.ts';

// EDGE_CASE: Trust the decoder by function identity, not a transport's advertised kind.
const validatedSnapshots = new WeakSet<SyncTransport['snapshot']>();

function snapshotMethod(transport: { readonly snapshot: SyncTransport['snapshot'] }): SyncTransport['snapshot'] {
	return transport.snapshot;
}

export function trustedTransport(transport: SyncTransport): SyncTransport {
	validatedSnapshots.add(snapshotMethod(transport));
	return transport;
}

type Listener = () => void;
type Subscribe = (listener: Listener) => () => void;
type FeedsMap = Record<string, AnyFeed>;
type Awaitable<T> = T | Promise<T>;
type ReadEffect = (signal?: AbortSignal) => Promise<void>;
type ClientMode = 'promise' | 'effect';
type ClientLifecycle = 'active' | 'paused' | 'disposed';

type Request = JobStatusReqFrame | ActionReqFrame;
type EvictCommand = Extract<ClientCommand, { type: 'evictCache' }>;
type RepairCommand = Extract<ClientCommand, { type: 'needSnapshot' }>;
type RuntimeAction = ActionSpec<unknown, Tx<unknown> | ValueTx<unknown>, object, object, object, object>;
type RuntimeActions = Record<string, <Input>(input: Input) => Promise<unknown>>;
type RuntimeScope = { readonly wire: JsonValue; readonly key: string };
type ScopeSource = () => Awaitable<RuntimeScope>;

interface Deferred<T> {
	readonly promise: Promise<T>;
	readonly resolve: (value: T) => void;
	readonly reject: (cause: unknown) => void;
}

function deferred<T>(): Deferred<T> {
	let resolve!: Deferred<T>['resolve'];
	let reject!: Deferred<T>['reject'];
	const promise = new Promise<T>((res, rej) => {
		resolve = res;
		reject = rej;
	});
	return { promise, resolve, reject };
}

function disposable(dispose: () => void): EventsHandle {
	return { dispose, [Symbol.dispose]: dispose };
}

function wireValue(cause: unknown): JsonValue {
	if (!isJsonValue(cause)) {
		throw syncError('Validation', 'Codec must produce JSON.');
	}
	return cause;
}

function sameJsonValue(left: JsonValue | undefined, right: JsonValue | undefined): boolean {
	return (
		left === right ||
		(left !== undefined &&
			right !== undefined &&
			(isJsonObject(left) || Array.isArray(left)) &&
			(isJsonObject(right) || Array.isArray(right)) &&
			stableJson(left) === stableJson(right))
	);
}

function syncValue<T>(value: Awaitable<T>): T {
	if (value instanceof Promise) {
		value.catch(() => {});
		throw syncError('Validation', 'Optimistic transactions and collection predicates require synchronous codecs.');
	}
	return value;
}

function sortKey(cause: unknown): cause is SortKey {
	return Array.isArray(cause) && cause.every((key) => isString(key) || isFiniteNumber(key));
}

function snapshotRows(cause: unknown, validated: boolean): cause is readonly RowRecord[] {
	return (
		Array.isArray(cause) &&
		cause.every(
			(row) =>
				isJsonObject(row) &&
				isString(row.key) &&
				Number.isSafeInteger(row.rev) &&
				(validated ? Object.hasOwn(row, 'row') : isJsonValue(row.row)) &&
				(row.sortKey === undefined || sortKey(row.sortKey)) &&
				(row.sourceScope === undefined || isString(row.sourceScope))
		)
	);
}

function isSortRange(cause: unknown): cause is SortRange {
	return (
		isJsonObject(cause) &&
		(cause.from === undefined || sortKey(cause.from)) &&
		(cause.to === undefined || sortKey(cause.to)) &&
		(cause.fromInclusive === undefined || isBoolean(cause.fromInclusive)) &&
		(cause.toInclusive === undefined || isBoolean(cause.toInclusive))
	);
}

function parseSnapshot(frame: ResOkFrame, validated: boolean): Snapshot {
	const data = frame.data;
	if (!isJsonObject(data)) {
		throw syncError('Protocol', 'Expected a positioned snapshot.');
	}
	const { items, range, bound, next, meta, attached, includedMutations } = data;
	const at = frame.at ?? data.at;
	const epoch = frame.epoch ?? data.epoch;
	if (
		!snapshotRows(items, validated) ||
		!isFiniteNumber(at) ||
		!Number.isSafeInteger(at) ||
		at < 0 ||
		!isString(epoch) ||
		(bound !== undefined && !sortKey(bound)) ||
		(next !== undefined && !isString(next)) ||
		(range !== undefined && !isSortRange(range)) ||
		(attached !== undefined && !isJsonObject(attached)) ||
		(includedMutations !== undefined && (!Array.isArray(includedMutations) || !includedMutations.every(isString)))
	) {
		throw syncError('Protocol', 'Invalid positioned snapshot.');
	}
	const attachedRows: Record<string, readonly RowRecord[]> = {};
	if (attached) {
		for (const kind in attached) {
			if (Object.hasOwn(attached, kind)) {
				const rows = attached[kind];
				if (!snapshotRows(rows, validated)) {
					throw syncError('Protocol', 'Invalid attached snapshot rows.');
				}
				StableJson.setJsonProp(attachedRows, kind, rows);
			}
		}
	}
	return { at, epoch, items, bound, next, meta, range, includedMutations, attached: attachedRows };
}

function successful(frame: ResFrame): ResOkFrame {
	if (!frame.ok) {
		throw fromWireError(frame.error);
	}
	return frame;
}

function relayable(frame: ClientWireFrame): frame is Extract<ClientWireFrame, { t: 'req' | 'sub' | 'ack' | 'credit' }> {
	return frame.t === 'req' || frame.t === 'sub' || frame.t === 'ack' || frame.t === 'credit';
}

const HANDLE_BATCH = Symbol('sync-resource.handleBatch');

interface BatchableHandle {
	readonly [HANDLE_BATCH]: (batch: (run: () => void) => void) => void;
}

export function setHandleBatch(handle: EventsHandle, batch: (run: () => void) => void): void {
	const batchable: EventsHandle & Partial<BatchableHandle> = handle;
	batchable[HANDLE_BATCH]?.(batch);
}

async function waitForResult<T>(result: Promise<T>, signal: AbortSignal, message: string): Promise<T> {
	let abort!: Listener;
	try {
		return await new Promise<T>((resolve, reject) => {
			abort = () => reject(syncError('Cancelled', message));
			signal.addEventListener('abort', abort, { once: true });
			result.then(resolve, reject);
		});
	} finally {
		signal.removeEventListener('abort', abort);
	}
}

class Task<T> {
	readonly controller = new AbortController();
	readonly #result: Promise<T>;
	#waiters = 0;

	constructor(run: (signal: AbortSignal) => Promise<T>) {
		this.#result = run(this.controller.signal);
	}

	async join(signal?: AbortSignal): Promise<T> {
		const active = signal ? AbortSignal.any([signal, this.controller.signal]) : this.controller.signal;
		if (active.aborted) {
			throw syncError('Cancelled', 'Sync request cancelled.');
		}
		this.#waiters++;
		try {
			return await waitForResult(this.#result, active, 'Sync request cancelled.');
		} finally {
			if (--this.#waiters === 0) {
				this.controller.abort();
			}
		}
	}
}

export class DecodedActionError<T> {
	readonly value: T;
	constructor(value: T) {
		this.value = value;
	}
}

function leads(role: LeaderRole | 'paused'): boolean {
	return role === 'leader' || role === 'standalone';
}

interface SnapshotSaveSource {
	readonly subId: string;
	readonly source: SaveSource;
}

interface WindowCacheState {
	scopeKey?: string;
	cacheKey?: string;
	permit?: CachePermit;
	freshness?: number;
	hydratedSavedAt?: number;
	observedSavedAt: number;
	evictionGen: number;
}

function queryKeyFor(query: JsonValue | undefined, limit: number | undefined, after: string | undefined): string {
	return stableJson([query ?? null, limit ?? null, after ?? null]);
}

function cacheKeyFor(principal: string, scopeKey: string, queryKey: string): string {
	return stableJson([principal, scopeKey, queryKey]);
}

function hasTab(members: ReadonlySet<string>, tab: string): boolean {
	for (const subId of members) {
		if (StableJson.tabPrefix(subId) === tab) {
			return true;
		}
	}
	return false;
}

function setFor<V>(map: Map<string, Set<V>>, key: string): Set<V> {
	let members = map.get(key);
	if (!members) {
		members = new Set();
		map.set(key, members);
	}
	return members;
}

interface TrackedSubscription {
	readonly spec: SubAddSpec;
	readonly scopeKey: string;
	readonly cacheKey?: string;
	live: boolean;
}

interface LeaderState {
	readonly subscriptions: Map<string, TrackedSubscription>;
	readonly keyMembers: Map<string, Set<string>>;
	readonly publishedOwners: Map<string, string>;
	readonly preferredOwners: Map<string, { readonly tab: string; readonly savedAt: number }>;
	readonly ownedCacheKeys: Set<string>;
	readonly relayedReads: Set<string>;
}

interface LensMutation {
	readonly mutation: PendingMutation;
	readonly missing: ReadonlyMap<string, JsonObject>;
	readonly coveredLenses: Set<string>;
}

function lensSourceKey(lens: AnyLensContract, id: string, sourceScope: string): string | undefined {
	if (lens.globallyUniqueKeys) {
		return id;
	}
	const parsed: JsonValue = JSON.parse(id);
	return Array.isArray(parsed) && parsed[0] === sourceScope && isString(parsed[1]) ? parsed[1] : undefined;
}

function coversLensMutation(window: WindowState, entry: LensMutation, replica?: ScopeReplica): boolean {
	if (entry.coveredLenses.has(window.subId)) {
		return true;
	}
	const { ackAt, ackEpoch } = entry.mutation;
	if (ackAt === undefined || window.epoch === undefined) {
		return false;
	}
	if (ackEpoch !== undefined && replica?.pastEpochs.has(ackEpoch)) {
		return true;
	}
	return (ackEpoch === undefined || ackEpoch === window.epoch) && window.at >= ackAt;
}

class Client {
	readonly kernel: ClientKernel;
	readonly codec: ReturnType<typeof createCodecCache>;
	lensRevision = 0;
	readonly #lensMutations = new Map<string, LensMutation>();
	readonly #lensListeners = new Set<Listener>();
	readonly #lensPickSources = new Set<string>();
	readonly #leader?: TransportLeader;
	readonly #leaderState?: LeaderState;
	readonly #transport: SyncTransport;
	readonly #options: ConnectOptions;
	readonly #tabId: string;
	readonly #namespace: string;
	readonly #principal: string;
	readonly #version: string;
	readonly #sorts = new Map<string, NonNullable<ReplicaFeedConfig['sort']>>();
	readonly #actions = new Map<string, Deferred<ResFrame>>();
	readonly #remote: ResponseWaiters;
	readonly #mode: ClientMode;
	readonly #jobs = new Map<string, Task<unknown>>();
	readonly #remoteSavedAt = new Map<string, number>();
	#clock = 0;
	readonly #windows = new Map<string, ClientWindow>();
	readonly #opening = new Set<ClientWindow>();
	readonly #evictionFailed = new Set<string>();
	readonly #localEvicting = new Set<string>();
	readonly #readLifetime = new AbortController();
	readonly #actorListeners = new Map<string, Set<Listener>>();
	readonly #readyListeners = new Set<Listener>();
	#actorStarted = false;
	readonly #locks?: LockAdapter;
	readonly #cacheWork = new CacheWorkQueue();
	readonly #cacheSaves?: CacheSaveScheduler;
	#outbox?: { readonly connection: TransportConnection; readonly frames: ClientWireFrame[] };
	#connection?: TransportConnection;
	#session = '';
	#sessionLifetime = new AbortController();
	#sessionGen = 0;
	#term = 0;
	#timer?: ReturnType<typeof setTimeout>;
	#failures = 0;
	#reconnects = 0;
	#lastError?: SyncError;
	#lifecycle: ClientLifecycle = 'active';
	#draining = false;

	constructor(contract: Contract<FeedsMap>, options: ConnectOptions, mode: ClientMode) {
		this.#options = options;
		this.#mode = mode;
		for (const feed of Object.values(contract.feeds)) {
			if (feed._kind === 'lens' && feed.pick) {
				this.#lensPickSources.add(feed.from.name);
			}
		}
		this.#transport = options.transport;
		this.#remote = new ResponseWaiters(options.transport.responseLimits);
		this.#version = contract.version;
		this.#tabId = options.tabId ?? crypto.randomUUID();
		if (!/^[\w-]+$/u.test(this.#tabId)) {
			throw syncError('Validation', 'Tab ID must contain only letters, digits, underscores, or hyphens.');
		}
		this.#principal = options.principalKey ?? 'anonymous';
		const multi = options.multiTab === true ? {} : options.multiTab || undefined;
		const channelName =
			multi?.channelName ??
			stableJson(['sync-resource', this.#principal, contract.version, options.clientNamespace ?? null]);
		this.#namespace = options.clientNamespace ?? (multi ? channelName : this.#tabId);
		this.codec = createCodecCache(options.codecs ?? standardCodecAdapter);
		const locks = multi && (multi.locks ?? createWebLockAdapter());
		const port =
			multi?.port ??
			(multi && locks && globalThis.BroadcastChannel ? createBroadcastChannelPort(channelName) : undefined);
		if (multi && port) {
			this.#leader = new TransportLeader({
				...multi,
				tabId: this.#tabId,
				channelName,
				port,
				locks,
				cache: options.cache !== undefined
			});
			this.#leaderState = {
				subscriptions: new Map(),
				keyMembers: new Map(),
				publishedOwners: new Map(),
				preferredOwners: new Map(),
				ownedCacheKeys: new Set(),
				relayedReads: new Set()
			};
		}
		const leader = this.#leader;
		const principal = this.#principal;
		this.#locks = leader ? locks : undefined;
		const kernel = (this.kernel = new ClientKernel(contract, {
			tabId: this.#tabId,
			presenter: leader,
			principalKey: principal,
			hasCache: options.cache !== undefined,
			batch: options.batch,
			onObserverError: (cause) => this.report(cause),
			onMutationCoverage: (subId, mutationIds) => {
				for (const id of mutationIds) {
					this.#lensMutations.get(id)?.coveredLenses.add(subId);
				}
			}
		}));
		if (options.cache) {
			this.#cacheSaves = new CacheSaveScheduler({
				kernel,
				cache: options.cache,
				work: this.#cacheWork,
				locks: this.#locks,
				version: this.#version,
				principalKey: principal,
				debounceMs: options.cacheSaveDebounceMs ?? 250,
				isOwner: this.#leaderState ? (key) => this.#isCacheOwner(key) : () => true,
				windowCache: (subId) => this.#windows.get(subId)?.cache,
				observeClock: (savedAt) => this.#observeClock(savedAt),
				onRemovalOverflow: (command) => this.#tx(() => kernel.requestRepair(command.subId)),
				onPersisted: leader
					? (key, savedAt, snapshot) => {
							resetMessageFlush();
							leader.publishCacheSaved(key, savedAt, snapshot);
						}
					: undefined,
				onPersistedSnapshot: leader
					? (key, savedAt) => {
							if (this.role() === 'leader') {
								this.#claimPreferredOwner(key, this.#tabId, savedAt);
							} else {
								leader.claimCacheOwner(key, savedAt);
							}
						}
					: undefined,
				onError: (cause) => this.report(cause)
			});
		}
		if (leader || options.cache !== undefined) {
			globalThis.addEventListener?.('pagehide', this.#pageHide);
		}
		if (options.cache !== undefined) {
			globalThis.document?.addEventListener('visibilitychange', this.#visibilityChange);
		}
		if (leader) {
			const leaderState = this.#leaderState!;
			leader.onLine((line) => this.#receive(line));
			leader.onSend((frame) => this.#physicalSend(frame));
			leader.onCacheOwnerClaim((key, owner, savedAt) => {
				this.#observeClock(savedAt);
				this.#claimPreferredOwner(key, owner, savedAt);
			});
			leader.onCacheSaved((key, savedAt, snapshot) => {
				this.#observeClock(savedAt);
				this.#rememberRemoteSavedAt(key, savedAt);
				for (const owner of this.#opening) {
					if (owner.cache.cacheKey === key && savedAt > owner.cache.observedSavedAt) {
						owner.cache.observedSavedAt = savedAt;
					}
				}
				if (snapshot) {
					this.#repairWindows(
						(owner) =>
							owner.cache.hydratedSavedAt !== undefined &&
							owner.cache.cacheKey === key &&
							owner.cache.hydratedSavedAt < savedAt
					);
				}
			});
			leader.onCacheEvict((scopeKey, retiredEpoch) => {
				this.#cacheSaves?.cancelDisposed(scopeKey, (subId) => !this.#windows.has(subId));
				this.#invalidateOpening(scopeKey);
				this.#repairWindows(
					(owner) =>
						owner.cache.scopeKey === scopeKey &&
						owner.status() !== 'revoked' &&
						(retiredEpoch === undefined ||
							owner.cache.hydratedSavedAt !== undefined ||
							owner.status() === 'loading' ||
							owner.status() === 'repairing'),
					true
				);
				if (retiredEpoch !== undefined && this.#options.cache?.readForOpen) {
					this.#refreshPeerEpochPermits(scopeKey, retiredEpoch);
				}
			});
			leader.onSessionReset(() => {
				if (this.#session) {
					this.#disconnect(true);
				}
			});
			leader.onCacheOwner((key, owner) => {
				const owned = owner === this.#tabId;
				if (owned) {
					leaderState.ownedCacheKeys.add(key);
				} else {
					leaderState.ownedCacheKeys.delete(key);
				}
				this.#cacheSaves?.setOwned(key, owned);
			});
			leader.onSubFailed((subId, gen, wireError) => {
				const error = fromWireError(wireError);
				this.report(error);
				this.#tx(() => kernel.failRegistration(subId, error, gen));
			});
			leader.onTabJoin((tab) => {
				for (const [key, members] of leaderState.keyMembers) {
					if (hasTab(members, tab)) {
						this.#syncKeyOwner(key, tab);
					}
				}
			});
			leader.onTabClose((tab) => {
				const remove: { readonly subId: string; readonly gen: number }[] = [];
				for (const { spec } of leaderState.subscriptions.values()) {
					if (StableJson.tabPrefix(spec.subId) === tab) {
						remove.push({ subId: spec.subId, gen: spec.gen });
					}
				}
				if (remove.length) {
					this.#physicalSend({ t: 'sub', remove });
				}
				for (const id of leaderState.relayedReads) {
					if (StableJson.tabPrefix(id) === tab) {
						this.#physicalSend({ t: 'req', op: 'cancel', reqId: `${id}.cancel`, targetReqId: id });
					}
				}
				this.#flushOutbox();
			});
			let activeRole: LeaderRole | 'paused' = leader.paused ? 'paused' : leader.role;
			leader.onRoleChange((role, term) => {
				const next: LeaderRole | 'paused' = leader.paused ? 'paused' : role;
				const wasPaused = activeRole === 'paused';
				const wasLeader = leads(activeRole);
				const isLeader = leads(next);
				const termChanged = term !== this.#term;
				activeRole = next;
				this.#term = term;
				if (next === 'paused') {
					this.#suspend();
					return;
				}
				if (wasPaused) {
					this.#resume(true);
				}
				if ((termChanged || (wasLeader && !isLeader)) && this.#lifecycle !== 'disposed') {
					this.#flushTeardown();
				}
				if (termChanged || wasLeader || isLeader) {
					leaderState.ownedCacheKeys.clear();
				}
				if (termChanged || (!isLeader && this.#connection)) {
					this.#disconnect(false);
				}
				if (isLeader) {
					leaderState.publishedOwners.clear();
					leaderState.preferredOwners.clear();
					this.#open();
					if (!wasLeader) {
						this.kernel.queueCacheSaves();
						this.drain();
					}
				}
			});
			leader.start();
			globalThis.addEventListener?.('focus', this.notifyFocus);
			if (globalThis.document?.hasFocus()) {
				this.notifyFocus();
			}
		} else {
			this.#open();
		}
	}

	#isCacheOwner(key: string): boolean {
		const role = this.role();
		if (role === 'standalone') {
			return true;
		}
		if (role === 'leader') {
			const published = this.#leaderState!.publishedOwners.get(key);
			return published === undefined || published === this.#tabId;
		}
		return this.#leaderState!.ownedCacheKeys.has(key);
	}

	#trackSubFrame(frame: SubFrame): void {
		const state = this.#leaderState!;
		const affected = new Set<string>();
		for (const { subId, gen } of frame.remove ?? []) {
			const removed = this.#untrackSub(subId, gen);
			if (removed) {
				affected.add(removed);
			}
		}
		for (const spec of frame.add ?? []) {
			const prior = this.#untrackSub(spec.subId);
			if (prior) {
				affected.add(prior);
			}
			const scopeKey = StableJson.makeScopeKey(spec.feed, spec.params);
			const kind = this.kernel.contract.feedByName.get(spec.feed)?.feed._kind;
			const cacheKey =
				kind && kind !== 'events'
					? cacheKeyFor(
							this.#principal,
							scopeKey,
							queryKeyFor(spec.query, spec.window?.limit, spec.window?.after)
						)
					: undefined;
			state.subscriptions.set(spec.subId, { spec, scopeKey, cacheKey, live: false });
			if (cacheKey) {
				setFor(state.keyMembers, cacheKey).add(spec.subId);
				affected.add(cacheKey);
			}
		}
		for (const key of affected) {
			this.#syncKeyOwner(key);
		}
	}

	#untrackSub(subId: string, gen?: number): string | undefined {
		const state = this.#leaderState!;
		const existing = state.subscriptions.get(subId);
		if (!existing || (gen !== undefined && existing.spec.gen !== gen)) {
			return undefined;
		}
		state.subscriptions.delete(subId);
		const key = existing.cacheKey;
		if (key) {
			const members = state.keyMembers.get(key);
			if (members?.delete(subId) && !members.size) {
				state.keyMembers.delete(key);
			}
		}
		return key;
	}

	#claimPreferredOwner(key: string, tab: string, savedAt: number): void {
		const state = this.#leaderState!;
		if (this.role() !== 'leader' || !this.#leader!.isCacheTab(tab)) {
			return;
		}
		const members = state.keyMembers.get(key);
		if (!members || !hasTab(members, tab)) {
			return;
		}
		const current = state.preferredOwners.get(key)?.savedAt ?? 0;
		const floor = tab === this.#tabId ? current : Math.max(current, this.#localKeyFreshness(key));
		if (savedAt >= floor) {
			state.preferredOwners.set(key, { tab, savedAt });
			this.#syncKeyOwner(key);
		}
	}

	#syncKeyOwner(key: string, rejoinedTab?: string): void {
		if (this.role() !== 'leader') {
			return;
		}
		const leader = this.#leader!;
		const state = this.#leaderState!;
		const members = state.keyMembers.get(key);
		const preferred = state.preferredOwners.get(key);
		let nextOwner: string | undefined;
		if (preferred && leader.isCacheTab(preferred.tab) && members && hasTab(members, preferred.tab)) {
			nextOwner = preferred.tab;
		}
		if (nextOwner === undefined) {
			if (preferred) {
				state.preferredOwners.delete(key);
			}
			for (const subId of members ?? []) {
				const tab = StableJson.tabPrefix(subId);
				if (!leader.isCacheTab(tab)) {
					continue;
				}
				if (tab === this.#tabId) {
					nextOwner = this.#tabId;
					break;
				}
				if (nextOwner === undefined || tab < nextOwner) {
					nextOwner = tab;
				}
			}
		}
		const changed = state.publishedOwners.get(key) !== nextOwner;
		if (changed) {
			if (nextOwner === undefined) {
				state.publishedOwners.delete(key);
			} else {
				state.publishedOwners.set(key, nextOwner);
			}
		}
		if (changed || (rejoinedTab !== undefined && nextOwner === rejoinedTab)) {
			leader.publishCacheOwner(key, nextOwner);
		}
		if (changed) {
			this.#cacheSaves?.setOwned(key, nextOwner === this.#tabId);
		}
	}

	#routeFrame(frame: ServerWireFrame): ServerLineRoute | undefined {
		const state = this.#leaderState!;
		if (frame.t === 'subResult') {
			for (const { subId, gen, status } of frame.results) {
				const entry = state.subscriptions.get(subId);
				if (entry?.spec.gen === gen) {
					entry.live = status !== 'denied';
					if (status === 'denied') {
						this.#invalidateOpening(entry.scopeKey);
					}
				}
			}
			return { tabs: ['*'] };
		}
		if (frame.t === 'revoked') {
			const entry = state.subscriptions.get(frame.subId);
			if (entry && (frame.gen === undefined || entry.spec.gen === frame.gen)) {
				this.#invalidateOpening(entry.scopeKey);
			}
			const affected = this.#untrackSub(frame.subId, frame.gen);
			if (affected) {
				this.#syncKeyOwner(affected);
			}
			return { tabs: [StableJson.tabPrefix(frame.subId)] };
		}
		if (frame.t === 'res') {
			if (!frame.ok || frame.done !== false) {
				state.relayedReads.delete(frame.reqId);
			}
			return { tabs: [StableJson.tabPrefix(frame.reqId)] };
		}
		if (frame.t === 'event') {
			const tab = StableJson.tabPrefix(frame.subId);
			const source = state.subscriptions.get(frame.subId);
			const eligible = new Set([tab]);
			if (source) {
				for (const entry of state.subscriptions.values()) {
					if (entry.live && entry.spec.feed === source.spec.feed && entry.scopeKey === source.scopeKey) {
						eligible.add(StableJson.tabPrefix(entry.spec.subId));
					}
				}
			}
			return { tabs: [tab], eventId: frame.eventId, eventEligibleTabs: [...eligible] };
		}
		return undefined;
	}

	subscribeLens(listener: Listener): () => void {
		this.#lensListeners.add(listener);
		return () => this.#lensListeners.delete(listener);
	}

	projectLens(
		lens: AnyLensContract,
		sourceScope: string,
		key: string,
		row: JsonValue | undefined,
		window: WindowState,
		replica?: ScopeReplica
	): JsonValue | undefined {
		const prefix = sourceScope.indexOf('\0');
		if (!this.#lensMutations.size || !lens.pick || prefix < 0) {
			return row;
		}
		const scope = sourceScope.slice(prefix + 1);
		for (const entry of this.#lensMutations.values()) {
			if (
				entry.mutation.scopeKey !== scope ||
				entry.mutation.state === 'failed' ||
				coversLensMutation(window, entry, replica)
			) {
				continue;
			}
			row = projectPickRow(row, key, lens.pick, entry.mutation.patchOps, entry.missing.get(key));
		}
		return row;
	}

	#isPaused(): boolean {
		return this.#lifecycle === 'paused' || Boolean(this.#leader?.paused);
	}

	#suspend(): void {
		this.#invalidateOpening();
		if (this.#lifecycle !== 'disposed') {
			this.#flushTeardown();
		}
		this.#leaderState?.ownedCacheKeys.clear();
		this.#disconnect(true);
	}

	#resume(revalidate: boolean): void {
		this.#invalidateOpening();
		if (revalidate && this.#lifecycle === 'active' && !this.#isPaused()) {
			this.#revalidateOnResume();
		}
	}

	#invalidateOpening(scopeKey?: string): void {
		for (const owner of this.#opening) {
			if (scopeKey === undefined || owner.cache.scopeKey === scopeKey) {
				owner.cache.evictionGen++;
			}
		}
	}

	#repairWindows(match: (owner: ClientWindow, subId: string) => boolean, renewPermit = false): void {
		let repaired = false;
		for (const [subId, owner] of this.#windows) {
			if (!match(owner, subId)) {
				continue;
			}
			if (!renewPermit || !this.#holdAndRenewPermit(subId, owner)) {
				owner.cache.hydratedSavedAt = undefined;
				this.kernel.requestRepair(subId);
			}
			repaired = true;
		}
		if (repaired) {
			this.drain();
		}
	}

	#waitEvictBarrier(scopeKey: string, work?: () => Promise<void>): Promise<void> {
		const locks = this.#locks;
		if (!locks || this.#localEvicting.has(scopeKey)) {
			return work ? work() : Promise.resolve();
		}
		return locks.request(`sync-resource:evict:${scopeKey}`, {}, work ?? (() => Promise.resolve()));
	}

	async #barrierAndProbeWrite(scopeKey: string, key: string): Promise<boolean> {
		const locks = this.#locks;
		if (!locks) {
			return false;
		}
		let busy = false;
		await this.#waitEvictBarrier(scopeKey, () =>
			locks.request(`sync-resource:cache:${key}`, { ifAvailable: true }, async (acquired) => {
				busy = !acquired;
			})
		);
		return busy;
	}

	#rememberRemoteSavedAt(key: string, savedAt: number): void {
		const current = this.#remoteSavedAt.get(key);
		if (current !== undefined && current >= savedAt) {
			return;
		}
		this.#remoteSavedAt.delete(key);
		this.#remoteSavedAt.set(key, savedAt);
		if (this.#remoteSavedAt.size > 512) {
			const oldest = this.#remoteSavedAt.keys().next().value;
			if (oldest !== undefined) {
				this.#remoteSavedAt.delete(oldest);
			}
		}
	}

	async #readCacheOpen(key: string, expected: Required<Parameters<typeof cacheIdentityMismatch>[1]>) {
		const cache = this.#options.cache!;
		const opened = cache.readForOpen
			? await cache.readForOpen(key, expected)
			: { record: await cache.load(key), permit: undefined };
		let { record, permit } = opened;
		if (record !== undefined && !isValidCachedWindowRecord(record)) {
			this.report(new TypeError('Invalid cached window record.'));
			record = undefined;
		} else if (
			!cache.readForOpen &&
			record &&
			!cacheIdentityMismatch(record, expected) &&
			record.accessGen !== undefined
		) {
			permit = { minimumAccessGen: record.accessGen };
		}
		return { record, permit };
	}

	async #readFencedOpen(
		owner: ClientWindow,
		key: string,
		expected: Required<Parameters<typeof cacheIdentityMismatch>[1]>,
		aborted: () => boolean,
		hydrate: boolean
	): Promise<{ readonly record?: CachedWindowRecord; readonly permit?: CachePermit } | undefined> {
		const cache = this.#options.cache!;
		const { scopeKey } = expected;
		const invalid = (cached?: CachedWindowRecord) =>
			cached !== undefined && cacheIdentityMismatch(cached, expected) !== undefined;
		const read = () => this.#readCacheOpen(key, expected);
		while (!aborted()) {
			let writeBusyBefore = false;
			if (hydrate) {
				writeBusyBefore = await this.#barrierAndProbeWrite(scopeKey, key);
			} else {
				await this.#waitEvictBarrier(scopeKey);
			}
			if (aborted()) {
				return undefined;
			}
			const barrier = this.#cacheWork.barrier;
			const evictionGen = owner.cache.evictionGen;
			const unchanged = () => barrier === this.#cacheWork.barrier && evictionGen === owner.cache.evictionGen;
			let loaded = await this.#cacheWork.read(key, read);
			if (aborted()) {
				return undefined;
			}
			if (hydrate && unchanged() && !this.#evictionFailed.has(scopeKey) && invalid(loaded.record)) {
				loaded = await this.#cacheWork.write(key, async () => {
					const current = await read();
					if (!invalid(current.record)) {
						return current;
					}
					await cache.delete(key);
					return read();
				});
			}
			const writeBusy =
				hydrate &&
				(writeBusyBefore || (loaded.record !== undefined && (await this.#barrierAndProbeWrite(scopeKey, key))));
			if (this.#leader) {
				await flushMessages();
			}
			if (aborted()) {
				return undefined;
			}
			// EDGE_CASE: Do not install a record or permit read before a local/cross-tab eviction or suspend/resume.
			if (unchanged()) {
				return {
					record:
						!hydrate || writeBusy || this.#evictionFailed.has(scopeKey) || invalid(loaded.record)
							? undefined
							: loaded.record,
					permit: loaded.permit
				};
			}
		}
		return undefined;
	}

	#cacheExpected(scopeKey: string, feedName: string, queryKey: string) {
		return {
			contractVersion: this.#version,
			principalKey: this.#principal,
			scopeKey,
			feedName,
			queryKey
		};
	}

	#holdAndRenewPermit(subId: string, owner: ClientWindow): boolean {
		const { cacheKey: key, scopeKey } = owner.cache;
		const state = this.kernel.replica.windowsBySubId.get(subId);
		if (!this.#options.cache || !key || !scopeKey || !state) {
			return false;
		}
		const expected = this.#cacheExpected(scopeKey, state.feedName, state.queryKey);
		owner.cache.hydratedSavedAt = undefined;
		owner.cache.permit = undefined;
		const gen = ++owner.cache.evictionGen;
		const releaseHold = owner.holdPermit();
		this.kernel.holdRepair(subId);
		const aborted = () =>
			this.#lifecycle === 'disposed' ||
			owner.disposed ||
			state.status === 'revoked' ||
			this.#isPaused() ||
			owner.cache.evictionGen !== gen;
		const release = () => this.#tx(() => this.kernel.releaseRepair(subId));
		const renew = async () => {
			try {
				const opened = await this.#readFencedOpen(owner, key, expected, aborted, false);
				if (opened && !aborted()) {
					owner.cache.permit = opened.permit;
					release();
				}
			} catch (cause) {
				this.report(cause);
				if (!aborted()) {
					release();
				}
			} finally {
				releaseHold();
			}
		};
		renew().catch((cause) => this.report(cause));
		return true;
	}

	#revalidateOnResume(): void {
		this.#cacheSaves?.clearAllPersisted();
		this.#remoteSavedAt.clear();
		this.#repairWindows((owner) => owner.status() !== 'revoked', true);
	}

	#localKeyFreshness(key: string): number {
		let max = 0;
		for (const owner of this.#windows.values()) {
			if (owner.cache.cacheKey === key) {
				const at = owner.cache.freshness ?? 0;
				if (at > max) {
					max = at;
				}
			}
		}
		return max;
	}

	#canHydrate(owner: ClientWindow, record: CachedWindowRecord | undefined): record is CachedWindowRecord {
		const key = owner.cache.cacheKey;
		if (!record || !key) {
			return false;
		}
		const savedAt = record.savedAt ?? 0;
		return (
			Math.max(owner.cache.observedSavedAt, this.#remoteSavedAt.get(key) ?? 0, this.#localKeyFreshness(key)) <=
				savedAt && !this.#cacheSaves?.isStaleHydration(key, record)
		);
	}

	#flushTeardown(): void {
		this.#cacheSaves?.flushAll(true, (key, savedAt, snapshot) => {
			resetMessageFlush();
			this.#leader?.publishCacheSaved(key, savedAt, snapshot);
		});
		this.#flushOutbox();
	}

	readonly #pageHide = (event: PageTransitionEvent) => {
		if (this.#leader && !event.persisted) {
			return this.dispose();
		}
		if (this.#locks) {
			return;
		}
		this.#invalidateOpening();
		this.#flushTeardown();
	};

	readonly #visibilityChange = () => {
		if (globalThis.document?.visibilityState === 'hidden') {
			this.#cacheSaves?.flushAll(false);
		}
	};

	readonly dispose = () => {
		if (this.#lifecycle === 'disposed') {
			return;
		}
		this.#lifecycle = 'disposed';
		globalThis.removeEventListener?.('focus', this.notifyFocus);
		globalThis.removeEventListener?.('pagehide', this.#pageHide);
		globalThis.document?.removeEventListener('visibilitychange', this.#visibilityChange);
		this.#flushTeardown();
		this.#disconnect();
		this.#readLifetime.abort();
		for (const window of this.#opening) {
			window.dispose();
		}
		for (const window of this.#windows.values()) {
			window.dispose();
		}
		this.#leader?.dispose();
		for (const action of this.#actions.values()) {
			action.reject(syncError('Cancelled', 'Sync client disposed.'));
		}
		this.#actions.clear();
		this.#remoteSavedAt.clear();
		this.#leaderState?.ownedCacheKeys.clear();
		this.#leaderState?.preferredOwners.clear();
		this.#lensMutations.clear();
	};

	readonly role = (): LeaderRole => this.#leader?.role ?? 'standalone';
	readonly term = () => this.#term;
	readonly notifyFocus = () => this.#leader?.notifyFocus(Date.now());
	readonly isConnected = () => this.#session !== '';
	readonly stats = (): ClientStats => ({
		connected: this.isConnected(),
		role: this.role(),
		term: this.term(),
		windows: this.#windows.size,
		pendingActions: this.#actions.size,
		reconnects: this.#reconnects,
		lastError: this.#lastError
	});
	readonly abdicate = () => {
		if (this.#lifecycle === 'disposed') {
			return;
		}
		const alreadyPaused = this.#isPaused();
		this.#lifecycle = 'paused';
		if (this.#leader) {
			const leaderWasPaused = this.#leader.paused;
			this.#leader.abdicate();
			if (!leaderWasPaused) {
				return;
			}
		}
		if (!alreadyPaused) {
			this.#suspend();
		}
	};
	readonly reconnect = () => {
		if (this.#lifecycle === 'disposed') {
			return;
		}
		const wasPaused = this.#lifecycle === 'paused';
		const leaderPaused = this.#leader?.paused ?? false;
		const restartedLeader = Boolean(this.#leader && (leaderPaused || !leads(this.role())));
		this.#lifecycle = 'active';
		this.#disconnect();
		if (this.#leader && !leads(this.role())) {
			this.#leader.abdicate();
		}
		this.#leader?.start();
		if (!restartedLeader) {
			this.#resume(wasPaused);
		}
		this.#open();
	};

	report(cause: unknown): void {
		this.#lastError = normalizeSyncError(cause);
	}

	readonly setBatch = (batch: (run: () => void) => void): void => {
		if (!this.#options.batch) {
			this.kernel.setBatch(batch);
		}
	};

	bindHandle(dispose: () => void): EventsHandle & BatchableHandle {
		return { ...disposable(dispose), [HANDLE_BATCH]: this.setBatch };
	}

	#open(): void {
		if (this.#connection || this.#lifecycle !== 'active' || this.#isPaused() || !leads(this.role())) {
			return;
		}
		const generation = ++this.#sessionGen;
		const active = () => generation === this.#sessionGen && this.#lifecycle === 'active';
		try {
			this.#connection = this.#transport.connectStream(
				{
					t: 'hello',
					v: PROTOCOL_VERSION,
					clientId: this.#namespace,
					term: this.#term,
					contractVersion: this.#version,
					sessionGen: generation
				},
				{
					onLine: (line) =>
						queueMicrotask(() => {
							if (active()) {
								this.#route(line);
							}
						}),
					onOpen: () => {},
					onClose: (reason) =>
						queueMicrotask(() => {
							if (active()) {
								this.#lost(syncError('Transport', reason));
							}
						})
				}
			);
		} catch (cause) {
			this.#lost(cause);
		}
	}

	#disconnect(invalidateSubs = false): void {
		this.#sessionGen++;
		this.#session = '';
		this.#outbox = undefined;
		this.#sessionLifetime.abort();
		clearTimeout(this.#timer);
		const connection = this.#connection;
		this.#connection = undefined;
		connection?.close();
		this.kernel.disconnected(invalidateSubs);
		this.#remote.close('Sync connection changed.');
		if (this.#leaderState) {
			this.#leaderState.subscriptions.clear();
			this.#leaderState.keyMembers.clear();
			this.#leaderState.publishedOwners.clear();
			this.#leaderState.relayedReads.clear();
		}
	}

	#lost(cause: unknown): void {
		this.report(cause);
		this.#disconnect();
		const base = this.#options.reconnectBaseMs ?? 250;
		const max = this.#options.reconnectMaxMs ?? 10000;
		const delay = Math.min(max, base * 2 ** Math.min(this.#failures++, 30));
		this.#timer = setTimeout(() => {
			this.#reconnects++;
			this.#open();
		}, delay);
	}

	#route(line: string): void {
		const leader = this.#leader;
		if (!leader) {
			this.#receive(line);
			return;
		}
		let routing;
		if (/^\s*\{\s*"t"\s*:\s*"(?:event|subResult|revoked|res)"/u.test(line)) {
			const decoded = decodeServerFrame(line);
			if (decoded.ok) {
				routing = this.#routeFrame(decoded.value);
			}
		}
		leader.routeServerLine(line, routing);
	}

	#tx(run: () => void): void {
		this.kernel.transaction(() => {
			try {
				run();
			} finally {
				this.drain();
			}
		});
	}

	#receive(input: string | ServerWireFrame): void {
		this.#tx(() => {
			try {
				let frame: ServerWireFrame;
				let rawBytes = 0;
				if (isString(input)) {
					const header = /^\s*\{\s*"t"\s*:\s*"([^"]+)"/u.exec(input)?.[1];
					if (
						header !== 'welcome' &&
						!(header === 'res' && this.#remote.size) &&
						!(header === undefined && input.trimStart().startsWith('{'))
					) {
						if (this.isConnected() && header !== 'res') {
							this.kernel.handleLine(input);
						}
						return;
					}
					const decoded = decodeServerFrame(input);
					if (!decoded.ok) {
						this.report(decoded.error);
						return;
					}
					frame = decoded.value;
					rawBytes = byteLengthUtf8(input);
				} else {
					frame = input;
					rawBytes = frame.t === 'res' ? byteLengthUtf8(encodeWireFrame(frame)) : 0;
				}
				if (frame.t === 'welcome') {
					if (frame.contractVersion !== this.#version) {
						this.#lost(syncError('Protocol', 'Server contract version mismatch.'));
						return;
					}
					const session = `${frame.term}\0${frame.sessionGen}\0${frame.sessionId}`;
					if (this.#session === session) {
						return;
					}
					this.#sessionLifetime.abort();
					this.#remote.close('Sync session changed.');
					this.#sessionLifetime = new AbortController();
					this.#session = session;
					this.#failures = 0;
					this.kernel.handleFrame(frame);
					for (const listener of this.#readyListeners) {
						listener();
					}
				} else if (frame.t === 'res') {
					this.#remote.push(frame, rawBytes);
				} else if (this.isConnected()) {
					this.kernel.handleFrame(frame);
				}
			} catch (cause) {
				this.report(cause);
			}
		});
	}

	#oversizedError(): SyncError {
		const error = syncError('Protocol', 'Control frame exceeds its byte limit.');
		this.report(error);
		return error;
	}

	#failSubRegistration(spec: SubAddSpec, untrack: boolean): void {
		const error = this.#oversizedError();
		if (untrack && this.#leaderState) {
			const affected = this.#untrackSub(spec.subId, spec.gen);
			if (affected) {
				this.#syncKeyOwner(affected);
			}
		}
		if (StableJson.tabPrefix(spec.subId) === this.#tabId) {
			this.kernel.failRegistration(spec.subId, error, spec.gen);
		} else {
			this.#leader?.failFollowerSub(StableJson.tabPrefix(spec.subId), spec.subId, spec.gen, error.toWire());
		}
	}

	#send(frame: ClientWireFrame): void {
		if (this.#leader && relayable(frame)) {
			if (this.role() === 'follower' && frame.t !== 'req') {
				const chunks = chunkControlFrames(
					[frame],
					this.kernel.maxFrameBytes,
					this.#transport.kind === 'httpSse',
					{
						onOversizedSub: (spec) => this.#failSubRegistration(spec, false),
						onOversizedFrame: () => this.#oversizedError()
					}
				);
				for (const chunk of chunks) {
					for (const item of chunk) {
						if (relayable(item)) {
							this.#leader.send(item);
						}
					}
				}
				return;
			}
			this.#leader.send(frame);
		} else {
			this.#physicalSend(frame);
		}
	}

	#tickClock(): number {
		return this.#leader ? this.#leader.tickClock() : ++this.#clock;
	}

	#observeClock(value?: number): void {
		if (value !== undefined && Number.isSafeInteger(value)) {
			if (this.#leader) {
				this.#leader.observeClock(value);
			} else if (value > this.#clock) {
				this.#clock = value;
			}
		}
	}

	#physicalSend(frame: ClientWireFrame): void {
		const connection = this.#connection;
		if (!connection || (this.#transport.kind === 'httpSse' && (frame.t === 'pong' || frame.t === 'ping'))) {
			return;
		}
		if (this.#leaderState) {
			if (frame.t === 'req') {
				if (frame.op === 'cancel') {
					this.#leaderState.relayedReads.delete(frame.targetReqId);
				} else if (frame.op !== 'action' && StableJson.tabPrefix(frame.reqId) !== this.#tabId) {
					this.#leaderState.relayedReads.add(frame.reqId);
				}
			} else if (frame.t === 'sub') {
				this.#trackSubFrame(frame);
			}
		}
		if (this.#outbox?.connection !== connection) {
			this.#outbox = { connection, frames: [] };
		}
		if (this.#outbox.frames.push(frame) === 1) {
			queueMicrotask(() => this.#flushOutbox());
		}
	}

	#deliverControlResult(frame: ServerWireFrame): void {
		if (this.#leader) {
			this.#leader.routeServerLine(encodeWireFrame(frame), this.#routeFrame(frame));
		} else {
			this.#receive(frame);
		}
	}

	#flushOutbox(): void {
		const pending = this.#outbox;
		this.#outbox = undefined;
		if (!pending || pending.connection !== this.#connection) {
			return;
		}
		const { connection, frames } = pending;
		const chunks = chunkControlFrames(frames, this.kernel.maxFrameBytes, this.#transport.kind === 'httpSse', {
			onOversizedSub: (spec) => this.#failSubRegistration(spec, true),
			onOversizedFrame: (frame) => {
				const error = this.#oversizedError();
				if (frame.t === 'req' && frame.op !== 'cancel') {
					this.#deliverControlResult({ t: 'res', reqId: frame.reqId, ok: false, error: error.toWire() });
				}
			}
		});
		for (const chunk of chunks) {
			connection
				.sendControl(chunk)
				.then((results) => {
					if (connection === this.#connection) {
						for (const result of results) {
							this.#deliverControlResult(result);
						}
					}
				})
				.catch((cause) => {
					if (connection === this.#connection) {
						this.#lost(cause);
					}
				});
		}
	}

	#relayRequest(req: Request | SnapshotReqFrame, signal?: AbortSignal): Promise<ResFrame> | undefined {
		if (signal?.aborted) {
			throw syncError('Cancelled', 'Sync request cancelled.');
		}
		if (this.#transport.kind !== 'ws') {
			return undefined;
		}
		if (this.isConnected() && byteLengthUtf8(encodeWireFrame(req)) > this.kernel.maxFrameBytes) {
			return Promise.resolve({ t: 'res', reqId: req.reqId, ok: false, error: this.#oversizedError().toWire() });
		}
		if (this.role() === 'follower') {
			if (!this.isConnected()) {
				throw syncError('Transport', 'Sync leader is not connected.');
			}
			return this.#remote.request(req, (frame) => this.#send(frame), signal);
		}
		return undefined;
	}

	async #request(req: Request, signal?: AbortSignal): Promise<ResFrame> {
		return (
			this.#relayRequest(req, signal) ??
			(req.op === 'jobStatus' ? this.#transport.jobStatus(req, signal) : this.#transport.action(req))
		);
	}

	async #dispatchAction(frame: ActionReqFrame): Promise<void> {
		const lifetime = this.#sessionLifetime.signal;
		let delay = 100;
		while (!lifetime.aborted && this.#actions.has(frame.mutationId)) {
			let response: ResFrame | undefined;
			try {
				response = await this.#request(frame, lifetime);
			} catch (cause) {
				if (lifetime.aborted) {
					return;
				}
				if (this.role() !== 'follower' || this.#transport.kind !== 'ws') {
					this.#lost(cause);
					return;
				}
				this.report(cause);
			}
			if (lifetime.aborted) {
				return;
			}
			if (
				response &&
				(response.ok ||
					response.error._tag !== 'Unavailable' ||
					response.error.message !== 'Mutation is still in flight')
			) {
				this.#tx(() => this.kernel.onReceipt(frame.mutationId, response));
				return;
			}
			await new Promise<void>((resolve) => {
				const wake = () => {
					clearTimeout(timer);
					lifetime.removeEventListener('abort', wake);
					resolve();
				};
				const timer = setTimeout(wake, delay);
				lifetime.addEventListener('abort', wake, { once: true });
			});
			delay = Math.min(delay * 2, 2000);
		}
	}

	drain(snapshotSource?: SnapshotSaveSource): void {
		if (this.#draining) {
			return;
		}
		this.#draining = true;
		try {
			for (let commands = this.kernel.drainCommands(); commands.length; commands = this.kernel.drainCommands()) {
				for (const command of commands) {
					switch (command.type) {
						case 'send': {
							const { frame } = command;
							if (frame.t === 'req' && frame.op === 'action') {
								this.#dispatchAction(frame).catch((cause) => this.report(cause));
							} else {
								this.#send(frame);
							}
							break;
						}
						case 'needSnapshot':
							this.#windows.get(command.subId)?.repair(command);
							break;
						case 'saveCache': {
							const owner = this.#windows.get(command.subId);
							const key = owner?.cache.cacheKey;
							if (key) {
								const source: SaveSource =
									snapshotSource?.subId === command.subId ? snapshotSource.source : 'delta';
								if (source !== 'delta') {
									owner.cache.hydratedSavedAt = undefined;
								}
								this.#cacheSaves?.schedule(key, { ...command, source });
							}
							break;
						}
						case 'evictCache':
							this.#evictCache(command);
							break;
						case 'mutationReceipt':
							this.#actions.get(command.mutationId)?.resolve(command.response);
							break;
						case 'mutationFailed':
							this.#actions.get(command.mutationId)?.reject(command.error);
							break;
						case 'error':
							this.report(command.error);
							break;
					}
				}
			}
		} finally {
			this.#draining = false;
			if (this.#lensMutations.size) {
				for (const [id, entry] of this.#lensMutations) {
					const { mutation } = entry;
					if (mutation.state === 'failed' || (mutation.state === 'settled' && !this.#awaitsLens(entry))) {
						this.#lensMutations.delete(id);
					}
				}
				this.lensRevision++;
				this.kernel.enqueueListeners(this.#lensListeners);
			}
		}
	}

	async #syncPermits(
		cache: NonNullable<ConnectOptions['cache']>,
		match: (subId: string, owner: ClientWindow) => boolean,
		mode?: true | Map<ClientWindow, string | undefined>
	): Promise<Map<ClientWindow, string | undefined>> {
		const byKey = new Map<string, CachePermit>();
		const matched = new Map<ClientWindow, string | undefined>();
		for (const [subId, owner] of this.#windows) {
			const { cacheKey: key, scopeKey, permit: current } = owner.cache;
			if (
				!key ||
				!scopeKey ||
				!current ||
				owner.disposed ||
				owner.status() === 'revoked' ||
				(mode instanceof Map ? !mode.has(owner) : !match(subId, owner))
			) {
				continue;
			}
			let permit = byKey.get(key);
			if (!permit) {
				permit = (
					await cache.readForOpen!(key, {
						contractVersion: this.#version,
						principalKey: this.#principal,
						scopeKey
					})
				).permit;
				byKey.set(key, permit);
			}
			if (owner.disposed || owner.status() === 'revoked') {
				continue;
			}
			if (mode) {
				if (
					owner.cache.permit &&
					owner.cache.permit.scopeToken === (mode === true ? permit.scopeToken : mode.get(owner))
				) {
					owner.cache.permit = permit;
				}
			} else if (current.scopeToken === permit.scopeToken) {
				matched.set(owner, permit.scopeToken);
			}
		}
		return matched;
	}

	#refreshPeerEpochPermits(scopeKey: string, retiredEpoch: string): void {
		const cache = this.#options.cache;
		if (!cache?.readForOpen) {
			return;
		}
		const match = (subId: string, owner: ClientWindow) =>
			owner.cache.scopeKey === scopeKey &&
			owner.status() === 'live' &&
			owner.cache.hydratedSavedAt === undefined &&
			this.kernel.replica.windowsBySubId.get(subId)?.epoch !== retiredEpoch;
		for (const [subId, owner] of this.#windows) {
			if (owner.cache.cacheKey && owner.cache.permit && !owner.disposed && match(subId, owner)) {
				this.#waitEvictBarrier(scopeKey, () =>
					this.#cacheWork.exclusive(() => this.#syncPermits(cache, match, true).then(() => {}))
				).catch((cause) => this.report(cause));
				return;
			}
		}
	}

	#evictCache(command: EvictCommand): void {
		const cache = this.#options.cache;
		if (!cache) {
			return;
		}
		const { scopeKey, retiredEpoch } = command;
		this.#cacheSaves?.prepareEviction(scopeKey, command.accessGen, retiredEpoch);
		const fence = { ...command, principalKey: this.#principal };
		const notRetired = (subId: string) => this.kernel.replica.windowsBySubId.get(subId)?.epoch !== retiredEpoch;
		const runEvict = () =>
			this.#cacheWork.exclusive(async () => {
				try {
					const willClearAll = retiredEpoch === undefined ? !cache.revokeScope : !cache.fenceScope;
					const before =
						willClearAll && cache.readForOpen
							? await this.#syncPermits(
									cache,
									(subId, owner) =>
										owner.cache.scopeKey !== scopeKey ||
										(retiredEpoch !== undefined && notRetired(subId))
								)
							: undefined;
					if (willClearAll) {
						await cache.clearAll();
						this.#cacheSaves?.clearAllPersisted();
					} else if (retiredEpoch === undefined) {
						await cache.revokeScope!(fence);
					} else {
						await cache.fenceScope!(fence);
					}
					if (retiredEpoch === undefined) {
						this.#evictionFailed.delete(scopeKey);
					}
					if (cache.readForOpen) {
						if (before?.size) {
							await this.#syncPermits(cache, () => true, before);
						} else if (!willClearAll && retiredEpoch !== undefined) {
							await this.#syncPermits(
								cache,
								(subId, owner) => owner.cache.scopeKey === scopeKey && notRetired(subId),
								true
							);
						}
					}
				} catch (cause) {
					this.#evictionFailed.add(scopeKey);
					this.report(cause);
				}
			});
		const work = this.#locks
			? this.#locks.request(`sync-resource:evict:${scopeKey}`, {}, async () => {
					this.#localEvicting.add(scopeKey);
					try {
						await runEvict();
					} finally {
						this.#localEvicting.delete(scopeKey);
					}
				})
			: runEvict();
		resetMessageFlush();
		this.#leader?.publishCacheEvict(scopeKey, retiredEpoch);
		work.catch((cause) => this.report(cause));
	}

	async openWindow(owner: ClientWindow, spec: OpenWindowSpec, events: boolean): Promise<WindowState | undefined> {
		const scopeKey = spec.scopeKey ?? StableJson.makeScopeKey(spec.feedName, spec.params);
		const queryKey = queryKeyFor(spec.query, spec.limit, spec.after);
		owner.cache.scopeKey = scopeKey;
		let record: CachedWindowRecord | undefined;
		const cache = this.#options.cache;
		if (!events && cache) {
			const key = cacheKeyFor(this.#principal, scopeKey, queryKey);
			owner.cache.cacheKey = key;
			this.#cacheSaves?.beginOpen(key, scopeKey);
			try {
				const opened = await this.#readFencedOpen(
					owner,
					key,
					this.#cacheExpected(scopeKey, spec.feedName, queryKey),
					() => this.#lifecycle === 'disposed' || owner.disposed,
					true
				);
				if (opened) {
					record = opened.record;
					owner.cache.permit = opened.permit;
				}
			} catch (cause) {
				this.report(cause);
			}
		}
		if (this.#lifecycle === 'disposed' || owner.disposed) {
			if (owner.cache.cacheKey) {
				this.#cacheSaves?.untrackKey(owner.cache.cacheKey);
			}
			return undefined;
		}
		const state = this.kernel.openWindow({ ...spec, scopeKey, queryKey });
		this.#opening.delete(owner);
		this.#windows.set(state.subId, owner);
		const candidate = this.#canHydrate(owner, record) ? record : undefined;
		const hydrated =
			candidate && owner.cache.cacheKey && this.#cacheSaves?.finishOpen(owner.cache.cacheKey, candidate)
				? candidate
				: undefined;
		if (hydrated) {
			this.#observeClock(hydrated.savedAt);
		}
		this.kernel.transaction(() => {
			if (hydrated) {
				owner.cache.hydratedSavedAt = hydrated.savedAt ?? 0;
				owner.cache.freshness = owner.cache.hydratedSavedAt;
				this.kernel.hydrateFromCache(state.subId, hydrated);
			}
			owner.install(state);
			if (this.#lifecycle !== 'disposed' && !owner.disposed) {
				this.kernel.registerWindow(state.subId);
				this.drain();
			}
		});
		return state;
	}

	trackOpening(owner: ClientWindow): void {
		if (this.#lifecycle === 'disposed') {
			owner.dispose();
			return;
		}
		this.#opening.add(owner);
		owner.onDispose(() => {
			this.#opening.delete(owner);
		});
	}

	closeWindow(owner: ClientWindow, state: WindowState): void {
		if (owner.cache.cacheKey) {
			this.#cacheSaves?.captureKey(owner.cache.cacheKey, state.subId);
			this.#cacheSaves?.untrackKey(owner.cache.cacheKey);
		}
		this.#windows.delete(state.subId);
		this.#tx(() => this.kernel.closeWindow(state.subId));
	}

	async read(state: WindowState, params: JsonValue, attempt: WindowReadAttempt, signal: AbortSignal): Promise<void> {
		const { subId, query, limit, feedName } = state;
		const { gen, extend } = attempt;
		if (signal.aborted) {
			throw syncError('Cancelled', 'Snapshot cancelled.');
		}
		const requestSeq = this.#tickClock();
		const request: SnapshotReqFrame & { readonly clientNamespace: string } = {
			t: 'req',
			op: extend ? 'extend' : 'snapshot',
			reqId: this.kernel.nextRequestId(),
			feed: feedName,
			params,
			query,
			limit,
			after: extend ? state.next : state.after,
			subId,
			clientNamespace: this.#namespace,
			gen,
			cutGrant: !extend || undefined
		};
		let response: ResFrame;
		let validated = false;
		try {
			const relay = this.#relayRequest(request, signal);
			if (relay) {
				// PERF: Relayed WS snapshots already passed decodeServerFrame on the wire.
				validated = true;
				response = await relay;
			} else {
				const snapshot = snapshotMethod(this.#transport);
				validated = validatedSnapshots.has(snapshot);
				response = await (validated ? snapshot(request, signal) : this.#transport.snapshot(request, signal));
			}
		} catch (cause) {
			throw signal.aborted ? syncError('Cancelled', 'Snapshot cancelled.') : normalizeSyncError(cause);
		}
		// EDGE_CASE: Re-read attempt fields after await because concurrent refresh/repair can adopt this in-flight attempt in place.
		const { repairGen } = attempt;
		if (signal.aborted || state.gen !== gen || state.repairGen !== repairGen) {
			throw syncError('Cancelled', 'Snapshot cancelled.');
		}
		const okFrame = successful(response);
		const page = parseSnapshot(okFrame, validated);
		if (attempt.expectedEpoch !== undefined && page.epoch !== attempt.expectedEpoch) {
			throw syncError('Cancelled', 'Initial snapshot belongs to a different epoch.');
		}
		const saveSource: SaveSource = attempt.extend || attempt.explicit ? 'refresh' : 'open';
		const applied = this.kernel.transaction(() => {
			const ok = extend
				? this.kernel.applyExtend(subId, gen, page)
				: this.kernel.applySnapshot(
						subId,
						gen,
						page,
						repairGen,
						okFrame.cutOffered === true,
						attempt.fromRepair,
						okFrame.cutGrant
					);
			if (ok) {
				const freshness = okFrame.snapshotSeq ?? requestSeq;
				this.#observeClock(freshness);
				const owner = this.#windows.get(subId);
				if (owner) {
					owner.cache.freshness = freshness;
				}
				if (this.role() === 'leader') {
					this.#leader?.broadcastClock();
				}
			}
			this.drain({ subId, source: saveSource });
			return ok;
		});
		if (!applied) {
			throw syncError('Conflict', 'Snapshot no longer matches the open window.');
		}
	}

	scope<Params>(feed: AnyFeed, params: Params): ScopeSource {
		let scope: Awaitable<RuntimeScope> | undefined;
		return () => {
			if (!scope) {
				const encoded = this.codec(feed.params).encode(params);
				const bound = (value: JsonValue) => ({
					wire: wireValue(value),
					key: StableJson.makeScopeKey(feed.name, value)
				});
				scope = encoded instanceof Promise ? encoded.then(bound) : bound(encoded);
			}
			return scope;
		};
	}

	config<Query>(feed: AnyFeed, query: Query): ReplicaFeedConfig | undefined {
		if (feed._kind !== 'collection') {
			return undefined;
		}
		// SAFETY: Rows are decoded with feed.item, and the type-erased callbacks below take that decoded value.
		const decode = (row: JsonValue) => syncValue(this.codec(feed.item).decode(row)) as never;
		let sort = this.#sorts.get(feed.name);
		if (feed.sort && !sort) {
			const feedSort = feed.sort;
			sort = (row) => feedSort(decode(row));
			this.#sorts.set(feed.name, sort);
		}
		return {
			sort,
			// SAFETY: query is this feed's query; its static type is erased here.
			match: feed.match && ((_query, row) => feed.match!(query as never, decode(row)))
		};
	}

	async act<Params, Input>(
		feed: AnyCollectionContract | Extract<AnyFeed, { _kind: 'value' }>,
		action: RuntimeAction,
		name: string,
		scope: ScopeSource,
		params: Params,
		input: Input
	): Promise<unknown> {
		const bound = scope();
		const encoded = this.codec(action.input).encode(input);
		const [binding, wire] =
			bound instanceof Promise || encoded instanceof Promise
				? await Promise.all([bound, encoded])
				: [bound, encoded];
		if (this.#lifecycle === 'disposed') {
			throw syncError('Cancelled', 'Sync client disposed.');
		}
		const mutationId = crypto.randomUUID();
		const receipt = deferred<ResFrame>();
		const codec = this.codec(feed.item);
		const decode = (row: JsonValue | undefined) => (row === undefined ? undefined : syncValue(codec.decode(row)));
		this.#actions.set(mutationId, receipt);
		try {
			const missing = new Map<string, JsonObject>();
			const tracksLens = this.#lensPickSources.has(feed.name);
			this.kernel.transaction(() => {
				const mutation = this.kernel.enqueueMutation({
					feedName: feed.name,
					scopeKey: binding.key,
					actionName: name,
					params: binding.wire,
					input: wireValue(wire),
					mutationId,
					clientNamespace: this.#namespace,
					retry: action.retry,
					isValue: feed._kind === 'value',
					createdAt: Date.now(),
					// SAFETY: input is this action's input; its static type is erased here.
					conflictKeys: action.keys?.(params, input as never),
					// SAFETY: The row is decoded with feed.item, which is what feed.key takes.
					keyFn: feed._kind === 'collection' ? (row) => feed.key(decode(row) as never) : undefined,
					applyFn:
						action.apply &&
						((tx, _input, ctx) => {
							missing.clear();
							const get = (id: string) => decode(tx.get(id));
							const put = <Item>(value: Item) => tx.put(wireValue(syncValue(codec.encode(value))));
							const patch = (id: string, fields: Partial<unknown>) => {
								const before = tx.get(id);
								const row = decode(before);
								if (before === undefined && tracksLens && isJsonObject(fields)) {
									missing.set(id, { ...missing.get(id), ...fields });
								} else if (isJsonObject(before) && row instanceof Object) {
									const patched = Object.assign(
										// SAFETY: Object.create returns any; this only types the copy's target, and feed.item's codec encodes the result.
										Object.create(Object.getPrototypeOf(row)) as Record<string, JsonValue>,
										row,
										fields
									);
									// SAFETY: patched is the decoded row plus the patch fields, which feed.key takes.
									if (feed._kind === 'collection' && feed.key(patched as never) !== id) {
										throw syncError('Validation', 'Optimistic patch cannot change a row key.');
									}
									const after = wireValue(syncValue(codec.encode(patched)));
									if (
										!isJsonObject(after) ||
										Object.keys(before).some((key) => !Object.hasOwn(after, key))
									) {
										throw syncError(
											'Validation',
											'Optimistic patch must encode to an object without removing fields.'
										);
									}
									const diff: Record<string, JsonValue> = {};
									let changed = false;
									for (const key in after) {
										if (
											Object.hasOwn(after, key) &&
											(!Object.hasOwn(before, key) || !sameJsonValue(before[key]!, after[key]!))
										) {
											StableJson.setJsonProp(diff, key, after[key]!);
											changed = true;
										}
									}
									if (changed) {
										tx.patch(id, diff);
									}
								}
							};
							action.apply!(
								feed._kind === 'value'
									? {
											get: () => get(VALUE_KEY),
											put,
											patch: (fields: Partial<unknown>) => patch(VALUE_KEY, fields)
										}
									: { get, put, patch, remove: (id) => tx.remove(id) },
								// SAFETY: input is this action's input; its static type is erased here.
								input as never,
								ctx
							);
						})
				});
				if (tracksLens) {
					this.#lensMutations.set(mutationId, { mutation, missing, coveredLenses: new Set() });
				}
				this.drain();
			});
			const result = await receipt.promise;
			if (!result.ok) {
				if (action.error && result.actionError !== undefined) {
					const error = await this.codec(action.error).decode(result.actionError);
					throw this.#mode === 'effect' ? new DecodedActionError(error) : error;
				}
				throw fromWireError(result.error);
			}
			if (!action.outcome) {
				return action.output && (await this.codec(action.output).decode(result.data));
			}
			if (!isJsonObject(result.data) || !isString(result.data.jobId) || result.data.output === undefined) {
				throw syncError('Protocol', 'Invalid durable action receipt.');
			}
			const { jobId, output } = result.data;
			const decoded = action.output && (await this.codec(action.output).decode(output));
			const schema = action.outcome;
			this.#ensureJobEvents();
			if (this.#mode === 'effect') {
				return { output: decoded, jobId };
			}
			const outcome = this.job(feed.name, name, schema, scope, jobId);
			outcome.catch(() => {});
			return { output: decoded, jobId, outcome };
		} finally {
			this.#actions.delete(mutationId);
		}
	}

	#awaitsLens(entry: LensMutation): boolean {
		for (const window of this.#windows.values()) {
			if (window.awaitsLens(entry)) {
				return true;
			}
		}
		return false;
	}

	readonly actorOn = (
		listener: (payload: JsonValue, event: EventFrame) => void,
		options?: EventOptions
	): EventsHandle => this.events({ feedName: ACTOR_FEED_NAME, params: null, tabs: options?.tabs }, listener);

	events(spec: Awaitable<OpenWindowSpec>, listener: (payload: JsonValue, event: EventFrame) => void): ClientWindow {
		const window = new ClientWindow(this, spec, true);
		window.subscribe((state) => this.kernel.subscribeEvents(state.subId, listener));
		return window;
	}

	async job<Schema extends object>(
		feed: string,
		action: string,
		schema: Schema,
		scope: ScopeSource,
		jobId: string,
		signal?: AbortSignal
	): Promise<unknown> {
		const lifetime = this.#readLifetime.signal;
		const active = signal ? AbortSignal.any([lifetime, signal]) : lifetime;
		const { wire: params } = await scope();
		if (active.aborted) {
			throw syncError('Cancelled', 'Job wait cancelled.');
		}
		const key = stableJson([feed, action, params, jobId]);
		let task = this.#jobs.get(key);
		if (!task || task.controller.signal.aborted) {
			const next = new Task((pollSignal) =>
				this.#pollJob(feed, action, schema, params, jobId, pollSignal).finally(() => {
					if (this.#jobs.get(key) === next) {
						this.#jobs.delete(key);
					}
				})
			);
			this.#jobs.set(key, next);
			task = next;
		}
		return task.join(active);
	}

	#ensureJobEvents(): void {
		if (!this.#actorStarted) {
			this.#actorStarted = true;
			this.actorOn(
				(payload) => {
					if (isJsonObject(payload) && isString(payload.jobId)) {
						for (const listener of this.#actorListeners.get(payload.jobId) ?? []) {
							listener();
						}
					}
				},
				{ tabs: 'all' }
			);
		}
	}

	async #pollJob<Schema extends object>(
		feed: string,
		action: string,
		schema: Schema,
		params: JsonValue,
		jobId: string,
		signal: AbortSignal
	): Promise<unknown> {
		this.#ensureJobEvents();
		for (;;) {
			if (signal.aborted) {
				throw syncError('Cancelled', 'Sync client disposed.');
			}
			let frame: ResFrame | undefined;
			try {
				frame = await this.#request(
					{ t: 'req', op: 'jobStatus', reqId: this.kernel.nextRequestId(), feed, action, params, jobId },
					signal
				);
			} catch (cause) {
				if (!normalizeSyncError(cause).retryable) {
					throw cause;
				}
			}
			if (frame) {
				const { data } = successful(frame);
				const job = isJsonObject(data) ? data : undefined;
				if (job?.status === 'done' && job.outcome !== undefined) {
					return this.codec(schema).decode(job.outcome);
				}
				if (job?.status === 'failed' && isSyncWireError(job.error)) {
					throw fromWireError(job.error);
				}
				if (job?.status !== 'pending') {
					throw syncError('Protocol', 'Invalid durable job status.');
				}
			}
			await new Promise<void>((resolve) => {
				const listeners = setFor(this.#actorListeners, jobId);
				const wake = () => {
					clearTimeout(timer);
					signal.removeEventListener('abort', wake);
					this.#readyListeners.delete(wake);
					listeners.delete(wake);
					if (!listeners.size) {
						this.#actorListeners.delete(jobId);
					}
					resolve();
				};
				const timer = setTimeout(wake, this.#options.jobPollIntervalMs ?? 1000);
				listeners.add(wake);
				this.#readyListeners.add(wake);
				signal.addEventListener('abort', wake, { once: true });
				if (signal.aborted) {
					wake();
				}
			});
		}
	}
}

interface WindowReadAttempt {
	readonly gen: number;
	repairGen: number;
	readonly extend: boolean;
	explicit: boolean;
	fromRepair: boolean;
	expectedEpoch?: string;
}

interface WindowRead {
	readonly task: Task<void>;
	readonly attempt: WindowReadAttempt;
}

class ClientWindow implements EventsHandle {
	readonly #ready: Promise<WindowState | undefined>;
	readonly #subscriptions = new Set<{
		readonly bind: (state: WindowState) => () => void;
		readonly initial?: Listener;
		readonly visibility?: Listener;
		remove?: () => void;
	}>();
	readonly #client: Client;
	readonly #viewListeners = new Set<Listener>();
	readonly #cleanup = new Set<Listener>();
	readonly #lens?: AnyLensContract;
	#lensScopeIds?: readonly string[];
	#lensScopeAt?: number;
	#lensSourceScopes?: Map<string, Set<string>>;
	#state?: WindowState;
	#openError?: SyncError;
	#params: JsonValue = null;
	#pending?: WindowRead;
	#repairTimer?: ReturnType<typeof setTimeout>;
	#repairDelay = 250;
	#disposed = false;
	#permitHold?: Deferred<void>;
	readonly cache: WindowCacheState = { observedSavedAt: 0, evictionGen: 0 };

	constructor(client: Client, spec: Awaitable<OpenWindowSpec>, events = false, lens?: AnyLensContract) {
		this.#client = client;
		this.#lens = lens;
		this.#ready = Promise.resolve(spec)
			.then((resolved) => {
				this.#params = resolved.params;
				return client.openWindow(this, resolved, events);
			})
			.catch((cause) => {
				const error = normalizeSyncError(cause);
				client.report(error);
				if (!this.#disposed && error._tag !== 'Cancelled') {
					this.#openError = error;
					this.#client.kernel.enqueueListeners(this.#viewListeners);
				}
				throw error;
			});
		this.#ready.catch(() => {});
		client.trackOpening(this);
	}

	get disposed(): boolean {
		return this.#disposed;
	}

	holdPermit(): () => void {
		this.#permitHold?.resolve();
		const next = deferred<void>();
		this.#permitHold = next;
		return () => {
			if (this.#permitHold === next) {
				this.#permitHold = undefined;
			}
			next.resolve();
		};
	}

	#clearPermitHold(): void {
		this.#permitHold?.resolve();
		this.#permitHold = undefined;
	}

	#notifyWindowListeners(kind?: 'initial' | 'visibility'): void {
		const notify: Listener[] = [];
		if (kind !== undefined) {
			for (const sub of this.#subscriptions) {
				const listener = sub[kind];
				if (listener) {
					notify.push(listener);
				}
			}
		}
		for (const listener of this.#viewListeners) {
			notify.push(listener);
		}
		this.#client.kernel.enqueueListeners(notify);
	}

	install(state: WindowState): void {
		this.#state = state;
		let visible = this.#hasData();
		this.onDispose(
			this.#client.kernel.subscribeWindowIds(state.subId, () => {
				if (state.status === 'revoked') {
					this.#pending?.task.controller.abort();
					clearTimeout(this.#repairTimer);
					this.#clearPermitHold();
				}
				const next = this.#hasData();
				const visibilityChanged = next !== visible;
				visible = next;
				this.#notifyWindowListeners(visibilityChanged ? 'visibility' : undefined);
			})
		);
		for (const sub of this.#subscriptions) {
			sub.remove = sub.bind(state);
		}
		this.#notifyWindowListeners('initial');
	}

	subscribe(bind: (state: WindowState) => () => void, initial?: Listener, visibility?: Listener): () => void {
		if (this.#disposed) {
			return () => {};
		}
		const sub = { bind, initial, visibility, remove: this.#state && bind(this.#state) };
		this.#subscriptions.add(sub);
		return () => {
			sub.remove?.();
			this.#subscriptions.delete(sub);
		};
	}

	onDispose(cleanup: Listener): void {
		this.#cleanup.add(cleanup);
	}

	readonly dispose = () => {
		if (this.#disposed) {
			return;
		}
		this.#disposed = true;
		this.#clearPermitHold();
		this.#lensScopeIds = undefined;
		this.#lensSourceScopes = undefined;
		this.#notifyWindowListeners('visibility');
		for (const cleanup of this.#cleanup) {
			cleanup();
		}
		this.#cleanup.clear();
		clearTimeout(this.#repairTimer);
		this.#pending?.task.controller.abort();
		for (const sub of this.#subscriptions) {
			sub.remove?.();
		}
		this.#subscriptions.clear();
		this.#viewListeners.clear();
		if (this.#state) {
			this.#client.closeWindow(this, this.#state);
		}
		this.#state = undefined;
	};

	readonly [Symbol.dispose] = this.dispose;
	get #view() {
		return !this.#disposed && this.#state ? this.#client.kernel.windowView(this.#state.subId) : undefined;
	}

	readonly status = (): WindowStatus =>
		this.#disposed || this.#openError ? 'idle' : (this.#view?.status ?? 'loading');
	readonly dataState = (): WindowDataState => this.#view?.dataState ?? 'none';
	readonly error = (): SyncError | undefined => (this.#disposed ? undefined : (this.#view?.error ?? this.#openError));
	readonly hasMore = () => this.#view?.hasMore ?? false;
	readonly ids = () => this.#view?.ids ?? [];
	readonly extend: ReadEffect = (signal) => this.#read(true, signal);
	readonly refresh: ReadEffect = (signal) => this.#read(false, signal);

	#hasData(): boolean {
		return !this.#disposed && this.#state !== undefined && this.#state.dataState !== 'none';
	}

	readonly subscribeIds: Subscribe = (listener) => {
		if (this.#disposed) {
			return () => {};
		}
		this.#viewListeners.add(listener);
		return () => this.#viewListeners.delete(listener);
	};

	readonly subscribeRow = (id: string, listener: Listener) =>
		this.subscribe(
			(state) => this.#client.kernel.subscribeRow(state.scopeKey, id, listener),
			() => {
				if (this.row(id) !== undefined) {
					listener();
				}
			},
			listener
		);

	readonly subscribeAttached = (kind: string, id: string, listener: Listener) =>
		this.subscribe(
			(state) => this.#client.kernel.subscribeAttached(state.scopeKey, kind, id, listener),
			() => {
				if (this.attached(kind, id) !== undefined) {
					listener();
				}
			},
			listener
		);

	#currentLensSourceScopes(
		state: WindowState,
		lens: AnyLensContract,
		replica: ScopeReplica
	): Map<string, Set<string>> {
		if (this.#lensSourceScopes && this.#lensScopeIds === state.ids && this.#lensScopeAt === replica.at) {
			return this.#lensSourceScopes;
		}
		const scopes = new Map<string, Set<string>>();
		for (const id of state.ids) {
			const sourceScope = authoritativeRow(replica, id)?.sourceScope;
			if (!sourceScope) {
				continue;
			}
			const sep = sourceScope.indexOf('\0');
			if (sep < 0) {
				continue;
			}
			const sourceKey = lensSourceKey(lens, id, sourceScope);
			if (sourceKey === undefined) {
				continue;
			}
			setFor(scopes, sourceScope.slice(sep + 1)).add(sourceKey);
		}
		this.#lensScopeIds = state.ids;
		this.#lensScopeAt = replica.at;
		this.#lensSourceScopes = scopes;
		return scopes;
	}

	awaitsLens(entry: LensMutation): boolean {
		const lens = this.#lens;
		const state = this.#state;
		if (
			!lens?.pick ||
			!state ||
			!this.#hasData() ||
			state.status === 'revoked' ||
			lens.from.name !== entry.mutation.feedName
		) {
			return false;
		}
		const replica = this.#client.kernel.replica.replicas.get(state.scopeKey);
		if (!replica || !state.ids.length || coversLensMutation(state, entry, replica)) {
			return false;
		}
		const keys = this.#currentLensSourceScopes(state, lens, replica).get(entry.mutation.scopeKey);
		if (!keys) {
			return false;
		}
		for (const key of entry.mutation.writtenKeys) {
			if (keys.has(key)) {
				return true;
			}
		}
		for (const key of entry.missing.keys()) {
			if (keys.has(key)) {
				return true;
			}
		}
		return false;
	}

	revision(id: string): number {
		const state = this.#state;
		return state && this.#hasData()
			? (this.#client.kernel.replica.replicas.get(state.scopeKey)?.rowRevisions.get(id) ?? 0)
			: 0;
	}

	row(id: string): JsonValue | undefined {
		const state = this.#state;
		if (!state || !this.#hasData()) {
			return undefined;
		}
		const replica = this.#client.kernel.replica;
		const row = replica.readRow(state.scopeKey, id);
		const lens = this.#lens;
		if (!lens?.pick) {
			return row;
		}
		const scope = replica.replicas.get(state.scopeKey);
		const record = scope && authoritativeRow(scope, id);
		const source = record?.sourceScope;
		if (!source) {
			return row;
		}
		const key = lensSourceKey(lens, id, source);
		return key === undefined ? row : this.#client.projectLens(lens, source, key, row, state, scope);
	}

	attached(kind: string, id: string): JsonValue | undefined {
		const state = this.#state;
		return state && this.#hasData()
			? this.#client.kernel.replica.readAttached(state.scopeKey, kind, id)
			: undefined;
	}

	meta(): JsonValue | undefined {
		return this.#view?.meta;
	}

	repair(command: RepairCommand): void {
		const { gen, repairGen } = command;
		const state = this.#state;
		const active = () =>
			!this.#disposed && state?.gen === gen && state.repairGen === repairGen && state.status === 'repairing';
		if (!state || !active()) {
			return;
		}
		clearTimeout(this.#repairTimer);
		this.#readWindow(state, false, undefined, command)
			.then(() => {
				this.#repairDelay = 250;
			})
			.catch((cause) => {
				if (active()) {
					this.#client.report(cause);
					clearTimeout(this.#repairTimer);
					this.#repairTimer = setTimeout(
						() => this.repair({ ...command, adoptRepairGen: undefined }),
						this.#repairDelay
					);
					this.#repairDelay = Math.min(10000, this.#repairDelay * 2);
				}
			});
	}

	async #read(extend: boolean, signal?: AbortSignal): Promise<void> {
		const state = await this.#ready;
		while (this.#permitHold && !this.#disposed && !signal?.aborted) {
			await (signal
				? waitForResult(this.#permitHold.promise, signal, 'Window read cancelled.')
				: this.#permitHold.promise);
		}
		if (!state || this.#disposed || signal?.aborted || this.#client.kernel.isHeld(state.subId)) {
			throw syncError('Cancelled', 'Window read cancelled.');
		}
		if (state.status === 'revoked') {
			throw state.error ?? syncError('Revoked', 'Window access revoked.');
		}
		if (extend && state.status === 'repairing' && this.hasMore()) {
			await this.#readWindow(state, false, signal);
			return this.#read(true, signal);
		}
		if (!extend || this.hasMore()) {
			await this.#readWindow(state, extend, signal);
		}
	}

	#readWindow(state: WindowState, extend: boolean, signal?: AbortSignal, repair?: RepairCommand): Promise<void> {
		const pending = this.#pending;
		const { gen, repairGen } = state;
		if (pending && !pending.task.controller.signal.aborted && (extend || !pending.attempt.extend)) {
			const attempt = pending.attempt;
			if (attempt.gen === gen) {
				if (!repair) {
					attempt.explicit = true;
				} else if (repair.adoptRepairGen === attempt.repairGen) {
					attempt.repairGen = repairGen;
					attempt.expectedEpoch = repair.expectedEpoch;
					attempt.fromRepair = true;
				}
				if (attempt.repairGen === repairGen) {
					return pending.task.join(signal);
				}
			}
		}
		pending?.task.controller.abort();
		const attempt: WindowReadAttempt = {
			gen,
			repairGen,
			extend,
			explicit: repair === undefined,
			fromRepair: repair !== undefined
		};
		const task: Task<void> = new Task(async (active) => {
			await Promise.resolve();
			try {
				await this.#client.read(state, this.#params, attempt, active);
			} catch (cause) {
				const error = normalizeSyncError(cause);
				if (
					!active.aborted &&
					state.gen === gen &&
					state.repairGen === attempt.repairGen &&
					error._tag !== 'Cancelled'
				) {
					this.#client.kernel.setWindowError(state, error);
				}
				throw error;
			} finally {
				if (this.#pending?.task === task) {
					this.#pending = undefined;
				}
			}
		});
		this.#pending = { task, attempt };
		return task.join(signal);
	}
}

function reader<Schema extends object>(
	client: Client,
	schema: Schema | undefined,
	read: () => JsonValue | undefined,
	subscribe: Subscribe,
	revision?: () => number,
	secondaryRevision?: () => number,
	equal = Object.is
) {
	const listeners = new Set<Listener>();
	let previous: JsonValue | undefined;
	let decoded: unknown;
	let unsubscribe: (() => void) | undefined;
	let lastRevision: number | undefined;
	let lastSecondary: number | undefined;
	const get = (prefetched?: JsonValue) => {
		const currentRevision = revision?.();
		const currentSecondary = secondaryRevision?.();
		if (
			prefetched === undefined &&
			currentRevision !== undefined &&
			currentRevision === lastRevision &&
			currentSecondary === lastSecondary
		) {
			return decoded;
		}
		lastRevision = currentRevision;
		lastSecondary = currentSecondary;
		const next = prefetched !== undefined ? prefetched : read();
		if (!equal(next, previous)) {
			previous = next;
			if (next === undefined || schema === undefined) {
				decoded = next;
			} else {
				try {
					const value = client.codec(schema).decode(next);
					if (value instanceof Promise) {
						decoded = undefined;
						value
							.then((result) => {
								if (previous === next) {
									decoded = result;
									client.kernel.enqueueListeners(listeners);
								}
							})
							.catch((cause) => client.report(cause));
					} else {
						decoded = value;
					}
				} catch (cause) {
					decoded = undefined;
					client.report(cause);
				}
			}
		}
		return decoded;
	};
	return {
		get,
		get observed() {
			return listeners.size > 0;
		},
		subscribe(listener: Listener, changedOnly = false) {
			listeners.add(listener);
			unsubscribe ??= subscribe(() => {
				const before = decoded;
				if (!Object.is(before, get()) || !changedOnly) {
					client.kernel.enqueueListeners(listeners);
				}
			});
			return () => {
				listeners.delete(listener);
				if (!listeners.size) {
					unsubscribe?.();
					unsubscribe = undefined;
				}
			};
		}
	};
}

function windowHandle(
	client: Client,
	window: ClientWindow,
	feed: AnyCollectionContract | Extract<AnyFeed, { _kind: 'lens' }>
) {
	const rowReaders = new Map<string, ReturnType<typeof reader>>();
	const attachedReaders =
		feed._kind === 'lens' ? undefined : new Map<string, Map<string, ReturnType<typeof reader>>>();
	const pickLens = feed._kind === 'lens' && feed.pick ? feed : undefined;
	const rowReader = (id: string) => {
		let entry = rowReaders.get(id);
		if (!entry) {
			entry = reader(
				client,
				feed.item,
				() => window.row(id),
				(listener) => {
					const stopRow = window.subscribeRow(id, listener);
					const stopLens = pickLens && window.subscribe(() => client.subscribeLens(listener));
					return () => {
						stopRow();
						stopLens?.();
					};
				},
				() => window.revision(id),
				pickLens ? () => client.lensRevision : undefined,
				pickLens ? sameJsonValue : undefined
			);
			rowReaders.set(id, entry);
		}
		return entry;
	};
	const pruneUnobserved = (map: Map<string, ReturnType<typeof reader>>) => {
		for (const [id, entry] of map) {
			if (!entry.observed && entry.get() === undefined) {
				map.delete(id);
			}
		}
	};
	const stopPrune = window.subscribeIds(() => {
		pruneUnobserved(rowReaders);
		if (attachedReaders) {
			for (const [kind, byId] of attachedReaders) {
				pruneUnobserved(byId);
				if (!byId.size) {
					attachedReaders.delete(kind);
				}
			}
		}
	});
	window.onDispose(() => {
		stopPrune();
		rowReaders.clear();
		attachedReaders?.clear();
	});
	const subscribeEntry = (entry: ReturnType<typeof reader>, listener: Listener, onEmpty: () => void) => {
		const stop = entry.subscribe(listener, true);
		return () => {
			stop();
			if (!entry.observed) {
				onEmpty();
			}
		};
	};
	const base = {
		...client.bindHandle(window.dispose),
		ids: window.ids,
		row: (id: string) => {
			const existing = rowReaders.get(id);
			if (existing) {
				const value = existing.get();
				if (value === undefined && !existing.observed && !window.revision(id)) {
					rowReaders.delete(id);
				}
				return value;
			}
			const raw = window.row(id);
			return raw === undefined ? undefined : rowReader(id).get(raw);
		},
		status: window.status,
		dataState: window.dataState,
		error: window.error,
		hasMore: window.hasMore,
		extend: window.extend,
		refresh: window.refresh,
		subscribeIds: window.subscribeIds,
		subscribeRow: (id: string, listener: Listener) =>
			subscribeEntry(rowReader(id), listener, () => rowReaders.delete(id))
	};
	if (feed._kind === 'lens') {
		return base;
	}
	const meta = reader(client, feed.meta, () => window.meta(), window.subscribeIds);
	const attachedMap = attachedReaders!;
	const pruneAttached = (kind: string, byId: Map<string, ReturnType<typeof reader>> | undefined, id: string) => {
		if (byId?.delete(id) && !byId.size) {
			attachedMap.delete(kind);
		}
	};
	const attachedReader = (kind: string, id: string) => {
		let byId = attachedMap.get(kind);
		if (!byId) {
			byId = new Map();
			attachedMap.set(kind, byId);
		}
		let entry = byId.get(id);
		if (!entry) {
			entry = reader(
				client,
				feed.attached && Object.hasOwn(feed.attached, kind) ? feed.attached[kind]!.item : undefined,
				() => window.attached(kind, id),
				(listener) => window.subscribeAttached(kind, id, listener)
			);
			byId.set(id, entry);
		}
		return entry;
	};
	return {
		...base,
		meta: () => meta.get(),
		attached: (kind: string, id: string) => {
			const byId = attachedMap.get(kind);
			const existing = byId?.get(id);
			if (existing) {
				const value = existing.get();
				if (value === undefined && !existing.observed && window.attached(kind, id) === undefined) {
					pruneAttached(kind, byId, id);
				}
				return value;
			}
			const raw = window.attached(kind, id);
			return raw === undefined ? undefined : attachedReader(kind, id).get(raw);
		},
		subscribeAttached: (kind: string, id: string, listener: Listener) =>
			subscribeEntry(attachedReader(kind, id), listener, () => pruneAttached(kind, attachedMap.get(kind), id))
	};
}

function bindFeed<Params>(client: Client, feed: AnyFeed, params: Params) {
	const scope = client.scope(feed, params);
	const spec = async <Query>(
		query?: Query,
		options?: WindowOptions,
		tabs?: EventOptions['tabs']
	): Promise<OpenWindowSpec> => {
		const binding = await scope();
		return {
			feedName: feed.name,
			params: binding.wire,
			scopeKey: binding.key,
			limit: options?.limit,
			after: options?.after,
			query:
				feed._kind === 'collection' && feed.query !== undefined
					? wireValue(await client.codec(feed.query).encode(query))
					: undefined,
			config: client.config(feed, query),
			tabs
		};
	};
	if (feed._kind === 'events') {
		return {
			on(listener: (payload: never, event: EventFrame) => void, options?: EventOptions) {
				const handle = client.events(spec(undefined, undefined, options?.tabs), (payload, event) => {
					const decoded = client.codec(feed.event).decode(payload);
					if (decoded instanceof Promise) {
						decoded
							.then((value) => {
								if (!handle.disposed) {
									// SAFETY: The value is decoded with feed.event, so it is the listener's payload; its static type is erased here.
									listener(value as never, event);
								}
							})
							.catch((cause) => client.report(cause));
					} else {
						// SAFETY: The value is decoded with feed.event, so it is the listener's payload; its static type is erased here.
						listener(decoded as never, event);
					}
				});
				return handle;
			}
		};
	}
	if (feed._kind === 'lens') {
		return {
			window: (options?: WindowOptions) =>
				windowHandle(client, new ClientWindow(client, spec(undefined, options), false, feed), feed)
		};
	}
	const actions: RuntimeActions = Object.create(null);
	const jobs: Record<string, (jobId: string, signal?: AbortSignal) => Promise<unknown>> = Object.create(null);
	for (const [name, erased] of Object.entries(feed.actions)) {
		// SAFETY: Every feed.actions entry is an ActionSpec from the contract's action builder; RuntimeAction is that spec with its types erased.
		const action = erased as RuntimeAction;
		actions[name] = (input) => client.act(feed, action, name, scope, params, input);
		if (action.outcome) {
			const schema = action.outcome;
			jobs[name] = (jobId, signal) => client.job(feed.name, name, schema, scope, jobId, signal);
		}
	}
	const methods = Object.keys(jobs).length ? { act: actions, job: jobs } : { act: actions };
	if (feed._kind === 'value') {
		return {
			...methods,
			open() {
				const window = new ClientWindow(client, spec());
				const value = reader(
					client,
					feed.item,
					() => window.row(VALUE_KEY),
					(listener) => window.subscribeRow(VALUE_KEY, listener)
				);
				return {
					...client.bindHandle(window.dispose),
					value: () => value.get(),
					status: window.status,
					dataState: window.dataState,
					error: window.error,
					refresh: window.refresh,
					subscribe(listener: Listener) {
						const stopValue = value.subscribe(listener);
						const stopView = window.subscribeIds(listener);
						return () => {
							stopValue();
							stopView();
						};
					}
				};
			}
		};
	}
	return {
		...methods,
		window: (...args: [query?: unknown, options?: WindowOptions]) => {
			const query = feed.query === undefined ? undefined : args[0];
			// SAFETY: With no feed query the window takes only options, so args[0] is WindowOptions | undefined.
			const options = feed.query === undefined ? (args[0] as WindowOptions | undefined) : args[1];
			return windowHandle(client, new ClientWindow(client, spec(query, options)), feed);
		}
	};
}

export function connectClient<Feeds extends FeedsMap>(
	contract: Contract<Feeds>,
	options: ConnectOptions,
	mode: ClientMode
): ClientTree<Feeds> & { readonly $client: SyncClientControl } {
	if (Object.hasOwn(contract.feeds, '$client')) {
		throw syncError('Validation', 'The contract key "$client" is reserved.');
	}
	const client = new Client(contract, options, mode);
	const feeds: FeedsMap = contract.feeds;
	const tree: Record<string, (params: never) => ReturnType<typeof bindFeed>> = {};
	for (const [key, feed] of Object.entries(feeds)) {
		tree[key] = <Params>(params: Params) => bindFeed(client, feed, params);
	}
	// SAFETY: tree holds one binding per contract feed, which is the shape ClientTree describes.
	return Object.assign(tree as ClientTree<Feeds>, {
		$client: {
			...disposable(client.dispose),
			role: client.role,
			term: client.term,
			notifyFocus: client.notifyFocus,
			isConnected: client.isConnected,
			abdicate: client.abdicate,
			reconnect: client.reconnect,
			stats: client.stats,
			actorOn: client.actorOn
		}
	});
}
