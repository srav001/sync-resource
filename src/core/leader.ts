import {
	decodeClientFrame,
	decodeServerFrame,
	encodeWireFrame,
	isFiniteNumber,
	isJsonObject,
	isString,
	isSyncWireError,
	parseSubTarget,
	parseWireLine
} from '../shared/index.ts';
import type { ClientWireFrame, JsonValue, Port, SyncWireError } from '../shared/index.ts';

export type LeaderRole = 'standalone' | 'electing' | 'leader' | 'follower';

export interface LockAdapter {
	request(
		name: string,
		options: {
			readonly mode?: 'exclusive' | 'shared';
			readonly steal?: boolean;
			readonly ifAvailable?: boolean;
			readonly signal?: AbortSignal;
		},
		callback: (acquired: boolean) => Promise<void>
	): Promise<void>;
}

export interface LeaderOptions {
	readonly tabId: string;
	readonly channelName: string;
	readonly port: Port;
	readonly locks?: LockAdapter;
	readonly cache?: boolean;
	readonly heartbeatIntervalMs?: number;
	readonly staleLeaderTimeoutMs?: number;
	readonly toastLruSize?: number;
}

type RelayFrame = Extract<ClientWireFrame, { readonly t: 'sub' | 'req' | 'ack' | 'credit' }>;
type Control =
	| { readonly type: 'pong' | 'become_leader' | 'abdicate' | 'close' | 'clock' }
	| { readonly type: 'reset_session'; readonly target: string }
	| { readonly type: 'present'; readonly eventId: string; readonly winner: string }
	| { readonly type: 'focus'; readonly at: number }
	| { readonly type: 'ping'; readonly wantWelcome?: boolean; readonly cache?: boolean }
	| { readonly type: 'cache_owner'; readonly key: string; readonly owner?: string; readonly savedAt?: number }
	| { readonly type: 'cache_saved'; readonly key: string; readonly savedAt: number; readonly snapshot?: boolean }
	| { readonly type: 'cache_evict'; readonly scopeKey: string }
	| {
			readonly type: 'sub_failed';
			readonly target: string;
			readonly subId: string;
			readonly gen: number;
			readonly error: SyncWireError;
	  }
	| { readonly type: RelayFrame['t']; readonly raw: string };

const MAX_EXPIRED_TABS = 256;

export interface ServerLineRoute {
	readonly tabs: readonly string[];
	readonly eventId?: string;
	readonly eventEligibleTabs?: readonly string[];
}

function remember<K, V>(entries: Map<K, V>, capacity: number, key: K, value: V): void {
	if (capacity > 0) {
		entries.delete(key);
		entries.set(key, value);
		if (entries.size > capacity) {
			entries.delete(entries.keys().next().value!);
		}
	}
}

function browserLocks(): LockAdapter | undefined {
	const locks = globalThis.navigator?.locks;
	return (
		locks && {
			request: (name, options, callback) => locks.request(name, options, (lock) => callback(lock !== null))
		}
	);
}

export function broadcastPort(channelName: string): Port {
	const channel = new BroadcastChannel(channelName);
	return {
		send: (message) => channel.postMessage(message),
		onMessage(listener) {
			const receive = (event: MessageEvent<string>) => {
				if (isString(event.data)) {
					listener(event.data);
				}
			};
			channel.addEventListener('message', receive);
			return () => channel.removeEventListener('message', receive);
		},
		dispose: () => channel.close()
	};
}

export class EventPresenter {
	readonly #focus = new Map<string, number>();
	readonly #seen = new Map<string, true>();

	readonly tabId: string;
	readonly capacity: number;

	constructor(tabId: string, capacity = 512) {
		this.tabId = tabId;
		this.capacity = capacity;
	}

	focus(tabId: string, at: number): void {
		if (at > (this.#focus.get(tabId) ?? -Infinity)) {
			this.#focus.set(tabId, at);
		}
	}

	remove(tabId: string): void {
		this.#focus.delete(tabId);
	}

	mostRecentlyFocused(activeSubscriberTabs: readonly string[]): string | undefined {
		let winner: string | undefined;
		let latest = -Infinity;
		for (const tab of activeSubscriberTabs) {
			const at = this.#focus.get(tab) ?? -Infinity;
			if (winner === undefined || at > latest || (at === latest && tab < winner)) {
				winner = tab;
				latest = at;
			}
		}
		return winner;
	}

	shouldPresentEvent(eventId: string, mode: 'one' | 'all', activeSubscriberTabs: readonly string[]): boolean {
		if (mode === 'one' && this.mostRecentlyFocused(activeSubscriberTabs) !== this.tabId) {
			return false;
		}
		const duplicate = this.#seen.has(eventId);
		remember(this.#seen, this.capacity, eventId, true);
		return !duplicate;
	}
}

function tabPrefix(id: string): string {
	const separator = id.indexOf('.');
	return separator < 0 ? id : id.slice(0, separator);
}

export class TransportLeader {
	readonly #locks?: LockAdapter;
	readonly #presenter: EventPresenter;
	readonly #lines = new Set<(line: string) => void>();
	readonly #relays = new Set<(frame: ClientWireFrame) => void>();
	readonly #rawRelays = new Set<(line: string) => void>();
	readonly #roles = new Set<(role: LeaderRole, term: number) => void>();
	readonly #closedTabs = new Set<(tabId: string) => void>();
	readonly #joinedTabs = new Set<(tabId: string) => void>();
	readonly #cacheOwners = new Set<(key: string, owner?: string) => void>();
	readonly #cacheOwnerClaims = new Set<(key: string, owner: string, savedAt: number) => void>();
	readonly #cacheSaved = new Set<(key: string, savedAt: number, snapshot: boolean) => void>();
	readonly #cacheEvicts = new Set<(scopeKey: string) => void>();
	readonly #sessionResets = new Set<() => void>();
	readonly #subFailures = new Set<(subId: string, gen: number, error: SyncWireError) => void>();
	readonly #tabs = new Map<string, number>();
	readonly #expiredTabs = new Set<string>();
	readonly #cacheTabs = new Set<string>();
	readonly #winners = new Map<string, string>();
	readonly #removePortListener: () => void;
	#state: LeaderRole | 'paused' | 'disposed' = 'paused';
	#attempt?: AbortController;
	#heartbeat?: ReturnType<typeof setInterval>;
	#leaderDeadline = 0;
	#term = 0;
	#welcome?: string;
	#focusedAt?: number;
	#clock = 0;

	readonly options: LeaderOptions;

	constructor(options: LeaderOptions) {
		this.options = options;
		this.#locks = options.locks ?? browserLocks();
		this.#presenter = new EventPresenter(options.tabId, options.toastLruSize);
		this.#removePortListener = options.port.onMessage((message) => this.#receive(message));
	}

	get role(): LeaderRole {
		return this.#state === 'paused' || this.#state === 'disposed'
			? this.#locks
				? 'follower'
				: 'standalone'
			: this.#state;
	}

	get term(): number {
		return this.#term;
	}

	get paused(): boolean {
		return this.#state === 'paused';
	}

	start(): void {
		if (this.#state !== 'paused') {
			return;
		}
		if (!this.#locks) {
			this.#setRole('standalone');
			return;
		}
		globalThis.addEventListener?.('pagehide', this.#onHide);
		globalThis.document?.addEventListener('freeze', this.#onHide);
		globalThis.addEventListener?.('pageshow', this.#onResume);
		globalThis.document?.addEventListener('resume', this.#onResume);
		this.#state = 'follower';
		this.#sendControl(this.#ping(true));
		this.#elect({ ifAvailable: true });
		this.#heartbeat = setInterval(
			() => this.#tick(),
			Math.min(this.options.heartbeatIntervalMs ?? 2000, this.#stale)
		);
	}

	onLine(listener: (line: string) => void): () => void {
		this.#lines.add(listener);
		return () => this.#lines.delete(listener);
	}

	onSend(listener: (frame: ClientWireFrame) => void): () => void {
		this.#relays.add(listener);
		return () => this.#relays.delete(listener);
	}

	onSendLine(listener: (line: string) => void): () => void {
		this.#rawRelays.add(listener);
		return () => this.#rawRelays.delete(listener);
	}

	onRoleChange(listener: (role: LeaderRole, term: number) => void): () => void {
		this.#roles.add(listener);
		return () => this.#roles.delete(listener);
	}

	onTabClose(listener: (tabId: string) => void): () => void {
		this.#closedTabs.add(listener);
		return () => this.#closedTabs.delete(listener);
	}

	onSessionReset(listener: () => void): () => void {
		this.#sessionResets.add(listener);
		return () => this.#sessionResets.delete(listener);
	}

	onTabJoin(listener: (tabId: string) => void): () => void {
		this.#joinedTabs.add(listener);
		return () => this.#joinedTabs.delete(listener);
	}

	isCacheTab(tabId: string): boolean {
		return tabId === this.options.tabId ? Boolean(this.options.cache) : this.#cacheTabs.has(tabId);
	}

	onCacheOwner(listener: (key: string, owner?: string) => void): () => void {
		this.#cacheOwners.add(listener);
		return () => this.#cacheOwners.delete(listener);
	}

	publishCacheOwner(key: string, owner?: string): void {
		if (this.#state === 'leader') {
			this.#sendControl({ type: 'cache_owner', key, owner });
		}
	}

	tickClock(): number {
		return ++this.#clock;
	}

	observeClock(remote: number): void {
		if (Number.isSafeInteger(remote) && remote > this.#clock) {
			this.#clock = remote;
		}
	}

	onCacheOwnerClaim(listener: (key: string, owner: string, savedAt: number) => void): () => void {
		this.#cacheOwnerClaims.add(listener);
		return () => this.#cacheOwnerClaims.delete(listener);
	}

	claimCacheOwner(key: string, savedAt: number): void {
		if (this.#state === 'follower' || this.#state === 'electing') {
			this.#sendControl({ type: 'cache_owner', key, owner: this.options.tabId, savedAt });
		}
	}

	onCacheSaved(listener: (key: string, savedAt: number, snapshot: boolean) => void): () => void {
		this.#cacheSaved.add(listener);
		return () => this.#cacheSaved.delete(listener);
	}

	publishCacheSaved(key: string, savedAt: number, snapshot = false): void {
		if (this.#state !== 'disposed' && this.#state !== 'standalone') {
			this.#sendControl({ type: 'cache_saved', key, savedAt, snapshot: snapshot || undefined });
		}
	}

	onCacheEvict(listener: (scopeKey: string) => void): () => void {
		this.#cacheEvicts.add(listener);
		return () => this.#cacheEvicts.delete(listener);
	}

	publishCacheEvict(scopeKey: string): void {
		if (this.#state !== 'disposed' && this.#state !== 'standalone') {
			this.#sendControl({ type: 'cache_evict', scopeKey });
		}
	}

	broadcastClock(): void {
		if (this.#locks && this.#state === 'leader' && this.#tabs.size > 0) {
			this.#sendControl({ type: 'clock' });
		}
	}

	onSubFailed(listener: (subId: string, gen: number, error: SyncWireError) => void): () => void {
		this.#subFailures.add(listener);
		return () => this.#subFailures.delete(listener);
	}

	failFollowerSub(tab: string, subId: string, gen: number, error: SyncWireError): void {
		if (this.#state === 'leader') {
			this.#sendControl({ type: 'sub_failed', target: tab, subId, gen, error });
		}
	}

	send(frame: RelayFrame): void {
		if (this.#state === 'leader' || this.#state === 'standalone') {
			this.#relay(frame);
		} else if (this.#state === 'follower' || this.#state === 'electing') {
			this.#sendControl({ type: frame.t, raw: encodeWireFrame(frame) });
		}
	}

	routeServerLine(raw: string, routing?: ServerLineRoute): void {
		if (this.#state === 'standalone') {
			this.#deliver(raw);
		} else if (this.#state !== 'leader') {
			return;
		} else if (routing) {
			this.#present(routing.eventId, routing.eventEligibleTabs ?? routing.tabs);
			for (const tab of new Set(routing.tabs)) {
				this.#forward(tab, raw);
			}
		} else {
			const line = parseWireLine(raw);
			if (line.kind === 'coalesced') {
				const groups = new Map<string, string[]>();
				for (const token of line.targets) {
					const target = parseSubTarget(token);
					if (target) {
						const tab = tabPrefix(target.subId);
						const group = groups.get(tab) ?? [];
						group.push(token);
						groups.set(tab, group);
					}
				}
				for (const [tab, targets] of groups) {
					this.#forward(tab, `${targets.join(',')}	${line.bodyJson}`);
				}
				return;
			}
			if (raw.startsWith('{"t":"subResult",')) {
				this.#forward('*', raw);
				return;
			}
			const decoded = decodeServerFrame(raw);
			if (!decoded.ok) {
				return;
			}
			const frame = decoded.value;
			if (frame.t === 'ping') {
				this.#relay({ t: 'pong', ts: frame.ts });
			} else if (frame.t === 'welcome') {
				if (frame.term === this.#term) {
					this.#welcome = raw;
					this.#forward('*', raw);
				}
			} else if ('subId' in frame) {
				const tab = tabPrefix(frame.subId);
				if (frame.t === 'event') {
					this.#present(frame.eventId, [tab]);
				}
				this.#forward(tab, raw);
			} else {
				this.#forward('reqId' in frame ? tabPrefix(frame.reqId) : '*', raw);
			}
		}
	}

	acceptLeaderTerm(term: number): boolean {
		if (!Number.isSafeInteger(term) || term < this.#term) {
			return false;
		}
		if (term > this.#term) {
			this.#term = term;
			this.#winners.clear();
			this.#welcome = undefined;
			this.#cancelElection();
			if (this.#state !== 'paused' && this.#state !== 'disposed') {
				this.#setRole('follower');
				this.#watchLeader();
			}
		}
		return true;
	}

	notifyFocus(at: number): void {
		this.#focusedAt = at;
		this.#presenter.focus(this.options.tabId, at);
		if (this.#locks && this.#state !== 'paused' && this.#state !== 'disposed') {
			this.#sendControl({ type: 'focus', at });
		}
	}

	shouldPresentEvent(eventId: string, mode: 'one' | 'all', eligibleTabs: readonly string[]): boolean {
		const winner = this.#winners.get(eventId);
		return this.#presenter.shouldPresentEvent(eventId, mode, winner === undefined ? eligibleTabs : [winner]);
	}

	abdicate(): void {
		if (this.#state === 'paused' || this.#state === 'disposed') {
			return;
		}
		const leading = this.#state === 'leader';
		this.#state = 'paused';
		this.#welcome = undefined;
		clearInterval(this.#heartbeat);
		this.#notifyRole();
		this.#cancelElection();
		if (leading) {
			this.#sendControl({ type: 'abdicate' });
		}
	}

	dispose(): void {
		if (this.#state === 'disposed') {
			return;
		}
		this.abdicate();
		this.#state = 'disposed';
		this.#sendControl({ type: 'close' });
		globalThis.removeEventListener?.('pagehide', this.#onHide);
		globalThis.document?.removeEventListener('freeze', this.#onHide);
		globalThis.removeEventListener?.('pageshow', this.#onResume);
		globalThis.document?.removeEventListener('resume', this.#onResume);
		this.#removePortListener();
		this.options.port.dispose();
	}

	readonly #onHide = () => this.abdicate();
	readonly #onResume = () => this.start();

	#setRole(role: LeaderRole): void {
		this.#state = role;
		this.#notifyRole();
	}

	#notifyRole(): void {
		for (const listener of this.#roles) {
			listener(this.role, this.#term);
		}
	}

	#cancelElection(): void {
		this.#attempt?.abort();
		this.#attempt = undefined;
	}

	get #stale(): number {
		return this.options.staleLeaderTimeoutMs ?? 6000;
	}

	#watchLeader(): void {
		this.#leaderDeadline = Date.now() + this.#stale;
	}

	#elect(options: { readonly steal?: boolean; readonly ifAvailable?: boolean }): void {
		if (!this.#locks || (this.#state !== 'follower' && this.#state !== 'electing')) {
			return;
		}
		this.#cancelElection();
		const attempt = new AbortController();
		this.#attempt = attempt;
		this.#setRole('electing');
		this.#watchLeader();
		const request = options.steal || options.ifAvailable ? options : { signal: attempt.signal };
		this.#locks
			.request(this.options.channelName, request, async (acquired) => {
				if (attempt.signal.aborted || !acquired) {
					return;
				}
				const hold = new Promise<void>((resolve) =>
					attempt.signal.addEventListener('abort', () => resolve(), { once: true })
				);
				this.#term = this.#nextTerm();
				this.#winners.clear();
				this.#expiredTabs.clear();
				this.#setRole('leader');
				this.#sendControl({ type: 'become_leader' });
				await hold;
			})
			.then(
				() => this.#endAttempt(attempt),
				() => this.#endAttempt(attempt)
			);
	}

	#endAttempt(attempt: AbortController): void {
		if (!attempt.signal.aborted) {
			this.#cancelElection();
			this.#setRole('follower');
			this.#watchLeader();
		}
	}

	#tick(): void {
		const now = Date.now();
		for (const [tab, seen] of this.#tabs) {
			if (now - seen >= this.#stale) {
				this.#removeTab(tab, true);
			}
		}
		if (this.#state !== 'leader' && now >= this.#leaderDeadline) {
			this.#elect({ steal: true });
		} else {
			this.#sendControl(this.#state === 'leader' ? { type: 'pong' } : this.#ping());
		}
	}

	#ping(wantWelcome?: boolean): Control {
		return {
			type: 'ping',
			wantWelcome: wantWelcome || undefined,
			cache: this.options.cache
		};
	}

	#removeTab(tab: string, expired: boolean): void {
		const removed = this.#tabs.delete(tab);
		if (expired) {
			if (this.#state === 'leader') {
				this.#expiredTabs.delete(tab);
				this.#expiredTabs.add(tab);
				if (this.#expiredTabs.size > MAX_EXPIRED_TABS) {
					const oldest = this.#expiredTabs.values().next().value;
					if (oldest !== undefined) {
						this.#expiredTabs.delete(oldest);
					}
				}
			}
		} else {
			this.#expiredTabs.delete(tab);
		}
		if (!removed) {
			return;
		}
		this.#cacheTabs.delete(tab);
		this.#presenter.remove(tab);
		if (this.#state === 'leader') {
			for (const listener of this.#closedTabs) {
				listener(tab);
			}
		}
	}

	#sendControl(control: Control): void {
		this.options.port.send(
			'C	' + JSON.stringify({ ...control, term: this.#term, tab: this.options.tabId, c: ++this.#clock })
		);
	}

	#forward(tab: string, raw: string): void {
		if (tab !== this.options.tabId) {
			this.options.port.send(`F	${this.#term}	${tab}	${raw}`);
		}
		if (tab === this.options.tabId || tab === '*') {
			this.#deliver(raw);
		}
	}

	#receive(message: string): void {
		if (!this.#locks || this.#state === 'paused' || this.#state === 'disposed') {
			return;
		}
		if (message.startsWith('C	')) {
			this.#control(message.slice(2));
		} else if (message.startsWith('F	')) {
			const termEnd = message.indexOf('	', 2);
			const tabEnd = message.indexOf('	', termEnd + 1);
			const tab = message.slice(termEnd + 1, tabEnd);
			if (
				termEnd > 2 &&
				tabEnd > termEnd &&
				(tab === this.options.tabId || tab === '*') &&
				this.acceptLeaderTerm(Number(message.slice(2, termEnd))) &&
				this.#state !== 'leader'
			) {
				this.#watchLeader();
				this.#deliver(message.slice(tabEnd + 1));
			}
		}
	}

	#control(raw: string): void {
		let value: JsonValue;
		try {
			value = JSON.parse(raw) as JsonValue;
		} catch {
			return;
		}
		if (
			!isJsonObject(value) ||
			!isString(value.tab) ||
			value.tab === this.options.tabId ||
			!isFiniteNumber(value.term) ||
			!Number.isSafeInteger(value.term) ||
			value.term < 0
		) {
			return;
		}
		const { tab, term, type } = value;
		if (isFiniteNumber(value.c)) {
			this.observeClock(value.c);
		}
		if (type === 'clock') {
			return;
		}
		if (type === 'cache_saved') {
			if (
				isString(value.key) &&
				isFiniteNumber(value.savedAt) &&
				Number.isSafeInteger(value.savedAt) &&
				value.savedAt > 0
			) {
				const snapshot = value.snapshot === true;
				for (const listener of this.#cacheSaved) {
					listener(value.key, value.savedAt, snapshot);
				}
			}
			return;
		}
		if (type === 'cache_evict') {
			if (isString(value.scopeKey)) {
				for (const listener of this.#cacheEvicts) {
					listener(value.scopeKey);
				}
			}
			return;
		}
		if (type === 'close') {
			this.#removeTab(tab, false);
			return;
		}
		const first = !this.#tabs.has(tab);
		const expired = this.#expiredTabs.delete(tab);
		this.#tabs.set(tab, Date.now());
		if (expired && this.#state === 'leader') {
			this.#sendControl({ type: 'reset_session', target: tab });
			if (this.#welcome) {
				this.#forward(tab, this.#welcome);
			}
			if (type !== 'ping') {
				return;
			}
		}
		if (type === 'ping') {
			const hadCache = this.#cacheTabs.has(tab);
			if (value.cache === true) {
				this.#cacheTabs.add(tab);
			} else if (value.cache === false) {
				this.#cacheTabs.delete(tab);
			}
			const cacheChanged = this.#cacheTabs.has(tab) !== hadCache;
			if (this.#state === 'leader') {
				this.#sendControl({ type: 'pong' });
				const rejoined = first || term < this.#term || value.wantWelcome === true;
				if (!expired && rejoined && this.#welcome) {
					this.#forward(tab, this.#welcome);
				}
				if (rejoined || cacheChanged) {
					for (const listener of this.#joinedTabs) {
						listener(tab);
					}
				}
			}
			if (first && this.#focusedAt !== undefined) {
				this.#sendControl({ type: 'focus', at: this.#focusedAt });
			}
		} else if (type === 'focus' && isFiniteNumber(value.at)) {
			this.#presenter.focus(tab, value.at);
		} else if (type === 'pong' || type === 'become_leader' || type === 'abdicate') {
			if (this.acceptLeaderTerm(term) && this.#state !== 'leader') {
				if (type === 'abdicate') {
					this.#elect({});
				} else {
					this.#watchLeader();
					if (type === 'become_leader') {
						this.#sendControl(this.#ping());
					}
				}
			}
		} else if (term === this.#term) {
			if (type === 'reset_session' && value.target === this.options.tabId && this.#state !== 'leader') {
				for (const listener of this.#sessionResets) {
					listener();
				}
			} else if (
				type === 'present' &&
				isString(value.eventId) &&
				isString(value.winner) &&
				this.#state !== 'leader'
			) {
				remember(this.#winners, Math.max(1, this.#presenter.capacity), value.eventId, value.winner);
			} else if (
				type === 'cache_owner' &&
				isString(value.key) &&
				(value.owner === undefined || isString(value.owner))
			) {
				if (this.#state === 'leader') {
					if (
						value.owner === tab &&
						isFiniteNumber(value.savedAt) &&
						Number.isSafeInteger(value.savedAt) &&
						value.savedAt > 0
					) {
						for (const listener of this.#cacheOwnerClaims) {
							listener(value.key, tab, value.savedAt);
						}
					}
				} else if (value.savedAt === undefined) {
					for (const listener of this.#cacheOwners) {
						listener(value.key, value.owner);
					}
				}
			} else if (
				type === 'sub_failed' &&
				value.target === this.options.tabId &&
				isString(value.subId) &&
				isFiniteNumber(value.gen) &&
				Number.isSafeInteger(value.gen) &&
				isSyncWireError(value.error) &&
				this.#state !== 'leader'
			) {
				for (const listener of this.#subFailures) {
					listener(value.subId, value.gen, value.error);
				}
			} else if (
				(type === 'sub' || type === 'unsub' || type === 'req' || type === 'ack' || type === 'credit') &&
				isString(value.raw) &&
				this.#state === 'leader'
			) {
				for (const listener of this.#rawRelays) {
					listener(value.raw);
				}
				if (this.#relays.size) {
					const decoded = decodeClientFrame(value.raw);
					if (decoded.ok && (decoded.value.t === type || (type === 'unsub' && decoded.value.t === 'sub'))) {
						this.#emitFrame(decoded.value);
					}
				}
			}
		}
	}

	#nextTerm(): number {
		const key = `${this.options.channelName}:term`;
		let term = this.#term + 1;
		try {
			const stored = globalThis.document ? Number(globalThis.localStorage?.getItem(key)) : 0;
			if (Number.isSafeInteger(stored) && stored >= term) {
				term = stored + 1;
			}
			if (globalThis.document) {
				globalThis.localStorage?.setItem(key, String(term));
			}
		} catch {
			// EDGE_CASE: Web Locks can be available with localStorage blocked.
		}
		return term;
	}

	#present(eventId: string | undefined, tabs: readonly string[]): void {
		if (eventId === undefined) {
			return;
		}
		const winner =
			this.#winners.get(eventId) ??
			this.#presenter.mostRecentlyFocused(
				tabs.filter((tab) => tab === this.options.tabId || this.#tabs.has(tab))
			);
		if (winner !== undefined) {
			remember(this.#winners, Math.max(1, this.#presenter.capacity), eventId, winner);
			this.#sendControl({ type: 'present', eventId, winner });
		}
	}

	#deliver(line: string): void {
		for (const listener of this.#lines) {
			listener(line);
		}
	}

	#relay(frame: ClientWireFrame): void {
		if (this.#rawRelays.size) {
			const line = encodeWireFrame(frame);
			for (const listener of this.#rawRelays) {
				listener(line);
			}
		}
		this.#emitFrame(frame);
	}

	#emitFrame(frame: ClientWireFrame): void {
		for (const listener of this.#relays) {
			listener(frame);
		}
	}
}
