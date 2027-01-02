import type { AnyFeed } from '../contract/index.ts';
import type { LeaderRole, ServerLineRoute, TransportLeader } from '../core/leader.ts';
import { stableJson } from '../shared/index.ts';
import type { JsonValue, ReqFrame, ServerWireFrame, SubAddSpec, SubFrame } from '../shared/index.ts';
import * as StableJson from '../shared/stableJson.ts';

export function queryKeyFor(
	query: JsonValue | undefined,
	limit: number | undefined,
	after: string | undefined
): string {
	return stableJson([query ?? null, limit ?? null, after ?? null]);
}

export function cacheKeyFor(principal: string, scopeKey: string, queryKey: string): string {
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

export function setFor<V>(map: Map<string, Set<V>>, key: string): Set<V> {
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

interface LeaderRoutingDeps {
	readonly tabId: string;
	readonly principal: string;
	readonly leader: TransportLeader;
	readonly feedKind: (feedName: string) => AnyFeed['_kind'] | undefined;
	readonly role: () => LeaderRole;
	readonly localKeyFreshness: (key: string) => number;
	readonly onOwnedChange: (key: string, owned: boolean) => void;
	readonly onInvalidateOpening: (scopeKey: string) => void;
}

export class LeaderRouting {
	readonly #subscriptions = new Map<string, TrackedSubscription>();
	readonly #keyMembers = new Map<string, Set<string>>();
	readonly #publishedOwners = new Map<string, string>();
	readonly #preferredOwners = new Map<string, { readonly tab: string; readonly savedAt: number }>();
	readonly #ownedCacheKeys = new Set<string>();
	readonly #relayedReads = new Set<string>();
	readonly #deps: LeaderRoutingDeps;

	constructor(deps: LeaderRoutingDeps) {
		this.#deps = deps;
	}

	setOwnedKey(key: string, owned: boolean): void {
		if (owned) {
			this.#ownedCacheKeys.add(key);
		} else {
			this.#ownedCacheKeys.delete(key);
		}
	}

	clearOwned(): void {
		this.#ownedCacheKeys.clear();
	}

	clearLeadershipOwners(): void {
		this.#publishedOwners.clear();
		this.#preferredOwners.clear();
	}

	onDisconnect(): void {
		this.#subscriptions.clear();
		this.#keyMembers.clear();
		this.#publishedOwners.clear();
		this.#relayedReads.clear();
	}

	dispose(): void {
		this.#ownedCacheKeys.clear();
		this.#preferredOwners.clear();
	}

	isCacheOwner(key: string): boolean {
		const role = this.#deps.role();
		if (role === 'standalone') {
			return true;
		}
		if (role === 'leader') {
			const published = this.#publishedOwners.get(key);
			return published === undefined || published === this.#deps.tabId;
		}
		return this.#ownedCacheKeys.has(key);
	}

	trackRequest(frame: ReqFrame): void {
		if (frame.op === 'cancel') {
			this.#relayedReads.delete(frame.targetReqId);
		} else if (frame.op !== 'action' && StableJson.tabPrefix(frame.reqId) !== this.#deps.tabId) {
			this.#relayedReads.add(frame.reqId);
		}
	}

	trackSubFrame(frame: SubFrame): void {
		const affected = new Set<string>();
		for (const { subId, gen } of frame.remove ?? []) {
			const removed = this.untrackSub(subId, gen);
			if (removed) {
				affected.add(removed);
			}
		}
		for (const spec of frame.add ?? []) {
			this.#trackSub(spec, affected);
		}
		if (affected.size) {
			this.syncCacheOwners(affected);
		}
	}

	untrackSub(subId: string, gen?: number): string | undefined {
		const existing = this.#subscriptions.get(subId);
		if (!existing || (gen !== undefined && existing.spec.gen !== gen)) {
			return undefined;
		}
		this.#subscriptions.delete(subId);
		const key = existing.cacheKey;
		if (key) {
			const members = this.#keyMembers.get(key);
			if (members?.delete(subId) && !members.size) {
				this.#keyMembers.delete(key);
			}
		}
		return key;
	}

	claimPreferredOwner(key: string, tab: string, savedAt: number): void {
		const { leader } = this.#deps;
		if (this.#deps.role() !== 'leader' || !leader.isCacheTab(tab)) {
			return;
		}
		const members = this.#keyMembers.get(key);
		if (!members || !hasTab(members, tab)) {
			return;
		}
		const current = this.#preferredOwners.get(key)?.savedAt ?? 0;
		const floor = tab === this.#deps.tabId ? current : Math.max(current, this.#deps.localKeyFreshness(key));
		if (savedAt >= floor) {
			this.#preferredOwners.set(key, { tab, savedAt });
			this.#syncKeyOwner(key);
		}
	}

	syncTabOwners(tab: string): void {
		for (const [key, members] of this.#keyMembers) {
			if (hasTab(members, tab)) {
				this.#syncKeyOwner(key, tab);
			}
		}
	}

	syncCacheOwners(keys: Iterable<string>): void {
		for (const key of keys) {
			this.#syncKeyOwner(key);
		}
	}

	syncKeyOwner(key: string): void {
		this.#syncKeyOwner(key);
	}

	#syncKeyOwner(key: string, rejoinedTab?: string): void {
		if (this.#deps.role() !== 'leader') {
			return;
		}
		const { leader } = this.#deps;
		const members = this.#keyMembers.get(key);
		const preferred = this.#preferredOwners.get(key);
		let nextOwner: string | undefined;
		if (preferred && leader.isCacheTab(preferred.tab) && members && hasTab(members, preferred.tab)) {
			nextOwner = preferred.tab;
		}
		if (nextOwner === undefined) {
			if (preferred) {
				this.#preferredOwners.delete(key);
			}
			for (const subId of members ?? []) {
				const tab = StableJson.tabPrefix(subId);
				if (!leader.isCacheTab(tab)) {
					continue;
				}
				if (tab === this.#deps.tabId) {
					nextOwner = this.#deps.tabId;
					break;
				}
				if (nextOwner === undefined || tab < nextOwner) {
					nextOwner = tab;
				}
			}
		}
		const changed = this.#publishedOwners.get(key) !== nextOwner;
		if (changed) {
			if (nextOwner === undefined) {
				this.#publishedOwners.delete(key);
			} else {
				this.#publishedOwners.set(key, nextOwner);
			}
		}
		if (changed || (rejoinedTab !== undefined && nextOwner === rejoinedTab)) {
			leader.publishCacheOwner(key, nextOwner);
		}
		if (changed) {
			this.#deps.onOwnedChange(key, nextOwner === this.#deps.tabId);
		}
	}

	closeTabTargets(tab: string): {
		readonly remove: { readonly subId: string; readonly gen: number }[];
		readonly cancelReqIds: string[];
	} {
		const remove: { readonly subId: string; readonly gen: number }[] = [];
		for (const { spec } of this.#subscriptions.values()) {
			if (StableJson.tabPrefix(spec.subId) === tab) {
				remove.push({ subId: spec.subId, gen: spec.gen });
			}
		}
		const cancelReqIds: string[] = [];
		for (const id of this.#relayedReads) {
			if (StableJson.tabPrefix(id) === tab) {
				cancelReqIds.push(id);
			}
		}
		return { remove, cancelReqIds };
	}

	routeFrame(frame: ServerWireFrame): ServerLineRoute | undefined {
		if (frame.t === 'subResult') {
			for (const { subId, gen, status } of frame.results) {
				const entry = this.#subscriptions.get(subId);
				if (entry?.spec.gen === gen) {
					entry.live = status !== 'denied';
					if (status === 'denied') {
						this.#deps.onInvalidateOpening(entry.scopeKey);
					}
				}
			}
			return { tabs: ['*'] };
		}
		if (frame.t === 'revoked') {
			const entry = this.#subscriptions.get(frame.subId);
			if (entry && (frame.gen === undefined || entry.spec.gen === frame.gen)) {
				this.#deps.onInvalidateOpening(entry.scopeKey);
			}
			const affected = this.untrackSub(frame.subId, frame.gen);
			if (affected) {
				this.#syncKeyOwner(affected);
			}
			return { tabs: [StableJson.tabPrefix(frame.subId)] };
		}
		if (frame.t === 'res') {
			if (!frame.ok || frame.done !== false) {
				this.#relayedReads.delete(frame.reqId);
			}
			return { tabs: [StableJson.tabPrefix(frame.reqId)] };
		}
		if (frame.t === 'event') {
			const tab = StableJson.tabPrefix(frame.subId);
			const source = this.#subscriptions.get(frame.subId);
			const eligible = new Set([tab]);
			if (source) {
				for (const entry of this.#subscriptions.values()) {
					if (entry.live && entry.spec.feed === source.spec.feed && entry.scopeKey === source.scopeKey) {
						eligible.add(StableJson.tabPrefix(entry.spec.subId));
					}
				}
			}
			return { tabs: [tab], eventId: frame.eventId, eventEligibleTabs: [...eligible] };
		}
		return undefined;
	}

	#trackSub(spec: SubAddSpec, affected: Set<string>): void {
		const prior = this.untrackSub(spec.subId);
		if (prior) {
			affected.add(prior);
		}
		const scopeKey = StableJson.makeScopeKey(spec.feed, spec.params);
		const kind = this.#deps.feedKind(spec.feed);
		const cacheKey =
			kind && kind !== 'events'
				? cacheKeyFor(
						this.#deps.principal,
						scopeKey,
						queryKeyFor(spec.query, spec.window?.limit, spec.window?.after)
					)
				: undefined;
		this.#subscriptions.set(spec.subId, { spec, scopeKey, cacheKey, live: false });
		if (cacheKey) {
			setFor(this.#keyMembers, cacheKey).add(spec.subId);
			affected.add(cacheKey);
		}
	}
}
