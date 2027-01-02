import type { AnyLensContract } from '../contract/index.ts';
import type { AnyFeed } from '../contract/index.ts';
import { projectPickRow } from '../core/ledger.ts';
import type { PendingMutation } from '../core/ledger.ts';
import type { ScopeReplica, WindowState } from '../core/replica.ts';
import { isString } from '../shared/index.ts';
import type { JsonObject, JsonValue } from '../shared/index.ts';

type Listener = () => void;

export interface LensMutation {
	readonly mutation: PendingMutation;
	readonly missing: ReadonlyMap<string, JsonObject>;
	readonly coveredLenses: Set<string>;
}

export function lensSourceKey(lens: AnyLensContract, id: string, sourceScope: string): string | undefined {
	if (lens.globallyUniqueKeys) {
		return id;
	}
	const parsed: JsonValue = JSON.parse(id);
	return Array.isArray(parsed) && parsed[0] === sourceScope && isString(parsed[1]) ? parsed[1] : undefined;
}

export function coversLensMutation(window: WindowState, entry: LensMutation, replica?: ScopeReplica): boolean {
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

export class LensOverlay {
	readonly #mutations = new Map<string, LensMutation>();
	readonly #listeners = new Set<Listener>();
	readonly #pickSources = new Set<string>();
	revision = 0;

	constructor(feeds: Readonly<Record<string, AnyFeed>>) {
		for (const feed of Object.values(feeds)) {
			if (feed._kind === 'lens' && feed.pick) {
				this.#pickSources.add(feed.from.name);
			}
		}
	}

	tracksSource(feedName: string): boolean {
		return this.#pickSources.has(feedName);
	}

	add(mutationId: string, mutation: PendingMutation, missing: ReadonlyMap<string, JsonObject>): void {
		this.#mutations.set(mutationId, { mutation, missing, coveredLenses: new Set() });
	}

	markCovered(subId: string, mutationIds: readonly string[]): void {
		for (const id of mutationIds) {
			this.#mutations.get(id)?.coveredLenses.add(subId);
		}
	}

	reconcile(awaits: (entry: LensMutation) => boolean, notify: (listeners: ReadonlySet<Listener>) => void): void {
		if (!this.#mutations.size) {
			return;
		}
		for (const [id, entry] of this.#mutations) {
			const { mutation } = entry;
			if (mutation.state === 'failed' || (mutation.state === 'settled' && !awaits(entry))) {
				this.#mutations.delete(id);
			}
		}
		this.revision++;
		notify(this.#listeners);
	}

	subscribe(listener: Listener): () => void {
		this.#listeners.add(listener);
		return () => this.#listeners.delete(listener);
	}

	project(
		lens: AnyLensContract,
		sourceScope: string,
		key: string,
		row: JsonValue | undefined,
		window: WindowState,
		replica?: ScopeReplica
	): JsonValue | undefined {
		const prefix = sourceScope.indexOf('\0');
		if (!this.#mutations.size || !lens.pick || prefix < 0) {
			return row;
		}
		const scope = sourceScope.slice(prefix + 1);
		for (const entry of this.#mutations.values()) {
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

	clear(): void {
		this.#mutations.clear();
	}
}
