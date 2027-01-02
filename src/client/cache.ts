import type { CachedWindowRecord } from '../core/client-kernel.ts';
import { isJsonObject, isString, stableJson } from '../shared/index.ts';

export interface CacheIdentity {
	readonly contractVersion: string;
	readonly principalKey: string;
	readonly scopeKey: string;
}

export interface CacheFence extends CacheIdentity {
	readonly accessGen: number;
	readonly retiredEpoch?: string;
}

const MAX_RETIRED_EPOCHS = 16;

interface Tombstone {
	readonly fenced: true;
	readonly contractVersion?: string;
	readonly principalKey?: string;
	readonly accessGen: number;
	readonly revokedAt: number;
	readonly retiredEpoch?: string;
	readonly retiredEpochs?: readonly string[];
	readonly token?: string;
}

export interface CachePermit {
	readonly keyToken?: string;
	readonly minimumAccessGen?: number;
	readonly scopeToken?: string;
}

interface CacheOpen {
	readonly record?: CachedWindowRecord;
	readonly permit: CachePermit;
}

export interface CacheFreshnessTouch extends CacheIdentity {
	readonly epoch: string;
	readonly accessGen: number;
	readonly checkpoint: number;
	readonly fromSavedAt: number;
	readonly savedAt: number;
}

export interface CacheAdapter {
	load(key: string): Promise<CachedWindowRecord | undefined>;
	saveAtomic(
		key: string,
		record: CachedWindowRecord,
		expectedContractVersion: string,
		permit?: CachePermit
	): Promise<boolean>;
	delete(key: string): Promise<void>;
	clearAll(): Promise<void>;
	readForOpen?(key: string, identity: CacheIdentity): Promise<CacheOpen>;
	touchSavedAt?(key: string, touch: CacheFreshnessTouch, permit?: CachePermit): Promise<boolean>;
	fence?(key: string, fence: CacheFence): Promise<void>;
	fenceScope?(fence: CacheFence): Promise<void>;
	revokeScope?(identity: CacheIdentity): Promise<void>;
}

export type CacheEntry = CachedWindowRecord | Tombstone;

export type CacheTransactionMode = 'readonly' | 'readwrite';

export interface CacheStore {
	get(key: string, use: (entry: CacheEntry | undefined) => void): void;
	put(key: string, entry: CacheEntry): void;
	each(use: (key: IDBValidKey, entry: CacheEntry) => void): void;
}

export type CacheWork<T> = (store: CacheStore, set: (value: T) => void) => void;
export type CacheTransaction = <T>(mode: CacheTransactionMode, work: CacheWork<T>) => Promise<T>;

function recordOf(entry?: CacheEntry): CachedWindowRecord | undefined {
	return isJsonObject(entry) && !('fenced' in entry) ? entry : undefined;
}

function scopeKey(identity: CacheIdentity): string {
	return '\0' + stableJson([identity.contractVersion, identity.principalKey, identity.scopeKey]);
}

function sameIdentity(a: CacheIdentity, b: CacheIdentity): boolean {
	return a.contractVersion === b.contractVersion && a.principalKey === b.principalKey && a.scopeKey === b.scopeKey;
}

function tokenOf(entry?: CacheEntry): string | undefined {
	return isJsonObject(entry) && 'fenced' in entry && isString(entry.token) ? entry.token : undefined;
}

function isRetiredEpoch(scope: CacheEntry | undefined, epoch: string): boolean {
	return (
		isJsonObject(scope) &&
		'fenced' in scope &&
		Array.isArray(scope.retiredEpochs) &&
		scope.retiredEpochs.includes(epoch)
	);
}

function scopeEpochFence(existing: CacheEntry | undefined, fence: CacheFence): Tombstone {
	const prior =
		isJsonObject(existing) && 'fenced' in existing && Array.isArray(existing.retiredEpochs)
			? existing.retiredEpochs
			: [];
	const retiredEpochs = prior.filter((epoch) => epoch !== fence.retiredEpoch);
	if (fence.retiredEpoch !== undefined) {
		retiredEpochs.push(fence.retiredEpoch);
		if (retiredEpochs.length > MAX_RETIRED_EPOCHS) {
			retiredEpochs.splice(0, retiredEpochs.length - MAX_RETIRED_EPOCHS);
		}
	}
	return {
		fenced: true,
		contractVersion: fence.contractVersion,
		principalKey: fence.principalKey,
		accessGen: Math.max(fence.accessGen, existing?.accessGen ?? 0),
		revokedAt: Date.now(),
		retiredEpochs,
		token: tokenOf(existing)
	};
}

function canSave(
	existing: CacheEntry | undefined,
	record: CachedWindowRecord,
	expected: string,
	keyToken?: string
): boolean {
	if (
		record.contractVersion !== expected ||
		(existing?.principalKey !== undefined && existing.principalKey !== record.principalKey)
	) {
		return false;
	}
	if (!existing) {
		return true;
	}
	const generation = record.accessGen ?? 0;
	const previous = existing.accessGen ?? 0;
	if ('fenced' in existing) {
		return (
			(existing.contractVersion !== undefined && existing.contractVersion !== expected) ||
			(existing.token !== undefined
				? existing.token === keyToken
				: existing.retiredEpoch !== record.epoch && generation >= previous)
		);
	}
	return (
		existing.contractVersion === expected &&
		generation >= previous &&
		(existing.epoch === record.epoch ? record.checkpoint >= existing.checkpoint : generation > previous)
	);
}

function tombstone(existing?: CacheEntry, fence?: CacheFence): CacheEntry {
	if (
		fence &&
		existing &&
		(existing.contractVersion !== fence.contractVersion ||
			existing.principalKey !== fence.principalKey ||
			('fenced' in existing
				? (existing.accessGen ?? 0) > fence.accessGen ||
					existing.token !== undefined ||
					existing.retiredEpoch === fence.retiredEpoch
				: existing.epoch !== fence.retiredEpoch))
	) {
		return existing;
	}
	return {
		fenced: true,
		contractVersion: fence?.contractVersion ?? existing?.contractVersion,
		principalKey: fence?.principalKey ?? existing?.principalKey,
		accessGen: fence ? Math.max(fence.accessGen, existing?.accessGen ?? 0) : (existing?.accessGen ?? 0) + 1,
		revokedAt: Date.now(),
		retiredEpoch: fence?.retiredEpoch,
		token: fence ? undefined : crypto.randomUUID()
	};
}

export function transactionalCacheAdapter(transaction: CacheTransaction): CacheAdapter {
	const fence = (key: string, info?: CacheFence) =>
		transaction<void>('readwrite', (store) => {
			store.get(key, (entry) => store.put(key, tombstone(entry, info)));
		});
	const evictScope = (identity: CacheIdentity, info?: CacheFence) =>
		transaction<void>('readwrite', (store) => {
			const key = scopeKey(identity);
			const epochFence = info?.retiredEpoch !== undefined ? info : undefined;
			if (epochFence) {
				store.get(key, (existing) => store.put(key, scopeEpochFence(existing, epochFence)));
			} else {
				store.put(key, tombstone());
			}
			store.each((entryKey, entry) => {
				if (!isString(entryKey) || entryKey.startsWith('\0')) {
					return;
				}
				const record = recordOf(entry);
				if (
					record &&
					sameIdentity(record, identity) &&
					(epochFence === undefined || record.epoch === epochFence.retiredEpoch)
				) {
					store.put(entryKey, tombstone(entry, epochFence));
				}
			});
		});
	return {
		load: (key) =>
			transaction<CachedWindowRecord | undefined>('readonly', (store, set) =>
				store.get(key, (entry) => set(recordOf(entry)))
			),
		readForOpen: (key, identity) =>
			transaction<CacheOpen>('readonly', (store, set) => {
				store.get(scopeKey(identity), (scope) => {
					store.get(key, (entry) => {
						const minimumAccessGen =
							entry && ('fenced' in entry || sameIdentity(entry, identity)) ? entry.accessGen : undefined;
						set({
							record: recordOf(entry),
							permit: {
								keyToken: tokenOf(entry),
								scopeToken: tokenOf(scope),
								minimumAccessGen
							}
						});
					});
				});
			}),
		saveAtomic: (key, record, expected, permit) =>
			transaction<boolean>('readwrite', (store, set) => {
				store.get(scopeKey(record), (scope) => {
					store.get(key, (entry) => {
						const positioned =
							permit?.minimumAccessGen === undefined
								? record
								: {
										...record,
										accessGen: Math.max(permit.minimumAccessGen, record.accessGen ?? 0)
									};
						const accepted =
							tokenOf(scope) === permit?.scopeToken &&
							!isRetiredEpoch(scope, positioned.epoch) &&
							canSave(entry, positioned, expected, permit?.keyToken);
						if (accepted) {
							store.put(key, positioned);
						}
						set(accepted);
					});
				});
			}),
		touchSavedAt: (key, touch, permit) =>
			transaction<boolean>('readwrite', (store, set) => {
				store.get(scopeKey(touch), (scope) => {
					store.get(key, (entry) => {
						const record = recordOf(entry);
						const accepted =
							tokenOf(scope) === permit?.scopeToken &&
							!isRetiredEpoch(scope, touch.epoch) &&
							record !== undefined &&
							sameIdentity(record, touch) &&
							record.epoch === touch.epoch &&
							(record.accessGen ?? 0) === touch.accessGen &&
							record.checkpoint === touch.checkpoint &&
							(record.savedAt ?? 0) === touch.fromSavedAt &&
							touch.savedAt > touch.fromSavedAt;
						if (accepted) {
							store.put(key, { ...record, savedAt: touch.savedAt });
						}
						set(accepted);
					});
				});
			}),
		fence,
		fenceScope: (info) => evictScope(info, info),
		delete: fence,
		revokeScope: (identity) => evictScope(identity),
		clearAll: () =>
			transaction<void>('readwrite', (store) => {
				store.each((key, entry) => {
					if (isString(key)) {
						store.put(key, tombstone(entry));
					}
				});
			})
	};
}

export function memoryCacheAdapter(): CacheAdapter {
	const records = new Map<string, CacheEntry>();
	return transactionalCacheAdapter(async <T>(_mode: CacheTransactionMode, work: CacheWork<T>) => {
		let result!: T;
		work(
			{
				get: (key, use) => use(structuredClone(records.get(key))),
				put: (key, entry) => records.set(key, structuredClone(entry)),
				each: (use) => {
					for (const [key, entry] of records) {
						use(key, entry);
					}
				}
			},
			(value) => {
				result = value;
			}
		);
		return result;
	});
}

export function settled(work: Promise<unknown>, cleanup = () => {}): Promise<void> {
	return work.then(cleanup, cleanup);
}

export class CacheWorkQueue {
	readonly #reads = new Set<Promise<void>>();
	readonly #writes = new Map<string, Promise<void>>();
	#barrier = Promise.resolve();

	get barrier(): Promise<void> {
		return this.#barrier;
	}

	read<T>(key: string, work: () => Promise<T>): Promise<T> {
		const result = this.#after(key, work);
		const done = settled(result, () => {
			this.#reads.delete(done);
		});
		this.#reads.add(done);
		return result;
	}

	write<T>(key: string, work: () => Promise<T>): Promise<T> {
		const result = this.#after(key, work);
		const done = settled(result, () => {
			if (this.#writes.get(key) === done) {
				this.#writes.delete(key);
			}
		});
		this.#writes.set(key, done);
		return result;
	}

	#after<T>(key: string, work: () => Promise<T>): Promise<T> {
		return Promise.all([this.#barrier, this.#writes.get(key)]).then(work);
	}

	exclusive(work: () => Promise<void>): Promise<void> {
		const result = Promise.all([this.#barrier, ...this.#reads, ...this.#writes.values()]).then(work);
		this.#barrier = settled(result);
		return result;
	}
}
