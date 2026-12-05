import type { CacheAdapter as KernelCacheAdapter, CachedWindowRecord } from '../core/client-kernel.ts';
import { isString, stableJson, syncError } from '../shared/index.ts';

export interface IndexedDbOptions {
	readonly dbName: string;
	readonly storeName?: string;
}

interface CacheIdentity {
	readonly contractVersion: string;
	readonly principalKey: string;
	readonly scopeKey: string;
}

interface CacheFence extends CacheIdentity {
	readonly accessGen: number;
	readonly retiredEpoch?: string;
}

interface Tombstone {
	readonly fenced: true;
	readonly contractVersion?: string;
	readonly principalKey?: string;
	readonly accessGen: number;
	readonly revokedAt: number;
	readonly retiredEpoch?: string;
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

export interface CacheAdapter extends KernelCacheAdapter {
	saveAtomic(
		key: string,
		record: CachedWindowRecord,
		expectedContractVersion: string,
		permit?: CachePermit
	): Promise<boolean>;
	readForOpen?(key: string, identity: CacheIdentity): Promise<CacheOpen>;
	fence?(key: string, fence: CacheFence): Promise<void>;
	revokeScope?(identity: CacheIdentity): Promise<void>;
}

type Entry = CachedWindowRecord | Tombstone;

interface CacheStore {
	get(key: string, use: (entry: Entry | undefined) => void): void;
	put(key: string, entry: Entry): void;
	each(use: (key: string, entry: Entry) => void): void;
}

type CacheWork<T> = (store: CacheStore, set: (value: T) => void) => void;
type Transaction = <T>(mode: IDBTransactionMode, work: CacheWork<T>) => Promise<T>;

function recordOf(entry?: Entry): CachedWindowRecord | undefined {
	return entry && !('fenced' in entry) ? entry : undefined;
}

function scopeKey(identity: CacheIdentity): string {
	return '\0' + stableJson([identity.contractVersion, identity.principalKey, identity.scopeKey]);
}

function tokenOf(entry?: Entry): string | undefined {
	return entry && 'fenced' in entry ? entry.token : undefined;
}

function canSave(
	existing: Entry | undefined,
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

function tombstone(existing?: Entry, fence?: CacheFence): Entry {
	if (
		fence &&
		existing &&
		(existing.contractVersion !== fence.contractVersion ||
			existing.principalKey !== fence.principalKey ||
			(existing.accessGen ?? 0) > fence.accessGen ||
			('fenced' in existing
				? existing.token !== undefined || existing.retiredEpoch === fence.retiredEpoch
				: existing.epoch !== fence.retiredEpoch))
	) {
		return existing;
	}
	return {
		fenced: true,
		contractVersion: fence?.contractVersion ?? existing?.contractVersion,
		principalKey: fence?.principalKey ?? existing?.principalKey,
		accessGen: Math.max(fence?.accessGen ?? 0, (existing?.accessGen ?? 0) + 1),
		revokedAt: Date.now(),
		retiredEpoch: fence?.retiredEpoch,
		token: fence ? undefined : crypto.randomUUID()
	};
}

function cacheAdapter(transaction: Transaction): CacheAdapter {
	const fence = (key: string, info?: CacheFence) =>
		transaction<void>('readwrite', (store) => {
			store.get(key, (entry) => store.put(key, tombstone(entry, info)));
		});
	return {
		load: (key) =>
			transaction<CachedWindowRecord | undefined>('readonly', (store, set) =>
				store.get(key, (entry) => set(recordOf(entry)))
			),
		readForOpen: (key, identity) =>
			transaction<CacheOpen>('readonly', (store, set) => {
				store.get(scopeKey(identity), (scope) => {
					store.get(key, (entry) =>
						set({
							record: recordOf(entry),
							permit: {
								keyToken: tokenOf(entry),
								scopeToken: tokenOf(scope),
								minimumAccessGen: entry && 'fenced' in entry ? entry.accessGen : undefined
							}
						})
					);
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
							canSave(entry, positioned, expected, permit?.keyToken);
						if (accepted) {
							store.put(key, positioned);
						}
						set(accepted);
					});
				});
			}),
		fence,
		delete: fence,
		revokeScope: (identity) =>
			transaction<void>('readwrite', (store) => {
				const key = scopeKey(identity);
				store.put(key, tombstone());
				store.each((entryKey, entry) => {
					const record = recordOf(entry);
					if (record && scopeKey(record) === key) {
						store.put(entryKey, tombstone(entry));
					}
				});
			}),
		clearAll: () =>
			transaction<void>('readwrite', (store) => {
				store.each((key, entry) => store.put(key, tombstone(entry)));
			})
	};
}

export function memoryCacheAdapter(): CacheAdapter {
	const records = new Map<string, Entry>();
	return cacheAdapter(async <T>(_mode: IDBTransactionMode, work: CacheWork<T>) => {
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

export function indexedDbAdapter(options: IndexedDbOptions): CacheAdapter {
	const factory = globalThis.indexedDB;
	if (!factory) {
		return memoryCacheAdapter();
	}
	const storeName = options.storeName ?? 'windows';
	let opening: Promise<IDBDatabase> | undefined;
	function open(version?: number): Promise<IDBDatabase> {
		return new Promise((resolve, reject) => {
			const request = factory.open(options.dbName, version);
			request.onupgradeneeded = () => {
				if (!request.result.objectStoreNames.contains(storeName)) {
					request.result.createObjectStore(storeName);
				}
			};
			request.onerror = () => reject(request.error);
			request.onsuccess = () => resolve(request.result);
		});
	}
	async function openStore(): Promise<IDBDatabase> {
		const db = await open();
		if (!db.objectStoreNames.contains(storeName)) {
			const version = db.version + 1;
			db.close();
			try {
				const updated = await open(version);
				if (updated.objectStoreNames.contains(storeName)) {
					return updated;
				}
				updated.close();
			} catch (cause) {
				if (!(cause instanceof DOMException) || cause.name !== 'VersionError') {
					throw cause;
				}
			}
			return openStore();
		}
		return db;
	}
	function database(): Promise<IDBDatabase> {
		return (opening ??= openStore()
			.then((db) => {
				db.onversionchange = () => {
					db.close();
					opening = undefined;
				};
				return db;
			})
			.catch((cause) => {
				opening = undefined;
				throw cause;
			}));
	}

	return cacheAdapter(async <T>(mode: IDBTransactionMode, work: CacheWork<T>) => {
		const db = await database();
		return new Promise<T>((resolve, reject) => {
			const tx = db.transaction(storeName, mode);
			const store = tx.objectStore(storeName);
			let result: T;
			tx.oncomplete = () => resolve(result);
			tx.onabort = () => reject(tx.error ?? syncError('Unavailable', 'Cache transaction aborted.'));
			work(
				{
					get(key, use) {
						const request = store.get(key);
						request.onsuccess = () => use(request.result as Entry | undefined);
					},
					put: (key, entry) => store.put(entry, key),
					each(use) {
						const request = store.openCursor();
						request.onsuccess = () => {
							const cursor = request.result;
							if (cursor) {
								if (isString(cursor.key)) {
									use(cursor.key, cursor.value as Entry);
								}
								cursor.continue();
							}
						};
					}
				},
				(value) => {
					result = value;
				}
			);
		});
	});
}
