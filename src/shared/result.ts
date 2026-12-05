import type { SyncError } from './errors.ts';

export interface SyncOk<T> {
	readonly ok: true;
	readonly value: T;
}

export interface SyncErr<E> {
	readonly ok: false;
	readonly error: E;
}

export type SyncResult<T, E = SyncError> = SyncOk<T> | SyncErr<E>;

export function ok<T>(value: T): SyncOk<T> {
	return { ok: true, value };
}

export function err<E>(error: E): SyncErr<E> {
	return { ok: false, error };
}
