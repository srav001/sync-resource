import { isBoolean, isNumber, isJsonObject, isJsonValue, isString } from './stableJson.ts';
import type { JsonValue } from './stableJson.ts';

const errorDefaults = {
	Forbidden: { status: 403, retryable: false },
	NotFound: { status: 404, retryable: false },
	Conflict: { status: 409, retryable: false },
	Revoked: { status: 403, retryable: false },
	OutcomeUnknown: { status: 503, retryable: false },
	Validation: { status: 400, retryable: false },
	Unauthorized: { status: 401, retryable: false },
	RateLimited: { status: 429, retryable: true },
	Transport: { status: 502, retryable: true },
	Protocol: { status: 400, retryable: false },
	Unavailable: { status: 503, retryable: true },
	Cancelled: { status: 499, retryable: false }
};

export type SyncErrorTag = keyof typeof errorDefaults;

export interface SyncWireError {
	readonly _tag: SyncErrorTag;
	readonly message: string;
	readonly retryable: boolean;
	readonly status: number;
	readonly details?: JsonValue;
}

export interface SyncErrorOptions {
	readonly retryable?: boolean;
	readonly status?: number;
	readonly details?: JsonValue;
	readonly cause?: unknown;
}

export function syncErrorStatus(tag: SyncErrorTag): number {
	return errorDefaults[tag].status;
}

export function syncErrorDefaultRetryable(tag: SyncErrorTag): boolean {
	return errorDefaults[tag].retryable;
}

function isErrorStatus(value: unknown): value is number {
	return isNumber(value) && Number.isSafeInteger(value) && value >= 400 && value <= 599;
}

export class SyncError extends Error {
	readonly _tag: SyncErrorTag;
	readonly retryable: boolean;
	readonly status: number;
	readonly details?: JsonValue;

	constructor(tag: SyncErrorTag, message: string, options?: SyncErrorOptions) {
		super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
		this.name = 'SyncError';
		this._tag = tag;
		this.retryable = options?.retryable ?? syncErrorDefaultRetryable(tag);
		const { status = syncErrorStatus(tag) } = options ?? {};
		if (!isErrorStatus(status)) {
			throw new RangeError('HTTP error status must be an integer between 400 and 599.');
		}
		this.status = status;
		this.details = options?.details;
	}

	toWire(): SyncWireError {
		const { _tag, message, retryable, status, details } = this;
		return Object.assign({ _tag, message, retryable, status }, details === undefined ? undefined : { details });
	}
}

export function syncError(tag: SyncErrorTag, message: string, options?: SyncErrorOptions): SyncError {
	return new SyncError(tag, message, options);
}

export function isSyncError(value: unknown): value is SyncError {
	return value instanceof SyncError;
}

export function isSyncWireError(value: unknown): value is SyncWireError {
	return (
		isJsonObject(value) &&
		isString(value._tag) &&
		Object.hasOwn(errorDefaults, value._tag) &&
		isString(value.message) &&
		isBoolean(value.retryable) &&
		isErrorStatus(value.status) &&
		(value.details === undefined || isJsonValue(value.details))
	);
}

export function fromWireError(wire: SyncWireError): SyncError {
	const { _tag, message, retryable, status, details } = wire;
	return syncError(_tag, message, { retryable, status, details });
}

export function normalizeSyncError(cause: unknown, fallbackTag: SyncErrorTag = 'Transport'): SyncError {
	if (isSyncError(cause)) {
		return cause;
	}
	if (isSyncWireError(cause)) {
		return fromWireError(cause);
	}
	const message = cause instanceof Error ? cause.message : isString(cause) ? cause : 'Synchronization failed.';
	return syncError(fallbackTag, message, { cause });
}
