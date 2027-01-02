export type JsonPrimitive = string | number | boolean | null;
export type JsonArray = readonly JsonValue[];
export type JsonObject = { readonly [key: string]: JsonValue };
export type JsonValue = JsonPrimitive | JsonArray | JsonObject;

export function isString(value: unknown): value is string {
	return typeof value === 'string';
}

export function isNumber(value: unknown): value is number {
	return typeof value === 'number';
}

export function isFiniteNumber(value: unknown): value is number {
	return isNumber(value) && Number.isFinite(value);
}

export function isBoolean(value: unknown): value is boolean {
	return typeof value === 'boolean';
}

export function isJsonObject(value: unknown): value is JsonObject {
	return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isArray(value: unknown): value is readonly unknown[] {
	return Array.isArray(value);
}

function isJsonPrimitive(value: unknown): value is JsonPrimitive {
	return value === null || isString(value) || isBoolean(value) || isFiniteNumber(value);
}

function isCallable(value: unknown): value is (...args: never[]) => unknown {
	return typeof value === 'function';
}

export function hasInvalidToJson(value: JsonObject | readonly unknown[]): boolean {
	if (!Object.hasOwn(value, 'toJSON')) {
		return false;
	}
	const toJSON = Object.getOwnPropertyDescriptor(value, 'toJSON');
	return Boolean(toJSON && (!Object.hasOwn(toJSON, 'value') || isCallable(toJSON.value)));
}

function checkJson(value: unknown, ancestors: Set<object>, emit?: (chunk: string) => void): value is JsonValue {
	if (ancestors.size > 128) {
		return false;
	}
	if (isJsonPrimitive(value)) {
		emit?.(JSON.stringify(value));
		return true;
	}
	const array = isArray(value);
	if ((!array && !isJsonObject(value)) || ancestors.has(value)) {
		return false;
	}
	const prototype: unknown = Object.getPrototypeOf(value);
	if (
		(array ? prototype !== Array.prototype : prototype !== Object.prototype && prototype !== null) ||
		hasInvalidToJson(value)
	) {
		return false;
	}
	ancestors.add(value);
	emit?.(array ? '[' : '{');
	const keys = array ? undefined : Object.keys(value);
	if (emit && keys && keys.length > 1) {
		keys.sort();
	}
	for (let index = 0, length = array ? value.length : keys!.length; index < length; index++) {
		const key = keys?.[index] ?? index;
		const entry = Object.getOwnPropertyDescriptor(value, key);
		if (!entry || !Object.hasOwn(entry, 'value')) {
			return false;
		}
		if (emit) {
			if (index > 0) {
				emit(',');
			}
			if (keys) {
				emit(JSON.stringify(key));
				emit(':');
			}
		}
		if (!checkJson(entry.value, ancestors, emit)) {
			return false;
		}
	}
	emit?.(array ? ']' : '}');
	ancestors.delete(value);
	return true;
}

export function isJsonValue(value: unknown): value is JsonValue {
	return checkJson(value, new Set());
}

export function canonicalJson(value: JsonValue): string | undefined {
	const output: string[] = [];
	return checkJson(value, new Set(), (chunk) => output.push(chunk)) ? output.join('') : undefined;
}

export function stableJson(value: JsonValue): string {
	const json = canonicalJson(value);
	if (json === undefined) {
		throw new TypeError('Expected a plain JSON value with at most 128 levels of nesting.');
	}
	return json;
}

export function createJsonHasher() {
	let h1 = 0x811c9dc5;
	let h2 = 0x9e3779b9;
	let len = 0;
	const ancestors = new Set<object>();
	const write = (chunk: string): void => {
		len += chunk.length;
		for (let i = 0; i < chunk.length; i++) {
			const c = chunk.charCodeAt(i);
			h1 = Math.imul(h1 ^ c, 0x01000193);
			const m = Math.imul(h2 ^ c, 0x85ebca6b);
			h2 = (m << 13) | (m >>> 19);
		}
	};
	return {
		write,
		json(value: JsonValue): void {
			if (!checkJson(value, ancestors, write)) {
				throw new TypeError('Expected a plain JSON value with at most 128 levels of nesting.');
			}
			write('\0');
		},
		opt(value: JsonValue | undefined): void {
			if (value === undefined) {
				write('\x01');
			} else {
				write('\x02');
				if (!checkJson(value, ancestors, write)) {
					throw new TypeError('Expected a plain JSON value with at most 128 levels of nesting.');
				}
				write('\0');
			}
		},
		digest(): string {
			return `${len}\0${(h1 >>> 0).toString(36)}_${(h2 >>> 0).toString(36)}`;
		}
	};
}

export type SortKey = readonly (string | number)[];

export interface SortRange {
	readonly from?: SortKey;
	readonly to?: SortKey;
	readonly fromInclusive?: boolean;
	readonly toInclusive?: boolean;
}

function validateSortKey(key: SortKey): void {
	for (let index = 0; index < key.length; index++) {
		const part = key[index];
		if (!isString(part) && !isFiniteNumber(part)) {
			throw new RangeError('Sort keys must contain only strings and finite numbers.');
		}
	}
}

export function compareSortKeys(a: SortKey, b: SortKey): number {
	validateSortKey(a);
	validateSortKey(b);
	const length = Math.min(a.length, b.length);
	for (let i = 0; i < length; i++) {
		const left = a[i]!;
		const right = b[i]!;
		const leftIsNumber = isNumber(left);
		if (leftIsNumber !== isNumber(right)) {
			return leftIsNumber ? -1 : 1;
		}
		if (left < right) {
			return -1;
		}
		if (left > right) {
			return 1;
		}
	}
	return Math.sign(a.length - b.length);
}

export function inRange(key: SortKey, range: SortRange): boolean {
	if (range.from !== undefined && compareSortKeys(key, range.from) < (range.fromInclusive === false ? 1 : 0)) {
		return false;
	}
	return range.to === undefined || compareSortKeys(key, range.to) <= (range.toInclusive === false ? -1 : 0);
}

const textEncoder = new TextEncoder();

export function encodeUtf8(text: string): Uint8Array {
	return textEncoder.encode(text);
}

export function fnv1aHash(input: string): string {
	let hash = 0x811c9dc5;
	for (const byte of encodeUtf8(input)) {
		hash = Math.imul(hash ^ byte, 0x01000193);
	}
	return (hash >>> 0).toString(16).padStart(8, '0');
}

function formsSurrogatePair(high: number, low: number): boolean {
	return high >= 0xd800 && high <= 0xdbff && low >= 0xdc00 && low <= 0xdfff;
}

export function byteLengthUtf8(text: string): number {
	let bytes = text.length;
	for (let i = 0; i < text.length; i++) {
		const unit = text.charCodeAt(i);
		if (unit < 0x80) {
			continue;
		}
		if (unit < 0x800) {
			bytes++;
		} else {
			bytes += 2;
			if (formsSurrogatePair(unit, text.charCodeAt(i + 1))) {
				i++;
			}
		}
	}
	return bytes;
}

export function appendedUtf8Bytes(previous: string, suffix: string): number {
	// EDGE_CASE: Joining two unpaired surrogates replaces two three-byte units with one four-byte code point.
	return (
		byteLengthUtf8(suffix) -
		(formsSurrogatePair(previous.charCodeAt(previous.length - 1), suffix.charCodeAt(0)) ? 2 : 0)
	);
}

export function setJsonProp<V>(target: Record<string, V>, key: string, value: V): void {
	// EDGE_CASE: Keep a "__proto__" key as an own property.
	if (key === '__proto__') {
		Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
	} else {
		target[key] = value;
	}
}

export function makeScopeKey(feedName: string, params: JsonValue): string {
	return `${feedName}\0${stableJson(params)}`;
}

export function tabPrefix(id: string): string {
	const separator = id.indexOf('.');
	return separator < 0 ? id : id.slice(0, separator);
}
