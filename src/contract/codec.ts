import { isJsonObject, syncError } from '../shared/index.ts';
import type { JsonValue } from '../shared/index.ts';
import { canonicalJson } from '../shared/stableJson.ts';
import type { AnyActionSpec } from './define.ts';

export interface StandardSchemaIssue {
	readonly message: string;
	readonly path?: readonly (PropertyKey | { readonly key: PropertyKey })[];
}

export type StandardSchemaResult<Output> =
	| { readonly value: Output; readonly issues?: undefined }
	| { readonly issues: readonly StandardSchemaIssue[] };

export interface StandardSchemaV1<Input = JsonValue, Output = Input> {
	readonly '~standard': {
		readonly version: 1;
		readonly vendor: string;
		readonly validate: (value: JsonValue) => StandardSchemaResult<Output> | Promise<StandardSchemaResult<Output>>;
		readonly types?: { readonly input: Input; readonly output: Output } | undefined;
	};
}

export interface EffectSchemaLike<T, W, RD = never, RE = never> {
	readonly Type: T;
	readonly Encoded: W;
	readonly DecodingServices: RD;
	readonly EncodingServices: RE;
}

export interface CustomCodec<W extends JsonValue = JsonValue, T = W> extends EffectSchemaLike<T, W> {
	readonly _codec: 'custom';
	readonly decode: (wire: W) => T | Promise<T>;
	readonly encode: (value: T) => W | Promise<W>;
}

export function defineCodec<W extends JsonValue, T = W>(spec: {
	readonly decode: (wire: W) => T | Promise<T>;
	readonly encode: (value: T) => W | Promise<W>;
}): CustomCodec<W, T> {
	// SAFETY: The literal supplies decode, encode and the 'custom' tag; the cast supplies the type-only members of EffectSchemaLike.
	return { decode: spec.decode, encode: spec.encode, _codec: 'custom' } as CustomCodec<W, T>;
}

export type CodecOf<S> =
	S extends EffectSchemaLike<infer T, infer W, infer RD, infer RE>
		? [RD | RE] extends [never]
			? { readonly value: T; readonly wire: W }
			: never
		: S extends StandardSchemaV1<infer W, infer T>
			? { readonly value: T; readonly wire: W }
			: never;

export type WireSchema<S> = [S] extends [never]
	? never
	: (S extends unknown ? ([CodecOf<S>] extends [never] ? false : true) : never) extends true
		? S
		: never;
export type Val<S> = CodecOf<S>['value'];
export type Wire<S> = CodecOf<S>['wire'];
export type StringKeys<T> = {
	[K in Extract<keyof T, string>]-?: [T[K]] extends [never] ? never : T[K] extends string ? K : never;
}[Extract<keyof T, string>];
export type IsMissing<T> = [Exclude<T, undefined>] extends [never] ? true : false;

export interface RuntimeCodec<W = JsonValue, T = JsonValue> {
	readonly decode: (wire: JsonValue) => T | Promise<T>;
	readonly encode: (value: T) => W | Promise<W>;
}

export interface CodecAdapter {
	readonly compile: <S>(schema: S) => RuntimeCodec<Wire<S>, Val<S>>;
}

export function isCustomCodec(value: unknown): value is CustomCodec<JsonValue, JsonValue> {
	return (
		isJsonObject(value) &&
		value._codec === 'custom' &&
		typeof value.decode === 'function' &&
		typeof value.encode === 'function'
	);
}

export function isStandardSchema(value: unknown): value is StandardSchemaV1<JsonValue, JsonValue> {
	if (!isJsonObject(value)) {
		return false;
	}
	const standard = value['~standard'];
	return (
		isJsonObject(standard) &&
		standard.version === 1 &&
		typeof standard.vendor === 'string' &&
		typeof standard.validate === 'function'
	);
}

function isIssue(value: unknown): value is StandardSchemaIssue {
	return isJsonObject(value) && typeof value.message === 'string';
}

function validatedValue(result: StandardSchemaResult<JsonValue>): JsonValue {
	if (isJsonObject(result)) {
		const { issues } = result;
		if (issues === undefined && Object.hasOwn(result, 'value') && 'value' in result) {
			return result.value;
		}
		if (Array.isArray(issues) && issues.every(isIssue)) {
			let message = issues[0]?.message ?? '';
			for (let i = 1; i < issues.length; i++) {
				message += `; ${issues[i]!.message}`;
			}
			throw syncError('Validation', message || 'Schema validation failed');
		}
	}
	throw syncError('Validation', 'Invalid Standard Schema result');
}

function isAsyncResult(
	result: StandardSchemaResult<JsonValue> | Promise<StandardSchemaResult<JsonValue>>
): result is Promise<StandardSchemaResult<JsonValue>> {
	return isJsonObject(result) && 'then' in result && typeof result.then === 'function';
}

export const standardCodecAdapter: CodecAdapter = {
	compile<S>(schema: S): RuntimeCodec<Wire<S>, Val<S>> {
		if (isCustomCodec(schema)) {
			// SAFETY: isCustomCodec narrowed schema to a CustomCodec, so its decode and encode are this S's codec functions.
			return { decode: schema.decode, encode: schema.encode } as RuntimeCodec<Wire<S>, Val<S>>;
		}
		if (isStandardSchema(schema)) {
			const standard = schema['~standard'];
			function validate(wire: JsonValue, accept: (validated: JsonValue) => JsonValue = (value) => value) {
				const result = standard.validate(wire);
				const finish = (validated: StandardSchemaResult<JsonValue>) => accept(validatedValue(validated));
				return isAsyncResult(result) ? Promise.resolve(result).then(finish) : finish(result);
			}
			const codec: RuntimeCodec = {
				decode: (wire) => validate(wire),
				encode(value) {
					const before = canonicalJson(value);
					if (before === undefined) {
						throw syncError(
							'Validation',
							'Standard Schema output must be JSON-compatible; use defineCodec() to encode it'
						);
					}
					return validate(JSON.parse(before), (validated) => {
						if (
							canonicalJson(validated) !== before ||
							(validated !== value && canonicalJson(value) !== before)
						) {
							throw syncError(
								'Validation',
								'Standard Schema transforms require an explicit encoder via defineCodec()'
							);
						}
						return value;
					});
				}
			};
			// SAFETY: codec validates with schema's Standard Schema, so wire values are JSON and decoded values are S's output.
			return codec as RuntimeCodec<Wire<S>, Val<S>>;
		}
		throw syncError(
			'Protocol',
			'Unsupported schema; use Standard Schema v1, defineCodec(), or the Effect codec adapter'
		);
	}
};

export function createCodecCache(
	adapter: CodecAdapter
): (schema: AnyActionSpec['input']) => RuntimeCodec<JsonValue, unknown> {
	const cache = new WeakMap<object, RuntimeCodec<JsonValue, unknown>>();
	return (schema) => {
		let codec = cache.get(schema);
		if (!codec) {
			// SAFETY: Contract lookups pair every erased value with its own codec.
			codec = adapter.compile(schema as EffectSchemaLike<unknown, JsonValue>);
			cache.set(schema, codec);
		}
		return codec;
	};
}
