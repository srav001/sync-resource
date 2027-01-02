import { Cause, Effect, Exit, Fiber, Schema } from 'effect';

import type { EffectSchemaLike, RuntimeCodec } from '../contract/codec.ts';
import type { JsonValue, SyncError } from './index.ts';

type ServiceFreeSchema = Schema.Top & EffectSchemaLike<unknown, unknown>;
type JsonCodec = Schema.toCodecJson<ServiceFreeSchema>;

export interface CompiledEffectCodec {
	readonly decode: ReturnType<typeof Schema.decodeUnknownEffect<JsonCodec>>;
	readonly encode: ReturnType<typeof Schema.encodeEffect<JsonCodec>>;
	readonly runtime: RuntimeCodec<JsonValue, unknown>;
}

export function unwrapSchemaExit<A>(
	exit: Exit.Exit<A, Schema.SchemaError>,
	mapError: (cause: unknown) => SyncError
): A {
	if (Exit.isSuccess(exit)) {
		return exit.value;
	}
	throw mapError(Cause.squash(exit.cause));
}

export function runSchema<A>(
	effect: Effect.Effect<A, Schema.SchemaError>,
	mapError: (cause: unknown) => SyncError
): A | Promise<A> {
	const fiber = Effect.runFork(effect);
	const polled = fiber.pollUnsafe();
	if (polled) {
		return unwrapSchemaExit(polled, mapError);
	}
	return Effect.runPromiseExit(Fiber.join(fiber)).then((exit) => unwrapSchemaExit(exit, mapError));
}

export function createEffectJsonCodecCache(mapError: (cause: unknown) => SyncError) {
	const cache = new WeakMap<Schema.Top, CompiledEffectCodec>();
	return (schema: Schema.Top): CompiledEffectCodec => {
		let codec = cache.get(schema);
		if (!codec) {
			// SAFETY: Contract schemas are constrained to codecs that require no services.
			const json = Schema.toCodecJson(schema as ServiceFreeSchema);
			const decode = Schema.decodeUnknownEffect(json);
			const encode = Schema.encodeEffect(json);
			codec = {
				decode,
				encode,
				runtime: {
					decode: (wire) => runSchema(decode(wire), mapError),
					encode: (value) => runSchema(encode(value), mapError)
				}
			};
			cache.set(schema, codec);
		}
		return codec;
	};
}
