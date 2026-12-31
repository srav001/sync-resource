import { Context, DateTime, Effect, Schema, SchemaGetter } from 'effect';
import { describe, expect, expectTypeOf, it } from 'vite-plus/test';

import {
	ACTOR_FEED_NAME,
	collection,
	contract,
	defineCodec,
	events,
	isCustomCodec,
	isStandardSchema,
	lens,
	standardCodecAdapter,
	value
} from '../../src/contract/index.ts';
import type {
	AnyFeed,
	ActionErr,
	ActionOut,
	CodecOf,
	CommitResult,
	EventPayloadOf,
	EventsFeedKeys,
	FeedItem,
	FeedParams,
	HasAnyOutcome,
	HasOutcome,
	OutcomeActionKeys,
	OutcomeVal,
	SnapshotContext,
	SnapshotResult,
	StandardSchemaV1,
	StringKeys,
	Tx,
	Val,
	ValueSnapshotResult,
	ValueTx,
	WindowArgs,
	Wire,
	WireSchema
} from '../../src/contract/index.ts';
import { SyncError } from '../../src/shared/index.ts';
import type { JsonValue } from '../../src/shared/index.ts';

const params = Schema.Struct({ board: Schema.String });
const item = Schema.Struct({ id: Schema.String, alternate: Schema.String, rank: Schema.Number });
const query = Schema.Struct({ min: Schema.Number });
const meta = Schema.Struct({ total: Schema.Number });
const draft = { id: 'n', alternate: 'a', rank: 4 };
const base = { params, item, key: (row: typeof item.Type) => row.id };

class Rejected extends Schema.TaggedError<Rejected>()('Rejected', { reason: Schema.String }) {}
const errorSchema = Schema.toCodecJson(Rejected);
const dated = Schema.Struct({ at: Schema.DateTimeUtcFromString });
const prefix = Context.Service<string>('test/prefix');
const needsService = Schema.String.pipe(
	Schema.decodeTo(Schema.String, {
		decode: SchemaGetter.transformEffect((text: string) => Effect.map(prefix, (service) => service + text)),
		encode: SchemaGetter.passthrough()
	})
);

describe('contract builders', () => {
	it('defines minimal and configured collections with typed actions', () => {
		const minimal = collection('notes', base);
		expect(minimal).toStrictEqual({ ...base, name: 'notes', _kind: 'collection', actions: {} });
		expect(minimal.key(draft)).toBe('n');
		expectTypeOf<FeedParams<typeof minimal>>().toEqualTypeOf<{ readonly board: string }>();
		expectTypeOf<FeedItem<typeof minimal>>().toEqualTypeOf<typeof item.Type>();
		expectTypeOf<WindowArgs<undefined>>().toEqualTypeOf<
			[options?: { readonly limit?: number; readonly after?: string }]
		>();

		const attached = { labels: collection('labels', { ...base, replay: false }) };
		const replay = { maxAgeMs: 60_000, maxBytes: 4096 };
		const notes = collection('notes', {
			...base,
			query,
			meta,
			attached,
			newKey: 'id',
			sort: (row) => [row.rank, row.id],
			match: (filter, row) => row.rank >= filter.min,
			replay,
			actions: (action) => ({
				add: action({
					input: item,
					output: Schema.String,
					error: errorSchema,
					outcome: dated,
					keys: (scope, input) => [scope.board, input.id],
					apply: (tx, input, ctx) => {
						expectTypeOf(tx).toEqualTypeOf<Tx<typeof item.Type>>();
						tx.put({ ...input, rank: ctx.now });
					}
				}),
				remove: action({ input: Schema.String, retry: 'safe', apply: (tx, id) => tx.remove(id) })
			})
		});
		expect(notes).toMatchObject({ query, meta, attached, newKey: 'id', replay });
		expect(notes.sort?.(draft)).toStrictEqual([4, 'n']);
		expect(notes.match?.({ min: 4 }, draft)).toBe(true);
		expect(notes.match?.({ min: 5 }, draft)).toBe(false);
		const attachedCopy = notes.attached;
		if (!attachedCopy) {
			throw new Error('Expected attached labels');
		}
		expect(attachedCopy.labels.replay).toBe(false);
		expect(Object.isFrozen(attachedCopy)).toBe(true);
		expect(Reflect.deleteProperty(attachedCopy, 'labels')).toBe(false);
		expect(Reflect.deleteProperty(attached, 'labels')).toBe(true);
		expect(notes.attached?.labels.replay).toBe(false);
		expect(notes.actions.add.keys?.({ board: 'b' }, draft)).toStrictEqual(['b', 'n']);
		expect(notes.actions.add.retry).toBe('unsafe');
		expect(notes.actions.remove.retry).toBe('safe');
		expect(Object.isFrozen(notes)).toBe(true);
		expect(Object.isFrozen(notes.actions)).toBe(true);
		expect(Object.isFrozen(notes.actions.add)).toBe(true);

		expectTypeOf<ActionOut<typeof notes.actions.add>>().toEqualTypeOf<string>();
		expectTypeOf<ActionErr<typeof notes.actions.add>>().toEqualTypeOf<Rejected>();
		expectTypeOf<ActionOut<typeof notes.actions.remove>>().toEqualTypeOf<void>();
		expectTypeOf<HasOutcome<typeof notes.actions.remove>>().toEqualTypeOf<false>();
		expectTypeOf<OutcomeVal<typeof notes.actions.add>>().toEqualTypeOf<Val<typeof dated>>();
		expectTypeOf<OutcomeActionKeys<typeof notes.actions>>().toEqualTypeOf<'add'>();
		expectTypeOf<HasAnyOutcome<{ notes: typeof notes }>>().toEqualTypeOf<true>();
		expectTypeOf<HasAnyOutcome<{ notes: typeof minimal }>>().toEqualTypeOf<false>();
		expectTypeOf<CommitResult<typeof notes.actions.add>>().toEqualTypeOf<{
			readonly output: string;
			readonly jobId: string;
		}>();
		expectTypeOf<CommitResult<typeof notes.actions.remove>>().toEqualTypeOf<void>();
		expectTypeOf<WindowArgs<typeof query>[0]>().toEqualTypeOf<typeof query.Type>();
		expectTypeOf<SnapshotContext<typeof params, typeof query>['query']>().toEqualTypeOf<typeof query.Type>();
		expectTypeOf<SnapshotResult<typeof item, typeof meta, typeof attached>['meta']>().toEqualTypeOf<
			typeof meta.Type | undefined
		>();
		expectTypeOf<
			NonNullable<SnapshotResult<typeof item, typeof meta, typeof attached>['attached']>['labels']
		>().toEqualTypeOf<readonly (typeof item.Type)[] | undefined>();
	});

	it('builds one-slot values with actions that never need a row key', () => {
		const settings = value('settings', {
			params,
			item,
			replay: false,
			actions: (action) => ({
				rank: action({
					input: Schema.Number,
					apply: (tx, rank) => {
						expectTypeOf(tx).toEqualTypeOf<ValueTx<typeof item.Type>>();
						const current = tx.get();
						if (current) {
							tx.patch({ rank });
						}
					}
				})
			})
		});
		let current = draft;
		settings.actions.rank.apply?.(
			{
				get: () => current,
				put: (row) => {
					current = row;
				},
				patch: (fields) => {
					current = { ...current, ...fields };
				}
			},
			9,
			{ now: 1 }
		);
		expect(current).toStrictEqual({ ...draft, rank: 9 });
		expect(settings).toMatchObject({ _kind: 'value', name: 'settings', params, item, replay: false });
		expect(value('empty', { params, item }).actions).toStrictEqual({});
		expectTypeOf<ValueSnapshotResult<typeof item>['item']>().toEqualTypeOf<typeof item.Type>();
	});

	it('projects lenses by picking fields or mapping to a target schema', () => {
		const notes = collection('notes', { ...base, query });
		const fields: ['id', 'rank'] = ['id', 'rank'];
		const picked = lens('picked', {
			from: notes,
			params,
			where: { min: 3 },
			pick: fields,
			globallyUniqueKeys: true
		});
		fields.reverse();
		expect(picked).toMatchObject({
			_kind: 'lens',
			from: notes,
			where: { min: 3 },
			pick: ['id', 'rank'],
			globallyUniqueKeys: true
		});
		expect(Object.isFrozen(picked.pick)).toBe(true);
		expectTypeOf<FeedItem<typeof picked>>().toEqualTypeOf<Pick<typeof item.Type, 'id' | 'rank'>>();
		const target = Schema.Struct({ label: Schema.String });
		const mapped = lens('mapped', { from: notes, params, item: target, map: (row) => ({ label: row.id }) });
		expect(mapped.item).toBe(target);
		expect(mapped.map(draft)).toStrictEqual({ label: 'n' });
		expectTypeOf<FeedItem<typeof mapped>>().toEqualTypeOf<typeof target.Type>();
		expect(() => lens('empty', { from: notes, params, pick: [] })).toThrow(
			expect.objectContaining({
				_tag: 'Protocol',
				message: 'Lens "empty" must pick at least one field'
			})
		);
	});

	it('defines live-only events and indexes all feeds by wire name', () => {
		const notes = collection('notes-v3', base);
		const settings = value('Settings_3', { params, item });
		const projection = lens('titles', { from: notes, params, pick: ['id'] });
		const notices = events('notices', { params, event: dated });
		const feeds = { notes, settings, projection, notices };
		const definition = contract(feeds, { version: 'manual' });
		expect(notices).toStrictEqual({ name: 'notices', _kind: 'events', params, event: dated });
		expect(definition).toMatchObject({ _kind: 'contract', version: 'manual' });
		expect(definition.feeds).toStrictEqual(feeds);
		expect(definition.feeds).not.toBe(feeds);
		const index = definition.feedByName;
		const entries = [
			['notes-v3', { key: 'notes', feed: notes }],
			['Settings_3', { key: 'settings', feed: settings }],
			['titles', { key: 'projection', feed: projection }],
			['notices', { key: 'notices', feed: notices }]
		] as const;
		for (const [name, { feed }] of entries) {
			expect(index.get(name)?.feed).toBe(feed);
		}
		expect(Object.isFrozen(index)).toBe(true);
		expect(index.size).toBe(4);
		expect(index.has(notes.name)).toBe(true);
		expect([...index.keys()]).toEqual(entries.map(([name]) => name));
		expect([...index.values()]).toStrictEqual(entries.map(([, entry]) => entry));
		expect([...index.entries()]).toStrictEqual(entries);
		expect([...index]).toStrictEqual(entries);
		const visited: [string, NonNullable<ReturnType<typeof index.get>>][] = [];
		index.forEach((entry, name, map) => {
			expect(map).toBe(index);
			expect(entry).toBe(index.get(name));
			visited.push([name, entry]);
		});
		expect(visited).toStrictEqual(entries);
		expect('set' in index).toBe(false);
		expect('delete' in index).toBe(false);
		expect('clear' in index).toBe(false);
		expect(contract(feeds).version).not.toBe(contract({ notes, settings, projection }).version);
		const mapped = lens('titles', {
			from: notes,
			params,
			item: Schema.String,
			map: (row) => row.id
		});
		expect(contract({ ...feeds, projection: mapped }).version).not.toBe(contract(feeds).version);
		expectTypeOf<EventsFeedKeys<typeof feeds>>().toEqualTypeOf<'notices'>();
		expectTypeOf<EventPayloadOf<typeof notices>>().toEqualTypeOf<typeof dated.Type>();
	});

	it('hashes feed, action and pick descriptors independent of their declaration order', () => {
		const notes = collection('notes', {
			...base,
			actions: (action) => ({
				first: action({ input: item }),
				second: action({ input: item, retry: 'safe' })
			})
		});
		const reordered = collection('notes', {
			...base,
			actions: (action) => ({
				second: action({ input: item, retry: 'safe' }),
				first: action({ input: item })
			})
		});
		const projection = lens('summary', { params, from: notes, pick: ['id', 'rank'] });
		const original = contract({ notes, projection }).version;
		expect(original).toMatch(/^[0-9a-f]{8}$/u);
		expect(
			contract({
				projection: lens('summary', { params, from: reordered, pick: ['rank', 'id'] }),
				notes: reordered
			}).version
		).toBe(original);
		expect(
			contract({ notes, projection: lens('summary', { params, from: notes, pick: ['id'] }) }).version
		).not.toBe(original);

		expect(
			contract({
				notes,
				projection: lens('summary', {
					params,
					from: notes,
					pick: ['id', 'rank'],
					globallyUniqueKeys: true
				})
			}).version
		).not.toBe(original);

		const attachment = collection('tags', base);
		const otherAttachment = collection('labels', base);
		const version = (notes: AnyFeed) => contract({ notes }).version;
		const withoutOptions = version(collection('notes', base));
		expect(version(collection('notes', { ...base, query }))).not.toBe(withoutOptions);
		expect(version(collection('notes', { ...base, meta }))).not.toBe(withoutOptions);
		expect(version(collection('notes', { ...base, attached: { tags: attachment } }))).not.toBe(withoutOptions);
		expect(version(collection('notes', { ...base, attached: { related: attachment } }))).not.toBe(
			version(collection('notes', { ...base, attached: { related: otherAttachment } }))
		);

		const makeVersion = (source: typeof base | (typeof base & { newKey: 'id' | 'alternate' })) =>
			contract({ notes: collection('notes', source) }).version;
		expect(makeVersion(base)).not.toBe(makeVersion({ ...base, newKey: 'id' }));
		expect(makeVersion({ ...base, newKey: 'id' })).not.toBe(makeVersion({ ...base, newKey: 'alternate' }));

		const actionVersion = (name: string, retry: 'safe' | 'unsafe', withOutcome: boolean) =>
			contract({
				settings: value('settings', {
					params,
					item,
					actions: (action) => ({
						[name]: withOutcome
							? action({ input: item, retry, outcome: dated })
							: action({ input: item, retry })
					})
				})
			}).version;
		const baseline = actionVersion('save', 'unsafe', false);
		expect(actionVersion('replace', 'unsafe', false)).not.toBe(baseline);
		expect(actionVersion('save', 'safe', false)).not.toBe(baseline);
		expect(actionVersion('save', 'unsafe', true)).not.toBe(baseline);
	});

	it('rejects reserved names, invalid names, duplicates and unregistered lens sources', () => {
		expect(ACTOR_FEED_NAME).toBe('$actor');
		for (const name of [
			ACTOR_FEED_NAME,
			'$client',
			'stream',
			'control',
			'',
			'two words',
			'notes.v3',
			'notes/old'
		]) {
			expect(() => events(name, { params, event: item })).toThrow(
				expect.objectContaining({
					_tag: 'Protocol',
					message: `Invalid feed name "${name}"`
				})
			);
		}
		const notes = collection('notes', base);
		expect(() => contract({ $client: notes })).toThrow('Invalid feed key "$client"');
		expect(() => contract({ [Symbol('notes')]: notes })).toThrow('Invalid feed key');
		for (const name of ['.', '..', 'a/b']) {
			expect(() =>
				value('settings', {
					params,
					item,
					actions: (action) => ({ [name]: action({ input: item }) })
				})
			).toThrow(`Invalid action name "${name}"`);
		}
		const other = collection('notes', base);
		const projection = lens('summary', { from: notes, params, pick: ['id'] });
		expect(() => contract({ notes, other })).toThrow('Duplicate feed name "notes"');
		const unregistered: Record<string, AnyFeed>[] = [{ projection }, { projection, other }];
		for (const feeds of unregistered) {
			expect(() => contract(feeds)).toThrow('refers to an unregistered source "notes"');
		}
	});
});

function standard<W, T = W>(validate: StandardSchemaV1<W, T>['~standard']['validate']): StandardSchemaV1<W, T> {
	return { '~standard': { version: 1, vendor: 'contract tests', validate } };
}

describe('codec adapters', () => {
	it('compiles custom synchronous and asynchronous codecs', async () => {
		const spec = { decode: (wire: string) => wire.length, encode: (length: number) => 'x'.repeat(length) };
		const sync = defineCodec(spec);
		const asyncCodec = defineCodec({
			decode: (wire: string) => Promise.resolve(spec.decode(wire)),
			encode: (length: number) => Promise.resolve(spec.encode(length))
		});
		expectTypeOf<Wire<typeof sync>>().toEqualTypeOf<string>();
		expectTypeOf<Val<typeof sync>>().toEqualTypeOf<number>();
		expect(isCustomCodec(sync)).toBe(true);
		expect(isCustomCodec({ ...sync, encode: null })).toBe(false);
		expect(isCustomCodec({ ...sync, decode: null })).toBe(false);
		expect(isCustomCodec(spec)).toBe(false);
		expect(isCustomCodec(null)).toBe(false);
		const compiled = standardCodecAdapter.compile(sync);
		expect(compiled.decode('abc')).toBe(3);
		expect(compiled.encode(3)).toBe('xxx');
		const compiledAsync = standardCodecAdapter.compile(asyncCodec);
		await expect(compiledAsync.decode('abc')).resolves.toBe(3);
		await expect(compiledAsync.encode(3)).resolves.toBe('xxx');
	});

	it('validates identity Standard Schemas synchronously and asynchronously', async () => {
		const input = { ids: ['n'], active: true };
		const identity = (wire: JsonValue) => ({ value: wire });
		const schema = standard<JsonValue>(identity);
		const sync = standardCodecAdapter.compile(schema);
		expect(isStandardSchema(schema)).toBe(true);
		expect(sync.decode(input)).toBe(input);
		expect(sync.encode(input)).toBe(input);
		const asyncCodec = standardCodecAdapter.compile(
			standard<JsonValue>((wire) =>
				Promise.resolve({ value: typeof wire === 'object' && wire !== null ? structuredClone(wire) : wire })
			)
		);
		await expect(asyncCodec.decode(input)).resolves.toStrictEqual(input);
		await expect(asyncCodec.encode(input)).resolves.toBe(input);
	});

	it('rejects invalid schemas and validation results on sync and async paths', async () => {
		const schemas: unknown[] = [null, {}, { '~standard': [] }];
		for (const override of [{ version: 2 }, { vendor: null }, { validate: null }]) {
			schemas.push({
				'~standard': { version: 1, vendor: 'test', validate: () => ({ value: null }), ...override }
			});
		}
		for (const schema of schemas) {
			expect(isStandardSchema(schema)).toBe(false);
			expect(() => standardCodecAdapter.compile(schema)).toThrow(expect.objectContaining({ _tag: 'Protocol' }));
		}
		const sync = standardCodecAdapter.compile(
			standard<string>(() => ({ issues: [{ message: 'first' }, { message: 'second' }] }))
		);
		for (const run of [sync.decode, sync.encode]) {
			expect(() => run('invalid')).toThrow(
				expect.objectContaining({ _tag: 'Validation', message: 'first; second' })
			);
		}
		const asyncCodec = standardCodecAdapter.compile(standard<string>(() => Promise.resolve({ issues: [] })));
		for (const run of [asyncCodec.decode, asyncCodec.encode]) {
			await expect(run('invalid')).rejects.toMatchObject({
				_tag: 'Validation',
				message: 'Schema validation failed'
			});
		}

		// @ts-expect-error Exercise a validator that violates the external Standard Schema contract.
		const invalid = standard<string>(() => ({}));
		const codec = standardCodecAdapter.compile(invalid);
		expect(() => codec.decode('value')).toThrow('Invalid Standard Schema result');
		// @ts-expect-error Exercise a validator that violates the external Standard Schema contract.
		const asyncSchema = standard<string, string>(() => Promise.resolve({ issues: [null] }));
		await expect(standardCodecAdapter.compile(asyncSchema).encode('value')).rejects.toThrow(
			'Invalid Standard Schema result'
		);
	});

	it('allows transforms on decode but requires an explicit encoder for transformed values', async () => {
		const transform = (wire: JsonValue) => ({ value: typeof wire === 'string' ? wire.toUpperCase() : '' });
		const sync = standardCodecAdapter.compile(standard<string>(transform));
		expect(sync.decode('note')).toBe('NOTE');
		const failure = {
			_tag: 'Validation',
			message: 'Standard Schema transforms require an explicit encoder via defineCodec()'
		};
		expect(() => sync.encode('note')).toThrow(expect.objectContaining(failure));
		const asyncCodec = standardCodecAdapter.compile(standard<string>((wire) => Promise.resolve(transform(wire))));
		await expect(asyncCodec.encode('note')).rejects.toMatchObject(failure);
		const nonPlain = {};
		Object.setPrototypeOf(nonPlain, Date.prototype);
		const classOutput = standardCodecAdapter.compile(standard<JsonValue>(() => ({ value: nonPlain })));
		expect(() => classOutput.encode({})).toThrow(expect.objectContaining(failure));
		const mutable = { n: 1 };
		const mutate = standardCodecAdapter.compile(
			standard<JsonValue>(() => {
				mutable.n++;
				return { value: mutable };
			})
		);
		expect(() => mutate.encode(mutable)).toThrow(expect.objectContaining(failure));
	});

	it('rejects non-JSON output values before validation', () => {
		const codec = standardCodecAdapter.compile(
			standard<string, Date>(() => {
				throw new Error('must not validate non-JSON output');
			})
		);
		expect(() => codec.encode(new Date(0))).toThrow(
			expect.objectContaining({
				_tag: 'Validation',
				message: 'Standard Schema output must be JSON-compatible; use defineCodec() to encode it'
			})
		);
		const json = standardCodecAdapter.compile(standard<JsonValue>((value) => ({ value })));
		expect(() => json.encode([Infinity])).toThrow(SyncError);
	});
});

describe('Effect Schema compatibility', () => {
	it('preserves JSON wire and decoded types for UTC dates and tagged errors', () => {
		expectTypeOf<CodecOf<typeof dated>>().toEqualTypeOf<{
			readonly wire: { readonly at: string };
			readonly value: { readonly at: DateTime.Utc };
		}>();
		expectTypeOf<Wire<typeof errorSchema>>().toEqualTypeOf<Schema.Json>();
		expectTypeOf<Val<typeof errorSchema>>().toEqualTypeOf<Rejected>();
		const feed = value('dated', {
			params,
			item: dated,
			actions: (action) => ({
				save: action({ input: dated, error: errorSchema })
			})
		});
		const wire = { at: '2025-01-02T03:04:05.000Z' };
		const decoded = Schema.decodeUnknownSync(feed.item)(wire);
		expect(DateTime.formatIso(decoded.at)).toBe(wire.at);
		expect(Schema.encodeSync(feed.item)(decoded)).toStrictEqual(wire);
		const errorWire = { _tag: 'Rejected', reason: 'closed' } as const;
		const decodedError = Schema.decodeUnknownSync(errorSchema)(errorWire);
		expect(decodedError).toBeInstanceOf(Rejected);
		expect(Schema.encodeSync(errorSchema)(decodedError)).toStrictEqual(errorWire);
	});

	it('rejects service-dependent codecs and invalid feed declarations at compile time', () => {
		expectTypeOf<typeof needsService.DecodingServices>().toEqualTypeOf<typeof prefix.Identifier>();
		expectTypeOf<CodecOf<typeof needsService>>().toEqualTypeOf<never>();
		expectTypeOf<WireSchema<typeof needsService>>().toEqualTypeOf<never>();
		expectTypeOf<WireSchema<typeof needsService | typeof params>>().toEqualTypeOf<never>();
		expectTypeOf<WireSchema<typeof item | typeof params>>().toEqualTypeOf<typeof item | typeof params>();
		expectTypeOf<WireSchema<never>>().toEqualTypeOf<never>();
		const key = Symbol('key');
		expectTypeOf<StringKeys<{ id: string; missing: never; [key]: string; 0: string }>>().toEqualTypeOf<'id'>();
		const rejectedDeclarations = () => {
			// @ts-expect-error Custom wire values must be JSON.
			defineCodec({ decode: (wire: bigint) => wire, encode: (value: bigint) => value });
			// @ts-expect-error Decoding requires an Effect service.
			value('service', { params, item: needsService });
			// @ts-expect-error A generated key must belong to a string field.
			collection('numeric-key', { ...base, newKey: 'rank' });
			const notes = collection('notes', base);
			// @ts-expect-error The source row has no missing field.
			lens('invalid-pick', { params, from: notes, pick: ['missing'] });
			// @ts-expect-error Action input is required.
			value('invalid-action', { params, item, actions: (action) => ({ save: action({ retry: 'safe' }) }) });
		};
		expectTypeOf(rejectedDeclarations).toEqualTypeOf<() => void>();
	});
});
