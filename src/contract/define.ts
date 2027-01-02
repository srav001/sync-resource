import { fnv1aHash, isString, stableJson, syncError } from '../shared/index.ts';
import type { SortKey, SortRange } from '../shared/index.ts';
import type { IsMissing, Val, WireSchema } from './codec.ts';

export const ACTOR_FEED_NAME = '$actor' as const;

export interface Tx<Item> {
	get(id: string): Item | undefined;
	put(row: Item): void;
	patch(id: string, fields: Partial<Item>): void;
	remove(id: string): void;
}

export interface ValueTx<Item> {
	get(): Item | undefined;
	put(value: Item): void;
	patch(fields: Partial<Item>): void;
}

export interface WindowOptions {
	readonly limit?: number;
	readonly after?: string;
}

export interface ReplayConfig {
	readonly maxAgeMs: number;
	readonly maxBytes: number;
}

export interface ActionSpec<Params, TxType, InputS, OutputS = undefined, ErrS = undefined, OutcomeS = undefined> {
	readonly input: InputS;
	readonly output?: OutputS;
	readonly error?: ErrS;
	readonly outcome?: OutcomeS;
	readonly retry: 'safe' | 'unsafe';
	readonly keys?: (params: Params, input: Val<InputS>) => readonly string[];
	readonly apply?: (tx: TxType, input: Val<InputS>, ctx: { readonly now: number }) => void;
}

export type AnyActionSpec = ActionSpec<
	never,
	never,
	object,
	object | undefined,
	object | undefined,
	object | undefined
>;

interface ActionDefinition<Params, TxType, InputS, OutputS, ErrS, OutcomeS> extends Omit<
	ActionSpec<Params, TxType, InputS, OutputS, ErrS, OutcomeS>,
	'input' | 'output' | 'error' | 'outcome' | 'retry'
> {
	readonly input: WireSchema<InputS>;
	readonly output?: WireSchema<OutputS>;
	readonly error?: WireSchema<ErrS>;
	readonly outcome?: WireSchema<OutcomeS>;
	readonly retry?: ActionSpec<Params, TxType, InputS, OutputS, ErrS, OutcomeS>['retry'];
}

export type ActionBuilder<Params, TxType> = <InputS, OutputS = undefined, ErrS = undefined, OutcomeS = undefined>(
	spec: ActionDefinition<Params, TxType, InputS, OutputS, ErrS, OutcomeS>
) => ActionSpec<Params, TxType, InputS, NoInfer<OutputS>, NoInfer<ErrS>, NoInfer<OutcomeS>>;

function buildAction<Params, TxType, InputS, OutputS, ErrS, OutcomeS>(
	spec: ActionDefinition<Params, TxType, InputS, OutputS, ErrS, OutcomeS>
): ActionSpec<Params, TxType, InputS, OutputS, ErrS, OutcomeS> {
	return Object.freeze({ ...spec, retry: spec.retry ?? 'unsafe' });
}

type ActionsMap = Readonly<Record<string, AnyActionSpec>>;
type EmptyMap = Readonly<Record<never, never>>;

function resolveActions<Params, TxType, Actions extends ActionsMap>(
	build?: (action: ActionBuilder<Params, TxType>) => Actions
): Actions {
	// SAFETY: A copy of build's result is Actions; with no build, Actions is the EmptyMap default and the copy is {}.
	const actions = { ...build?.(buildAction) } as Actions;
	for (const name of Reflect.ownKeys(actions)) {
		if (!isRouteName(name)) {
			throw syncError('Protocol', `Invalid action name "${String(name)}"`);
		}
	}
	return Object.freeze(actions);
}

interface FeedDefinition<Name extends string, ParamsS> {
	readonly name: Name;
	readonly params: ParamsS;
}

interface CollectionOptions<ItemS, QueryS> {
	readonly key: (item: Val<ItemS>) => string;
	readonly sort?: (item: Val<ItemS>) => SortKey;
	readonly match?: (query: Val<QueryS>, item: Val<ItemS>) => boolean | 'server-filtered';
	readonly replay?: false | ReplayConfig;
}

export interface CollectionContract<
	Name extends string,
	ParamsS,
	ItemS,
	QueryS,
	MetaS,
	Attached extends Readonly<Record<string, AnyCollectionContract>>,
	Actions extends ActionsMap
>
	extends FeedDefinition<Name, ParamsS>, CollectionOptions<ItemS, QueryS> {
	readonly _kind: 'collection';
	readonly item: ItemS;
	readonly query?: QueryS;
	readonly meta?: MetaS;
	readonly attached?: Attached;
	readonly actions: Actions;
}

export interface AnyCollectionContract extends CollectionContract<
	string,
	object,
	object,
	object | undefined,
	object | undefined,
	Readonly<Record<string, AnyCollectionContract>>,
	ActionsMap
> {}

export function collection<
	const Name extends string,
	ParamsS,
	ItemS,
	QueryS = undefined,
	MetaS = undefined,
	const Attached extends Readonly<Record<string, AnyCollectionContract>> = EmptyMap,
	const Actions extends ActionsMap = EmptyMap
>(
	name: Name,
	spec: CollectionOptions<ItemS, QueryS> & {
		readonly params: WireSchema<ParamsS>;
		readonly item: WireSchema<ItemS>;
		readonly query?: WireSchema<QueryS>;
		readonly meta?: WireSchema<MetaS>;
		readonly attached?: Attached;
		readonly actions?: (action: ActionBuilder<Val<ParamsS>, Tx<Val<ItemS>>>) => Actions;
	}
): CollectionContract<Name, ParamsS, ItemS, QueryS, MetaS, Attached, NoInfer<Actions>> {
	validateName(name);
	const { actions, ...definition } = spec;
	if (definition.attached !== undefined) {
		definition.attached = Object.freeze({ ...definition.attached });
	}
	return Object.freeze({ ...definition, _kind: 'collection', name, actions: resolveActions(actions) });
}

export interface ValueContract<Name extends string, ParamsS, ItemS, Actions extends ActionsMap> extends FeedDefinition<
	Name,
	ParamsS
> {
	readonly _kind: 'value';
	readonly item: ItemS;
	readonly replay?: false | ReplayConfig;
	readonly actions: Actions;
}

export type AnyValueContract = ValueContract<string, object, object, ActionsMap>;

export function value<const Name extends string, ParamsS, ItemS, const Actions extends ActionsMap = EmptyMap>(
	name: Name,
	spec: {
		readonly params: WireSchema<ParamsS>;
		readonly item: WireSchema<ItemS>;
		readonly replay?: false | ReplayConfig;
		readonly actions?: (action: ActionBuilder<Val<ParamsS>, ValueTx<Val<ItemS>>>) => Actions;
	}
): ValueContract<Name, ParamsS, ItemS, NoInfer<Actions>> {
	validateName(name);
	const { actions, ...definition } = spec;
	return Object.freeze({ ...definition, _kind: 'value', name, actions: resolveActions(actions) });
}

export interface LensContract<
	Name extends string,
	Source extends AnyCollectionContract,
	ParamsS,
	TargetItem
> extends FeedDefinition<Name, ParamsS> {
	readonly _kind: 'lens';
	readonly from: Source;
	readonly where?: Partial<Val<Source['query']>>;
	readonly pick?: readonly PropertyKey[];
	readonly item?: object;
	readonly map?: (item: Val<Source['item']>) => TargetItem;
	readonly globallyUniqueKeys?: boolean;
	readonly _target?: TargetItem;
}

export interface AnyLensContract extends Omit<LensContract<string, AnyCollectionContract, object, unknown>, 'where'> {
	readonly where?: unknown;
}

interface LensOptions<Source extends AnyCollectionContract, ParamsS> {
	readonly from: Source;
	readonly params: WireSchema<ParamsS>;
	readonly where?: Partial<Val<NoInfer<Source>['query']>>;
	readonly globallyUniqueKeys?: boolean;
}

export function lens<
	const Name extends string,
	Source extends AnyCollectionContract,
	ParamsS,
	const Keys extends readonly (keyof Val<Source['item']>)[]
>(
	name: Name,
	spec: LensOptions<Source, ParamsS> & { readonly pick: Keys; readonly item?: never; readonly map?: never }
): LensContract<Name, Source, ParamsS, Pick<Val<Source['item']>, Keys[number]>> & {
	readonly pick: Keys;
	readonly item?: never;
	readonly map?: never;
};
export function lens<const Name extends string, Source extends AnyCollectionContract, ParamsS, TargetS>(
	name: Name,
	spec: LensOptions<Source, ParamsS> & {
		readonly pick?: never;
		readonly item: WireSchema<TargetS>;
		readonly map: (item: Val<NoInfer<Source>['item']>) => Val<TargetS>;
	}
): LensContract<Name, Source, ParamsS, Val<TargetS>> & {
	readonly pick?: never;
	readonly item: TargetS;
	readonly map: (item: Val<Source['item']>) => Val<TargetS>;
};
export function lens(name: string, spec: Omit<AnyLensContract, '_kind' | 'name' | '_target'>): AnyLensContract {
	validateName(name);
	if (spec.pick !== undefined) {
		if (spec.pick.length === 0) {
			throw syncError('Protocol', `Lens "${name}" must pick at least one field`);
		}
		return Object.freeze({ ...spec, _kind: 'lens', name, pick: Object.freeze([...spec.pick]) });
	}
	return Object.freeze({ ...spec, _kind: 'lens', name });
}

export interface EventsContract<Name extends string, ParamsS, EventS> extends FeedDefinition<Name, ParamsS> {
	readonly _kind: 'events';
	readonly event: EventS;
}

export type AnyEventsContract = EventsContract<string, object, object>;
export type AnyFeed = AnyCollectionContract | AnyValueContract | AnyLensContract | AnyEventsContract;

export function events<const Name extends string, ParamsS, EventS>(
	name: Name,
	spec: { readonly params: WireSchema<ParamsS>; readonly event: WireSchema<EventS> }
): EventsContract<Name, ParamsS, EventS> {
	validateName(name);
	return Object.freeze({ ...spec, _kind: 'events', name });
}

export interface Contract<Feeds extends Record<string, AnyFeed>> {
	readonly _kind: 'contract';
	readonly version: string;
	readonly feeds: Feeds;
	readonly feedByName: ReadonlyMap<string, { readonly key: string; readonly feed: AnyFeed }>;
}

function isRouteName(name: PropertyKey): name is string {
	return typeof name === 'string' && /^[a-zA-Z0-9_-]+$/u.test(name);
}

function validateName(name: string): void {
	if (!isRouteName(name) || name === 'stream' || name === 'control') {
		throw syncError('Protocol', `Invalid feed name "${name}"`);
	}
}

function actionDescriptors(actions: ActionsMap) {
	return Object.keys(actions)
		.sort()
		.map((name) => {
			const action = actions[name]!;
			return [name, action.retry, action.outcome !== undefined];
		});
}

function attachmentDescriptors(attached: NonNullable<AnyCollectionContract['attached']> = {}) {
	return Object.keys(attached)
		.sort()
		.map((key) => [key, attached[key]!.name]);
}

function feedDescriptor(feed: AnyFeed) {
	const base = [feed.name, feed._kind];
	switch (feed._kind) {
		case 'collection':
			return [
				...base,
				// EDGE_CASE: Preserve the 3.5.0 collection descriptor slot after removing newKey.
				null,
				feed.query !== undefined,
				feed.meta !== undefined,
				attachmentDescriptors(feed.attached),
				actionDescriptors(feed.actions)
			];
		case 'value':
			return [...base, actionDescriptors(feed.actions)];
		case 'lens':
			return [...base, feed.from.name, feed.pick?.map(String).sort() ?? null, feed.globallyUniqueKeys === true];
		case 'events':
			return base;
	}
}

function readonlyMap<K, V>(map: Map<K, V>): ReadonlyMap<K, V> {
	const view: ReadonlyMap<K, V> = {
		size: map.size,
		get: (key) => map.get(key),
		has: (key) => map.has(key),
		entries: () => map.entries(),
		keys: () => map.keys(),
		values: () => map.values(),
		[Symbol.iterator]: () => map.entries(),
		forEach: (callback, thisArg) => map.forEach((value, key) => callback.call(thisArg, value, key, view))
	};
	return Object.freeze(view);
}

export function contract<const Feeds extends Record<string, AnyFeed>>(
	feeds: Feeds,
	options?: { readonly version?: string }
): Contract<Feeds> {
	const definitions = Object.freeze({ ...feeds });
	const feedByName = new Map<string, { readonly key: string; readonly feed: AnyFeed }>();
	for (const key of Reflect.ownKeys(definitions)) {
		if (!isString(key) || key === '$client') {
			throw syncError('Protocol', `Invalid feed key "${String(key)}"`);
		}
		const feed: AnyFeed = definitions[key]!;
		validateName(feed.name);
		if (feedByName.has(feed.name)) {
			throw syncError('Protocol', `Duplicate feed name "${feed.name}"`);
		}
		feedByName.set(feed.name, Object.freeze({ key, feed }));
	}
	for (const { feed } of feedByName.values()) {
		if (feed._kind === 'lens' && feedByName.get(feed.from.name)?.feed !== feed.from) {
			throw syncError('Protocol', `Lens "${feed.name}" refers to an unregistered source "${feed.from.name}"`);
		}
	}
	const version =
		options?.version ??
		fnv1aHash(
			stableJson(
				Object.keys(definitions)
					.sort()
					.map((key) => [key, feedDescriptor(definitions[key]!)])
			)
		);
	return Object.freeze({ _kind: 'contract', version, feeds: definitions, feedByName: readonlyMap(feedByName) });
}

export type ActionOut<A extends AnyActionSpec> = IsMissing<A['output']> extends true ? void : Val<A['output']>;
export type ActionErr<A extends AnyActionSpec> = Val<A['error']>;
export type HasOutcome<A extends AnyActionSpec> = IsMissing<A['outcome']> extends true ? false : true;
export type OutcomeVal<A extends AnyActionSpec> = Val<A['outcome']>;
export type CommitResult<A extends AnyActionSpec> =
	HasOutcome<A> extends true ? { readonly output: ActionOut<A>; readonly jobId: string } : ActionOut<A>;

export type StateFeedKeys<Feeds extends Record<string, AnyFeed>> = {
	[K in keyof Feeds]: Feeds[K] extends { readonly _kind: 'collection' | 'value' } ? K : never;
}[keyof Feeds];

export type EventsFeedKeys<Feeds extends Record<string, AnyFeed>> = {
	[K in keyof Feeds]: Feeds[K] extends AnyEventsContract ? K : never;
}[keyof Feeds];
export type EventPayloadOf<F> = F extends EventsContract<string, object, infer E> ? Val<E> : never;
export type OutcomeActionKeys<Acts extends ActionsMap> = {
	[K in keyof Acts]: HasOutcome<Acts[K]> extends true ? K : never;
}[keyof Acts];
export type HasAnyOutcome<Feeds extends Record<string, AnyFeed>> = true extends {
	[K in keyof Feeds]: Feeds[K] extends { readonly actions: infer Acts extends ActionsMap }
		? OutcomeActionKeys<Acts> extends never
			? false
			: true
		: false;
}[keyof Feeds]
	? true
	: false;

export type WindowArgs<Q> =
	IsMissing<Q> extends true ? [options?: WindowOptions] : [query: Val<Q>, options?: WindowOptions];

export type SnapshotContext<P, Q> = {
	readonly at: number;
	readonly params: Val<P>;
	readonly limit: number;
	readonly after?: string;
} & (IsMissing<Q> extends true ? EmptyMap : { readonly query: Val<Q> });

export type SnapshotResult<I, M, Att extends Readonly<Record<string, AnyCollectionContract>>> = {
	readonly at?: number;
	readonly items: readonly Val<I>[];
	readonly range?: SortRange;
	readonly bound?: SortKey;
	readonly next?: string;
	readonly includedMutations?: readonly string[];
} & (IsMissing<M> extends true ? EmptyMap : { readonly meta?: Val<M> }) &
	(keyof Att extends never
		? EmptyMap
		: { readonly attached?: { readonly [K in keyof Att]?: readonly FeedItem<Att[K]>[] } });

export interface ValueSnapshotResult<I> {
	readonly at?: number;
	readonly item: Val<I>;
}

export type FeedParams<F> = F extends FeedDefinition<string, infer P> ? Val<P> : never;
export type FeedItem<F> =
	F extends LensContract<infer _Name, infer _Source, infer _ParamsS, infer Target>
		? Target
		: F extends { readonly item: infer I }
			? Val<I>
			: never;
