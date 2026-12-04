# Sync Resource Usage And API

Sync Resource is a typed, server-authoritative synchronization library for applications that need cached reads,
optimistic writes, realtime updates, replay, repair, and mutation finality without coupling the client core to a UI
framework or database.

The database remains authoritative. Browser cache accelerates startup, optimistic state keeps interactions immediate,
and realtime envelopes deliver committed changes. Cursor replay and repair preserve correctness when delivery is
interrupted.

Server code is written with plain Promises (`sync-resource/server`) or with Effect v4 (`sync-resource/server/effect`);
both expose the same protocol, so one client talks to either. See [Effect Server API](#effect-server-api).

Examples in this guide use the framework-neutral JavaScript client. The same configuration and actions work through
the [Solid](./solid.md), [Vue](./vue.md), and [React](./react.md) adapters; their guides show only the reactive-read and
lifecycle translation.

## Core Model

The public model has three layers:

```txt
resource
  -> manager
  -> client store
```

The backend `resource` is the typed DB/domain IO boundary. It owns schemas, validation, handler typing, DB calls, output validation for state methods, signal validation for live-only methods, resource telemetry, and adapter-reported cost metrics.

The backend `manager` wraps a resource with sync behavior. It owns auth, scoped identity, HTTP/direct method exposure, realtime fanout, outbox replay, mutation finality, reset/repair, conflict/idempotency, lifecycle, and manager telemetry.

The frontend `client store` owns cache, hydration, optimistic state, pending commands, realtime connect, rollback,
repair, and framework-agnostic state events.

## Design Rules

- Use `resource(...)` for backend DB/domain IO.
- Use `manager(...)` for sync lifecycle and route exposure.
- Synchronized writes must go through the corresponding manager so realtime fanout, outbox replay, mutation finality,
  and client stores stay in sync.
- Resource methods may update the backing datastore because they are the manager-owned database boundary.
- Worker-only code must never import managers or anything connected to managers. Managers and manager-connected code
  are host-side only.
- Worker-only code should avoid direct Sync Resource access where possible. If a worker truly needs persisted data
  access, the maximum allowed boundary is a resource, never a manager.
- Use `createStore<NotesManager>(...)` for framework-agnostic frontend state.
- Frontend imports only exported manager types, never backend runtime objects.
- There are no public resource modes such as `document`, `list`, or `event-stream`; method presence defines behavior.
- Do not expose public string dispatch APIs such as `execute('mutate', ...)`.
- All public resource, manager, and store methods are dot-callable and strongly typed.
- All non-trivial sync operations return strict `SyncResult` unions.
- Resource schemas may be `.parse(...)` validators or Standard Schema-compatible objects with `~standard.validate(...)`.
- Browser cache must use an IndexedDB-backed `CacheAdapter`; the concrete adapter belongs in the app, not the Sync Resource package.
- Realtime, optimistic updates, rollback, rebase, and reconciliation are required for every synced store.
- Choose the sync method from the UI's synced unit, not from the database storage shape.
- UIs that render independently updated rows should expose those rows through `list` / `items()`, even when the resource reads and writes one aggregate DB document internally.
- Use `get` / `data()` only when the UI treats the scoped value as one unit.
- Prefer collections for independently updated application state. One-document domains can be modeled as one-item
  collections so they use `list` / `items()` and normal item optimistic behavior.
- Paginated collections should use `list`; do not full-hydrate large collections by default.
- Database-specific concerns stay in resources, resource-owned helpers, or persistence adapters, not in the core API.

## Method Surface

The system recognizes these method names:

| Method   | Meaning                   | Args                         | Store behavior                                                                                              |
| -------- | ------------------------- | ---------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `get`    | one scoped value          | optional `query`, no `input` | exposes `data()` and `get()`                                                                                |
| `list`   | paginated collection read | optional `query`, no `input` | exposes default `items()`, `listMeta()`, `pages()`, `refresh()`, `loadMore()`, and `list(query)` when typed |
| `add`    | create write              | `input` only                 | exposes `add()`                                                                                             |
| `mutate` | update/patch write        | optional `query` and `input` | exposes `mutate()`                                                                                          |
| `delete` | tombstone/delete write    | optional `query`, no `input` | exposes `delete()`                                                                                          |

Storage shape does not decide method shape. Use `list` when the UI renders rows, row actions, counts, filtering, or row-level optimistic updates, even if persistence is one aggregate document. Use `get` / `data()` only when the UI treats the scoped value as one unit.

Recommendation: use collections for synced application state. If a domain has one persisted document but the UI
updates nested records independently, expose those records as list items rather than one `get` / `data()` value.

Method schemas use this logical model:

```txt
params -> shared bound scope
query  -> selector/filter/cursor
input  -> write payload
output -> result payload for state methods
```

`params` is defined once at the resource level. Do not add method-level params. Runtime metadata such as `signal`, `actor`, deadline, and mutation id is passed as operation options/context, not as schema-validated business input.

A store's cache key is described under [Cache-First Behavior](#cache-first-behavior).

Omit a method `query` schema when params already fully identify the synced unit. When a method defines a `query` schema, callers must pass a query that satisfies it. When a method omits `query`, resource and bound manager calls omit `query`, and HTTP requests do not send a `query` value.

## Reserved Protocol Fields

Keep protocol-owned fields out of domain meaning:

- `cursor` in list queries is the pagination cursor field injected by the store for `loadMore()`. UI code must not pass it directly.
- `after` on stream/connect URLs is the replay cursor.
- `subscription` on manager `/connect` URLs identifies one logical subscription holder in one tab.
- `clientId` and `mutationId` query fields, plus `x-client-id` and `x-mutation-id` headers, are client runtime/finality metadata.
- `x-sync-meta` carries JSON operation metadata.
- `x-sync-transport-id` identifies one physical stream for shared stream de-duplication; the server keeps one stream per id and a new stream closes the old one.
- `id: string` is the default item identity convention. Use explicit reconcile only when a domain uses another stable identity.

Schema outputs drive both runtime values and TypeScript inference. If a Standard Schema transforms input to output, handlers receive the transformed output type and value. Async Standard Schema validation is intentionally not supported by the core parser; keep validation synchronous at the resource boundary.

List outputs may include optional list-level `meta`. This is for display metadata tied to the exact list query, such as total counts or other read-only summary values for the current result family. `meta` is inferred from the backend `list.output` schema and exposed on the client as `store.listMeta()`.

Use this rule for paginated metadata:

- first page / refresh responses should include authoritative `meta` when the UI needs it
- load-more responses with a cursor may omit `meta` or return it as `undefined` to avoid repeated summary queries
- when a response omits `meta` or returns `undefined`, the client keeps the current query family's existing metadata
- search/filter fields that change server results belong in `list.query`, so cache and metadata stay scoped to that query family
- UIs that show more than one query family at once should use `store.list(query)` handles instead of treating `items()` as a global collection

## Strict Results

Sync methods return dependency-free discriminated unions with `isOk()` and `isErr()` guards:

```ts
type SyncResult<TValue, TError extends SyncError = SyncError> = SyncOk<TValue, TError> | SyncErr<TValue, TError>;

class SyncOk<TValue, TError extends SyncError = SyncError> {
	readonly status: 'ok';
	readonly value: TValue;
	isOk(): this is SyncOk<TValue, TError>;
	isErr(): this is SyncErr<TValue, TError>;
}

class SyncErr<TValue, TError extends SyncError = SyncError> {
	readonly status: 'error';
	readonly error: TError;
	isOk(): this is SyncOk<never, TError>;
	isErr(): this is SyncErr<TValue, TError>;
}
```

Use narrowing:

```ts
const result = await notes.mutate({ query: { id }, input: patch });

if (result.isOk()) {
	result.value;
} else {
	result.error;
}
```

Access `value` or `error` only after narrowing with `.isOk()`, `.isErr()`, their negative branches, or `status`.
Successful results own only `status` and `value`; failed results own only `status` and `error`. Guard methods are
shared through prototypes rather than allocated per result.

`SyncError` is an `Error` subclass on both server and client, so a narrowed `result.error` passes both
`instanceof SyncError` and `instanceof Error`. HTTP/SSE keeps its separate plain wire DTO, and client transport code
recreates `SyncError` while constructing the public result. Direct calls do not serialize or deserialize results.
Sync Resource internals construct failed results with `err(code, message, options)` or preserve an existing
`SyncError` with `err(syncErrorValue)`. Resource handlers continue to use `ctx.error(...)`.

## Backend Resource API

Define resources with the params schema first and method factory second:

Before changing resource behavior, read `src/server/resource.ts` and `src/server/manager.ts`. The examples below are
the public shape; the source is the
authoritative guide for exact validation, self-call, batch, envelope, and error behavior.

```ts
import { and, desc, eq } from 'drizzle-orm';
import { resource } from 'sync-resource/server';

import { db, notes } from './db.js';

export const notesResource = resource(noteParamsSchema, (method) => ({
	list: method.list({
		query: notePageQuerySchema,
		output: notePageSchema,
		async handler({ params, query, ctx }) {
			const items = await db
				.select()
				.from(notes)
				.where(eq(notes.workspaceId, params.workspaceId))
				.orderBy(desc(notes.createdAt))
				.limit(query.limit);

			return ctx.ok({ items, pageCursor: buildNextNoteCursor(items) });
		}
	}),

	add: method.add({
		input: createNoteSchema,
		output: noteSchema,
		async handler({ params, input, ctx }) {
			const [note] = await db
				.insert(notes)
				.values(buildNoteDocument(params, input, ctx.actor))
				.returning();

			return ctx.ok(note);
		}
	}),

	mutate: method.mutate({
		query: noteByIdSchema,
		input: notePatchSchema,
		output: noteSchema,
		async handler({ params, query, input, ctx }) {
			const [note] = await db
				.update(notes)
				.set({ ...input, updatedBy: ctx.actor })
				.where(and(eq(notes.id, query.id), eq(notes.workspaceId, params.workspaceId)))
				.returning();
			if (!note) {
				return ctx.error(ctx.syncError('not_found', 'Note not found.'));
			}

			return ctx.ok(note);
		}
	}),

	delete: method.delete({
		query: noteByIdSchema,
		output: noteTombstoneSchema,
		async handler({ params, query, ctx }) {
			const deleted = await db
				.delete(notes)
				.where(and(eq(notes.id, query.id), eq(notes.workspaceId, params.workspaceId)))
				.returning({ id: notes.id });
			if (!deleted.length) {
				return ctx.error(ctx.syncError('not_found', 'Note not found.'));
			}

			return ctx.ok({ id: query.id, deleted: true });
		}
	})
}));
```

Resource dependencies such as the database client, clocks, and id generators belong in closures or factory parameters:

```ts
interface CreateNotesResourceDeps {
	readonly db: typeof db;
	readonly clock: Clock;
}

export function createNotesResource(deps: CreateNotesResourceDeps) {
	return resource(noteParamsSchema, (method) => ({
		mutate: method.mutate({
			query: noteByIdSchema,
			input: notePatchSchema,
			output: noteSchema,
			async handler({ params, query, input, ctx }) {
				const [note] = await deps.db
					.update(notes)
					.set({ ...input, updatedAt: deps.clock.now() })
					.where(and(eq(notes.id, query.id), eq(notes.workspaceId, params.workspaceId)))
					.returning();
				if (!note) {
					return ctx.error(ctx.syncError('not_found', 'Note not found.'));
				}

				return ctx.ok(note);
			}
		})
	}));
}
```

Keep database details out of manager config. The resource is the database/domain IO boundary, so it can call the
backing database directly, use a file-backed test store, or depend on another persistence adapter without changing the
manager API.

## Resource Handler Context

Every resource handler receives `ctx`:

```ts
interface ResourceHandlerContext {
	readonly signal: AbortSignal;
	readonly environment?: unknown;
	readonly deadline?: number;
	readonly mutationId?: string;
	readonly meta?: OperationMeta;
	readonly actor?: SyncActor;
	ok(): SyncOk<void>;
	ok<TValue>(value: TValue): SyncOk<TValue>;
	error(error: SyncError): SyncErr<never, SyncError>;
	syncError(code: SyncErrorCode, message: string, options?: SyncErrorOptions): SyncError;
}
```

Use `ctx.signal` for DB and network cancellation. Cancellation is cooperative: a handler that ignores `ctx.signal` runs
to completion and its result is returned, because a write's side effects have already happened. `environment` is opaque server-owned execution state; application code
must not inspect or populate it. Use `ctx.actor` for audit/permission-aware writes. Use `ctx.ok`, `ctx.error`, and
`ctx.syncError` so plain handlers stay on the local result shape.

Resource handlers are wrapped so thrown errors become typed sync errors and trigger error hooks.

Handlers also receive `self`, a runtime sibling-method object for calling the same resource without manager auth, outbox, realtime fanout, or mutation finality. `self` auto-binds current `params`, `signal`, `meta`, `actor`, and mutation context. Use it only for internal canonical reads/writes where bypassing manager sync behavior is intentional.

## Resource Outputs And Sync Changes

The common handler return is the domain output:

```ts
return ctx.ok(note);
```

The manager can infer normal sync changes for writes from method shape and ids:

- `add` output with `id` becomes `itemAdded`.
- `mutate` query/output with `id` becomes `itemUpdated`.
- `delete` query/output with `id` becomes `itemDeleted`.

Advanced handlers may return an explicit envelope source:

```ts
return ok({
	output: note,
	changes: [change.itemUpdated({ id: note.id, patch: input, value: note })],
	syncCursor,
	metrics: [{ name: 'database.operationCost', value: operationCost, unit: 'units' }],
	sourceCommit
});
```

Use explicit `changes` only when default inference is not enough. Use `metrics` for generic adapter cost reporting.
Core sync does not attach database-specific meaning to those metrics.

A patch-only `itemUpdated` applies `$set`, `$unset` and `$append` (dot paths) to the held item; a patch with none of them shallow-assigns.
To stream a growing text without resending it, add `$append` next to them:

```ts
change.itemUpdated({ id: answer.id, patch: { $append: { 'body.text': { at: 1200, text: ' next words' } } } });
```

`at` is the length, in UTF-16 code units (`string.length`), the string at the path had on the publisher before `text`
was appended; a missing or non-string value counts as `''`. `at` is a non-negative safe integer; an append with any
other `at` is ignored. Each append reads the item as held before the patch. A patch whose `$append` path equals,
contains or is contained by a `$set`, `$unset` or other `$append` path of the same patch (compared by dot-path segment:
`a.b` overlaps `a` and `a.b.c`, not `a.bc`) is never applied, whatever text the client holds: it is handled as the gap
below, as is every `$append` of an envelope with a `pos` that a store does not apply in position order (see Ordered
Application). For a held string of length `L`:

- `L < at`: the client misses earlier text. The whole patch is not applied, the pages of every loaded query family that
  holds the item, and the `get` value when it is that item, become `stale`, and `pages` listeners are told. A stale view
  is repaired as described under Pagination And Repair.
- `L >= at + text.length`: the client already has the text (a repeat, or a snapshot that included it); it is unchanged.
- Otherwise the missing tail of `text` is appended.

No content is compared. The publisher guarantees that appends to one path of one item form one growing text, and sends a
full `value` or a `$set` of the path whenever the text changes any other way. A read must include every text already
published, or each refetch leaves another gap. Every client that can connect or reconnect must run 2.3.0 or later
before a publisher sends `$append`: an older client does not know the operation and keeps the old text.

Read responses do not get synthetic replay cursors. A `list` or `get` read that has a cursor returns an envelope with that replay cursor and no changes: the page itself travels once, in the response value (the cursor is chosen as described under Read positions). A `list` read that returns explicit `changes` keeps them in its envelope. A read with no cursor from any source returns no envelope. A write with state changes uses the cursor its resource supplies (`syncCursor`), and the manager generates one only when the resource supplies none; the envelope is persisted through the outbox/finality path. A write without state changes, or with an empty `changes` list, produces no state envelope and no position, whatever `syncCursor` its resource returns: it appends nothing to the log, publishes no state envelope and takes no sequence number. A write that carries a mutation id still gets its mutation record, so its retry answers (without an envelope), and its signals still publish.

The client store's cursor is the one its latest read returned, or the newest live envelope applied after that read started. A read without a cursor clears it, so a cursor restored from cache or set by a reset is never sent once a read has replaced the data it described. While the store holds a stream position (see Ordered Application) the cursor is the one of that position: only the read that establishes it and each envelope that advances it set it.

Handlers may also return live-only `signals`:

```ts
return ctx.ok({
	signals: [
		{
			type: 'user-event',
			payload: input
		}
	]
});
```

Signal results are exclusive: return `signals` only, with no `output` and no `changes`. State results use `output`
with optional `changes`, and must not include `signals`.

Signals are delivered only to currently connected subscribers. They are not cached, written to the outbox, replayed
from cursors, or applied to document/list state. Use them for one-shot notifications and stream-only deltas, not for
durable data.

## Direct Resource Usage

Resources can be called directly:

```ts
const result = await notesResource.mutate(
	{
		params,
		query: { id: noteId },
		input: patch
	},
	{ actor, signal }
);
```

Good direct resource use cases:

- workflow-engine or worker code that must avoid manager/runtime imports
- tests
- internal maintenance flows that intentionally skip sync side effects
- typed DB/domain composition where realtime/finality is not needed

Direct resource calls still validate schemas and return strict results. They do not perform manager auth, realtime publish, durable outbox append, finality, or reset/catch-up handling. Normal user-facing synced writes should go through the manager.

## Backend Manager API

Managers wrap resources:

```ts
import { manager } from 'sync-resource/server';

export const notesManager = manager({
	key: 'notes',
	resource: notesResource,
	authorize(context, params) {
		return workspaceAccess(context, params);
	},
	scope(params) {
		return params.workspaceId;
	}
});

export type NotesManager = typeof notesManager.type;
```

Manager rules:

- `key` is the public sync identity.
- `scope(params)` returns the smallest stable identity for fanout, replay, and reset.
- `resource` does not define or know the sync key.
- Manager type exports are type-only frontend API surfaces.
- Manager direct calls use `bind(params, context?)`.
- `orderKeys(params, args)` serializes writes that share a key; see Write Ordering below.

### Write Ordering

The manager publishes a write's envelope after its handler returns, and a client applies envelopes without a position in
arrival order (with positions, in log order; see Ordered Application).
Overlapping writes to the same item therefore publish in the order their handlers return, which differs from their
commit order whenever a handler awaits anything after committing or two commits return in reverse order. A client then
keeps the older value.

Any resource whose items update in place needs `orderKeys`, which returns the keys of the items a write changes. Writes
(`add`, `mutate`, `delete`) that share a key run one at a time, from handler through source commit, mutation record and
publication, so their publish order is their commit order. A write with several keys waits for the earlier writes on
each of them, and a batch waits on the keys of all its writes. Writes that share a key run in call order, the order in
which the calls are authorized, whether or not they carry a mutation id. A write aborted while it waits settles as
`aborted` without running, and later writes still wait for the ones it was waiting on. Writes with
no shared key, writes that return no keys, and reads stay concurrent. `args` is the write's raw `{ query?, input? }`;
keys are per manager.

```ts
manager({
	key: 'tasks',
	resource: tasksResource,
	authorize,
	scope: (params) => params.projectId,
	orderKeys: (_params, args) => {
		const input = args.input as { taskId?: string; orderedTaskIds?: string[] };
		return input.orderedTaskIds ?? (input.taskId ? [input.taskId] : []);
	}
});
```

A handler holding a key must never wait for work that writes the same key: a call to its own manager, or a job, lock
or service that writes through it before answering. That write waits for the handler and neither ever finishes.
Same-key writes wait for each other's whole handler, so keep slow work that does not decide the commit out of handlers.

Manager `stream` options:

| Option                | Behavior                                                                                     |
| --------------------- | -------------------------------------------------------------------------------------------- |
| `heartbeatMs`         | Shared heartbeat interval; the smallest registered value wins (default 60 s).                |
| `maxConnectionsPerIp` | Shared per-transport/IP connection limit; the largest registered value wins (default 2).     |
| `maxEventBytes`       | Shared event size limit; the largest registered value wins (default 256 KiB).                |
| `idleTtlMs`           | Per-manager idle cleanup delay (default 60 s); zero or negative values clean up immediately. |
| `onScopeIdle(scope)`  | Releases application-owned ephemeral scope state after the idle delay.                       |

Scope examples:

```ts
scope: (params) => params.orgId;
scope: (params) => params.projectId;
scope: (params) => [params.projectId, params.userId];
```

Do not return object scopes for normal usage. The manager internally namespaces the scope with the manager key.

Direct manager usage:

```ts
const boundNotes = notesManager.bind({ workspaceId }, context);

const result = await boundNotes.mutate(
	{
		query: { id: noteId },
		input: { $set: { title: 'Renamed' } }
	},
	{ signal }
);
```

Direct manager calls are useful inside host-side code that needs auth/sync/finality behavior without going through HTTP.

## Idempotency And Mutation Identity

Writes are tracked by `(scope, mutationId)`.

Frontend stores generate mutation ids internally. Application code does not pass mutation ids for normal optimistic writes.

Manager behavior:

- same `mutationId`, method, and stable args (compared as a SHA-256 digest of their stable JSON) replays the persisted output/envelope
- same `mutationId` with different method or arguments returns `conflict`
- a duplicate (same `scope`, `mutationId` and arguments) that arrives while a live attempt is in flight joins it and
  shares its result, success or failure, whether or not the two share an order key; it does not wait for a turn
- a duplicate that arrives after a failed attempt finished, with nothing stored, runs the write again
- the write keeps its order-key turn while any caller of the mutation id still waits. A caller that aborts while others
  wait answers `aborted` without cancelling the write for them, and a caller already aborted when it arrives never
  starts or joins a write. The handler and persistence see an abort only when every caller has aborted; that last caller
  answers with how the write ended (a commit already under way finishes)
- the mutation id is itself an order key of its write: every attempt of one id runs after all earlier attempts of it
  have settled, whatever order keys each attempt has, so a retry of a cancelled write answers from the stored record if
  that write committed and never runs the handler a second time. A retry that aborts while it waits answers `aborted`
  at once, and later retries still wait for the attempts it was waiting on
- a mutation record keeps the SHA-256 hex digest of the stable JSON of the arguments in `argsHash`; a record that holds that stable JSON itself, as 2.2.0 wrote it, answers a retry with the same method and arguments too, and the manager never writes the old form. The compatibility is one way: 2.3 reads the records 2.2 wrote, but 2.2 cannot read the digests 2.3 writes, so a 2.2 server over records written by 2.3 answers `conflict` to their retries. Do not clear records while their ids can still be retried
- successful writes with authoritative changes are recorded as `finalized`
- successful writes without an envelope are recorded as `acknowledged`
- a write whose mutation id the store or caller did not supply gets a generated id; it can never match a stored or in-flight record, so the manager skips the duplicate lookup and the arguments hash, and its record has `argsHash: ''`; the built-in memory persistence keeps only its envelope and does not keep the record

Production persistence should enforce durable uniqueness for `(scope, mutationId)` and should write source data, mutation record, and outbox envelope atomically where possible.

In-memory persistence keeps mutation records only for a bounded idempotency window. Do not rely on memory persistence for replay or mutation finality across API restarts.
The package currently ships only memory persistence. Durable production persistence is app-owned so the storage schema, partitioning, TTL, and source-write atomicity can match the backing database.

## Persistence, Source Commit, And DB Cost

The core persistence boundary is DB-agnostic:

```ts
interface OperationExecution {
	readonly signal: AbortSignal;
	readonly environment?: unknown;
}

type SyncPosition = readonly [epoch: string, seq: number];

interface ScopeHead {
	readonly cursor: string;
	readonly pos: SyncPosition;
}

interface ManagerOutbox {
	append(envelope: SyncEnvelope, execution?: OperationExecution): Awaitable<SyncPosition | void>;
	readAfter(
		scope: string,
		cursor: string,
		limit: number,
		execution?: OperationExecution
	): Awaitable<ManagerOutboxRead>;
	latestCursor?(scope: string, execution?: OperationExecution): Awaitable<string | undefined>;
	head?(scope: string, execution?: OperationExecution): Awaitable<ScopeHead | undefined>;
}

interface ManagerSyncPersistence extends Omit<ManagerOutbox, 'append'> {
	readMutation(
		scope: string,
		mutationId: string,
		execution?: OperationExecution
	): Awaitable<ManagerMutationRecord | undefined>;
	recordMutation(record: ManagerMutationRecord, execution?: OperationExecution): Awaitable<SyncPosition | void>;
}
```

`recordMutation` stores the mutation record and appends its `envelope` when it has one; the manager never calls `append`
on a persistence. `append` belongs to a plain `ManagerOutbox`, which the manager wraps with in-memory mutation records.

Positions: the component that appends an envelope to a scope's log assigns its `SyncPosition` and returns it from
`append` or `recordMutation`; a `sourceCommit` that persists the sync record itself (`syncPersisted: true`) returns the
position it assigned as `syncPosition`. The manager stamps the envelope it publishes and returns in the HTTP response
with that position, and stores nothing itself: a persistence keeps the stamped envelope so a retried mutation id and a
replay return the same `pos`. For appends the manager makes (`append`, `recordMutation`), it appends and publishes the
envelopes of one scope in one order, one write at a time; resource handlers and source commits still run concurrently.
A persistence that returns nothing, or a value that is not a position, produces envelopes without `pos`: they get no
ordered-delivery guarantees, and a client applies an `$append` in them by its length rule only (see `$append` above).

A persistence that assigns positions must:

1. return from `recordMutation` (or `append`) the position it stored, and store the envelope with it, so a retried mutation
   answers with the same position;
2. expose every sequence number it consumed through `readAfter`, or answer `cursorFound: false` for a cursor it can no
   longer replay from. A consumed number that is neither replayable nor reported strands the clients that wait for it. A
   persistence that keeps only the latest cursor per scope satisfies this by answering `cursorFound: false` for any other
   cursor;
3. give a `head` whose cursor and position name the same envelope;
4. give every envelope of a scope a cursor that names that one position: repeated cursors in one scope are not supported
   with positions (`readAfter` of the built-in outbox continues from the first retained envelope that carries the
   cursor, and a store that holds it cannot say which position it means). Cursors of envelopes without a position
   should also be unique across the scopes of one stream: the stream sends such a cursor once, whichever scope carried it.

The scope tail orders only what goes through the manager. A `sourceCommit` that stores the record itself
(`syncPersisted: true`) appends inside its own transaction, and the manager publishes it when that commit returns, which
can differ from the log order; clients order envelopes by `pos` and hold a later one until the earlier one arrives.
Delivery through the realtime bus is not ordered either. Clients recover by replay.

Read positions: the head of the scope is captured before the handler ran. The cursor of a read envelope is, in order:
the cursor the resource supplies (`syncCursor` of the call, `syncCursor` of a list's output, or a `pageLoaded` change),
which exists without either persistence hook, the captured head's cursor, or the latest cursor; a read with none of them
has no envelope. The envelope carries `pos` only when the persistence has `head` and the envelope's cursor is the very cursor the captured head names, so a
resource cursor that differs from the head carries none; a persistence without `head`, or whose `head` answers
`undefined`, gives the latest cursor and no `pos`. When present, `pos` is the captured head's position, a lower bound:
the returned value reflects every envelope up to it and may reflect later ones, which the client applies again
(see Ordered Application; safe because row operations are idempotent). The handler runs once, and a read never waits
for a write or delays one. Replay from the captured cursor, or the reset sent when that cursor is no longer retained,
covers every commit that lands during the read. A persistence or application that uses positions must guarantee:

1. the read handler observes source state at least as fresh as the head sampled just before it: a handler reading from a
   snapshot opened earlier, or from a lagging replica, must not be used with positions;
2. every envelope of a positioned scope is stored with its position, and every state-changing write appends one;
3. writes whose effects overlap share an order key (`orderKeys`), so the log order is the source order;
4. one server process writes a scope's log.

`OperationExecution` carries the operation `signal` plus opaque server-owned execution state. Persistence implementations
should observe the signal while reading; a shared-stream replay read aborts when its scope is released or the stream
closes. Finality writes that start after a successful source commit are allowed to finish before caller interruption
completes, so a committed mutation cannot lose its mutation record or outbox envelope: the `execution` the manager gives
`append` and `recordMutation` for such a write keeps its `environment` but carries a signal that never aborts.

Cursor contract:

- Cursors are opaque replay tokens scoped to one manager scope.
- `readAfter(scope, cursor, limit)` must return envelopes strictly after that cursor when it is retained.
- If the cursor is not retained, return `cursorFound: false` and the retained count; the stream always emits a reset for an unknown cursor, including when nothing is retained. The stream reads up to `replayLimit + 1` envelopes (manager option `replayLimit`, default 1000) and emits a reset instead of a partial replay when more than `replayLimit` are pending.
- A cursor `head` or `latestCursor` just returned is answered by `readAfter` as found, with no envelopes, while it is still the head, at every capacity. Once something is appended after it, it stays found only while the outbox still retains it: an evicted cursor, and the origin cursor of an empty scope once the memory outbox rotated its origin (see idle cleanup below), are answered `cursorFound: false`. A `MemoryManagerOutbox` with capacity 0 assigns positions and moves its head like any other, but retains nothing: a client exactly at the head stays valid, and a client that missed an append resets. `new MemoryManagerOutbox(capacity)` throws a `RangeError` unless the capacity is a nonnegative safe integer.
- `latestCursor(scope)` is optional and returns a position `readAfter` can recognize, including a retained checkpoint. Return `undefined` only when the outbox cannot name a position. Effect outboxes and persistence take the same optional `latestCursor(scope)` returning an Effect.
- `head(scope)` is optional and returns the scope's newest cursor and its `pos` read in one step, so the position belongs to that cursor. An empty scope's head has `seq` 0. Persistences that assign positions implement it; the manager prefers it to `latestCursor`. Effect outboxes and persistence take the same optional `head(scope)` returning an Effect.
- A position is `[epoch, seq]`. `seq` is contiguous within an epoch: the first state envelope of a scope's log is 1 and each later append adds 1. The epoch changes whenever the log's numbering restarts, such as a scope evicted from memory or a rebuilt store, and a new epoch never repeats an earlier one of the same scope (the built-in outbox uses a random UUID). Only committed state envelopes carry a position, and a write's envelope that contains a `reset` change is one of them: it is stored, takes a sequence number and is replayed like any other, and tells clients to read again. Signal-only envelopes and the resets the stream sends on its own (`retention_gap`, `replay_failed`, overflow), which no write produced, carry none and take no sequence number. Positions compare only within one manager key, scope and epoch.
- Manager-generated cursors include process entropy to avoid cross-process token collisions, but they are not a durable ordered sequence by themselves.
- Durable persistence should make replay ordering stable across processes. If the backing store owns sequence numbers, the resource/commit path should return that persisted cursor through `syncCursor`.
- Read/list responses must not invent replay cursors that are not present in durable persistence; see Read positions for the cursor a read carries.

Use `sourceCommit` when a resource needs the manager-supplied mutation record and envelope before committing the source DB write:

```ts
return ctx.ok({
	output: note,
	changes: [change.itemUpdated({ id: note.id, value: note })],
	sourceCommit: {
		async commit({ mutationRecord, envelope }) {
			await db
				.update(notes)
				.set({ ...note, syncRecord: mutationRecord, syncEnvelope: envelope })
				.where(and(eq(notes.id, note.id), eq(notes.workspaceId, note.workspaceId)));

			return ctx.ok({ syncPersisted: true });
		}
	}
});
```

This lets a resource use DB-native transactions, batch writes, or stored procedures without forcing the core sync API
to know about that DB.

Plain `sourceCommit.commit` has only `mutationRecord` and `envelope` in its public enumerable record shape. A
non-enumerable cancellation signal remains available for existing abort-aware commit implementations; the opaque Effect
execution environment is never exposed. The Effect entrypoint uses the same private channel when lowering an Effect
commit to this plain contract.

For database adapters:

- keep partition-aware reads and writes inside resources or resource-owned helpers
- return database cost through generic `CostMetric` values
- avoid broad cross-partition reads in `list`
- prefer targeted updates where possible
- use database-native transaction support in `batchHandler` or `sourceCommit` when needed
- keep durable sync persistence atomic with source writes where the database allows it

## Batch Writes

Do not add separate public batch methods. The normal write method accepts one call or a homogeneous array:

```ts
await notes.mutate({
	query: { id: noteId },
	input: patch
});

await notes.mutate([
	{ query: { id: 'note_1' }, input: patch1 },
	{ query: { id: 'note_2' }, input: patch2 }
]);
```

This applies to `add`, `mutate`, and `delete`.

Rules:

- Batches are homogeneous.
- Do not mix add/mutate/delete in one public call.
- Do not add `addBatch`, `mutateBatch`, or `deleteBatch`.
- Use method-level `batchHandler` for DB-native batch behavior.
- Without `batchHandler`, the resource runtime loops item handlers.
- Atomic batch failure rolls back the whole optimistic group.
- Non-atomic item failure rolls back failed item patches only.

Example DB-native batch handler:

```ts
import { and, eq } from 'drizzle-orm';

import { db, notes } from './db.js';

mutate: method.mutate({
	query: noteByIdSchema,
	input: notePatchSchema,
	output: noteSchema,
	async batchHandler({ params, items, ctx }) {
		const outputs: SyncBatchItem<ResourceOk<NoteDocument>>[] = [];
		let okCount = 0;
		let errorCount = 0;

		for (let index = 0; index < items.length; index += 1) {
			const item = items[index];
			const [patched] = await db
				.update(notes)
				.set(item.input)
				.where(and(eq(notes.id, item.query.id), eq(notes.workspaceId, params.workspaceId)))
				.returning();

			if (!patched) {
				errorCount += 1;
				outputs.push({
					index,
					status: 'error',
					error: ctx.syncError('not_found', 'Note not found.')
				});
				continue;
			}

			okCount += 1;
			outputs.push({
				index,
				status: 'ok',
				value: { output: patched }
			});
		}

		return ctx.ok({
			items: outputs,
			execution: {
				mode: 'bulk',
				atomic: false,
				okCount,
				errorCount
			}
		});
	}
});
```

## HTTP Integration

Managers expose framework-neutral handlers that accept a standard Web `Request` and return a `Response`. Mount those
handlers inside the web framework or server used by the host application.

Mount the shared physical stream and release route once:

```ts
import { httpSharedSyncRelease, httpSharedSyncStream } from 'sync-resource/server';

export function handleSyncResourceStream(request: Request): Promise<Response> {
	return httpSharedSyncStream(request);
}

export function handleSyncResourceRelease(request: Request): Promise<Response> {
	return httpSharedSyncRelease(request);
}
```

Apply the same authentication and transport-identity middleware to the release and stream routes. An app that rewrites
or namespaces `x-sync-transport-id` must apply exactly the same rewrite to both routes.

The `Uint8Array` chunks of a stream response are shared between the responses of one scope. Readers must not modify them.

Mount the batch connect route once as well. The browser sends every registration queued in the same microtask as one
request (see [Batched registration](#batched-registration)):

```ts
import { httpSharedSyncConnect } from 'sync-resource/server';

export function handleSyncResourceConnect(request: Request): Promise<Response> {
	return httpSharedSyncConnect(request, handleApplicationRequest);
}
```

`handleApplicationRequest` is the application's own request handler. `httpSharedSyncConnect` calls it once per item
with a `POST` `Request` built from the item URL, so each item runs through the manager's normal `/connect` route with
its own params, context, and authentication.

`manager.http` has one handler per method the resource defines, plus `connect`:

```ts
export function connectNotes(request: Request, workspaceId: string): Promise<Response> {
	return notesManager.http.connect({
		request,
		params: { workspaceId }
	});
}
```

| Route      | HTTP   | Used by                       |
| ---------- | ------ | ----------------------------- |
| `/get`     | `GET`  | scoped value read             |
| `/list`    | `GET`  | paginated collection read     |
| `/add`     | `POST` | create write                  |
| `/mutate`  | `POST` | update/patch write            |
| `/delete`  | `POST` | tombstone/delete write        |
| `/connect` | `POST` | logical realtime subscription |

The batch route (`/api/sync-resource/connect` by default) is separate from the per-manager routes and is `POST` only.

Realtime uses one shared SSE stream plus manager `/connect` routes for logical subscriptions. There is no per-manager
SSE route.

Transport details:

- `list` reads `query` from the URL search parameter as JSON.
- `delete` can read `query` from the URL when no JSON body is present.
- Writes send JSON bodies shaped like `{ input }`, `{ query, input }`, `{ query }`, or arrays of those shapes.
- Protocol parameters such as `clientId` and `mutationId` are excluded from resource query parameters.
- `x-client-id` identifies the browser runtime for optimistic finality origin checks.
- `x-mutation-id` is generated by the store for writes.
- The manager reads `after` from the query string for replay and `subscription` for the logical subscription holder.
- When a host passes `options.signal`, the manager composes it with `request.signal`; either signal cancels the same
  operation, including when either one is already aborted.

If a framework pre-reads the request body, its adapter must rebuild a clean `Request` before calling the manager.
Manager parsing remains the single synchronization transport boundary.

### Effect Server API

Use `sync-resource/server/effect` when resource IO and manager hooks are Effects. Its `resource` and `manager` exports
retain the same schemas and protocol behavior as `sync-resource/server`, while direct operations use the typed Effect
failure channel and caller requirements:

Effect is an optional peer dependency (`effect >=4.0.3 <5`): install it only for this explicit entry point. Core,
shared, client, and Promise-native server imports never load Effect.

```ts
import { eq } from 'drizzle-orm';
import { Effect } from 'effect';
import { syncError } from 'sync-resource/server';
import { manager, resource } from 'sync-resource/server/effect';

import { Database, notes } from './db.js';

const notesResource = resource(noteParamsSchema, (method) => ({
	list: method.list({
		query: notePageQuerySchema,
		output: notePageSchema,
		handler: ({ params, query }) =>
			Effect.gen(function* () {
				const db = yield* Database;
				const items = yield* Effect.tryPromise({
					try: () =>
						db.select().from(notes).where(eq(notes.workspaceId, params.workspaceId)).limit(query.limit),
					catch: (cause) => syncError('internal', 'Notes read failed.', { cause })
				});
				return { items };
			})
	})
}));

const program = Effect.gen(function* () {
	const notesManager = yield* manager({
		key: 'notes',
		resource: notesResource,
		authorize: (context, params) => workspaceAccess(context, params), // returns an Effect
		scope: (params) => params.workspaceId
	});

	return yield* notesManager.bind({ workspaceId }).list();
});
```

`manager(...)` is an Effect that requires the services its hooks use; `resource(...)` is a plain constructor. The
manager's `.http` handlers and `.type` work exactly as in the Promise API.

Effect resource handlers return a bare output or structured resource output. Expected failures use the Effect failure
channel rather than `SyncResult`. Their `self`, direct resource, and bound manager methods are Effects. Every method exposes
the union of the resource's handler and source-commit service requirements, so sibling `self` calls and manager-bound calls
retain the complete requirement type.

Direct resource operations provide the caller Context to handlers, batch handlers, `self` calls, and source commits.
Resource-level telemetry and `handleError` deliberately run with `Context.empty()` and require no services; they receive
the typed resource telemetry data but cannot read caller services.

Manager operations merge the caller Context with the manager's long-lived base Context for handlers, commits,
authorization, persistence, manager telemetry, and manager error hooks. The base omits the startup `Scope` and parent span
so later calls cannot retain closed scopes or stale trace parents. Context travels through opaque server-owned execution
state, never through public `meta`. A realtime `subscribe` Effect receives its own `Scope`; its finalizers run when the
last manager-owned consumer leaves, including while subscription acquisition is still pending. Detached realtime hooks
use the sanitized manager base. `manager(...)` is therefore an Effect, while `resource(...)` is a plain definition
constructor.

Effect operation options omit `signal` and the opaque execution environment. Fiber interruption owns caller cancellation,
while `timeoutMs` remains a typed kernel timeout. Interruption reaches authorization, persistence reads, handlers,
`self` calls, and source commits, and waits for their cancellation finalizers and error hooks. After a source commit
succeeds, required persistence finality finishes before interruption completes; this prevents a committed mutation from
losing its finalized record or envelope. Manager telemetry and error hooks receive typed `aborted` cancellation while the
interrupted Effect caller retains its Interrupt Cause.

A Cause becomes a typed `SyncError` failure only when it contains exactly one expected SyncError failure. Composite Causes,
defects, and unexpected interruptions retain their full Cause for direct Effect calls; HTTP still converts them to the
kernel's internal-error response. A failing detached `stream.onScopeIdle` hook is reported once through `handleError` when
provided. Failure of that terminal error hook is contained rather than recursively reported.

The same entrypoint mounts the existing Web handlers in Effect's unstable `HttpRouter`. It preserves the original request
body, headers, and abort signal; it does not parse, authorize, or otherwise reinterpret a sync request. Route Context is
threaded to Effect resource handlers.

```ts
import { Effect, Layer } from 'effect';
import { HttpRouter } from 'effect/http';
import {
	httpSharedSyncConnectRoute,
	httpSharedSyncReleaseRoute,
	httpSharedSyncStreamRoute,
	managerHttpRoutes
} from 'sync-resource/server/effect';

const SyncRoutes = Layer.mergeAll(
	HttpRouter.addAll([
		httpSharedSyncStreamRoute('/api/sync-resource/stream'),
		httpSharedSyncReleaseRoute('/api/sync-resource/release'),
		...managerHttpRoutes({
			manager: notesManager,
			path: '/api/workspaces/:workspaceId/notes/sync',
			params: () => Effect.map(HttpRouter.params, ({ workspaceId }) => ({ workspaceId }))
		})
	]),
	httpSharedSyncConnectRoute('/api/sync-resource/connect')
);
```

`httpSharedSyncConnectRoute(path)` is a Layer that requires the `HttpRouter`. It dispatches every batched connect
through that router's full handler (`router.asHttpEffect()`), so route middleware provided to the layer and global
middleware, such as authentication, run once per item, and `params`/`context` resolve against each item's own path.
Provide the same route middleware to it that you provide to the manager routes. The dispatch reuses the request's
Effect context rather than creating a runtime.

`managerHttpRoutes` mounts only the manager methods that exist: `get`, `list`, `add`, `mutate`, `delete`, and `connect`.
The `params` and optional `context` resolvers are Effect values, so application authentication and path decoding
remain in the host router rather than being duplicated by Sync Resource.

The adapter does not create a `ManagedRuntime`, accept a `Layer`, or own another runtime lifecycle. For Web-native request
sources, Effect returns the original `Request`; server-side route interruption therefore cannot replace its signal, though
client abort still reaches the kernel. Node-native HTTP requests receive the adapter signal. While a kernel handler is
pending, route interruption cancels that Web request and waits for the kernel promise and its cancellation finalizers to
settle. Kernel-internal defects keep the plain API contract and surface as typed `internal` failures; defects raised by
Effect resource handlers are restored as defects for direct Effect calls and become internal HTTP responses at the
transport boundary.

## Realtime Protocol

The browser transport uses one physical stream for the browser session and logical subscriptions per manager/scope.

Before touching stream behavior, read `src/server/streamMultiplexer.ts`, `src/client/runtime.ts`, and
`src/shared/protocol.ts`.

Manager `stream.maxEventBytes` is the logical envelope-size allowance when a manager legitimately emits larger
envelopes. Because the physical stream is shared, the stream uses the largest registered manager allowance to decide
whether an envelope is allowed at all; it counts the envelope's JSON bytes, not its framing. Envelopes larger than the
256 KiB SSE frame limit are split into `sync-chunk` frames on the wire and reassembled by the client runtime before
normal `SyncEnvelope` validation and dispatch. A chunk set is named by a short counter (the client compares ids only
inside one stream), so every chunk frame fits the frame limit however long the envelope's cursor or scope is (a `head`
frame carries the scope too and is skipped when it would not fit). The limit must
be a finite number above 0 and at most 1 MiB, the largest encoded envelope the client accepts; creating a manager with
another value throws.

Default route shape:

```txt
POST /api/sync-resource/stream
POST /api/sync-resource/release
POST /api/sync-resource/connect
POST <manager-sync-route>/connect
```

The `sync-resource` route and internal coordination namespace are compatibility-sensitive protocol state.
Changing the default stream path, cache-key prefix, browser storage keys, broadcast channel, lock name, or server
realtime channel prefix would disconnect existing clients and rolling server deployments. New applications can choose
different stream, connect, or release URLs explicitly through `configureSync(...)`.

The physical stream carries envelopes:

```ts
interface SyncEnvelope {
	readonly managerKey: string;
	readonly scope: string;
	readonly cursor: string;
	readonly pos?: SyncPosition;
	readonly sourceMutationId?: string;
	readonly sourceClientId?: string;
	readonly changes: readonly SyncChange[];
	readonly signals?: readonly SyncSignal[];
	readonly reset?: ResetManifest;
	readonly metrics?: readonly CostMetric[];
}
```

`pos` is `readonly [epoch: string, seq: number]`: where a committed state envelope sits in its scope's log (see the
persistence contract). A read envelope carries `pos` only as Read positions describes, so none when the persistence has no `head`. An envelope
without `pos`, such as one from a persistence that assigns none, is still valid.

Rules:

- Never open one physical stream per store, manager, or project.
- Stores for the same manager/scope/connect URL in a tab share one logical subscription. It has exactly one holder, a
  random id sent as the `/connect` URL's `subscription` parameter, and one registration at a time; reopening a closed
  subscription creates a new id.
- Closing the last subscriber releases its holder through `releaseUrl` after that holder's connect requests settle on
  the network. The server stops routing a scope to a transport when its last holder leaves.
- Releases are keepalive requests of at most 64 ids, so a page exit does not cancel one in flight. Non-persisted
  `pagehide` and runtime disposal also release every held id. Releases are best-effort; transport teardown or its TTL clears every remaining holder, including anonymous registrations without
  a `subscription` parameter.
- A store serves one scope for its life (`params` is fixed at creation). A different scope is a different store, created
  once its params are known.
- Reconnect re-registers active logical subscriptions from the cursors their subscribers hold.
- The registration cursor is read when the request is built, never earlier (`subscribe` also reads a joiner's cursor and
  position once, to decide whether the registration serves it), and copied into values the plan owns. A subscriber
  reports the position of the envelope its `getCursor()` names through `getPosition()`; the two must describe the same
  checkpoint. The plan of a registration is the epoch (`pos[0]`) of the first subscriber that has a position and whose
  cursor the server has not refused (see below), registered from the cursor of the lowest `seq` of that epoch among
  those subscribers; with no position at all it is the first such subscriber's cursor (or none). A registration that
  left a subscriber unserved passes its cursor over: a subscriber that still reports that cursor names the epoch only
  when no other positioned subscriber can, so the subscriber that was told to read again decides the next registration
  and one that holds an epoch the server no longer has cannot decide every time, whether or not the server's refusal
  ever arrives. A subscriber the plan fits is served by the registration: one with a position of the plan's epoch (the
  store drops what it already holds by `seq`), one with no cursor at all (it has read nothing and gets live delivery),
  and, on a plan without positions, one whose cursor equals the plan's. A subscriber the plan does not fit (a store
  holding an old log's position, a raw subscriber with another cursor) gets no registration of its own: once a
  registration request is confirmed it receives one reset envelope through its own `onEnvelope`, to it only
  (`reason: 'retention_gap'`, no `previousCursor`; its cursor is the one the entry last registered with or, if later,
  that of the last envelope it delivered without a position, and empty when it has neither). A store turns it into a
  read of every loaded view, so the reads that follow bring it current. Each successful request of a round tells the
  subscribers it does not serve that are still installed; a subscriber replaced by a `subscribe` with the same handler
  is not told. `onReconnect` is called only for the physical reconnect of the stream. On a scope with positions, a
  subscriber that has no cursor may receive an envelope more than once; its `pos` tells. A store that holds a position
  applies by it (ignores what it holds, applies the next), so the transport never has to prove who received what.
- A `retention_gap` reset the server sends for a registration reaches every subscriber of the entry, like any envelope;
  nothing isolates a subscriber that holds an old cursor from it. The entry remembers the cursors the server refused (the
  `previousCursor` of such a reset) for as long as a subscriber still reports one. A subscriber that reports a refused
  cursor decides nothing for the plan, never fits it and receives the reset envelope above at every confirmed
  registration, until its cursor changes; the first other positioned subscriber names the epoch. Once the server has
  refused every cursor the subscribers hold, the registration carries none. A registration whose own cursor the server
  refused replayed nothing, so a joiner that holds a cursor gets the reset envelope from it instead of being counted as
  served.
- Demand for a registration is never lost. A joiner whose position of the subscription's epoch is below the highest
  position the subscription delivered in it (a duplicate or older envelope never lowers it; before a delivery, the
  lowest position it registered from) makes one more registration follow, from the lowest position; an equal position
  needs nothing. A joiner the plan does not fit (another epoch, or without a position and with a cursor other than the last
  unpositioned envelope's or the registration's) gets the reset envelope and no registration, as above. Every call of the
  optional `RuntimeTransport.requestReplay({ connectUrl, managerKey, scope })` (found by the identity `subscribe` used,
  not the scope the server confirmed) registers the scope again from its subscribers' lowest position. A demand that
  arrives before the next registration reads its subscribers, or while its request waits for a retry, is covered by that
  registration, which reads the subscribers when it is built; one that arrives while they are read (from a cursor
  getter), after the plan was captured, or while the request is in flight, makes one more request follow it, built after
  the demand. A request that failed waits for its
  retry backoff even when a replay was requested meanwhile. A new subscriber that joins meanwhile registers at once.
- The `head` event (`{ managerKey, scope, pos }`) announces a scope's newest position. The runtime hands it to the
  confirmed subscribers of the scope through `onHead(pos)`. The newest head of each scope that arrives before the server
  confirms a subscription's scope, or while a registration of it is being built or is in flight (the first one or a
  re-registration), is kept and handed over when the registration settles confirmed, after its last request, also after
  a failed request and its retry; one that arrives while a confirmed scope's registration waits for its retry is handed
  over at once, ahead of the kept one. A physical reconnect clears the kept heads. A head is not a replay request: a
  store that sees `pos` ahead of what it holds records recovery debt, and its own scheduler later asks for a replay and,
  failing that, reads every view again (see Ordered Application). Heads only shorten the time a lost tail goes
  unnoticed, and without a later envelope, acknowledgement, read or reconnect a head can be the only sign of a lost
  tail; the transport still never depends on one arriving. The owner tab relays heads to follower tabs on the same
  BroadcastChannel, as `{ type: 'head', managerKey, scope, pos }` records; a follower dispatches them the same way and
  sends its own `/connect` for a replay. A malformed head is ignored.
- The tab that owns the physical stream sends its first `/connect` registrations after the first stream attempt
  resolves (opened or failed), so a registration is never sent twice for one stream. Follower tabs register immediately.
  The attempt to own the stream holds its own wait, lock release, request and relay channel, and every continuation
  (a Web Locks answer, response headers, an `onReconnect` that ends the attempt) acts only while its attempt is the
  live one; an abandoned attempt settles nothing of its successor.
  A `subscribe` call therefore resolves no earlier than the owner's first stream response, unless its signal aborts
  first. `subscribe` reads the caller's options object once, before anything installs. A signal aborted before the
  subscription installs, by reading an option, by the subscriber's `getCursor` or `getPosition`, or by the runtime's
  `createId`, makes `subscribe` answer `aborted` and installs nothing, starts no stream and sends no request. A
  `getCursor` or `getPosition` that ends the subscription as its registration is built (they are read live then) sends
  no `/connect` either.
- The tab that becomes stream owner mints a fresh transport id, stores it in `localStorage` (`sync-resource:transport-id`)
  before it opens its stream, and sends it on its requests, so browsers that share stored state never share an id.
  Follower tabs read the stored id at each registration, including the re-registration after the owner's reconnect.
  An owner that reconnects after a dropped stream keeps its id. An ownership attempt whose last subscriber left
  meanwhile (during `createId`, or before a Web Locks request answered or failed) publishes no id and starts no stream.
- The owner tab relays each envelope's JSON text to follower tabs on the `sync-resource:v2:transport` BroadcastChannel (and
  its heads, below).
  A follower parses and validates it like a stream frame. Tabs of 2.2 and 2.3 share this channel; tabs running a
  different relay version use a different one, so they share no envelopes until the older tab reloads.
- A failed `/connect` keeps the logical subscription and retries registration with backoff (1s doubling to 30s) until it succeeds, the stream reconnects, or the last subscriber leaves. The error surfaces as the store error, not in `hydrate()`'s result, and clears when a retry registers (a custom transport calls the optional `onRegistered` subscribe callback for that). The registration settles from the server's answer alone: `onRegistered` and `onHead` callbacks run after it, and `onReconnect` callbacks run when the stream reconnects, before the replacement registration reads its subscribers; each runs in isolation, and one that throws changes neither the registration nor the stream. Its error is rethrown from a microtask, so it surfaces as an uncaught error of the host: in Node that can end the process, and a browser `unhandledrejection` handler does not see it (it is not a rejection). The reset envelope a subscriber the registration does not serve receives through `onEnvelope` follows the same policy. A throwing `onEnvelope` for an envelope the stream delivers keeps its own policy: it ends the physical stream, and the transport reconnects and every subscriber registers again. Its code is the one in the server's error body; a failure with no sync error body (such as a proxy answering 401 or 503) is classified by its HTTP status.
- Connect and release requests have a 30-second timeout covering headers and response body handling. The timeout timer
  is cleared when the request completes or fails; release responses have their unread bodies cancelled.
- Registrations are batched by default; see [Batched registration](#batched-registration).
- Replay/reset remains per logical scope through durable outbox cursors. An unknown cursor, or more pending envelopes than
  `replayLimit`, produces a reset instead of a partial replay.
- Every registration that carries `after` starts a replay from that cursor, also when the stream already holds the scope
  for the same or another holder. Replays of one scope on one stream are sent one after another, in the order their
  registrations arrived, and the live envelopes published meanwhile follow the last of them in order; an envelope a
  replay sends replaces its buffered live copy. Replayed envelopes, a retention-gap reset and the buffer drain each wait
  until the stream's queue is below 64 KiB, so a slow reader paces them. A replay belongs to the holder that asked for
  it: releasing that holder, or a newer registration of the same holder for the scope, cancels its outbox read and it
  sends no envelope or reset of its own (not a `replay_failed` reset if its read rejects as it is cancelled), while
  other holders keep the scope and the buffered live envelopes still go out. When the cancelled replay was the last
  running replay of the scope, the stream samples the scope's head for the holders that still keep it (see the head
  sample below). Releasing the
  scope or closing the stream cancels every pending outbox read, ends the waits and drops the buffer; a failed replay
  ends the scope the same way before anything else is sent.
- An envelope with a `pos` is always sent to every registration that replays it, also when the stream carried it before
  for another store, and a live one is sent directly. An envelope without `pos` keeps a per-stream window of replayed
  cursors (4096): the stream sends such a cursor once after a replay carried it.
- When a scope's replays end, and on each heartbeat for every held scope with no replay running, the stream sends
  `event: head` with `{ managerKey, scope, pos }` from the persistence's `head`. A persistence without `head` sends none.
  A sample is discarded when the stream closed, the scope was released (even if it is held again) or a replay of the scope
  started before it resolved; at most one is in flight per scope and stream, and the ping never waits for one. A failed
  `head` read reports through the manager error hook with method `stream.head`.
- See [Ordered Application](#ordered-application) for which envelopes are applied again over a read's answer.
- `/connect` returns the authoritative encoded scope. The client delivers envelopes only to subscriptions whose scope
  the server has confirmed; envelope traffic never establishes scope. Each unconfirmed subscription buffers up to 256
  envelopes for its manager; if more arrive before the server confirms the scope, the buffer is dropped and, on
  confirmation, every subscriber of the subscription (raw subscribers too) receives one synthetic `retention_gap` reset
  envelope (no `previousCursor`; its cursor is the registration's, or empty) through `onEnvelope`, so it re-reads; a
  subscriber the plan does not fit then also receives its own reset, as above. Confirmation otherwise delivers only
  matching buffered envelopes, in arrival order. Failed, aborted, or restarted registrations discard their buffers; the
  next `/connect` uses the subscribers' cursors for replay. Confirmed scopes remain confirmed across stream reconnects.
- Each pending `/connect` wait is independently abortable; cancelling one waiter does not cancel establishment while
  another consumer still owns it.
- After the last transport releases a scope or disconnects, its manager's `stream.idleTtlMs` starts (default 60 s).
  No idle timer is armed when the manager has no realtime bus, persistence `pruneScope`, or `stream.onScopeIdle` hook.
  Manager `stream.onScopeIdle` only releases manager-owned ephemeral per-scope memory. Idle cleanup is routed only to the manager that owns that encoded
  scope. When a scope goes idle, the manager also drops its mutation records
  from memory persistence and releases the scope's realtime bus subscription; `MemoryManagerOutbox` keeps only the
  scope's newest cursor as a checkpoint and no envelope, and `latestCursor` for that scope returns the checkpoint, not
  the origin. A client exactly at the checkpoint replays nothing and the scope keeps its epoch and sequence, while any older
  cursor and the scope origin reset and repair. The origin is per `MemoryManagerOutbox` instance, so one from another process resets. The memory outbox keeps
  at most 4096 scopes and drops the least recently written. Dropping a scope gives the instance a new origin only when
  that scope's history began at the current origin; a client returning to a dropped scope, or holding an origin cursor
  from before that rotation, receives a reset and refetches. A dropped scope that returns starts a new epoch.
- Shared-stream replay failure ends the scope's buffered live envelopes, emits a `replay_failed` reset when possible and
  closes the stream so reconnect/repair owns recovery; it then reports through the manager error hook with method
  `stream.replay`, which never delays the reset. Physical disconnect
  cancels pending replay through the physical response stream's owned signal, clears replay buffers, and is normal
  termination rather than a reported failure.
- Ping events are ignored.
- A sync frame the client cannot use ends the physical stream, and the runtime reconnects and re-registers each subscriber
  from its cursor. Such frames are a `sync` event that is not a valid `SyncEnvelope`, a malformed `sync-chunk`, a chunk
  with empty data, an index outside its total or a total beyond the 16 chunks of a 1 MiB envelope, a chunk
  whose total, `totalBytes` or index disagrees with its set, a repeated chunk with different data, a reassembled set
  whose joined UTF-8 length differs from `totalBytes` or that is not a valid envelope, a chunk of another set or a whole `sync` event
  while a set is incomplete (the server sends an envelope's chunks as one contiguous group, so the runtime holds one
  set; pings and heads between them are fine), chunk data whose characters (UTF-16 units, each at least one byte)
  add up to more than `totalBytes` (rejected at that chunk), and a frame over the SSE frame bound. Relayed envelope JSON and non-finite owner-lock expiries are discarded before they affect client
  state.
- Server streams use bounded event size, heartbeat, stale transport TTL, and per-transport/IP limits.
  A stream closes when the frame it is about to queue would bring its queued bytes above 16 MiB, or when the live
  envelopes buffered behind a replay exceed 16 MiB (two separate limits); the client
  reconnects and replays or repairs. Request abort, reader cancellation, oversize, backpressure, and enqueue failure all
  perform the same idempotent cleanup; a stream whose first frame cannot be queued ends without a heartbeat or
  abort listener installed.
- Client SSE limits count UTF-8 bytes, each concurrently read stream owns its stateful decoder, and every exit of a
  stream read cancels its body, also when a custom `fetch` ignores abort. Each stream attempt owns its response: one that
  arrives after its attempt ended is cancelled and changes nothing (no re-registration, no settled wait, no relay).
- The connection cap is per browser transport id plus IP. This limits duplicate streams from one browser session without punishing many real users behind one NAT. It is not a standalone per-IP abuse ceiling.
- Stream close/cancel clears per-stream cursor replay buffers immediately, so high-fanout connections do not retain cursor bookkeeping after disconnect while waiting for GC. The per-stream cursor window holds only replayed cursors of envelopes without a position, so live sends add no retained memory per stream.

Realtime is required, but correctness comes from cursor replay and repair. A missed SSE event is not data loss if the outbox can replay or trigger reset.

## Cross-Process Realtime

Use a manager realtime bus to publish committed envelopes to other API processes:

```ts
import { createPubSubManagerRealtimeBus } from 'sync-resource/server';

const realtimeBus = createPubSubManagerRealtimeBus({
	transport: {
		publish(channel, payload) {
			return redis.publish(channel, payload);
		},
		subscribe(channel, onPayload) {
			return subscribeWithRedis(channel, onPayload);
		}
	}
});

export const notesManager = manager({
	key: 'notes',
	resource: notesResource,
	authorize,
	scope: (params) => params.workspaceId,
	realtimeBus
});
```

The transport wrapper can be Redis, NATS, Azure Service Bus, or another pub/sub system. Bus failures must not invalidate
committed writes; durable outbox replay is still the correctness backstop.

One manager-owned entry coordinates each scope. Successful shared-stream `/connect` calls retain one deduplicated lease
until that scope becomes idle. Concurrent consumers share one subscription establishment. Each waiter can cancel
independently; only the last lease leaving aborts a pending establishment or runs the acquired unsubscribe function.

The manager publishes every committed envelope to the bus and holds the subscription for connected scopes, but it passes
the bus a no-op envelope callback. A shared stream delivers the envelopes this process commits; envelopes that arrive
from the bus are not forwarded to it. Sync Resource targets a single server instance, and a client reconnecting after a
gap recovers through outbox replay and reset.

`ManagerRealtimeBus.subscribe` and `ManagerRealtimePubSubTransport.subscribe` receive an optional third
`OperationExecution` argument. Implementations must observe `execution.signal` while acquiring the subscription and stop
the underlying work when it aborts. The Effect adapter uses that signal to interrupt the acquisition fiber and close its
Scope, so even a never-settling Effect runs its finalizers when the last lease leaves.

A failed shared establishment is reported once with method `realtimeBus.subscribe` and remains retryable by the next consumer. A failed unsubscribe is
reported once with method `realtimeBus.unsubscribe` and is terminally contained. A failed best-effort publish is reported
once with method `realtimeBus.publish`; neither failure invalidates a committed write.

### Batched registration

The browser sends every registration queued in the same microtask as one `POST /api/sync-resource/connect` request. A
page boot that opens 13 stores sends one request. The body lists each registration's manager `/connect` URL, including
its `after` replay cursor:

```json
{ "connects": ["/api/notes/sync/connect?after=cursor-1", "/api/tasks/sync/connect"] }
```

The server (`httpSharedSyncConnect` or `httpSharedSyncConnectRoute`) runs each item as a `POST` through the application's
normal per-manager connect route, forwarding the request headers (`x-sync-transport-id`, `x-client-id`, cookies,
authorization) minus `content-length`, `content-type`, and `transfer-encoding`. It answers `200` with one result per
item, in request order:

```json
{
	"results": [
		{ "status": 200, "body": { "isOk": true, "isError": false, "value": { "scope": "..." } } },
		{ "status": 401, "body": {} }
	]
}
```

Each `body` is exactly what the manager's `/connect` route returned, so the client applies its normal connect handling
per item. A failed item fails and retries alone with the usual registration backoff; a failed or malformed batch
response fails and retries every item. A dispatch that throws becomes `{ status: 500, body: <internal error> }` for that item only.

Rules:

- A body is rejected with `400` unless `connects` is an array of 1 to 64 relative paths that start with a single `/`,
  stay on the request's origin, and end in `/connect`. The client sends a larger queue as several requests of at most 64.
- An item aborted before the flush is not sent. An item aborted after the flush is still sent and its result is ignored.
- The client sends each store URL on the batch route's origin as its path. A store URL on another origin connects directly.
- While any store read is in flight the transport holds queued registrations (`RuntimeTransport.holdRegistrations`, optional for custom transports) and sends them together a task after the last read ends, or after two seconds. A boot whose stores finish their reads at different times still sends one request; each read's replay cursor covers the wait.
- Registrations still wait for the owner's first stream attempt, so a boot sends one batch. Reconnect re-registrations
  batch the same way.

### Releasing logical subscriptions

The runtime sends `POST /api/sync-resource/release` (or `releaseUrl`) with `{ releases: string[] }`. Each request
contains 1 to 64 non-empty holder ids and requires `x-sync-transport-id`; invalid requests return `400`. Unknown ids
and ids belonging to another transport are no-ops. Success returns `200` with `{ isOk: true, isError: false, value: null }`.
Releases use their own requests, never batch connect bodies, even when both queues flush together.

An unmounted release route (`404`) only leaves scopes routed until transport teardown or TTL. Releases are
best-effort and are not retried.

## Frontend Runtime Configuration

Configure sync once near app startup:

```ts
import { configureSync } from 'sync-resource/client/core';

import { IndexedDbCacheAdapter } from './syncResourceIndexedDbCache.js';

const DAY = 24 * 60 * 60 * 1000;

configureSync({
	fetch: globalFetch,
	streamUrl: '/api/sync-resource/stream',
	connectUrl: '/api/sync-resource/connect',
	releaseUrl: '/api/sync-resource/release',
	cache: {
		adapter: new IndexedDbCacheAdapter('Sync Resource', 'store'),
		ttlMs: 14 * DAY
	}
});
```

Cache adapter shape (the application implements it, typically over IndexedDB):

```ts
interface CacheAdapter {
	get<TValue>(key: string): Promise<CacheItem<TValue> | undefined>; // CacheItem is { value, expiry }
	set<TValue>(key: string, value: CacheItem<TValue>): Promise<void>;
	del(key: string): Promise<void>;
	deleteExpired?(now: number): Promise<void>; // optional: removes expired snapshots, see Rules
}
```

Runtime options:

- `streamUrl` defaults to `/api/sync-resource/stream`.
- `connectUrl` defaults to `/api/sync-resource/connect`, the batch connect route.
- `releaseUrl` defaults to `/api/sync-resource/release`; mount it even with `batchConnect: false`.
- Default client, transport, subscription, and mutation ids each use independent cryptographic randomness. A custom
  `createId` must preserve uniqueness and keep transport and subscription ids unguessable from public client ids.

Rules:

- Do not pass runtime/fetch/transport/cache adapter into individual stores.
- The app fetch/auth/session-cookie behavior belongs in one `configureSync(...)`.
- The cache adapter is app-wide.
- A snapshot is deleted when its store reads it after expiry. An adapter that implements the optional `deleteExpired(now)` also removes expired snapshots of scopes that are never opened again: the runtime calls it once, 60 seconds after `configureSync` unless that runtime is disposed first (`resetSyncConfiguration` or a later `configureSync`), with the current time in milliseconds. The adapter deletes every entry with `0 < expiry < now`, ideally through an index on `expiry` so no values are loaded. Use an adapter store dedicated to Sync Resource. Entries with `expiry: 0` never expire.
- Store-level `cache` is only a policy override such as TTL.
- Store construction must not trigger network requests.
- Store construction can restore cached data in the background for instant UI.
- List stores must define a default `query()`; this is used by hydrate, reconnect repair, and `refresh()` when no explicit query is passed. For no-query list resources, return `undefined` so the request sends no query.
- Browser stores must use IndexedDB.

## Frontend Store API

TypeScript frontends import only manager types. JavaScript frontends use the same runtime API without type imports or
generic parameters.

Before creating or changing stores, read `src/client/store.ts` and `src/client/optimistic.ts`.

```ts
import type { NotesManager } from './notesManager.js';
```

Collection store:

Use a collection store for any UI whose primary surface is rows, cards, or records with independent actions. The
backend `list` handler can flatten rows from an aggregate document; the resource remains the DB/domain boundary.
This collection shape also works when the collection contains exactly one item.

```ts
import { createStore } from 'sync-resource/client/core';

const notes = createStore<NotesManager>(
	{
		key: 'notes',
		params: { workspaceId },
		getUrl(params) {
			return `/api/workspaces/${params.workspaceId}/notes/sync`;
		},
		query() {
			return {
				status: statusFilter(),
				search: searchQuery(),
				limit: 50
			};
		},
		cache: {
			ttlMs: 14 * DAY
		}
	},
	(reconcile) =>
		reconcile.defaults({
			matchesQuery(note, { query }) {
				return note.status === query?.status;
			},
			compare(left, right) {
				return right.createdAt.localeCompare(left.createdAt);
			}
		})
);

notes.items();
notes.refresh();
notes.loadMore();
notes.add({ input: newNote });
notes.mutate({ query: { id: noteId }, input: { $set: { title: 'Renamed' } } });
notes.delete({ query: { id: noteId } });
```

Simple collection usage:

```ts
await notes.hydrate();

const visibleNotes = notes.items();

const firstPage = await notes.refresh();
if (firstPage.isErr()) {
	showError(firstPage.error.message);
}

const nextPage = await notes.loadMore();
if (nextPage.isOk()) {
	render(notes.items());
}

const listMeta = notes.listMeta();
if (listMeta) {
	renderSummary(listMeta.totalCount);
}

const rename = await notes.mutate({
	query: { id: noteId },
	input: { $set: { title: 'Renamed' } }
});

if (rename.isErr()) {
	showError(rename.error.message);
}
```

Simple pagination usage:

```ts
// The configured query() is the default visible list.
await notes.hydrate();

// The store injects the last page cursor internally.
await notes.loadMore();

// A second concurrent list family uses a scoped handle.
const archivedNotes = notes.list({ status: 'archived', limit: 100 });

await archivedNotes.refresh();
render(archivedNotes.items());

await archivedNotes.loadMore();
```

UI code should not pass cursors, page indexes, loaded id arrays, or family keys. It passes only the domain query
that a user understands, such as status/search/limit. Scoped handles are for cases where the UI displays more than
one query family at the same time. Read `store.ts` and `optimistic.ts` before changing this.

Package-level one-value store:

The generic package still supports `get` / `data()` for codebases that edit or display a whole scoped value as one unit.
Use this only when the UI treats the complete scoped value as one unit.
If the UI maps over nested children and mutates them independently, make those children the `list` items instead.

```ts
import type { OrgManager } from './orgManager.js';

const org = createStore<OrgManager>({
	key: 'org',
	params: { orgId },
	getUrl(params) {
		return `/api/orgs/${params.orgId}/sync`;
	}
});

org.data();
org.get();
org.mutate({ input: { name: 'Acme' } });
```

Store methods return `SyncResult`, so UI code should branch with `.isOk()` / `.isErr()`.

## Plain JavaScript Examples

These examples use browser JavaScript directly. The IndexedDB adapter remains application-owned and is passed once
through `configureSync(...)`.

### Create and hydrate a store

```js
import { configureSync, createStore } from 'sync-resource/client/core';

import { cacheAdapter } from './cache.js';

configureSync({
	fetch: (...args) => fetch(...args),
	streamUrl: '/api/sync-resource/stream',
	cache: {
		adapter: cacheAdapter,
		ttlMs: 14 * 24 * 60 * 60 * 1000
	}
});

let status = 'active';

const notes = createStore(
	{
		key: 'notes',
		params: { workspaceId: 'workspace-123' },
		getUrl: ({ workspaceId }) => `/api/workspaces/${workspaceId}/notes/sync`,
		query: () => ({ status, limit: 50 })
	},
	(reconcile) =>
		reconcile.defaults({
			matchesQuery: (note, context) => note.status === context.query.status,
			compare: (left, right) => right.createdAt.localeCompare(left.createdAt)
		})
);

const hydrated = await notes.hydrate();
if (hydrated.isErr()) {
	console.error(hydrated.error);
}
```

Store construction is network-free. `hydrate()` restores cached authoritative state, refreshes from the server, and
starts realtime delivery. It resolves once the read is applied; the registration continues in the background, and the
read's replay cursor covers the time until it completes. `connect()` awaits the registration.

### Render updates with DOM APIs

```js
const noteList = document.querySelector('[data-note-list]');
const pendingLabel = document.querySelector('[data-pending]');

function renderNotes(items) {
	const rows = items.map((note) => {
		const row = document.createElement('li');
		row.dataset.noteId = note.id;
		row.textContent = note.title;
		return row;
	});

	noteList.replaceChildren(...rows);
}

renderNotes(notes.items());

const stopItems = notes.on.items(renderNotes);
const stopPending = notes.on.pending((pending) => {
	pendingLabel.hidden = pending.length === 0;
});
const stopErrors = notes.on.error((error) => {
	if (error) {
		console.error(error);
	}
});

window.addEventListener(
	'pagehide',
	() => {
		stopItems();
		stopPending();
		stopErrors();
		notes.dispose();
	},
	{ once: true }
);
```

Typed event slots notify only the state that changed. Each subscription returns an unsubscribe function, and
`dispose()` releases transport, timers, repair work, and subscriptions owned by the store.

### Write and paginate without a framework

```js
const created = await notes.add({
	input: {
		id: crypto.randomUUID(),
		title: 'First note',
		status: 'active'
	}
});

if (created.isErr()) {
	console.error(created.error);
}

const renamed = await notes.mutate({
	query: { id: 'note-123' },
	input: { $set: { title: 'Renamed' } }
});

if (renamed.isErr()) {
	console.error(renamed.error);
}

const nextPage = await notes.loadMore();
if (nextPage.isErr()) {
	console.error(nextPage.error);
}

status = 'archived';
const archived = await notes.refresh();
if (archived.isErr()) {
	console.error(archived.error);
}
```

Writes update visible state optimistically when identity and patch information are available. The returned HTTP result
is an acknowledgement; authoritative envelope or reset coverage determines finality.

## Framework Adapters

The plain JavaScript API in this guide is the behavioral reference for every adapter. Framework adapters create the
same core store and change only reactive reads and lifecycle ownership:

| Core JavaScript | Solid         | Vue               | React            |
| --------------- | ------------- | ----------------- | ---------------- |
| `items()`       | `items()`     | `items.value`     | `useItems()`     |
| `data()`        | `data()`      | `data.value`      | `useData()`      |
| `isPending()`   | `isPending()` | `isPending.value` | `useIsPending()` |
| `list(query)`   | `list(query)` | `list(query)`     | `useList(query)` |
| explicit owner  | Solid owner   | Vue effect scope  | explicit owner   |

- [Solid adapter](./solid.md)
- [Vue adapter](./vue.md)
- [React adapter](./react.md)

Actions such as `hydrate`, `refresh`, `loadMore`, `add`, `mutate`, and `delete` keep their names and `SyncResult`
behavior. Each adapter exposes the underlying store as `store.core`. Framework peers remain optional, and importing
`sync-resource/client/core` does not load a framework.

### Custom Adapter Authoring

`sync-resource/client/core` exports `bindStoreEvents`, `StoreAdapterEventSinks`, `StoreAdapterEventSource`,
`StoreActionMethods`, and the conditional `StoreWith*` types. These keep custom adapters tied to the public store
contract without importing client internals. Live-only signals remain dynamically keyed and are subscribed through
`store.on.signal(type, callback)`.

## Store State And Events

Core store exposes:

```ts
interface StoreSnapshot<TManager> {
	readonly data: OutputOf<TManager, 'get'> | undefined;
	readonly items: readonly CollectionItem<TManager>[];
	readonly listMeta: CollectionMeta<TManager> | undefined;
	readonly pages: readonly PageState[];
	readonly pending: readonly PendingCommand[];
	readonly hydrating: boolean;
	readonly refreshing: boolean;
	readonly disposed: boolean;
	readonly error: SyncError | null;
}
```

It also exposes typed event slots:

```ts
store.on.data((data) => {});
store.on.items((items) => {});
store.on.listMeta((meta) => {});
store.on.pages((pages) => {});
store.on.signal('user-event', (payload) => {});
store.on.pending((pending) => {});
store.on.hydrating((hydrating) => {});
store.on.refreshing((refreshing) => {});
store.on.error((error) => {});
```

Use `on.signal(type, callback)` for live-only messages. Signal callbacks do not imply hydration, cache writes, pending settlement, or state updates.

The core emits only slots affected by an operation/envelope. For example, if only `hydrating` changes, item
subscribers are not notified. Consumers own equality checks, batching, memoization, and deep/proxy reactivity.

`snapshot()` and coarse `subscribe(snapshot)` read the whole state. Consumers should prefer typed event slots so
unrelated UI subscriptions do not rerun.

## Cache-First Behavior

The client cache defaults to a long TTL, normally two weeks.

Rules:

- If cached data exists, display it immediately.
- If cached data exists and the store is hydrating, show the cached data plus a background refresh indicator.
- If no cached data exists and hydration is in flight, show loading UI in the content area.
- If no data exists and hydration is not in flight, show empty/no-data UI.
- Store construction is network-free.
- `hydrate()` restores cache, reads from server, persists fresh authoritative state, and starts the realtime
  registration without waiting for it. A registration failure is reported as the store error and retried by the
  transport; `hydrate()`'s result reports only cache and read failures.
- Public `hydrate()` is successful-once per store lifetime: concurrent calls share the active attempt, later calls
  reuse a completed success without a read (they only resubscribe a failed registration), and failed attempts remain
  retryable. `isHydrating()` stays true through cache restore and the authoritative read.
- Reconnect catch-up forces a new authoritative hydration even after public hydration succeeded. Explicit `refresh()`
  and repair/reset reads also remain independent of the public hydration success.
- `restore()` only loads authoritative cache, once per store: every call shares the constructor's read, and only a failed read runs again. In-memory pending commands are preserved, but pending commands are not restored from IndexedDB.
- `connect()` attaches realtime from the current cached cursor without forcing a server refresh. It and `hydrate()` also
  hand the stale views a restored snapshot holds to the repair scheduler; construction itself reads nothing.
- IndexedDB stores only last-success authoritative state. Optimistic pending commands stay memory-only.
- A snapshot holds `baseData`, the loaded `baseItems` once, and per query family (at most 8) its ids, page records (cursors, completeness,
  staleness, size, source), sort flag and meta, plus the active family and cursor, and the stream position the cursor
  belongs to while the store holds one. A restored position puts the store at it, so `connect()` registers from it; a
  snapshot without one restores a store that holds none. A restore that finishes after the store subscribed joins the
  ordered stream like an established position: it takes over a head received before it, asks the transport for a replay
  once (a head of another epoch resets instead), and reports what the snapshot or the head leaves owed. When the `get` view is loaded it also
  holds the query that view was read with and the id of the row it last held, also for an empty (`null` or `undefined`)
  value, so a restored `get` view is loaded and repairs with that query, and becomes the selected one, even when the
  restore's join resets it, unless a read is in flight (the selection stays as it was); a `get` query that was selected but not yet read owns no saved value. A `get` store keeps the
  key `<scope>:view:v2`, so the `get` snapshot of an older version is read; a list store saves under
  `<scope>:view:v2:<default query at construction>`, where the default query is serialized stably: a later `query()`
  result does not re-key the store, and list stores that differ only by default query keep separate snapshots. A list
  store never reads a snapshot an older version saved under `<scope>:view:v2`: it refetches. A restored list store shows
  its default query's family, empty when the snapshot lacks it; only a snapshot with no family at all shows its saved
  base items.
- The store records whether its state holds authoritative data (an applied read, live envelope, or write response). A
  cache restore only applies while it does not, so neither a reconnect hydrate (even after a failed read) nor the
  constructor's cache read that finishes late puts an older, debounced cache entry over newer state. A store serves one
  scope for its life; a different scope is a different store.
- Cache writes use one timer, armed by the first dirty event and set to 250 ms. Later dirty events do not reset it, so bursts and continuous realtime traffic write at most once per 250 ms. A change is marked unsaved before its listeners run, so a listener that disposes the store still gets it written. Events that arrive during an in-flight write arm the next timer after the current write completes, also when that write fails (a disposed store writes them at once). Otherwise a save that fails leaves the same state marked unsaved, with no retry timer of its own: the next change or `dispose()` writes it. `dispose()` writes only state not yet saved successfully, so a disposed store with nothing new does not rewrite its snapshot. No snapshot is written while any view is stale (see Pagination And Repair), so its cursor never lies past data that still needs repair; the cache keeps the last consistent snapshot, and the snapshot of the repaired state is written once no view is stale. The store passes plain values to the cache adapter; the adapter/library owns IndexedDB storage details.

A common wrapper component can derive UI state from `data/items`, `isHydrating()`, `isRefreshing()`, `isPending()`, and `error()`. Do not duplicate derived booleans in the store unless there is a real runtime reason.

## Optimistic Writes, Finality, And Rebase

Optimistic flow:

```txt
apply local pending patch
send manager write
ACK keeps command finalizing
authoritative envelope settles finality
rollback or repair on failure
```

HTTP success is not finality. Finality means the client has authoritative delta/reset coverage for the write. A write
whose handler returns no changes has nothing to cover: the server records it as `acknowledged`, and its response settles
it and rolls the optimistic change back.

Rules:

- Client can show optimistic state immediately.
- Optimistic `add` needs a client-known item identity in the write input, or an explicit reconcile `itemId` that can derive it. If the server is the only place that creates the id, the authoritative response will add the item later but automatic optimistic insertion cannot happen.
- Pending commands remain tracked until authoritative coverage arrives, or until a response without an envelope settles a
  write that changed nothing.
- Client `mutate` writes with known target ids apply optimistic patches to only those visible items before re-positioning them in sorted collections.
- Optimistic `mutate` is patch-based: the client applies the write `input` to the visible target item before the server responds.
- A write whose target ids overlap an earlier write that has no response yet is sent after that response, so the server receives one item's writes in the order they were made; its optimistic patch still applies at once, and aborting it before it is sent settles it as `aborted` and rolls it back. Writes to other items, and writes with no known target, are sent at once. With the manager's `orderKeys`, an item's writes then commit and publish in that order too.
- If a mutation is expressed as a domain command such as `{ action: 'use' }`, the client cannot infer the UI patch from that command. Include the expected optimistic `$set` / `$unset` fields in `input`, or do not expect automatic optimistic UI.
- External side effects, such as sending an Ask message or starting a backend operation, can run separately. The canonical synced state change should still go through `store.mutate()` immediately when the UI should update immediately.
- A successful write response with an envelope acknowledges its command, which is still pending, and goes through the same
  intake as the stream's envelopes. A store without a stream position settles the command at once. A store that applies
  the stream by position settles it exactly once: when the envelope that names it (its mutation id and this client's
  origin) is applied in order, or when the response's position is one the stream already covers. Until then the
  optimistic effect stays, and a response ahead of the stream raises what the store knows to exist, so recovery is owed
  even with no view loaded. A response never brings back a command that its envelope already settled, or a reset did.
- A transport reset, another epoch, or recovery giving up (the stream is abandoned) settles the commands the server
  acknowledged, which the reads that follow cover, and keeps the commands without an answer: their response settles them.
  A resource's `reset` change is an ordinary positioned envelope: applied in order it marks the views stale and settles
  no command except the one its own `sourceMutationId` names, so an acknowledged write waiting at a later position stays
  optimistic until its own envelope applies. A late
  response for a command that already settled is dropped; it cannot rewrite newer data or move the cursor back.
- Remote changes apply to the authoritative base.
- Pending local patches replay over the newest authoritative base.
- Local origin metadata prevents reapplying the same optimistic write from a realtime echo.
- If a remote client uses a colliding mutation id, `sourceClientId` prevents clearing local pending state.
- Pending commands are memory-only. Reloading during an in-flight write drops the optimistic overlay, shows the last cached authoritative data, and lets hydrate/realtime settle from the server.
- Rejected writes remove failed pending patches.
- Same-session rollback removes the failed pending patch and replays remaining pending patches over the in-memory authoritative base.
- `error()` is the most recent unresolved failure of the store's reads, cache, or realtime registration, which leave its data in doubt; without one, it is the last failed write, which its result also returns. Each clears when its source next succeeds: a failed write when a later write succeeds, and a write never clears a read, cache or registration failure. A write its caller or the store's disposal aborted is not a failure. `error().origin` names the source (`'read' | 'cache' | 'registration' | 'write'`), so a view that reports write failures elsewhere can skip `'write'`. Only reads of the current view count, whichever handle ran them: reads of another list query, and reads of a list or `get` query replaced while they ran, report only in their own result. A replaced `get` also leaves `data()` unchanged.

Error recovery shape:

```ts
type SyncErrorCode =
	| 'validation'
	| 'bad_request'
	| 'unauthorized'
	| 'forbidden'
	| 'not_found'
	| 'conflict'
	| 'payload_too_large'
	| 'rate_limited'
	| 'aborted'
	| 'timeout'
	| 'disposed'
	| 'internal';

type SyncRecoverySource = 'memory' | 'idb' | 'server';

type SyncErrorRecovery =
	| { readonly restored: true; readonly source: SyncRecoverySource }
	| { readonly restored?: false; readonly source?: never };

class SyncError extends Error {
	readonly code: SyncErrorCode;
	readonly details?: unknown;
	readonly cause?: unknown;
	readonly recovery?: SyncErrorRecovery;
	readonly origin?: 'read' | 'cache' | 'registration' | 'write';
}
```

Normal same-session rollback should report `source: 'memory'`.

## Reconcile Defaults

Users should not define reconcile for normal stores.

Default collection reconcile works when:

- `list.output.items[number]` has `id: string`
- write query has `id`
- or write query has one obvious target id field

Compile-time checks should require explicit reconcile when item or target identity cannot be inferred.

Explicit reconcile stays as the second argument to `createStore`:

```ts
const notes = createStore<NotesManager>(config, (reconcile) =>
	reconcile.defaults({
		itemId: (note) => note.noteKey,
		targetId: ({ query }) => query.noteKey,
		matchesQuery: (note, { query }) => note.status === query?.status,
		compare: (left, right) => right.createdAt.localeCompare(left.createdAt)
	})
);
```

`itemId` receives `{ params }`, `targetId` receives `{ params, query, input }`, and `matchesQuery` receives `{ params, query }`. Use params for identity when the resource method omits query because the scoped params already identify the one item.

`matchesQuery` is optional. Use it when realtime external adds can be safely checked against the current page query. If it returns false, the entity is not added to the family's visible page ids; the store keeps an entity only while a loaded family holds it.

`compare` is optional. Use it when user-visible order is domain-specific.

`addPlacement: 'sorted'` is an opt-in for authoritative acknowledgements of the current browser's `add` writes. It
uses the same `matchesQuery` and `compare` reconciliation as external realtime adds across every loaded query family,
so a partially loaded page keeps its sorted window as later realtime changes arrive. Without this option, local add
acknowledgements append to the active family's first loaded page.

`addPlacement: 'sorted'` requires `compare`; store construction throws when the option is supplied without an
ordering function. The client does not infer an order or refetch to guess placement, so provide `compare` when sorted
acknowledgement placement is needed.

With sorted placement enabled, an item that belongs inside a partially loaded window grows the loaded ids instead of
trimming the oldest id. The page's existing `cursorOut` remains the boundary for `loadMore()`, so later pagination can
continue without skipping the row that was previously at that boundary. This applies to the acknowledged local add
and to subsequent external realtime adds in the same loaded families.

For realtime external `itemAdded` on a loaded page window:

- if `matchesQuery` rejects the item, keep it out of the visible window
- if the loaded family has one complete empty page and `matchesQuery` accepts the item, insert it into that page
- if `compare` is missing, keep other non-empty entities cached but do not guess page placement
- if `compare` proves the item sorts into a non-complete loaded window, insert and trim to the current loaded capacity
  (unless `addPlacement: 'sorted'` is enabled, which preserves the existing cursor boundary by growing the loaded ids)
- if the loaded family is complete, insert the matching item and grow the visible list
- if it sorts beyond the loaded window, leave visible ids unchanged and do not refetch

This behavior is source-agnostic. An add from another browser, an agent, a worker, or a backend tool follows the same query-window reconciliation rules as a local optimistic add after the authoritative envelope arrives. Visibility is based on query membership and ordering, not on whether the current browser created the mutation.

## Ordered Application

A store applies a scope's envelopes in log order when the server stamps them with a position `pos: [epoch, seq]` (see
the persistence contract). Its stream is in one of two states:

- `unknown`: no position is proven. A store of a server without positions never leaves it and works as follows: an
  envelope applies when it arrives, and one that arrives while a read is in flight is applied again over that read's
  answer, in arrival order, with the cursor staying at the last of them. A positioned envelope that arrives in this state
  applies the same way and adopts no position. An `$append` applies by its length rule in an envelope without a position,
  and is a gap when it starts beyond the text the store holds; in a positioned envelope that is applied outside the
  ordered stream (this state, or an envelope of another epoch, which also resets) it is a gap too, because nothing orders
  it: the patch is not applied and the views holding the item become stale.
- `at [epoch, seq]`: every envelope up to `seq` of that epoch is applied or covered by a read. The store also knows the
  highest position that exists, the envelopes it holds beyond `seq + 1` (at most 256), and how many replays it asked for
  since `seq` last advanced. Its transport registers from the position (`getPosition`), together with the cursor the store
  holds for that position (`getCursor`; see Persistence).

The stream becomes `at` in two ways: a first read that answers with a position, or a cache snapshot that holds one.
Nothing else, in particular no envelope, gives a store a position. A first read is the first page of a list or a `get`;
a continuation page never establishes. It installs, marks every other loaded view stale (nothing proves they cover its
position), starts the stream at its position and, when the store is subscribed, asks the transport to register again
from it. Envelopes received during the read that lie after its position are then applied in order, each once. A head
remembered while the stream was `unknown` is answered when the position is taken, whether by a read or by a restored
snapshot: from the same epoch it raises what is known to exist and, as without a head, the store asks the transport for
a replay once; from another it resets and asks for none.

While `at`, an envelope of the same epoch with `n <= seq` changes nothing, `n == seq + 1` applies (its `$append` too)
and then applies the held ones that follow, and a later one is held. Every envelope beyond `seq` raises what is known to
exist from the moment it is received, including the next one whose application throws. The position moves only past an
envelope that was applied: one whose application throws, such as a failing `matchesQuery`, stays the next expected, and
its replay applies it, or fails again until recovery ends in a reset. An envelope with a position and no changes still
moves the position. A `head` event from the transport raises what is known to exist too, or, in `unknown`, is remembered
to seed the position when a read establishes. A head is a hint, not a replay request.

A store owes recovery while something known to exist is beyond `seq`. A scheduler of its own, apart from view repair so
that a view read that never answers cannot block it, runs the recovery passes, each wait randomized between half and all
of its length (as for view repair). The first pass starts at once and only waits for out-of-order delivery; after 0.5 to
1 s the second asks the transport to register again from the position (`requestReplay`); after 1 to 2 s the third asks
once more; after 2 to 4 s the fourth reads every view again (a reset). A transport without `requestReplay` makes the
second pass reset. A stream that catches up ends the debt, and progress of the position restarts the count of replays.
Dropping the held envelopes beyond 256 keeps the debt.

A read that answers with a position `[epoch, a]` covers every envelope up to `a` and may reflect later ones. In an `at`
stream it installs and then applies over it every envelope retained while reads ran that is of the stream's epoch with a
position after `a` and up to `seq` (`a < n <= seq`: the range decides, not proof that the ordered stream applied that
record), in position order and whenever the store first received it; envelopes without a position that arrived since the
read started follow in arrival order, and envelopes beyond `seq` wait for the stream's own turn. A read ahead of the
stream installs at once, and the stream then delivers the older envelopes over it. Row operations repeat harmlessly; an
`$append` or a re-added `get` row that cannot is a gap, and the view is read again. A read does not move the position.
An answer is not installed, and its read runs again (at most twice, then it answers `conflict`), when a reset happened
while it ran, when the position was given up while it ran (below), when more than 1024 envelopes were retained while
reads ran (the history is dropped), when the stream was established meanwhile by an answer that does not cover this one,
and when its position belongs to another epoch, which also resets. Admission and installation are one synchronous step,
so the answer installs into the state it was admitted against. A list answer without an `items` array is a `validation`
error and proves no position. A read without a position (a mixed server, an explicit resource cursor) proves none: it
gives the position held up as an unpositioned state envelope does (below) and the retained envelopes are applied again
over it in arrival order. The next registration the store makes, such as the first one after `hydrate()`, starts from
that read's cursor, as in 2.2.0; the read itself does not register an installed subscription again. When envelopes
were known to be missing as it answered, it is a reset like any other: every loaded view is read again, the one this
read installed too, since its answer does not prove it covers them.

An envelope, head, read or write response of another epoch means the log restarted: the store resets. An unpositioned
state envelope from the stream while `at` downgrades the stream: it becomes `unknown`, the store trusts no position until
a read establishes one again, and the reads in flight run again, since they were asked of the stream that ended. Held
envelopes are discarded, never applied. When envelopes are known to be missing (known beyond `seq`, held or dropped), the
downgrade is a reset instead, so that work is not forgotten. A reset (an unpositioned reset envelope, another epoch, or
recovery giving up) abandons the stream: it discards the held envelopes, settles the commands the server acknowledged and
keeps the ones without an answer, makes every loaded view stale so each is read again, drops the rows no loaded view
holds (a store that connected without reading keeps no live-only rows, since nothing would repair them), makes the stream
`unknown` and makes reads in flight run again. A reset envelope delivered by the transport to a store its registration
does not serve (see Realtime Protocol) is an unpositioned reset envelope: every loaded view, the `get` view too, is read
again. A resource write's `reset` change is an ordinary positioned envelope: applied in order, it marks the views stale
and drops the live-only rows, the position moves on, and it settles no command except the one its own `sourceMutationId`
names.

The `get` view remembers the id of the row it last held. When a delete empties it, or a read of the same query answered
empty, and a later add carries that id, live or applied again over a read, the view is stale and read again: an add
cannot prove the `get` query still selects the row. A `get` that answers `null` keeps `null`: `get()`, `data()` and the
`data` event expose it as it came, and `null` and `undefined` count alike as empty for the rule above.

## Pagination And Repair

`list` stores page/window state and optional list metadata per query family. The query family key is derived from the domain query without cursor fields. The default store methods use the configured `query()`. Additional simultaneous families use `store.list(query)` handles.

Before changing pagination, external-add visibility, stale-page repair, or query-family behavior, read
`src/client/optimistic.ts` first and then `src/client/store.ts`.

```ts
interface PageState {
	readonly cursorIn?: string;
	readonly cursorOut?: string;
	readonly ids: readonly string[];
	readonly complete: boolean;
	readonly stale: boolean;
	readonly source: 'network' | 'realtime';
}
```

Rules:

- Collection reads are pagination-first.
- Every list store has a default `query()` so automatic hydrate and repair always know the visible family to load. For no-query list resources, the default query returns `undefined`.
- `refresh()` loads the default configured query family.
- `loadMore()` reads the default family's last `cursorOut` and injects the cursor internally; for a list without a query the later pages belong to the same family as the first. An empty `pageCursor` (`''`) in a list answer offers no next page: the page is complete, a remote add may enter it, and a `loadMore()` after it is a first-page read.
- `store.list(query)` returns a scoped handle with `items()`, `meta()`, `pages()`, `refresh()`, and `loadMore()` for an additional query family.
- A family is addressed by its query without the page cursor and with its values normalized, so `{}` and `undefined` are
  different families, and a repair reads each with the query it was loaded with.
- Every first page that is installed into a family, by a read or a `pageLoaded` change, starts a new window of that
  family. A `loadMore()` answer that continues from a cursor installs only into the window it started from: one that arrives after the family's first
  page was replaced, or the family evicted, installs nothing and resolves with a `conflict` error; the caller asked to
  continue a window that no longer exists. Continuations share a request only within one window, so a refresh that
  offers the same cursor again does not join the older window's request.
- UI code does not pass cursor, page index, batch index, family key, or loaded ids.
- The store keeps one normalized entity cache and up to 8 page families. A family keeps its loaded ids and items in two
  aligned arrays and records only each page's size, so `pages()` derives each page's `ids` from the family.
- The entity cache holds exactly the entities some family holds. A realtime entity that no loaded window holds, an entity
  dropped from a window, and the entities of an evicted family are released instead of retained.
- Creating a ninth family evicts the least recently used one. A family counts as used when its handle reads `items()`,
  `meta()` or `pages()`, when a page loads into it, and while it is the active family, which `items()` reads and is never
  evicted. A handle for an evicted family reads empty (`[]`, no meta) until its `refresh()` or `loadMore()` loads it
  again from the first page. Snapshots hold only the families that remain.
- A patch-only `itemUpdated` (no `value`) applies to an entity the store holds, and is ignored for one it does not hold,
  because the full item cannot be built. Send `value` when an update can move an entity into a window it was outside.
- Ids are unique across a family's pages: a page that repeats an id the family already holds, such as one a realtime add
  inserted, leaves the existing entry in place.
- Visible order is `compare` order when `compare` is set. Items that compare equal, and every item when `compare` is not
  set, keep the family's page order.
- `listMeta()` returns typed metadata from the default family, such as `totalCount` or other query-level summary values.
- First-page responses should return `meta` when the UI needs exact query-level counts.
- Load-more responses may omit `meta` or return `undefined`; the store preserves that family's previous metadata.
- Text search should be part of `list.query` when it must search beyond loaded rows.
- Frontend-only filters are acceptable when they intentionally apply only to loaded visible items.
- UIs with multiple visible result families should use scoped `store.list(query)` handles for each displayed family.
- Reusing a scoped handle query restores its cached page ids immediately.
- Realtime subscriptions are scope-based, not page-based.
- Remote row updates patch loaded rows by id.
- Remote deletes apply tombstones.
- External adds are evaluated against each loaded family's `matchesQuery` and `compare`.
- Membership/order uncertainty leaves the entity out of the window or marks affected pages stale when repair is required.
- The recovery a store owes is its stale views: every page of every loaded family after a reset (carried as a `reset`
  change, as the envelope's `reset` manifest, or both; it is applied once), or after an `$append`
  gap on an item the family holds, and the `get` view after a reset or after a gap on its value. The `get` view is
  unloaded until its first read, clean after a read (also when the value is `null` or `undefined`) and stale after a reset or a
  gap; a view that was never read owes nothing, and a patch or reset leaves it alone. A streamed full value is written
  into the `get` value only when the `get` view holds a value with the same id. A view stays stale until a read of it
  succeeds, and each view is read by its own read: a family is read for its own query and installs the rows whether or
  not it is the active family when the read ends, also for a read that a repair shares with a `refresh()`, and the `get`
  view by a `get` read. A read makes its family the one the store shows only when a `refresh()` or `loadMore()` of the
  store's own view asked for it and that view is still the active one as the read ends. A read clears only its own view's stale marker (a first read that establishes the stream marks the other loaded views
  stale), though normalized rows are shared, so the rows it installs are visible in every family that holds them. A repair of the `get` view reads with the query that view was read with, not the one selected since, installs while
  that query is the selected one or the view still holds its stale value, never changes the selection, and records or
  clears the store's read error only if its query is the selected one when it ends. The id the `get` view last held
  survives an empty read of the same query and is not carried to another query. A list store that has not read its first page and holds only live rows owes no read for a gap on one of them:
  the row is dropped, since no read of the store can repair it, and its first read brings it back.
- One repair scheduler per store runs repair passes, driven by the stale views it owes. A gap or reset marks the views
  and hands them to the scheduler before any listener is notified, so a listener that throws, disposes the store or
  delivers another envelope cannot lose them. A gap or reset starts a pass at once (a gap that arrives while a read is in flight waits for the end of the last such read, which re-applies the
  envelopes received since it started). A pass reads every stale view, tries all of them even when one fails, and ends
  when none remains. A pass that ends with a view still stale, because a read failed or a view went stale again during
  the pass, is retried after 1 s, then 2 s, doubling up to 30 s, each wait randomized between half and all of its
  length; a pass that ends with nothing stale resets the delay to 1 s. A pass that `dispose()` reaches starts no further read, also when a `refreshing` listener
  disposes the store before the `get` view is read. Ordinary envelopes do not start a pass, so a
  failing endpoint is read at the backoff rate whatever the envelope rate, and a stale view on a quiet connection is
  retried by the timer without waiting for an envelope. The timer does not keep a Node process alive, and `dispose()`
  cancels it.
- `store.repair()` runs a pass now for UI/tests that need direct control: it joins the pass that is running, and
  otherwise starts one at once, also while a retry waits. It resolves `ok` only when no view is stale once the pass has
  notified its last listener. Otherwise it returns the first error of the failed reads, or `conflict` when every read succeeded but a view
  went stale again meanwhile; the scheduler retries that view.
- No cache snapshot is saved while any view is stale.
- Full scope reset is reserved for cursor/finality gaps, unsafe schema/data changes, and retention gaps.

Page-size guidance:

- Use small page limits for normal browser screens.
- Use large limits only for bounded admin or explicit bulk workflows.
- Small pages reduce browser memory and keep optimistic/realtime reconciliation cheaper.
- Large pages reduce DB round trips when each list call has high latency.
- Do not use page size as a substitute for correct pagination and `loadMore`.

The 50,000-row local harness showed that 10,000-item pages were correct but made optimistic reconciliation slower as the loaded window grew. Smaller pages kept client reconciliation cheaper at the cost of more DB round trips.

Backend list example:

```ts
import { and, desc, eq, lt } from 'drizzle-orm';

import { db, notes } from './db.js';

const noteListQuerySchema = t.Object({
	search: t.Optional(t.String()),
	limit: t.Number(),
	cursor: t.Optional(t.String())
});

const noteListPageSchema = t.Object({
	items: t.Array(noteSchema),
	pageCursor: t.Optional(t.String()),
	meta: t.Optional(
		t.Object({
			totalCount: t.Number()
		})
	)
});

list: method.list({
	query: noteListQuerySchema,
	output: noteListPageSchema,
	async handler({ params, query, ctx }) {
		const limit = query.limit;
		const rows = await db
			.select()
			.from(notes)
			.where(
				and(
					eq(notes.workspaceId, params.workspaceId),
					query.cursor ? lt(notes.createdAt, decodeNoteCursor(query.cursor)) : undefined
				)
			)
			.orderBy(desc(notes.createdAt))
			.limit(limit + 1);

		const items = rows.slice(0, limit);
		const meta = query.cursor ? undefined : await buildNoteListMeta(params, query);
		return ctx.ok({
			items,
			pageCursor: rows.length > limit ? encodeNoteCursor(items[items.length - 1]) : undefined,
			meta
		});
	}
});
```

Frontend list example:

```ts
const notes = createStore<NotesManager>(
	{
		key: 'notes',
		params: { workspaceId },
		getUrl: (params) => `/api/workspaces/${params.workspaceId}/notes/sync`,
		query: () => ({ status: statusFilter(), limit: 50 })
	},
	(reconcile) =>
		reconcile.defaults({
			matchesQuery(note, { query }) {
				return note.status === query?.status;
			},
			compare(left, right) {
				return right.createdAt.localeCompare(left.createdAt);
			}
		})
);

await notes.hydrate();
await notes.loadMore();
```

`refresh()` loads the first page for the default query family. `loadMore()` reuses the default family cursor and adds the next page. For concurrent list families, call `store.list(query).refresh()` and `store.list(query).loadMore()`. UI code should trigger this through a shared infinite-scroll component. If a realtime item belongs outside all loaded windows, visible lists stay unchanged without a refetch and the store does not retain the item.

## Reset Manifests

Reset envelopes carry a manifest:

```ts
interface ResetManifest {
	readonly scope: string;
	readonly reason: string;
	readonly affectedFamilies?: readonly string[];
	readonly previousCursor?: string;
	readonly nextCursor?: string;
	readonly schemaVersion?: string;
	readonly authVersion?: string;
	readonly cachePolicyVersion?: string;
}
```

Use page repair before full scope reset when safe. Use full reset for cursor/finality gaps, unsafe auth/schema/cache changes, replay failure, or retained outbox gaps.

Known reset reasons include:

- `retention_gap`: the cursor is unknown to the outbox, or more envelopes are pending than `replayLimit`
- `replay_failed`: reading the outbox for replay failed
- `manual`, `auth_changed`, `schema_changed`, `cache_policy_changed`, `repair`: for resources that return `change.reset(manifest)`

## Recommended Implementation Path

When adding a synced domain:

1. Define params, query, input, output, and tombstone schemas as needed. Signal-only writes do not need an output schema.
2. Create a resource near the DB code.
3. Keep DB-specific logic in the resource or resource-owned dependencies.
4. Return plain `ctx.ok(output)` for normal methods.
5. Add explicit `changes`, `metrics`, `batchHandler`, or `sourceCommit` only when the domain needs it.
6. Create a manager with `key`, `resource`, `authorize`, and `scope`.
7. Export `type XManager = typeof xManager.type`.
8. Mount manager HTTP methods inside a normal domain route module.
9. Mount the shared stream handler and the batch connect handler once for the host application.
10. Configure frontend sync once with application fetch and an application-owned IndexedDB cache adapter.
11. Create frontend stores with only manager type, params, URL, query, cache policy, and optional reconcile.
12. Branch on `SyncResult` for frontend actions.
13. Run targeted conformance tests when touching synchronization behavior.

## Common Mistakes

- Importing backend manager runtime code into the frontend.
- Passing a backend runtime object to `createStore`; pass only the exported manager type as a generic.
- Adding public action names for domain logic that can be ordinary `mutate`.
- Modeling embedded row collections as `get` / `data()` because the DB stores one aggregate document.
- Using action-only mutate inputs while expecting automatic optimistic row updates.
- Returning changed data from a custom side-effect endpoint instead of updating canonical synced state through `store.mutate()` / manager mutate.
- Adding separate public batch methods instead of homogeneous arrays.
- Putting DB dependencies into manager config.
- Adding cache adapters per store instead of configuring cache once.
- Opening one stream per store/manager/scope.
- Mounting the stream route but not the batch connect route.
- Treating HTTP ACK as finality.
- Updating items in place without `orderKeys`, so overlapping writes can publish out of commit order.
- Clearing pending state without authoritative envelope/reset coverage.
- Persisting optimistic pending overlays or pending metadata in IndexedDB.
- Writing broad cross-partition database queries inside `list`.
- Using full-list hydration for large collections.
- Adding defensive normalization when schemas already cover the boundary.
- Duplicating state that can be derived from data, pending, hydrating, refreshing, and error.
