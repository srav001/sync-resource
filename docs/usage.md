# Sync Resource 3.6.0 usage

Share a contract between the server and client. Keep authentication, authorization, database access, and job
execution on the server. The client opens typed handles, installs snapshots, and applies ordered changes. The server
is authoritative; a cached or optimistic row is not proof that a write succeeds or that access remains valid.

## 1. Define the contract

| Constructor  | Use it for                                                                         | Client binding                       |
| ------------ | ---------------------------------------------------------------------------------- | ------------------------------------ |
| `collection` | Keyed rows, optionally queried, sorted, paginated, or accompanied by attached rows | `window(...)`, `act.<action>(input)` |
| `value`      | One scoped value that the UI treats as a unit                                      | `open()`, `act.<action>(input)`      |
| `lens`       | A read-only projection of a registered collection across authorized source scopes  | `window(options?)`                   |
| `events`     | Best-effort, live-only notifications                                               | `on(listener, options?)`             |

`contract({ ...feeds })` assembles the definitions. Object keys are the typed client and handler names; feed names
identify feeds on the wire. Names must be unique. Set `contract(feeds, { version })` explicitly when managing breaking
schema changes: the default version identifies the contract structure, not every change inside a codec.

The example uses Effect's Standard Schema wrapper for plain JSON. The Promise driver and client also accept
`defineCodec({ decode, encode })` for explicit wire conversions. Standard Schema is a validator, not a reverse codec:
use an explicit codec or the Effect codec adapter when decoded values need a different wire representation.

```ts
import { Schema } from 'effect';
import { collection, contract, events, lens, value } from 'sync-resource/contract';

const params = Schema.toStandardSchemaV1(Schema.Struct({ board: Schema.String }));
const text = Schema.toStandardSchemaV1(Schema.String);
const article = Schema.toStandardSchemaV1(Schema.Struct({ id: Schema.String, text: Schema.String }));

const articles = collection('articles', {
	params,
	item: article,
	key: (row) => row.id,
	sort: (row) => [row.id],
	actions: (action) => ({
		save: action({
			input: article,
			output: article,
			apply: (tx, row) => tx.put(row)
		})
	})
});

export const definition = contract({
	articles,
	settings: value('settings', { params, item: text }),
	index: lens('index', { from: articles, params, pick: ['id'] }),
	notices: events('notices', { params, event: text })
});
```

- A collection's `query` schema adds a required first argument to `window(query, options?)`. Define `match(query, row)`
  when membership can be determined from a row, or return `'server-filtered'` when it must be resolved on the server.
- Use `meta` for window metadata and `attached` to declare related row types. An attachment is looked up by kind and ID,
  not rendered as another member of the main window.
- A lens uses `pick` or `item` plus `map`. Register its exact source definition in the same contract. By default, lens
  keys namespace source rows by scope; use `globallyUniqueKeys: true` only when IDs are unique across all sources.

## 2. Serve snapshots and actions

Use `serve(definition, handlers, options)` from `sync-resource/server`. Implement a `check` for every feed and a
`commit` for every action. An action's optional `check` replaces the feed check; if omitted, the action uses the feed
check. Supply an action check when writes need different permissions from reads. Omit `actions` entirely on feeds that
declare no actions. Enforce access using authenticated identity and decoded params, not caller claims. Reject access
by throwing a `syncError` (or failing the Effect on the Effect server).

This wiring assumes app-provided `authenticate`, `access`, and `db` functions. The database helpers return the
snapshot shapes described below.

```ts
import { makeSourceScope, serve, txLog } from 'sync-resource/server';

import { definition } from './contract.js';

const log = txLog();
export const server = serve(
	definition,
	{
		articles: {
			check: access.read,
			snapshot: db.articleWindow,
			actions: {
				save: {
					check: access.write,
					async commit({ principal, params, input, emit }) {
						const row = await db.saveArticle(principal.tenantId, params.board, input);
						emit.upsert(row);
						return row;
					}
				}
			}
		},
		settings: { check: access.read, snapshot: db.settingsSnapshot },
		index: {
			check: access.read,
			scopes: ({ principal, params }) => [makeSourceScope(principal.tenantId, 'articles', params)],
			snapshot: db.indexWindow
		},
		notices: { check: access.read }
	},
	{ log, authenticate }
);
```

### Snapshot and change contracts

1. A collection snapshot receives `limit`, optional `after`, and `query` if declared, along with `params`,
   `principal`, `signal` on the Promise server, and `at`. A full window can return just `{ items }`: omitted `range`
   defaults to `{}` (unbounded) for a complete window and omitted `next` defaults to `'end'`. For a partial window,
   return a `bound` for the upper sort boundary and the opaque `next` cursor. If you omit `range`, replay uses
   `{ to: bound }` when a bound is present; supply `range` explicitly when you need other limits. Keep ordering consistent with the
   contract; add `meta`, `attached`, or `includedMutations` as needed.
2. A value snapshot can return just `{ item }`. A lens with initial snapshot or reset support provides a `snapshot`
   handler (receiving `at` and returning positioned rows: `key`, `rev`, `row`, and optional `sortKey`) alongside its
   `scopes` handler; live updates after snapshot are projected from the source journal.
3. The server samples `ctx.at` from the tenant journal immediately before invoking the read (before launching the read
   and check for speculative reads). For collections and values, omitted `at` defaults to that position, so concurrent
   journal writes can be replayed. The returned data must represent the state at `ctx.at` when you omit `at`. If the database read
   establishes a different consistent position, return it explicitly. Reconnect uses the epoch and position to replay
   retained changes; an epoch change or retention gap can require a fresh snapshot.
4. Emit authoritative changes from `commit`: `emit.upsert(row)`, `emit.remove(key)`, `emit.set(item)` for a value, or
   `emit.attachUpsert(kind, row)` / `emit.attachRemove(kind, key)` for attachments. The journal allocates revisions
   when omitted. Use `emit.append({ key, field, textGen, baseOffset, chunk })` for incremental text. The offset is
   in UTF-16 code units; keep the generation consistent while growing the same text. A gap requires repair;
   a replacement can use a full upsert.
5. Publish live notifications with `await server.publish('notices', sourceScope, payload)` or emit events in a commit.
   Events can be dropped, do not replay, and must not carry state necessary for correctness.

The contract's optional `apply` function edits the local optimistic overlay. It does not write to the database.
An action result reports the server's receipt; the overlay is reconciled when the replica receives authoritative
coverage. `retry` defaults to `'unsafe'`. Declare `'safe'` only when retrying under the same mutation identity is safe.
Handle `OutcomeUnknown` as uncertainty, not proof that a write failed.

### Publish changes and refresh subscriptions from server code

Use the contract's object keys, not wire names:

```ts
const at = await server.commit('articles', { tenantId, params: { board: 'main' } }, (emit) => {
	emit.upsert(savedArticle);
});

await server.resetScope('articles', { tenantId, params: { board: 'main' }, actorId });
```

- **Targets:** `commit` journals changes for the primary `tenantId` and any explicit `tenants`.
  `broadcastConnected: true` also includes tenants with a direct subscription to the same feed and scope, not
  tenants subscribed only through a lens. Targets are deduplicated. Only target tenants that should receive the same
  data. Leave revisions to the journal when writing to multiple tenants.
- **Return value:** `commit` returns the primary tenant's journal position, its current head for an empty or
  event-only write, or `undefined` when no primary is supplied.
- **Events:** Emitting an event from `commit` requires a primary `tenantId`. Events go only to that tenant and do not replay.
- **Reset:** `resetScope` tells matching state subscribers to resnapshot and event subscribers to re-register without
  a snapshot. Pass `tenantId`, `tenants`, or both; optional `actorId` narrows the reset and `reason` defaults to
  `'manual'`. A reset does not write to the journal or revoke access.
- Both APIs are for trusted server code. `commit`'s emitter callback is synchronous and does not perform a domain
  transaction. Keep durable domain writes and their journal entries in the same backing transaction when required.
  On the Effect server, yield the returned Effects instead of using `await`.

### Journal and durable outcomes

- `memoryLog()` keeps replay and receipts in process memory. Use it when that state can be lost on restart.
- `txLog(storageAdapter)` wraps a `TxLogStorageAdapter`. `txLog()` alone defaults to an in-memory adapter, not durable
  storage. For durable writes, supply persistent storage and a `withTransaction` implementation that coordinates
  domain writes with journal entries, mutation receipts, and job records. Use the commit context's `transaction`
  for work that must participate. Do not publish external side effects from a transaction that can retry. Persistent
  cross-process `SyncLog` / `TxLogStorageAdapter` implementations that preserve a journal epoch across restarts can
  also implement optional `nextSnapshotSeq?(): number` so snapshot sequence numbers remain strictly monotonic across
  restarts without advancing the journal change checkpoint.
- An action with an `outcome` schema requires a transactional log. The handler returns `{ output, jobId }` and
  implements `status({ jobId, params, principal, ... })` returning `{ status: 'pending' }`,
  `{ status: 'done', outcome }`, or `{ status: 'failed', error }`. The app runs the job and persists progress; Sync
  Resource registers the job and resolves status through an authorized lookup. Use `jobId` to resume lookup without
  resubmitting the action.

### Effect v4 server

Use `serveEffect` from `sync-resource/server/effect` with Effect implementations of authentication, checks, reads,
commits, and status. It returns an Effect that acquires the server and captures its service requirements.
Run `server.handleRequestEffect(request)` inside Effect, or use `server.fetch(request)` at a Web boundary.
Use `serveEffectScoped` to start heartbeats and dispose with the scope; otherwise manage heartbeat and
`server.dispose()` explicitly. The Effect server supports Effect Schema codecs by default.

## 3. Mount a transport

**HTTP + SSE:** Mount `server.fetch(request)` for the sync prefix (`/sync` by default). It serves
`GET /sync/stream`, `POST /sync/control`, `GET|POST /sync/:feed`, `POST /sync/:feed/actions/:action`, and
`GET /sync/:feed/jobs/:action/:jobId`. Use `httpSseTransport(baseUrl, options?)` with the same prefix. Where needed,
supply a custom `fetch` or HTTP headers through the transport options.

**Node SSE:** After authenticating, use `server.handleNodeSse(res, principal, hello)` with a Node response.
`handleNodeSseRequest(server, reqUrl, headers, res, principal)` parses the request's hello for this path. The Promise
server also exposes `server.handleRawSse(socket, principal, hello)` for an exclusively owned HTTP/1.1 socket;
do not use it with a socket still owned by the normal HTTP response. Keep HTTP control, snapshots, actions, and
job status mounted at the same prefix.

**WebSocket:** Upgrade and authenticate with your host, then call `server.attachWebSocket(socket, principal, options?)`.
Forward incoming text to `session.onMessage(raw)` and close/error cleanup to `session.onClose()`.
Use `wsTransport(url, options?)` on the client. By default `wsTransport` preserves the supplied URL unchanged and sends
`hello` after open. To enable 0-RTT `welcome` on upgrade, pass `{ hello: readUpgradeHello(req.url, req.headers) }` to
`attachWebSocket` and opt in with `upgradeHello: true` on `wsTransport` (which appends `_sr_*` hello query parameters
without overwriting existing query parameters or altering relative URLs; note that `_sr_clientId` carries the client
namespace, which includes a `principalKey`-derived identifier when `multiTab` is enabled, so consider URL logging
policies before enabling it). The `_sr_*` query parameter prefix is reserved for Sync Resource upgrade handshakes; do
not use `_sr_*` parameters for application query strings on endpoints configured with `readUpgradeHello` or clients
using `upgradeHello: true`. One transport multiplexes logical subscriptions; do not open a connection per feed. Concurrent WebSocket reads are bounded separately (`maxConcurrentWsReads`, default
`32`) from frame-size (`maxFrameBytes`) and queued-byte (`maxPendingBytesPerConn`) limits; a connected socket is not a
guarantee of delivery.

## 4. Open client handles

```ts
import { openStore } from 'keyval-db';
import { connect, httpSseTransport, transactionalCacheAdapter } from 'sync-resource/client/core';

import { definition } from './contract.js';

const app = connect(definition, {
	transport: httpSseTransport(new URL('/sync', location.origin).href),
	cache: transactionalCacheAdapter(openStore('board-sync', 'windows').transact),
	principalKey: signedInCacheKey,
	multiTab: true
});

const scope = { board: 'main' };
const articles = app.articles(scope);
const window = articles.window({ limit: 25 });
const stop = window.subscribeIds(() => renderIds(window.ids()));
const settings = app.settings(scope).open();
const notices = app.notices(scope).on(showNotice);

try {
	await articles.act.save({ id: 'intro', text: 'Welcome' });
	if (window.hasMore()) {
		await window.extend();
	}
} finally {
	stop();
	window.dispose();
	settings.dispose();
	notices.dispose();
	app.$client.dispose();
}
```

The app supplies `signedInCacheKey`, `renderIds`, and `showNotice`. Keep the handles alive for as long as the view
needs them; the `finally` block illustrates teardown when that lifetime ends.

- Opening a handle starts loading. Read a window's `ids()`, `row(id)`, `status()`, `hasMore()`, and (for collections)
  `meta()` or `attached(kind, id)`. Listen with `subscribeIds`, `subscribeRow`, or `subscribeAttached`. Use
  `refresh()` to reload and `extend()` to request the next page. Values expose `value()`, `status()`, `subscribe()`,
  and `refresh()`.
- Collection, lens, and value handles expose `dataState()` separately from `status()`: `'none'` means no installed
  data, `'cached'` means a saved snapshot is available while loading or repairing, and `'live'` means the server
  has confirmed the data. Empty collections, `null` values, and known-absent values can all be cached or live.
  A reset can keep data visible during repair. Revocation clears it, and an epoch change clears sibling windows
  and their pagination cursors until they repair.
- `error()` exposes the latest window read failure or access denial, including failures from automatic repair.
  Cancellation does not set an error. A successful read or resume clears it; `extend()` with no next page leaves
  the error unchanged. If opening fails before a handle can register, its status is `'idle'`. `subscribeIds` (windows) and
  `subscribe` (values) also notify when status, data availability, or error changes.
- Promise actions return the decoded output (or `undefined` without an output schema). Failures reject with a
  `SyncError` or a schema-decoded action error. An action with an outcome returns `{ output, jobId, outcome }`,
  where `outcome` is a Promise. Await it or save the ID and later await `binding.job.<action>(jobId)`. Actor events
  can wake polling sooner, but status lookup remains the source of truth.
- `transactionalCacheAdapter` caches authoritative snapshots, not optimistic overlays. The example uses optional
  `keyval-db` v3 for IndexedDB; Sync Resource no longer includes an IndexedDB adapter. Use a dedicated cache store.
  Any transactional backend (such as SQLite on OPFS) can implement `CacheTransaction` with `get`, `put`, and `each`.
  Keep callbacks and their follow-up operations in the same transaction, and resolve with the value passed to `set`
  only after the transaction completes. For in-memory caching, use `memoryCacheAdapter()`. `transactionalCacheAdapter`
  (or any custom `CacheAdapter` implementing `readForOpen`, `revokeScope`, and `fenceScope` with durable scope
  tombstones) provides cross-client and multi-tab durable scope fencing for revocations and retired epochs, and
  optional `touchSavedAt(key, touch, permit?)` advances stored snapshot freshness in place. Basic custom adapters that
  omit `revokeScope` or `fenceScope` fall back to `clearAll()` on scope revocation or epoch retirement and do not
  provide cross-client durable writer fencing. Use a distinct
  `principalKey` for each signed-in tenant/principal boundary and recreate the client when identity changes. Cache
  identity is not server authorization. If eviction fails, that client will not restore cached data for the affected
  scope until a full-scope eviction succeeds. Snapshot writes are queued immediately; live deltas coalesce on a fixed
  `cacheSaveDebounceMs` interval (default `250` ms) from the first dirty delta until a write runs. `visibilitychange`
  (`hidden`), `pagehide`, `abdicate()`, window `dispose()`, and client `dispose()` request an immediate flush; durable
  completion depends on the underlying cache transaction completing. Under `multiTab: true`, the leader coordinates
  per-key cache ownership by default (leader-first for shared or leader-held windows, and one assigned cache-capable
  follower for follower-only windows), while any tab persisting a newer snapshot can claim preferred ownership for that
  key; tabs serialize persistence per cache key through the multi-tab lock adapter and compare against storage before
  writing, so ownership handoffs, late joiners, and failed or abandoned predecessor writes avoid duplicate writes and
  prevent older teardown saves from overwriting newer persisted records.
- `multiTab: true` opts into leader coordination using Web Locks and BroadcastChannel when available. Group compatible
  clients only: keep contract version, principal key, and any explicit namespace or channel aligned. The leader owns the
  physical connection, followers relay through it, and a replacement leader reconnects when needed. Without suitable
  browser primitives the client can run independently. Events can opt into delivery to all tabs with
  `on(listener, { tabs: 'all' })`.
- `batch` on `connect(...)` groups notifications for each logical transition (including delta, snapshot, optimistic
  lens, and asynchronous row-decoding notifications). A custom `batch` scheduler must execute its callback
  synchronously. The [Solid](./solid.md) adapter configures `Solid.batch` automatically.
- Dispose each handle with its consumer and `app.$client` at app teardown. See [Solid](./solid.md) for owner-based
  cleanup and separate row subscriptions.

### Effect client

`connectEffect` from `sync-resource/client/effect` returns the same typed binding tree, with actions, outcome lookup,
and explicit window reads exposed as Effects. It supplies Effect Schema codec support by default. Wrap ownership in
`Effect.scoped` and acquire handles with `scoped(() => handle)`:

```ts
import { Effect } from 'effect';
import { connectEffect, httpSseTransport, scoped } from 'sync-resource/client/effect';

import { definition } from './contract.js';

const readArticleIds = Effect.scoped(
	Effect.gen(function* () {
		const app = connectEffect(definition, { transport: httpSseTransport(syncUrl) });
		yield* scoped(() => app.$client);
		const window = yield* scoped(() => app.articles({ board: 'main' }).window({ limit: 25 }));
		yield* window.refresh();
		return window.ids();
	})
);
```

For a durable action, yield the action Effect, then yield its `outcome` Effect or call the scoped feed's
`job.<action>(jobId)` for an existing ID. Use `eventsStream`, `windowIdsStream`, and `rowStream` when consuming
subscriptions as Effect streams.
