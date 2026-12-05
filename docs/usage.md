# Sync Resource 3.0.0 usage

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

Use `serve(definition, handlers, options)` from `sync-resource/server`. Implement a `check` for every feed and both
`check` and `commit` for every action. Use authenticated identity and decoded params to enforce access, not caller
claims. Fail an authorization check by throwing a `syncError` (or failing the Effect on the Effect server).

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
		settings: { check: access.read, snapshot: db.settingsSnapshot, actions: {} },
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

1. A collection snapshot receives `limit`, optional `after`, and `query` if declared, along with `params`, `principal`,
   and `signal`. Return `{ at, items, range, next }`, plus `bound`, `meta`, `attached`, or `includedMutations` as needed.
   Keep ordering consistent with the contract. Describe the covered sort range and use `bound` for a partial window's
   sort boundary. Return an opaque continuation as `next`, or `'end'` when complete.
2. A value snapshot returns `{ at, item }`. An explicit lens snapshot uses positioned rows (`key`, `rev`, `row`,
   and optional `sortKey`); its `scopes` handler resolves the authorized source scopes even if it supplies a snapshot.
   Without a lens snapshot handler the server projects from the source journal.
3. Read the data and its tenant journal position consistently. `at` is the position the result actually covers, not
   an unrelated latest head sampled after reading. Reconnect uses the journal epoch and position to replay retained
   changes; an epoch change or retention gap can require a fresh snapshot.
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

### Journal and durable outcomes

- `memoryLog()` keeps replay and receipts in process memory. Use it when that state can be lost on restart.
- `txLog(storageAdapter)` wraps a `TxLogStorageAdapter`. `txLog()` alone defaults to an in-memory adapter, not durable
  storage. For durable writes, supply persistent storage and a `withTransaction` implementation that coordinates
  domain writes with journal entries, mutation receipts, and job records. Use the commit context's `transaction`
  for work that must participate. Do not publish external side effects from a transaction that can retry.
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

**WebSocket:** Upgrade and authenticate with your host, then call `server.attachWebSocket(socket, principal)`.
Forward incoming text to `session.onMessage(raw)` and close/error cleanup to `session.onClose()`.
Use `wsTransport(url, options?)` on the client. One transport multiplexes logical subscriptions; do not open a
connection per feed. Bound frames and queued bytes separately; a connected socket is not a guarantee of delivery.

## 4. Open client handles

```ts
import { connect, httpSseTransport, indexedDbAdapter } from 'sync-resource/client/core';

import { definition } from './contract.js';

const app = connect(definition, {
	transport: httpSseTransport(new URL('/sync', location.origin).href),
	cache: indexedDbAdapter({ dbName: 'board-sync' }),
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
- Promise actions return the decoded output (or `undefined` without an output schema). Failures reject with a
  `SyncError` or a schema-decoded action error. An action with an outcome returns `{ output, jobId, outcome }`,
  where `outcome` is a Promise. Await it or save the ID and later await `binding.job.<action>(jobId)`. Actor events
  can wake polling sooner, but status lookup remains the source of truth.
- `indexedDbAdapter({ dbName, storeName? })` caches authoritative snapshots, not optimistic overlays. Use a distinct
  `principalKey` for each signed-in tenant/principal boundary and recreate the client when identity changes. Cache
  identity is not server authorization.
- `multiTab: true` opts into leader coordination using Web Locks and BroadcastChannel when available. Group compatible
  clients only: keep contract version, principal key, and any explicit namespace or channel aligned. The leader owns the
  physical connection, followers relay through it, and a replacement leader reconnects when needed. Without suitable
  browser primitives the client can run independently. Events can opt into delivery to all tabs with
  `on(listener, { tabs: 'all' })`.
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
