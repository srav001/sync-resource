# Sync Resource 3.2.0

Sync Resource keeps typed client state in sync with an authoritative server. A shared contract describes what clients
can read, change, and subscribe to. Clients can render cached data, apply optimistic changes, and recover missed
updates through replay or fresh snapshots.

```sh
npm install sync-resource@3.2.0
npm install 'effect@^4'       # optional: Effect server or client
npm install 'solid-js@^1.9'  # optional: Solid adapter
```

Use Node 22.18 or newer for Node applications. See [AGENTS.md](./AGENTS.md) for repository instructions.

| Import                        | Purpose                                      |
| ----------------------------- | -------------------------------------------- |
| `sync-resource/contract`      | Shared feed definitions and codecs           |
| `sync-resource/shared`        | Wire protocol, errors, and shared types      |
| `sync-resource/server`        | Promise server, journal, and transport sinks |
| `sync-resource/server/effect` | Native Effect v4 server                      |
| `sync-resource/client/core`   | Promise client, transports, and cache        |
| `sync-resource/client/effect` | Effect client and scoped lifetimes           |
| `sync-resource/client/solid`  | Fine-grained Solid primitives                |

Use `contract({ ... })` to assemble four kinds of feeds: `collection` for keyed rows and windows, `value` for a single
scoped value, `lens` for a read-only collection projection, and `events` for live-only notifications.

## Quick examples

The snippets use a shared `definition` with an `articles` collection and app-provided handlers and authentication.
See [Usage](./docs/usage.md) for a complete starting example.

**Promise:** Mount `server.fetch` at `/sync/*` and use the same contract in the browser.

```ts
import { connect, httpSseTransport } from 'sync-resource/client/core';
import { serve, txLog } from 'sync-resource/server';

const server = serve(definition, handlers, { log: txLog(), authenticate });

const app = connect(definition, {
	transport: httpSseTransport(new URL('/sync', location.origin).href)
});
const articles = app.articles({ board: 'main' });
const window = articles.window({ limit: 25 });
```

**Optional persistent cache:** With `keyval-db` v3, add this `cache` option to `connect` or `connectEffect`:

```ts
import { openStore } from 'keyval-db';
import { transactionalCacheAdapter } from 'sync-resource/client/core';
const cache = transactionalCacheAdapter(openStore('board-sync', 'windows').transact);
```

Pass `cache` in the client options. Sync Resource no longer includes an IndexedDB adapter. Other transactional
backends can implement `CacheTransaction` (`get`, `put`, `each`), or use `memoryCacheAdapter()` without persistence.

**Effect:** Use native Effect handlers and register client handles for disposal with the calling scope.

```ts
import { Effect } from 'effect';
import { connectEffect, httpSseTransport, scoped } from 'sync-resource/client/effect';
import { txLog } from 'sync-resource/server';
import { serveEffectScoped } from 'sync-resource/server/effect';

const server = serveEffectScoped(definition, effectHandlers, {
	log: txLog(),
	authenticate: authenticateEffect
});

const read = Effect.scoped(
	Effect.gen(function* () {
		const app = connectEffect(definition, { transport: httpSseTransport(syncUrl) });
		yield* scoped(() => app.$client);
		const window = yield* scoped(() => app.articles({ board: 'main' }).window({ limit: 25 }));
		yield* window.refresh();
		return window.ids();
	})
);
```

**Solid:** Open the window under a Solid owner. Membership and individual rows have separate subscriptions.

```ts
import { useWindow } from 'sync-resource/client/solid';

const view = useWindow(() => articles.window({ limit: 25 }));
```

- [Usage and API](./docs/usage.md)
- [Solid ownership and rendering](./docs/solid.md)
- [Baseline benchmarks](./docs/benchmarks.md)
