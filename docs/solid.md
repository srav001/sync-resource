# Solid 1.9 adapter

Use `sync-resource/client/solid` with handles from the Promise client (`sync-resource/client/core`). Connect once for the
signed-in app. Create reactive handles inside a component or a Solid root.

## Collection and lens windows

Render membership with `ids()`. Create each `row(id)` accessor once under the owner that renders that row.

```tsx
import { For } from 'solid-js';
import { useWindow } from 'sync-resource/client/solid';

function Articles() {
	const window = useWindow(() => app.articles({ board: 'main' }).window({ limit: 25 }));

	return (
		<>
			<p>{window.status()}</p>
			<ul>
				<For each={window.ids()}>
					{(id) => {
						const row = window.row(id);
						return <li>{row()?.text}</li>;
					}}
				</For>
			</ul>
			<button disabled={!window.hasMore()} onClick={() => window.extend().catch(reportError)}>
				Load more
			</button>
		</>
	);
}
```

Here `app` is a connected client and `reportError` is the app's error handler. `meta()` reads window metadata,
`hasMore()` reports whether another page is available, and `refresh()` requests a fresh snapshot.

- `ids()` tracks membership and order; `row(id)()` tracks one row. Rendering this way keeps the list and unaffected
  rows from rerunning during append streaming when membership and order stay unchanged.
- For a collection with attachments, `attached(kind, id)()` tracks one attached row. Create that accessor once under
  its consuming owner, just like `row(id)`.
- Pass a lens handle to the same `useWindow`, for example `useWindow(() => app.index({ board: 'main' }).window())`.
  A lens has the same row and sync accessors, but no `meta()` or `attached()`.
- Both windows and values react to [data availability and errors](./usage.md#4-open-client-handles) through
  `dataState()` and `error()`.
- Do not turn `ids()` into an array of eagerly read rows in the parent. That makes the parent depend on every row.

## Values and events

```ts
import { useEvents, useValue } from 'sync-resource/client/solid';

const settings = useValue(() => app.settings({ board: 'main' }).open());
const notices = useEvents(() => app.notices({ board: 'main' }).on(showNotice));
```

`settings.value()` reads the current value and can be `undefined` before the first snapshot. `status()` and `refresh()`
are also available. `useEvents` returns the event subscription handle; notifications are best effort, not state.

## Ownership

The opener runs once. If scope params or the query change, remount under a new owner to dispose the old handle.
Solid's `onCleanup` releases windows, value handles, and event subscriptions automatically, and row/attachment
observers are released with their own consuming owners. This does not dispose the shared connection: its owner should
dispose `app.$client` when the app shuts down or the signed-in identity changes. Any mounted consumers then see
idle, empty handles with no error.

See [Usage](./usage.md) for contracts, actions, caching, and transports.
