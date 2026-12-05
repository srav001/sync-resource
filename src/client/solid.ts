import { batch, createMemo, createSignal, getOwner, onCleanup } from 'solid-js';
import type { Accessor } from 'solid-js';

import type { AnyCollectionContract, Val } from '../contract/index.ts';
import type { EventsHandle, ValueHandle, WindowHandle } from './core.ts';

type Subscribe = (listener: () => void) => () => void;

function observe<T>(read: () => T, subscribe: Subscribe): Accessor<T> {
	const [get, set] = createSignal(read());
	onCleanup(subscribe(() => batch(() => set(() => read()))));
	return get;
}

function observeOwned<T>(read: () => T, subscribe: Subscribe): Accessor<T> {
	return getOwner() ? observe(read, subscribe) : read;
}

export function useWindow<Item, Meta, Att extends Record<string, AnyCollectionContract>>(
	open: () => WindowHandle<Item, Meta, Att>
) {
	const handle = open();
	onCleanup(() => handle.dispose());
	const view = observe(
		() => ({ ids: handle.ids(), meta: handle.meta(), status: handle.status(), hasMore: handle.hasMore() }),
		(listener) => handle.subscribeIds(listener)
	);
	return {
		ids: createMemo(() => view().ids),
		meta: createMemo(() => view().meta),
		status: createMemo(() => view().status),
		hasMore: createMemo(() => view().hasMore),
		row: (id: string) =>
			observeOwned(
				() => handle.row(id),
				(listener) => handle.subscribeRow(id, listener)
			),
		attached<Kind extends keyof Att>(kind: Kind, id: string): Accessor<Val<Att[Kind]['item']> | undefined> {
			return observeOwned(
				() => handle.attached(kind, id),
				(listener) => handle.subscribeAttached(String(kind), id, listener)
			);
		},
		extend: () => handle.extend(),
		refresh: () => handle.refresh()
	};
}

export function useValue<Item>(open: () => ValueHandle<Item>) {
	const handle = open();
	onCleanup(() => handle.dispose());
	const view = observe(
		() => ({ value: handle.value(), status: handle.status() }),
		(listener) => handle.subscribe(listener)
	);
	return {
		value: createMemo(() => view().value),
		status: createMemo(() => view().status),
		refresh: () => handle.refresh()
	};
}

export function useEvents(open: () => EventsHandle): EventsHandle {
	const handle = open();
	onCleanup(() => handle.dispose());
	return handle;
}
