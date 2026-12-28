import { batch, createMemo, createSignal, getOwner, onCleanup } from 'solid-js';
import type { Accessor } from 'solid-js';

import type { AnyCollectionContract, Val } from '../contract/index.ts';
import type { SyncError } from '../shared/index.ts';
import { setHandleBatch } from './core.ts';
import type {
	EventsHandle,
	LensWindowHandle,
	ValueHandle,
	WindowDataState,
	WindowHandle,
	WindowStatus
} from './core.ts';

export type { WindowDataState } from './core.ts';

type Subscribe = (listener: () => void) => () => void;

function observe<T>(read: () => T, subscribe: Subscribe): Accessor<T> {
	const [get, set] = createSignal(read());
	onCleanup(subscribe(() => set(read)));
	return get;
}

function openHandle<H extends EventsHandle>(open: () => H, configureBatch = true): H {
	const handle = open();
	if (configureBatch) {
		setHandleBatch(handle, batch);
	}
	onCleanup(() => handle.dispose());
	return handle;
}

function observeOwned<T>(read: () => T, subscribe: Subscribe): Accessor<T> {
	return getOwner() ? observe(read, subscribe) : read;
}

type Attachments = Record<string, AnyCollectionContract>;

export interface SolidLensWindow<Item> {
	readonly ids: Accessor<readonly string[]>;
	readonly status: Accessor<WindowStatus>;
	readonly dataState: Accessor<WindowDataState>;
	readonly error: Accessor<SyncError | undefined>;
	readonly hasMore: Accessor<boolean>;
	row(id: string): Accessor<Item | undefined>;
	extend(): Promise<void>;
	refresh(): Promise<void>;
}

export interface SolidWindow<Item, Meta, Att extends Attachments> extends SolidLensWindow<Item> {
	readonly meta: Accessor<Meta | undefined>;
	attached<Kind extends keyof Att>(kind: Kind, id: string): Accessor<Val<Att[Kind]['item']> | undefined>;
}

export function useWindow<Item, Meta, Att extends Attachments>(
	open: () => WindowHandle<Item, Meta, Att>
): SolidWindow<Item, Meta, Att>;
export function useWindow<Item>(open: () => LensWindowHandle<Item>): SolidLensWindow<Item>;
export function useWindow<Item, Meta, Att extends Attachments>(
	open: () => LensWindowHandle<Item> | WindowHandle<Item, Meta, Att>
) {
	const handle = openHandle(open);
	const collection = 'meta' in handle ? handle : undefined;
	const view = observe(
		() => ({
			ids: handle.ids(),
			meta: collection?.meta(),
			status: handle.status(),
			dataState: handle.dataState(),
			error: handle.error(),
			hasMore: handle.hasMore()
		}),
		(listener) => handle.subscribeIds(listener)
	);
	const window = {
		ids: createMemo(() => view().ids),
		status: createMemo(() => view().status),
		dataState: createMemo(() => view().dataState),
		error: createMemo(() => view().error),
		hasMore: createMemo(() => view().hasMore),
		row: (id: string) =>
			observeOwned(
				() => handle.row(id),
				(listener) => handle.subscribeRow(id, listener)
			),
		extend: () => handle.extend(),
		refresh: () => handle.refresh()
	};
	if (!collection) {
		return window;
	}
	return {
		...window,
		meta: createMemo(() => view().meta),
		attached<Kind extends keyof Att>(kind: Kind, id: string) {
			return observeOwned(
				() => collection.attached(kind, id),
				(listener) => collection.subscribeAttached(String(kind), id, listener)
			);
		}
	};
}

export function useValue<Item>(open: () => ValueHandle<Item>) {
	const handle = openHandle(open);
	const view = observe(
		() => ({
			value: handle.value(),
			status: handle.status(),
			dataState: handle.dataState(),
			error: handle.error()
		}),
		(listener) => handle.subscribe(listener)
	);
	return {
		value: createMemo(() => view().value),
		status: createMemo(() => view().status),
		dataState: createMemo(() => view().dataState),
		error: createMemo(() => view().error),
		refresh: () => handle.refresh()
	};
}

export function useEvents(open: () => EventsHandle): EventsHandle {
	return openHandle(open, false);
}
