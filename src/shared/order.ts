// Calls that share a key run one at a time, in call order. A call waits only on calls registered before it, so several
// keys cannot deadlock. A call given a cancellation whose signal aborts while it waits settles at once through `aborted`
// without running, and later calls still wait for the calls it was waiting on. Without one a call always runs.
export interface OrderCancellation<T> {
	readonly signal: AbortSignal;
	readonly aborted: () => T | Promise<T>;
}

export function runInOrder<T>(
	chains: Map<string, Promise<unknown>>,
	keys: readonly string[],
	run: () => Promise<T>,
	cancellation?: OrderCancellation<T>
): Promise<T> {
	if (keys.length === 0) {
		return run();
	}
	const previous = keys.flatMap((key) => chains.get(key) ?? []);
	const ready = previous.length > 0 ? Promise.all(previous) : undefined;
	const result = !ready
		? run()
		: cancellation
			? waitUnlessAborted(ready, cancellation.signal).then((value) =>
					value === undefined ? cancellation.aborted() : run()
				)
			: ready.then(run);
	const tail = Promise.allSettled([ready, result]);
	for (const key of keys) {
		chains.set(key, tail);
	}
	tail.then(
		() => {
			for (const key of keys) {
				if (chains.get(key) === tail) {
					chains.delete(key);
				}
			}
		},
		() => {}
	);
	return result;
}

export function waitUnlessAborted<T>(promise: Promise<T>, signal: AbortSignal): Promise<T | undefined> {
	if (signal.aborted) {
		return Promise.resolve(undefined);
	}
	let onAbort!: () => void;
	const aborted = new Promise<undefined>((resolve) => {
		onAbort = () => resolve(undefined);
		signal.addEventListener('abort', onAbort, { once: true });
	});
	return Promise.race([promise, aborted]).finally(() => signal.removeEventListener('abort', onAbort));
}
