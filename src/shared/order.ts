// Calls that share a key run one at a time, in call order. A call waits only on calls registered before it, so several
// keys cannot deadlock. A call aborted while it waits settles at once without running, and later calls still wait for
// the calls it was waiting on.
export function runInOrder<T>(
	chains: Map<string, Promise<unknown>>,
	keys: readonly string[],
	signal: AbortSignal,
	run: () => Promise<T>,
	aborted: () => T | Promise<T>
): Promise<T> {
	const previous = keys.flatMap((key) => chains.get(key) ?? []);
	const ready = previous.length > 0 ? Promise.all(previous) : undefined;
	const result = ready
		? waitUnlessAborted(ready, signal).then((value) => (value === undefined ? aborted() : run()))
		: run();
	const tail = Promise.allSettled([ready, result]);
	for (const key of keys) {
		chains.set(key, tail);
	}
	void tail.then(() => {
		for (const key of keys) {
			if (chains.get(key) === tail) {
				chains.delete(key);
			}
		}
	});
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
