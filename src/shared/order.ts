// Calls that share a key run one at a time, in call order. A call waits only on calls registered before it, so several
// keys cannot deadlock.
export function runInOrder<T>(chains: Map<string, Promise<unknown>>, keys: readonly string[], run: () => Promise<T>) {
	const previous = keys.flatMap((key) => chains.get(key) ?? []);
	const result = previous.length > 0 ? Promise.all(previous).then(run) : run();
	const tail = result.then(
		() => undefined,
		() => undefined
	);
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
