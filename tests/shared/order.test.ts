import { describe, expect, it } from 'vite-plus/test';

import { runInOrder } from '../../src/shared/order.ts';

const never = new AbortController().signal;

describe('runInOrder', () => {
	it('keeps no chain after 10,000 calls over distinct keys', async () => {
		const chains = new Map<string, Promise<unknown>>();
		await Promise.all(
			Array.from({ length: 10_000 }, (_, index) =>
				runInOrder(
					chains,
					[`key-${String(index)}`],
					never,
					async () => index,
					() => -1
				)
			)
		);
		await new Promise((resolve) => setTimeout(resolve, 0));
		expect(chains.size).toBe(0);
	});

	it('keeps no chain after shared, multi-key, failed and aborted calls', async () => {
		const chains = new Map<string, Promise<unknown>>();
		const calls = Array.from({ length: 10_000 }, (_, index) => {
			const controller = new AbortController();
			const call = runInOrder(
				chains,
				index % 3 === 0
					? [`key-${String(index % 7)}`, `key-${String(index % 11)}`]
					: [`key-${String(index % 50)}`],
				controller.signal,
				async () => {
					if (index % 5 === 0) {
						throw new Error('failed');
					}
					return index;
				},
				() => -1
			).catch(() => -2);
			if (index % 13 === 0) {
				controller.abort();
			}
			return call;
		});
		const results = await Promise.all(calls);
		await new Promise((resolve) => setTimeout(resolve, 0));
		expect(results.filter((result) => result === -1).length).toBeGreaterThan(0);
		expect(chains.size).toBe(0);
	});
});
