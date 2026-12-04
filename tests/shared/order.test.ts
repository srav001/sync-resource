import { describe, expect, it } from 'vite-plus/test';

import { runInOrder } from '../../src/shared/order.ts';

const never = new AbortController().signal;

describe('runInOrder', () => {
	it('runs a call with no keys at once and keeps no chain', async () => {
		const chains = new Map<string, Promise<unknown>>();
		let ran = false;
		const result = runInOrder(chains, [], async () => {
			ran = true;
			return 'done';
		});
		expect(ran).toBe(true);
		expect(chains.size).toBe(0);
		expect(await result).toBe('done');
	});

	it('keeps no chain after 10,000 calls over distinct keys', async () => {
		const chains = new Map<string, Promise<unknown>>();
		await Promise.all(
			Array.from({ length: 10_000 }, (_, index) =>
				runInOrder(chains, [`key-${String(index)}`], async () => index, { signal: never, aborted: () => -1 })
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
				async () => {
					if (index % 5 === 0) {
						throw new Error('failed');
					}
					return index;
				},
				{ signal: controller.signal, aborted: () => -1 }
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

	it('settles an aborted waiter at once, without running it, while later calls still wait for the call it waited on', async () => {
		const chains = new Map<string, Promise<unknown>>();
		const order: string[] = [];
		let releaseFirst!: () => void;
		const first = runInOrder(chains, ['k'], async () => {
			await new Promise<void>((resolve) => (releaseFirst = resolve));
			order.push('first');
			return 'first';
		});
		const controller = new AbortController();
		const second = runInOrder(
			chains,
			['k'],
			async () => {
				order.push('second');
				return 'second';
			},
			{ signal: controller.signal, aborted: () => 'aborted' }
		);
		const third = runInOrder(chains, ['k'], async () => {
			order.push('third');
			return 'third';
		});
		controller.abort();

		expect(await second).toBe('aborted');
		await new Promise((resolve) => setTimeout(resolve, 0));
		expect(order).toEqual([]);
		releaseFirst();
		expect(await Promise.all([first, third])).toEqual(['first', 'third']);
		expect(order).toEqual(['first', 'third']);
	});
});
