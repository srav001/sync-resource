import { afterEach, describe, expect, it, vi } from 'vite-plus/test';

import { createRuntime, type CacheAdapter } from '../../src/client/core.ts';
import { noopCache, noopTransport } from '../fixtures/clientRuntime.ts';

const DAY_MS = 24 * 60 * 60 * 1000;

afterEach(() => {
	vi.useRealTimers();
});

describe('library cache expiry sweep', () => {
	it('calls deleteExpired once, 60 seconds after start, with the runtime time and without reading values', async () => {
		vi.useFakeTimers({ now: 10 * DAY_MS });
		const get = vi.fn(async () => undefined);
		const deleteExpired = vi.fn(async () => {});
		const now = vi.fn(() => 42 * DAY_MS);
		const runtime = createRuntime({
			cache: { ...noopCache, get, deleteExpired },
			transport: noopTransport,
			now
		});
		await vi.advanceTimersByTimeAsync(59_000);
		expect(deleteExpired).not.toHaveBeenCalled();
		await vi.advanceTimersByTimeAsync(1_000);
		expect(deleteExpired).toHaveBeenCalledTimes(1);
		expect(deleteExpired).toHaveBeenCalledWith(42 * DAY_MS);
		await vi.advanceTimersByTimeAsync(2 * DAY_MS);
		expect(deleteExpired).toHaveBeenCalledTimes(1);
		expect(get).not.toHaveBeenCalled();
		runtime.dispose();
	});

	it('never calls deleteExpired when the runtime is disposed before 60 seconds', async () => {
		vi.useFakeTimers({ now: 10 * DAY_MS });
		const deleteExpired = vi.fn(async () => {});
		const runtime = createRuntime({ cache: { ...noopCache, deleteExpired }, transport: noopTransport });
		await vi.advanceTimersByTimeAsync(59_000);
		runtime.dispose();
		await vi.advanceTimersByTimeAsync(60_000);
		expect(deleteExpired).not.toHaveBeenCalled();
	});

	// Plain functions, not vi.fn: a spy observes its returned promise and would hide an unhandled rejection.
	it.each([
		[
			'rejects',
			async (): Promise<void> => {
				throw new Error('storage unavailable');
			}
		],
		[
			'throws synchronously',
			(): Promise<void> => {
				throw new Error('storage unavailable');
			}
		]
	])('handles a deleteExpired that %s without an unhandled rejection', async (_failure, deleteExpired) => {
		vi.useFakeTimers({ now: 10 * DAY_MS });
		let calls = 0;
		const adapter: CacheAdapter = {
			...noopCache,
			deleteExpired() {
				calls += 1;
				return deleteExpired();
			}
		};
		const runtime = createRuntime({ cache: adapter, transport: noopTransport });
		await vi.advanceTimersByTimeAsync(60_000);
		vi.useRealTimers();
		// Yield a real macrotask so Node reports any unhandled rejection before the test ends.
		await new Promise((resolve) => setTimeout(resolve, 0));
		expect(calls).toBe(1);
		runtime.dispose();
	});
});
