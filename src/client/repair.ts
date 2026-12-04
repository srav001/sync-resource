import { isUnrefableTimer } from '../shared/guards.ts';
import type { SyncError } from '../shared/index.ts';
import { err, type SyncResult } from '../shared/result.ts';

type RepairResult = SyncResult<void, SyncError>;

const FIRST_DELAY_MS = 1_000;
const MAX_DELAY_MS = 30_000;

export interface RepairScheduler {
	// A view may have become stale: start a pass when one is owed, unless one is running or waiting to retry.
	report(): void;
	// An explicit repair: join the running pass, else run one now, also while a retry waits.
	now(): Promise<RepairResult>;
	dispose(): void;
}

type SchedulerState =
	| { readonly tag: 'idle' }
	| { readonly tag: 'running'; readonly pass: Promise<RepairResult> }
	| { readonly tag: 'waiting'; readonly timer: ReturnType<typeof setTimeout> }
	| { readonly tag: 'disposed' };

// The store's debt is what its views and its stream owe, and the scheduler owns when a pass runs:
// idle -> running -> idle when the pass ends with no debt, running -> waiting -> running while debt remains, so a debt
// that cannot be repaired is retried on a doubling delay, never once per envelope. A waiting timer that finds no debt
// runs nothing and returns to idle.
export function createRepairScheduler(
	hasDebt: () => boolean,
	run: () => RepairResult | Promise<RepairResult>
): RepairScheduler {
	let state: SchedulerState = { tag: 'idle' };
	let delay = FIRST_DELAY_MS;

	function startPass(): Promise<RepairResult> {
		const pass: Promise<RepairResult> = Promise.resolve()
			.then(() => (state.tag === 'disposed' ? err('disposed', 'Repair scheduler was disposed.') : run()))
			.catch((cause) => err('internal', cause instanceof Error ? cause.message : String(cause), { cause }))
			.then((result) => {
				if (state.tag === 'running') {
					endPass();
				}
				return result;
			});
		state = { tag: 'running', pass };
		return pass;
	}

	function goIdle(): void {
		state = { tag: 'idle' };
		delay = FIRST_DELAY_MS;
	}

	function endPass(): void {
		if (!hasDebt()) {
			goIdle();
			return;
		}
		const timer = setTimeout(() => (hasDebt() ? startPass() : goIdle()), delay * (0.5 + Math.random() / 2));
		if (isUnrefableTimer(timer)) {
			timer.unref();
		}
		state = { tag: 'waiting', timer };
		delay = Math.min(delay * 2, MAX_DELAY_MS);
	}

	return {
		report() {
			if (state.tag === 'idle' && hasDebt()) {
				startPass();
			}
		},
		now() {
			if (state.tag === 'disposed') {
				return Promise.resolve(err('disposed', 'Repair scheduler was disposed.'));
			}
			if (state.tag === 'running') {
				return state.pass;
			}
			if (state.tag === 'waiting') {
				clearTimeout(state.timer);
			}
			return startPass();
		},
		dispose() {
			if (state.tag === 'waiting') {
				clearTimeout(state.timer);
			}
			state = { tag: 'disposed' };
		}
	};
}
