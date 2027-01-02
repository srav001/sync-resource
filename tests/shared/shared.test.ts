import { describe, expect, expectTypeOf, it } from 'vite-plus/test';

import {
	DEFAULT_ROPE_MAX_CHUNKS,
	PROTOCOL_VERSION,
	SSE_HEARTBEAT_BYTES,
	SseParser,
	SyncError,
	applyAppendToRope,
	byteLengthUtf8,
	compareSortKeys,
	createRope,
	decodeClientFrame,
	decodeDeltaBody,
	decodeServerFrame,
	encodeCoalescedDelta,
	encodeSseBytes,
	encodeSseLine,
	encodeUtf8,
	encodeWireFrame,
	err,
	flattenRope,
	fnv1aHash,
	formatSubTarget,
	fromWireError,
	inRange,
	isBoolean,
	isFiniteNumber,
	isJsonObject,
	isJsonValue,
	isNumber,
	isString,
	isSyncError,
	isSyncWireError,
	normalizeSyncError,
	ok,
	parseSubTarget,
	parseWireLine,
	stableJson,
	syncError,
	syncErrorDefaultRetryable,
	syncErrorStatus
} from '../../src/shared/index.ts';
import type {
	ClientWireFrame,
	DeltaBody,
	DeltaOp,
	JsonValue,
	ResetReason,
	ServerWireFrame,
	SyncErrorTag,
	SyncResult
} from '../../src/shared/index.ts';
import { parseBoundedJson } from '../../src/shared/protocol.ts';
import { appendedUtf8Bytes } from '../../src/shared/stableJson.ts';

describe('JSON, ordering and UTF-8', () => {
	it('canonically serializes JSON and rejects invalid values', () => {
		expect(stableJson({ b: 1, a: 2 })).toBe(stableJson({ a: 2, b: 1 }));
		const record: Record<string, JsonValue> = { z: [null, false, 2, 'a"b', { b: 1, a: 0 }] };
		expect(stableJson(record)).toBe('{"z":[null,false,2,"a\\"b",{"a":0,"b":1}]}');
		expect(() => stableJson(new Array<JsonValue>(1))).toThrow(TypeError);

		const object: Record<string, unknown> = {};
		object.self = object;
		const array: unknown[] = [];
		array.push(array);
		const shared = { x: [null, true, 1, 'value'] };
		expect(isJsonValue([shared, shared, [], {}])).toBe(true);
		class RewrittenArray extends Array<JsonValue> {
			toJSON() {
				return 'rewritten';
			}
		}
		let nested: JsonValue = null;
		for (let i = 0; i < 128; i++) {
			nested = [nested];
		}
		expect(isJsonValue(nested)).toBe(true);
		expect(stableJson(nested)).toBe('['.repeat(128) + 'null' + ']'.repeat(128));
		const hiddenHook = Object.defineProperty({}, 'toJSON', { value: () => false });
		const accessor = {
			get value() {
				return 1;
			}
		};
		for (const invalid of [new Date(0), new RewrittenArray(), [nested], { x: undefined }, hiddenHook, accessor]) {
			expect(isJsonValue(invalid)).toBe(false);
			expect(() => stableJson(invalid)).toThrow(TypeError);
		}
		const dictionary = { ['__proto__']: null, a: 1 };
		Object.setPrototypeOf(dictionary, null);
		expect(stableJson(dictionary)).toBe('{"__proto__":null,"a":1}');
		for (const input of [object, array, undefined, 1n, NaN, Infinity, -Infinity]) {
			expect(isJsonValue(input)).toBe(false);
		}
		expect(isString('')).toBe(true);
		expect(isString(1)).toBe(false);
		expect(isBoolean(false)).toBe(true);
		expect(isBoolean(0)).toBe(false);
		expect(isNumber(Infinity)).toBe(true);
		expect(isNumber('1')).toBe(false);
		expect(isFiniteNumber(Infinity)).toBe(false);
		expect(isFiniteNumber(1)).toBe(true);
		expect(isJsonObject({})).toBe(true);
		expect(isJsonObject([])).toBe(false);
		expect(isJsonObject(null)).toBe(false);
	});

	it('orders sort keys and checks open, closed and unbounded ranges', () => {
		expect(compareSortKeys([2], [10])).toBeLessThan(0);
		expect(compareSortKeys(['2'], ['10'])).toBeGreaterThan(0);
		for (const invalid of [NaN, Infinity, -Infinity]) {
			expect(() => compareSortKeys([1, invalid], [2])).toThrow(RangeError);
		}
		expect(compareSortKeys([2], ['1'])).toBeLessThan(0);
		expect(compareSortKeys(['1'], [2])).toBeGreaterThan(0);
		expect(compareSortKeys([1], [1, 'a'])).toBeLessThan(0);
		expect(compareSortKeys([1, 'a'], [1])).toBeGreaterThan(0);
		expect(compareSortKeys([1, 'a'], [1, 'a'])).toBe(0);

		expect(inRange([2], {})).toBe(true);
		expect(inRange([1], { from: [1] })).toBe(true);
		expect(inRange([0], { from: [1], fromInclusive: true })).toBe(false);
		expect(inRange([1], { from: [1], fromInclusive: false })).toBe(false);
		expect(inRange([2], { to: [2], toInclusive: true })).toBe(true);
		expect(inRange([2], { to: [2], toInclusive: false })).toBe(false);
		expect(inRange([1], { to: [2], toInclusive: false })).toBe(true);
		expect(inRange([3], { to: [2] })).toBe(false);
	});

	it('counts UTF-8 bytes, including surrogate pairs split across appends', () => {
		const input = 'aé漢😀';
		expect([...encodeUtf8(input)]).toEqual([97, 195, 169, 230, 188, 162, 240, 159, 152, 128]);
		expect(byteLengthUtf8(input)).toBe(10);
		for (let split = 0; split <= input.length; split++) {
			const prefix = input.slice(0, split);
			expect(byteLengthUtf8(prefix) + appendedUtf8Bytes(prefix, input.slice(split))).toBe(10);
		}
		expect(byteLengthUtf8('\ud83d')).toBe(3);
		expect(byteLengthUtf8('\ude00')).toBe(3);
	});

	it('hashes UTF-8 deterministically with FNV-1a', () => {
		expect(fnv1aHash('')).toBe('811c9dc5');
		expect(fnv1aHash('hello')).toBe('4f9f2cab');
		expect(fnv1aHash('😀')).toBe('33a29608');
		expect(fnv1aHash('😀')).not.toBe(fnv1aHash('😁'));
	});
});

describe('errors and results', () => {
	const defaults = {
		Forbidden: [403, false],
		NotFound: [404, false],
		Conflict: [409, false],
		Revoked: [403, false],
		OutcomeUnknown: [503, false],
		Validation: [400, false],
		Unauthorized: [401, false],
		RateLimited: [429, true],
		Transport: [502, true],
		Protocol: [400, false],
		Unavailable: [503, true],
		Cancelled: [499, false]
	} as const satisfies Record<SyncErrorTag, readonly [number, boolean]>;

	it('maps all tags to their public wire defaults', () => {
		const isKnownTag = (tag: string): tag is SyncErrorTag => Object.hasOwn(defaults, tag);
		for (const tag of Object.keys(defaults)) {
			if (!isKnownTag(tag)) {
				continue;
			}
			const [status, retryable] = defaults[tag];
			expect(syncErrorStatus(tag)).toBe(status);
			expect(syncErrorDefaultRetryable(tag)).toBe(retryable);
			const wire = { _tag: tag, message: 'failed', status, retryable };
			expect(syncError(tag, 'failed').toWire()).toStrictEqual(wire);
			expect(isSyncWireError(wire)).toBe(true);
			expect(fromWireError(wire).toWire()).toStrictEqual(wire);
		}
	});

	it('round-trips overrides and details but does not serialize the cause', () => {
		const cause = new Error('internal');
		const error = new SyncError('Transport', 'failed', { status: 504, retryable: false, details: [null], cause });
		const wire = error.toWire();
		expect(wire).toStrictEqual({
			_tag: 'Transport',
			message: 'failed',
			status: 504,
			retryable: false,
			details: [null]
		});
		expect(error.cause).toBe(cause);
		expect(isSyncError(error)).toBe(true);
		expect(isSyncError(wire)).toBe(false);
		expect(isSyncWireError(wire)).toBe(true);
		expect(fromWireError(wire)).toBeInstanceOf(SyncError);
		for (const status of [99, 100, 199, 200.5, 204, 205, 304, 399, 400.5, 600, NaN, Infinity]) {
			expect(() => syncError('Transport', 'failed', { status })).toThrow(RangeError);
			expect(isSyncWireError({ ...wire, status })).toBe(false);
		}
		for (const status of [400, 599]) {
			expect(isSyncWireError(syncError('Protocol', 'failed', { status }).toWire())).toBe(true);
		}
		expect(fromWireError(wire).toWire()).toStrictEqual(wire);
		for (const invalid of [
			null,
			{ ...wire, _tag: null },
			{ ...wire, _tag: 'toString' },
			{ ...wire, message: 1 },
			{ ...wire, retryable: 'false' },
			{ ...wire, status: Infinity },
			{ ...wire, details: [undefined] }
		]) {
			expect(isSyncWireError(invalid)).toBe(false);
		}
	});

	it('normalizes each error source', () => {
		const error = syncError('Forbidden', 'denied');
		expect(normalizeSyncError(error)).toBe(error);
		expect(normalizeSyncError(error.toWire()).toWire()).toStrictEqual(error.toWire());
		const native = new Error('broken');
		expect(normalizeSyncError(native)).toMatchObject({ _tag: 'Transport', message: 'broken', cause: native });
		expect(normalizeSyncError('stop', 'Cancelled')).toMatchObject({
			_tag: 'Cancelled',
			message: 'stop',
			cause: 'stop'
		});
		expect(normalizeSyncError(42)).toMatchObject({
			_tag: 'Transport',
			message: 'Synchronization failed.',
			cause: 42
		});
	});

	it('discriminates success and failure by ok', () => {
		const results: SyncResult<number, string>[] = [ok(7), err('broken')];
		expect(results).toStrictEqual([
			{ ok: true, value: 7 },
			{ ok: false, error: 'broken' }
		]);
		for (const result of results) {
			if (result.ok) {
				expectTypeOf(result.value).toEqualTypeOf<number>();
				expect(result.value).toBe(7);
			} else {
				expectTypeOf(result.error).toEqualTypeOf<string>();
				expect(result.error).toBe('broken');
			}
		}
	});
});

describe('text rope', () => {
	it('enforces UTF-8 limits on creation and append', () => {
		expect(() => createRope('😀', 1, 3)).toThrow(RangeError);
		for (const invalid of [NaN, -1, 0.5, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
			expect(() => createRope('', invalid)).toThrow(RangeError);
			expect(() => createRope('', 0, invalid)).toThrow(RangeError);
			expect(applyAppendToRope(createRope('', 0), { textGen: invalid, baseOffset: 0, chunk: 'x' })).toStrictEqual(
				{ ok: false, reason: 'stale_gen' }
			);
		}
		expect(() => createRope('', 0, 0)).toThrow(RangeError);
		const rope = createRope('😀', 1, 4);
		expect(rope).toMatchObject({ totalBytes: 4, totalLength: 2 });
		expect(flattenRope(rope)).toBe('😀');
		expect(applyAppendToRope(rope, { textGen: 1, baseOffset: 2, chunk: 'a' })).toStrictEqual({
			ok: false,
			reason: 'overflow'
		});
		expect(applyAppendToRope(rope, { textGen: 2, baseOffset: 0, chunk: 'é漢' })).toStrictEqual({
			ok: false,
			reason: 'overflow'
		});
	});

	it('handles duplicate and overlapping appends, gaps, and generation changes', () => {
		const rope = createRope('abc', 2);
		const duplicate = applyAppendToRope(rope, { textGen: 2, baseOffset: 1, chunk: 'bc' });
		expect(duplicate).toStrictEqual({ ok: true, changed: false, rope });
		expect(duplicate.ok && duplicate.rope).toBe(rope);
		const overlap = applyAppendToRope(rope, { textGen: 2, baseOffset: 1, chunk: 'bcde' });
		expect(overlap.ok && overlap.changed && flattenRope(overlap.rope)).toBe('abcde');
		const reset = applyAppendToRope(rope, { textGen: 3, baseOffset: 0, chunk: 'é' });
		expect(reset).toStrictEqual({ ok: true, changed: true, rope: createRope('é', 3) });
		for (const baseOffset of [-1, 0.5, Infinity, Number.MAX_SAFE_INTEGER + 1, 4]) {
			expect(applyAppendToRope(rope, { textGen: 2, baseOffset, chunk: 'x' })).toStrictEqual({
				ok: false,
				reason: 'gap'
			});
		}
		expect(applyAppendToRope(rope, { textGen: 3, baseOffset: 1, chunk: 'x' })).toStrictEqual({
			ok: false,
			reason: 'gap'
		});
		expect(applyAppendToRope(rope, { textGen: 1, baseOffset: 0, chunk: 'x' })).toStrictEqual({
			ok: false,
			reason: 'stale_gen'
		});
	});

	it('compacts sequential chunks without losing text or byte counts', () => {
		let rope = createRope('', 1);
		for (let index = 1; index <= DEFAULT_ROPE_MAX_CHUNKS + 1; index++) {
			const result = applyAppendToRope(rope, { textGen: 1, baseOffset: index - 1, chunk: 'é' });
			if (!result.ok) {
				throw new Error(result.reason);
			}
			rope = result.rope;
			expect(result.changed).toBe(true);
			expect(rope.chunks.length).toBeLessThanOrEqual(DEFAULT_ROPE_MAX_CHUNKS);
			expect(rope.totalBytes).toBe(index * 2);
			expect(flattenRope(rope)).toBe('é'.repeat(index));
			if (index === DEFAULT_ROPE_MAX_CHUNKS) {
				expect(rope.chunks).toStrictEqual(['é'.repeat(index)]);
			}
		}
	});

	it('combines a split surrogate pair within the same byte budget', () => {
		const high = applyAppendToRope(createRope('', 1, 4), { textGen: 1, baseOffset: 0, chunk: '\ud83d' });
		if (!high.ok) {
			throw new Error(high.reason);
		}
		expect(high.rope.totalBytes).toBe(3);
		const low = applyAppendToRope(high.rope, { textGen: 1, baseOffset: 1, chunk: '\ude00' });
		expect(low.ok && flattenRope(low.rope)).toBe('😀');
		expect(low.ok && low.rope.totalBytes).toBe(4);
	});
});

const target = { subId: 't1.4', gen: 2 };
const feed = { feed: 'notes', params: { board: 1 } };
const req = { t: 'req', reqId: 'r', ...feed } as const;
const wireError = syncError('OutcomeUnknown', 'unknown').toWire();
const ops = [
	{ op: 'upsert', key: 'a', rev: 1, row: { title: 'Note' }, sortKey: [1, 'a'], sourceScope: 'origin' },
	{ op: 'remove', key: 'b', rev: 2, sourceScope: 'origin' },
	{ op: 'append', key: 'a', rev: 3, field: 'title', textGen: 1, baseOffset: 4, chunk: '!' },
	{ op: 'attachUpsert', key: 'x', rev: 4, kind: 'labels', row: null },
	{ op: 'attachRemove', key: 'y', rev: 5, kind: 'labels' },
	{ op: 'advance', through: 6 }
] as const satisfies readonly DeltaOp[];
const delta = { epoch: 'e', fromExclusive: 0, throughInclusive: 6, ops, includedMutations: ['m'] } satisfies DeltaBody;
const subAdd = {
	...target,
	...feed,
	query: null,
	window: { limit: 10, after: 'a' },
	at: 1,
	epoch: 'e',
	attachedRefs: { tags: ['x'] }
};
const res = { t: 'res', reqId: 'r', at: 6 } as const;
const hello = {
	t: 'hello',
	v: PROTOCOL_VERSION,
	contractVersion: 'v',
	clientId: 'c',
	term: 1,
	sessionGen: 2,
	maxFrameBytes: 100
} as const;
const welcome = {
	t: 'welcome',
	v: PROTOCOL_VERSION,
	contractVersion: 'v',
	sessionId: 's',
	sessionGen: 2,
	term: 1,
	maxFrameBytes: 100,
	defaultCredit: 64,
	heartbeatMs: 500
} as const;
const action = {
	...req,
	op: 'action',
	action: 'add',
	input: null,
	mutationId: 'm',
	attempt: 1,
	clientNamespace: 'c'
} as const;
const snapshot = { ...req, op: 'snapshot', query: {}, limit: 20, after: 'a', ...target } as const;
const resetReasons: Record<ResetReason, true> = {
	gap: true,
	restart: true,
	evicted: true,
	overflow: true,
	schema: true,
	manual: true
};

function expectProtocolFailure(result: SyncResult<unknown>, message = 'Invalid wire payload.') {
	expect(result).toStrictEqual(err(syncError('Protocol', message)));
}

function invalidVariants<T extends object>(frame: T, fields: { [K in keyof T]?: unknown }): object[] {
	const variants: object[] = [];
	for (const [key, value] of Object.entries(fields)) {
		variants.push({ ...frame, [key]: value });
	}
	return variants;
}

describe('wire protocol', () => {
	it('round-trips subscription targets and rejects invalid generation tokens', () => {
		expect(formatSubTarget('t1.4', 2)).toBe('t1.4@2');
		expect(parseSubTarget('t1.4@2')).toStrictEqual(target);
		expect(parseSubTarget(formatSubTarget('a@b', 3))).toStrictEqual({ subId: 'a@b', gen: 3 });
		for (const invalid of [
			't1.4',
			'@1',
			't@',
			't@0',
			't@01',
			'a,b@1',
			'a\tb@1',
			't@1\n',
			't@-1',
			't@1.2',
			't@x',
			't@9007199254740992'
		]) {
			expect(parseSubTarget(invalid)).toBeUndefined();
		}
		expect(() => formatSubTarget('a,b', 1)).toThrow(RangeError);
		expect(() => formatSubTarget('a', 0)).toThrow(RangeError);
	});

	it('separates coalesced targets from the raw body without parsing JSON', () => {
		const targets = ['t1.4@2', 't3.9@1'];
		const bodyJson = JSON.stringify(delta);
		const line = encodeCoalescedDelta(targets, bodyJson);
		expect(line).toBe(`t1.4@2,t3.9@1\t${bodyJson}`);
		expect(parseWireLine(line)).toStrictEqual({ kind: 'coalesced', targets, bodyJson });
		expect(parseWireLine('t1.4@2\t{invalid')).toStrictEqual({
			kind: 'coalesced',
			targets: ['t1.4@2'],
			bodyJson: '{invalid'
		});
		expect(parseWireLine(line, encodeUtf8(line).length)).toStrictEqual({ kind: 'coalesced', targets, bodyJson });
		expect(() => parseWireLine(line, line.length - 1)).toThrow(RangeError);
		expect(() => parseWireLine(line, NaN)).toThrow(RangeError);
		for (const raw of [' \t{"t":\t"ping","ts":1}', '{"t":\t"ping","ts":1}', 'malformed', '\tmissing-target']) {
			expect(parseWireLine(raw)).toStrictEqual({ kind: 'frame', raw });
		}
	});

	it('round-trips every client frame and request operation', () => {
		const frames = [
			hello,
			{ t: 'sub', add: [subAdd], remove: [target] },
			{ t: 'sub' },
			snapshot,
			{ ...snapshot, op: 'extend' },
			action,
			{ ...req, op: 'jobStatus', action: 'add', jobId: 'j' },
			{ t: 'req', reqId: 'cancel', op: 'cancel', targetReqId: 'r' },
			{ t: 'ack', items: [{ ...target, seq: 6 }] },
			{
				t: 'credit',
				items: [
					{ ...target, add: 10 },
					{ ...target, add: 5, grantSeq: 1 }
				]
			},
			{ t: 'ping', ts: 1 },
			{ t: 'pong', ts: 1 }
		] satisfies ClientWireFrame[];
		for (const frame of frames) {
			expect(decodeClientFrame(encodeWireFrame(frame))).toStrictEqual(ok(frame));
		}
	});

	it('round-trips every server frame, delta operation and reset reason', () => {
		const isResetReason = (reason: string): reason is ResetReason => Object.hasOwn(resetReasons, reason);
		const frames: ServerWireFrame[] = [
			welcome,
			{
				t: 'subResult',
				results: [
					{ ...target, status: 'resumed', epoch: 'e', at: 6 },
					{ ...target, status: 'snapshot_required' },
					{ ...target, status: 'denied', error: wireError }
				]
			},
			{ ...res, ok: true, data: ['row'], epoch: 'e', chunkId: 1, done: false },
			{ ...res, ok: false, error: wireError, actionError: { reason: 'unknown' }, outcomeUnknown: true },
			{ t: 'delta', ...target, ...delta },
			{ t: 'event', ...target, eventId: 'ev', payload: null },
			{ t: 'revoked', ...target, scope: 'notes', reason: 'access changed' }
		];
		for (const reason of Object.keys(resetReasons)) {
			if (isResetReason(reason)) {
				frames.push({ t: 'reset', ...target, reason });
			}
		}
		frames.push({ t: 'ping', ts: 1 }, { t: 'pong', ts: 1 });
		for (const frame of frames) {
			expect(decodeServerFrame(encodeWireFrame(frame))).toStrictEqual(ok(frame));
		}
		expect(decodeDeltaBody(JSON.stringify(delta))).toStrictEqual(ok(delta));
	});

	it('enforces integer positions and paired checkpoint and chunk fields', () => {
		for (const position of [-1, 0.5, Number.MAX_SAFE_INTEGER + 1]) {
			for (const frame of [
				{ ...action, attempt: position },
				{ t: 'sub', add: [{ ...subAdd, at: position }] },
				{ ...snapshot, gen: position },
				{ t: 'ack', items: [{ ...target, seq: position }] },
				{ t: 'credit', items: [{ ...target, add: 1, grantSeq: position }] }
			]) {
				expectProtocolFailure(decodeClientFrame(JSON.stringify(frame)));
			}
			for (const frame of [
				{ ...res, ok: true, data: null, at: position },
				{ ...res, ok: true, data: null, chunkId: position },
				{ t: 'event', ...target, gen: position, eventId: 'ev', payload: null }
			]) {
				expectProtocolFailure(decodeServerFrame(JSON.stringify(frame)));
			}
			for (const body of [
				{ ...delta, fromExclusive: position },
				{ ...delta, throughInclusive: position },
				{ ...delta, ops: [{ ...ops[2], rev: position }] },
				{ ...delta, ops: [{ ...ops[2], textGen: position }] }
			]) {
				expectProtocolFailure(decodeDeltaBody(JSON.stringify(body)));
			}
		}
		for (const frame of [
			{ ...action, attempt: 0 },
			{ t: 'sub', remove: [{ ...target, gen: 0 }] },
			{ t: 'sub', add: [{ ...subAdd, epoch: undefined }] },
			{ t: 'credit', items: [{ ...target, add: 1, grantSeq: 0 }] }
		]) {
			expectProtocolFailure(decodeClientFrame(JSON.stringify(frame)));
		}
		expectProtocolFailure(decodeServerFrame(JSON.stringify({ ...res, ok: true, data: null, done: false })));
		expectProtocolFailure(decodeDeltaBody(JSON.stringify({ ...delta, fromExclusive: 2, throughInclusive: 1 })));
		const chunk = { ...res, ok: true, data: null, chunkId: 0, done: true };
		expect(decodeServerFrame(JSON.stringify(chunk))).toStrictEqual(ok(chunk));
	});

	it('rejects malformed client fields in otherwise valid frames', () => {
		const subAdds: unknown[] = [
			null,
			...invalidVariants(subAdd, {
				subId: null,
				feed: 1,
				params: undefined,
				at: '',
				epoch: 1,
				window: null,
				attachedRefs: { tags: [1] }
			}),
			{ ...subAdd, window: { limit: '1' } },
			{ ...subAdd, window: { after: 1 } },
			{ ...subAdd, attachedRefs: [] }
		];
		const frames: unknown[] = [
			null,
			{ t: 'welcome' },
			...invalidVariants(hello, {
				v: 2,
				contractVersion: 1,
				clientId: null,
				term: '1',
				sessionGen: '',
				maxFrameBytes: ''
			}),
			{ t: 'sub', add: {} },
			{ t: 'sub', remove: [{ ...target, gen: '2' }] },
			...invalidVariants(snapshot, {
				reqId: null,
				feed: null,
				params: undefined,
				op: 'nope',
				limit: '1',
				after: 1,
				subId: 1,
				gen: ''
			}),
			...invalidVariants(action, { action: 1, input: undefined, mutationId: 1, attempt: '', clientNamespace: 1 }),
			{ ...req, op: 'jobStatus', action: 'add', jobId: 1 },
			{ ...req, op: 'cancel', targetReqId: null },
			{ t: 'ack', items: [null] },
			{ t: 'ack', items: [target] },
			{ t: 'ack', items: [{ seq: 1 }] },
			{ t: 'credit', items: [null] },
			{ t: 'credit', items: [target] },
			{ t: 'credit', items: [{ add: 1 }] },
			{ t: 'pong', ts: '' }
		];
		for (const entry of subAdds) {
			frames.push({ t: 'sub', add: [entry] });
		}
		for (const frame of frames) {
			expectProtocolFailure(decodeClientFrame(JSON.stringify(frame)));
		}
		expectProtocolFailure(
			decodeClientFrame('{"t":"req","reqId":"r","op":"snapshot","feed":"notes","params":null,"query":1e400}')
		);
	});

	it('rejects malformed server fields in otherwise valid frames', () => {
		const subResults: unknown[] = [
			null,
			{ status: 'resumed' },
			...invalidVariants(
				{ ...target, status: 'resumed', epoch: 'e', at: 1, error: wireError },
				{ status: 'x', epoch: 1, at: '', error: {} }
			)
		];
		const frames: unknown[] = [
			[],
			{ t: 'hello' },
			...invalidVariants(welcome, {
				v: 2,
				contractVersion: 1,
				sessionId: 1,
				sessionGen: '',
				term: '',
				maxFrameBytes: '',
				defaultCredit: '',
				heartbeatMs: ''
			}),
			...invalidVariants(
				{ ...res, ok: true, data: null, epoch: 'e', chunkId: 1, done: true },
				{
					reqId: null,
					at: '',
					data: undefined,
					epoch: 1,
					chunkId: '',
					done: 1,
					ok: 'yes'
				}
			),
			...invalidVariants(
				{ ...res, ok: false, error: wireError, outcomeUnknown: true },
				{ error: {}, outcomeUnknown: 1 }
			),
			{ t: 'delta', ...delta },
			{ t: 'delta', ...target },
			...invalidVariants(
				{ t: 'event', ...target, eventId: 'ev', payload: 1 },
				{ subId: null, eventId: 1, payload: undefined }
			),
			...invalidVariants({ t: 'reset', ...target, reason: 'gap' }, { gen: '', reason: 'x' }),
			...invalidVariants(
				{ t: 'revoked', ...target, scope: 'notes', reason: 'revoked' },
				{ gen: '', scope: 1, reason: 1 }
			),
			{ t: 'ping', ts: '' }
		];
		for (const entry of subResults) {
			frames.push({ t: 'subResult', results: [entry] });
		}
		for (const frame of frames) {
			expectProtocolFailure(decodeServerFrame(JSON.stringify(frame)));
		}
		expectProtocolFailure(
			decodeServerFrame(
				'{"t":"res","reqId":"r","ok":false,"error":' + JSON.stringify(wireError) + ',"actionError":1e400}'
			)
		);
	});

	it('rejects invalid fields in delta bodies and each operation', () => {
		const invalidOps: unknown[] = [
			null,
			{ op: 'unknown', key: 'a', rev: 1 },
			...invalidVariants(ops[0], { key: 1, rev: '', row: undefined, sortKey: [{}], sourceScope: 1 }),
			...invalidVariants(ops[1], { sourceScope: 1 }),
			...invalidVariants(ops[2], { field: 1, textGen: '', baseOffset: -1, chunk: 1 }),
			{ ...ops[2], baseOffset: 0.5 },
			{ ...ops[2], baseOffset: '' },
			...invalidVariants(ops[3], { kind: 1, row: undefined }),
			...invalidVariants(ops[4], { kind: 1 }),
			...invalidVariants(ops[5], { through: '' })
		];
		const bodies: unknown[] = [
			null,
			...invalidVariants(delta, {
				epoch: 1,
				fromExclusive: '',
				throughInclusive: '',
				ops: {},
				includedMutations: [1]
			})
		];
		for (const op of invalidOps) {
			bodies.push({ ...delta, ops: [op] });
		}
		for (const body of bodies) {
			expectProtocolFailure(decodeDeltaBody(JSON.stringify(body)));
		}
	});

	it('rejects invalid JSON and enforces the exact UTF-8 byte limit', () => {
		for (const decode of [decodeClientFrame, decodeServerFrame, decodeDeltaBody]) {
			expect(decode('{')).toMatchObject({
				ok: false,
				error: { _tag: 'Protocol', message: 'Invalid wire JSON.', cause: expect.any(SyntaxError) }
			});
			expectProtocolFailure(decode('[]', 1), 'Wire payload exceeds its byte limit.');
			for (const limit of [0, -1, Infinity, NaN]) {
				expectProtocolFailure(decode('[]', limit), 'Wire byte limit must be finite and positive.');
			}
		}
		const frame = { ...hello, clientId: '😀' };
		const raw = encodeWireFrame(frame);
		const bytes = encodeUtf8(raw).length;
		expect(decodeClientFrame(raw, bytes)).toStrictEqual(ok(frame));
		expectProtocolFailure(decodeClientFrame(raw, bytes - 1), 'Wire payload exceeds its byte limit.');
	});

	it('enforces bounded JSON depth and finite numbers across decodeClientFrame, event frames, and parseBoundedJson', () => {
		const deep = `${'['.repeat(129)}1${']'.repeat(129)}`;
		const validDeep = `${'['.repeat(128)}1${']'.repeat(128)}`;
		const overflowExp = '1e309';
		const overflowDigits = `1${'0'.repeat(309)}`;
		const validExp = '1e2';

		expect(parseBoundedJson(validDeep)).toBeDefined();
		expect(parseBoundedJson(deep)).toBeUndefined();
		expect(parseBoundedJson(overflowExp)).toBeUndefined();
		expect(parseBoundedJson(overflowDigits)).toBeUndefined();
		expect(parseBoundedJson(validExp)).toBe(100);
		expect(parseBoundedJson('{invalid')).toBeUndefined();

		const clientAction = (inputRaw: string) =>
			`{"t":"req","reqId":"r1","op":"action","feed":"notes","params":{},"action":"add","input":${inputRaw},"mutationId":"m1","attempt":1,"clientNamespace":"c1"}`;
		expect(decodeClientFrame(clientAction(validExp)).ok).toBe(true);
		expectProtocolFailure(decodeClientFrame(clientAction(deep)));
		expectProtocolFailure(decodeClientFrame(clientAction(overflowExp)));
		expectProtocolFailure(decodeClientFrame(clientAction(overflowDigits)));

		const clientSub = (paramsRaw: string) =>
			`{"t":"sub","add":[{"subId":"s1","gen":1,"feed":"notes","params":${paramsRaw}}]}`;
		expect(decodeClientFrame(clientSub('{"board":"a"}')).ok).toBe(true);
		expectProtocolFailure(decodeClientFrame(clientSub(deep)));
		expectProtocolFailure(decodeClientFrame(clientSub(overflowExp)));

		const serverEvent = (payloadRaw: string) =>
			`{"t":"event","subId":"s1","gen":1,"eventId":"e1","payload":${payloadRaw}}`;
		expect(decodeServerFrame(serverEvent('{"ok":true}')).ok).toBe(true);
		expectProtocolFailure(decodeServerFrame(serverEvent(deep)));
		expectProtocolFailure(decodeServerFrame(serverEvent(overflowExp)));
	});
});

describe('SSE framing', () => {
	it('encodes the data and heartbeat frames as UTF-8', () => {
		const decoder = new TextDecoder();
		expect(encodeSseLine('😀')).toBe('data: 😀\n\n');
		expect(encodeSseLine('a\r\nb\rc\n')).toBe('data: a\ndata: b\ndata: c\ndata: \n\n');
		expect(decoder.decode(encodeSseBytes('😀'))).toBe('data: 😀\n\n');
		expect(decoder.decode(SSE_HEARTBEAT_BYTES)).toBe(':hb\n\n');
	});

	it('parses SSE events across line-ending and UTF-8 chunk splits', () => {
		const textParser = new SseParser();
		expect(textParser.push(':hb\n\nevent: ignored\r\ndat')).toStrictEqual(ok([]));
		expect(textParser.push('a: hel')).toStrictEqual(ok([]));
		expect(textParser.push('lo\r')).toStrictEqual(ok([]));
		expect(textParser.push('\ndata:world\r\n\r')).toStrictEqual(ok(['hello\nworld']));
		expect(textParser.push('\ndata:\n\n' + encodeSseLine('next'))).toStrictEqual(ok(['', 'next']));
		expect(textParser.push('')).toStrictEqual(ok([]));

		const bytes = encodeUtf8('data: 😀\r\ndata: é\r\rdata\n\n' + encodeSseLine('漢\nz'));
		for (let split = 0; split <= bytes.length; split++) {
			const decoder = new TextDecoder();
			const parser = new SseParser();
			const a = parser.push(decoder.decode(bytes.subarray(0, split), { stream: true }));
			const b = parser.push(decoder.decode(bytes.subarray(split)));
			expect([...(a.ok ? a.value : [a.error]), ...(b.ok ? b.value : [b.error])]).toStrictEqual([
				'😀\né',
				'',
				'漢\nz'
			]);
		}
	});

	it('counts split surrogates and data separators against the exact event limit', () => {
		const parser = new SseParser({ maxEventBytes: 6 });
		expect(parser.push('data: \ud83d')).toStrictEqual(ok([]));
		expect(parser.push('\ude00\r\ndata:x\r\n\r\n')).toStrictEqual(ok(['😀\nx']));
		expectProtocolFailure(parser.push('data: 😀\ndata:xx\n\n'), 'SSE event exceeds its byte limit.');
		expect(parser.push(encodeSseLine('ok'))).toStrictEqual(ok(['ok']));
	});

	it('recovers from oversized lines and explicitly discarded partial events', () => {
		for (const maxEventBytes of [0, -1, NaN, Infinity]) {
			expect(() => new SseParser({ maxEventBytes })).toThrow(RangeError);
		}
		const parser = new SseParser({ maxEventBytes: 4 });
		for (const oversized of [':abcdefghijkl', ':😀😀😀', 'data: 😀x']) {
			expectProtocolFailure(parser.push(oversized), 'SSE event exceeds its byte limit.');
		}
		expect(parser.push(encodeSseLine('ok') + 'data: abcde')).toMatchObject({
			ok: false,
			error: { _tag: 'Protocol', details: { events: ['ok'] } }
		});
		expect(parser.push('data:x\ndat')).toStrictEqual(ok([]));
		parser.reset();
		expect(parser.push('\n' + encodeSseLine('😀'))).toStrictEqual(ok(['😀']));
	});
});
