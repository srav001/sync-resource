import { isSyncWireError, syncError } from './errors.ts';
import type { SyncError, SyncWireError } from './errors.ts';
import { err, ok } from './result.ts';
import type { SyncResult } from './result.ts';
import {
	appendedUtf8Bytes,
	byteLengthUtf8,
	encodeUtf8,
	isBoolean,
	isFiniteNumber,
	isJsonObject,
	isJsonValue,
	isString
} from './stableJson.ts';
import type { JsonObject, JsonValue, SortKey } from './stableJson.ts';

export const PROTOCOL_VERSION = 3 as const;
export const DEFAULT_MAX_FRAME_BYTES = 1024 * 1024;
export const DEFAULT_CREDIT = 64;
export const UPGRADE_HELLO_PREFIX = '_sr_';
export const UPGRADE_HELLO_MARKER = '_sr_hello';

export function hasUpgradeHelloParam(params: URLSearchParams): boolean {
	for (const key of params.keys()) {
		if (key.startsWith(UPGRADE_HELLO_PREFIX)) {
			return true;
		}
	}
	return false;
}

interface Handshake {
	readonly v: 3;
	readonly contractVersion: string;
	readonly term: number;
	readonly sessionGen?: number;
	readonly maxFrameBytes?: number;
}

export interface HelloFrame extends Handshake {
	readonly t: 'hello';
	readonly clientId: string;
}

export interface WelcomeFrame extends Required<Handshake> {
	readonly t: 'welcome';
	readonly sessionId: string;
	readonly defaultCredit: number;
	readonly heartbeatMs: number;
}

export interface SubRemoveSpec {
	readonly subId: string;
	readonly gen: number;
}

export interface SubAddSpec extends SubRemoveSpec {
	readonly feed: string;
	readonly params: JsonValue;
	readonly query?: JsonValue;
	readonly window?: SnapshotWindow;
	readonly at?: number;
	readonly epoch?: string;
	readonly cutGrant?: string;
	readonly attachedRefs?: Readonly<Record<string, readonly string[]>>;
}

export interface SubFrame {
	readonly t: 'sub';
	readonly add?: readonly SubAddSpec[];
	readonly remove?: readonly SubRemoveSpec[];
}

export interface SubResultEntry extends SubRemoveSpec {
	readonly status: 'resumed' | 'snapshot_required' | 'denied';
	readonly epoch?: string;
	readonly at?: number;
	readonly error?: SyncWireError;
}

export interface SubResultFrame {
	readonly t: 'subResult';
	readonly results: readonly SubResultEntry[];
}

interface Request {
	readonly t: 'req';
	readonly reqId: string;
}

interface FeedRequest extends Request {
	readonly feed: string;
	readonly params: JsonValue;
}

interface SnapshotWindow {
	readonly limit?: number;
	readonly after?: string;
}

export interface SnapshotReqFrame extends FeedRequest, SnapshotWindow {
	readonly op: 'snapshot' | 'extend';
	readonly query?: JsonValue;
	readonly subId?: string;
	readonly gen?: number;
	readonly cutGrant?: boolean;
}

export interface ActionReqFrame extends FeedRequest {
	readonly op: 'action';
	readonly action: string;
	readonly input: JsonValue;
	readonly mutationId: string;
	readonly attempt: number;
	readonly clientNamespace: string;
}

export interface JobStatusReqFrame extends FeedRequest {
	readonly op: 'jobStatus';
	readonly action: string;
	readonly jobId: string;
}

export interface CancelReqFrame extends Request {
	readonly op: 'cancel';
	readonly targetReqId: string;
}

export type ReqFrame = SnapshotReqFrame | ActionReqFrame | JobStatusReqFrame | CancelReqFrame;

interface ResponseFrame {
	readonly t: 'res';
	readonly reqId: string;
	readonly at?: number;
}

export interface ResOkFrame extends ResponseFrame {
	readonly ok: true;
	readonly data: JsonValue;
	readonly epoch?: string;
	readonly cutOffered?: boolean;
	readonly cutGrant?: string;
	readonly snapshotSeq?: number;
	readonly chunkId?: number;
	readonly done?: boolean;
}

export interface ResErrFrame extends ResponseFrame {
	readonly ok: false;
	readonly error: SyncWireError;
	readonly outcomeUnknown?: boolean;
	readonly actionError?: JsonValue;
}

export type ResFrame = ResOkFrame | ResErrFrame;

interface RowRevision {
	readonly key: string;
	readonly rev: number;
}

export type DeltaOp =
	| (RowRevision &
			(
				| {
						readonly op: 'upsert';
						readonly row: JsonValue;
						readonly sortKey?: SortKey;
						readonly sourceScope?: string;
				  }
				| { readonly op: 'remove'; readonly sourceScope?: string }
				| {
						readonly op: 'append';
						readonly field: string;
						readonly textGen: number;
						readonly baseOffset: number;
						readonly chunk: string;
				  }
				| { readonly op: 'attachUpsert'; readonly kind: string; readonly row: JsonValue }
				| { readonly op: 'attachRemove'; readonly kind: string }
			))
	| { readonly op: 'advance'; readonly through: number };

export interface DeltaBody {
	readonly epoch: string;
	readonly fromExclusive: number;
	readonly throughInclusive: number;
	readonly ops: readonly DeltaOp[];
	readonly includedMutations?: readonly string[];
}

export interface DeltaFrame extends DeltaBody, SubRemoveSpec {
	readonly t: 'delta';
}

export interface EventFrame extends SubRemoveSpec {
	readonly t: 'event';
	readonly eventId: string;
	readonly payload: JsonValue;
}

const resetReasons = ['gap', 'restart', 'evicted', 'overflow', 'schema', 'manual'] as const;
const resetReasonSet: ReadonlySet<JsonValue | undefined> = new Set(resetReasons);
export type ResetReason = (typeof resetReasons)[number];

export interface ResetFrame extends SubRemoveSpec {
	readonly t: 'reset';
	readonly reason: ResetReason;
}

export interface RevokedFrame extends SubRemoveSpec {
	readonly t: 'revoked';
	readonly scope: string;
	readonly reason?: string;
}

export interface AckItem extends SubRemoveSpec {
	readonly seq: number;
}

export interface AckFrame {
	readonly t: 'ack';
	readonly items: readonly AckItem[];
}

export interface CreditItem extends SubRemoveSpec {
	readonly add: number;
	readonly grantSeq?: number;
}

export interface CreditFrame {
	readonly t: 'credit';
	readonly items: readonly CreditItem[];
}

export interface PingFrame {
	readonly t: 'ping';
	readonly ts: number;
}

export interface PongFrame {
	readonly t: 'pong';
	readonly ts: number;
}

export type ClientWireFrame = HelloFrame | SubFrame | ReqFrame | AckFrame | CreditFrame | PingFrame | PongFrame;
export type ServerWireFrame =
	| WelcomeFrame
	| SubResultFrame
	| ResFrame
	| DeltaFrame
	| EventFrame
	| ResetFrame
	| RevokedFrame
	| PingFrame
	| PongFrame;

export function isSubId(value: unknown): value is string {
	return isString(value) && value.length > 0 && !/[,\t\r\n]/u.test(value);
}

export function formatSubTarget(subId: string, gen: number): string {
	if (!isSubId(subId) || !isPosInt(gen)) {
		throw new RangeError('Invalid subscription target.');
	}
	return `${subId}@${gen}`;
}

export function parseSubTarget(token: string): SubRemoveSpec | undefined {
	const separator = token.lastIndexOf('@');
	const subId = token.slice(0, separator);
	const suffix = token.slice(separator + 1);
	const gen = Number(suffix);
	return separator > 0 && /^[1-9][0-9]*$/u.test(suffix) && isPosInt(gen) && isSubId(subId)
		? { subId, gen }
		: undefined;
}

export function encodeCoalescedDelta(targets: readonly string[], bodyJson: string): string {
	return `${targets.join(',')}\t${bodyJson}`;
}

export type ParsedWireLine =
	| { readonly kind: 'coalesced'; readonly targets: readonly string[]; readonly bodyJson: string }
	| { readonly kind: 'frame'; readonly raw: string };

export function parseWireLine(line: string, maxBytes?: number): ParsedWireLine {
	if (maxBytes !== undefined && (!isByteLimit(maxBytes) || exceedsBytes(line, maxBytes))) {
		throw new RangeError('Invalid wire byte limit or payload exceeds its byte limit.');
	}
	const separator = line.indexOf('\t');
	if (separator > 0 && !/^\s*\{/u.test(line)) {
		return { kind: 'coalesced', targets: line.slice(0, separator).split(','), bodyJson: line.slice(separator + 1) };
	}
	return { kind: 'frame', raw: line };
}

function isNonNegInt(value: unknown): value is number {
	return isFiniteNumber(value) && Number.isSafeInteger(value) && value >= 0;
}

function isPosInt(value: unknown): value is number {
	return isNonNegInt(value) && value > 0;
}

function isByteLimit(value: number): boolean {
	return Number.isFinite(value) && value > 0;
}

function exceedsBytes(raw: string, maxBytes: number): boolean {
	return raw.length > maxBytes || byteLengthUtf8(raw) > maxBytes;
}

function optional(value: JsonValue | undefined, test: (value: JsonValue) => boolean): boolean {
	return value === undefined || test(value);
}

function listOf<T>(value: unknown, isItem: (cause: unknown) => cause is T): value is readonly T[] {
	return Array.isArray(value) && value.every(isItem);
}

function hasSubTarget({ subId, gen }: JsonObject): boolean {
	return isSubId(subId) && isPosInt(gen);
}

function isSubRemove(value: unknown): value is SubRemoveSpec {
	return isJsonObject(value) && hasSubTarget(value);
}

function hasWindow({ limit, after }: JsonObject): boolean {
	return optional(limit, isFiniteNumber) && optional(after, isString);
}

function isSubAdd(value: unknown, jsonValue: typeof isJsonValue): value is SubAddSpec {
	return (
		isJsonObject(value) &&
		hasSubTarget(value) &&
		isString(value.feed) &&
		jsonValue(value.params) &&
		optional(value.query, jsonValue) &&
		optional(value.at, isNonNegInt) &&
		(value.at === undefined ? optional(value.epoch, isString) : isString(value.epoch)) &&
		optional(value.cutGrant, isString) &&
		optional(value.window, (window) => isJsonObject(window) && hasWindow(window)) &&
		optional(
			value.attachedRefs,
			(refs) => isJsonObject(refs) && Object.values(refs).every((ids) => listOf(ids, isString))
		)
	);
}

function isSubResult(value: unknown): value is SubResultEntry {
	return (
		isJsonObject(value) &&
		hasSubTarget(value) &&
		(value.status === 'resumed' || value.status === 'snapshot_required' || value.status === 'denied') &&
		optional(value.epoch, isString) &&
		optional(value.at, isNonNegInt) &&
		optional(value.error, isSyncWireError)
	);
}

function isAckItem(value: unknown): value is AckItem {
	return isJsonObject(value) && hasSubTarget(value) && isNonNegInt(value.seq);
}

function isCreditItem(value: unknown): value is CreditItem {
	return (
		isJsonObject(value) && hasSubTarget(value) && isFiniteNumber(value.add) && optional(value.grantSeq, isPosInt)
	);
}

function isReq(value: JsonObject, jsonValue: typeof isJsonValue): boolean {
	if (!isString(value.reqId)) {
		return false;
	}
	if (value.op === 'cancel') {
		return isString(value.targetReqId);
	}
	if (!isString(value.feed) || !jsonValue(value.params)) {
		return false;
	}
	switch (value.op) {
		case 'snapshot':
		case 'extend':
			return (
				optional(value.query, jsonValue) &&
				hasWindow(value) &&
				optional(value.subId, isSubId) &&
				optional(value.gen, isPosInt) &&
				optional(value.cutGrant, isBoolean)
			);
		case 'action':
			return (
				isString(value.action) &&
				jsonValue(value.input) &&
				isString(value.mutationId) &&
				isPosInt(value.attempt) &&
				isString(value.clientNamespace)
			);
		case 'jobStatus':
			return isString(value.action) && isString(value.jobId);
		default:
			return false;
	}
}

function isRes(value: JsonObject, jsonValue: typeof isJsonValue): boolean {
	if (!isString(value.reqId) || !optional(value.at, isNonNegInt)) {
		return false;
	}
	if (value.ok === true) {
		return (
			jsonValue(value.data) &&
			optional(value.epoch, isString) &&
			optional(value.cutOffered, isBoolean) &&
			optional(value.cutGrant, isString) &&
			optional(value.snapshotSeq, isPosInt) &&
			optional(value.chunkId, isNonNegInt) &&
			(value.done === undefined || (isBoolean(value.done) && isNonNegInt(value.chunkId)))
		);
	}
	return (
		value.ok === false &&
		isSyncWireError(value.error) &&
		optional(value.outcomeUnknown, isBoolean) &&
		optional(value.actionError, jsonValue)
	);
}

function isSortPart(value: unknown): value is string | number {
	return isString(value) || isFiniteNumber(value);
}

function isDeltaOp(value: unknown, jsonValue: typeof isJsonValue): value is DeltaOp {
	if (!isJsonObject(value)) {
		return false;
	}
	if (value.op === 'advance') {
		return isNonNegInt(value.through);
	}
	if (!isString(value.key) || !isNonNegInt(value.rev)) {
		return false;
	}
	switch (value.op) {
		case 'upsert':
			return (
				jsonValue(value.row) &&
				optional(value.sortKey, (key) => listOf(key, isSortPart)) &&
				optional(value.sourceScope, isString)
			);
		case 'remove':
			return optional(value.sourceScope, isString);
		case 'append':
			return (
				isString(value.field) &&
				isNonNegInt(value.textGen) &&
				isNonNegInt(value.baseOffset) &&
				isString(value.chunk)
			);
		case 'attachUpsert':
			return isString(value.kind) && jsonValue(value.row);
		case 'attachRemove':
			return isString(value.kind);
		default:
			return false;
	}
}

function hasDeltaBody(value: JsonObject, jsonValue: typeof isJsonValue): boolean {
	return (
		isString(value.epoch) &&
		isNonNegInt(value.fromExclusive) &&
		isNonNegInt(value.throughInclusive) &&
		value.throughInclusive >= value.fromExclusive &&
		listOf(value.ops, (op): op is DeltaOp => isDeltaOp(op, jsonValue)) &&
		optional(value.includedMutations, (ids) => listOf(ids, isString))
	);
}

function isHandshake({ v, contractVersion, term }: JsonObject): boolean {
	return v === PROTOCOL_VERSION && isString(contractVersion) && isFiniteNumber(term);
}

type FrameChecks<F extends { readonly t: string }> = Readonly<
	Record<F['t'], (value: JsonObject, jsonValue: typeof isJsonValue) => boolean>
>;

function hasTag<F extends { readonly t: string }>(
	value: unknown,
	checks: FrameChecks<F>,
	jsonValue: typeof isJsonValue
): value is F {
	if (!isJsonObject(value) || !isString(value.t) || !Object.hasOwn(checks, value.t)) {
		return false;
	}
	// SAFETY: Object.hasOwn above confirmed value.t is a key of checks, which is keyed by the frame types' t values.
	return checks[value.t as F['t']](value, jsonValue);
}

const heartbeat = ({ ts }: JsonObject) => isFiniteNumber(ts);
const clientChecks: FrameChecks<ClientWireFrame> = {
	hello: (value) =>
		isHandshake(value) &&
		isString(value.clientId) &&
		optional(value.sessionGen, isFiniteNumber) &&
		optional(value.maxFrameBytes, isFiniteNumber),
	sub: ({ add, remove }, jsonValue) =>
		optional(add, (items) => listOf(items, (item): item is SubAddSpec => isSubAdd(item, jsonValue))) &&
		optional(remove, (items) => listOf(items, isSubRemove)),
	req: isReq,
	ack: ({ items }) => listOf(items, isAckItem),
	credit: ({ items }) => listOf(items, isCreditItem),
	ping: heartbeat,
	pong: heartbeat
};
type ControlFrame = Extract<ClientWireFrame, { readonly t: 'sub' | 'ack' | 'credit' }>;

function isDefinedJson(value: unknown): value is JsonValue {
	return value !== undefined;
}

export function isParsedControlFrame(value: JsonValue | ControlFrame): value is ControlFrame {
	if (!isJsonObject(value)) {
		return false;
	}
	const { t } = value;
	return (t === 'sub' || t === 'ack' || t === 'credit') && clientChecks[t](value, isDefinedJson);
}

const serverChecks: FrameChecks<ServerWireFrame> = {
	welcome: (value) =>
		isHandshake(value) &&
		isString(value.sessionId) &&
		isFiniteNumber(value.sessionGen) &&
		isFiniteNumber(value.maxFrameBytes) &&
		isFiniteNumber(value.defaultCredit) &&
		isFiniteNumber(value.heartbeatMs),
	subResult: ({ results }) => listOf(results, isSubResult),
	res: isRes,
	delta: (value, jsonValue) => hasSubTarget(value) && hasDeltaBody(value, jsonValue),
	event: (value, jsonValue) => hasSubTarget(value) && isString(value.eventId) && jsonValue(value.payload),
	reset: (value) => hasSubTarget(value) && resetReasonSet.has(value.reason),
	revoked: (value) => hasSubTarget(value) && isString(value.scope) && optional(value.reason, isString),
	ping: heartbeat,
	pong: heartbeat
};

function decodeJson<T>(
	raw: string,
	maxBytes: number,
	validate: (cause: unknown) => cause is T
): SyncResult<T, SyncError> {
	if (!isByteLimit(maxBytes)) {
		return err(syncError('Protocol', 'Wire byte limit must be finite and positive.'));
	}
	if (!isString(raw)) {
		return err(syncError('Protocol', 'Expected a wire JSON string.'));
	}
	if (exceedsBytes(raw, maxBytes)) {
		return err(syncError('Protocol', 'Wire payload exceeds its byte limit.'));
	}
	let value: unknown;
	try {
		value = JSON.parse(raw);
	} catch (cause) {
		return err(syncError('Protocol', 'Invalid wire JSON.', { cause }));
	}
	return validate(value) ? ok(value) : err(syncError('Protocol', 'Invalid wire payload.'));
}

function parsedJsonCheck(raw: string): typeof isJsonValue {
	let trusted: boolean | undefined;
	return (value): value is JsonValue => {
		if (value === undefined) {
			return false;
		}
		trusted ??= hasBoundedJsonNumbersAndDepth(raw);
		return trusted || isJsonValue(value);
	};
}

function hasBoundedJsonNumbersAndDepth(raw: string): boolean {
	// EDGE_CASE: JSON.parse guarantees plain values, but permits numeric overflow and arbitrary nesting.
	const tokens = /"[^"\\]*(?:\\[\s\S][^"\\]*)*"|[[{}\]]|\d(?:[eE]\+?\d|\d{308})/gu;
	let depth = 0;
	let token: RegExpExecArray | null;
	while ((token = tokens.exec(raw)) !== null) {
		switch (raw[token.index]) {
			case '"':
				break;
			case '[':
			case '{':
				if (++depth > 128) {
					return false;
				}
				break;
			case ']':
			case '}':
				depth--;
				break;
			default:
				return false;
		}
	}
	return true;
}

export function parseBoundedJson(raw: string): JsonValue | undefined {
	let parsed: unknown;
	try {
		parsed = JSON.parse(raw);
	} catch {
		return undefined;
	}
	return parsedJsonCheck(raw)(parsed) ? parsed : undefined;
}

export function decodeServerFrame(
	raw: string,
	maxBytes = DEFAULT_MAX_FRAME_BYTES
): SyncResult<ServerWireFrame, SyncError> {
	return decodeJson(raw, maxBytes, (value): value is ServerWireFrame =>
		hasTag<ServerWireFrame>(value, serverChecks, parsedJsonCheck(raw))
	);
}

export function decodeClientFrame(
	raw: string,
	maxBytes = DEFAULT_MAX_FRAME_BYTES
): SyncResult<ClientWireFrame, SyncError> {
	return decodeJson(raw, maxBytes, (value): value is ClientWireFrame =>
		hasTag<ClientWireFrame>(value, clientChecks, parsedJsonCheck(raw))
	);
}

export function decodeDeltaBody(raw: string, maxBytes = DEFAULT_MAX_FRAME_BYTES): SyncResult<DeltaBody, SyncError> {
	return decodeJson(
		raw,
		maxBytes,
		(value): value is DeltaBody => isJsonObject(value) && hasDeltaBody(value, parsedJsonCheck(raw))
	);
}

export function encodeWireFrame(frame: ClientWireFrame | ServerWireFrame): string {
	return JSON.stringify(frame);
}

export function encodeSseLine(payload: string): string {
	return `data: ${payload.replace(/\r\n|[\r\n]/gu, '\ndata: ')}\n\n`;
}

export function encodeSseBytes(payload: string): Uint8Array {
	return encodeUtf8(encodeSseLine(payload));
}

export const SSE_HEARTBEAT_BYTES: Uint8Array = encodeUtf8(':hb\n\n');

export interface SseParserOptions {
	readonly maxEventBytes?: number;
}

export class SseParser {
	readonly #maxEventBytes: number;
	#line: string[] = [];
	#lineBytes = 0;
	#skipLf = false;
	#data: string[] = [];
	#dataBytes = 0;

	constructor(options?: SseParserOptions) {
		const { maxEventBytes = DEFAULT_MAX_FRAME_BYTES } = options ?? {};
		this.#maxEventBytes = maxEventBytes;
		if (!isByteLimit(this.#maxEventBytes)) {
			throw new RangeError('SSE byte limit must be finite and positive.');
		}
	}

	push(chunk: string): SyncResult<readonly string[], SyncError> {
		const events: string[] = [];
		const endings = /[\r\n]/gu;
		let offset = 0;
		while (offset < chunk.length) {
			if (this.#skipLf && chunk[offset] === '\n') {
				offset++;
			}
			this.#skipLf = false;
			endings.lastIndex = offset;
			const ending = endings.exec(chunk);
			const end = ending?.index ?? chunk.length;
			if (this.#lineBytes + end - offset > this.#maxEventBytes + 6) {
				return this.#overflow(events);
			}
			if (end > offset) {
				const fragment = chunk.slice(offset, end);
				this.#lineBytes += appendedUtf8Bytes(this.#line.at(-1) ?? '', fragment);
				this.#line.push(fragment);
			}
			let prefix = this.#line[0] ?? '';
			for (let i = 1; prefix.length < 6 && i < this.#line.length; i++) {
				prefix += this.#line[i]!.slice(0, 6 - prefix.length);
			}
			const dataStart = prefix.startsWith('data:')
				? prefix[5] === ' '
					? 6
					: 5
				: ending && this.#lineBytes === 4 && prefix === 'data'
					? 4
					: 0;
			const dataBytes = this.#dataBytes + this.#lineBytes - dataStart + Number(this.#data.length > 0);
			if (this.#lineBytes > this.#maxEventBytes + 6 || (dataStart > 0 && dataBytes > this.#maxEventBytes)) {
				return this.#overflow(events);
			}
			if (!ending) {
				break;
			}
			if (this.#line.length === 0) {
				if (this.#data.length > 0) {
					events.push(this.#data.join('\n'));
					this.#data = [];
					this.#dataBytes = 0;
				}
			} else if (dataStart > 0) {
				this.#dataBytes = dataBytes;
				this.#data.push(this.#line.join('').slice(dataStart));
			}
			this.#line = [];
			this.#lineBytes = 0;
			this.#skipLf = ending[0] === '\r';
			offset = end + 1;
		}
		return ok(events);
	}

	reset(): void {
		this.#line = [];
		this.#lineBytes = 0;
		this.#skipLf = false;
		this.#data = [];
		this.#dataBytes = 0;
	}

	#overflow(events: string[]): SyncResult<never, SyncError> {
		this.reset();
		const details = events.length > 0 ? { events } : undefined;
		return err(syncError('Protocol', 'SSE event exceeds its byte limit.', { details }));
	}
}

export interface Port {
	readonly send: (message: string) => void;
	readonly onMessage: (listener: (message: string) => void) => () => void;
	readonly dispose: () => void;
}
