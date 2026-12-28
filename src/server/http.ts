import type { ConnectionRouter, ConnectionSink, ConnectionSlot, SubSlot } from '../core/router.ts';
import type { PrincipalContext, ServerKernel, SubApplication } from '../core/server-kernel.ts';
import {
	byteLengthUtf8,
	decodeClientFrame,
	encodeWireFrame,
	hasUpgradeHelloParam,
	isBoolean,
	isFiniteNumber,
	isJsonObject,
	isString,
	parseSubTarget,
	isJsonValue,
	isSyncError,
	PROTOCOL_VERSION,
	syncError,
	UPGRADE_HELLO_MARKER,
	UPGRADE_HELLO_PREFIX
} from '../shared/index.ts';
import type {
	AckFrame,
	AckItem,
	ClientWireFrame,
	CreditItem,
	HelloFrame,
	JsonValue,
	ReqFrame,
	ResErrFrame,
	ResFrame,
	ResOkFrame,
	ServerWireFrame,
	SubAddSpec,
	SubFrame,
	SubResultEntry,
	SubResultFrame
} from '../shared/index.ts';
import { isControlFrame } from '../shared/protocol.ts';
import type { WebSocketSession, WebSocketSessionOptions } from './index.ts';
import { createNodeSseSink, createRawSseSink, createWebSseSink } from './node-sse.ts';
import type { NodeRawSocketLike, NodeSseResponseLike } from './node-sse.ts';
import { checkNamespace, protocol, scopeKey } from './shared.ts';

export interface WebSocketLike {
	send(data: string | Uint8Array): void;
	close(code?: number, reason?: string): void;
	readonly bufferedAmount?: number;
	readonly readyState?: number;
}

const decoder = new TextDecoder();
const decodedBodies = new WeakMap<Uint8Array, string>();

export function createWsSink(ws: WebSocketLike, onClose: () => void): ConnectionSink {
	let closed = false;
	function send(text: string): boolean {
		if (closed || (ws.readyState !== undefined && ws.readyState !== 1)) {
			return false;
		}
		ws.send(text);
		return true;
	}
	return {
		writeFrame: send,
		writePreEncodedText: send,
		writeCoalescedDelta(header, body) {
			let text = decodedBodies.get(body);
			if (text === undefined) {
				text = decoder.decode(body);
				decodedBodies.set(body, text);
			}
			return send(`${header}\t${text}`);
		},
		writeHeartbeat: () => send(encodeWireFrame({ t: 'ping', ts: Date.now() })),
		bufferedBytes: () => ws.bufferedAmount ?? 0,
		close() {
			if (!closed) {
				closed = true;
				try {
					ws.close(1000);
				} finally {
					onClose();
				}
			}
		}
	};
}

export interface SnapshotChunkOptions {
	readonly maxChunkItems?: number;
	readonly maxFrameBytes?: number;
	readonly active?: () => boolean;
}

export async function sendChunkedSnapshot(
	sink: ConnectionSink,
	frame: ResOkFrame,
	options?: SnapshotChunkOptions
): Promise<boolean> {
	const maxFrameBytes = options?.maxFrameBytes ?? 256 * 1024;
	const maxItems = options?.maxChunkItems ?? 256;
	if (!Number.isSafeInteger(maxItems) || maxItems < 1) {
		throw new RangeError('Invalid snapshot chunk size');
	}
	const active = options?.active ?? (() => true);
	const data = isJsonObject(frame.data) ? frame.data : undefined;
	const items: readonly JsonValue[] = Array.isArray(data?.items) ? data.items : [];
	if (!data || items.length === 0) {
		const raw = encodeWireFrame(frame);
		if (byteLengthUtf8(raw) > maxFrameBytes) {
			throw protocol('Snapshot exceeds its frame limit');
		}
		return active() && sink.writeFrame(raw);
	}
	const { items: _items, ...rest } = data;
	const { data: _data, ...response } = frame;
	const envelope = JSON.stringify(response).slice(0, -1);
	const metadata = JSON.stringify(rest).slice(1, -1);
	const prefix = (first: boolean) => `${envelope},"data":{${first && metadata ? `${metadata},` : ''}"items":[`;
	const rows = items.map((item) => {
		const raw = JSON.stringify(item);
		return { raw, bytes: byteLengthUtf8(raw) };
	});
	const first = prefix(true);
	const unchunkedBytes = byteLengthUtf8(first) + rows.reduce((sum, row) => sum + row.bytes, 0) + rows.length + 2;
	if (rows.length <= maxItems && unchunkedBytes <= maxFrameBytes) {
		return active() && sink.writeFrame(`${first}${rows.map(({ raw }) => raw).join(',')}]}}`);
	}
	const chunks: { readonly start: number; readonly end: number }[] = [];
	let offset = 0;
	while (offset < rows.length) {
		const id = chunks.length;
		let bytes = byteLengthUtf8(`${prefix(id === 0)}]},"chunkId":${id},"done":false}`);
		if (bytes > maxFrameBytes) {
			throw protocol('Snapshot metadata exceeds its frame limit');
		}
		let end = offset;
		while (end < rows.length && end - offset < maxItems) {
			const extra = rows[end]!.bytes + Number(end > offset);
			if (bytes + extra > maxFrameBytes) {
				break;
			}
			bytes += extra;
			end++;
		}
		if (end === offset && id !== 0) {
			throw protocol('A snapshot row exceeds its frame limit');
		}
		chunks.push({ start: offset, end });
		offset = end;
	}
	for (const [id, { start, end }] of chunks.entries()) {
		if (id > 0) {
			await Promise.resolve();
		}
		if (
			!active() ||
			!sink.writeFrame(
				`${prefix(id === 0)}${rows
					.slice(start, end)
					.map(({ raw }) => raw)
					.join(',')}]},"chunkId":${id},"done":${end === rows.length}}`
			)
		) {
			return false;
		}
	}
	return true;
}

export type ControlFrame = Extract<ClientWireFrame, { readonly t: 'sub' | 'ack' | 'credit' }>;
export type RequestFrame = Exclude<ReqFrame, { readonly op: 'cancel' }>;

export interface SyncHttpDriver {
	readonly kernel: Pick<ServerKernel, 'handleHello' | 'validateTerm' | 'limits'> & {
		readonly router: ConnectionRouter;
	};
	readonly control: (
		connId: string,
		principal: PrincipalContext,
		frame: ControlFrame,
		signal?: AbortSignal
	) => Promise<ServerWireFrame | undefined>;
	readonly request: (
		principal: PrincipalContext,
		frame: RequestFrame,
		clientNamespace?: string,
		signal?: AbortSignal
	) => Promise<ResFrame>;
}

export interface SyncHttpOptions {
	readonly authenticate: (request: Request) => PrincipalContext | Promise<PrincipalContext>;
	readonly prefix?: string;
}

export function requestError(reqId: string, cause: unknown): ResErrFrame {
	const error = isSyncError(cause) ? cause : syncError('Unavailable', 'Synchronization failed', { cause });
	return {
		t: 'res',
		reqId,
		ok: false,
		error: error.toWire(),
		outcomeUnknown: error._tag === 'OutcomeUnknown' || undefined
	};
}

export function parseClientFrame(raw: string, maxBytes: number): ClientWireFrame {
	const decoded = decodeClientFrame(raw, maxBytes);
	if (!decoded.ok) {
		throw decoded.error;
	}
	return decoded.value;
}

function parseHelloFields(
	get: (key: string, header: string) => string | undefined,
	versionRaw: string | undefined,
	allowAbsent: boolean
): HelloFrame | undefined {
	const clientId = get('clientId', 'x-sync-client-id');
	const contractVersion = get('contractVersion', 'x-sync-contract-version');
	const termRaw = get('term', 'x-sync-term');
	const session = get('sessionGen', 'x-sync-session-gen');
	const frameBytes = get('maxFrameBytes', 'x-sync-max-frame-bytes');
	if (
		allowAbsent &&
		clientId === undefined &&
		contractVersion === undefined &&
		termRaw === undefined &&
		session === undefined &&
		frameBytes === undefined
	) {
		return undefined;
	}
	const term = Number(termRaw ?? NaN);
	const sessionGen = session === undefined ? undefined : Number(session);
	const maxFrameBytes = frameBytes === undefined ? undefined : Number(frameBytes);
	if (
		Number(versionRaw ?? PROTOCOL_VERSION) !== PROTOCOL_VERSION ||
		clientId === undefined ||
		contractVersion === undefined ||
		!isFiniteNumber(term) ||
		!optional(sessionGen, isFiniteNumber) ||
		!optional(maxFrameBytes, isFiniteNumber)
	) {
		throw protocol('Expected hello');
	}
	return { t: 'hello', v: PROTOCOL_VERSION, clientId, contractVersion, term, sessionGen, maxFrameBytes };
}

export function readHello(url: URL, headers: Headers): HelloFrame {
	return parseHelloFields(
		(key, header) => url.searchParams.get(key) ?? headers.get(header) ?? undefined,
		url.searchParams.get('v') ?? undefined,
		false
	)!;
}

type NodeHeaders = Headers | Readonly<Record<string, string | readonly string[] | undefined>>;

function toHeaders(headers: NodeHeaders = {}): Headers {
	if (headers instanceof Headers) {
		return headers;
	}
	return new Headers(
		Object.entries(headers).flatMap(([key, value]) =>
			value === undefined ? [] : [[key, [value].flat().join(', ')]]
		)
	);
}

export function readUpgradeHello(reqUrl: string | URL, headers?: NodeHeaders): HelloFrame | undefined {
	const url = reqUrl instanceof URL ? reqUrl : new URL(reqUrl, 'http://localhost');
	const normalized = toHeaders(headers);
	if (hasUpgradeHelloParam(url.searchParams)) {
		if (url.searchParams.get(UPGRADE_HELLO_MARKER) !== '1') {
			throw protocol('Expected hello');
		}
		return parseHelloFields(
			(key, header) =>
				url.searchParams.get(`${UPGRADE_HELLO_PREFIX}${key}`) ?? normalized.get(header) ?? undefined,
			url.searchParams.get(`${UPGRADE_HELLO_PREFIX}v`) ?? undefined,
			false
		);
	}
	return parseHelloFields((_key, header) => normalized.get(header) ?? undefined, undefined, true);
}

function sameHello(left: HelloFrame, right: HelloFrame): boolean {
	return (
		left.v === right.v &&
		left.clientId === right.clientId &&
		left.contractVersion === right.contractVersion &&
		left.term === right.term &&
		(left.sessionGen ?? 1) === (right.sessionGen ?? 1) &&
		left.maxFrameBytes === right.maxFrameBytes
	);
}

export function handleNodeSseRequest<T>(
	server: { readonly handleNodeSse: (res: NodeSseResponseLike, principal: PrincipalContext, hello: HelloFrame) => T },
	reqUrl: string | URL,
	headers: NodeHeaders,
	res: NodeSseResponseLike,
	principal: PrincipalContext
): T {
	return server.handleNodeSse(res, principal, readHello(new URL(reqUrl, 'http://localhost'), toHeaders(headers)));
}

function parseJson(raw: string): JsonValue {
	try {
		const parsed: unknown = JSON.parse(raw);
		if (isJsonValue(parsed)) {
			return parsed;
		}
	} catch (cause) {
		throw syncError('Protocol', 'Invalid JSON', { cause });
	}
	throw syncError('Protocol', 'Invalid JSON');
}

export async function readBody(request: Request, maxBytes: number, signal = request.signal): Promise<JsonValue> {
	signal.throwIfAborted();
	const reader = request.body?.getReader();
	if (!reader) {
		throw syncError('Protocol', 'Expected a request body');
	}
	const cancel = () => reader.cancel().catch(() => undefined);
	signal.addEventListener('abort', cancel, { once: true });
	const utf8 = new TextDecoder();
	let raw = '';
	let bytes = 0;
	try {
		for (;;) {
			const { done, value } = await reader.read();
			signal.throwIfAborted();
			if (done) {
				return parseJson(raw + utf8.decode());
			}
			bytes += value.byteLength;
			if (bytes > maxBytes) {
				cancel();
				throw syncError('Protocol', 'Request exceeds its byte limit', { status: 413 });
			}
			raw += utf8.decode(value, { stream: true });
		}
	} finally {
		signal.removeEventListener('abort', cancel);
		reader.releaseLock();
	}
}

function queryFields(params: URLSearchParams): Readonly<Record<string, JsonValue | undefined>> {
	const json = (key: string) => {
		const value = params.get(key);
		return value === null ? undefined : parseJson(value);
	};
	const limit = params.get('limit');
	const gen = params.get('gen');
	const cutGrantRaw = params.get('cutGrant');
	const cutGrant =
		cutGrantRaw === null
			? undefined
			: cutGrantRaw === 'true' || cutGrantRaw === '1'
				? true
				: cutGrantRaw === 'false' || cutGrantRaw === '0'
					? false
					: cutGrantRaw;
	return Object.fromEntries(
		Object.entries({
			op: params.get('op') ?? undefined,
			params: json('params') ?? null,
			query: json('query'),
			limit: limit === null ? undefined : Number(limit),
			after: params.get('after') ?? undefined,
			subId: params.get('subId') ?? undefined,
			gen: gen === null ? undefined : Number(gen),
			cutGrant,
			clientNamespace: params.get('clientNamespace') ?? undefined,
			reqId: params.get('reqId') ?? undefined
		}).filter(([, value]) => value !== undefined)
	);
}

export function routeMatcher(prefix = '/sync', maxBytes = 256 * 1024) {
	const root = prefix.replace(/\/+$/u, '') + '/';
	return (request: Request) => {
		const url = new URL(request.url);
		if (url.pathname.startsWith(root)) {
			if (byteLengthUtf8(url.pathname) + byteLengthUtf8(url.search) > maxBytes) {
				throw syncError('Protocol', 'Request URL exceeds its byte limit', { status: 413 });
			}
			const parts = url.pathname.slice(root.length).split('/').map(decodeURIComponent);
			const [feed, section, action, jobId] = parts;
			const post = request.method === 'POST';
			const get = request.method === 'GET';
			const route =
				parts.length === 1 && feed === 'stream' && get
					? 'stream'
					: parts.length === 1 && feed === 'control' && post
						? 'control'
						: parts.length === 1 && feed && (get || post)
							? 'snapshot'
							: parts.length === 3 && feed && section === 'actions' && action && post
								? 'action'
								: parts.length === 4 && feed && section === 'jobs' && action && jobId && get
									? 'jobStatus'
									: undefined;
			if (route) {
				return { route, url, feed, action, jobId, post };
			}
		}
		throw syncError('NotFound', 'Unknown sync route');
	};
}

type HttpRoute = ReturnType<ReturnType<typeof routeMatcher>>;

function optional(value: JsonValue | undefined, check: (value: JsonValue) => boolean) {
	return value === undefined || check(value);
}

function integer(value: unknown, minimum: number): value is number {
	return isFiniteNumber(value) && Number.isSafeInteger(value) && value >= minimum;
}

function subId(value: unknown): value is string {
	return isString(value) && parseSubTarget(`${value}@1`) !== undefined;
}

function windowFields({ limit, after }: Readonly<Record<string, JsonValue | undefined>>) {
	return optional(limit, isFiniteNumber) && optional(after, isString);
}

export function httpControls(
	kernel: SyncHttpDriver['kernel'],
	incoming: Request,
	url: URL,
	principal: PrincipalContext,
	body: JsonValue
) {
	const session = url.searchParams.get('sessionId') ?? incoming.headers.get('x-sync-session-id');
	const term = url.searchParams.get('term') ?? incoming.headers.get('x-sync-term');
	if (!session || term === null) {
		throw protocol('Control requires sessionId and term');
	}
	const conn = kernel.validateTerm(session);
	if (
		conn.tenantId !== principal.tenantId ||
		conn.principalId !== principal.principalId ||
		conn.actorId !== principal.actorId ||
		conn.authSession !== principal.authSession ||
		(principal.browserGroup !== undefined && principal.browserGroup !== conn.browserGroup) ||
		(principal.clientNamespace !== undefined && principal.clientNamespace !== conn.clientNamespace) ||
		conn.term !== Number(term)
	) {
		throw syncError('Forbidden', 'Control session does not match the authenticated connection');
	}
	const entries: readonly JsonValue[] = Array.isArray(body) ? body : [body];
	const frames = entries.map((entry) => {
		if (!isControlFrame(entry)) {
			throw protocol('Unsupported or invalid control frame');
		}
		// SAFETY: Also enforce the negotiated per-frame budget after parsing the bounded batch.
		if (byteLengthUtf8(JSON.stringify(entry)) > (conn.maxFrameBytes ?? kernel.limits.maxFrameBytes)) {
			throw protocol('Control frame exceeds its byte limit');
		}
		return entry;
	});
	return { session, frames, principal: { ...principal, clientNamespace: conn.clientNamespace } };
}

export function httpRequest(
	route: HttpRoute,
	incoming: Request,
	body: JsonValue | Readonly<Record<string, JsonValue | undefined>>,
	reqId: string
): { readonly frame: RequestFrame; readonly namespace?: string } {
	if (!isJsonObject(body) || !route.feed) {
		throw protocol('Expected a request object');
	}
	const base = { t: 'req' as const, reqId, feed: route.feed, params: body.params ?? null };
	const client = body.clientNamespace ?? incoming.headers.get('x-sync-client-id');
	const namespace = isString(client) && client.length > 0 ? client : undefined;
	switch (route.route) {
		case 'snapshot': {
			const { op: rawOp, limit, after, query, subId: id, gen, cutGrant } = body;
			const op = rawOp === undefined ? (after !== undefined ? 'extend' : 'snapshot') : rawOp;
			if (
				(op === 'snapshot' || op === 'extend') &&
				windowFields(body) &&
				optional(id, subId) &&
				optional(gen, (value) => integer(value, 1)) &&
				optional(cutGrant, isBoolean)
			) {
				return {
					namespace,
					frame: {
						...base,
						op,
						query,
						limit: isFiniteNumber(limit) ? limit : undefined,
						after: isString(after) ? after : undefined,
						subId: isString(id) ? id : undefined,
						gen: isFiniteNumber(gen) ? gen : undefined,
						cutGrant: isBoolean(cutGrant) ? cutGrant : undefined
					}
				};
			}
			break;
		}
		case 'action':
			if (
				route.action &&
				isString(body.mutationId) &&
				integer(body.attempt, 1) &&
				body.input !== undefined &&
				isString(body.clientNamespace)
			) {
				return {
					namespace,
					frame: {
						...base,
						op: 'action',
						action: route.action,
						input: body.input,
						attempt: body.attempt,
						mutationId: body.mutationId,
						clientNamespace: body.clientNamespace
					}
				};
			}
			break;
		case 'jobStatus':
			if (route.action && route.jobId) {
				return { namespace, frame: { ...base, op: 'jobStatus', action: route.action, jobId: route.jobId } };
			}
			break;
	}
	throw protocol('Invalid sync request');
}

export function requestId(body: JsonValue | Readonly<Record<string, JsonValue | undefined>>) {
	return isJsonObject(body) && isString(body.reqId) && body.reqId.length > 0 ? body.reqId : crypto.randomUUID();
}

export function responseJson(result: ResFrame): Response {
	return Response.json(result, { status: result.ok ? 200 : result.error.status });
}

export const cancelledRequest = () => syncError('Cancelled', 'Request cancelled');
export { queryFields };

export function createSyncHttpHandler(
	driver: SyncHttpDriver,
	options: SyncHttpOptions
): (request: Request) => Promise<Response> {
	const match = routeMatcher(options.prefix, driver.kernel.limits.maxFrameBytes);
	const { kernel } = driver;
	const maxBytes = kernel.limits.maxFrameBytes;
	return async (request) => {
		let reqId = '';
		try {
			const route = match(request);
			if (request.signal.aborted) {
				throw cancelledRequest();
			}
			const principal = await options.authenticate(request);
			if (route.route === 'stream') {
				return openWebSse(kernel, request, route.url, principal);
			}
			if (route.route === 'control') {
				const control = httpControls(kernel, request, route.url, principal, await readBody(request, maxBytes));
				const frames: ServerWireFrame[] = [];
				for (const frame of control.frames) {
					const reply = await driver.control(control.session, control.principal, frame, request.signal);
					if (reply) {
						frames.push(reply);
					}
				}
				return Response.json({ ok: true, frames });
			}
			const body = route.post ? await readBody(request, maxBytes) : queryFields(route.url.searchParams);
			reqId = requestId(body);
			const { frame, namespace } = httpRequest(route, request, body, reqId);
			return responseJson(await driver.request(principal, frame, namespace, request.signal));
		} catch (cause) {
			return responseJson(requestError(reqId, request.signal.aborted ? cancelledRequest() : cause));
		}
	};
}

function writeQueuedFrame(conn: ConnectionSlot, raw: string, active?: () => boolean): boolean {
	return (
		conn.sink.bufferedBytes() <= conn.maxPendingBytes &&
		!conn.closed &&
		(!active || active()) &&
		conn.sink.writeFrame(raw)
	);
}

const SUB_RESULT_ENVELOPE_BYTES = byteLengthUtf8(encodeWireFrame({ t: 'subResult', results: [] }));

function sendFrame(kernel: SyncHttpDriver['kernel'], connId: string, frame: ServerWireFrame): void {
	const conn = kernel.validateTerm(connId);
	const raw = encodeWireFrame(frame);
	if (byteLengthUtf8(raw) > (conn.maxFrameBytes ?? kernel.limits.maxFrameBytes) || !writeQueuedFrame(conn, raw)) {
		conn.sink.close('slow_reader');
		throw syncError('Transport', 'Could not send frame');
	}
}

function boundSubResultEntry(
	entry: SubResultEntry,
	maxEntryBytes: number
): { readonly entry: SubResultEntry; readonly bytes: number } {
	const initialBytes = byteLengthUtf8(JSON.stringify(entry));
	if (entry.status !== 'denied' || !entry.error || initialBytes <= maxEntryBytes) {
		return { entry, bytes: initialBytes };
	}
	const { details: _details, ...baseError } = entry.error;
	const withoutDetails: SubResultEntry = { ...entry, error: baseError };
	const baseBytes = byteLengthUtf8(JSON.stringify(withoutDetails));
	if (baseBytes <= maxEntryBytes) {
		return { entry: withoutDetails, bytes: baseBytes };
	}
	const { message } = baseError;
	const candidate = (length: number): SubResultEntry => ({
		...entry,
		error: { ...baseError, message: message.slice(0, length) }
	});
	let low = 0;
	let high = message.length;
	while (low < high) {
		const mid = Math.ceil((low + high) / 2);
		if (byteLengthUtf8(JSON.stringify(candidate(mid))) <= maxEntryBytes) {
			low = mid;
		} else {
			high = mid - 1;
		}
	}
	if (low > 0) {
		const code = message.charCodeAt(low - 1);
		if (code >= 0xd800 && code <= 0xdbff) {
			low--;
		}
	}
	const bounded = candidate(low);
	return { entry: bounded, bytes: byteLengthUtf8(JSON.stringify(bounded)) };
}

function sendSubResult(kernel: SyncHttpDriver['kernel'], connId: string, frame: SubResultFrame): void {
	const { results } = frame;
	const conn = kernel.validateTerm(connId);
	const maxBytes = conn.maxFrameBytes ?? kernel.limits.maxFrameBytes;
	const maxEntryBytes = maxBytes - SUB_RESULT_ENVELOPE_BYTES;
	let batch: SubResultEntry[] = [];
	let bytes = SUB_RESULT_ENVELOPE_BYTES;
	for (const rawEntry of results) {
		const { entry, bytes: entryBytes } = boundSubResultEntry(rawEntry, maxEntryBytes);
		const nextBytes = bytes + entryBytes + Number(batch.length > 0);
		if (batch.length > 0 && nextBytes > maxBytes) {
			sendFrame(kernel, connId, { t: 'subResult', results: batch });
			batch = [entry];
			bytes = SUB_RESULT_ENVELOPE_BYTES + entryBytes;
		} else {
			batch.push(entry);
			bytes = nextBytes;
		}
	}
	sendFrame(kernel, connId, { t: 'subResult', results: batch });
}

function openNativeSse<T>(
	kernel: ServerKernel,
	open: (transport: T, close: () => void, beforeOpen: (sink: ConnectionSink) => void) => ConnectionSink,
	transport: T,
	principal: PrincipalContext,
	hello: HelloFrame
) {
	const connId = crypto.randomUUID();
	let prepared: { welcome: ReturnType<ServerKernel['handleHello']>; raw: string } | undefined;
	const sink = open(
		transport,
		() => kernel.router.removeConnection(connId),
		(opening) => {
			kernel.handleHello(connId, principal, hello, opening, (welcome) => {
				const raw = encodeWireFrame(welcome);
				if (byteLengthUtf8(raw) > welcome.maxFrameBytes) {
					throw protocol('SSE welcome exceeds its frame limit');
				}
				prepared = { welcome, raw };
			});
		}
	);
	try {
		if (!prepared || !writeQueuedFrame(kernel.validateTerm(connId), prepared.raw)) {
			throw syncError('Transport', 'Could not send SSE welcome');
		}
		return { connId, welcome: prepared.welcome };
	} catch (cause) {
		sink.close();
		throw cause;
	}
}

export function openWebSse(
	kernel: SyncHttpDriver['kernel'],
	request: Request,
	url: URL,
	principal: PrincipalContext
): Response {
	const hello = readHello(url, request.headers);
	if (request.signal.aborted) {
		throw cancelledRequest();
	}
	const connId = crypto.randomUUID();
	const abort = () => sink.close('cancelled');
	const { sink, response } = createWebSseSink(
		() => {
			request.signal.removeEventListener('abort', abort);
			kernel.router.removeConnection(connId);
		},
		Math.max(5, kernel.limits.maxPendingBytesPerConn)
	);
	try {
		const welcome = kernel.handleHello(connId, principal, hello, sink);
		sendFrame(kernel, connId, welcome);
		request.signal.addEventListener('abort', abort, { once: true });
		return response;
	} catch (cause) {
		sink.close();
		throw cause;
	}
}

export function createServerLifecycle(kernel: ServerKernel) {
	let timer: ReturnType<typeof setInterval> | undefined;
	let disposed = false;
	const sockets = new Set<() => void>();
	function ensureOpen() {
		if (disposed) {
			throw syncError('Unavailable', 'Server is disposed');
		}
	}
	function stopHeartbeat() {
		clearInterval(timer);
		timer = undefined;
	}
	return {
		sockets,
		ensureOpen,
		stopHeartbeat,
		startHeartbeat(this: void) {
			ensureOpen();
			timer ??= setInterval(() => kernel.tickHeartbeat(), kernel.limits.heartbeatMs);
		},
		dispose(this: void) {
			disposed = true;
			stopHeartbeat();
			for (const conn of kernel.router.connections.values()) {
				kernel.router.removeConnection(conn.connId);
				try {
					conn.sink.close();
				} catch {
					/* EDGE_CASE: The transport has already failed. */
				}
			}
			for (const close of sockets) {
				try {
					close();
				} catch {
					/* EDGE_CASE: The transport has already failed. */
				}
			}
		},
		handleNodeSse(this: void, res: NodeSseResponseLike, principal: PrincipalContext, hello: HelloFrame) {
			ensureOpen();
			return openNativeSse(kernel, createNodeSseSink, res, principal, hello);
		},
		handleRawSse(this: void, socket: NodeRawSocketLike, principal: PrincipalContext, hello: HelloFrame) {
			ensureOpen();
			return openNativeSse(kernel, createRawSseSink, socket, principal, hello);
		}
	};
}

export interface DriverLimits {
	readonly maxPageLimit?: number;
	readonly maxConcurrentWsReads?: number;
}

export function readLimit(frame: RequestFrame | SubAddSpec, limits?: DriverLimits): number {
	const max = limits?.maxPageLimit ?? 1000;
	const limit =
		('op' in frame ? ('limit' in frame ? frame.limit : undefined) : frame.window?.limit) ?? Math.min(max, 100);
	if (!integer(max, 1) || !integer(limit, 1) || limit > max) {
		throw syncError('Validation', 'Invalid snapshot limit');
	}
	return limit;
}

type ApplySub = (
	connId: string,
	principal: PrincipalContext,
	frame: SubFrame,
	revoked: readonly string[],
	signal: AbortSignal
) => Promise<SubApplication>;

export function orderedSubscriptions(kernel: ServerKernel) {
	const cuts = new WeakMap<SubSlot, { readonly at: number; readonly epoch: string }>();
	const pending = new WeakMap<SubApplication, readonly SubSlot[]>();
	const paused = new WeakMap<SubSlot, { count: number; readonly credit: number }>();
	const replay = new WeakSet<SubSlot>();
	const deferredCredits = new WeakMap<ConnectionSlot, Extract<ControlFrame, { readonly t: 'credit' }>[]>();
	function release(connId: string, result: SubApplication) {
		const conn = kernel.validateTerm(connId);
		const resume: SubSlot[] = [];
		for (const slot of pending.get(result) ?? []) {
			const hold = paused.get(slot);
			if (hold && --hold.count === 0) {
				paused.delete(slot);
				slot.credit = hold.credit;
				resume.push(slot);
			}
		}
		pending.delete(result);
		kernel.flushCatchUp(
			connId,
			resume.filter((sub) => replay.delete(sub))
		);
		if (resume.length) {
			kernel.handleCredit(connId, {
				t: 'credit',
				items: resume.map(({ subId, gen }) => ({ subId, gen, add: 0 }))
			});
		}
		const deferred = deferredCredits.get(conn);
		if (deferred) {
			deferredCredits.delete(conn);
			deferred.forEach((frame) => credit(connId, frame));
		}
	}
	function credit(connId: string, frame: Extract<ControlFrame, { readonly t: 'credit' }>) {
		const conn = kernel.validateTerm(connId);
		const accepted: CreditItem[] = [];
		const delayed: CreditItem[] = [];
		for (const item of frame.items) {
			const sub = conn.subs.get(item.subId);
			(sub?.gen === item.gen && paused.has(sub) ? delayed : accepted).push(item);
		}
		if (delayed.length) {
			const deferred = deferredCredits.get(conn) ?? [];
			if (deferred.length >= 64) {
				throw syncError('RateLimited', 'Too many pending subscription credits');
			}
			deferred.push({ t: 'credit', items: delayed });
			deferredCredits.set(conn, deferred);
		}
		kernel.handleCredit(connId, { t: 'credit', items: accepted });
	}
	function ackEligible(slot: SubSlot | undefined, gen: number, seq: number): slot is SubSlot {
		return (
			slot !== undefined &&
			slot.gen === gen &&
			integer(seq, 0) &&
			(slot.state === 'awaiting_snapshot' || seq <= Math.max(slot.lastSeq, slot.coveredThrough ?? 0))
		);
	}
	return {
		offer(conn: ConnectionSlot, request: RequestFrame, result: ResFrame): boolean {
			if (
				request.op !== 'snapshot' ||
				!result.ok ||
				result.at === undefined ||
				result.epoch === undefined ||
				request.subId === undefined ||
				request.gen === undefined
			) {
				return false;
			}
			const sub = conn.subs.get(request.subId);
			if (
				sub?.gen === request.gen &&
				sub.state === 'awaiting_snapshot' &&
				sub.scopeKey === scopeKey(request.feed, request.params)
			) {
				cuts.set(sub, { at: result.at, epoch: result.epoch });
				return true;
			}
			return false;
		},
		clearOffer(conn: ConnectionSlot, request: RequestFrame) {
			if (request.op !== 'snapshot' || request.subId === undefined || request.gen === undefined) {
				return;
			}
			const sub = conn.subs.get(request.subId);
			if (sub?.gen === request.gen) {
				cuts.delete(sub);
			}
		},
		ack(connId: string, frame: AckFrame): AckFrame {
			const { subs } = kernel.validateTerm(connId);
			return {
				t: 'ack',
				items: frame.items.filter(({ subId, gen, seq }) => ackEligible(subs.get(subId), gen, seq))
			};
		},
		confirm(connId: string, frame: AckFrame) {
			const { subs } = kernel.validateTerm(connId);
			const accepted: AckItem[] = [];
			for (const item of frame.items) {
				const { subId, gen, seq } = item;
				const sub = subs.get(subId);
				if (!ackEligible(sub, gen, seq)) {
					continue;
				}
				if (sub.state === 'awaiting_snapshot') {
					const cut = cuts.get(sub);
					cuts.delete(sub);
					if (!cut || cut.at !== seq || !kernel.confirmSnapshotCut(connId, subId, gen, cut.epoch, seq)) {
						if (subs.get(subId) === sub && sub.state === 'awaiting_snapshot') {
							kernel.router.resetSub(sub, 'gap');
						}
						continue;
					}
				}
				accepted.push(item);
			}
			if (accepted.length) {
				kernel.handleAck(connId, { t: 'ack', items: accepted });
			}
		},
		stage(connId: string, result: SubApplication): SubApplication {
			const conn = kernel.validateTerm(connId);
			const held = new Set<SubSlot>();
			for (const { subId, gen, status } of result.frame.results) {
				const slot = conn.subs.get(subId);
				if (slot?.gen === gen && status !== 'denied' && slot.kind !== 'events' && !held.has(slot)) {
					held.add(slot);
					const hold = paused.get(slot);
					if (hold) {
						hold.count++;
					} else {
						paused.set(slot, { count: 1, credit: slot.credit });
						slot.credit = 0;
					}
				}
			}
			result.catchUp.forEach((sub) => replay.add(sub));
			pending.set(result, [...held]);
			return result;
		},
		credit,
		release,
		reply(connId: string, result: SubApplication) {
			// SAFETY: HTTP and SSE have no shared delivery order; acceptance and replay go on the same stream.
			sendSubResult(kernel, connId, result.frame);
			release(connId, result);
		}
	};
}

type WsServerState =
	| { readonly kind: 'awaiting_hello' }
	| { readonly kind: 'initializing'; readonly helloTask: Promise<void> }
	| { readonly kind: 'upgraded'; readonly echo: HelloFrame }
	| { readonly kind: 'established' }
	| { readonly kind: 'closed' };

export function websocketDriver(
	kernel: ServerKernel,
	lifecycle: ReturnType<typeof createServerLifecycle>,
	subscriptions: ReturnType<typeof orderedSubscriptions>,
	request: SyncHttpDriver['request'],
	applySub: ApplySub,
	limits?: DriverLimits
) {
	const { router } = kernel;
	const readCap = limits?.maxConcurrentWsReads ?? 32;
	if (!integer(readCap, 0)) {
		throw new RangeError('Invalid concurrent WebSocket read limit');
	}
	return (ws: WebSocketLike, principal: PrincipalContext, session?: WebSocketSessionOptions): WebSocketSession => {
		lifecycle.ensureOpen();
		const connId = session?.connId ?? crypto.randomUUID();
		const lifetime = new AbortController();
		const pending = new Map<string, AbortController>();
		let controls = Promise.resolve();
		let wsState: WsServerState = { kind: 'awaiting_hello' };
		let backlog = 0;
		let reads = 0;
		function onClose() {
			wsState = { kind: 'closed' };
			lifecycle.sockets.delete(close);
			if (router.connections.get(connId)?.sink === sink) {
				router.removeConnection(connId);
			}
			lifetime.abort();
			for (const controller of pending.values()) {
				controller.abort();
			}
			pending.clear();
		}
		const sink = createWsSink(ws, onClose);
		const close = () => sink.close();
		lifecycle.sockets.add(close);
		const send = (frame: ServerWireFrame) => sendFrame(kernel, connId, frame);
		function initSession(hello: HelloFrame, mode: 'send_welcome' | 'upgrade_welcome' | 'restore'): void {
			if (wsState.kind !== 'awaiting_hello' && wsState.kind !== 'initializing') {
				throw protocol('Duplicate hello');
			}
			const welcome = kernel.handleHello(connId, principal, hello, sink);
			wsState = mode === 'upgrade_welcome' ? { kind: 'upgraded', echo: hello } : { kind: 'established' };
			if (mode !== 'restore') {
				send(welcome);
			}
		}
		function admit<T>(run: () => Promise<T>): Promise<T> {
			if (backlog >= 64) {
				throw syncError('RateLimited', 'Too many pending WebSocket messages');
			}
			backlog++;
			return run().finally(() => {
				backlog--;
			});
		}
		if (session?.hello) {
			try {
				initSession(session.hello, 'upgrade_welcome');
			} catch (cause) {
				sink.close();
				throw cause;
			}
		}
		async function dispatch(frame: RequestFrame) {
			const conn = kernel.validateTerm(connId);
			if (pending.has(frame.reqId)) {
				throw syncError('Conflict', 'Request ID is in use');
			}
			const reading = frame.op === 'snapshot' || frame.op === 'extend' || frame.op === 'jobStatus';
			if (reading && reads >= readCap) {
				send(requestError(frame.reqId, syncError('RateLimited', 'Too many concurrent reads')));
				return;
			}
			const controller = new AbortController();
			pending.set(frame.reqId, controller);
			reads += Number(reading);
			const slot = 'subId' in frame && frame.subId !== undefined ? conn.subs.get(frame.subId) : undefined;
			const policy = conn.policyGen;
			const active = () => !controller.signal.aborted && router.isTermValid(conn);
			try {
				const result = await request(
					{ ...principal, clientNamespace: conn.clientNamespace },
					frame,
					conn.clientNamespace,
					controller.signal
				);
				if (!active()) {
					if (result.ok && frame.op === 'snapshot' && frame.subId !== undefined) {
						kernel.retireSnapshotGrant(conn, frame.subId, result.cutGrant);
					}
					return;
				}
				if (result.ok && (frame.op === 'snapshot' || frame.op === 'extend')) {
					const eligible = () =>
						active() && conn.policyGen === policy && (!slot || conn.subs.get(slot.subId) === slot);
					const offered = eligible() && subscriptions.offer(conn, frame, result);
					let sent = false;
					try {
						sent = await sendChunkedSnapshot(
							{
								...sink,
								writeFrame: (raw) => writeQueuedFrame(conn, raw, eligible)
							},
							offered ? { ...result, cutOffered: true } : result,
							{ maxFrameBytes: conn.maxFrameBytes, active: eligible }
						);
					} finally {
						if (!sent || !eligible()) {
							if (offered) {
								subscriptions.clearOffer(conn, frame);
							}
							if (frame.op === 'snapshot' && frame.subId !== undefined) {
								kernel.retireSnapshotGrant(conn, frame.subId, result.cutGrant);
							}
						}
					}
					if (!sent || !eligible()) {
						if (eligible()) {
							sink.close('slow_reader');
						} else if (active()) {
							send(requestError(frame.reqId, syncError('Revoked', 'Snapshot is no longer current')));
						}
					}
				} else {
					send(result);
				}
			} catch (cause) {
				if (active()) {
					send(requestError(frame.reqId, cause));
				}
			} finally {
				pending.delete(frame.reqId);
				reads -= Number(reading);
			}
		}

		async function apply(frame: SubFrame, revoked: readonly string[] = [], restore = false) {
			const p = { ...principal, clientNamespace: kernel.validateTerm(connId).clientNamespace };
			const result = await applySub(connId, p, frame, revoked, lifetime.signal);
			const conn = kernel.validateTerm(connId);
			const policyGen = conn.policyGen;
			if (session?.beforeControlReply) {
				await session.beforeControlReply(frame);
			}
			if (lifetime.signal.aborted || !router.isTermValid(conn) || policyGen !== conn.policyGen) {
				throw syncError('Revoked', 'Subscription authorization is no longer current');
			}
			if (restore) {
				const specs = new Map(frame.add?.map((spec) => [spec.subId, spec]));
				for (const item of result.frame.results) {
					if (item.status === 'denied') {
						const spec = specs.get(item.subId);
						send({
							t: 'revoked',
							subId: item.subId,
							gen: item.gen,
							scope: spec ? scopeKey(spec.feed, spec.params) : '',
							reason: item.error?.message
						});
					} else if (item.status === 'snapshot_required') {
						const sub = conn.subs.get(item.subId);
						if (sub) {
							router.resetSub(sub, 'gap');
						}
					}
				}
			} else {
				sendSubResult(kernel, connId, result.frame);
			}
			subscriptions.release(connId, result);
		}

		async function control(frame: ClientWireFrame) {
			if (lifetime.signal.aborted) {
				return;
			}
			lifecycle.ensureOpen();
			if (frame.t === 'hello') {
				initSession(frame, 'send_welcome');
				return;
			}
			kernel.validateTerm(connId);
			switch (frame.t) {
				case 'sub':
					await apply(frame);
					break;
				case 'ack': {
					const ack = subscriptions.ack(connId, frame);
					if (ack.items.length) {
						await session?.beforeControlReply?.(ack);
						subscriptions.confirm(connId, ack);
					}
					break;
				}
				case 'credit':
					subscriptions.credit(connId, frame);
					break;
				case 'ping':
					send({ t: 'pong', ts: frame.ts });
					break;
				case 'pong':
					break;
			}
		}
		return {
			connId,
			onClose,
			async onMessage(raw) {
				if (lifetime.signal.aborted) {
					kernel.validateTerm(connId);
					return;
				}
				try {
					const frame = parseClientFrame(
						raw,
						router.connections.get(connId)?.maxFrameBytes ?? kernel.limits.maxFrameBytes
					);
					if (wsState.kind === 'upgraded') {
						const echoed = frame.t === 'hello' && sameHello(wsState.echo, frame);
						wsState = { kind: 'established' };
						if (echoed) {
							return;
						}
					}
					if (frame.t === 'req') {
						if (wsState.kind === 'initializing') {
							const { helloTask } = wsState;
							await admit(() => helloTask);
						}
						if (lifetime.signal.aborted) {
							return;
						}
						if (frame.op === 'cancel') {
							kernel.validateTerm(connId);
							pending.get(frame.targetReqId)?.abort();
							return;
						}
						await dispatch(frame);
					} else {
						const task = admit(() => controls.then(() => control(frame)));
						controls = task.catch(() => undefined);
						if (frame.t === 'hello' && wsState.kind === 'awaiting_hello') {
							const tracked = controls.finally(() => {
								if (wsState.kind === 'initializing' && wsState.helloTask === tracked) {
									wsState = { kind: 'awaiting_hello' };
								}
							});
							wsState = { kind: 'initializing', helloTask: tracked };
						}
						await task;
					}
				} catch (cause) {
					if (!lifetime.signal.aborted) {
						sink.close();
						throw cause;
					}
				}
			},
			async restore(hello, subs, revokedScopes) {
				lifecycle.ensureOpen();
				lifetime.signal.throwIfAborted();
				try {
					initSession(hello, 'restore');
					await apply({ t: 'sub', add: subs }, revokedScopes, true);
				} catch (cause) {
					sink.close();
					throw cause;
				}
			}
		};
	};
}

export function offerHttpCut(
	kernel: ServerKernel,
	subscriptions: ReturnType<typeof orderedSubscriptions>,
	principal: PrincipalContext,
	frame: RequestFrame,
	result: ResFrame,
	namespace?: string
): ResFrame {
	const ns = checkNamespace(principal, namespace);
	if (!ns || frame.op !== 'snapshot' || !result.ok || frame.subId === undefined) {
		return result;
	}
	let offered = false;
	for (const conn of kernel.matchingConnections(principal.tenantId, {
		principalId: principal.principalId,
		actorId: principal.actorId,
		authSession: principal.authSession,
		clientNamespace: ns,
		browserGroup: principal.browserGroup
	})) {
		if (subscriptions.offer(conn, frame, result)) {
			offered = true;
		}
	}
	return offered ? { ...result, cutOffered: true } : result;
}
