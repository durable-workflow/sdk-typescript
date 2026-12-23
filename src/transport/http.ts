// The HTTP transport for the worker protocol and the control plane.
//
// It uses only the global `fetch`, `AbortSignal`, `TextEncoder` and
// `TextDecoder`, so client code that imports it stays portable to edge
// runtimes. Every response body is read through the bounded reader, so an
// oversized answer is refused before it is parsed.

import { readBodyWithLimit } from '../codec/body.ts';
import { CodecError } from '../codec/errors.ts';
import { DEFAULT_MAX_RESPONSE_BYTES } from '../codec/limits.ts';
import { AVRO_JSON_RESPONSES_V2, AvroJsonState, avroJsonBody, avroJsonRoute, binaryEnvelopes, unsupportedPayloadCodec } from './avro-json-wire.ts';
import { CAPABILITIES_DIGEST_HEADER, CapabilitiesDigest, type CapabilitiesPair, digestHeader, fillUnresolved, restoreCapabilities } from './capabilities-digest.ts';

/** The worker protocol version this SDK speaks. */
export const WORKER_PROTOCOL_VERSION = '1.20';
/** The control-plane API version this SDK speaks. */
export const CONTROL_PLANE_VERSION = '2';

const WORKER_PROTOCOL_HEADER = 'X-Durable-Workflow-Protocol-Version';
const CONTROL_PLANE_HEADER = 'X-Durable-Workflow-Control-Plane-Version';
/** Refusal bodies are small; a large one is cut, not buffered. */
const MAX_ERROR_BYTES = 64 * 1024;
/** How long the `GET /api/cluster/info` read that recovers an unresolvable capabilities digest may take. */
const CAPABILITIES_READ_TIMEOUT_MS = 10_000;
/** The shape of `worker_protocol.answer_capabilities_digest`. */
const ANSWER_DIGEST = /^sha256:[0-9a-f]{64}$/;

/** The `fetch` signature the transport calls. */
export type FetchFunction = (input: string, init: RequestInit) => Promise<Response>;

/** Options for {@link HttpTransport}. */
export interface TransportOptions {
  /** The Server base URL, for example `http://localhost:8080`, without the `/api` suffix. */
  endpoint: string;
  /** The namespace sent as `X-Namespace` (default `default`). */
  namespace?: string;
  /** A bearer token. It is sent to `endpoint` only. */
  token?: string | undefined;
  /** A `fetch` implementation; the global one by default. */
  fetch?: FetchFunction;
  /** The largest response body accepted, default 32 MiB. */
  maxResponseBytes?: number;
  /**
   * Send and receive payloads as Avro JSON where the Server admits it
   * (default false, which keeps every payload binary). Each inline payload
   * of a request whose route the Server advertises in `GET /api/cluster/info`
   * is sent as `{"codec":"avro-json","value":…}`: keyed signals,
   * signal-with-start signal input, keyed updates, activity results, failure
   * and heartbeat details, workflow command payloads and query results. A
   * worker with workflows also asks for workflow-task responses in Avro
   * JSON. Answers are turned back into binary envelopes of the same bytes
   * before anything reads them, so workflow code, replay and history checks
   * see what a binary worker sees. A route the answering instance refuses is
   * resent as binary. Used only with a Server newer than Native 3.56.0,
   * which stores maps in the order they were sent.
   */
  avroJson?: boolean;
}

/** Which API a request goes to: the worker protocol or the control plane. Each sends its own version header. */
export type Plane = 'worker' | 'control';

/** Options for one {@link HttpTransport.request}. */
export interface RequestOptions {
  /** The API the request goes to, which picks the version header. */
  plane: Plane;
  /** The HTTP method (default `POST` when there is a body, otherwise `GET`). */
  method?: 'GET' | 'POST' | 'PUT' | 'DELETE';
  /** A value sent as the JSON request body. */
  body?: unknown;
  /** Query-string parameters; `undefined` values are left out. */
  query?: Record<string, string | number | boolean | undefined>;
  /** Aborts the request; an abort is a {@link TransportError} with code `aborted`. */
  signal?: AbortSignal;
  /**
   * How long to wait for the complete answer, in milliseconds. A request that
   * takes longer fails as one the network lost. Without it, a connection that
   * went silent holds the request for as long as the runtime's `fetch` does.
   */
  timeoutMs?: number;
  /**
   * The worker protocol version a worker-plane request sends in place of
   * {@link WORKER_PROTOCOL_VERSION}, for a request that needs a feature of a
   * later version the registration negotiated, such as a continue-as-new
   * target build at 1.21.
   */
  protocolVersion?: string;
}

/** Options for one {@link HttpTransport.exchange}. */
export interface ExchangeOptions {
  /** The HTTP method. */
  method: 'GET' | 'POST';
  /** The API whose version header the request sends; none when omitted. */
  plane?: Plane;
  /** Extra request headers, such as `Content-Type` and `Accept`. */
  headers?: Record<string, string>;
  /** The request body bytes. */
  body?: Uint8Array;
  /** The largest answer body accepted; the transport's `maxResponseBytes` by default. */
  maxResponseBytes?: number;
  /** Aborts the request; an abort is a {@link TransportError} with code `aborted`. */
  signal?: AbortSignal;
}

/** The answer to one {@link HttpTransport.exchange}: a 2xx status, its headers and its body bytes. */
export interface ExchangeAnswer {
  /** The HTTP status code, always 2xx. */
  readonly status: number;
  /** The response headers. */
  readonly headers: Headers;
  /** The whole response body. */
  readonly body: Uint8Array;
}

/** The Server answered with a non-2xx status. */
export class ServerError extends Error {
  /** The operation that failed, for example `poll workflow tasks`. */
  readonly operation: string;
  /** The HTTP status code. */
  readonly status: number;
  /** The Server's `reason` (or `code`), or `request_refused` when it sent none. */
  readonly reason: string;
  /** The Server's minimum retry delay in seconds, when it sent one. */
  readonly retryAfterSeconds: number | null;
  /** The parsed refusal body, when it was JSON. Printing the error leaves it out. */
  readonly body: Record<string, unknown> | null;

  constructor(operation: string, status: number, reason: string, message: string, body: Record<string, unknown> | null, retryAfterSeconds: number | null) {
    super(`${operation}: HTTP ${status} (${reason})${message === '' ? '' : `: ${message}`}`);
    this.name = 'ServerError';
    this.operation = operation;
    this.status = status;
    this.reason = reason;
    // A refusal can carry all of the Server's capabilities: printing the error doesn't print them.
    this.body = body;
    Object.defineProperty(this, 'body', { value: body, enumerable: false });
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

/** The request never produced a usable answer: a network failure, an invalid body, or an abort. */
export class TransportError extends Error {
  /** The operation that failed, for example `poll workflow tasks`. */
  readonly operation: string;
  /** The stable failure code. */
  readonly code: 'request_failed' | 'invalid_response' | 'response_too_large' | 'aborted';

  constructor(operation: string, code: TransportError['code'], message: string, cause?: unknown) {
    super(`${operation}: ${code}: ${message}`, cause === undefined ? undefined : { cause });
    this.name = 'TransportError';
    this.operation = operation;
    this.code = code;
  }
}

function checkEndpoint(endpoint: string): string {
  let url: URL;
  try {
    url = new URL(endpoint);
  } catch {
    throw new TypeError('the Durable Workflow endpoint must be an HTTP or HTTPS base URL');
  }
  if ((url.protocol !== 'http:' && url.protocol !== 'https:') || url.username !== '' || url.password !== '' || url.search !== '' || url.hash !== '') {
    throw new TypeError('the Durable Workflow endpoint must be an HTTP or HTTPS base URL without credentials, query or fragment');
  }
  const base = url.toString().replace(/\/+$/, '');
  if (base.endsWith('/api')) {
    throw new TypeError('the Durable Workflow endpoint must omit the SDK-owned /api suffix');
  }
  return base;
}

/** Sends versioned JSON requests to one Server and namespace. */
export class HttpTransport {
  /** The validated base URL, without a trailing slash or the `/api` suffix. */
  readonly endpoint: string;
  /** The namespace sent as `X-Namespace` on every request. */
  readonly namespace: string;
  readonly #token: string | undefined;
  readonly #fetch: FetchFunction;
  readonly #maxResponseBytes: number;
  readonly #avroJson: AvroJsonState | null;
  readonly #capabilities = new CapabilitiesDigest();

  readonly #answered: ((operation: string, status: number, refusal: ServerError | null) => void) | undefined;

  /** `answered` hears of every answer, and of the refusal if it was one. */
  constructor(options: TransportOptions, answered?: (operation: string, status: number, refusal: ServerError | null) => void) {
    this.#answered = answered;
    this.endpoint = checkEndpoint(options.endpoint);
    this.namespace = options.namespace ?? 'default';
    if (this.namespace === '') {
      throw new TypeError('the namespace must not be empty');
    }
    this.#token = options.token;
    const fetchFunction = options.fetch ?? (globalThis.fetch as FetchFunction | undefined);
    if (typeof fetchFunction !== 'function') {
      throw new TypeError('no fetch implementation is available; pass options.fetch');
    }
    // Cloudflare Workers (workerd) throws "Illegal invocation" when its
    // global fetch is called with any receiver other than the global object,
    // so the default calls it as `globalThis.fetch(...)`, and a supplied
    // function is called with no receiver at all (see #send).
    this.#fetch = options.fetch ?? ((input, init) => (globalThis.fetch as FetchFunction)(input, init));
    this.#maxResponseBytes = options.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES;
    this.#avroJson = options.avroJson === true ? new AvroJsonState() : null;
  }

  /**
   * @internal The workflow-task responses flag a worker lists at
   * registration: the version 2 flag when Avro JSON is on and the Server
   * advertises it, otherwise `null`.
   */
  async avroJsonResponsesFlag(): Promise<string | null> {
    if (this.#avroJson === null) {
      return null;
    }
    const discovery = await this.#avroJson.discovery(() => this.#discover());
    return discovery.responses ? AVRO_JSON_RESPONSES_V2 : null;
  }

  #discover(): Promise<Record<string, unknown>> {
    return this.request<Record<string, unknown>>('discover Avro JSON payloads', '/cluster/info', { plane: 'control' });
  }

  /** Sends one request and returns the parsed JSON answer. */
  async request<T = Record<string, unknown>>(operation: string, path: string, options: RequestOptions): Promise<T> {
    const method = options.method ?? (options.body === undefined ? 'GET' : 'POST');
    const body = options.body;
    if (this.#avroJson !== null && method === 'POST' && body !== null && typeof body === 'object' && !Array.isArray(body)) {
      const answer = await this.#requestAvroJson<T>(this.#avroJson, operation, path, body as Record<string, unknown>, options);
      if (answer !== null) {
        return answer.value;
      }
    }
    return this.#requestJson<T>(operation, path, method, body === undefined ? undefined : JSON.stringify(body), options);
  }

  /**
   * Sends a POST with its payloads as Avro JSON when the route carries any
   * and the Server takes them; `null` to send it as binary instead.
   */
  async #requestAvroJson<T>(state: AvroJsonState, operation: string, path: string, body: Record<string, unknown>, options: RequestOptions): Promise<{ value: T } | null> {
    const route = avroJsonRoute(path, body);
    if (route === null || route.slots.length === 0) {
      return null;
    }
    const discovery = await state.discovery(() => this.#discover());
    if (!state.available(discovery, route.member)) {
      return null;
    }
    const text = avroJsonBody(body, route, discovery.payloadBytes, route.completion ? discovery.completionBytes : discovery.payloadBytes);
    if (text === null) {
      return null;
    }
    try {
      return { value: await this.#requestJson<T>(operation, path, 'POST', text, options) };
    } catch (error) {
      if (!(error instanceof ServerError && unsupportedPayloadCodec(error.status, error.body))) {
        throw error;
      }
      // The answering instance has the switch off and wrote nothing:
      // resend as binary, and stay binary until the next discovery read.
      state.refuse(route.member);
      return null;
    }
  }

  /**
   * Sends one JSON request and parses its answer. A worker-plane request
   * sends the capabilities digest it holds, and its answer (or refusal body)
   * has the capabilities put back before anything reads it.
   */
  async #requestJson<T>(operation: string, path: string, method: string, body: string | undefined, options: RequestOptions): Promise<T> {
    const headers = this.#headers(options.plane);
    if (options.plane === 'worker' && options.protocolVersion !== undefined) {
      headers[WORKER_PROTOCOL_HEADER] = options.protocolVersion;
    }
    headers['Accept'] = 'application/json';
    // Captured when the request is sent: its answer names this pair.
    const sent = options.plane === 'worker' ? this.#capabilities.capture() : undefined;
    if (sent !== undefined) {
      headers[CAPABILITIES_DIGEST_HEADER] = digestHeader(sent);
    }
    const init: RequestInit = { method, headers, redirect: 'manual' };
    if (body !== undefined) {
      headers['Content-Type'] = 'application/json';
      init.body = body;
    }
    const url = `${this.endpoint}/api${path}${queryString(options.query)}`;
    let bytes: Uint8Array;
    try {
      ({ bytes } = await this.#send(operation, url, init, options.signal, this.#maxResponseBytes, options.timeoutMs));
    } catch (error) {
      if (sent !== undefined && error instanceof ServerError && error.body !== null) {
        this.#restoreRefusal(error.body, sent);
      }
      throw error;
    }
    const answer = this.#parseAnswer<T>(operation, bytes);
    if (sent !== undefined) {
      await this.#restoreAnswer(answer as Record<string, unknown>, sent, options.signal);
    }
    return answer;
  }

  /**
   * Puts the capabilities back into a success answer and learns any tagged
   * copy. A digest string it cannot resolve should not happen; the answer
   * is never sent again to recover it, because a completion may already be
   * committed and its answer can carry the next leased task. The answer is
   * kept, and the capabilities are read from `GET /api/cluster/info` in its
   * place (or left out when that read fails). When that read names the same
   * digest for its answer capabilities, the transport holds that pair;
   * otherwise it forgets the held digest, so the next request learns a
   * tagged copy again.
   */
  async #restoreAnswer(answer: Record<string, unknown>, sent: CapabilitiesPair | null, signal: AbortSignal | undefined): Promise<void> {
    const restored = restoreCapabilities(answer, sent);
    if (restored.learned !== null) {
      this.#capabilities.learn(restored.learned);
    }
    if (restored.unknownDigest === null) {
      return;
    }
    this.#capabilities.forget();
    const substitute = await this.#readAnswerCapabilities(signal);
    fillUnresolved(restored.unresolved, substitute?.text ?? null);
    // Requests sent afterwards start again from `none`, whatever was learned
    // meanwhile, unless the read names the digest that could not be resolved.
    const named = substitute?.digest ?? null;
    if (substitute !== null && named !== null && restored.unknownDigests.every((digest) => digest === named)) {
      this.#capabilities.learn({ digest: named, text: substitute.text });
    } else {
      this.#capabilities.forget();
    }
  }

  /** Restores a refusal body's capabilities; an unresolvable digest is dropped, and the refusal stays the answer. */
  #restoreRefusal(body: Record<string, unknown>, sent: CapabilitiesPair | null): void {
    const restored = restoreCapabilities(body, sent);
    if (restored.learned !== null) {
      this.#capabilities.learn(restored.learned);
    }
    if (restored.unknownDigest !== null) {
      this.#capabilities.forget();
      fillUnresolved(restored.unresolved, null);
    }
  }

  /**
   * The capabilities a digest string stands for, read from
   * `GET /api/cluster/info`, a read-only call, or `null`. That is
   * `worker_protocol.answer_capabilities` with its
   * `answer_capabilities_digest` (Native 3.72.0 and later), the object a
   * digest names. A Server before 3.72.0 publishes only
   * `worker_protocol.server_capabilities`, the full set, which is used in
   * its place with no digest. It never throws: the answer being restored is
   * already received.
   */
  async #readAnswerCapabilities(signal: AbortSignal | undefined): Promise<{ text: string; digest: string | null } | null> {
    const timeout = AbortSignal.timeout(CAPABILITIES_READ_TIMEOUT_MS);
    try {
      const info = await this.request<Record<string, unknown>>('read server capabilities', '/cluster/info', {
        plane: 'control',
        signal: signal === undefined ? timeout : AbortSignal.any([signal, timeout]),
      });
      const protocol = info['worker_protocol'];
      if (!isObject(protocol)) {
        return null;
      }
      const answerCapabilities = protocol['answer_capabilities'];
      if (isObject(answerCapabilities)) {
        const digest = protocol['answer_capabilities_digest'];
        return { text: JSON.stringify(answerCapabilities), digest: typeof digest === 'string' && ANSWER_DIGEST.test(digest) ? digest : null };
      }
      const capabilities = protocol['server_capabilities'];
      return isObject(capabilities) ? { text: JSON.stringify(capabilities), digest: null } : null;
    } catch {
      return null;
    }
  }

  /** The JSON object of an answer body, with any Avro JSON payloads turned back into binary envelopes. */
  #parseAnswer<T>(operation: string, bytes: Uint8Array): T {
    let text = new TextDecoder('utf-8', { fatal: false }).decode(bytes);
    if (this.#avroJson !== null) {
      try {
        text = binaryEnvelopes(text);
      } catch (error) {
        if (error instanceof CodecError) {
          throw new TransportError(operation, 'invalid_response', `the Server sent an Avro JSON payload that is not one valid Value: ${error.message}`, error);
        }
        throw error;
      }
    }
    let parsed: unknown = null;
    if (text.trim() !== '') {
      try {
        parsed = JSON.parse(text);
      } catch (error) {
        throw new TransportError(operation, 'invalid_response', 'the Server answered with a body that is not JSON', error);
      }
    }
    if (parsed === null || typeof parsed !== 'object') {
      throw new TransportError(operation, 'invalid_response', 'the Server answered without a JSON object');
    }
    return parsed as T;
  }

  /**
   * Sends one request with a byte body, or none, and returns the raw answer.
   * It serves routes that carry bytes instead of JSON, such as the external
   * payload upload and fetch routes. It sends the namespace and token like
   * {@link HttpTransport.request}, never follows a redirect, and answers a
   * non-2xx status with a {@link ServerError}.
   */
  async exchange(operation: string, path: string, options: ExchangeOptions): Promise<ExchangeAnswer> {
    const headers = options.plane === undefined ? this.#headers(null) : this.#headers(options.plane);
    for (const [name, value] of Object.entries(options.headers ?? {})) {
      headers[name] = value;
    }
    const init: RequestInit = { method: options.method, headers, redirect: 'manual' };
    if (options.body !== undefined) {
      init.body = options.body as Uint8Array<ArrayBuffer>;
    }
    const maxBytes = options.maxResponseBytes ?? this.#maxResponseBytes;
    const answer = await this.#send(operation, `${this.endpoint}/api${path}`, init, options.signal, maxBytes);
    return { status: answer.status, headers: answer.headers, body: answer.bytes };
  }

  #headers(plane: Plane | null): Record<string, string> {
    const headers: Record<string, string> = { 'X-Namespace': this.namespace };
    if (plane === 'worker') {
      headers[WORKER_PROTOCOL_HEADER] = WORKER_PROTOCOL_VERSION;
    } else if (plane === 'control') {
      headers[CONTROL_PLANE_HEADER] = CONTROL_PLANE_VERSION;
    }
    if (this.#token !== undefined && this.#token !== '') {
      headers['Authorization'] = `Bearer ${this.#token}`;
    }
    return headers;
  }

  /** {@link #send}, given up on after `timeoutMs`. Its timer and listener end with the request. */
  async #sendWithin(
    timeoutMs: number,
    operation: string,
    url: string,
    init: RequestInit,
    signal: AbortSignal | undefined,
    maxBytes: number,
  ): Promise<{ status: number; headers: Headers; bytes: Uint8Array }> {
    const either = new AbortController();
    let late = false;
    const onAbort = (): void => {
      either.abort();
    };
    if (signal?.aborted === true) {
      either.abort();
    }
    signal?.addEventListener('abort', onAbort, { once: true });
    const timer = setTimeout(() => {
      late = true;
      either.abort();
    }, timeoutMs);
    try {
      return await this.#send(operation, url, init, either.signal, maxBytes);
    } catch (error) {
      if (late && signal?.aborted !== true && error instanceof TransportError && error.code === 'aborted') {
        throw new TransportError(operation, 'request_failed', `no complete answer within ${timeoutMs} ms`, error);
      }
      throw error;
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
    }
  }

  /** Sends one request, reads its body within `maxBytes`, and throws a {@link ServerError} for a non-2xx status. */
  async #send(
    operation: string,
    url: string,
    init: RequestInit,
    signal: AbortSignal | undefined,
    maxBytes: number,
    timeoutMs?: number,
  ): Promise<{ status: number; headers: Headers; bytes: Uint8Array }> {
    if (timeoutMs !== undefined) {
      return await this.#sendWithin(timeoutMs, operation, url, init, signal, maxBytes);
    }
    if (signal !== undefined) {
      init.signal = signal;
    }
    let response: Response;
    try {
      const send = this.#fetch;
      response = await send(url, init);
    } catch (error) {
      throw failedRequest(operation, signal, error, new URL(url).origin);
    }
    const ok = response.status >= 200 && response.status < 300;
    let bytes: Uint8Array;
    try {
      bytes = await readBodyWithLimit(response, { maxBytes: ok ? maxBytes : MAX_ERROR_BYTES });
    } catch (error) {
      throw unreadBody(operation, response.status, ok, signal, error);
    }
    if (!ok) {
      const refused = refusal(operation, response.status, bytes, this.#token === undefined || this.#token === '');
      this.#answered?.(operation, response.status, refused);
      throw refused;
    }
    this.#answered?.(operation, response.status, null);
    return { status: response.status, headers: response.headers, bytes };
  }
}

/** The query string (with its `?`) of a request's query values, or `''` when there are none. */
function queryString(query: RequestOptions['query']): string {
  if (query === undefined) {
    return '';
  }
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (value !== undefined) {
      search.set(key, String(value));
    }
  }
  const text = search.toString();
  return text === '' ? '' : `?${text}`;
}

/** The error for a request that failed or was aborted before it was answered. */
function failedRequest(operation: string, signal: AbortSignal | undefined, error: unknown, server?: string): TransportError {
  if (signal?.aborted === true) {
    return new TransportError(operation, 'aborted', 'the request was aborted', error);
  }
  const message = failureMessage(error);
  return new TransportError(operation, 'request_failed', server === undefined ? message : `no answer from ${server}: ${message}`, error);
}

/** The error's message with what caused it: `fetch` only says `fetch failed` when nothing listens at the endpoint. */
function failureMessage(error: unknown): string {
  if (!(error instanceof Error)) {
    return String(error);
  }
  const cause = error.cause as { message?: unknown; code?: unknown } | null | undefined;
  const detail = typeof cause?.message === 'string' && cause.message !== '' ? cause.message : cause?.code;
  return typeof detail === 'string' && !error.message.includes(detail) ? `${error.message} (${detail})` : error.message;
}

/** The error for an answer whose body could not be read within its limit. */
function unreadBody(operation: string, status: number, ok: boolean, signal: AbortSignal | undefined, error: unknown): Error {
  if (signal?.aborted !== true && error instanceof Error && error.name === 'ResponseTooLargeError') {
    if (!ok) {
      return new ServerError(operation, status, 'request_refused', 'the refusal body was too large to read', null, null);
    }
    return new TransportError(operation, 'response_too_large', error.message, error);
  }
  return failedRequest(operation, signal, error);
}

/** The Server's message, with what to do about the refusals that a first program runs into. */
function refusalMessage(status: number, reason: string, body: Record<string, unknown> | null, withoutToken: boolean): string {
  const message = typeof body?.['message'] === 'string' ? body['message'] : '';
  if (status === 401 && withoutToken) {
    return `${message} The request had no token: set the \`token\` option.`.trim();
  }
  if (status === 401) {
    return `${message} The Server does not accept the token of this request: check the \`token\` option.`.trim();
  }
  if (message === '' && reason === 'instance_already_started') {
    return `a workflow was already started with the ID ${String(body?.['workflow_id'])}; an ID can be used once, so choose another workflowId`;
  }
  return message;
}

/** The Server's refusal body as a {@link ServerError}. */
function refusal(operation: string, status: number, bytes: Uint8Array, withoutToken: boolean): ServerError {
  const text = new TextDecoder('utf-8', { fatal: false }).decode(bytes);
  let parsed: unknown = null;
  if (text.trim() !== '') {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = null;
    }
  }
  const body = parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed) ? (parsed as Record<string, unknown>) : null;
  const reason = typeof body?.['reason'] === 'string' && body['reason'] !== ''
    ? body['reason']
    : typeof body?.['code'] === 'string' && body['code'] !== ''
      ? body['code']
      : 'request_refused';
  const message = refusalMessage(status, reason, body, withoutToken);
  const retry = body?.['retry_after_seconds'];
  return new ServerError(operation, status, reason, message, body, typeof retry === 'number' && Number.isFinite(retry) && retry > 0 ? retry : null);
}

/** Percent-encodes one path segment. */
export function segment(value: string): string {
  if (typeof value !== 'string' || value === '') {
    throw new TypeError('a path segment must be a non-empty string');
  }
  return encodeURIComponent(value);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
