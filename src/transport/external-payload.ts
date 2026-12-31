// External payloads: envelopes that carry `{codec, external_payload}` in
// place of an inline `blob`. The namespace runtime stores the encoded bytes
// (the base64 text of the Avro frame) and hands out a reference with their
// size and SHA-256. The SDK fetches and verifies the bytes before it decodes
// them, and uploads large encoded payloads in a namespace with external storage.
//
// It follows the Server's `runtime_external_payload_transport` capability
// and the namespace storage policy in `GET /api/cluster/info`, as the Go,
// PHP, Python and Rust SDKs do. It uses only `fetch` (through
// HttpTransport), `TextEncoder`/`TextDecoder` and Web Crypto, so the client
// entry stays portable to browsers and edge runtimes.

import { HttpTransport, ServerError, TransportError } from './http.ts';


const REFERENCE_SCHEMA = 'durable-workflow.v2.runtime-external-payload-reference.v1';
const TRANSPORT_SCHEMA = 'durable-workflow.v2.runtime-external-payload-transport.v1';
const UPLOAD_SCHEMA = 'durable-workflow.v2.runtime-external-payload-upload.v1';
const COMPLETION_SCHEMA = 'durable-workflow.v2.payload-completion-context.v1';
const COMPLETION_HEADER = 'X-Durable-Workflow-Payload-Completion';
const COMPLETION_USE = 'retry_draining_refusal_for_current_worker_completion_only';
const ROUTE = '/external-payloads/v1';
const CONTENT_TYPE = 'application/octet-stream';
const CODEC_HEADER = 'X-Durable-Workflow-Payload-Codec';
const SIZE_HEADER = 'X-Durable-Workflow-Payload-Size';
const DIGEST_HEADER = 'X-Durable-Workflow-Payload-SHA256';
const REFERENCE_ID = /^ep_[0123456789ABCDEFGHJKMNPQRSTVWXYZ]{26}$/;
const SHA256_HEX = /^[0-9a-fA-F]{64}$/;
/** How long the Server may take to answer what its policy is. */
const DISCOVERY_TIMEOUT_MS = 10_000;
/** How long the uploads of a request may take together if it fits inline. A storage that hangs mustn't use up the lease of a workflow task. */
const OPTIONAL_STORE_MS = 5_000;
/** The SDK reuses the Server's storage policy for this long, as the Go, PHP and Rust SDKs do. */
const POLICY_TTL_MS = 60_000;
/** Native's ordinary request body limit when discovery names none. */
const DEFAULT_REQUEST_BYTES = 2 * 1024 * 1024;
/** Native's workflow-task completion body limit when discovery names none. */
const DEFAULT_COMPLETION_BYTES = 32 * 1024 * 1024;
/** What helps against a value that is too large. */
const STORAGE_ADVICE = 'external payload storage for the namespace takes larger ones';
const DEFAULT_CACHE_BYTES = 16 * 1024 * 1024;
const FETCH_CONCURRENCY = 4;
const MAX_RECEIPT_BYTES = 64 * 1024;
const MAX_COMPLETION_HEADER_BYTES = 4096;

/** The Server's reference to stored payload bytes. */
export interface ExternalPayloadReference {
  /** Always `durable-workflow.v2.runtime-external-payload-reference.v1`. */
  readonly schema: string;
  /** The opaque reference id, `ep_` and a ULID. */
  readonly reference_id: string;
  /** The codec of the stored bytes, always `avro`. */
  readonly codec: string;
  /** The exact size of the stored bytes. */
  readonly size_bytes: number;
  /** The lowercase hex SHA-256 of the stored bytes. */
  readonly sha256: string;
}

/** A payload on the wire whose encoded bytes the Server stores by reference. */
export interface ExternalPayloadEnvelope {
  /** Always `avro`. */
  codec: 'avro';
  /** The reference to the stored bytes. */
  external_payload: ExternalPayloadReference;
}

/** Options for external payload storage: the `externalPayloads` option of the client and the worker. */
export interface ExternalPayloadOptions {
  /**
   * Store every encoded payload larger than this many bytes by reference
   * (default: the namespace's `threshold_bytes`). It matters only in a
   * namespace with external storage.
   */
  thresholdBytes?: number;
  /** The most bytes of fetched payloads kept for reuse (default 16 MiB; 0 keeps none). */
  cacheBytes?: number;
}

/** The stable failure codes of {@link ExternalPayloadError}. */
export type ExternalPayloadErrorCode =
  | 'external_payload_not_found'
  | 'external_payload_expired'
  | 'external_payload_unauthorized'
  | 'external_payload_unavailable'
  | 'external_payload_storage_access_denied'
  | 'external_payload_storage_binding_unavailable'
  | 'external_payload_oversized'
  | 'external_payload_unsupported'
  | 'external_payload_integrity_mismatch'
  | 'external_payload_namespace_bytes_exhausted'
  | 'external_payload_namespace_objects_exhausted'
  | 'external_payload_namespace_quota_unavailable'
  | 'external_payload_completion_invalid'
  | 'external_payload_completion_lease_rejected'
  | 'external_payload_completion_conflict'
  | 'external_payload_completion_budget_exhausted'
  | 'external_payload_completion_unsupported'
  | 'invalid_external_payload_receipt'
  | 'payload_too_large';

const TYPED_CODES: ReadonlySet<string> = new Set<ExternalPayloadErrorCode>([
  'external_payload_not_found',
  'external_payload_expired',
  'external_payload_unauthorized',
  'external_payload_unavailable',
  'external_payload_storage_access_denied',
  'external_payload_storage_binding_unavailable',
  'external_payload_oversized',
  'external_payload_unsupported',
  'external_payload_integrity_mismatch',
  'external_payload_namespace_bytes_exhausted',
  'external_payload_namespace_objects_exhausted',
  'external_payload_namespace_quota_unavailable',
  'external_payload_completion_invalid',
  'external_payload_completion_lease_rejected',
  'external_payload_completion_conflict',
  'external_payload_completion_budget_exhausted',
]);

/**
 * An external payload could not be stored, fetched or verified. `code` is
 * the Server's typed outcome (for example `external_payload_not_found`) or
 * the SDK's own refusal (`external_payload_integrity_mismatch` when the
 * fetched bytes do not match their reference, `payload_too_large` when a
 * request cannot fit even with every payload stored by reference).
 */
export class ExternalPayloadError extends Error {
  /** The stable failure code. */
  readonly code: ExternalPayloadErrorCode;
  /** The operation that failed, for example `fetch external payload`. */
  readonly operation: string;
  /** The HTTP status when the Server refused the request, otherwise `null`. */
  readonly status: number | null;
  /** Whether the same request may succeed later. */
  readonly retryable: boolean;
  /** The Server's minimum retry delay in seconds, when it sent one. */
  readonly retryAfterSeconds: number | null;

  constructor(
    operation: string,
    code: ExternalPayloadErrorCode,
    message: string,
    options: { status?: number | null; retryable?: boolean; retryAfterSeconds?: number | null; cause?: unknown } = {},
  ) {
    super(`${operation}: ${code}: ${message}`, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'ExternalPayloadError';
    this.operation = operation;
    this.code = code;
    this.status = options.status ?? null;
    this.retryable = options.retryable ?? false;
    this.retryAfterSeconds = options.retryAfterSeconds ?? null;
  }
}

function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? (value as Record<string, unknown>) : null;
}

/**
 * Whether a wire value is an external payload envelope: an object with
 * exactly `codec` and `external_payload`.
 */
export function isExternalEnvelope(value: unknown): value is ExternalPayloadEnvelope {
  const object = record(value);
  if (object === null || !Object.hasOwn(object, 'external_payload') || !Object.hasOwn(object, 'codec')) {
    return false;
  }
  return Object.keys(object).length === 2;
}

/** Validates a reference: exactly its five fields, the reference schema, an `ep_` id, codec `avro`, a size and a SHA-256. */
export function parseExternalPayloadReference(value: unknown, operation = 'read external payload'): ExternalPayloadReference {
  const fields = record(value);
  const invalid = (): ExternalPayloadError => new ExternalPayloadError(operation, 'external_payload_unsupported', 'the external payload reference is not a valid runtime reference');
  if (fields === null) {
    throw invalid();
  }
  const keys = Object.keys(fields);
  if (keys.length !== 5 || !['schema', 'reference_id', 'codec', 'size_bytes', 'sha256'].every((key) => keys.includes(key))) {
    throw invalid();
  }
  const { schema, reference_id: id, codec, size_bytes: size, sha256 } = fields;
  if (
    schema !== REFERENCE_SCHEMA ||
    typeof id !== 'string' ||
    !REFERENCE_ID.test(id) ||
    codec !== 'avro' ||
    typeof size !== 'number' ||
    !Number.isSafeInteger(size) ||
    size < 0 ||
    typeof sha256 !== 'string' ||
    !SHA256_HEX.test(sha256)
  ) {
    throw invalid();
  }
  return Object.freeze({ schema, reference_id: id, codec, size_bytes: size, sha256: sha256.toLowerCase() });
}

/** The reference of an external envelope, refusing any other codec or a malformed reference. */
function envelopeReference(envelope: ExternalPayloadEnvelope, operation: string): ExternalPayloadReference {
  if (envelope.codec !== 'avro') {
    throw new ExternalPayloadError(operation, 'external_payload_unsupported', `the external payload uses codec ${JSON.stringify(envelope.codec)}; this SDK reads only avro`);
  }
  return parseExternalPayloadReference(envelope.external_payload, operation);
}

interface SubtleDigest {
  digest(algorithm: string, data: Uint8Array<ArrayBuffer>): Promise<ArrayBuffer>;
}

/** The lowercase hex SHA-256 of `bytes`, through Web Crypto. */
export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const subtle = (globalThis as { crypto?: { subtle?: SubtleDigest } }).crypto?.subtle;
  if (subtle === undefined || typeof subtle.digest !== 'function') {
    throw new ExternalPayloadError('hash external payload', 'external_payload_unsupported', 'Web Crypto (crypto.subtle) is not available in this runtime');
  }
  const digest = new Uint8Array(await subtle.digest('SHA-256', bytes as Uint8Array<ArrayBuffer>));
  let hex = '';
  for (const byte of digest) {
    hex += byte.toString(16).padStart(2, '0');
  }
  return hex;
}

interface CompletionContext {
  readonly maxBytes: number;
  readonly maxSlots: number;
}

/** What one discovery read says about external payloads. */
export interface PayloadPolicy {
  /** When it was read (ms since the epoch). */
  readonly read: number;
  /** Whether the advertised fetch route is the one this SDK speaks. */
  readonly fetchable: boolean;
  /** Whether the advertised upload route is the one this SDK speaks. */
  readonly uploadable: boolean;
  /** The completion allowance for a draining refusal, when advertised in the v1 shape. */
  readonly completion: CompletionContext | null;
  /** The largest payload stored by reference. */
  readonly maxBytes: number;
  /** The per-request transfer timeout. */
  readonly timeoutMs: number;
  /** The largest encoded payload kept inline. */
  readonly threshold: number;
  /** The ordinary request body limit, and the per-payload limit. */
  readonly requestBytes: number;
  /** The workflow-task completion body limit. */
  readonly completionBytes: number;
  /** Storage is configured and enabled for the namespace. */
  readonly configured: boolean;
  /** Storage is available for uploads in this namespace. */
  readonly available: boolean;
}

/** The Server's limits, in bytes: of one request and of a workflow task's completion, and of a payload stored by reference if storage is configured. */
export type PayloadLimits = Pick<PayloadPolicy, 'requestBytes' | 'completionBytes' | 'maxBytes' | 'configured'>;

export const DEFAULT_LIMITS: PayloadLimits = { requestBytes: DEFAULT_REQUEST_BYTES, completionBytes: DEFAULT_COMPLETION_BYTES, maxBytes: DEFAULT_REQUEST_BYTES, configured: false };

/** Why the Server takes `envelope` neither inline nor by reference, or null. With `inline`, it takes no reference there. */
export function payloadRefusal(envelope: unknown, { requestBytes, maxBytes, configured }: PayloadLimits, inline = false): string | null {
  const { length } = inlineBlob(envelope) ?? '';
  const most = configured && !inline ? maxBytes : requestBytes;
  const advice = inline ? ', and external storage doesn\'t help here' : configured ? '' : `; ${STORAGE_ADVICE}`;
  return length > most ? `an encoded payload of ${length} bytes is larger than the Server's limit of ${most}${advice}` : null;
}

/** Throws if the Server doesn't take one of the payloads in `slots`. */
function assertSendable(slots: readonly PayloadSlot[], limits: PayloadLimits): void {
  for (const { holder, key, inline } of slots) {
    const refusal = payloadRefusal(holder[key], limits, inline);
    if (refusal !== null) {
      throw new ExternalPayloadError('store external payload', limits.configured && inline !== true ? 'external_payload_oversized' : 'payload_too_large', refusal);
    }
  }
}

function positive(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? value : null;
}

function readTransport(raw: unknown): { fetchable: boolean; uploadable: boolean; completion: CompletionContext | null; maxBytes: number | null; timeoutMs: number | null } {
  const transport = record(raw);
  const none = { fetchable: false, uploadable: false, completion: null, maxBytes: null, timeoutMs: null };
  if (transport === null || transport['schema'] !== TRANSPORT_SCHEMA || transport['reference_schema'] !== REFERENCE_SCHEMA) {
    return none;
  }
  const limits = record(transport['limits']);
  const maxBytes = positive(limits?.['max_payload_bytes']);
  const timeout = positive(limits?.['request_timeout_seconds']);
  if (maxBytes === null || timeout === null || timeout > 86_400) {
    return none;
  }
  const fetch = record(transport['fetch']);
  const upload = record(transport['upload']);
  const fetchable = fetch?.['method'] === 'GET' && fetch['path_template'] === `/api${ROUTE}/{referenceId}` && fetch['content_type'] === CONTENT_TYPE;
  const uploadable = transport['version'] === 1 && upload?.['method'] === 'POST' && upload['path'] === `/api${ROUTE}` && upload['content_type'] === CONTENT_TYPE;
  const context = record(upload?.['completion_context']);
  const contextBytes = positive(context?.['max_bytes_per_lease']);
  const contextSlots = positive(context?.['max_slots_per_lease']);
  const completion =
    context !== null && context['schema'] === COMPLETION_SCHEMA && context['header'] === COMPLETION_HEADER && context['use'] === COMPLETION_USE && contextBytes !== null && contextSlots !== null
      ? { maxBytes: contextBytes, maxSlots: contextSlots }
      : null;
  return { fetchable, uploadable, completion, maxBytes, timeoutMs: timeout * 1000 };
}

/** Reads the external payload policy out of a `GET /api/cluster/info` answer for `namespace`. */
export function payloadPolicy(info: Record<string, unknown>, namespace: string, read: number): PayloadPolicy {
  const limits = record(info['limits']);
  const requestBytes = positive(limits?.['max_payload_bytes']) ?? DEFAULT_REQUEST_BYTES;
  const completionBytes = positive(limits?.['max_workflow_task_completion_bytes']) ?? DEFAULT_COMPLETION_BYTES;
  const current = record(info['namespace']);
  const storage = record(current?.['external_payload_storage']);
  const workerProtocol = record(info['worker_protocol']);
  const capabilities = record(workerProtocol?.['server_capabilities']);
  // The fetch route comes from the worker capability, as Go reads it; the
  // upload route from the namespace policy, which names the storage it uses.
  const capability = readTransport(capabilities?.['runtime_external_payload_transport'] ?? storage?.['transport']);
  const namespaced = readTransport(storage?.['transport']);
  const threshold = positive(storage?.['threshold_bytes']) ?? requestBytes;
  const configured = storage?.['configured'] === true && storage['enabled'] === true;
  const available =
    configured &&
    current?.['exists'] === true &&
    typeof current['name'] === 'string' &&
    current['name'].toLowerCase() === namespace.toLowerCase() &&
    storage?.['status'] === 'available' &&
    storage['version'] === 1 &&
    storage['schema'] === REFERENCE_SCHEMA;
  return Object.freeze({
    read,
    fetchable: capability.fetchable,
    uploadable: namespaced.uploadable,
    completion: namespaced.completion,
    maxBytes: namespaced.maxBytes ?? capability.maxBytes ?? requestBytes,
    timeoutMs: namespaced.timeoutMs ?? capability.timeoutMs ?? 30_000,
    threshold,
    requestBytes,
    completionBytes,
    configured,
    available,
  });
}

/** A payload slot in a request body: `holder[key]` is an envelope. */
export interface PayloadSlot {
  /** The object that holds the envelope. */
  readonly holder: Record<string, unknown>;
  /** The member that holds it. */
  readonly key: string;
  /** The Server takes no reference there. */
  readonly inline?: boolean;
}

/** Whose upload this is: client work, a workflow-task completion, or an activity result under its live claim. */
export type UploadOwner =
  | { readonly kind: 'client' }
  | { readonly kind: 'workflow' }
  | { readonly kind: 'activity'; readonly taskId: string; readonly attemptId: string; readonly leaseOwner: string };

function inlineBlob(value: unknown): string | null {
  const envelope = record(value);
  return envelope !== null && envelope['codec'] === 'avro' && typeof envelope['blob'] === 'string' && envelope['blob'] !== '' && !Object.hasOwn(envelope, 'external_payload')
    ? envelope['blob']
    : null;
}

/** A reference of the same JSON size as the Server's reference to `size` bytes. */
function placeholder(size: number): ExternalPayloadEnvelope {
  return {
    codec: 'avro',
    external_payload: { schema: REFERENCE_SCHEMA, reference_id: `ep_${'0'.repeat(26)}`, codec: 'avro', size_bytes: size, sha256: '0'.repeat(64) },
  };
}

const encoder = new TextEncoder();

/** The UTF-8 length of a well-formed or lone-surrogate string, without encoding it. */
function utf8Length(text: string): number {
  let length = 0;
  for (let index = 0; index < text.length; index++) {
    const code = text.charCodeAt(index);
    if (code < 0x80) {
      length += 1;
    } else if (code < 0x800) {
      length += 2;
    } else if (code >= 0xd800 && code <= 0xdbff && index + 1 < text.length && (text.charCodeAt(index + 1) & 0xfc00) === 0xdc00) {
      length += 4;
      index++;
    } else {
      length += 3;
    }
  }
  return length;
}

function mediaType(headers: Headers): string {
  return (headers.get('content-type') ?? '').split(';')[0]!.trim().toLowerCase();
}

/** Runs `send` under the advertised transfer timeout. */
async function timed<T>(operation: string, ms: number, send: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const controller = new AbortController();
  const timer = setTimeout(() => {
    controller.abort();
  }, ms);
  try {
    return await send(controller.signal);
  } catch (error) {
    if (controller.signal.aborted && error instanceof TransportError && error.code === 'aborted') {
      throw new ExternalPayloadError(operation, 'external_payload_unavailable', `the transfer took longer than ${ms} ms`, { retryable: true, cause: error });
    }
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

/** A Server refusal or a transport failure as an {@link ExternalPayloadError}. */
function transferError(operation: string, error: unknown): unknown {
  if (error instanceof ServerError) {
    return serverTransferError(operation, error);
  }
  if (error instanceof TransportError && error.code !== 'aborted') {
    return new ExternalPayloadError(operation, 'external_payload_unavailable', error.message, { retryable: true, cause: error });
  }
  return error;
}

/** The external payload error code for an HTTP status the Server gave no typed reason with. */
function statusCode(status: number): ExternalPayloadErrorCode {
  switch (status) {
    case 401:
    case 403:
      return 'external_payload_unauthorized';
    case 404:
      return 'external_payload_not_found';
    case 410:
      return 'external_payload_expired';
    case 413:
      return 'external_payload_oversized';
    default:
      return status >= 500 || status === 429 ? 'external_payload_unavailable' : 'external_payload_unsupported';
  }
}

/** A storage driver's Server refusal as an `ExternalPayloadError`, typed by its reason or else its status. */
function serverTransferError(operation: string, error: ServerError): ExternalPayloadError {
  const body = error.body;
  const typed = TYPED_CODES.has(error.reason) ? (error.reason as ExternalPayloadErrorCode) : null;
  const status = error.status;
  const code = typed ?? statusCode(status);
  const retryable = typeof body?.['retryable'] === 'boolean' ? body['retryable'] : status === 503 || status === 429;
  return new ExternalPayloadError(operation, code, typed === null ? `${error.reason}: ${error.message}` : error.message, {
    status,
    retryable,
    retryAfterSeconds: error.retryAfterSeconds,
    cause: error,
  });
}

/** An inline payload that may be stored by reference: its slot, its original value and its blob. */
interface OffloadCandidate {
  readonly slot: PayloadSlot;
  readonly original: unknown;
  readonly blob: string;
}

/**
 * Replaces the largest candidates (sorted largest first) with placeholders:
 * every one over the threshold or the per-payload limit, then more until the
 * body measures at most `bodyLimit`. Returns how many it replaced.
 */
function selectForReference(candidates: readonly OffloadCandidate[], threshold: number, perPayload: number, size: () => number, bodyLimit: number): number {
  let selected = 0;
  const mark = (): void => {
    const candidate = candidates[selected]!;
    candidate.slot.holder[candidate.slot.key] = placeholder(candidate.blob.length);
    selected++;
  };
  while (selected < candidates.length && (candidates[selected]!.blob.length > threshold || candidates[selected]!.blob.length > perPayload)) {
    mark();
  }
  while (size() > bodyLimit) {
    if (selected === candidates.length) {
      throw new ExternalPayloadError('store external payload', 'payload_too_large', `the request is larger than the Server's limit of ${bodyLimit} bytes even with every payload stored by reference`);
    }
    mark();
  }
  return selected;
}

/** A refusal from a namespace whose storage drains: a completion upload may retry it once. */
function draining(error: unknown): boolean {
  if (!(error instanceof ServerError) || error.status !== 503 || error.body === null) {
    return false;
  }
  return error.body['reason'] === 'storage_pressure' && error.body['storage_state'] === 'draining' && error.body['request_admitted'] === false;
}

/** A bounded least-recently-used cache of fetched blobs, by reference id and digest. */
class BlobCache {
  readonly #limit: number;
  readonly #entries = new Map<string, string>();
  #bytes = 0;

  constructor(limit: number) {
    this.#limit = limit;
  }

  get(key: string): string | undefined {
    const blob = this.#entries.get(key);
    if (blob !== undefined) {
      this.#entries.delete(key);
      this.#entries.set(key, blob);
    }
    return blob;
  }

  set(key: string, blob: string): void {
    if (blob.length > this.#limit || this.#entries.has(key)) {
      return;
    }
    this.#entries.set(key, blob);
    this.#bytes += blob.length;
    for (const [oldest, value] of this.#entries) {
      if (this.#bytes <= this.#limit) {
        break;
      }
      this.#entries.delete(oldest);
      this.#bytes -= value.length;
    }
  }
}

/** Runs `run` over `items`, at most `limit` at a time, and throws the first failure after every call has settled. */
async function eachLimited<T>(items: readonly T[], limit: number, run: (item: T) => Promise<void>): Promise<void> {
  let next = 0;
  let failed = false;
  let failure: unknown;
  const lane = async (): Promise<void> => {
    while (!failed && next < items.length) {
      const item = items[next++]!;
      try {
        await run(item);
      } catch (error) {
        if (!failed) {
          failed = true;
          failure = error;
        }
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, lane));
  if (failed) {
    throw failure;
  }
}

/**
 * Reads and writes external payloads for one transport: discovery, fetch
 * with verification and a bounded cache, and offloading of large inline
 * payloads. The client and the worker each hold one.
 */
export class ExternalPayloads {
  readonly #transport: HttpTransport;
  readonly #threshold: number | undefined;
  readonly #cache: BlobCache;
  readonly #inflight = new Map<string, Promise<string>>();
  readonly #now: () => number;
  #policy: PayloadPolicy | null = null;
  #discovering: Promise<PayloadPolicy> | null = null;

  constructor(transport: HttpTransport, options: ExternalPayloadOptions = {}, now: () => number = Date.now) {
    if (options.thresholdBytes !== undefined && (!Number.isSafeInteger(options.thresholdBytes) || options.thresholdBytes < 0)) {
      throw new TypeError('externalPayloads.thresholdBytes must be a non-negative integer');
    }
    if (options.cacheBytes !== undefined && (!Number.isSafeInteger(options.cacheBytes) || options.cacheBytes < 0)) {
      throw new TypeError('externalPayloads.cacheBytes must be a non-negative integer');
    }
    this.#transport = transport;
    this.#threshold = options.thresholdBytes;
    this.#cache = new BlobCache(options.cacheBytes ?? DEFAULT_CACHE_BYTES);
    this.#now = now;
  }

  /** The limits of the policy that was read last, or the Server's defaults before that. */
  get limits(): PayloadLimits {
    return this.#policy ?? DEFAULT_LIMITS;
  }

  /** Takes the policy from an answer of `GET /api/cluster/info` that was read for something else. */
  learn(info: Record<string, unknown>): PayloadPolicy {
    this.#policy = payloadPolicy(info, this.#transport.namespace, this.#now());
    return this.#policy;
  }

  /** The Server's external payload policy, read at most once a minute. */
  async policy(): Promise<PayloadPolicy> {
    const now = this.#now();
    const cached = this.#policy;
    if (cached !== null && now >= cached.read && now - cached.read < POLICY_TTL_MS) {
      return cached;
    }
    this.#discovering ??= (async () => {
      try {
        return this.learn(await this.#transport.request<Record<string, unknown>>('discover external payload storage', '/cluster/info', { plane: 'control', timeoutMs: DISCOVERY_TIMEOUT_MS }));
      } finally {
        this.#discovering = null;
      }
    })();
    return this.#discovering;
  }

  /** Why the Server takes `envelope` neither inline nor by reference, or null. It asks for the policy again only before it refuses. */
  async refusal(envelope: unknown): Promise<string | null> {
    return payloadRefusal(envelope, this.limits) === null ? null : payloadRefusal(envelope, await this.policy());
  }

  /** Throws if the Server doesn't take one of the payloads in `slots`. It asks for the policy again only before that. */
  async check(slots: readonly PayloadSlot[]): Promise<void> {
    if (slots.some(({ holder, key, inline }) => payloadRefusal(holder[key], this.limits, inline) !== null)) {
      assertSendable(slots, await this.policy());
    }
  }

  /**
   * Returns `value` with every external payload envelope inside it replaced
   * by the inline envelope it stands for, after fetching and verifying the
   * bytes. Nested envelopes are replaced in place; an envelope passed as
   * `value` itself is returned replaced.
   */
  async resolve<T>(value: T): Promise<T> {
    if (isExternalEnvelope(value)) {
      const blob = await this.fetchBlob(envelopeReference(value, 'read external payload'));
      return { codec: 'avro', blob } as T;
    }
    const found: Array<{ holder: Record<string, unknown> | unknown[]; key: string | number; reference: ExternalPayloadReference }> = [];
    const seen = new WeakSet<object>();
    const stack: unknown[] = [value];
    while (stack.length > 0) {
      const node = stack.pop();
      if (node === null || typeof node !== 'object' || seen.has(node)) {
        continue;
      }
      seen.add(node);
      const visit = (holder: Record<string, unknown> | unknown[], key: string | number, child: unknown): void => {
        if (isExternalEnvelope(child)) {
          found.push({ holder, key, reference: envelopeReference(child, 'read external payload') });
        } else if (child !== null && typeof child === 'object') {
          stack.push(child);
        }
      };
      if (Array.isArray(node)) {
        node.forEach((child, index) => {
          visit(node, index, child);
        });
      } else {
        const object = node as Record<string, unknown>;
        for (const key of Object.keys(object)) {
          visit(object, key, object[key]);
        }
      }
    }
    if (found.length === 0) {
      return value;
    }
    const unique = new Map<string, ExternalPayloadReference>();
    for (const entry of found) {
      unique.set(`${entry.reference.reference_id}:${entry.reference.sha256}`, entry.reference);
    }
    const blobs = new Map<string, string>();
    await eachLimited([...unique], FETCH_CONCURRENCY, async ([key, reference]) => {
      blobs.set(key, await this.fetchBlob(reference));
    });
    for (const entry of found) {
      const blob = blobs.get(`${entry.reference.reference_id}:${entry.reference.sha256}`)!;
      (entry.holder as Record<string | number, unknown>)[entry.key] = { codec: 'avro', blob };
    }
    return value;
  }

  /** Fetches the stored bytes of one reference and verifies their size and SHA-256 before returning them as a blob. */
  async fetchBlob(reference: ExternalPayloadReference): Promise<string> {
    const key = `${reference.reference_id}:${reference.sha256}`;
    const cached = this.#cache.get(key);
    if (cached !== undefined) {
      return cached;
    }
    let pending = this.#inflight.get(key);
    if (pending === undefined) {
      pending = this.#fetch(reference).finally(() => {
        this.#inflight.delete(key);
      });
      this.#inflight.set(key, pending);
    }
    return pending;
  }

  async #fetch(reference: ExternalPayloadReference): Promise<string> {
    const operation = 'fetch external payload';
    const policy = await this.policy();
    if (!policy.fetchable) {
      throw new ExternalPayloadError(operation, 'external_payload_unsupported', 'the Server advertises no external payload fetch route this SDK speaks');
    }
    if (reference.size_bytes > policy.maxBytes) {
      throw new ExternalPayloadError(operation, 'external_payload_oversized', `the reference names ${reference.size_bytes} bytes; the Server's limit is ${policy.maxBytes}`);
    }
    const size = String(reference.size_bytes);
    let answer;
    try {
      answer = await timed(operation, policy.timeoutMs, (signal) =>
        this.#transport.exchange(operation, `${ROUTE}/${reference.reference_id}`, {
          method: 'GET',
          headers: { Accept: CONTENT_TYPE, [CODEC_HEADER]: 'avro', [SIZE_HEADER]: size, [DIGEST_HEADER]: reference.sha256 },
          maxResponseBytes: reference.size_bytes,
          signal,
        }),
      );
    } catch (error) {
      if (error instanceof TransportError && error.code === 'response_too_large') {
        throw new ExternalPayloadError(operation, 'external_payload_integrity_mismatch', 'the Server sent more bytes than the reference names', { cause: error });
      }
      throw transferError(operation, error);
    }
    const mismatch = (detail: string): ExternalPayloadError => new ExternalPayloadError(operation, 'external_payload_integrity_mismatch', detail);
    const length = answer.headers.get('content-length');
    if (
      answer.status !== 200 ||
      mediaType(answer.headers) !== CONTENT_TYPE ||
      answer.headers.get(CODEC_HEADER) !== 'avro' ||
      answer.headers.get(SIZE_HEADER) !== size ||
      (answer.headers.get(DIGEST_HEADER) ?? '').toLowerCase() !== reference.sha256 ||
      (length !== null && length !== size)
    ) {
      throw mismatch('the Server answered with metadata that does not match the reference');
    }
    if (answer.body.byteLength !== reference.size_bytes || (await sha256Hex(answer.body)) !== reference.sha256) {
      throw mismatch('the fetched bytes do not match the reference size and SHA-256');
    }
    let blob: string;
    try {
      blob = new TextDecoder('utf-8', { fatal: true }).decode(answer.body);
    } catch (error) {
      throw new ExternalPayloadError(operation, 'external_payload_unsupported', 'the stored bytes are not a base64 Avro payload', { cause: error });
    }
    this.#cache.set(`${reference.reference_id}:${reference.sha256}`, blob);
    return blob;
  }

  /**
   * Stores the inline payloads in `slots` that the policy keeps by
   * reference, and puts each reference in its slot. `body` is the whole
   * request, measured as JSON. `limit` picks the body limit: the ordinary
   * request limit, or the workflow-task completion limit. It follows the
   * Go, PHP and Rust SDKs:
   *
   * 0. In a namespace without storage nothing is stored, and what is over a
   *    limit is refused (`payload_too_large`). If the policy can't be read,
   *    only a payload over 2 MiB fails.
   * 1. A payload larger than the storage maximum is refused
   *    (`external_payload_oversized`), and one that has to stay inline above
   *    the per-payload request limit (`payload_too_large`).
   * 2. Every payload larger than the threshold, or than the per-payload
   *    request limit, is stored.
   * 3. While the body is over its limit, the largest remaining payload is
   *    stored too; if none is left, `payload_too_large`.
   * 4. If the storage isn't available, an upload fails, or the uploads take
   *    more than 5 seconds, everything goes inline if it fits. Otherwise the
   *    request fails.
   *
   * Nothing is uploaded until the plan fits. On failure every slot keeps its
   * inline envelope.
   */
  async offload(body: unknown, slots: readonly PayloadSlot[], limit: 'request' | 'completion', owner: UploadOwner): Promise<void> {
    const operation = 'store external payload';
    const payloads = slots
      .map((slot) => ({ slot, original: slot.holder[slot.key], blob: inlineBlob(slot.holder[slot.key]) }))
      .filter((candidate): candidate is OffloadCandidate => candidate.blob !== null)
      .sort((left, right) => right.blob.length - left.blob.length);
    if (payloads.length === 0) {
      return;
    }
    let policy: PayloadPolicy;
    try {
      policy = await this.policy();
    } catch (error) {
      if (payloads[0]!.blob.length <= DEFAULT_REQUEST_BYTES) {
        return; // it fits inline, so the request doesn't depend on the policy
      }
      throw error;
    }
    assertSendable(payloads.map(({ slot }) => slot), policy);
    const bodyLimit = limit === 'completion' ? policy.completionBytes : policy.requestBytes;
    const size = (): number => utf8Length(JSON.stringify(body));
    if (!policy.configured) {
      if (size() > bodyLimit) {
        throw new ExternalPayloadError(operation, 'payload_too_large', `the request of ${size()} bytes is larger than the Server's limit of ${bodyLimit}; ${STORAGE_ADVICE}`);
      }
      return;
    }
    const candidates = payloads.filter(({ slot }) => slot.inline !== true);
    const fits = candidates.every(({ blob }) => blob.length <= policy.requestBytes) && size() <= bodyLimit;
    try {
      const selected = selectForReference(candidates, this.#threshold ?? policy.threshold, policy.requestBytes, size, bodyLimit);
      if (selected === 0) {
        return;
      }
      if (!policy.available || !policy.uploadable) {
        throw new ExternalPayloadError(operation, 'external_payload_unavailable', 'a payload must be stored by reference, but the external payload storage of the namespace is not available', { retryable: true });
      }
      await this.#storeByReference(candidates.slice(0, selected), owner, fits ? performance.now() + OPTIONAL_STORE_MS : Infinity);
    } catch (error) {
      for (const candidate of candidates) {
        candidate.slot.holder[candidate.slot.key] = candidate.original;
      }
      if (!fits) {
        throw error;
      }
    }
  }

  /** Uploads each selected blob once and puts its reference in every slot that holds it. */
  async #storeByReference(selected: readonly OffloadCandidate[], owner: UploadOwner, ends: number): Promise<void> {
    const uploaded = new Map<string, unknown>();
    for (const candidate of selected) {
      let reference = uploaded.get(candidate.blob);
      if (reference === undefined) {
        reference = await this.upload(candidate.blob, owner, ends);
        uploaded.set(candidate.blob, reference);
      }
      candidate.slot.holder[candidate.slot.key] = { codec: 'avro', external_payload: reference };
    }
  }

  /**
   * Uploads one encoded blob and returns the Server's reference, checked
   * against the bytes sent. An activity result whose upload meets a draining
   * refusal is retried once with the advertised completion context, bound to
   * its live claim. Native admits that retry for an activity result only, so
   * a workflow-task upload that meets it is refused with
   * `external_payload_completion_unsupported`.
   */
  async upload(blob: string, owner: UploadOwner, ends = Infinity): Promise<ExternalPayloadReference> {
    const operation = 'upload external payload';
    const policy = await this.policy();
    if (!policy.uploadable) {
      throw new ExternalPayloadError(operation, 'external_payload_unsupported', 'the Server advertises no external payload upload route this SDK speaks');
    }
    if (blob === '' || blob.length > policy.maxBytes) {
      throw new ExternalPayloadError(operation, 'external_payload_oversized', `an encoded payload of ${blob.length} bytes cannot be stored`);
    }
    try {
      return await this.#upload(policy, blob, null, ends);
    } catch (error) {
      if (!draining(error)) {
        throw transferError(operation, error);
      }
      if (owner.kind === 'workflow') {
        throw new ExternalPayloadError(
          operation,
          'external_payload_completion_unsupported',
          'the namespace storage is draining, and Native admits a completion upload only for an activity result; the workflow task is retried later',
          { status: 503, retryable: true, cause: error },
        );
      }
      const completion = policy.completion;
      if (owner.kind !== 'activity' || completion === null || completion.maxSlots < 1 || completion.maxBytes < blob.length) {
        throw transferError(operation, error);
      }
      if (owner.taskId === '' || owner.attemptId === '' || owner.leaseOwner === '') {
        throw new ExternalPayloadError(operation, 'external_payload_completion_invalid', 'the activity claim has no task, attempt or lease owner');
      }
      const header = JSON.stringify({
        schema: COMPLETION_SCHEMA,
        kind: 'activity',
        task_id: owner.taskId,
        attempt: owner.attemptId,
        lease_owner: owner.leaseOwner,
        operation: 'complete',
        slot: ['result'],
      });
      if (encoder.encode(header).byteLength > MAX_COMPLETION_HEADER_BYTES) {
        throw new ExternalPayloadError(operation, 'external_payload_completion_invalid', 'the completion context is larger than 4,096 bytes');
      }
      try {
        return await this.#upload(policy, blob, header, ends);
      } catch (retryError) {
        throw transferError(operation, retryError);
      }
    }
  }

  async #upload(policy: PayloadPolicy, blob: string, completion: string | null, ends: number): Promise<ExternalPayloadReference> {
    const operation = 'upload external payload';
    const bytes = encoder.encode(blob);
    const digest = await sha256Hex(bytes);
    const headers: Record<string, string> = {
      Accept: 'application/json',
      'Content-Type': CONTENT_TYPE,
      [CODEC_HEADER]: 'avro',
      [SIZE_HEADER]: String(bytes.byteLength),
      [DIGEST_HEADER]: digest,
    };
    if (completion !== null) {
      headers[COMPLETION_HEADER] = completion;
    }
    const answer = await timed(operation, Math.max(0, Math.min(policy.timeoutMs, ends - performance.now())), (signal) =>
      this.#transport.exchange(operation, ROUTE, { method: 'POST', headers, body: bytes, maxResponseBytes: MAX_RECEIPT_BYTES, signal }),
    );
    const invalid = (detail: string): ExternalPayloadError => new ExternalPayloadError(operation, 'invalid_external_payload_receipt', detail, { status: answer.status });
    if (answer.status !== 201 || mediaType(answer.headers) !== 'application/json') {
      throw invalid('the Server did not answer the upload with a JSON receipt');
    }
    let receipt: Record<string, unknown> | null;
    try {
      receipt = record(JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(answer.body)));
    } catch {
      receipt = null;
    }
    if (receipt === null || receipt['schema'] !== UPLOAD_SCHEMA || receipt['transport_version'] !== 1) {
      throw invalid('the upload receipt has an unknown schema');
    }
    let reference: ExternalPayloadReference;
    try {
      reference = parseExternalPayloadReference(receipt['reference'], operation);
    } catch {
      throw invalid('the upload receipt holds no valid reference');
    }
    if (reference.size_bytes !== bytes.byteLength || reference.sha256 !== digest) {
      throw new ExternalPayloadError(operation, 'external_payload_integrity_mismatch', 'the Server stored bytes other than the ones sent', { status: answer.status });
    }
    return reference;
  }
}
