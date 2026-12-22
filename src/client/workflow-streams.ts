// The client side of workflow streams: read a run's output while it is
// written, and append to a stream from outside the workflow.

import { streamAppendFields, streamCloseFields, streamItems, streamName, type WorkflowStreamAppendOptions, type WorkflowStreamCloseOptions, type WorkflowStreamItemInput } from '../streams.ts';
import { segment, ServerError, TransportError } from '../transport/http.ts';
import { Patience, RESULT_READ_TIMEOUT_MS, wait } from './away.ts';
import type { Client, WorkflowHandle } from './client.ts';

const MAX_APPEND_ITEMS = 500;
const MAX_READ_ITEMS = 500;
const MAX_WAIT_SECONDS = 60;
/** How long the iterator's reads wait for new items. */
const ITERATOR_WAIT_SECONDS = 10;
/** The waits between two looks for a stream that hasn't begun. */
const FIRST_PAUSE_MS = 100;
const LONGEST_PAUSE_MS = 1_000;
/** What an answer may take beyond the time the Server waits. */
const ANSWER_MARGIN_MS = 10_000;

/** A workflow stream's state. */
export interface WorkflowStreamDescription {
  /** The stream's name. */
  readonly name: string;
  /** `open` takes appends. `closed` ended normally, `errored` with an error reason. */
  readonly status: 'open' | 'closed' | 'errored';
  /** Whether the stream has ended. */
  readonly isTerminal: boolean;
  /** The offset of the newest item, -1 before the first. */
  readonly lastOffset: number;
  /** How many items were appended. */
  readonly totalItems: number;
  /** How many items no reader has reached yet, as far as the Server knows. */
  readonly pendingItems: number;
  /** Why the stream failed, or null. */
  readonly errorReason: string | null;
  /** When the stream was opened, as an ISO 8601 time. */
  readonly openedAt: string | null;
  /** When the newest item was appended. */
  readonly lastAppendedAt: string | null;
  /** When the stream ended. */
  readonly closedAt: string | null;
  /** How long the ended stream can be read, in seconds; null while it's open. */
  readonly retentionSeconds: number | null;
  /** The Server's whole answer. */
  readonly raw: Record<string, unknown>;
}

/** One item of a workflow stream. */
export interface WorkflowStreamItem<Payload = unknown> {
  /** The item's position, from 0. */
  readonly offset: number;
  /** The decoded value; null for an item that has a {@link payloadReference}. */
  readonly payload: Payload;
  /** Where the writer stored the value, when it isn't in the item, or null. The SDK doesn't fetch it: read it with the writer's storage. */
  readonly payloadReference: string | null;
  /** The item's tag, or null. */
  readonly itemType: string | null;
  /** The payload's description, or null. */
  readonly contentType: string | null;
  /** The key that makes a repeated append land once, or null. */
  readonly idempotencyKey: string | null;
  /** Who wrote the item: `workflow_command` for workflow code, `external` for a client of this SDK. */
  readonly origin: string | null;
  /** When the item was written, as an ISO 8601 time. */
  readonly emittedAt: string | null;
}

/** One read of a workflow stream. */
export interface WorkflowStreamPage<Payload = unknown> {
  /** The stream's state at the read. */
  readonly stream: WorkflowStreamDescription;
  /** The items, in order. */
  readonly items: readonly WorkflowStreamItem<Payload>[];
  /** Where the next read starts. Store it once the items' effects are stored. */
  readonly nextOffset: number;
  /** Whether the stream has ended and this read reached its end. */
  readonly isLast: boolean;
}

/** Options for {@link WorkflowStreamHandle.read}. */
export interface WorkflowStreamReadOptions {
  /** The first offset to read (default 0). */
  from?: number;
  /** The most items to return, 1 to 500 (default 100). */
  maxItems?: number;
  /** How long to wait for an item when there is none yet, in whole seconds up to 60 (default 0). */
  waitSeconds?: number;
  /** Aborts the read. */
  signal?: AbortSignal;
}

/** An item a client appends. */
export interface WorkflowStreamAppendItem extends WorkflowStreamItemInput {
  /** Repeating an append with the same key keeps the item's first offset. Set it, so that a retry doesn't write the item twice. */
  idempotencyKey?: string;
}

/** Where the items of an append landed. */
export interface WorkflowStreamAppendResult {
  /** The stream's state after the append. */
  readonly stream: WorkflowStreamDescription;
  /** The offset of each item, in the order given. */
  readonly offsets: readonly number[];
  /** How many items were new. */
  readonly accepted: number;
  /** How many items the stream already had under their key. */
  readonly deduped: number;
}

const text = (value: unknown): string | null => (typeof value === 'string' && value !== '' ? value : null);
const object = (value: unknown): Record<string, unknown> | null => (value !== null && typeof value === 'object' ? (value as Record<string, unknown>) : null);
const whole = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value);

function describeStream(operation: string, value: unknown): WorkflowStreamDescription {
  const raw = object(value);
  const status = raw?.['status'];
  const lastOffset = raw?.['last_offset'];
  if (raw === null || (status !== 'open' && status !== 'closed' && status !== 'errored') || !whole(lastOffset)) {
    throw new TransportError(operation, 'invalid_response', 'the answer describes no workflow stream');
  }
  return Object.freeze({
    name: String(raw['stream_name'] ?? ''),
    status,
    isTerminal: status !== 'open',
    lastOffset,
    totalItems: Number(raw['total_items'] ?? 0),
    pendingItems: Number(raw['pending_items'] ?? 0),
    errorReason: text(raw['error_reason']),
    openedAt: text(raw['opened_at']),
    lastAppendedAt: text(raw['last_appended_at']),
    closedAt: text(raw['closed_at']),
    retentionSeconds: whole(raw['retention_seconds']) ? raw['retention_seconds'] : null,
    raw,
  });
}

/**
 * One stream of one run, from {@link WorkflowHandle.workflowStream}. Delivery
 * is at least once: a reader that stops before it stored its offset reads the
 * last items again.
 */
export class WorkflowStreamHandle {
  /** The stream's name. */
  readonly name: string;
  readonly #client: Client;
  readonly #workflowId: string;
  #runId: string | null;

  /** @internal */
  constructor(handle: WorkflowHandle, name: string) {
    this.name = streamName(name);
    this.#client = handle.client;
    this.#workflowId = handle.workflowId;
    this.#runId = handle.runId;
  }

  /** The stream belongs to one run: without a run ID in the handle, the one that is current at the first request. */
  async #path(suffix: string, signal?: AbortSignal): Promise<string> {
    this.#runId ??= (await this.#client.handle(this.#workflowId).describe(signal)).runId;
    return `${streamsPath(this.#workflowId, this.#runId)}/${segment(this.name)}${suffix}`;
  }

  async #post(operation: string, suffix: string, body: Record<string, unknown>, signal?: AbortSignal): Promise<Record<string, unknown>> {
    return await this.#client.transport.request<Record<string, unknown>>(operation, await this.#path(suffix, signal), { plane: 'control', body, ...(signal === undefined ? {} : { signal }) });
  }

  /** Describes the stream: its state, newest offset and backlog. A stream that nothing was appended to answers 404 `stream_not_found`. */
  async describe(signal?: AbortSignal): Promise<WorkflowStreamDescription> {
    const operation = 'describe workflow stream';
    const answer = await this.#client.transport.request<Record<string, unknown>>(operation, await this.#path('', signal), { plane: 'control', ...(signal === undefined ? {} : { signal }) });
    return describeStream(operation, answer['stream']);
  }

  /** Reads one page of items from an offset, and with `waitSeconds` waits for the first one. */
  async read<Payload = unknown>(options: WorkflowStreamReadOptions = {}): Promise<WorkflowStreamPage<Payload>> {
    const { from = 0, maxItems = 100, waitSeconds = 0, signal } = options;
    if (!whole(from) || from < 0 || !whole(maxItems) || maxItems < 1 || maxItems > MAX_READ_ITEMS || !whole(waitSeconds) || waitSeconds < 0 || waitSeconds > MAX_WAIT_SECONDS) {
      throw new TypeError(`a workflow stream read takes from (0 or more), maxItems (1 to ${MAX_READ_ITEMS}) and waitSeconds (0 to ${MAX_WAIT_SECONDS}) as whole numbers`);
    }
    const operation = 'read workflow stream';
    const answer = await this.#client.transport.request<Record<string, unknown>>(operation, await this.#path('/items', signal), {
      plane: 'control',
      query: { from, max_items: maxItems, wait_seconds: waitSeconds },
      timeoutMs: waitSeconds * 1000 + ANSWER_MARGIN_MS,
      ...(signal === undefined ? {} : { signal }),
    });
    const { items, next_offset: nextOffset } = answer;
    if (!Array.isArray(items) || !whole(nextOffset)) {
      throw new TransportError(operation, 'invalid_response', 'the answer has no items or no next offset');
    }
    const read: WorkflowStreamItem<Payload>[] = [];
    for (const item of items as Record<string, unknown>[]) {
      // Python writes the reference into the envelope, the others beside it.
      const stored = object(object(item['payload'])?.['external_storage']);
      const payloadReference = text(item['payload_reference']) ?? text(stored?.['uri']);
      read.push({
        offset: Number(item['offset']),
        payload: (stored === null ? await this.#client.read(item['payload'] ?? null) : null) as Payload,
        payloadReference,
        itemType: text(item['item_type']),
        contentType: text(item['content_type']),
        idempotencyKey: text(item['idempotency_key']),
        origin: text(item['origin']),
        emittedAt: text(item['emitted_at']),
      });
    }
    return { stream: describeStream(operation, answer['stream']), items: read, nextOffset, isLast: answer['terminal'] === true };
  }

  /**
   * Every item from an offset on, until the stream ends. It waits for the
   * stream to begin and for new items, also while the Server is away for up to
   * 5 minutes. It ends too when the run closed without ending the stream. A run
   * that closed without beginning it answers 404 `stream_not_found`. To go on after a restart, start `from` the
   * offset after the last item whose effect is stored.
   */
  async *items<Payload = unknown>(options: Pick<WorkflowStreamReadOptions, 'from' | 'maxItems' | 'signal'> = {}): AsyncGenerator<WorkflowStreamItem<Payload>, void, undefined> {
    const { signal } = options;
    const patience = new Patience(this.#client.logger, this.#workflowId, false, (ms) => wait(ms, signal));
    let from = options.from ?? 0;
    let runClosed = false;
    let begun = false;
    for (let pause = FIRST_PAUSE_MS; ; ) {
      const start = from;
      const page = await patience.ask(() => this.#page<Payload>({ ...options, from: start, waitSeconds: runClosed ? 0 : ITERATOR_WAIT_SECONDS }, !begun && !runClosed));
      if (page !== null) {
        begun = true;
        yield* page.items;
        from = page.nextOffset;
        if (page.isLast) {
          return;
        }
        if (page.items.length > 0) {
          continue;
        }
      }
      // Nothing new. After the run's end one more read finds what it wrote last.
      if (runClosed) {
        return;
      }
      runClosed = await patience.ask(() => this.#runClosed(signal));
      if (page === null && !runClosed) {
        await wait(pause, signal);
        pause = Math.min(pause * 1.5, LONGEST_PAUSE_MS);
      }
    }
  }

  async #runClosed(signal: AbortSignal | undefined): Promise<boolean> {
    const path = `/workflows/${segment(this.#workflowId)}/runs/${segment(this.#runId as string)}`;
    const run = await this.#client.transport.request<Record<string, unknown>>('describe workflow', path, { plane: 'control', timeoutMs: RESULT_READ_TIMEOUT_MS, ...(signal === undefined ? {} : { signal }) });
    return run['is_terminal'] === true;
  }

  /** One page, or null when the stream may still begin and hasn't. */
  async #page<Payload>(options: WorkflowStreamReadOptions, mayBegin: boolean): Promise<WorkflowStreamPage<Payload> | null> {
    try {
      return await this.read<Payload>(options);
    } catch (error) {
      if (mayBegin && error instanceof ServerError && error.reason === 'stream_not_found') {
        return null;
      }
      throw error;
    }
  }

  /**
   * Appends items from outside the workflow, all or none, and opens the stream
   * if it's new. A stream that has ended answers 409 `stream_closed` or
   * `stream_errored`, and one over `maxPendingItems` 429 `stream_full`.
   */
  async append(items: readonly WorkflowStreamAppendItem[], options: WorkflowStreamAppendOptions & { signal?: AbortSignal } = {}): Promise<WorkflowStreamAppendResult> {
    const wire = streamItems(items, MAX_APPEND_ITEMS);
    for (const [index, item] of items.entries()) {
      Object.assign(wire[index] as object, { origin: 'external' }, item.idempotencyKey === undefined ? {} : { idempotency_key: item.idempotencyKey });
    }
    const operation = 'append to workflow stream';
    const answer = await this.#post(operation, '/items', { items: wire, ...streamAppendFields(options) }, options.signal);
    const offsets = answer['accepted_offsets'];
    if (!Array.isArray(offsets) || !offsets.every(whole)) {
      throw new TransportError(operation, 'invalid_response', 'the answer has no offsets');
    }
    return { stream: describeStream(operation, answer['stream']), offsets, accepted: Number(answer['accepted'] ?? 0), deduped: Number(answer['deduped'] ?? 0) };
  }

  /** Ends the stream normally. Its items can be read until the retention is over. */
  async close(options: WorkflowStreamCloseOptions & { signal?: AbortSignal } = {}): Promise<WorkflowStreamDescription> {
    return await this.#finish(streamCloseFields(options), options.signal);
  }

  /** Ends the stream with an error reason that readers see, at most 191 bytes. */
  async fail(reason: string, options: WorkflowStreamCloseOptions & { signal?: AbortSignal } = {}): Promise<WorkflowStreamDescription> {
    return await this.#finish(streamCloseFields(options, reason), options.signal);
  }

  async #finish(body: Record<string, unknown>, signal?: AbortSignal): Promise<WorkflowStreamDescription> {
    const operation = 'close workflow stream';
    return describeStream(operation, (await this.#post(operation, '/close', body, signal))['stream']);
  }
}

function streamsPath(workflowId: string, runId: string): string {
  return `/workflows/${segment(workflowId)}/runs/${segment(runId)}/streams`;
}

/** Lists the streams of a run. */
export async function listStreams(client: Client, workflowId: string, runId: string, signal?: AbortSignal): Promise<WorkflowStreamDescription[]> {
  const operation = 'list workflow streams';
  const { streams } = await client.transport.request<Record<string, unknown>>(operation, streamsPath(workflowId, runId), { plane: 'control', ...(signal === undefined ? {} : { signal }) });
  if (!Array.isArray(streams)) {
    throw new TransportError(operation, 'invalid_response', 'the answer has no list of streams');
  }
  return streams.map((stream) => describeStream(operation, stream));
}
