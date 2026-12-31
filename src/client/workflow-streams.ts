// The client side of workflow streams: read a run's output while it is
// written, and append to a stream from outside the workflow.

import { encodeStreamItem, streamAppendFields, streamCloseFields, streamItems, streamName, type WorkflowStreamAppendOptions, type WorkflowStreamCloseOptions, type WorkflowStreamItemInput } from '../streams.ts';
import { segment, ServerError, TransportError } from '../transport/http.ts';
import { Patience, wait } from './away.ts';
import type { Client, WorkflowHandle } from './client.ts';

const MAX_APPEND_ITEMS = 500;
const MAX_READ_ITEMS = 500;
const MAX_WAIT_SECONDS = 60;
/** How long the iterator's reads wait for new items, and so how soon it notices that the run closed. */
const ITERATOR_WAIT_SECONDS = 2;
/** When the iterator looks whether the run has streams under other names, counted from its start. */
const NAME_CHECKS_MS = [5_000, 30_000];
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

/** The writer ended a workflow stream with an error: what was read is not the whole output. */
export class WorkflowStreamFailedError extends Error {
  /** The workflow id. */
  readonly workflowId: string;
  /** The run the stream belongs to. */
  readonly runId: string;
  /** The stream's name. */
  readonly streamName: string;
  /** The reason the writer gave. */
  readonly reason: string;

  constructor(workflowId: string, runId: string, streamName: string, reason: string) {
    super(`the stream ${JSON.stringify(streamName)} of workflow ${JSON.stringify(workflowId)} failed: ${reason}`);
    this.name = 'WorkflowStreamFailedError';
    this.workflowId = workflowId;
    this.runId = runId;
    this.streamName = streamName;
    this.reason = reason;
  }
}

/** One item of a workflow stream. */
export interface WorkflowStreamItem<Payload = unknown> {
  /** The run that has the item. */
  readonly runId: string;
  /** The item's position in its run's stream, from 0. */
  readonly offset: number;
  /** The decoded value. It is null, whatever `Payload` says, for an item that has a {@link payloadReference}, which this SDK never writes. */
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

/** Options for {@link WorkflowStreamHandle.items}. */
export interface WorkflowStreamItemsOptions extends Pick<WorkflowStreamReadOptions, 'from' | 'maxItems' | 'signal'> {
  /** Goes on with the stream of the next run when the run continues as new with its stream open (default true). */
  followContinueAsNew?: boolean;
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
  readonly #handle: WorkflowHandle;
  readonly #client: Client;
  readonly #workflowId: string;
  #runId: string | null;

  /** @internal */
  constructor(handle: WorkflowHandle, name: string) {
    this.name = streamName(name);
    this.#handle = handle;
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
        runId: this.#runId as string,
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
   * 5 minutes.
   *
   * It returns when the whole output was read: the stream was closed, or the
   * run completed. Otherwise it throws after the last item: a
   * {@link WorkflowStreamFailedError} for a stream that the writer failed, and
   * for a run that failed or was cancelled with the stream open, the error that
   * `handle.result()` throws.
   *
   * When a run continues as new and left its stream open, the items of the next
   * run's stream follow, unless `followContinueAsNew` is false. Offsets start at
   * 0 in every run. So to go on after a restart, store the `runId` and `offset`
   * of the last item with its effect, and read on with
   * `client.handle(workflowId, runId).workflowStream(name).items({ from: offset + 1 })`.
   */
  async *items<Payload = unknown>(options: WorkflowStreamItemsOptions = {}): AsyncGenerator<WorkflowStreamItem<Payload>, void, undefined> {
    const { followContinueAsNew = true, ...reads } = options;
    const runOptions = { followContinueAsNew, ...(options.signal === undefined ? {} : { signal: options.signal }) };
    const patience = new Patience(this.#client.logger, this.#workflowId, false, (ms) => wait(ms, options.signal));
    // Reads one run after the other, and leaves this handle at its own.
    let stream = new WorkflowStreamHandle(this.#handle, this.name);
    stream.#runId = this.#runId;
    let from = options.from ?? 0;
    let end: { next: string | null; error: Error | null } | null = null;
    let begun = false; // in this run
    let everBegun = false;
    const checks = NAME_CHECKS_MS.map((ms) => Date.now() + ms);
    for (let pause = FIRST_PAUSE_MS; ; ) {
      const [reader, start, waitSeconds] = [stream, from, end === null ? ITERATOR_WAIT_SECONDS : 0];
      // A run may have no such stream yet, or none at all if there is something else to report than that.
      const mayLack: boolean = !begun && (everBegun || end === null || end.next !== null || end.error !== null);
      const page: WorkflowStreamPage<Payload> | null = await patience.ask(() => reader.#page<Payload>({ ...reads, from: start, waitSeconds }, mayLack));
      if (page !== null) {
        begun = everBegun = true;
        yield* page.items;
        from = page.nextOffset;
        if (page.isLast) {
          if (page.stream.status === 'errored') {
            throw new WorkflowStreamFailedError(this.#workflowId, stream.#runId as string, this.name, page.stream.errorReason ?? 'no reason');
          }
          return;
        }
        if (page.items.length > 0) {
          continue;
        }
      }
      // Nothing new. After the run's end one more read has found what it wrote last.
      if (end !== null) {
        if (end.error !== null) {
          throw end.error;
        }
        if (end.next === null) {
          return;
        }
        stream = new WorkflowStreamHandle(this.#handle, this.name);
        stream.#runId = end.next;
        [from, end, begun, pause] = [0, null, false, FIRST_PAUSE_MS];
        continue;
      }
      end = await this.#handle.runEnd(stream.#runId as string, runOptions, patience);
      if (page === null && end === null) {
        if (!begun && Date.now() >= (checks[0] ?? Infinity)) {
          checks.shift();
          await this.#checkName(stream.#runId as string, options.signal);
        }
        await wait(pause, options.signal);
        pause = Math.min(pause * 1.5, LONGEST_PAUSE_MS);
      }
    }
  }

  /** Warns when the run has streams, but none of this name. */
  async #checkName(runId: string, signal: AbortSignal | undefined): Promise<void> {
    const streams = await listStreams(this.#client, this.#workflowId, runId, signal).catch(() => []);
    if (streams.length > 0 && !streams.some(({ name }) => name === this.name)) {
      this.#client.logger.warn?.(`workflow ${JSON.stringify(this.#workflowId)} has no stream ${JSON.stringify(this.name)} yet; it has ${streams.map(({ name }) => JSON.stringify(name)).join(', ')}`);
    }
  }

  /** One page, or null when the run has no such stream and `mayLack` allows that. */
  async #page<Payload>(options: WorkflowStreamReadOptions, mayLack: boolean): Promise<WorkflowStreamPage<Payload> | null> {
    try {
      return await this.read<Payload>(options);
    } catch (error) {
      if (mayLack && error instanceof ServerError && error.reason === 'stream_not_found') {
        return null;
      }
      throw error;
    }
  }

  /**
   * Appends 1 to 500 items from outside the workflow, all or none, and opens the stream
   * if it's new. A stream that has ended answers 409 `stream_closed` or
   * `stream_errored`, and one over `maxPendingItems` 429 `stream_full`.
   */
  async append(items: readonly WorkflowStreamAppendItem[], options: WorkflowStreamAppendOptions & { signal?: AbortSignal } = {}): Promise<WorkflowStreamAppendResult> {
    const wire = streamItems(items).map(encodeStreamItem);
    if (wire.length === 0 || wire.length > MAX_APPEND_ITEMS) {
      throw new TypeError(`an append from a client takes 1 to ${MAX_APPEND_ITEMS} items`);
    }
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
