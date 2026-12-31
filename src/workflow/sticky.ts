// Sticky workflow execution helpers (Native sticky_execution and
// sticky_history_suffix v1, server#1017; OpenAPI 107 late SignalReceived
// workflow_sequence rule, server#2005).

import type { HistoryEvent } from './protocol.ts';

/** Protocol floor for `sticky_execution` in Native's capability manifest. */
export const STICKY_EXECUTION_PROTOCOL_VERSION = '1.18';
/** Default affinity TTL in seconds (Native's `default_ttl_seconds`). */
export const DEFAULT_STICKY_TTL_SECONDS = 300;
/** Maximum affinity TTL in seconds Native accepts. */
export const MAX_STICKY_TTL_SECONDS = 3600;
/** Maximum character length Native accepts for sticky identity fields. */
const MAX_STICKY_FIELD_LENGTH = 255;
/**
 * The estimated bytes of raw history kept for all warm runs, the bound the Go,
 * Python and Rust workers use. A run whose history alone is larger is not kept.
 */
export const STICKY_CACHE_MAX_BYTES = 16 * 1024 * 1024;
/** A rough per-event cost beyond its strings and payload. */
const STICKY_EVENT_OVERHEAD = 96;

export const STICKY_HIT_EXPECTED = 'sticky_hit_expected';
export const FORCED_COLD_REPLAY = 'forced_cold_replay';

/** Run statuses that clear sticky affinity on completion. */
export const TERMINAL_RUN_STATUSES = new Set(['completed', 'failed', 'cancelled', 'terminated', 'continued']);

/**
 * Sticky cache counters a completion claim reports, cumulative since the
 * worker started, as the Go, PHP and Python SDKs report them. Native keeps the
 * last value it received. A forced cold replay counts as a miss too.
 */
export interface StickyMetrics {
  hit: number;
  miss: number;
  eviction: number;
  forced_cold_replay: number;
}

/** The `sticky_cache` object sent on a non-terminal workflow-task completion. */
export interface StickyCacheClaim {
  worker_id: string;
  workflow_id: string;
  run_id: string;
  build_id: string;
  ttl_seconds: number;
  history_last_sequence?: number;
  metrics: StickyMetrics;
}

/** Metadata kept alongside a warm `WorkflowRun` in `RunCache`. */
export interface StickyRunRecord {
  readonly workflowId: string;
  readonly runId: string;
  readonly buildId: string;
  readonly events: readonly HistoryEvent[];
  readonly bytes: number;
  readonly expiresAt: number;
}

/** Estimates the bytes a JSON value takes: string lengths, and a few bytes for everything else. */
function estimatedBytes(value: unknown): number {
  if (typeof value === 'string') {
    return value.length + 2;
  }
  if (value === null || typeof value !== 'object') {
    return 8;
  }
  let size = 2;
  if (Array.isArray(value)) {
    for (const item of value) {
      size += estimatedBytes(item) + 1;
    }
    return size;
  }
  for (const [key, item] of Object.entries(value)) {
    size += key.length + 4 + estimatedBytes(item);
  }
  return size;
}

/** Estimates the bytes a history takes while it is kept for sticky reuse. */
export function historyBytes(events: readonly HistoryEvent[]): number {
  let size = 0;
  for (const event of events) {
    size += STICKY_EVENT_OVERHEAD + estimatedBytes(event.payload);
  }
  return size;
}

/** Whether `value` is a valid non-empty sticky identity string (1..=255 chars). */
export function validStickyIdentity(value: string): boolean {
  return value.length > 0 && value.length <= MAX_STICKY_FIELD_LENGTH;
}

/** Whether `events` is a complete, contiguous history starting at sequence 1. */
export function isContiguousHistory(events: readonly HistoryEvent[]): boolean {
  if (events.length === 0) {
    return false;
  }
  for (let index = 0; index < events.length; index++) {
    const event = events[index];
    if (event === null || typeof event !== 'object' || event.sequence !== index + 1 || typeof event.event_type !== 'string') {
      return false;
    }
  }
  return true;
}

/** Whether `suffix` is contiguous starting immediately after `after`. */
export function isContiguousSuffix(suffix: readonly HistoryEvent[], after: number): boolean {
  for (let index = 0; index < suffix.length; index++) {
    const event = suffix[index];
    if (event === null || typeof event !== 'object' || event.sequence !== after + index + 1 || typeof event.event_type !== 'string') {
      return false;
    }
  }
  return true;
}

function deepEqual(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) {
    return true;
  }
  if (left === null || right === null || typeof left !== 'object' || typeof right !== 'object') {
    return false;
  }
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) {
      return false;
    }
    for (let index = 0; index < left.length; index++) {
      if (!deepEqual(left[index], right[index])) {
        return false;
      }
    }
    return true;
  }
  const leftObj = left as Record<string, unknown>;
  const rightObj = right as Record<string, unknown>;
  const leftKeys = Object.keys(leftObj);
  const rightKeys = Object.keys(rightObj);
  if (leftKeys.length !== rightKeys.length) {
    return false;
  }
  for (const key of leftKeys) {
    if (!Object.prototype.hasOwnProperty.call(rightObj, key) || !deepEqual(leftObj[key], rightObj[key])) {
      return false;
    }
  }
  return true;
}

function payloadsEqualWithout(left: Record<string, unknown>, right: Record<string, unknown>, ignored: string): boolean {
  const leftKeys = Object.keys(left).filter((key) => key !== ignored);
  const rightKeys = Object.keys(right).filter((key) => key !== ignored);
  if (leftKeys.length !== rightKeys.length) {
    return false;
  }
  for (const key of leftKeys) {
    if (!Object.prototype.hasOwnProperty.call(right, key) || !deepEqual(left[key], right[key])) {
      return false;
    }
  }
  return true;
}

/**
 * Reports whether two reads of one history event match under the OpenAPI 107
 * `x-durable-workflow-signal-received-late-sequence` rule:
 *
 * - `sequence`, `id` and `event_type` must match;
 * - payloads must be equal, except that on `SignalReceived`, exactly one side
 *   may lack `payload.workflow_sequence`.
 *
 * Once `workflow_sequence` is present on both sides, different values are a
 * mismatch (drop cached run and replay cold).
 */
export function sameHistoryEvent(cached: HistoryEvent, incoming: HistoryEvent): boolean {
  if (cached.sequence !== incoming.sequence || cached.id !== incoming.id || cached.event_type !== incoming.event_type) {
    return false;
  }
  const cachedPayload = cached.payload;
  const incomingPayload = incoming.payload;
  if (deepEqual(cachedPayload, incomingPayload)) {
    return true;
  }
  if (
    cached.event_type !== 'SignalReceived' ||
    cachedPayload === null ||
    incomingPayload === null ||
    typeof cachedPayload !== 'object' ||
    typeof incomingPayload !== 'object'
  ) {
    return false;
  }
  const cachedHas = Object.prototype.hasOwnProperty.call(cachedPayload, 'workflow_sequence');
  const incomingHas = Object.prototype.hasOwnProperty.call(incomingPayload, 'workflow_sequence');
  if (cachedHas === incomingHas) {
    // Either both lack it (and differed elsewhere) or both carry different values.
    return false;
  }
  return payloadsEqualWithout(cachedPayload, incomingPayload, 'workflow_sequence');
}

/**
 * When two matching `SignalReceived` copies differ only by the late
 * `workflow_sequence` member, keeps the copy that carries `workflow_sequence`.
 */
export function preferEventWithLateSequence(cached: HistoryEvent, incoming: HistoryEvent): HistoryEvent {
  if (cached.event_type === 'SignalReceived' && incoming.event_type === 'SignalReceived') {
    const cachedHas = cached.payload !== null && typeof cached.payload === 'object' && Object.prototype.hasOwnProperty.call(cached.payload, 'workflow_sequence');
    const incomingHas = incoming.payload !== null && typeof incoming.payload === 'object' && Object.prototype.hasOwnProperty.call(incoming.payload, 'workflow_sequence');
    if (cachedHas && !incomingHas) {
      return cached;
    }
  }
  return incoming;
}

/**
 * Reconciles a fresh full history against a cached prefix. Returns the merged
 * history (preferring copies that carry late `SignalReceived.payload.workflow_sequence`),
 * or `null` when any overlapping event differs.
 */
export function reconcileFullHistory(cached: readonly HistoryEvent[], incoming: readonly HistoryEvent[]): HistoryEvent[] | null {
  if (!isContiguousHistory(incoming) || incoming.length < cached.length) {
    return null;
  }
  const merged = incoming.slice();
  for (let index = 0; index < cached.length; index++) {
    const prev = cached[index] as HistoryEvent;
    const next = incoming[index] as HistoryEvent;
    if (!sameHistoryEvent(prev, next)) {
      return null;
    }
    merged[index] = preferEventWithLateSequence(prev, next);
  }
  return merged;
}

/**
 * Keeps the raw history of each warm run in `RunCache`, bounded by time and
 * bytes, and the counters completion claims report. `onEvict` is called with
 * each run whose history is dropped here, so the worker drops its warm run too.
 */
export class StickyState {
  readonly #records = new Map<string, StickyRunRecord>();
  readonly #now: () => number;
  readonly #onEvict: (runId: string) => void;
  readonly #maxBytes: number;
  readonly #metrics: StickyMetrics = { hit: 0, miss: 0, eviction: 0, forced_cold_replay: 0 };
  #bytes = 0;

  constructor(options: { now?: () => number; onEvict?: (runId: string) => void; maxBytes?: number } = {}) {
    this.#now = options.now ?? (() => Date.now());
    this.#onEvict = options.onEvict ?? (() => undefined);
    this.#maxBytes = options.maxBytes ?? STICKY_CACHE_MAX_BYTES;
  }

  /** The number of histories kept. */
  get size(): number {
    return this.#records.size;
  }

  /** The record for `runId`, which stays kept; drops every expired entry first. */
  peek(runId: string): StickyRunRecord | undefined {
    this.#expire();
    return this.#records.get(runId);
  }

  /** Takes the record for `runId` if present; drops every expired entry first. */
  take(runId: string): StickyRunRecord | undefined {
    this.#expire();
    const record = this.#records.get(runId);
    this.delete(runId);
    return record;
  }

  /** Whether a history can be kept at all: larger ones are not claimed or kept. */
  fits(events: readonly HistoryEvent[]): boolean {
    return historyBytes(events) <= this.#maxBytes;
  }

  /**
   * Keeps the run's history for sticky reuse and evicts the oldest entries past
   * the byte bound. Returns false, keeping nothing, when the history alone
   * exceeds it. The events are kept as given; the caller must not change them.
   */
  set(workflowId: string, runId: string, buildId: string, events: readonly HistoryEvent[], ttlSeconds: number): boolean {
    this.#expire();
    this.delete(runId);
    const bytes = historyBytes(events);
    if (bytes > this.#maxBytes) {
      return false;
    }
    for (const oldest of this.#records.keys()) {
      if (this.#bytes + bytes <= this.#maxBytes) {
        break;
      }
      this.#evict(oldest);
    }
    this.#records.set(runId, { workflowId, runId, buildId, events, bytes, expiresAt: this.#now() + ttlSeconds * 1000 });
    this.#bytes += bytes;
    return true;
  }

  /** Removes a record without counting an eviction (for example on terminal run close). */
  delete(runId: string): void {
    this.#bytes -= this.#records.get(runId)?.bytes ?? 0;
    this.#records.delete(runId);
  }

  /** Drops every record (for example on re-registration or shutdown). */
  clear(): void {
    this.#records.clear();
    this.#bytes = 0;
  }

  /** Called by `RunCache` when capacity pressure evicts the oldest warm run. */
  noteCapacityEviction(runId: string): void {
    this.delete(runId);
    this.#metrics.eviction++;
  }

  recordHit(): void {
    this.#metrics.hit++;
  }

  recordMiss(): void {
    this.#metrics.miss++;
  }

  /** Counts a miss the Server or the cache turned into a cold replay of a run this worker had claimed. */
  recordForcedColdReplay(): void {
    this.#metrics.miss++;
    this.#metrics.forced_cold_replay++;
  }

  /** The counters since the worker started. */
  metrics(): StickyMetrics {
    return { ...this.#metrics };
  }

  /** Every entry has the same TTL and a newer one goes last, so the expired ones come first. */
  #expire(): void {
    const now = this.#now();
    for (const [runId, record] of this.#records) {
      if (now < record.expiresAt) {
        return;
      }
      this.#evict(runId);
    }
  }

  #evict(runId: string): void {
    this.delete(runId);
    this.#metrics.eviction++;
    this.#onEvict(runId);
  }
}
