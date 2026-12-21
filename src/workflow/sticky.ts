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

export const STICKY_HIT_EXPECTED = 'sticky_hit_expected';
export const FORCED_COLD_REPLAY = 'forced_cold_replay';

/** Run statuses that clear sticky affinity on completion. */
export const TERMINAL_RUN_STATUSES = new Set(['completed', 'failed', 'cancelled', 'terminated', 'continued']);

/** Sticky cache counters reported on each sticky completion claim since the last claim. */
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
  readonly events: HistoryEvent[];
  readonly expiresAt: number;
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
 * Tracks sticky history snapshots and per-claim metrics synchronized with
 * `RunCache`. Metrics reset each time a completion claim snapshots them.
 */
export class StickyState {
  readonly #records = new Map<string, StickyRunRecord>();
  readonly #now: () => number;
  #metrics: StickyMetrics = { hit: 0, miss: 0, eviction: 0, forced_cold_replay: 0 };

  constructor(now: () => number = () => Date.now()) {
    this.#now = now;
  }

  /** Takes the record for `runId` if present; drops expired entries first. */
  take(runId: string): { record: StickyRunRecord | undefined; expired: boolean } {
    const record = this.#records.get(runId);
    if (record === undefined) {
      return { record: undefined, expired: false };
    }
    this.#records.delete(runId);
    if (this.#now() >= record.expiresAt) {
      this.#metrics.eviction++;
      return { record: undefined, expired: true };
    }
    return { record, expired: false };
  }

  /** Stores a private copy of the run's history for sticky reuse. */
  set(workflowId: string, runId: string, buildId: string, events: readonly HistoryEvent[], ttlSeconds: number): void {
    this.#records.set(runId, {
      workflowId,
      runId,
      buildId,
      events: structuredClone(events) as HistoryEvent[],
      expiresAt: this.#now() + ttlSeconds * 1000,
    });
  }

  /** Removes a record without counting an eviction (for example on terminal run close). */
  delete(runId: string): void {
    this.#records.delete(runId);
  }

  /** Removes a record and counts an eviction when one was present. */
  evict(runId: string): void {
    if (this.#records.delete(runId)) {
      this.#metrics.eviction++;
    }
  }

  /** Drops every record (for example on re-registration or shutdown). */
  clear(): void {
    this.#records.clear();
  }

  /** Called by `RunCache` when capacity pressure evicts the oldest warm run. */
  noteCapacityEviction(runId: string): void {
    this.#records.delete(runId);
    this.#metrics.eviction++;
  }

  recordHit(): void {
    this.#metrics.hit++;
  }

  recordMiss(): void {
    this.#metrics.miss++;
  }

  recordForcedColdReplay(): void {
    this.#metrics.forced_cold_replay++;
  }

  /** Returns counters accumulated since the last claim and resets them to zero. */
  takeMetrics(): StickyMetrics {
    const snapshot: StickyMetrics = { ...this.#metrics };
    this.#metrics = { hit: 0, miss: 0, eviction: 0, forced_cold_replay: 0 };
    return snapshot;
  }

  /** Peeks at accumulated counters without resetting them (for diagnostics/tests). */
  peekMetrics(): Readonly<StickyMetrics> {
    return { ...this.#metrics };
  }
}
