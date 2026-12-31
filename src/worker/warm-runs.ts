// The history of a task that replays a run, and the runs that the worker keeps
// in memory between their tasks, so that the Server sends only what is new.

import { segment, TransportError } from '../transport/http.ts';
import { SDK_IDENTITY } from '../version.ts';
import { RunCache } from '../workflow/cache.ts';
import type { WorkflowRun } from '../workflow/engine.ts';
import type { HistoryEvent } from '../workflow/protocol.ts';
import {
  DEFAULT_STICKY_TTL_SECONDS,
  FORCED_COLD_REPLAY,
  isContiguousHistory,
  isContiguousSuffix,
  MAX_STICKY_TTL_SECONDS,
  reconcileFullHistory,
  STICKY_HIT_EXPECTED,
  type StickyCacheClaim,
  StickyState,
  validStickyIdentity,
} from '../workflow/sticky.ts';
import { REQUEST_TIMEOUT_MS, type WorkerContext } from './context.ts';
import { positiveInteger } from './options.ts';
import type { WorkflowTask } from './workflow-tasks.ts';

/** A task that replays a run: a workflow task, a query or the validation of an update. */
export interface HistoryTask {
  workflow_id?: string;
  run_id?: string;
  /** The first page, from the event after `history_after_sequence`. */
  history_events?: HistoryEvent[];
  next_history_page_token?: string | null;
  /** The task's last event, on whichever page it is. */
  last_history_sequence?: unknown;
  sticky_replay_mode?: string | null;
  history_after_sequence?: number | null;
  history_last_sequence?: number | null;
}

/** Where the pages of a task's history are, and what the Server wants to see with each request for one. */
interface HistoryPages {
  readonly path: string;
  readonly claim: Record<string, unknown>;
}

/** What a task says about its history. */
interface HistoryClaim {
  readonly initial: HistoryEvent[];
  readonly token: string | null;
  readonly after: number;
  readonly expectedLast: number | null;
  readonly forced: boolean;
}

function pageToken(value: unknown): string | null {
  return typeof value === 'string' && value !== '' ? value : null;
}

function sequence(value: unknown): number | null {
  return Number.isSafeInteger(value) ? (value as number) : null;
}

function historyClaim(task: HistoryTask): HistoryClaim {
  return {
    initial: Array.isArray(task.history_events) ? task.history_events : [],
    token: pageToken(task.next_history_page_token),
    after: sequence(task.history_after_sequence) ?? 0,
    expectedLast: sequence(task.history_last_sequence) ?? sequence(task.last_history_sequence),
    forced: task.sticky_replay_mode === FORCED_COLD_REPLAY,
  };
}

function workflowPages(task: WorkflowTask): HistoryPages {
  return {
    path: `/worker/workflow-tasks/${segment(task.task_id)}/history`,
    claim: { lease_owner: task.lease_owner, workflow_task_attempt: task.workflow_task_attempt },
  };
}

/** Events that were read, and the sequence of the last one that there should be. */
interface HistoryRead {
  readonly events: HistoryEvent[];
  readonly end: number | null;
}

/**
 * Refuses a history that stops before its end or has a gap: replaying it
 * would run workflow code against a past the Server never recorded.
 */
function wholeHistory({ events, end }: HistoryRead): HistoryEvent[] {
  if (end !== null && (events.at(-1)?.sequence ?? 0) < end) {
    throw new TransportError(READ_HISTORY, 'invalid_response', 'the workflow history does not reach its end');
  }
  if (!isContiguousHistory(events)) {
    throw new TransportError(READ_HISTORY, 'invalid_response', 'the workflow history has a gap');
  }
  return events;
}

const READ_HISTORY = 'read workflow history';

/** The worker's options about warm runs. */
interface WarmRunOptions {
  readonly stickyCacheSize?: number;
  readonly stickyCacheTtlSeconds?: number;
  readonly buildId?: string;
}

/** Loads the histories that a worker's tasks replay, and keeps the runs of its workflow tasks warm. */
export class WarmRuns {
  readonly #worker: WorkerContext;
  readonly #options: WarmRunOptions;
  readonly #cache: RunCache;
  readonly #sticky = new StickyState({
    onEvict: (runId) => {
      this.#cache.evict(runId);
    },
  });
  readonly #capacity: number;
  readonly #ttlSeconds: number;

  constructor(worker: WorkerContext, options: WarmRunOptions) {
    this.#worker = worker;
    this.#options = options;
    this.#capacity = positiveInteger('stickyCacheSize', options.stickyCacheSize, 100, 0);
    this.#ttlSeconds = positiveInteger('stickyCacheTtlSeconds', options.stickyCacheTtlSeconds, DEFAULT_STICKY_TTL_SECONDS, 1);
    if (this.#ttlSeconds > MAX_STICKY_TTL_SECONDS) {
      throw new TypeError(`stickyCacheTtlSeconds must be at most ${MAX_STICKY_TTL_SECONDS}`);
    }
    this.#cache = new RunCache(this.#capacity, (evictedRunId) => {
      this.#sticky.noteCapacityEviction(evictedRunId);
    });
  }

  enabled(): boolean {
    return this.#worker.workflows.size > 0 && this.#capacity > 0;
  }

  #buildId(): string {
    return this.#options.buildId ?? SDK_IDENTITY;
  }

  /**
   * Reads a claim's remaining history pages, up to the claim's last event. If
   * the task has gone on since the claim, the first page says where history
   * ends now. The run can go on meanwhile, and the pages of a workflow task
   * then do too.
   */
  async #page(
    task: HistoryTask,
    { path, claim }: HistoryPages,
    initial: HistoryEvent[],
    firstToken: string | null,
    expectedLast: number | null,
    fetchFirstPage = false,
  ): Promise<HistoryRead> {
    let end = expectedLast;
    const events = [...initial];
    const seen = new Set<string>();
    let token = firstToken;
    for (let first = fetchFirstPage; first || (token !== null && (end === null || (events.at(-1)?.sequence ?? 0) < end)); first = false) {
      const body: Record<string, unknown> = { ...claim, registration_token: this.#worker.token() };
      if (token !== null) {
        if (seen.has(token)) {
          throw new TransportError(READ_HISTORY, 'invalid_response', 'a history page repeats an earlier next_history_page_token');
        }
        seen.add(token);
        body['next_history_page_token'] = token;
      }
      const page = await this.#worker.claims.deliver(READ_HISTORY, this.#worker.claims.ends(task), { runId: task.run_id }, (signal) =>
        this.#worker.transport.request<Record<string, unknown>>(READ_HISTORY, path, {
          plane: 'worker',
          body,
          signal,
          timeoutMs: REQUEST_TIMEOUT_MS,
        }),
      );
      const more = page['history_events'];
      if (!Array.isArray(more)) {
        throw new TransportError(READ_HISTORY, 'invalid_response', 'a history page has no history_events');
      }
      end ??= sequence(page['last_history_sequence']);
      events.push(...(more as HistoryEvent[]));
      token = pageToken(page['next_history_page_token']);
    }
    const last = end ?? Number.POSITIVE_INFINITY;
    return { events: events.filter((event) => event.sequence <= last), end };
  }

  /**
   * Loads the claim's complete history from sequence 1 and returns any matching
   * warm `WorkflowRun` that can be reused for this task.
   *
   * On a suffix claim (`history_after_sequence > 0`), the cached history is
   * joined to the suffix only when the cached entry matches workflow, run,
   * build id and exact boundary, and the suffix is contiguous. Otherwise the
   * cached entry is evicted and the whole history is refetched from sequence 1.
   * On a full claim (`history_after_sequence === 0`), overlapping cached events
   * are compared under the OpenAPI 107 late `SignalReceived.workflow_sequence`
   * rule; any other difference drops the cached run and replays cold.
   */
  async load(task: WorkflowTask): Promise<{ events: HistoryEvent[]; warmRun: WorkflowRun | undefined }> {
    const pages = workflowPages(task);
    const claim = historyClaim(task);
    if (!this.enabled()) {
      return { events: await this.#whole(task, pages, claim), warmRun: undefined };
    }

    const cachedRun = this.#cache.take(task.run_id);
    try {
      return await this.#loadSticky(task, cachedRun, pages, claim);
    } catch (error) {
      cachedRun?.dispose();
      throw error;
    }
  }

  /** {@link load} for a worker with sticky execution; `cachedRun` is the warm run taken for the task. */
  async #loadSticky(
    task: WorkflowTask,
    cachedRun: WorkflowRun | undefined,
    pages: HistoryPages,
    claim: HistoryClaim,
  ): Promise<{ events: HistoryEvent[]; warmRun: WorkflowRun | undefined }> {
    const { after, expectedLast, forced } = claim;
    const record = this.#sticky.take(task.run_id);
    const buildId = this.#buildId();
    const recordUsable =
      cachedRun !== undefined &&
      record !== undefined &&
      record.workflowId === task.workflow_id &&
      record.buildId === buildId;

    if (after > 0) {
      const suffixValid =
        recordUsable &&
        !forced &&
        (task.sticky_replay_mode === undefined || task.sticky_replay_mode === null || task.sticky_replay_mode === STICKY_HIT_EXPECTED) &&
        record.events.length === after &&
        (expectedLast === null || after <= expectedLast);
      if (suffixValid) {
        const suffix = await this.#suffix(task, pages, claim);
        if (suffix !== null) {
          this.#sticky.recordHit();
          return { events: [...record.events, ...suffix], warmRun: cachedRun };
        }
        // Suffix was discontinuous: drop the cached run and refetch from sequence 1.
        cachedRun.dispose();
        this.#sticky.recordForcedColdReplay();
        return { events: await this.#refetch(task, pages, expectedLast), warmRun: undefined };
      }
      cachedRun?.dispose();
      if (forced) {
        this.#sticky.recordForcedColdReplay();
      } else {
        this.#sticky.recordMiss();
      }
      return { events: await this.#refetch(task, pages, expectedLast), warmRun: undefined };
    }

    // Full history delivered (after === 0).
    const fullEvents = await this.#whole(task, pages, claim);
    if (forced) {
      cachedRun?.dispose();
      this.#sticky.recordForcedColdReplay();
      return { events: fullEvents, warmRun: undefined };
    }
    if (recordUsable) {
      const merged = reconcileFullHistory(record.events, fullEvents);
      if (merged !== null) {
        this.#sticky.recordHit();
        return { events: merged, warmRun: cachedRun };
      }
      // Cached history diverged from fresh history: drop warm run and replay cold.
      cachedRun.dispose();
      this.#sticky.recordMiss();
      return { events: fullEvents, warmRun: undefined };
    }
    cachedRun?.dispose();
    this.#sticky.recordMiss();
    return { events: fullEvents, warmRun: undefined };
  }

  /** The events after the ones that the worker keeps, or null if they don't fit. */
  async #suffix(task: HistoryTask, pages: HistoryPages, { initial, token, after, expectedLast }: HistoryClaim): Promise<HistoryEvent[] | null> {
    const { events: suffix } = await this.#page(task, pages, initial, token, expectedLast);
    return isContiguousSuffix(suffix, after) && (expectedLast === null || after + suffix.length === expectedLast) ? suffix : null;
  }

  /** The task's whole history, without what the worker keeps. */
  async #whole(task: HistoryTask, pages: HistoryPages, { initial, token, after, expectedLast }: HistoryClaim): Promise<HistoryEvent[]> {
    return after > 0 ? this.#refetch(task, pages, expectedLast) : wholeHistory(await this.#page(task, pages, initial, token, expectedLast));
  }

  /**
   * Loads the whole history for a task that only reads the run. It uses the
   * events that the worker keeps for the run's next workflow task and leaves
   * them there. The caller may change the events it gets.
   */
  async read(task: HistoryTask, pages: HistoryPages): Promise<HistoryEvent[]> {
    const claim = historyClaim(task);
    const { after, forced } = claim;
    const kept = after > 0 && !forced && task.run_id !== undefined ? this.#sticky.peek(task.run_id) : undefined;
    if (kept !== undefined && kept.workflowId === task.workflow_id && kept.buildId === this.#buildId() && kept.events.length === after) {
      const suffix = await this.#suffix(task, pages, claim);
      if (suffix !== null) {
        return [...structuredClone(kept.events), ...suffix];
      }
    }
    return this.#whole(task, pages, claim);
  }

  /** Refetches a task's entire history from sequence 1 after a sticky suffix miss. */
  async #refetch(task: HistoryTask, pages: HistoryPages, expectedLast: number | null): Promise<HistoryEvent[]> {
    return wholeHistory(await this.#page(task, pages, [], null, expectedLast, true));
  }

  remember(task: WorkflowTask, run: WorkflowRun, rawHistory: readonly HistoryEvent[]): void {
    if (!this.enabled() || run.disposed || run.closed) {
      run.dispose();
      this.#sticky.delete(task.run_id);
      return;
    }
    if (!isContiguousHistory(rawHistory) || !this.#sticky.set(task.workflow_id, task.run_id, this.#buildId(), rawHistory, this.#ttlSeconds)) {
      // Without its history the warm run could never be matched to a claim.
      this.#sticky.delete(task.run_id);
      run.dispose();
      return;
    }
    this.#cache.set(task.run_id, run);
  }

  completionClaim(task: WorkflowTask, rawHistory: readonly HistoryEvent[]): StickyCacheClaim | null {
    if (!this.enabled() || !isContiguousHistory(rawHistory) || !this.#sticky.fits(rawHistory)) {
      return null;
    }
    const buildId = this.#buildId();
    if (
      !validStickyIdentity(task.lease_owner) ||
      !validStickyIdentity(task.workflow_id) ||
      !validStickyIdentity(task.run_id) ||
      !validStickyIdentity(buildId)
    ) {
      return null;
    }
    const claim: StickyCacheClaim = {
      worker_id: task.lease_owner,
      workflow_id: task.workflow_id,
      run_id: task.run_id,
      build_id: buildId,
      ttl_seconds: this.#ttlSeconds,
      metrics: this.#sticky.metrics(),
    };
    claim.history_last_sequence = rawHistory.length;
    return claim;
  }

  /**
   * Reads the events Native recorded since the task's history was read, adds
   * them to that history, as recorded and with their payloads, and returns
   * those after the first `known`.
   */
  async recordedSince(task: WorkflowTask, rawHistory: HistoryEvent[], history: HistoryEvent[], known: number): Promise<HistoryEvent[]> {
    const events = await this.#refetch(task, workflowPages(task), null);
    const added = events.slice(rawHistory.length);
    const resolved = await this.#worker.payloads.resolve(structuredClone(added));
    rawHistory.push(...added);
    history.push(...resolved);
    return history.slice(known);
  }

  /** Forgets the history of a run whose memory is gone. */
  forget(runId: string): void {
    this.#sticky.delete(runId);
  }

  clear(): void {
    this.#cache.clear();
    this.#sticky.clear();
  }
}
