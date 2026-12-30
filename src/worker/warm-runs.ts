// A workflow task's history, and the runs that the worker keeps in memory
// between their tasks, so that the Server sends only what is new.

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

/**
 * Refuses a history that ends before the claim does: replaying it would run
 * workflow code against a past the Server never recorded.
 */
function reachingEnd(events: HistoryEvent[], expectedLast: number | null): HistoryEvent[] {
  const last = events.at(-1)?.sequence ?? 0;
  if (expectedLast !== null && last < expectedLast) {
    throw new TransportError('read workflow task history', 'invalid_response', 'the workflow history does not reach the end of the claim');
  }
  return events;
}

/** The worker's options about warm runs. */
interface WarmRunOptions {
  readonly stickyCacheSize?: number;
  readonly stickyCacheTtlSeconds?: number;
  readonly buildId?: string;
}

/** Loads the histories of a worker's workflow tasks, and keeps their runs warm. */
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

  /** Reads a claim's remaining history pages. */
  async #page(task: WorkflowTask, initial: HistoryEvent[], firstToken: string | null, fetchFirstPage = false): Promise<HistoryEvent[]> {
    const events = [...initial];
    const seen = new Set<string>();
    let token = firstToken;
    for (let first = fetchFirstPage; first || (typeof token === 'string' && token !== ''); first = false) {
      const body: Record<string, unknown> = {
        lease_owner: task.lease_owner,
        workflow_task_attempt: task.workflow_task_attempt,
        registration_token: this.#worker.token(),
      };
      if (typeof token === 'string' && token !== '') {
        if (seen.has(token)) {
          throw new TransportError('read workflow task history', 'invalid_response', 'a history page repeats an earlier next_history_page_token');
        }
        seen.add(token);
        body['next_history_page_token'] = token;
      }
      const page = await this.#worker.claims.deliver('read workflow task history', this.#worker.claims.ends(task), { runId: task.run_id }, (signal) =>
        this.#worker.transport.request<Record<string, unknown>>('read workflow task history', `/worker/workflow-tasks/${segment(task.task_id)}/history`, {
          plane: 'worker',
          body,
          signal,
          timeoutMs: REQUEST_TIMEOUT_MS,
        }),
      );
      const more = page['history_events'];
      if (!Array.isArray(more)) {
        throw new TransportError('read workflow task history', 'invalid_response', 'a history page has no history_events');
      }
      events.push(...(more as HistoryEvent[]));
      const next = page['next_history_page_token'];
      token = typeof next === 'string' && next !== '' ? next : null;
    }
    return events;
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
    const rawInitial = Array.isArray(task.history_events) ? task.history_events : [];
    const initialToken = typeof task.next_history_page_token === 'string' && task.next_history_page_token !== '' ? task.next_history_page_token : null;
    const after =
      typeof task.history_after_sequence === 'number' && Number.isSafeInteger(task.history_after_sequence)
        ? task.history_after_sequence
        : 0;
    const expectedLast =
      typeof task.history_last_sequence === 'number' && Number.isSafeInteger(task.history_last_sequence)
        ? task.history_last_sequence
        : typeof task.last_history_sequence === 'number' && Number.isSafeInteger(task.last_history_sequence)
          ? task.last_history_sequence
          : null;
    const forced = task.sticky_replay_mode === FORCED_COLD_REPLAY;

    if (!this.enabled()) {
      const events = after > 0 ? await this.#refetch(task, expectedLast) : reachingEnd(await this.#page(task, rawInitial, initialToken), expectedLast);
      return { events, warmRun: undefined };
    }

    const cachedRun = this.#cache.take(task.run_id);
    try {
      return await this.#loadSticky(task, cachedRun, { initial: rawInitial, token: initialToken, after, expectedLast, forced });
    } catch (error) {
      cachedRun?.dispose();
      throw error;
    }
  }

  /** {@link load} for a worker with sticky execution; `cachedRun` is the warm run taken for the task. */
  async #loadSticky(
    task: WorkflowTask,
    cachedRun: WorkflowRun | undefined,
    claim: { initial: HistoryEvent[]; token: string | null; after: number; expectedLast: number | null; forced: boolean },
  ): Promise<{ events: HistoryEvent[]; warmRun: WorkflowRun | undefined }> {
    const { initial: rawInitial, token: initialToken, after, expectedLast, forced } = claim;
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
        const suffix = await this.#page(task, rawInitial, initialToken);
        if (isContiguousSuffix(suffix, after) && (expectedLast === null || after + suffix.length === expectedLast)) {
          this.#sticky.recordHit();
          return { events: [...record.events, ...suffix], warmRun: cachedRun };
        }
        // Suffix was discontinuous: drop the cached run and refetch from sequence 1.
        cachedRun.dispose();
        this.#sticky.recordForcedColdReplay();
        return { events: await this.#refetch(task, expectedLast), warmRun: undefined };
      }
      cachedRun?.dispose();
      if (forced) {
        this.#sticky.recordForcedColdReplay();
      } else {
        this.#sticky.recordMiss();
      }
      return { events: await this.#refetch(task, expectedLast), warmRun: undefined };
    }

    // Full history delivered (after === 0).
    const fullEvents = reachingEnd(await this.#page(task, rawInitial, initialToken), expectedLast);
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

  /** Refetches a task's entire history from sequence 1 after a sticky suffix miss. */
  async #refetch(task: WorkflowTask, expectedLast: number | null): Promise<HistoryEvent[]> {
    const events = reachingEnd(await this.#page(task, [], null, true), expectedLast);
    if (!isContiguousHistory(events)) {
      throw new TransportError('read workflow task history', 'invalid_response', 'the workflow history has a gap');
    }
    return expectedLast !== null && events.length > expectedLast ? events.slice(0, expectedLast) : events;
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
    const events = await this.#page(task, [], null, true);
    if (!isContiguousHistory(events)) {
      throw new TransportError('read workflow task history', 'invalid_response', 'the workflow history has a gap');
    }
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
