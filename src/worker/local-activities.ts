// Local activities: a workflow task runs them in this process, with their
// retries, timeouts and heartbeats, and keeps its lease meanwhile.

import { CodecError } from '../codec/errors.ts';
import { utf8Length } from '../failure.ts';
import { decodeArguments, encodeArguments, type PayloadEnvelope } from '../transport/payload.ts';
import type { LocalActivityAttemptReport, LocalActivityHeartbeatReport, LocalActivityReport, LocalActivityRequest } from '../workflow/protocol.ts';
import {
  type ActivityContext,
  ActivityHeartbeatResumeUnavailable,
  type ActivityImplementation,
  type ActivityInfo,
  ActivityStopped,
  type HeartbeatOptions,
  NoWorkerSessionError,
} from './activity.ts';
import {
  heartbeatReport,
  heartbeatTooLarge,
  type LocalAttempt,
  localBackoff,
  localFailure,
  localRetries,
  logLeftOutDetails,
  MAX_LOCAL_HEARTBEATS,
  recordLocalFailure,
  resultTooLarge,
  runAttempt,
  settleActivity,
  settledLocalAttempt,
  terminalLocalReport,
} from './attempts.ts';
import { payloadRefused, type WorkerContext } from './context.ts';
import { sha256Hex } from './digest.ts';
import { sleep } from './sleep.ts';
import { checkSteps, offloadSteps } from './wire.ts';

/** How often a worker renews a workflow task's lease while it runs local activities, as the Go and Rust SDKs do. */
export const LOCAL_LEASE_RENEWAL_MS = 1_000;
/** How long before its lease ends a local activity stops when the Server gives no answer to a renewal. */
export const LOCAL_LEASE_MARGIN_MS = 1_000;
/** For how many runs the worker keeps outcomes of local activities that the Server hasn't recorded yet. */
const MAX_KEPT_LOCAL_RUNS = 100;

/**
 * The workflow task's claim ended while a local activity ran: its lease could
 * not be renewed, or the worker shut down.
 * Nothing is reported; the Server reclaims the task once its lease expires,
 * and the next task runs the local activity again.
 */
export class LocalClaimLost extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'LocalClaimLost';
  }
}

/** The claim of the workflow task that runs a local activity. */
export interface LocalClaim {
  /** Renews the lease, and notes when the run was cancelled. Throws when the claim is over. */
  readonly renew: () => Promise<void>;
  /** The same before an attempt, but at most once a second: many short ones don't cost a request each. */
  readonly renewIfDue: () => Promise<void>;
  /** The run was cancelled after this task was handed out. */
  cancelled: boolean;
  /** Whether that stops the activity. In a shield it doesn't. */
  readonly stops: () => boolean;
}

/** Whether a local activity failed because its signal told it to stop. Any other outcome counts, also after the signal. */
function stoppedBySignal(error: unknown, signal: AbortSignal): boolean {
  let cause = error;
  for (let depth = 0; depth < 8 && cause instanceof Error; depth++) {
    if (cause === signal.reason || cause.name === 'AbortError') {
      return true;
    }
    cause = cause.cause;
  }
  return false;
}

/**
 * A local attempt's id: the same for a retried completion of the same task
 * attempt, as Go and Rust derive it (a SHA-256 of the task, its attempt, the
 * command and the attempt number).
 */
async function localAttemptId(taskId: string, taskAttempt: number, sequence: number, number: number): Promise<string> {
  const source = `${taskId}\u0000${taskAttempt}\u0000${sequence}\u0000${number}`;
  return (await sha256Hex(source)) ?? source.replaceAll('\u0000', ':').slice(0, 255);
}

/**
 * Resolves with the promise's value, or null once `ms` pass or `signal`
 * aborts; rejects with the promise's error if it rejects first. The
 * promise always has a rejection handler, so it never goes unhandled.
 */
function within<T>(promise: Promise<T>, ms: number, signal: AbortSignal): Promise<{ value: T } | null> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      promise.catch(() => undefined);
      resolve(null);
      return;
    }
    const stop = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', aborted);
    };
    const aborted = (): void => {
      stop();
      resolve(null);
    };
    const timer = setTimeout(aborted, Math.max(0, ms));
    signal.addEventListener('abort', aborted, { once: true });
    promise.then(
      (value) => {
        stop();
        resolve({ value });
      },
      (error: unknown) => {
        stop();
        reject(error);
      },
    );
  });
}

/** The heartbeats a running local attempt has recorded, and whether it may still record them. */
interface LocalBeats {
  active: boolean;
  last: number;
  elapsed: number;
  reports: LocalActivityHeartbeatReport[];
  /** The size of the last one's details. */
  lastBytes: number;
}

/** What the heartbeats of a local activity may still have, those of all its attempts together. */
interface HeartbeatBudget {
  reports: number;
  bytes: number;
}

/**
 * Records one heartbeat of a local attempt. A single one may have `limit`
 * bytes, as an ordinary activity's. After as many as the Server takes, each
 * replaces the attempt's last one, or is left out if there is none.
 */
function recordLocalHeartbeat(beats: LocalBeats, signal: AbortSignal, budget: HeartbeatBudget, limit: number, started: number, progress: HeartbeatOptions): void {
  if (!beats.active || signal.aborted) {
    return;
  }
  const details = heartbeatReport(progress, limit);
  const now = performance.now();
  beats.last = now;
  const full = budget.reports === 0;
  if (full && beats.reports.length === 0) {
    return;
  }
  const bytes = utf8Length(JSON.stringify(details));
  const free = budget.bytes + (full ? beats.lastBytes : 0);
  if (bytes > free) {
    throw heartbeatTooLarge(bytes, free, "after a local activity's other heartbeats, one");
  }
  if (full) {
    beats.reports.pop();
  } else {
    budget.reports--;
  }
  budget.bytes = free - bytes;
  beats.lastBytes = bytes;
  beats.elapsed = Math.max(beats.elapsed, Math.round(now - started));
  beats.reports.push(Object.keys(details).length === 0 ? { elapsed_ms: beats.elapsed } : { elapsed_ms: beats.elapsed, details });
}

/** The nearest of a local attempt's deadlines, its kind, and how long to wait before the next lease renewal or that deadline. */
function nearestLocalDeadline(
  request: LocalActivityRequest,
  total: number | null,
  attemptDeadline: number | null,
  lastBeat: number,
): { next: number | null; kind: string; wait: number } {
  const heartbeatDeadline = request.heartbeat_timeout === undefined ? null : lastBeat + request.heartbeat_timeout * 1000;
  let next: number | null = null;
  let kind = '';
  for (const [at, candidate] of [
    [total, 'schedule_to_close'],
    [attemptDeadline, 'start_to_close'],
    [heartbeatDeadline, 'heartbeat'],
  ] as const) {
    if (at !== null && (next === null || at < next)) {
      next = at;
      kind = candidate;
    }
  }
  const wait = next === null ? LOCAL_LEASE_RENEWAL_MS : Math.min(next - performance.now(), LOCAL_LEASE_RENEWAL_MS);
  return { next, kind, wait };
}

/**
 * Whether the nearest deadline is still ahead (`running`), passed
 * (`passed`), or was a heartbeat deadline a heartbeat since moved
 * (`extended`).
 */
function localDeadlineState(request: LocalActivityRequest, next: number | null, kind: string, lastBeat: number): 'running' | 'passed' | 'extended' {
  if (next === null || performance.now() < next) {
    return 'running';
  }
  if (kind === 'heartbeat' && request.heartbeat_timeout !== undefined && lastBeat + request.heartbeat_timeout * 1000 > performance.now()) {
    return 'extended';
  }
  return 'passed';
}

/** Renews the workflow task's lease; when that fails, stops the attempt and rethrows. */
async function renewOrStop(renew: () => Promise<void>, controller: AbortController): Promise<null> {
  try {
    await renew();
    return null;
  } catch (error) {
    controller.abort(new ActivityStopped('lease_lost', error instanceof Error ? error.message : String(error)));
    throw error;
  }
}

/** What a local activity needs to know of its workflow task. */
interface LocalTask {
  readonly task_id: string;
  readonly workflow_task_attempt: number;
  readonly workflow_id: string;
  readonly run_id: string;
  readonly workflow_type: string;
}

/** Runs the local activities of a worker's workflow tasks. */
export class LocalActivities {
  readonly #worker: WorkerContext;
  /**
   * How local activities ended, by run ID and sequence, until the Server has
   * recorded it. Sometimes a task ends before that: its lease runs out, or the
   * external storage refuses a value of a step before the activity. The next
   * try would then run the activity again.
   */
  readonly #outcomes = new Map<string, Map<number, { readonly call: string; readonly report: LocalActivityReport }>>();

  constructor(worker: WorkerContext) {
    this.#worker = worker;
  }

  /** The Server has recorded the outcomes of the run's local activities, or those before the step `next`. */
  recorded(runId: string, next = Number.POSITIVE_INFINITY): void {
    const kept = this.#outcomes.get(runId);
    for (const sequence of kept?.keys() ?? []) {
      if (sequence < next) {
        kept?.delete(sequence);
      }
    }
    if (kept?.size === 0) {
      this.#outcomes.delete(runId);
    }
  }

  /** Runs a local activity, or returns how it ended in an earlier task of the run that the Server has no outcome from. */
  async run(task: LocalTask, request: LocalActivityRequest, claim: LocalClaim): Promise<LocalActivityReport | null> {
    const encoded = encodeArguments(request.arguments);
    const call = JSON.stringify([request.activity_type, encoded]);
    const last = this.#outcomes.get(task.run_id)?.get(request.sequence);
    const kept = last?.call === call ? last.report : undefined;
    const stored = kept === undefined ? await this.#storeArguments(encoded) : encoded;
    const report = kept ?? (await this.#attempts(task, request, encoded, claim));
    if (report === null) {
      return null;
    }
    if (kept === undefined) {
      this.#keep(task, request, call, report);
    }
    const sent = await this.#sendable(report);
    return stored === encoded ? sent : { ...sent, arguments: stored };
  }

  /**
   * Stores arguments that are too large to go inline, and returns what the
   * Server is to record. The task fails if that isn't possible. It would fail
   * with them anyway, but only after the activity had run.
   */
  async #storeArguments(encoded: PayloadEnvelope): Promise<unknown> {
    const step: Record<string, unknown> = { type: 'record_local_activity', arguments: encoded };
    await checkSteps(this.#worker, [step]);
    if (encoded.blob.length > this.#worker.payloads.limits.requestBytes) {
      await offloadSteps(this.#worker, step, [step]);
    }
    return step['arguments'];
  }

  /** The report as the Server takes it: failed for good if its result is too large. The result is kept, for a storage that is set up meanwhile. */
  async #sendable(report: LocalActivityReport): Promise<LocalActivityReport> {
    const refusal = report.outcome === 'completed' ? await payloadRefused(this.#worker, report.result) : null;
    if (refusal === null) {
      return report;
    }
    const failed = localFailure({ kind: 'failed', failure: resultTooLarge(refusal), heartbeats: [] }, undefined);
    const last = { ...(report.attempts.at(-1) as LocalActivityAttemptReport) };
    recordLocalFailure(last, failed);
    return terminalLocalReport('failed', [...report.attempts.slice(0, -1), last], failed);
  }

  /** Keeps how a local activity ended until its workflow task has recorded it. */
  #keep(task: LocalTask, request: LocalActivityRequest, call: string, report: LocalActivityReport): void {
    const outcomes = this.#outcomes.get(task.run_id) ?? new Map<number, { call: string; report: LocalActivityReport }>();
    outcomes.set(request.sequence, { call, report });
    this.#outcomes.delete(task.run_id);
    this.#outcomes.set(task.run_id, outcomes);
    const oldest = this.#outcomes.size > MAX_KEPT_LOCAL_RUNS ? this.#outcomes.keys().next().value : undefined;
    if (oldest !== undefined) {
      this.#outcomes.delete(oldest);
    }
    if (performance.now() >= this.#worker.claims.ends(task)) {
      this.#worker.logger.warn?.(
        "a local activity ended after its workflow task's lease; the worker keeps the outcome for the run's next task. The lease can't be renewed while an activity blocks the event loop",
        { workflowId: task.workflow_id, runId: task.run_id, workflowType: task.workflow_type, activityType: request.activity_type },
      );
    }
  }

  /**
   * Runs every attempt of one local activity in this process, renewing the
   * workflow task's lease, and reports how it ended. Retries wait out their
   * backoff here, within the schedule-to-close timeout, as Go and Rust do.
   * Null when the run was cancelled before the activity had an outcome.
   */
  async #attempts(task: LocalTask, request: LocalActivityRequest, encoded: PayloadEnvelope, claim: LocalClaim): Promise<LocalActivityReport | null> {
    const implementation = this.#worker.activities.get(request.activity_type);
    if (implementation === undefined) {
      throw new Error(
        `local activity ${request.activity_type} is not registered on this worker; a local activity runs in the workflow worker, so register its implementation with implementActivity there`,
      );
    }
    const policy = request.retry_policy;
    const maxAttempts = Math.max(1, policy?.max_attempts ?? 1);
    const total = request.schedule_to_close_timeout === undefined ? null : performance.now() + request.schedule_to_close_timeout * 1000;
    const attempts: LocalActivityAttemptReport[] = [];
    const { limits } = this.#worker.payloads;
    const budget: HeartbeatBudget = { reports: MAX_LOCAL_HEARTBEATS, bytes: limits.completionBytes / 2 };
    for (let number = 1; ; number++) {
      const attemptId = await localAttemptId(task.task_id, task.workflow_task_attempt, request.sequence, number);
      await claim.renewIfDue();
      if (performance.now() >= this.#worker.claims.ends(task)) {
        // This process stood still, and another worker may have the task by now. The Server knows.
        await claim.renew();
      }
      if (claim.stops()) {
        return null;
      }
      if (this.#worker.graceOver().aborted) {
        throw new LocalClaimLost('the worker is shutting down');
      }
      const startedAt = performance.now();
      const attempt: LocalAttempt | null =
        total !== null && startedAt >= total
          ? { kind: 'timed_out', timeoutKind: 'schedule_to_close', heartbeats: [] }
          : await this.#attempt(task, request, implementation, encoded, number, attemptId, total, budget, limits.requestBytes, claim);
      if (attempt === null) {
        return null;
      }
      const report: LocalActivityAttemptReport = {
        attempt_id: attemptId,
        attempt_number: number,
        outcome: 'completed',
        duration_ms: Math.round(performance.now() - startedAt),
        heartbeats: attempt.heartbeats,
      };
      if (attempt.kind === 'completed') {
        attempts.push(report);
        return { outcome: 'completed', attempts, result: attempt.result };
      }
      const failed = localFailure(attempt, policy);
      recordLocalFailure(report, failed);
      if (localRetries(number, maxAttempts, failed)) {
        const backoff = localBackoff(policy, number);
        report.retry_reason = failed.timeoutKind === null ? 'failure' : 'timeout';
        report.backoff_seconds = backoff;
        attempts.push(report);
        await this.#waitToRetry(backoff * 1000, total, claim);
        continue;
      }
      attempts.push(report);
      return terminalLocalReport(report.outcome, attempts, failed, logLeftOutDetails(this.#worker, request.activity_type));
    }
  }

  /**
   * Runs one attempt until it settles, a timeout passes, or the claim ends. A
   * timed-out attempt's signal aborts and its outcome is discarded. If the run
   * is cancelled, the signal aborts too, and the attempt goes on until it
   * settles: null when it stopped for that reason, otherwise its outcome.
   */
  async #attempt(
    task: LocalTask,
    request: LocalActivityRequest,
    implementation: ActivityImplementation<readonly unknown[], unknown>,
    encoded: unknown,
    number: number,
    attemptId: string,
    total: number | null,
    budget: HeartbeatBudget,
    limit: number,
    claim: LocalClaim,
  ): Promise<LocalAttempt | null> {
    const controller = new AbortController();
    const over = this.#worker.graceOver();
    const shutDown = (): void => controller.abort(over.reason);
    over.addEventListener('abort', shutDown, { once: true });
    const started = performance.now();
    const beats: LocalBeats = { active: true, last: started, elapsed: 0, reports: [], lastBytes: 0 };
    const info: ActivityInfo = Object.freeze({
      activityType: request.activity_type,
      taskId: task.task_id,
      activityExecutionId: `local:${task.run_id}:${request.sequence}`,
      activityAttemptId: attemptId,
      attemptNumber: number,
      workflowId: task.workflow_id,
      runId: task.run_id,
      workflowType: task.workflow_type,
      namespace: this.#worker.transport.namespace,
      taskQueue: this.#worker.taskQueue,
      idempotencyKey: null,
      local: true,
      workerSessionId: null,
    });
    const context: ActivityContext = Object.freeze({
      info,
      signal: controller.signal,
      heartbeat: async (progress: HeartbeatOptions = {}): Promise<void> => {
        recordLocalHeartbeat(beats, controller.signal, budget, limit, started, progress);
      },
      // A local attempt has no claim, so no checkpoint information, as in Go and Rust.
      lastHeartbeatCheckpoint: (): never => {
        throw new ActivityHeartbeatResumeUnavailable('a local activity carries no heartbeat checkpoint; its attempts run in one workflow task');
      },
      closeWorkerSession: (): never => {
        throw new NoWorkerSessionError('a local activity does not run in a worker session');
      },
    });
    const close = (): LocalActivityHeartbeatReport[] => {
      beats.active = false;
      over.removeEventListener('abort', shutDown);
      return beats.reports;
    };
    const timedOut = (kind: string): LocalAttempt => {
      controller.abort(new ActivityStopped('timed_out', `the local activity exceeded its ${kind.replaceAll('_', '-')} timeout`));
      return { kind: 'timed_out', timeoutKind: kind, heartbeats: close() };
    };
    let args: unknown[];
    try {
      args = decodeArguments(encoded, { longs: this.#worker.longs });
    } catch (error) {
      if (error instanceof CodecError) {
        return { kind: 'failed', failure: { type: 'ActivityCodecError', message: error.message, non_retryable: true }, heartbeats: close() };
      }
      close();
      throw error;
    }
    let returned = Number.NEGATIVE_INFINITY;
    const timed: typeof implementation = {
      ...implementation,
      run: async (...call) => {
        try {
          return await implementation.run(...call);
        } finally {
          returned = performance.now();
        }
      },
    };
    const settled = settleActivity(() => runAttempt(this.#worker, timed, context, args, controller));
    const attemptDeadline = request.start_to_close_timeout === undefined ? null : started + request.start_to_close_timeout * 1000;
    // The renewal that is under way. The end of the attempt and its time limits don't wait for the answer.
    let renewal: Promise<null> | null = null;
    try {
      for (;;) {
        const { next, kind, wait } = nearestLocalDeadline(request, total, attemptDeadline, beats.last);
        const outcome = await within(renewal === null ? settled : Promise.race([settled, renewal]), wait, over);
        if (outcome !== null && outcome.value !== null) {
          if (claim.stops() && !outcome.value.ok && stoppedBySignal(outcome.value.error, controller.signal)) {
            return null;
          }
          // A function that blocks the event loop holds up its time limits too, so the time at which it returned decides.
          // Another activity may have blocked the loop since then, and that doesn't count.
          const limit = nearestLocalDeadline(request, total, attemptDeadline, beats.last);
          if (limit.next !== null && returned >= limit.next) {
            return timedOut(limit.kind);
          }
          return settledLocalAttempt(outcome.value, close(), logLeftOutDetails(this.#worker, request.activity_type));
        }
        if (over.aborted) {
          throw new LocalClaimLost('the worker shut down while a local activity ran');
        }
        const deadline = localDeadlineState(request, next, kind, beats.last);
        if (deadline === 'extended') {
          continue;
        }
        if (deadline === 'passed') {
          return timedOut(kind);
        }
        if (outcome === null) {
          renewal ??= renewOrStop(claim.renew, controller);
          continue;
        }
        renewal = null;
        if (claim.stops() && !controller.signal.aborted) {
          controller.abort(new ActivityStopped('cancelled', 'the run was cancelled'));
        }
      }
    } finally {
      close();
    }
  }

  /** Waits out a retry's backoff, renewing the lease, until the schedule-to-close deadline or the run's cancellation at the latest. */
  async #waitToRetry(ms: number, total: number | null, claim: LocalClaim): Promise<void> {
    const wake = Math.min(performance.now() + ms, total ?? Number.POSITIVE_INFINITY);
    const over = this.#worker.graceOver();
    while (performance.now() < wake && !claim.stops()) {
      await sleep(Math.min(wake - performance.now(), LOCAL_LEASE_RENEWAL_MS), over);
      if (over.aborted) {
        throw new LocalClaimLost('the worker shut down during a local activity retry backoff');
      }
      await claim.renew();
    }
  }
}
