// Activity implementations and the context an activity runs with.

import { type ActivityReference, calledActivity, wireName } from '../workflow/references.ts';

/** What the activity worker knows about the attempt it is running. */
export interface ActivityInfo {
  /** The activity's wire name. */
  readonly activityType: string;
  /** The activity task id; for a local activity, the id of the workflow task that runs it. */
  readonly taskId: string;
  /**
   * The activity execution id, shared by every attempt of the activity. A
   * local activity has no execution until its outcome is recorded, so this
   * is `local:<run id>:<sequence>` for one.
   */
  readonly activityExecutionId: string;
  /** This attempt's id. */
  readonly activityAttemptId: string;
  /** The attempt number, which grows with each retry. */
  readonly attemptNumber: number;
  /** The id of the workflow that scheduled the activity, when the Server sent it. */
  readonly workflowId: string | null;
  /** The id of the run that scheduled the activity, when the Server sent it. */
  readonly runId: string | null;
  /** The type of the workflow that scheduled the activity, when the Server sent it. */
  readonly workflowType: string | null;
  /** The task's namespace (the worker's namespace when the Server sent none). */
  readonly namespace: string;
  /** The task queue the worker polls. */
  readonly taskQueue: string;
  /** The attempt's idempotency key; stable across retries of the same activity. Null for a local activity. */
  readonly idempotencyKey: string | null;
  /** Whether the attempt is a local activity, run in the workflow worker during a workflow task. */
  readonly local: boolean;
  /** The worker session id this attempt runs in, or `null` outside a worker session. */
  readonly workerSessionId: string | null;
}

/** The progress a heartbeat reports; every field is optional. */
export interface HeartbeatOptions {
  /** A short progress message. */
  message?: string;
  /** Units of work done so far. */
  current?: number;
  /** Total units of work expected. */
  total?: number;
  /** The unit `current` and `total` count, for example `rows`. */
  unit?: string;
  /**
   * An object or array of progress details: texts, finite numbers, booleans,
   * nulls, arrays and plain objects. They nest at most 16 levels, and the
   * details themselves are the first. The next attempt gets them back as they
   * are, in {@link ActivityContext.lastHeartbeatCheckpoint}.
   */
  details?: Record<string, unknown> | unknown[];
}

/** Why an activity's signal was aborted. */
export type ActivityStopReason =
  /** The Server asked the attempt to stop: the activity or its workflow was cancelled. */
  | 'cancelled'
  /** The worker is shutting down. */
  | 'worker_shutdown'
  /** The Server no longer recognises this attempt's lease (timed out or reassigned). */
  | 'lease_lost'
  /** This worker no longer holds the activity's worker session (closed, expired or taken over). */
  | 'session_lost'
  /** A local attempt passed its start-to-close, schedule-to-close or heartbeat timeout; its outcome is discarded. */
  | 'timed_out';

/** The error an activity's `signal.reason` carries. */
export class ActivityStopped extends Error {
  /** Why the attempt was stopped. */
  readonly reason: ActivityStopReason;

  constructor(reason: ActivityStopReason, message: string) {
    super(message);
    this.name = 'ActivityStopped';
    this.reason = reason;
  }
}

const TIMESTAMP = /^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,9})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/;

/**
 * The last heartbeat with details that the Server recorded for an earlier
 * attempt of this activity, as the claim of a retry carries it. It is a
 * snapshot taken when the attempt was claimed: heartbeats this attempt sends
 * never change it. A recorded heartbeat does not commit an external effect,
 * so keep repeatable effects idempotent.
 */
export class ActivityHeartbeatCheckpoint {
  /** When the Server recorded the heartbeat, as the RFC 3339 text it sent, with its full precision. */
  readonly acknowledgedAt: string;
  /** The negotiated `activity_heartbeat_resume` contract version, always 1. It is not a sequence number of the heartbeat. */
  readonly contractVersion = 1;
  readonly #details: string;

  /** @internal Built by the worker from a claim. */
  constructor(details: Record<string, unknown> | unknown[], acknowledgedAt: string) {
    if (details === null || typeof details !== 'object' || typeof acknowledgedAt !== 'string' || !TIMESTAMP.test(acknowledgedAt) || Number.isNaN(Date.parse(acknowledgedAt))) {
      throw new TypeError('an activity heartbeat checkpoint has object or array details and an RFC 3339 time');
    }
    this.#details = JSON.stringify(details);
    this.acknowledgedAt = acknowledgedAt;
  }

  /**
   * The heartbeat's `details`, as the attempt reported them: a fresh copy on
   * every call.
   */
  details(): Record<string, unknown> | unknown[] {
    return JSON.parse(this.#details) as Record<string, unknown> | unknown[];
  }
}

/** An activity attempt whose outcome the Server didn't get. */
export interface LostActivityOutcome {
  /** The activity's type name. */
  readonly activityType: string;
  /** The workflow that called it, or null when the task didn't name it. */
  readonly workflowId: string | null;
  /** The run that called it, or null when the task didn't name it. */
  readonly runId: string | null;
  /** The number of the attempt, from 1. */
  readonly attempt: number;
}

/**
 * The worker stopped while the Server didn't answer, and couldn't report how
 * these activities ended. `worker.run()` rejects with it, so that the process
 * ends with an error. The Server counts the attempts as lost, and runs an
 * activity again if its retry policy allows another attempt.
 */
export class ActivityOutcomesLostError extends Error {
  /** The attempts, in the order the worker gave them up. */
  readonly activities: readonly LostActivityOutcome[];

  constructor(activities: readonly LostActivityOutcome[], options?: ErrorOptions) {
    const names = activities.map(({ activityType, workflowId, attempt }) => `${activityType} (attempt ${attempt}${workflowId === null ? '' : `, workflow ${workflowId}`})`);
    super(`the worker stopped before the Server took the outcome of ${names.join(', ')}`, options);
    this.name = 'ActivityOutcomesLostError';
    this.activities = Object.freeze([...activities]);
  }
}

/**
 * Another process registered the worker ID of this worker, so this one stopped.
 * `worker.run()` rejects with it. Give each worker process an ID of its own, or
 * leave `workerId` out.
 */
export class WorkerIdInUseError extends Error {
  /** The ID that both processes use. */
  readonly workerId: string;

  constructor(workerId: string, options?: ErrorOptions) {
    super(`another process has registered the worker ID ${JSON.stringify(workerId)}, so this worker stops: give each worker process a workerId of its own`, options);
    this.name = 'WorkerIdInUseError';
    this.workerId = workerId;
  }
}

/**
 * Thrown by {@link ActivityContext.lastHeartbeatCheckpoint} when the attempt
 * carries no checkpoint information at all: the Server does not advertise
 * `activity_heartbeat_resume`, the claim does not carry it, or the attempt is
 * a local activity. An attempt that carries it but has no checkpoint gets
 * `null` instead.
 */
export class ActivityHeartbeatResumeUnavailable extends Error {
  constructor(message = 'activity_heartbeat_resume is unavailable for this attempt') {
    super(message);
    this.name = 'ActivityHeartbeatResumeUnavailable';
  }
}

/**
 * Thrown by {@link ActivityContext.closeWorkerSession} when called outside a
 * worker session held by this worker (for example in an ordinary activity, a
 * local activity, or a session already closed or lost).
 */
export class NoWorkerSessionError extends Error {
  constructor(message = 'activity does not run in a held worker session') {
    super(message);
    this.name = 'NoWorkerSessionError';
  }
}

/**
 * The context an activity implementation receives as its first argument.
 *
 * An activity may run for as long as its timeouts allow: the worker renews
 * its lease by itself, every 30 seconds at the latest. It can't do that while
 * the activity blocks the event loop, and the Server may then start the
 * activity again on another worker, so move long computations to a worker
 * thread.
 */
export interface ActivityContext {
  /** What the worker knows about this attempt. */
  readonly info: ActivityInfo;
  /**
   * Aborts when the attempt should stop: cancellation, worker shutdown or a
   * lost lease. The worker hears of a cancellation when it renews the lease or
   * the activity sends a heartbeat. `signal.reason` is an {@link ActivityStopped}.
   */
  readonly signal: AbortSignal;
  /**
   * Records a heartbeat, which an activity with a `heartbeatTimeout` must send
   * in time. The Server's answer tells the worker whether the
   * attempt was cancelled, which aborts `signal`. When the Server is unavailable or
   * doesn't answer within 10 seconds, or within half of the time that is left, it resolves, and the worker logs a
   * warning. It then sends this heartbeat again until the Server answers or the activity sends a newer one. The
   * activity goes on until its lease ends, which aborts `signal`. It rejects when the Server refuses what you report. A
   * local activity's heartbeat is kept with its attempt and
   * recorded with its outcome; it resolves at once, and rejects once the
   * activity has recorded 1,000 heartbeats.
   *
   * A value that can't be reported as it is, for example a `Date`, a `Map` or
   * `NaN`, rejects before anything is sent. So does one that is larger than the
   * Server's request limit, 2 MB by default. The error is a non-retryable
   * {@link ApplicationFailure} of type `ActivityCodecError`. An activity that
   * catches it goes on, and its last recorded heartbeat stays the checkpoint.
   */
  heartbeat(progress?: HeartbeatOptions): Promise<void>;
  /**
   * The last heartbeat with details that an earlier attempt of this activity
   * recorded, so a retry can resume from it, or `null` on a first attempt
   * and on a retry whose earlier attempts recorded no details. Throws {@link ActivityHeartbeatResumeUnavailable}
   * when the claim carries no checkpoint information, which is always the
   * case for a local activity, as in the Go and Rust SDKs.
   *
   * ```ts
   * const details = ctx.lastHeartbeatCheckpoint()?.details();
   * const start = details !== undefined && !Array.isArray(details) && typeof details['next'] === 'number' ? details['next'] : 0;
   * for (let index = start; index < rows.length; index++) {
   *   await ctx.heartbeat({ details: { next: index + 1 } });
   * }
   * ```
   */
  lastHeartbeatCheckpoint(): ActivityHeartbeatCheckpoint | null;
  /**
   * Requests closing the worker session this activity runs in once the
   * callback returns (and no other activity runs in the session), before this
   * attempt's outcome is reported to the Server. A closed session id cannot be
   * reused. Throws {@link NoWorkerSessionError} when the activity does not run
   * in a held worker session.
   */
  closeWorkerSession(reason?: string): void;
}

/** An activity implementation: receives the {@link ActivityContext} followed by the activity's arguments. */
export type ActivityFunction<Args extends readonly unknown[], Result> = (
  context: ActivityContext,
  ...args: Args
) => Result | PromiseLike<Result>;

/** An activity's wire name paired with its implementation; build one with {@link implementActivity} and register it on a {@link Worker}. */
export interface ActivityImplementation<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `activity-implementation`. */
  readonly kind: 'activity-implementation';
  /** The activity's wire name. */
  readonly name: string;
  /** The function the worker calls for each attempt. */
  readonly run: ActivityFunction<Args, Result>;
}

/**
 * Pairs an activity reference (or an explicit wire name) with its
 * implementation. The reference's type parameters type the implementation.
 *
 * Pass `ctx.signal` on to calls that can be cancelled, and throw an
 * `ApplicationFailure` to give the workflow a type and details:
 *
 * ```ts
 * const chargeActivity = implementActivity(charge, async (ctx, orderId, amount) => {
 *   const response = await fetch('https://payments.example.com/charges', {
 *     method: 'POST',
 *     headers: { 'Idempotency-Key': ctx.info.idempotencyKey ?? ctx.info.activityExecutionId },
 *     body: JSON.stringify({ orderId, amount }),
 *     signal: ctx.signal,
 *   });
 *   if (response.status === 402) {
 *     throw ApplicationFailure.nonRetryable('the card was declined', 'CardDeclined', { orderId });
 *   }
 *   return ((await response.json()) as { receipt: string }).receipt;
 * });
 * ```
 */
// The reference alone gives the types, so an implementation may leave out arguments it doesn't use.
export function implementActivity<Args extends readonly unknown[], Result>(
  reference: string,
  run: ActivityFunction<Args, Awaited<Result>>,
): ActivityImplementation<Args, Awaited<Result>>;
export function implementActivity<Args extends readonly unknown[], Result>(
  reference: ActivityReference<Args, Result> | string,
  run: NoInfer<ActivityFunction<Args, Awaited<Result>>>,
): ActivityImplementation<Args, Awaited<Result>>;
export function implementActivity<Args extends readonly unknown[], Result>(
  reference: ActivityReference<Args, Result> | string,
  run: ActivityFunction<Args, Awaited<Result>>,
): ActivityImplementation<Args, Awaited<Result>> {
  const name =
    typeof reference === 'string'
      ? wireName('activity', reference)
      : reference !== null && typeof reference === 'object' && reference.kind === 'activity'
        ? calledActivity(reference as ActivityReference)
        : wireName('activity', reference);
  if (typeof run !== 'function') {
    throw new TypeError('implementActivity(reference, run) needs the activity function as its second argument');
  }
  return Object.freeze({ kind: 'activity-implementation', name, run });
}
