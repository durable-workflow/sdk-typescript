// Activity implementations and the context an activity runs with.

import { type ActivityReference, wireName } from '../workflow/references.ts';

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
  /** JSON object or array of progress details. */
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

/** The context an activity implementation receives as its first argument. */
export interface ActivityContext {
  /** What the worker knows about this attempt. */
  readonly info: ActivityInfo;
  /**
   * Aborts when the attempt should stop: cancellation, worker shutdown or a
   * lost lease. `signal.reason` is an {@link ActivityStopped}.
   */
  readonly signal: AbortSignal;
  /**
   * Records a heartbeat. The Server's answer tells the worker whether the
   * attempt was cancelled, which aborts `signal`. Resolves once the Server
   * has answered. A local activity's heartbeat is kept with its attempt and
   * recorded with its outcome; it resolves at once, and rejects once the
   * activity has recorded 1,000 heartbeats.
   */
  heartbeat(progress?: HeartbeatOptions): Promise<void>;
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
 */
export function implementActivity<Args extends readonly unknown[], Result>(
  reference: ActivityReference<Args, Result> | string,
  run: ActivityFunction<Args, Awaited<Result>>,
): ActivityImplementation<Args, Awaited<Result>> {
  const name =
    typeof reference === 'string'
      ? wireName('activity', reference)
      : reference !== null && typeof reference === 'object' && reference.kind === 'activity'
        ? wireName('activity', reference.name)
        : wireName('activity', reference);
  if (typeof run !== 'function') {
    throw new TypeError('implementActivity(reference, run) needs the activity function as its second argument');
  }
  return Object.freeze({ kind: 'activity-implementation', name, run });
}
