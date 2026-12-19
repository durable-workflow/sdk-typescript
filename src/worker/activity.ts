// Activity implementations and the context an activity runs with.

import { type ActivityReference, wireName } from '../workflow/references.ts';

/** What the activity worker knows about the attempt it is running. */
export interface ActivityInfo {
  readonly activityType: string;
  readonly taskId: string;
  readonly activityExecutionId: string;
  readonly activityAttemptId: string;
  readonly attemptNumber: number;
  readonly workflowId: string | null;
  readonly runId: string | null;
  readonly workflowType: string | null;
  readonly namespace: string;
  readonly taskQueue: string;
  /** The attempt's idempotency key; stable across retries of the same activity. */
  readonly idempotencyKey: string | null;
}

export interface HeartbeatOptions {
  /** A short progress message. */
  message?: string;
  current?: number;
  total?: number;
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
  | 'lease_lost';

/** The error an activity's `signal.reason` carries. */
export class ActivityStopped extends Error {
  readonly reason: ActivityStopReason;

  constructor(reason: ActivityStopReason, message: string) {
    super(message);
    this.name = 'ActivityStopped';
    this.reason = reason;
  }
}

/** The context an activity implementation receives as its first argument. */
export interface ActivityContext {
  readonly info: ActivityInfo;
  /**
   * Aborts when the attempt should stop: cancellation, worker shutdown or a
   * lost lease. `signal.reason` is an {@link ActivityStopped}.
   */
  readonly signal: AbortSignal;
  /**
   * Records a heartbeat. The Server's answer tells the worker whether the
   * attempt was cancelled, which aborts `signal`. Resolves once the Server
   * has answered.
   */
  heartbeat(progress?: HeartbeatOptions): Promise<void>;
}

export type ActivityFunction<Args extends readonly unknown[], Result> = (
  context: ActivityContext,
  ...args: Args
) => Result | PromiseLike<Result>;

export interface ActivityImplementation<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  readonly kind: 'activity-implementation';
  readonly name: string;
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
