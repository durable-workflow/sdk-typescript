// Activity tasks: a worker confirms an activity, keeps its lease while it
// runs, and reports its outcome until the Server answers.

import { CodecError } from '../codec/errors.ts';
import { CAUSE_LIMITS, type CauseLimits, classifyFailure, failureCauses, type FailureReport, failureReport, utf8Length } from '../failure.ts';
import { ExternalPayloadError } from '../transport/external-payload.ts';
import { segment, ServerError } from '../transport/http.ts';
import { decodeArguments, toEnvelope } from '../transport/payload.ts';
import {
  type ActivityContext,
  ActivityHeartbeatCheckpoint,
  ActivityHeartbeatResumeUnavailable,
  type ActivityInfo,
  ActivityStopped,
  type ActivityStopReason,
  type HeartbeatOptions,
  type LostActivityOutcome,
  NoWorkerSessionError,
} from './activity.ts';
import { backoff, REGISTRATION_LOST, repeatDelay, unanswered, undelivered } from './answers.ts';
import { heartbeatReport, heartbeatTooLarge, logLeftOutDetails, resultTooLarge, runAttempt } from './attempts.ts';
import { longer } from './claims.ts';
import { HEARTBEAT_TIMEOUT_MS, PAYLOAD_RETRY_MS, REQUEST_TIMEOUT_MS, resolvePayloads, type WorkerContext } from './context.ts';
import type { SessionLeases } from './session-leases.ts';
import { type HeldWorkerSession, parseClaimedWorkerSession, SESSION_LOST_REASONS } from './sessions.ts';
import { sleep } from './sleep.ts';
import { ownStack } from './thrown.ts';
import { tokenRefused } from './token-refusals.ts';

export interface ActivityTask {
  task_id: string;
  workflow_id?: string | null;
  run_id?: string | null;
  workflow_type?: string | null;
  namespace?: string;
  activity_type: string;
  activity_execution_id: string;
  activity_attempt_id: string;
  attempt_number: number;
  lease_owner: string;
  idempotency_key?: string | null;
  arguments?: unknown;
  task_queue?: string | null;
  /** The last heartbeat details of an earlier attempt, for a worker that declared `activity_heartbeat_resume`. */
  last_heartbeat_details?: unknown;
  /** When the Server recorded those details. */
  last_heartbeat_at?: unknown;
  lease_expires_at?: string | null;
  /** The worker session Native admitted this activity attempt into, when present. */
  worker_session?: unknown;
  /** The activity is only reserved: its attempt starts when the worker confirms it. */
  admission_required?: boolean;
  /** How the Server retries the activity. */
  retry_policy?: { max_attempts?: number | null; backoff_seconds?: number[] | null; non_retryable_error_types?: string[] | null; heartbeat_timeout?: number | null } | null;
}

/** An activity from a poll, as the registration `token` got it. */
export interface ActivityDelivery {
  task: ActivityTask;
  token: string;
  /** From `performance.now()`. */
  receivedAt: number;
  answer: Record<string, unknown>;
}

/** How long a heartbeat or a lease renewal waits for its answer: half of the time that is left, so that there is time for another attempt. */
function patience(leftMs: number): number {
  return Math.round(Math.max(Math.min(leftMs / 2, HEARTBEAT_TIMEOUT_MS), MIN_RENEWAL_TIMEOUT_MS));
}

/** How long the first request to confirm a reserved activity, or one to give it back, may take. */
const ADMISSION_TIMEOUT_MS = 3_000;
/**
 * How often a running activity's lease is renewed at least. A shorter lease is
 * renewed when a third of it is over. The Python SDK has the same times.
 */
const LEASE_RENEWAL_MS = 30_000;
/** The least time a heartbeat or a lease renewal waits for its answer, however little of the lease is left. */
const MIN_RENEWAL_TIMEOUT_MS = 1_000;
/** The longest pause before a heartbeat without an answer is sent again. Its time limit can be short, and a Server that is back has to hear it soon. */
const HEARTBEAT_PAUSE_MS = 1_000;
/** The least time an activity's stop is asked about again. */
const STOP_RETRY_MS = 60_000;
/** How long the stop is reported again. The Server takes it after the claim's end too, and refuses it once the run no longer waits for it. */
const STOP_CONFIRM_MS = 600_000;
/** The Server took no causes with a failure: a worker of the workflow's type doesn't read them, or it finds the list invalid. */
const CAUSES_REFUSED: ReadonlySet<string> = new Set(['activity_failure_causes_reader_unavailable', 'invalid_activity_failure_causes']);

/** What is reported for an activity that the end of the shutdown time interrupted. */
const WORKER_LOST: FailureReport = {
  type: 'worker_lost',
  message: 'The worker stopped before the activity produced an outcome',
  non_retryable: false,
  details: toEnvelope({ reason: 'worker_lost', cause: 'worker_shutdown' }),
};

/** What follows an attempt whose outcome got lost. */
function afterLoss(task: ActivityTask): string {
  const attempts = task.retry_policy?.max_attempts;
  if (typeof attempts !== 'number') {
    return `the Server runs the activity again, as attempt ${task.attempt_number + 1}`;
  }
  return task.attempt_number < attempts ? `the Server runs the activity again, as attempt ${task.attempt_number + 1} of ${attempts}` : `the activity fails: this was its last attempt of ${attempts}`;
}

/** What follows a failed attempt under the activity's retry policy, in words, or null when the claim carries none. */
function afterFailure(task: ActivityTask, failure: FailureReport): string | null {
  if (task.retry_policy === undefined || task.retry_policy === null) {
    return null;
  }
  // No number means no limit.
  const attempts = task.retry_policy.max_attempts ?? Number.POSITIVE_INFINITY;
  if (failure.non_retryable || task.retry_policy.non_retryable_error_types?.includes(failure.type) === true) {
    return 'no retry: the failure is non-retryable';
  }
  if (task.attempt_number >= attempts) {
    return attempts === 1 ? 'no retry: its retryPolicy allows one attempt' : `no retry: it was the last of ${attempts} attempts`;
  }
  const backoff = task.retry_policy.backoff_seconds ?? [];
  const wait = backoff[Math.min(task.attempt_number, backoff.length) - 1] ?? 0;
  return `attempt ${task.attempt_number + 1}${attempts === Number.POSITIVE_INFINITY ? '' : ` of ${attempts}`} follows${wait === 0 ? '' : ` in ${wait} s`}`;
}

/** What an activity claim says about heartbeat resume: nothing, a checkpoint or none, or a claim that does not hold together. */
type HeartbeatResume = { kind: 'unavailable' } | { kind: 'available'; checkpoint: ActivityHeartbeatCheckpoint | null } | { kind: 'invalid'; reason: string };

/**
 * Reads a claim's heartbeat checkpoint, as the Go, PHP, Python and Rust
 * workers do. A claim without either field carries no checkpoint
 * information. Otherwise both fields must be present, both null (no
 * checkpoint) or both set, with object or array details and an RFC 3339
 * time, a checkpoint only on a retry, and the claim must name this worker's
 * namespace and task queue.
 */
function heartbeatResume(task: ActivityTask, namespace: string, taskQueue: string): HeartbeatResume {
  const hasDetails = Object.hasOwn(task, 'last_heartbeat_details');
  const hasAt = Object.hasOwn(task, 'last_heartbeat_at');
  if (!hasDetails && !hasAt) {
    return { kind: 'unavailable' };
  }
  if (!hasDetails || !hasAt) {
    return { kind: 'invalid', reason: 'the claim carries only one of last_heartbeat_details and last_heartbeat_at' };
  }
  if (typeof task.namespace === 'string' && task.namespace.toLowerCase() !== namespace.toLowerCase()) {
    return { kind: 'invalid', reason: `the claim names namespace ${task.namespace}, not this worker's` };
  }
  if (typeof task.task_queue === 'string' && task.task_queue !== taskQueue) {
    return { kind: 'invalid', reason: `the claim names task queue ${task.task_queue}, not this worker's` };
  }
  if (!Number.isSafeInteger(task.attempt_number) || task.attempt_number < 1) {
    return { kind: 'invalid', reason: 'the claim has no attempt number' };
  }
  const details = task.last_heartbeat_details;
  const at = task.last_heartbeat_at;
  if (details === null && at === null) {
    return { kind: 'available', checkpoint: null };
  }
  if (task.attempt_number < 2 || details === null || typeof details !== 'object' || typeof at !== 'string') {
    return { kind: 'invalid', reason: 'the claim carries a checkpoint that is not an earlier attempt\'s object or array details with a time' };
  }
  try {
    return { kind: 'available', checkpoint: new ActivityHeartbeatCheckpoint(details as Record<string, unknown> | unknown[], at) };
  } catch {
    return { kind: 'invalid', reason: `the claim's checkpoint time ${at} is not RFC 3339` };
  }
}

/** The lease of a running activity, which the worker renews. */
interface LeaseRenewal {
  readonly controller: AbortController;
  readonly heldSession: HeldWorkerSession | null;
  timer: ReturnType<typeof setTimeout> | undefined;
  /** How many renewals in a row got no answer. */
  failures: number;
  /** The newest heartbeat. Aborted once a newer one replaces it or the attempt is over. */
  newest: AbortController | null;
  /** When the last heartbeat was sent that the Server answered, or when the activity began. */
  heardAt: number;
}

/** The stop that the status of an attempt asks to confirm, or null when the run waits for none. */
function stopRequest(answer: Record<string, unknown>): string | null {
  const receipt = answer['cancellation_acknowledgement'];
  if (receipt === null || typeof receipt !== 'object') {
    return null;
  }
  const { request_id: id, callback_state: state } = receipt as Record<string, unknown>;
  return typeof id === 'string' && state === 'unknown' ? id : null;
}

/** Whether a refusal answers the repeat of a report the Server had already recorded for this attempt. */
function alreadyRecorded(error: ServerError, task: ActivityTask, action: 'complete' | 'fail'): boolean {
  const body = error.body;
  if (
    body === null ||
    error.reason !== 'stale_attempt' ||
    body['recorded'] !== false ||
    body['task_id'] !== task.task_id ||
    body['activity_attempt_id'] !== task.activity_attempt_id ||
    body['lease_owner'] !== task.lease_owner
  ) {
    return false;
  }
  return action === 'fail'
    ? body['attempt_status'] === 'failed'
    : ['activity_status', 'attempt_status', 'task_status'].every((key) => body[key] === 'completed');
}

/** Why an activity attempt's controller aborted, when it aborted with an ActivityStopped. */
function stopReason(controller: AbortController): ActivityStopped | undefined {
  const reason: unknown = controller.signal.aborted ? controller.signal.reason : undefined;
  return reason instanceof ActivityStopped ? reason : undefined;
}

/** What the current registration says about activities. */
interface ActivityHost {
  /** The limits of the failure causes the Server takes, or null when it is set to take none. */
  readonly causeLimits: () => CauseLimits | null;
  /** Whether the current registration is known to be lost. */
  readonly registrationLost: () => boolean;
}

/** Runs the activity tasks of a worker. */
export class ActivityTasks {
  readonly #worker: WorkerContext;
  readonly #sessions: SessionLeases;
  readonly #host: ActivityHost;
  /** The attempts that have an outcome. */
  readonly #reported = new WeakSet<ActivityTask>();
  /** What a stopping worker couldn't report, with the last failure. */
  readonly lost: { outcome: LostActivityOutcome; error: unknown }[] = [];
  readonly #controllers = new Map<AbortController, ActivityTask>();
  /** Activities that were stopped because the Server has no record of them. */
  readonly #unknownTasks = new WeakSet<ActivityTask>();
  /** Activities that run now. */
  active = 0;
  /** Running activities whose lease the worker renews. */
  readonly #renewals = new Map<ActivityTask, LeaseRenewal>();
  /** Activities whose last heartbeat or lease renewal got no answer. */
  readonly #missedHeartbeats = new WeakSet<ActivityTask>();
  #causesWarned = false;

  constructor(worker: WorkerContext, sessions: SessionLeases, host: ActivityHost) {
    this.#worker = worker;
    this.#sessions = sessions;
    this.#host = host;
  }

  /** Runs the activity that a poll got, once it's confirmed. */
  async handle(delivery: ActivityDelivery): Promise<void> {
    const confirmed = delivery.task.admission_required === true ? await this.#confirm(delivery) : delivery.task;
    if (confirmed === null) {
      return;
    }
    const task = this.#worker.claims.leased(confirmed, delivery.receivedAt, delivery.answer);
    if (performance.now() >= this.#worker.claims.ends(task)) {
      this.#worker.logger.warn?.('an activity did not start, because this process stood still until its lease had ended; the Server gives it to a worker again', {
        taskId: task.task_id,
        activityType: task.activity_type,
      });
      return;
    }
    await this.#start(task);
  }

  /**
   * Confirms an activity that the Server only reserved for the registration
   * that polled. That starts its attempt. Null if it must not run here: another
   * worker gets it then.
   */
  async #confirm({ task, token }: ActivityDelivery): Promise<ActivityTask | null> {
    const fields = { taskId: task.task_id, activityType: task.activity_type };
    const fence = { activity_attempt_id: task.activity_attempt_id, lease_owner: task.lease_owner, registration_token: token };
    const send = (operation: string, route: string, repeats = 0, signal?: AbortSignal): Promise<Record<string, unknown>> =>
      this.#worker.transport.request<Record<string, unknown>>(operation, `/worker/activity-tasks/${segment(task.task_id)}/${route}`, {
        plane: 'worker',
        body: fence,
        timeoutMs: longer(ADMISSION_TIMEOUT_MS, repeats),
        ...(signal === undefined ? {} : { signal }),
      });
    if (this.#worker.stopping()?.aborted === true) {
      // Otherwise it would wait until this worker's activities have finished.
      await send('give an activity back', 'release').catch((error: unknown) => {
        this.#worker.logger.info?.('a reserved activity was not given back; the Server offers it again when this worker deregisters', { ...fields, error: String(error) });
      });
      return null;
    }
    let grant: Record<string, unknown>;
    try {
      // Without an answer, the attempt may have started, and nobody else runs it until its lease ends. So only the
      // Server says that it's lost: the same request again gets that attempt, or a refusal.
      grant = await this.#worker.claims.deliver('confirm an activity', Number.POSITIVE_INFINITY, fields, (signal, repeats) => send('confirm an activity', 'admit', repeats, signal), unanswered);
    } catch (error) {
      this.#worker.logger.info?.('an activity was not confirmed, so this worker does not run it', { ...fields, error: String(error) });
      return null;
    }
    if (grant['outcome'] !== 'admitted' || grant['activity_attempt_id'] !== task.activity_attempt_id || typeof grant['lease_expires_at'] !== 'string') {
      this.#worker.logger.error?.('the Server did not confirm the start of an activity, so this worker does not run it', fields);
      return null;
    }
    return { ...task, lease_expires_at: grant['lease_expires_at'] };
  }

  async #start(task: ActivityTask): Promise<void> {
    this.active++;
    const controller = new AbortController();
    this.#controllers.set(controller, task);
    const over = this.#worker.graceOver();
    if (over.aborted) {
      controller.abort(over.reason);
    }
    try {
      await this.#run(task, controller);
    } finally {
      this.#endRenewal(task);
      this.#controllers.delete(controller);
      this.active--;
    }
  }

  async #run(task: ActivityTask, controller: AbortController): Promise<void> {
    const resume: HeartbeatResume = heartbeatResume(task, this.#worker.transport.namespace, this.#worker.taskQueue);
    if (resume.kind === 'invalid') {
      // Refused before the activity runs, as in the Go, PHP, Python and Rust
      // SDKs: nothing is reported, the lease expires and the Server offers
      // the attempt again.
      this.#worker.logger.error?.('activity claim has an inconsistent heartbeat checkpoint; the attempt is not run', {
        taskId: task.task_id,
        activityType: task.activity_type,
        reason: resume.reason,
      });
      return;
    }
    // The claim admitted the session, so it is held from here on, even when
    // the attempt fails before its function runs.
    const claimedSession = parseClaimedWorkerSession(task.worker_session);
    const heldSession = this.#sessions.held.begin(claimedSession, this.#worker.workerId);
    let sessionEnded = false;
    const finishSession = async (): Promise<void> => {
      if (sessionEnded || heldSession === null) {
        return;
      }
      sessionEnded = true;
      if (this.#sessions.held.end(heldSession)) {
        // The Server refuses to renew an activity whose session is closed.
        this.#endRenewal(task);
        await this.#sessions.close(heldSession, heldSession.closeReason ?? 'closed_by_activity');
      }
    };
    this.#keepLease(task, controller, heldSession);
    const implementation = this.#worker.activities.get(task.activity_type);
    if (implementation === undefined) {
      await finishSession();
      await this.#fail(task, { type: 'ActivityNotRegistered', message: `activity type ${task.activity_type} is not registered on this worker`, non_retryable: false });
      return;
    }
    let args: unknown[] | null;
    try {
      args = await this.#arguments(task);
    } catch (error) {
      await finishSession();
      throw error;
    }
    if (args === null) {
      await finishSession();
      return;
    }
    const info: ActivityInfo = Object.freeze({
      activityType: task.activity_type,
      taskId: task.task_id,
      activityExecutionId: task.activity_execution_id,
      activityAttemptId: task.activity_attempt_id,
      attemptNumber: task.attempt_number,
      workflowId: task.workflow_id ?? null,
      runId: task.run_id ?? null,
      workflowType: task.workflow_type ?? null,
      namespace: task.namespace ?? this.#worker.transport.namespace,
      taskQueue: this.#worker.taskQueue,
      idempotencyKey: task.idempotency_key ?? null,
      local: false,
      workerSessionId: heldSession?.id ?? claimedSession?.sessionId ?? null,
    });
    const context: ActivityContext = Object.freeze({
      info,
      signal: controller.signal,
      heartbeat: (progress?: HeartbeatOptions) => this.#heartbeat(task, controller, heldSession, progress),
      lastHeartbeatCheckpoint: (): ActivityHeartbeatCheckpoint | null => {
        if (resume.kind !== 'available') {
          throw new ActivityHeartbeatResumeUnavailable();
        }
        return resume.checkpoint;
      },
      closeWorkerSession: (reason?: string): void => {
        if (heldSession === null) {
          throw new NoWorkerSessionError();
        }
        let normalizedReason: string | undefined;
        if (reason !== undefined) {
          if (typeof reason !== 'string' || reason.trim() === '' || reason.trim().length > 255) {
            throw new TypeError('closeWorkerSession reason must be a non-empty string of at most 255 characters');
          }
          normalizedReason = reason.trim();
        }
        if (!this.#sessions.held.requestClose(heldSession, normalizedReason)) {
          throw new NoWorkerSessionError('the worker session has already ended');
        }
      },
    });
    let value: unknown;
    try {
      value = await runAttempt(this.#worker, implementation, context, args, controller);
    } catch (error) {
      await finishSession();
      await this.#reportError(task, controller, error);
      return;
    }
    await finishSession();
    await this.#complete(task, controller, value);
  }

  /** The activity task's decoded arguments, or null once a failure that stops it was reported. */
  async #arguments(task: ActivityTask): Promise<unknown[] | null> {
    try {
      await resolvePayloads(this.#worker, task, ['arguments']);
      return decodeArguments(task.arguments, { longs: this.#worker.longs });
    } catch (error) {
      if (error instanceof ExternalPayloadError) {
        await this.#fail(task, { type: 'ExternalPayloadFailure', message: error.message, non_retryable: !error.retryable });
        return null;
      }
      if (error instanceof CodecError) {
        await this.#fail(task, { type: 'ActivityCodecError', message: error.message, non_retryable: true, kind: 'decode_failure' });
        return null;
      }
      throw error;
    }
  }

  /** Reports an activity that threw, unless its attempt was stopped in a way the Server already settled. */
  async #reportError(task: ActivityTask, controller: AbortController, error: unknown): Promise<void> {
    const stopped = stopReason(controller);
    if (stopped?.reason === 'cancelled') {
      // The Server closed the cancelled attempt; it takes no failure.
      await this.#acknowledgeStop(task);
      return;
    }
    if (stopped?.reason === 'lease_lost' || stopped?.reason === 'session_lost') {
      // The Server already gave the attempt away or ended its session; nothing to report.
      return;
    }
    if (stopped?.reason === 'worker_shutdown' && classifyFailure(error) === null) {
      await this.#fail(task, WORKER_LOST);
      return;
    }
    const causes = failureCauses(error, this.#host.causeLimits() ?? CAUSE_LIMITS);
    if (this.#host.causeLimits() === null && causes.splice(0).length > 0 && !this.#causesWarned) {
      this.#causesWarned = true;
      this.#worker.logger.warn?.('an activity failure has a FailureCause, but the Server takes none; failures are reported without their causes. Start the Server with DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true', { activityType: task.activity_type });
    }
    await this.#fail(task, { ...failureReport(error, 'TypeScriptActivityFailure', logLeftOutDetails(this.#worker, task.activity_type)), ...(causes.length === 0 ? {} : { causes }) }, error);
  }

  /** Completes the activity task with its encoded result, stored by reference when it is large. */
  async #complete(task: ActivityTask, controller: AbortController, value: unknown): Promise<void> {
    if (stopReason(controller)?.reason === 'cancelled') {
      // The Server already closed the cancelled attempt; it takes no result.
      await this.#acknowledgeStop(task);
      return;
    }
    let result;
    try {
      result = toEnvelope(value === undefined ? null : value);
    } catch (error) {
      if (error instanceof CodecError) {
        await this.#fail(task, { type: 'ActivityCodecError', message: error.message, non_retryable: true, kind: 'malformed_output' });
        return;
      }
      throw error;
    }
    const body: Record<string, unknown> = { ...this.#fence(task), result };
    if (await this.#offloadResult(task, body)) {
      await this.#report(task, 'complete', { result: body['result'] });
    }
  }

  /** Stores a large activity result by reference; false once the failure that stops it was reported. */
  async #offloadResult(task: ActivityTask, body: Record<string, unknown>): Promise<boolean> {
    this.#reported.add(task);
    try {
      if (task.namespace !== undefined && task.namespace.toLowerCase() !== this.#worker.transport.namespace.toLowerCase()) {
        throw new ExternalPayloadError('upload activity result', 'external_payload_completion_invalid', `the activity claim names namespace ${task.namespace}, not this worker's`);
      }
      await this.#worker.claims.deliver('store an external payload', performance.now() + PAYLOAD_RETRY_MS, { taskId: task.task_id, activityType: task.activity_type }, () =>
        this.#worker.payloads.offload(body, [{ holder: body, key: 'result' }], 'request', {
          kind: 'activity',
          taskId: task.task_id,
          attemptId: task.activity_attempt_id,
          leaseOwner: task.lease_owner,
        }),
      );
      return true;
    } catch (error) {
      if (error instanceof ExternalPayloadError) {
        const tooLarge = error.code === 'payload_too_large' || error.code === 'external_payload_oversized';
        await this.#fail(task, tooLarge ? resultTooLarge(error.message) : { type: 'ExternalPayloadFailure', message: error.message, non_retryable: !error.retryable });
        return false;
      }
      if (undelivered(error)) {
        this.#outcomeLost(task, 'complete', error);
        return false;
      }
      throw error;
    }
  }

  #fence(task: ActivityTask): Record<string, unknown> {
    return { activity_attempt_id: task.activity_attempt_id, lease_owner: task.lease_owner, registration_token: this.#worker.token() };
  }

  #stopForReason(controller: AbortController, heldSession: HeldWorkerSession | null, reason: string, fallbackMessage: string): void {
    if (SESSION_LOST_REASONS.has(reason)) {
      if (heldSession !== null) {
        this.#sessions.held.drop(heldSession);
      }
      this.#abort(controller, 'session_lost', `the activity worker session was lost (${reason})`);
      return;
    }
    this.#abort(controller, 'lease_lost', fallbackMessage);
  }

  async #heartbeat(
    task: ActivityTask,
    controller: AbortController,
    heldSession: HeldWorkerSession | null,
    progress: HeartbeatOptions = {},
  ): Promise<void> {
    if (controller.signal.aborted) {
      return;
    }
    const { requestBytes } = this.#worker.payloads.limits;
    const report = heartbeatReport(progress, requestBytes);
    const bytes = utf8Length(JSON.stringify({ ...this.#fence(task), ...report }));
    if (bytes > requestBytes) {
      throw heartbeatTooLarge(bytes, requestBytes);
    }
    const renewal = this.#renewals.get(task);
    const newest = new AbortController();
    if (renewal !== undefined) {
      renewal.newest?.abort();
      renewal.newest = newest;
    }
    const failure = await this.#sendHeartbeat(task, controller, heldSession, report);
    if (failure !== undefined) {
      this.#missedHeartbeat(task, controller, 'heartbeat', failure);
      if (renewal !== undefined) {
        void this.#repeatHeartbeat(task, controller, heldSession, report, failure, newest.signal);
      }
    }
  }

  /**
   * Sends a heartbeat again until the Server answers it, a newer one replaces it or the attempt is over.
   * The next heartbeat can be too late for the activity's `heartbeatTimeout`, and a lease renewal doesn't count as one.
   */
  async #repeatHeartbeat(task: ActivityTask, controller: AbortController, heldSession: HeldWorkerSession | null, report: Record<string, unknown>, failure: unknown, replaced: AbortSignal): Promise<void> {
    const over = AbortSignal.any([controller.signal, replaced]);
    try {
      for (let failures = 1; failure !== undefined; failures++) {
        const wanted = tokenRefused(failure) ? backoff(failures) : repeatDelay(failures, failure);
        const asked = failure instanceof ServerError && failure.retryAfterSeconds !== undefined;
        await sleep(asked ? wanted : Math.min(wanted, HEARTBEAT_PAUSE_MS), over);
        if (over.aborted) {
          return;
        }
        failure = await this.#sendHeartbeat(task, controller, heldSession, report, over);
      }
    } catch (error) {
      if (!over.aborted) {
        this.#worker.logger.warn?.('the Server refused an activity heartbeat that was sent again', { taskId: task.task_id, activityType: task.activity_type, error: String(error) });
      }
    }
  }

  /** Sends one heartbeat. Returns the error if it got no answer, and throws if the Server refuses what it reports. */
  async #sendHeartbeat(task: ActivityTask, controller: AbortController, heldSession: HeldWorkerSession | null, report: Record<string, unknown>, signal?: AbortSignal): Promise<unknown> {
    const renewal = this.#renewals.get(task);
    const limit = task.retry_policy?.heartbeat_timeout;
    const due = renewal === undefined || typeof limit !== 'number' ? Number.POSITIVE_INFINITY : renewal.heardAt + limit * 1_000;
    const sentAt = performance.now();
    let answer: Record<string, unknown>;
    try {
      answer = await this.#worker.transport.request<Record<string, unknown>>('record activity heartbeat', `/worker/activity-tasks/${segment(task.task_id)}/heartbeat`, {
        plane: 'worker',
        body: { ...this.#fence(task), ...report },
        ...(signal === undefined ? {} : { signal }),
        timeoutMs: patience(Math.min(this.#worker.claims.ends(task), due) - sentAt),
      });
    } catch (error) {
      if (error instanceof ServerError && error.status === 409) {
        this.#stopForReason(controller, heldSession, error.reason, `the Server refused the heartbeat (${error.reason})`);
        return undefined;
      }
      if (!unanswered(error)) {
        throw error;
      }
      return error;
    }
    if (renewal !== undefined) {
      renewal.heardAt = Math.max(renewal.heardAt, sentAt);
    }
    this.#heldAttempt(task, controller, heldSession, answer, sentAt);
    return undefined;
  }

  /** Takes the Server's answer to a heartbeat or a lease renewal: the attempt goes on with a new lease, or stops. */
  #heldAttempt(task: ActivityTask, controller: AbortController, heldSession: HeldWorkerSession | null, answer: Record<string, unknown>, sentAt: number): void {
    if (this.#missedHeartbeats.delete(task)) {
      this.#worker.logger.info?.('activity heartbeats reach the Server again', { taskId: task.task_id, activityType: task.activity_type });
    }
    if (answer['cancel_requested'] === true) {
      this.#abort(controller, 'cancelled', 'the activity was cancelled');
      return;
    }
    if (answer['can_continue'] === false) {
      const reason = typeof answer['reason'] === 'string' ? answer['reason'] : 'unknown';
      this.#stopForReason(controller, heldSession, reason, `the attempt can no longer continue (${reason})`);
      return;
    }
    this.#worker.claims.hold(task, sentAt, answer['lease_expires_at'], answer['server_time'] ?? answer['last_heartbeat_at']);
    if (heldSession !== null) {
      // Both also renew the session lease on the Server.
      heldSession.renewedAtMs = sentAt;
    }
    this.#renewLater(task);
  }

  /**
   * Renews the lease of an activity from its claim until its outcome is
   * reported or its signal aborts. A renewal is no heartbeat: the Server
   * records nothing, and the activity's timeouts go on.
   */
  #keepLease(task: ActivityTask, controller: AbortController, heldSession: HeldWorkerSession | null): void {
    this.#renewals.set(task, { controller, heldSession, timer: undefined, failures: 0, newest: null, heardAt: performance.now() });
    controller.signal.addEventListener('abort', () => this.#endRenewal(task), { once: true });
    this.#renewLater(task);
  }

  #endRenewal(task: ActivityTask): void {
    const renewal = this.#renewals.get(task);
    clearTimeout(renewal?.timer);
    renewal?.newest?.abort();
    this.#renewals.delete(task);
  }

  /** Plans the next renewal. A heartbeat plans it anew, because its lease can be shorter than the one before. */
  #renewLater(task: ActivityTask, delayMs = Math.min((this.#worker.claims.ends(task) - performance.now()) / 3, LEASE_RENEWAL_MS)): void {
    const renewal = this.#renewals.get(task);
    if (renewal !== undefined) {
      clearTimeout(renewal.timer);
      renewal.timer = setTimeout(() => void this.#renewLease(task, renewal), Math.max(delayMs, 0));
    }
  }

  async #renewLease(task: ActivityTask, renewal: LeaseRenewal): Promise<void> {
    const { controller, heldSession } = renewal;
    const lease = this.#worker.claims.lease(task);
    const sentAt = performance.now();
    let answer: Record<string, unknown>;
    try {
      answer = await this.#worker.transport.request<Record<string, unknown>>('renew activity lease', `/worker/activity-tasks/${segment(task.task_id)}/renew-lease`, {
        plane: 'worker',
        body: this.#fence(task),
        timeoutMs: patience(this.#worker.claims.ends(task) - sentAt),
      });
    } catch (error) {
      if (this.#renewals.get(task) !== renewal) {
        return;
      }
      if (error instanceof ServerError && !unanswered(error)) {
        if (error.body?.['cancel_requested'] === true) {
          this.#abort(controller, 'cancelled', 'the activity was cancelled');
        } else {
          this.#stopForReason(controller, heldSession, error.reason, `the Server refused to renew the lease (${error.reason})`);
        }
        return;
      }
      this.#missedHeartbeat(task, controller, 'lease renewal', error);
      renewal.failures++;
      const wanted = tokenRefused(error) ? backoff(renewal.failures) : repeatDelay(renewal.failures, error);
      this.#renewLater(task, Math.min(wanted, this.#worker.claims.ends(task) - performance.now()));
      return;
    }
    renewal.failures = 0;
    // A heartbeat was answered in the meantime: its lease may be the later one, and it planned the next renewal.
    if (this.#renewals.get(task) === renewal && this.#worker.claims.lease(task) === lease) {
      this.#heldAttempt(task, controller, heldSession, answer, sentAt);
    }
  }

  /**
   * A cancelled activity whose policy is `wait_cancellation_completed` holds
   * the delivery of the cancellation until the worker reports that the
   * function stopped. That is also so if the function finished before it could
   * notice, and the Server refused its outcome. The attempt's status names the
   * request to acknowledge and the end of the run's cleanup time. The report is
   * repeated until then: without it, the run closes without its cleanup.
   */
  async #acknowledgeStop(task: ActivityTask): Promise<void> {
    const named = { taskId: task.task_id, activityType: task.activity_type };
    const send = async (operation: string, route: string, ends: number, fields: Record<string, unknown> = {}): Promise<Record<string, unknown>> =>
      await this.#worker.claims.deliver(
        operation,
        ends,
        named,
        async (signal) =>
          await this.#worker.transport.request<Record<string, unknown>>(operation, `/worker/activity-tasks/${segment(task.task_id)}/${route}`, {
            plane: 'worker',
            body: { ...this.#fence(task), ...fields },
            signal,
            timeoutMs: HEARTBEAT_TIMEOUT_MS,
          }),
        unanswered,
      );
    try {
      const request = stopRequest(await send('read activity status', 'status', Math.max(this.#worker.claims.ends(task), performance.now() + STOP_RETRY_MS)));
      if (request !== null) {
        await send('acknowledge activity cancellation', 'acknowledge-cancellation', performance.now() + STOP_CONFIRM_MS, { request_id: request });
      }
    } catch (error) {
      this.#worker.logger.warn?.('could not acknowledge the activity stop', { ...named, error: error instanceof Error ? error.message : String(error) });
    }
  }

  /**
   * A heartbeat or a lease renewal got no answer. That says nothing about the claim, so the
   * activity goes on until the lease ends that the Server last confirmed.
   */
  #missedHeartbeat(task: ActivityTask, controller: AbortController, request: 'heartbeat' | 'lease renewal', error: unknown): void {
    if (performance.now() >= this.#worker.claims.ends(task)) {
      this.#abort(controller, 'lease_lost', `the Server answered no ${request} until the lease ended (${String(error)})`);
      return;
    }
    if (!this.#missedHeartbeats.has(task)) {
      this.#missedHeartbeats.add(task);
      this.#worker.logger.warn?.(`an activity ${request} got no answer; the activity goes on while its lease lasts`, {
        taskId: task.task_id,
        activityType: task.activity_type,
        error: String(error),
      });
    }
  }

  #abort(controller: AbortController, reason: ActivityStopReason, message: string): void {
    if (!controller.signal.aborted) {
      controller.abort(new ActivityStopped(reason, message));
    }
  }

  /** Logs and reports a failed attempt. `thrown` is the error its function threw. */
  async #fail(task: ActivityTask, reported: FailureReport, thrown?: unknown): Promise<void> {
    const failure = this.#withoutLargeDetails(task, reported);
    const next = afterFailure(task, failure);
    const stack = thrown instanceof Error ? ownStack(thrown.stack) : undefined;
    this.#worker.logger.warn?.('activity attempt failed', {
      activityType: task.activity_type,
      attempt: task.attempt_number,
      ...(next === null ? {} : { next }),
      workflowId: task.workflow_id,
      runId: task.run_id,
      type: failure.type,
      message: failure.message,
      ...(typeof stack === 'string' ? { stack } : {}),
    });
    const { causes, ...bare } = failure;
    await this.#report(task, 'fail', { failure }, causes === undefined ? undefined : { failure: bare });
  }

  /** The failure as the Server takes it: without its details if they make the report too large. */
  #withoutLargeDetails(task: ActivityTask, failure: FailureReport): FailureReport {
    const { requestBytes } = this.#worker.payloads.limits;
    const bytes = failure.details === undefined ? 0 : utf8Length(JSON.stringify({ ...this.#fence(task), failure }));
    if (bytes <= requestBytes) {
      return failure;
    }
    logLeftOutDetails(this.#worker, task.activity_type)(new Error(`with them, the report has ${bytes} bytes, more than the Server's limit of ${requestBytes}`));
    const { details: _, ...bare } = failure;
    return bare;
  }

  /**
   * Logs that an attempt's outcome never reached the Server. If the worker
   * is stopping, `run()` rejects with it, unless the activity was `interrupted`
   * and so has no outcome of its own.
   */
  #outcomeLost(task: ActivityTask, action: 'complete' | 'fail', error: unknown, interrupted = false): void {
    const { activity_type: activityType, attempt_number: attempt } = task;
    const stopping = this.#worker.stopping()?.aborted === true;
    const when = stopping ? 'before the worker stopped' : 'while the claim lasted';
    const fields = {
      taskId: task.task_id,
      activityType,
      workflowId: task.workflow_id,
      runId: task.run_id,
      attempt,
      next: afterLoss(task),
      error: String(error),
    };
    if (interrupted) {
      this.#worker.logger.warn?.(`the Server could not be told ${when} that the activity was interrupted`, fields);
      return;
    }
    this.#worker.logger.error?.(`activity ${action} could not be delivered ${when}, so its outcome is lost`, fields);
    if (stopping) {
      this.lost.push({ outcome: { activityType, workflowId: task.workflow_id ?? null, runId: task.run_id ?? null, attempt }, error });
    }
  }

  /**
   * Reports an attempt's outcome, repeating the report until the Server answers
   * it or the lease ends. When the Server refuses the causes of a failure, it
   * recorded nothing, and `withoutCauses` is sent.
   */
  async #report(task: ActivityTask, action: 'complete' | 'fail', fields: Record<string, unknown>, withoutCauses?: Record<string, unknown>): Promise<void> {
    this.#reported.add(task);
    this.#endRenewal(task);
    const operation = `${action} activity task`;
    const named = { taskId: task.task_id, activityType: task.activity_type };
    let body = { ...this.#fence(task), ...fields };
    let refused = false;
    try {
      await this.#worker.claims.deliver(operation, this.#worker.claims.ends(task), named, async (signal, repeats) => {
        const send = () => this.#worker.transport.request(operation, `/worker/activity-tasks/${segment(task.task_id)}/${action}`, { plane: 'worker', body, signal, timeoutMs: REQUEST_TIMEOUT_MS });
        try {
          await send().catch((error: unknown) => {
            if (withoutCauses === undefined || !(error instanceof ServerError) || !CAUSES_REFUSED.has(String(error.reason))) {
              throw error;
            }
            this.#worker.logger.warn?.('the Server refused the causes of an activity failure; the failure is reported without them', { ...named, reason: error.reason });
            body = { ...body, ...withoutCauses };
            return send();
          });
        } catch (error) {
          if (!(repeats > 0 && error instanceof ServerError && error.status === 409)) {
            throw error;
          }
          // The Server recorded an earlier copy whose answer was lost.
          if (!alreadyRecorded(error, task, action)) {
            if (action !== 'fail' || error.reason !== 'stale_attempt' || error.body?.['attempt_status'] !== undefined) {
              throw error;
            }
            // Native does not say how the attempt ended when it refuses a failure, so this is not taken for delivered.
            refused = true;
            this.#worker.logger.warn?.('the attempt was already closed when its failure was sent again; the Server does not say whether it recorded the first copy', named);
          }
        }
      });
    } catch (error) {
      if (error instanceof ServerError && error.reason === 'task_not_found') {
        if (!this.#unknownTasks.has(task)) {
          this.#worker.logger.warn?.('the Server has no record of this activity any more, so its outcome is lost', named);
        }
        return;
      }
      if (error instanceof ServerError && error.status === 409) {
        // The attempt was already closed, cancelled or reassigned.
        const replaced = this.#host.registrationLost() || REGISTRATION_LOST.has(error.reason);
        this.#worker.logger.warn?.(
          replaced
            ? `activity ${action} was refused: this worker's registration was replaced while the activity ran, so its outcome is lost and the Server may run the activity again`
            : `activity ${action} was refused`,
          { ...named, reason: error.reason },
        );
        if (!replaced) {
          await this.#acknowledgeStop(task);
        }
        return;
      }
      if (undelivered(error)) {
        this.#outcomeLost(task, action, error, fields['failure'] === WORKER_LOST);
        return;
      }
      throw error;
    }
    if (refused) {
      await this.#acknowledgeStop(task);
    }
  }

  /**
   * Stops the running activities that the Server has no record of, because it
   * now has another database. Nothing would take their outcome.
   */
  async stopUnknown(signal: AbortSignal): Promise<void> {
    await Promise.all(
      [...this.#controllers].map(async ([controller, task]) => {
        try {
          await this.#worker.transport.request('read activity status', `/worker/activity-tasks/${segment(task.task_id)}/status`, {
            plane: 'worker',
            body: this.#fence(task),
            signal,
            timeoutMs: HEARTBEAT_TIMEOUT_MS,
          });
        } catch (error) {
          if (error instanceof ServerError && error.reason === 'task_not_found') {
            this.#unknownTasks.add(task);
            this.#abort(controller, 'lease_lost', 'the Server has no record of this activity');
            this.#worker.logger.warn?.('stopping an activity: the Server has no record of it any more, so nothing would take its outcome', {
              taskId: task.task_id,
              activityType: task.activity_type,
            });
          }
        }
      }),
    );
  }

  /** Waits until no activity runs whose outcome the Server may still accept, or `signal` aborts. */
  async finished(signal: AbortSignal): Promise<void> {
    const settled = (controller: AbortController): boolean => {
      const reason = stopReason(controller)?.reason;
      return reason === 'lease_lost' || reason === 'session_lost';
    };
    while (!signal.aborted && ![...this.#controllers.keys()].every(settled)) {
      await sleep(50, signal);
    }
  }

  /** Stops the activities that still run at the end of the shutdown time. */
  stop(reason: ActivityStopped): void {
    for (const [controller, task] of this.#controllers) {
      if (!controller.signal.aborted && !this.#reported.has(task)) {
        this.#worker.logger.warn?.('an activity still runs at the end of the shutdown time; its signal is aborted', {
          activityType: task.activity_type,
          workflowId: task.workflow_id,
          runId: task.run_id,
          attempt: task.attempt_number,
        });
      }
      controller.abort(reason);
    }
  }
}
