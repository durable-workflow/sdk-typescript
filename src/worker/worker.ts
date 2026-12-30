// The worker: registration, long polls, heartbeats, workflow and activity
// task execution, and graceful shutdown through an AbortSignal.
//
// Payloads stored by reference are fetched and verified before a task runs,
// and large results are stored by reference when `externalPayloads` turns
// offloading on.
//
// It uses only global `fetch` and Web APIs (AbortController, setTimeout,
// crypto.randomUUID). The codec runs at the wire boundary: workflow inputs,
// activity arguments and results are decoded from and encoded to Avro
// envelopes here, and the replay engine only sees values.

import { CodecError } from '../codec/errors.ts';
import { randomUUID } from '../random.ts';
import { toWireCommand } from './wire.ts';
import {
  type LocalAttempt,
  localBackoff,
  localFailure,
  localRetries,
  MAX_LOCAL_HEARTBEATS,
  recordLocalFailure,
  settleActivity,
  settledLocalAttempt,
  terminalLocalReport,
} from './attempts.ts';
import { openRejectionScope, RejectionOwner, type RejectionScope } from './rejections.ts';
import { SDK_IDENTITY, SDK_VERSION } from '../version.ts';
import { CAUSE_LIMITS, type CauseLimits, causeLimits, classifyFailure, failureCauses, type FailureReport, failureReport } from '../failure.ts';
import { ExternalPayloadError, ExternalPayloads, type ExternalPayloadOptions, type PayloadSlot } from '../transport/external-payload.ts';
import { HttpTransport, segment, ServerError, TransportError, type TransportOptions, WORKER_PROTOCOL_VERSION } from '../transport/http.ts';
import { checkServerVersion } from '../transport/version.ts';
import { decodeArguments, encodeArguments, fromEnvelope, type LongDecoding, toEnvelope } from '../transport/payload.ts';
import { RunCache } from '../workflow/cache.ts';
import { provedStart } from '../workflow/clock.ts';
import { type ChangedArguments, changedPaths, changedStep } from '../workflow/argument-comparison.ts';
import { snapshot } from '../workflow/snapshot.ts';
import { type ActivationResult, OutdatedRunError, WorkflowRun } from '../workflow/engine.ts';
import { HistoryPayloadError, type RefusalKind, UnsupportedWorkflowPatchError, WorkflowShapeError } from '../workflow/errors.ts';
import {
  checkStagedPatchIds,
  refuseUndeclaredPatches,
  type StagedPatchState,
  undeclaredPatch,
  WORKFLOW_TURNS_PROTOCOL_VERSION,
  type WorkflowTaskTurn,
  type WorkflowTurns,
} from '../workflow/turns.ts';
import {
  DEFAULT_STICKY_TTL_SECONDS,
  FORCED_COLD_REPLAY,
  isContiguousHistory,
  isContiguousSuffix,
  MAX_STICKY_TTL_SECONDS,
  reconcileFullHistory,
  STICKY_EXECUTION_PROTOCOL_VERSION,
  STICKY_HIT_EXPECTED,
  type StickyCacheClaim,
  StickyState,
  TERMINAL_RUN_STATUSES,
  validStickyIdentity,
} from '../workflow/sticky.ts';
import type {
  HistoryEvent,
  HostFeature,
  LocalActivityAttemptReport,
  LocalActivityHeartbeatReport,
  LocalActivityReport,
  LocalActivityRequest,
  Step,
  WorkflowTaskRoutes,
} from '../workflow/protocol.ts';
import { definitionFingerprint, type WorkflowDefinition } from '../workflow/references.ts';
import {
  type ActivityContext,
  ActivityHeartbeatCheckpoint,
  ActivityHeartbeatResumeUnavailable,
  type ActivityImplementation,
  type ActivityInfo,
  ActivityOutcomesLostError,
  ActivityStopped,
  type ActivityStopReason,
  type HeartbeatOptions,
  type LostActivityOutcome,
  NoWorkerSessionError,
  WorkerIdInUseError,
} from './activity.ts';
import {
  type HeldWorkerSession,
  type NormalizedWorkerSessionsConfig,
  normalizeWorkerSessionsOptions,
  parseClaimedWorkerSession,
  SESSION_LOST_REASONS,
  WORKER_SESSION_RENEWAL_CHECK_MS,
  WORKER_SESSIONS_PROTOCOL_VERSION,
  WorkerSessionManager,
  type WorkerSessionsOptions,
} from './sessions.ts';
import { CONSOLE_LOGGER, type Logger } from '../logger.ts';
import { TokenRefusals, tokenRefused } from './token-refusals.ts';

/** The worker's logger. Every method is optional; `console` fits. */
export type WorkerLogger = Logger;

/** Options for {@link Worker}: the transport options plus what the worker runs and how. */
export interface WorkerOptions extends TransportOptions {
  /** The task queue this worker polls. */
  taskQueue: string;
  /**
   * The worker's id on the Server; a random one by default. Leave it out, or
   * use an id that is unique per process: when another process registers the
   * same one, this worker stops as after `shutdown()`, and `run()` rejects
   * with a {@link WorkerIdInUseError}.
   *
   * A worker that loses its registration after an outage of more than 30
   * seconds registers again under the same id. It first lets its running
   * activities finish and takes no new work meanwhile, so a long activity
   * delays that.
   */
  workerId?: string;
  /** A build id sent as `build_id` on registration and polls. */
  buildId?: string;
  /** The workflow definitions this worker runs, from `defineWorkflow`. */
  workflows?: readonly WorkflowDefinition<readonly never[], unknown>[];
  /** The activity implementations this worker runs, from {@link implementActivity}. */
  activities?: readonly ActivityImplementation<readonly never[], unknown>[];
  /** Workflow tasks processed at once (default 4). */
  maxConcurrentWorkflowTasks?: number;
  /** Activity attempts run at once (default 8). */
  maxConcurrentActivityTasks?: number;
  /**
   * What happens when workflow or activity code leaves behind a promise that
   * rejects and that nothing handles.
   *
   * - `'task'` (default): the workflow task or the activity attempt whose code
   *   did it fails, and the worker goes on. The Server repeats the workflow
   *   task, and the activity's retry policy decides about the attempt.
   * - `'process'`: Node.js decides. By default it ends the process.
   *
   * The worker logs each one with its stack. If one comes from workflow code
   * whose task has ended, the run's next task on this worker fails; if the
   * worker no longer keeps the run, it is only logged.
   *
   * Rejections from other code go to Node.js, and so does one that comes after
   * its activity attempt has ended. An `unhandledRejection` listener of the
   * application is called in every case. `'task'` works in Node.js, Deno and
   * Bun, and has no effect if the process sets `--unhandled-rejections`.
   */
  unhandledRejections?: 'task' | 'process';
  /**
   * How long a running worker keeps trying when the Server refuses its token
   * with 401 or 403, in seconds (default 300). It counts separately for each
   * kind of request, such as workflow polls or worker heartbeats, and starts
   * again when the Server accepts one of that kind. After it, `run()` stops the
   * worker and rejects with a {@link ServerError} that names the request and the
   * status. 0 stops at the first refusal. A worker that is refused when it
   * starts always stops at once.
   */
  refusedTokenTimeout?: number;
  /**
   * What the worker does when changed workflow code gives a recorded activity,
   * local activity, child workflow or signal to another workflow other
   * arguments than history has. The run would go on with the result that belongs to the old arguments.
   *
   * - `'off'` (default): nothing.
   * - `'warn'`: logs the step and the places that differ, once per run and step.
   * - `'block'`: fails the workflow task. The run goes on once you deploy code
   *   that passes the recorded arguments.
   *
   * Logs and failures name no values. `replay()` always compares, so a replay
   * test finds such a change before you deploy it.
   */
  changedArguments?: 'off' | 'warn' | 'block';
  /** Warm workflow runs kept between tasks (default 100; 0 always replays cold). */
  stickyCacheSize?: number;
  /** Sticky affinity TTL reported on completions, in seconds (1 to 3600; default 300). */
  stickyCacheTtlSeconds?: number;
  /**
   * How long the Server may hold a poll while it waits for a task, in seconds
   * (0 to 60). When omitted, the Server decides (`DW_WORKER_POLL_TIMEOUT`, 30
   * by default). A poll that isn't answered within 15 seconds after this wait,
   * or within 75 seconds when it's omitted, is sent again.
   */
  pollTimeoutSeconds?: number;
  /**
   * On shutdown, how long running activities may finish before their signal
   * aborts with reason `worker_shutdown` (default 25,000 ms). Then an activity
   * that watches its signal fails, and its retry policy decides whether it runs
   * again. Give the process a few seconds more than this before it's killed. A
   * result that cannot be delivered is also tried again for this long, and for
   * at least 5 seconds.
   */
  activityShutdownGraceMs?: number;
  /** How `LongValue`s decode for workflow and activity code (default `number`). */
  longs?: LongDecoding;
  /**
   * Where worker events are logged. By default, everything but `debug` goes to
   * the console, on standard error; `logger: {}` turns that off. Workflow code's
   * `ctx.logger` writes here too, with the run's `workflowId`, `runId` and
   * `workflowType`, and only while the run executes code for the first time.
   */
  logger?: WorkerLogger;
  /**
   * Opts this worker into worker sessions (protocol 1.8+). Pass `true` for
   * defaults (`maxConcurrentSessions: 10`, no extra capability labels) or an
   * options object with `capabilities` and/or `maxConcurrentSessions`.
   */
  workerSessions?: boolean | WorkerSessionsOptions;
  /**
   * The change ids of the staged patches this worker's workflow code
   * supports. `ctx.patched(id)` with one of them follows the rollout an
   * operator runs on the Server: the old branch until every live workflow worker on
   * the task queue declares the id and an operator activates it. An empty
   * list opts the worker in before any patch is staged.
   *
   * A Server that does not serve staged patches leaves these patches off: a
   * run keeps the decision its history records, and otherwise takes the
   * old branch. An id that is not listed takes the patched branch, unless it
   * is staged on the task queue: then the run waits for a worker that lists
   * it, and the failed workflow task names it.
   */
  supportedPatchIds?: readonly string[];
  /**
   * External payload storage. Task arguments, history payloads, signal and
   * update arguments stored by reference are always fetched and verified.
   * With `offload` or `thresholdBytes`, large activity results and workflow
   * command payloads follow the namespace storage policy and are stored by
   * reference.
   */
  externalPayloads?: ExternalPayloadOptions;
}

/** Options for {@link Worker.run}. */
export interface WorkerRunOptions {
  /** Aborting this signal shuts the worker down gracefully. */
  signal?: AbortSignal;
}

/** The failure object of `POST /worker/workflow-tasks/{id}/fail`. */
interface WorkflowTaskFault {
  type: string;
  message: string;
  /**
   * What the Server judges the failure by. Without one it searches the message
   * for words such as "determinism", and the message can quote a name from the
   * workflow. Only a wait for history, which is no failure, has none.
   */
  reason: string | null;
  sequence?: number;
  /** The worker protocol version the failure report sends, when it needs a later one. */
  protocolVersion?: string;
  /** The recorded staged patch this worker does not support, for its release to another worker. */
  patch?: UnsupportedWorkflowPatchError;
}

/** The protocol version at which Native reads a continue-as-new target build. */
const TARGET_BUILD_PROTOCOL_VERSION = '1.21';
/** The registration capability that turns on logical workflow turns. */
const WORKFLOW_TURNS = 'workflow_task_turns';
/** The registration capability that turns on staged patches, on top of the turns. */
const STAGED_PATCHES = 'staged_workflow_patches';
/** The release reason for a recorded staged patch this worker does not support. */
const UNSUPPORTED_PATCH = 'unsupported_workflow_patch';
const PATCH_UNREADY = 'staged_workflow_patch_unready';
/** Native's retryable refusal of a promoted target build when the task queue has none. */
const PROMOTED_BUILD_UNAVAILABLE = 'promoted_build_unavailable';

/** What registration returned. */
export interface Registration {
  /** The worker id that registered. */
  readonly workerId: string;
  /** The token every lease request carries. */
  readonly registrationToken: string;
  /** How often the worker sends its fleet heartbeat, in seconds (10 when the Server sent no usable value). */
  readonly heartbeatIntervalSeconds: number;
}

interface WorkflowTask {
  task_id: string;
  /** When the run started, for `ctx.now()`. Absent when the Server can't prove it. */
  replay_clock?: unknown;
  workflow_command_id?: string | null;
  workflow_id: string;
  run_id: string;
  workflow_type: string;
  workflow_task_attempt: number;
  lease_owner: string;
  arguments?: unknown;
  history_events: HistoryEvent[];
  next_history_page_token?: string | null;
  /** When the Server handed out the task: the time after a condition that the task finds true. */
  started_at?: string | null;
  lease_expires_at?: string | null;
  cancellation_request?: unknown;
  total_history_events?: unknown;
  last_history_sequence?: unknown;
  history_size_bytes?: unknown;
  history_fan_out?: unknown;
  continue_as_new_recommended?: unknown;
  history_budget_pressure?: unknown;
  history_budget_pressure_dimensions?: unknown;
  sticky_replay_mode?: string | null;
  history_after_sequence?: number | null;
  history_last_sequence?: number | null;
  workflow_task_turn?: unknown;
  workflow_task_turns?: unknown;
  staged_workflow_patch_state?: unknown;
}

interface QueryTask {
  replay_clock?: unknown;
  query_task_id: string;
  query_task_attempt: number;
  workflow_id?: string;
  run_id?: string;
  workflow_type: string;
  query_name: string;
  query_arguments?: unknown;
  workflow_arguments?: unknown;
  history_events?: HistoryEvent[];
  workflow_task_turns?: unknown;
  lease_owner?: string;
}

interface UpdateValidationTask {
  replay_clock?: unknown;
  task_kind?: string;
  update_validation_task_id: string;
  update_validation_attempt: number;
  update_id?: string;
  workflow_id?: string;
  run_id?: string;
  workflow_type: string;
  update_name?: string;
  update_arguments?: unknown;
  workflow_arguments?: unknown;
  history_events?: HistoryEvent[];
  workflow_task_turns?: unknown;
  lease_owner?: string;
  signal_name?: string;
  protected_update?: unknown;
  protected_signal?: unknown;
}

/** Validation completion refusals that mean another attempt or worker owns the task now. */
const VALIDATION_FENCED = new Set([
  'update_validation_task_not_found',
  'duplicate_update_validation_completion',
  'update_validation_task_not_leased',
  'update_validation_lease_owner_mismatch',
  'stale_update_validation_completion',
  'update_validation_lease_expired',
  'update_validator_worker_lost',
]);

interface ActivityTask {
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
  retry_policy?: { max_attempts?: number | null; backoff_seconds?: number[] | null; non_retryable_error_types?: string[] | null } | null;
}

/** An activity from a poll, as the registration `token` got it. */
interface ActivityDelivery {
  task: ActivityTask;
  token: string;
  /** From `performance.now()`. */
  receivedAt: number;
  answer: Record<string, unknown>;
}

/** The Server took no causes with a failure: a worker of the workflow's type doesn't read them, or it finds the list invalid. */
const CAUSES_REFUSED: ReadonlySet<string> = new Set(['activity_failure_causes_reader_unavailable', 'invalid_activity_failure_causes']);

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

/** The commands that take no workflow sequence. */
const REPLIES: ReadonlySet<string> = new Set(['complete_update', 'fail_update', 'resolve_condition_wait']);
const WAITING_FOR_HISTORY = 'WorkflowTaskWaitingForHistory';

/** TypeScript handlers take any arguments: one variadic, optional parameter. */
const VARIADIC_PARAMETERS = [
  { name: 'input', position: 0, required: false, variadic: true, default_available: false, default: null, type: '', allows_null: true },
];
const MAX_BACKOFF_MS = 30_000;
/** Cap failed poll waits so workers return quickly once an outage ends. */
const MAX_POLL_BACKOFF_MS = 5_000;
const MIN_HEARTBEAT_SECONDS = 1;

function positiveInteger(name: string, value: number | undefined, fallback: number, minimum = 1): number {
  if (value === undefined) {
    return fallback;
  }
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new TypeError(`${name} must be an integer of at least ${minimum}`);
  }
  return value;
}

/** Resolves after `ms`, or early when `signal` aborts. Never rejects. */
function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted === true) {
      resolve();
      return;
    }
    const timer = setTimeout(done, ms);
    function done(): void {
      clearTimeout(timer);
      signal?.removeEventListener('abort', done);
      resolve();
    }
    signal?.addEventListener('abort', done, { once: true });
  });
}

/**
 * This process, as every registration and worker heartbeat names it: the
 * same for the life of the process, and another after a restart, even where
 * every process has ID 1. Without it the Server compares a held poll with
 * the registration's heartbeat time, so the worker's own heartbeat ends the
 * poll as stale.
 */
const PROCESS_METRICS = processMetrics(globalThis);

function processMetrics(host: { process?: { pid?: unknown }; performance?: { timeOrigin?: number } }): Readonly<Record<string, unknown>> {
  const pid = host.process?.pid;
  return Object.freeze({
    process_started_at: new Date(host.performance?.timeOrigin ?? Date.now()).toISOString(),
    ...(Number.isSafeInteger(pid) ? { process_id: pid } : {}),
  });
}

function backoff(attempt: number, maxMs = MAX_BACKOFF_MS): number {
  const base = Math.min(maxMs, 250 * 2 ** Math.min(attempt, 10));
  // Jitter only spreads retries out; it identifies nothing and need not be unpredictable.
  return base / 2 + Math.random() * (base / 2); // NOSONAR: retry jitter, not a security value
}

/** Whether a request failure is worth retrying (network, 5xx, 429). */
function retryable(error: unknown): boolean {
  if (error instanceof TransportError) {
    return error.code !== 'aborted';
  }
  if (error instanceof ServerError) {
    return error.status >= 500 || error.status === 429 || error.status === 408;
  }
  return false;
}

/** How long a request that only needs a short answer may take: a worker heartbeat, or a lease renewal. */
const HEARTBEAT_TIMEOUT_MS = 10_000;
/**
 * How often a running activity's lease is renewed at least. A shorter lease is
 * renewed when a third of it is over. The Python SDK has the same times.
 */
const LEASE_RENEWAL_MS = 30_000;
/** The least time a lease renewal waits for its answer, however little of the lease is left. */
const MIN_RENEWAL_TIMEOUT_MS = 1_000;
/** How long any other request may take, except a poll. */
const REQUEST_TIMEOUT_MS = 30_000;
/**
 * How long a request may take that a workflow task makes before it completes.
 * A cancelled scope has 30 seconds by default, and these requests are part of
 * them, so a lost answer must leave time for another attempt.
 */
const TASK_ROUTE_TIMEOUT_MS = 10_000;
/**
 * How long a worker that leaves the wait to the Server expects it to hold a
 * poll. The Server's default is 30 seconds, and it doesn't report its setting.
 */
const MAX_POLL_WAIT_SECONDS = 60;
/** How much longer than the Server's wait a poll's answer may take. */
const POLL_ANSWER_MARGIN_MS = 15_000;
/** How long one request to confirm a reserved activity, or to give it back, may take. */
const ADMISSION_TIMEOUT_MS = 3_000;
/** The registration capability of a worker that confirms an activity before it runs it. */
const ACTIVITY_DELIVERY = 'activity_delivery_release_v1';
/** How long a report is sent again when the claim names no lease expiry, and for a query or a validation, whose caller is waiting. */
const UNKNOWN_LEASE_MS = 60_000;
const CALLER_WAITS_MS = 10_000;
/** How long a payload transfer is tried again before the task fails. */
const PAYLOAD_RETRY_MS = 30_000;
/** The least time an activity's stop is asked about again, and reported when the run's cleanup time is unknown. The Server takes it after the claim's end too. */
const STOP_RETRY_MS = 60_000;
/** How long it is repeated at least when the run's cleanup time is known. The other SDKs share it. */
const STOP_CONFIRM_MS = 5_000;
/** How long running activities may finish at shutdown. Kubernetes gives a container 30 seconds, and the worker still has to report. */
const DEFAULT_SHUTDOWN_GRACE_MS = 25_000;
/** The least time a stopping worker keeps trying to deliver a report. */
const MIN_REPORT_DRAIN_MS = 5_000;
/** How long one request about a claimed task may take while the worker stops. */
const STOPPING_REQUEST_TIMEOUT_MS = 10_000;
/** The longest pause between two of those requests while the worker stops. */
const STOPPING_PAUSE_MS = 1_000;
/** How long a stopping worker waits for the answer when it closes a session or deregisters. */
const GOODBYE_TIMEOUT_MS = 5_000;
/** The same after an outcome got lost: the Server doesn't answer, and the platform soon kills the process. */
const GOODBYE_AFTER_LOSS_MS = 2_000;
const MAX_RETRY_AFTER_SECONDS = 60;
/** For how many steps the worker remembers that it warned about their arguments. */
const MAX_WARNED_ARGUMENTS = 10_000;
/** For how many runs the worker keeps outcomes of local activities that no completion has recorded yet. */
const MAX_KEPT_LOCAL_RUNS = 100;
/** What is reported for an activity that the end of the shutdown time interrupted. */
const WORKER_LOST: FailureReport = {
  type: 'worker_lost',
  message: 'The worker stopped before the activity produced an outcome',
  non_retryable: false,
  details: toEnvelope({ reason: 'worker_lost', cause: 'worker_shutdown' }),
};
/** Reasons that name an outage rather than a refusal of the request. */
const OUTAGE_REASONS: ReadonlySet<string> = new Set(['request_refused', 'server_error', 'storage_unavailable', 'backend_unavailable']);

/**
 * Whether the same request can be sent again after this failure: the network
 * lost it, or the Server or a proxy before it was briefly unavailable. A 503
 * decides nothing about the request, whatever reason it names, unless it says
 * that it isn't `retryable`. Any other refusal that names its own reason is
 * final unless it says `retryable`.
 */
function transient(error: unknown): boolean {
  if (error instanceof TransportError) {
    return error.code === 'request_failed';
  }
  if (error instanceof ExternalPayloadError) {
    // Without a cause, the namespace has no storage: trying again changes nothing.
    return error.retryable && error.cause !== undefined;
  }
  if (!(error instanceof ServerError) || (error.status < 500 && error.status !== 429 && error.status !== 408)) {
    return false;
  }
  const said = error.body?.['retryable'];
  return typeof said === 'boolean' ? said : error.status === 503 || OUTAGE_REASONS.has(error.reason);
}

/** The wait before the nth repeat: random, up to 250 ms doubling to 4 seconds, and at least what the Server asked for. The other SDKs share it. */
function repeatDelay(failures: number, error: unknown): number {
  const ceiling = Math.min(4_000, 250 * 2 ** Math.min(failures - 1, 4));
  const asked = error instanceof ServerError || error instanceof ExternalPayloadError ? (error.retryAfterSeconds ?? 0) : 0;
  return Math.max(ceiling * Math.random(), Math.min(asked, MAX_RETRY_AFTER_SECONDS) * 1_000); // NOSONAR: retry jitter, not a security value
}

/**
 * When a lease ends, on this process's monotonic clock: the time left between
 * two times of the Server's clock, counted from when the request was sent.
 * Null when the answer names no usable expiry.
 */
function leaseEnd(sentAt: number, expires: unknown, serverTime: unknown): number | null {
  const parse = (value: unknown): number => (typeof value === 'string' ? Date.parse(value) : Number.NaN);
  const now = parse(serverTime);
  const left = parse(expires) - (Number.isFinite(now) ? now : Date.now());
  return Number.isFinite(left) && left > 0 ? sentAt + left : null;
}

/** Whether the Server only reserves an activity for a worker that confirms it. */
function reservesActivities(served: Record<string, unknown> | null): boolean {
  const delivery = objectBlock(served?.[ACTIVITY_DELIVERY]);
  return delivery?.['supported'] === true && delivery['version'] === 1;
}

/** Whether a request about a claimed task is repeated after this failure. */
const undecided = (error: unknown): boolean => transient(error) || tokenRefused(error);

/**
 * Whether the Server didn't decide about a request of a running or stopped
 * activity: the network lost it, the Server or a proxy before it failed, or
 * the token was refused.
 */
function unanswered(error: unknown): boolean {
  return transient(error) || tokenRefused(error) || (error instanceof ServerError && (error.status >= 500 || error.status === 429 || error.status === 408));
}

/** The lease of a running activity, which the worker renews. */
interface LeaseRenewal {
  readonly controller: AbortController;
  readonly heldSession: HeldWorkerSession | null;
  timer: ReturnType<typeof setTimeout> | undefined;
  /** How many renewals in a row got no answer. */
  failures: number;
}

/** What a run waits for when it cancelled an activity: the request to confirm, and until when, on this process's monotonic clock. */
interface StopRequest {
  readonly id: string;
  readonly ends: number;
}

/** The stop that the status of an attempt asks to confirm, or null when the run waits for none. */
function stopRequest(answer: Record<string, unknown>): StopRequest | null {
  const receipt = answer['cancellation_acknowledgement'];
  if (receipt === null || typeof receipt !== 'object') {
    return null;
  }
  const { request_id: id, callback_state: state, cleanup_deadline_at: deadline } = receipt as Record<string, unknown>;
  if (typeof id !== 'string' || state !== 'unknown') {
    return null;
  }
  const left = typeof deadline === 'string' ? Date.parse(deadline) - Date.now() : Number.NaN;
  return { id, ends: performance.now() + (Number.isFinite(left) ? Math.max(left, STOP_CONFIRM_MS) : STOP_RETRY_MS) };
}

/** Settles as `request` does, but rejects when `signal` aborts, also if the request takes no notice of it. */
async function unlessAborted<T>(operation: string, request: Promise<T>, signal: AbortSignal): Promise<T> {
  const ended = Promise.withResolvers<never>();
  const onAbort = (): void => ended.reject(new TransportError(operation, 'aborted', 'the request was given up', signal.reason));
  if (signal.aborted) {
    onAbort();
  } else {
    signal.addEventListener('abort', onAbort, { once: true });
  }
  try {
    return await Promise.race([request, ended.promise]);
  } finally {
    signal.removeEventListener('abort', onAbort);
  }
}

/** Whether a report failed without the Server deciding about it. */
function undelivered(error: unknown): boolean {
  return transient(error) || tokenRefused(error) || (error instanceof TransportError && error.code === 'aborted');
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

/** One poll loop's request ID. The Server answers a repeated poll with the task it already leased to it. */
interface PollIdentity {
  id: string | null;
  token: string;
}

/** What stays the same when a task's completion is sent again: the command that made the task, or the task itself. */
function streamIdentity(task: WorkflowTask): string {
  return task.workflow_command_id ?? task.task_id;
}

/**
 * The run identity a query or validation task names, for `ctx.workflowId`
 * and `ctx.runId`. These tasks replay the run without a logger, so
 * `ctx.logger` writes nothing for them.
 */
function replayIdentity(task: { workflow_id?: unknown; run_id?: unknown }): { workflowId?: string; runId?: string } {
  return {
    ...(typeof task.workflow_id === 'string' ? { workflowId: task.workflow_id } : {}),
    ...(typeof task.run_id === 'string' ? { runId: task.run_id } : {}),
  };
}

/** A capability block of the cluster info, or null when it is not an object. */
function objectBlock(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' ? (value as Record<string, unknown>) : null;
}

/** Waits until fewer than `slots` tasks are in flight, or `stop` aborts. */
async function waitForSlot(inflight: ReadonlySet<Promise<void>>, slots: number, stop: AbortSignal): Promise<void> {
  while (inflight.size >= slots && !stop.aborted) {
    await Promise.race([...inflight, new Promise<void>((resolve) => stop.addEventListener('abort', () => resolve(), { once: true }))]);
  }
}

/** Whether a poll failure is a refusal that will not change: the protocol. For a refused token, {@link TokenRefusals} decides. */
function permanentPollRefusal(error: unknown): boolean {
  return error instanceof ServerError && !retryable(error) && error.status !== 409 && error.status !== 404 && error.reason === 'unsupported_protocol_version';
}

/** Whether the Server itself refuses a registration, so that trying again changes nothing. A proxy's answer names no reason. */
function registrationRefused(error: unknown): boolean {
  return error instanceof ServerError && !retryable(error) && !tokenRefused(error) && error.reason !== 'request_refused';
}

/** A validation rejection for a failure of this worker rather than of the update. */
function validationWorkerFailure(message: string): Record<string, unknown> {
  return { reason: 'update_validation_worker_failed', message: message.slice(0, 4096) };
}

/**
 * Replays the run and runs the update's validator: null approves the update,
 * a failure rejects it.
 */
async function validationOutcome(
  task: UpdateValidationTask,
  run: WorkflowRun,
  name: string,
  longs: LongDecoding,
  turns: WorkflowTurns | undefined,
): Promise<Record<string, unknown> | null> {
  const replayed = await run.activate(Array.isArray(task.history_events) ? task.history_events : [], { readOnly: true }, undefined, turns);
  if (replayed.outcome === 'refused' || replayed.outcome === 'nondeterminism') {
    const message = replayed.outcome === 'refused' ? replayed.refusal.message : replayed.nondeterminism.message;
    return validationWorkerFailure(`the run could not be replayed for the validator: ${message}`);
  }
  let args: unknown[];
  try {
    args = decodeArguments(task.update_arguments, { longs });
  } catch (error) {
    return { message: `the update arguments could not be decoded: ${error instanceof Error ? error.message : String(error)}`.slice(0, 4096) };
  }
  return verdictFailure(run.validateUpdate(name, args), name);
}

/** The rejection a validator's verdict asks for, or null to approve the update. */
function verdictFailure(verdict: ReturnType<WorkflowRun['validateUpdate']>, name: string): Record<string, unknown> | null {
  if (!verdict.found) {
    return validationWorkerFailure(`the workflow set no validator for update ${name}`);
  }
  if (verdict.fault !== undefined) {
    return { reason: 'update_validation_worker_failed', type: 'UpdateValidatorError', message: verdict.fault };
  }
  if (!('rejection' in verdict)) {
    return null;
  }
  const error = verdict.rejection;
  const classified = classifyFailure(error);
  const reported = classified === null ? error : classified.failure;
  const said = reported instanceof Error ? reported.message : String(reported);
  const message = said.trim() === '' ? `the validator rejected update ${name}` : said;
  let type: string | undefined;
  if (classified !== null) {
    type = classified.failure.type;
  } else if (error instanceof Error) {
    type = error.name;
  }
  return { message: message.slice(0, 4096), ...(type === undefined ? {} : { type }) };
}

/** Why an activity attempt's controller aborted, when it aborted with an ActivityStopped. */
function stopReason(controller: AbortController): ActivityStopped | undefined {
  const reason: unknown = controller.signal.aborted ? controller.signal.reason : undefined;
  return reason instanceof ActivityStopped ? reason : undefined;
}

/**
 * Heartbeat refusals that mean this worker has to register again. Any other
 * 404, such as a proxy's while the Server is down, does not.
 */
const REGISTRATION_LOST = new Set(['stale_worker_registration', 'lease_credential_mismatch', 'worker_not_registered', 'worker_registration_superseded']);

function registrationLost(error: unknown): boolean {
  return error instanceof ServerError && REGISTRATION_LOST.has(error.reason);
}

/** Whether the Server has no record of this worker, for example because its database is empty. */
function workerUnknown(error: unknown): boolean {
  return error instanceof ServerError && error.reason === 'worker_not_registered';
}

/** Refusals that mean this workflow task claim is no longer the current one. */
const CLAIM_LOST = new Set(['workflow_task_attempt_mismatch', 'lease_owner_mismatch', 'lease_expired', 'stale_worker_registration', 'run_closed', 'task_not_found']);

function claimLost(error: unknown): boolean {
  return error instanceof LocalClaimLost || (error instanceof ServerError && (error.status === 409 || error.status === 404) && CLAIM_LOST.has(error.reason));
}

/** Whether a refused completion means that the task isn't this worker's to report: another claim holds it, or it's already settled. */
function taskSettled(error: ServerError): boolean {
  return claimLost(error) || registrationLost(error) || error.reason === 'task_not_leased' || error.reason === 'conflicting_completion';
}

/**
 * The workflow task's claim ended while a local activity ran: its lease could
 * not be renewed, or the worker shut down.
 * Nothing is reported; the Server reclaims the task once its lease expires,
 * and the next task runs the local activity again.
 */
class LocalClaimLost extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'LocalClaimLost';
  }
}

/** The claim of the workflow task that runs a local activity. */
interface LocalClaim {
  /** Renews the lease, and notes when the run was cancelled. Throws when the claim is over. */
  readonly renew: () => Promise<void>;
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

/** How often a running local activity renews its workflow task's lease, as the Go and Rust SDKs do. */
const LOCAL_LEASE_RENEWAL_MS = 1_000;
/** How long before its lease ends a local activity stops when the Server gives no answer to a renewal. */
const LOCAL_LEASE_MARGIN_MS = 1_000;
/** The protocol version from which Native accepts `local_activities`. */
const LOCAL_ACTIVITIES_PROTOCOL_VERSION = '1.18';

/**
 * A local attempt's id: the same for a retried completion of the same task
 * attempt, as Go and Rust derive it (a SHA-256 of the task, its attempt, the
 * command and the attempt number).
 */
async function localAttemptId(taskId: string, taskAttempt: number, sequence: number, number: number): Promise<string> {
  const source = `${taskId}\u0000${taskAttempt}\u0000${sequence}\u0000${number}`;
  return (await sha256Hex(source)) ?? source.replaceAll('\u0000', ':').slice(0, 255);
}

/** Names a registration in logs without exposing its token, as the PHP SDK does. */
async function registrationLabel(token: string): Promise<string | undefined> {
  return (await sha256Hex(token))?.slice(0, 12);
}

/** The SHA-256 of a string in hex, or undefined where the runtime has no Web Crypto digest. */
async function sha256Hex(source: string): Promise<string | undefined> {
  const subtle = (globalThis as { crypto?: { subtle?: { digest?: (algorithm: string, data: Uint8Array) => Promise<ArrayBuffer> } } }).crypto?.subtle;
  if (typeof subtle?.digest !== 'function') {
    return undefined;
  }
  const digest = new Uint8Array(await subtle.digest('SHA-256', new TextEncoder().encode(source)));
  return [...digest].map((byte) => byte.toString(16).padStart(2, '0')).join('');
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

/** Workflow code left a rejected promise behind that nothing handles. */
class UnhandledWorkflowRejection extends Error {
  readonly reason: unknown;

  constructor(reason: unknown) {
    super(`workflow code left a promise that rejected and that nothing handles: ${describeReason(reason)}`);
    this.name = 'UnhandledWorkflowRejection';
    this.reason = reason;
  }
}

/** Resolves in a later turn, after Node.js has reported the rejections of this one. */
function macrotask(): Promise<void> {
  return new Promise((resolve) => {
    setImmediate(resolve);
  });
}

/** An error's name and message, or the value as text. Never throws. */
function describeReason(reason: unknown): string {
  try {
    return String(reason);
  } catch {
    return 'a value that has no text form';
  }
}

/** An error's stack without the calls inside this SDK and Node.js, which say nothing about the author's code. */
function ownStack(stack: unknown): unknown {
  if (typeof stack !== 'string') {
    return stack;
  }
  let sdk: string;
  try {
    sdk = new URL('..', import.meta.url).href;
  } catch {
    return stack; // a CommonJS bundle has no import.meta.url
  }
  const lines = stack.split('\n');
  const isCall = (line: string): boolean => /^\s+at /.test(line);
  const own = lines.filter((line) => !isCall(line) || !(line.includes(sdk) || line.includes('(node:') || line.includes('at node:') || line.includes('async node:') || /\((?:<anonymous>|native)\)$/.test(line)));
  // Without a line of its own, as in a bundle, the whole stack is worth more.
  return own.some(isCall) ? own.join('\n') : stack;
}

/** The stack of a rejection's reason for the log, or its text. */
function reasonStack(reason: unknown): string {
  return reason instanceof Error && typeof reason.stack === 'string' ? reason.stack : describeReason(reason);
}

/** The heartbeats a running local attempt has recorded, and whether it may still record them. */
interface LocalBeats {
  active: boolean;
  last: number;
  elapsed: number;
  reports: LocalActivityHeartbeatReport[];
  overflow: boolean;
}

/** Records one heartbeat of a local attempt, or throws once it has used its heartbeat budget. */
function recordLocalHeartbeat(beats: LocalBeats, signal: AbortSignal, budget: number, started: number, progress: HeartbeatOptions): void {
  if (!beats.active || signal.aborted) {
    return;
  }
  if (beats.reports.length >= budget) {
    beats.overflow = true;
    throw new Error(`local_activity_heartbeat_limit_exceeded: a local activity records at most ${MAX_LOCAL_HEARTBEATS} heartbeats`);
  }
  const now = Date.now();
  beats.elapsed = Math.max(beats.elapsed, now - started);
  const details: Record<string, unknown> = {};
  for (const key of ['message', 'current', 'total', 'unit', 'details'] as const) {
    if (progress[key] !== undefined) {
      details[key] = snapshot(progress[key]);
    }
  }
  beats.reports.push(Object.keys(details).length === 0 ? { elapsed_ms: beats.elapsed } : { elapsed_ms: beats.elapsed, details });
  beats.last = now;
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
  const wait = next === null ? LOCAL_LEASE_RENEWAL_MS : Math.min(next - Date.now(), LOCAL_LEASE_RENEWAL_MS);
  return { next, kind, wait };
}

/**
 * Whether the nearest deadline is still ahead (`running`), passed
 * (`passed`), or was a heartbeat deadline a heartbeat since moved
 * (`extended`).
 */
function localDeadlineState(request: LocalActivityRequest, next: number | null, kind: string, lastBeat: number): 'running' | 'passed' | 'extended' {
  if (next === null || Date.now() < next) {
    return 'running';
  }
  if (kind === 'heartbeat' && request.heartbeat_timeout !== undefined && lastBeat + request.heartbeat_timeout * 1000 > Date.now()) {
    return 'extended';
  }
  return 'passed';
}

/** Renews the workflow task's lease; when that fails, stops the attempt and rethrows. */
async function renewOrStop(renew: () => Promise<void>, controller: AbortController): Promise<void> {
  try {
    await renew();
  } catch (error) {
    controller.abort(new ActivityStopped('lease_lost', error instanceof Error ? error.message : String(error)));
    throw error;
  }
}

/**
 * Asks for the first history page as it is now. Without a token, a Server with
 * workflow turns answers with the history as it was when the task was claimed.
 */
const HISTORY_START_TOKEN = 'MA==';

/** The delivery-pending reasons after which a scope delivery is retried within the claim. */
const STOP_PENDING = 'cancellation_scope_activity_stop_not_acknowledged';
/**
 * How long a scope delivery waits within one claim for an activity to
 * acknowledge its stop when the claim names no lease expiry. With one, it
 * waits until five seconds before the lease expires, as Go does: Native does
 * not wake a run whose held scope delivery is acknowledged after the claim
 * ended (durable-workflow/server#1946).
 */
const STOP_PENDING_BUDGET_MS = 25_000;
const STOP_PENDING_LEASE_MARGIN_MS = 5_000;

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

const UNSUPPORTED_PATCH_MESSAGE = 'Worker lacks support for this patch.';

/** The failure of a task whose workflow code the SDK refuses. No kind is a reason for which the Server takes the run for one that cannot be replayed. */
function refusalFault({ kind, message }: { readonly kind: RefusalKind; readonly message: string }): WorkflowTaskFault {
  return { type: `WorkflowRefusal:${kind}`, message, reason: kind };
}

/** The failure fields that release a task to a worker that declares the recorded staged patch. */
function unsupportedPatch(error: UnsupportedWorkflowPatchError): Record<string, unknown> {
  return { reason: UNSUPPORTED_PATCH, message: UNSUPPORTED_PATCH_MESSAGE, change_id: error.changeId, recorded_version: error.recordedVersion };
}

/**
 * Stale answers in a row, each after a heartbeat the Server accepted, that
 * make the worker register again after all, so it cannot stay without work.
 */
const MAX_CONFIRMED_STALE_POLLS = 10;

const MAX_REREGISTRATION_DELAY_MS = 60_000;

/** What to do about a run that replay can't follow. The Server tries it again from time to time, and when a new worker registers. */
const CHANGED_CODE_ADVICE =
  'The workflow code no longer does what this run already did. Keep the old steps for such runs with ctx.patched() (https://durable-workflow.com/docs/features/versioning/) and restart the worker; the run then goes on by itself';
/** The same if only a step's arguments differ. */
const CHANGED_ARGUMENTS_ADVICE = 'Deploy workflow code that passes the recorded arguments; the run then goes on by itself';

/**
 * The wait before the nth registration in a row that replaces a lost one:
 * none, then 1 second doubling to a minute, less up to 20% of jitter. The PHP
 * SDK has the same schedule.
 */
function reregistrationDelay(recovery: number): number {
  if (recovery === 1) {
    return 0;
  }
  const jitter = 0.8 + 0.2 * Math.random(); // NOSONAR: retry jitter, not a security value
  return Math.round(Math.min(MAX_REREGISTRATION_DELAY_MS, 1_000 * 2 ** Math.min(recovery - 2, 6)) * jitter);
}

/**
 * A worker for one task queue. Call `run()` and abort its signal to stop.
 *
 * ```ts
 * const worker = new Worker({
 *   endpoint: 'http://localhost:8080',
 *   token: process.env.DW_WORKER_TOKEN,
 *   taskQueue: 'orders',
 *   workflows: [fulfil],
 *   activities: [chargeActivity],
 * });
 * const shutdown = new AbortController();
 * process.once('SIGINT', () => shutdown.abort());
 * process.once('SIGTERM', () => shutdown.abort());
 * await worker.run({ signal: shutdown.signal });
 * ```
 */
export class Worker {
  /** The worker id (the `workerId` option, or a random `ts-` id). */
  readonly workerId: string;
  /** The task queue this worker polls. */
  readonly taskQueue: string;
  readonly #transport: HttpTransport;
  readonly #refusedTokenTimeout: number;
  readonly #changedArguments: 'off' | 'warn' | 'block';
  /** The steps that `changedArguments: 'warn'` has logged, as run ID and sequence. */
  readonly #warnedArguments = new Set<string>();
  /**
   * How local activities ended, by run ID and then by sequence and call, until
   * their workflow task ends. If its lease ran out first, the outcome stays for
   * the next task of the run. An activity that blocks the event loop for longer
   * than the lease would otherwise run again and again.
   */
  readonly #localOutcomes = new Map<string, Map<string, LocalActivityReport>>();
  /** Set while the worker runs with a registration. */
  #refusals: TokenRefusals | null = null;
  readonly #options: WorkerOptions;
  readonly #workflows = new Map<string, WorkflowDefinition<readonly unknown[], unknown>>();
  readonly #activities = new Map<string, ActivityImplementation<readonly unknown[], unknown>>();
  readonly #logger: WorkerLogger;
  readonly #cache: RunCache;
  readonly #sticky = new StickyState({
    onEvict: (runId) => {
      this.#cache.evict(runId);
    },
  });
  readonly #stickyCapacity: number;
  readonly #stickyTtlSeconds: number;
  readonly #workerSessionsConfig: NormalizedWorkerSessionsConfig | null;
  readonly #sessions: WorkerSessionManager | null;
  readonly #payloads: ExternalPayloads;
  #registration: Registration | null = null;
  /** The staged patches this worker declares, or null when it did not opt in. */
  readonly #supportedPatches: ReadonlySet<string> | null;
  /** Whether the registration negotiated staged patches: workflow tasks then run at protocol 1.24. */
  #stagedPatches = false;
  #registering: Promise<Registration> | null = null;
  #reregistering: Promise<void> | null = null;
  /** The token of a registration known to be lost; it stays the current one until the worker has registered again. */
  #lostToken: string | null = null;
  /** Lost registrations replaced in a row; a heartbeat accepted a full interval after the last one resets it. */
  #recoveries = 0;
  #recoveredAt = 0;
  /** Whether the last poll was refused: accepted heartbeats alone don't show that the registration works. */
  #pollRefused = false;
  /** The Server's refusal of a new registration, which ends the worker as it does at its start. */
  #registrationRefusal: unknown = null;
  /** Set once another process has registered this worker's id, which ends the worker. */
  #idInUse: WorkerIdInUseError | null = null;
  /** The heartbeat that checks a registration a poll called stale. */
  #confirming: Promise<void> | null = null;
  /** Stale answers since a poll was last held or given a task. */
  #confirmedStalePolls = 0;
  /** The limits of the failure causes the Server takes, or null when it is set to take none. */
  #causeLimits: CauseLimits | null = null;
  #reservesActivities = false;
  #causesWarned = false;
  /** The attempts that have an outcome. */
  readonly #reported = new WeakSet<ActivityTask>();
  /** When the shutdown grace period of a stopping worker is over. */
  #stopEnds = 0;
  /** What a stopping worker couldn't report, with the last failure. */
  #lost: { outcome: LostActivityOutcome; error: unknown }[] = [];
  #running = false;
  #stop: AbortController | null = null;
  /** Aborts when a stopping worker runs nothing any more, and closes the polls that are still open. */
  #polls: AbortController | null = null;
  /** Tasks of every kind that run now. */
  #runningTasks = 0;
  /** Whether the worker is stopping and its activities had their grace period. */
  #graceOver = false;
  #activityControllers = new Map<AbortController, ActivityTask>();
  /** Activities that were stopped because the Server has no record of them. */
  readonly #unknownTasks = new WeakSet<ActivityTask>();
  /** Running local attempts and backoffs; shutdown aborts them after the grace period. */
  #localControllers = new Set<AbortController>();
  /** Event types already logged as passed over. */
  readonly #passedOver = new Set<string>();
  /** Takes the rejections that workflow and activity code leaves behind, while the worker runs. */
  #rejections: RejectionScope | null = null;
  /** The owner of the promises that each run's workflow code creates, and the first one it left behind. */
  readonly #runOwners = new WeakMap<WorkflowRun, { owner: RejectionOwner; left: UnhandledWorkflowRejection | null }>();
  #activeWorkflowTasks = 0;
  #activeActivityTasks = 0;
  /** When each claimed task's lease ends, on the monotonic clock; heartbeats move it. */
  readonly #leases = new WeakMap<object, number>();
  /** Running activities whose lease the worker renews. */
  readonly #renewals = new Map<ActivityTask, LeaseRenewal>();
  /** Activities whose last heartbeat or lease renewal got no answer. */
  readonly #missedHeartbeats = new WeakSet<ActivityTask>();

  constructor(options: WorkerOptions) {
    this.#transport = new HttpTransport(options, (operation, status, refusal) => this.#refusals?.note(operation, status, refusal));
    this.#options = options;
    if (typeof options.taskQueue !== 'string' || options.taskQueue === '') {
      throw new TypeError('a worker needs a task queue');
    }
    this.taskQueue = options.taskQueue;
    this.workerId = options.workerId ?? `ts-${randomUUID()}`;
    this.#logger = options.logger ?? CONSOLE_LOGGER;
    this.#changedArguments = options.changedArguments ?? 'off';
    if (!['off', 'warn', 'block'].includes(this.#changedArguments)) {
      throw new TypeError("changedArguments must be 'off', 'warn' or 'block'");
    }
    this.#refusedTokenTimeout = options.refusedTokenTimeout ?? 300;
    if (!Number.isFinite(this.#refusedTokenTimeout) || this.#refusedTokenTimeout < 0) {
      throw new TypeError('refusedTokenTimeout must be a number of seconds of at least 0');
    }
    for (const definition of options.workflows ?? []) {
      if (definition === null || typeof definition !== 'object' || definition.kind !== 'workflow') {
        throw new TypeError('options.workflows takes definitions from defineWorkflow(name, run)');
      }
      if (this.#workflows.has(definition.name)) {
        throw new TypeError(`workflow ${definition.name} is registered twice`);
      }
      this.#workflows.set(definition.name, definition as unknown as WorkflowDefinition<readonly unknown[], unknown>);
    }
    for (const implementation of options.activities ?? []) {
      if (implementation === null || typeof implementation !== 'object' || implementation.kind !== 'activity-implementation') {
        throw new TypeError('options.activities takes implementations from implementActivity(reference, run)');
      }
      if (this.#activities.has(implementation.name)) {
        throw new TypeError(`activity ${implementation.name} is registered twice`);
      }
      this.#activities.set(implementation.name, implementation as unknown as ActivityImplementation<readonly unknown[], unknown>);
    }
    if (this.#workflows.size === 0 && this.#activities.size === 0) {
      throw new TypeError('a worker needs at least one workflow or activity');
    }
    positiveInteger('maxConcurrentWorkflowTasks', options.maxConcurrentWorkflowTasks, 4);
    positiveInteger('maxConcurrentActivityTasks', options.maxConcurrentActivityTasks, 8);
    this.#stickyCapacity = positiveInteger('stickyCacheSize', options.stickyCacheSize, 100, 0);
    this.#stickyTtlSeconds = positiveInteger('stickyCacheTtlSeconds', options.stickyCacheTtlSeconds, DEFAULT_STICKY_TTL_SECONDS, 1);
    if (this.#stickyTtlSeconds > MAX_STICKY_TTL_SECONDS) {
      throw new TypeError(`stickyCacheTtlSeconds must be at most ${MAX_STICKY_TTL_SECONDS}`);
    }
    this.#cache = new RunCache(this.#stickyCapacity, (evictedRunId) => {
      this.#sticky.noteCapacityEviction(evictedRunId);
    });
    this.#workerSessionsConfig = normalizeWorkerSessionsOptions(options.workerSessions);
    this.#supportedPatches = options.supportedPatchIds === undefined ? null : checkStagedPatchIds('supportedPatchIds', options.supportedPatchIds);
    this.#sessions = this.#workerSessionsConfig === null ? null : new WorkerSessionManager(this.#workerSessionsConfig.maxConcurrentSessions);
    this.#payloads = new ExternalPayloads(this.#transport, options.externalPayloads ?? {});
  }

  /** The current registration, once `run()` has registered. */
  get registration(): Registration | null {
    return this.#registration;
  }

  /** Stops the worker as if its run signal had aborted. */
  shutdown(): void {
    this.#stop?.abort();
  }

  /**
   * Registers, polls until the signal aborts, then drains: in-flight
   * workflow tasks finish, running activities get the grace period and then
   * an aborted signal, and the worker deregisters. Resolves when it is done.
   * Rejects with an {@link ActivityOutcomesLostError} when the Server didn't
   * take the outcome of a finished activity before the worker had to stop,
   * and with a {@link WorkerIdInUseError} when another process registered this
   * worker's id.
   */
  async run(options: WorkerRunOptions = {}): Promise<void> {
    if (this.#running) {
      throw new Error('this worker is already running');
    }
    this.#running = true;
    this.#idInUse = null;
    const stop = new AbortController();
    this.#stop = stop;
    const polls = new AbortController();
    this.#polls = polls;
    this.#graceOver = false;
    this.#lost = [];
    stop.signal.addEventListener('abort', () => {
      this.#stopEnds = performance.now() + (this.#options.activityShutdownGraceMs ?? DEFAULT_SHUTDOWN_GRACE_MS);
    }, { once: true });
    const external = options.signal;
    const onAbort = (): void => {
      stop.abort();
    };
    if (external?.aborted === true) {
      stop.abort();
    } else {
      external?.addEventListener('abort', onAbort, { once: true });
    }
    const rejections = this.#options.unhandledRejections === 'process' ? null : openRejectionScope();
    this.#rejections = rejections;
    try {
      try {
        await this.#register(stop.signal);
      } catch (error) {
        if (stop.signal.aborted && (retryable(error) || (error instanceof TransportError && error.code === 'aborted'))) {
          // Stopped before it was registered: nothing is left to do.
          return;
        }
        throw error;
      }
      if (stop.signal.aborted) {
        return;
      }
      let refused: ServerError | null = null;
      this.#refusals = new TokenRefusals(
        this.#refusedTokenTimeout,
        (error) => this.#logger.error?.("the Server refuses the worker's token; trying again", { error: String(error), stopsAfterSeconds: this.#refusedTokenTimeout }),
        (error) => {
          refused ??= error;
          stop.abort();
        },
      );
      stop.signal.addEventListener('abort', () => {
        this.#closeIdlePolls();
        void this.#drain(polls.signal);
      }, { once: true });
      const loops: Promise<void>[] = [this.#heartbeatLoop(stop.signal)];
      if (this.#workflows.size > 0) {
        loops.push(
          this.#pollLoop(
            'workflow',
            positiveInteger('maxConcurrentWorkflowTasks', this.#options.maxConcurrentWorkflowTasks, 4),
            stop.signal,
            (signal, poll) => this.#pollWorkflowTask(signal, poll),
            (task) => this.#handleWorkflowTask(task),
          ),
        );
      }
      if ([...this.#workflows.values()].some((definition) => definition.queries.length > 0)) {
        loops.push(
          this.#pollLoop(
            'query',
            2,
            stop.signal,
            (signal, poll) => this.#pollQueryTask(signal, poll),
            (task) => this.#handleQueryTask(task),
          ),
        );
      }
      if (this.#validates()) {
        loops.push(
          this.#pollLoop(
            'update validation',
            2,
            stop.signal,
            (signal, poll) => this.#pollValidationTask(signal, poll),
            (task) => this.#handleValidationTask(task),
          ),
        );
      }
      if (this.#activities.size > 0) {
        loops.push(
          this.#pollLoop(
            'activity',
            positiveInteger('maxConcurrentActivityTasks', this.#options.maxConcurrentActivityTasks, 8),
            stop.signal,
            (signal, poll) => this.#pollActivityTask(signal, poll),
            (delivery) => this.#handleActivityDelivery(delivery),
          ),
        );
      }
      // Activities still run while the worker drains, so their sessions'
      // leases are renewed until the last one has finished.
      const drained = new AbortController();
      const renewals = this.#sessions === null ? null : this.#sessionRenewalLoop(drained.signal);
      const failures: unknown[] = [];
      await Promise.all(
        loops.map((loop) =>
          loop.catch((error: unknown) => {
            // One loop that cannot go on stops the worker: the others drain
            // before it closes its sessions and deregisters.
            failures.push(error);
            stop.abort();
          }),
        ),
      );
      drained.abort();
      await renewals;
      const ended = this.#endedByOther() ?? refused ?? failures[0];
      if (ended !== undefined) {
        throw ended;
      }
      if (this.#lost.length > 0) {
        throw new ActivityOutcomesLostError(this.#lost.map(({ outcome }) => outcome), { cause: this.#lost.at(-1)?.error });
      }
    } finally {
      this.#refusals = null;
      external?.removeEventListener('abort', onAbort);
      this.#cache.clear();
      this.#sticky.clear();
      if (this.#endedByOther() === null) {
        await this.#closeAllHeldSessions();
        await this.#deregister();
      } else {
        // The registration belongs to the other process now.
        this.#sessions?.clear();
        this.#registration = null;
      }
      rejections?.close();
      this.#rejections = null;
      this.#running = false;
      this.#stop = null;
    }
  }

  // ------------------------------------------------------------ registration

  async #register(signal: AbortSignal): Promise<Registration> {
    if (this.#registering !== null) {
      return this.#registering;
    }
    this.#registering = this.#registerWithRetry(signal);
    try {
      return await this.#registering;
    } finally {
      this.#registering = null;
    }
  }

  /** Registers, retrying a retryable failure with backoff until `signal` aborts. */
  async #registerWithRetry(signal: AbortSignal): Promise<Registration> {
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.#registerOnce(signal);
      } catch (error) {
        // A worker that already ran waits for its token to work again.
        if (signal.aborted || !(retryable(error) || (this.#refusals !== null && tokenRefused(error)))) {
          throw error;
        }
        this.#logger.warn?.('worker registration failed; retrying', { error: String(error) });
        await sleep(backoff(attempt), signal);
        if (signal.aborted) {
          throw error;
        }
      }
    }
  }

  /** One registration request; throws what the request throws. */
  async #registerOnce(signal: AbortSignal): Promise<Registration> {
    if (this.#registration === null) {
      await this.#checkServer(signal);
    }
    const body = this.#registrationBody();
    const offerPatches = this.#workflows.size > 0 && this.#supportedPatches !== null;
    if (offerPatches) {
      const manifest = body['capability_manifest'] as Record<string, unknown>;
      manifest[WORKFLOW_TURNS] = { supported: true, minimum_protocol_version: WORKFLOW_TURNS_PROTOCOL_VERSION };
      manifest[STAGED_PATCHES] = { supported: true, minimum_protocol_version: WORKFLOW_TURNS_PROTOCOL_VERSION };
      body['supported_patch_ids'] = [...(this.#supportedPatches as ReadonlySet<string>)];
    }
    const avroJson = this.#workflows.size > 0 ? await this.#transport.avroJsonResponsesFlag() : null;
    if (avroJson !== null) {
      (body['capabilities'] as string[]).push(avroJson);
    }
    const answer = await this.#transport.request<Record<string, unknown>>('register worker', '/worker/register', {
      plane: 'worker',
      body,
      timeoutMs: REQUEST_TIMEOUT_MS,
      signal,
    });
    const token = answer['registration_token'];
    if (typeof token !== 'string' || token === '') {
      throw new TransportError('register worker', 'invalid_response', 'registration returned no registration_token');
    }
    const interval = answer['heartbeat_interval_seconds'];
    this.#stagedPatches = offerPatches && answer['protocol_version'] === WORKFLOW_TURNS_PROTOCOL_VERSION;
    this.#registration = Object.freeze({
      workerId: this.workerId,
      registrationToken: token,
      heartbeatIntervalSeconds: typeof interval === 'number' && interval >= MIN_HEARTBEAT_SECONDS ? interval : 10,
    });
    const served = objectBlock(answer['server_capabilities']);
    this.#causeLimits = causeLimits(served?.['activity_failure_cause_chain']);
    this.#reservesActivities = reservesActivities(served);
    this.#logger.info?.('worker registered', { workerId: this.workerId, taskQueue: this.taskQueue });
    return this.#registration;
  }

  /**
   * Checks the version that `GET /api/cluster/info` names, once for the whole
   * worker, before its first registration, and notes what the registration
   * itself depends on.
   */
  async #checkServer(signal: AbortSignal): Promise<void> {
    let info: Record<string, unknown> = {};
    let refusal: unknown;
    try {
      info = await this.#transport.request<Record<string, unknown>>('read the Server version', '/cluster/info', { plane: 'control', signal, timeoutMs: REQUEST_TIMEOUT_MS });
    } catch (error) {
      if (signal.aborted || retryable(error) || tokenRefused(error)) {
        throw error;
      }
      refusal = error;
    }
    checkServerVersion(info['version'], this.#transport.endpoint, refusal);
    this.#reservesActivities = reservesActivities(objectBlock(objectBlock(info['worker_protocol'])?.['server_capabilities']));
  }

  /** What workflow code can't use on this worker. */
  #missing(): readonly HostFeature[] {
    return this.#workerSessionsConfig === null ? ['worker_sessions'] : [];
  }

  /**
   * The protocol version of a workflow-task poll, history page, scope-prefix
   * checkpoint, completion or failure: 1.24 once staged patches are
   * negotiated, whatever the request carries; otherwise `needed`, or the base
   * version. Native refuses 1.24 on every other workflow-task route.
   */
  #workflowProtocol(needed?: string): { protocolVersion?: string } {
    const version = this.#stagedPatches ? WORKFLOW_TURNS_PROTOCOL_VERSION : needed;
    return version === undefined ? {} : { protocolVersion: version };
  }

  /** The engine options for this worker's staged patches. */
  #patchOptions(): { stagedPatchIds?: readonly string[] } {
    return this.#supportedPatches === null ? {} : { stagedPatchIds: [...this.#supportedPatches] };
  }

  #stickyEnabled(): boolean {
    return this.#workflows.size > 0 && this.#stickyCapacity > 0;
  }

  #stickyBuildId(): string {
    return this.#options.buildId ?? SDK_IDENTITY;
  }

  #registrationBody(): Record<string, unknown> {
    const stickyEnabled = this.#stickyEnabled();
    const body: Record<string, unknown> = {
      worker_id: this.workerId,
      task_queue: this.taskQueue,
      runtime: 'typescript',
      sdk_version: SDK_IDENTITY,
      process_metrics: PROCESS_METRICS,
      supported_workflow_types: [...this.#workflows.keys()],
      supported_activity_types: [...this.#activities.keys()],
      capabilities: [
        'lease_registration_token',
        'parallel_group_policies',
        'query_tasks',
        'workflow_updates',
        'cooperative_cancellation',
        'activity_cancellation_acknowledgement',
        'memo_upserts',
        'typed_search_attributes',
        ...(this.#activities.size > 0 && this.#reservesActivities ? [ACTIVITY_DELIVERY] : []),
      ],
      workflow_command_contracts: this.#commandContracts(),
      capability_manifest: {
        // A worker that runs workflows can run their local activities.
        local_activities: { supported: this.#workflows.size > 0, minimum_protocol_version: LOCAL_ACTIVITIES_PROTOCOL_VERSION },
        worker_sessions:
          this.#workerSessionsConfig !== null
            ? { supported: true, minimum_protocol_version: WORKER_SESSIONS_PROTOCOL_VERSION }
            : { supported: false },
        sticky_execution: stickyEnabled ? { supported: true, minimum_protocol_version: STICKY_EXECUTION_PROTOCOL_VERSION } : { supported: false },
        parallel_group_policies: { supported: true, version: 1, policies: ['propagate', 'cancel_remaining', 'settle'] },
      },
    };
    if (this.#workerSessionsConfig !== null) {
      (body['capabilities'] as string[]).push('worker_sessions', ...this.#workerSessionsConfig.capabilities);
      body['max_concurrent_worker_sessions'] = this.#workerSessionsConfig.maxConcurrentSessions;
    }
    if (stickyEnabled) {
      (body['capabilities'] as string[]).push('sticky_execution', 'sticky_history_suffix');
    }
    if (this.#activities.size > 0) {
      // Retry attempts carry the last heartbeat details of earlier attempts
      // only for a worker that declares this.
      (body['capabilities'] as string[]).push('activity_heartbeat_resume');
    }
    if (this.#validates()) {
      (body['capabilities'] as string[]).push('update_validation_tasks');
    }
    if (this.#workflows.size > 0) {
      // Workflow code reads the causes of a failure as `ActivityFailure.causes`.
      // A run's cancellation may arrive while the run waits for a service operation.
      (body['capabilities'] as string[]).push('local_activities', 'activity_failure_cause_chain_reader', 'nexus_cooperative_cancellation');
      // Timeout cleanup arrives as the run's cooperative cancellation, which
      // this worker delivers, so it takes it, as the Go, PHP, Python and Rust
      // SDKs do. Native admits a start that reserves cleanup time only when
      // a live worker on its queue declares it.
      (body['capabilities'] as string[]).push('timeout_cleanup');
      // Message streams arrive as Native's reserved signal; this worker
      // receives them and reports cursors and waits with each completion.
      (body['capabilities'] as string[]).push('message_streams');
      const manifest = body['capability_manifest'] as Record<string, unknown>;
      manifest['timeout_cleanup'] = { supported: true, minimum_protocol_version: WORKER_PROTOCOL_VERSION, version: 1 };
      // Native acknowledges this entry with protocol 1.21, which the worker
      // sends only on the requests that carry a target build.
      manifest['continue_as_new_target_build'] = { supported: true, minimum_protocol_version: TARGET_BUILD_PROTOCOL_VERSION };
    }
    const fingerprints = this.#definitionFingerprints();
    if (Object.keys(fingerprints).length > 0) {
      body['workflow_definition_fingerprints'] = fingerprints;
      // A run Native pinned to another revision reaches this worker only when
      // no worker with that revision is live. The worker refuses entry input
      // it cannot decode by failing the workflow task, never the run, and
      // replay refuses commands that differ from the history, so it declares
      // what the Go, PHP, Python and Rust workers declare.
      (body['capabilities'] as string[]).push('workflow_entry_arguments_validation');
    }
    if (this.#options.buildId !== undefined) {
      body['build_id'] = this.#options.buildId;
    }
    return body;
  }

  /** The `revision:v1:` fingerprint of each workflow type defined with a revision. */
  #definitionFingerprints(): Record<string, string> {
    const fingerprints: Record<string, string> = {};
    for (const [name, definition] of this.#workflows) {
      const fingerprint = definitionFingerprint(definition);
      if (fingerprint !== null) {
        fingerprints[name] = fingerprint;
      }
    }
    return fingerprints;
  }

  /** Whether any workflow type declares an update validator. */
  #validates(): boolean {
    return [...this.#workflows.values()].some((definition) => definition.updateValidators.length > 0);
  }

  /** The signals, queries and updates each workflow type declares. Native refuses undeclared ones. */
  #commandContracts(): Record<string, unknown> {
    const contracts: Record<string, unknown> = {};
    for (const [name, definition] of this.#workflows) {
      contracts[name] = {
        signals: [...definition.signals],
        queries: [...definition.queries],
        query_contracts: definition.queries.map((query) => ({ name: query, parameters: VARIADIC_PARAMETERS })),
        updates: [...definition.updates],
        update_contracts: definition.updates.map((update) => ({ name: update, parameters: VARIADIC_PARAMETERS })),
        update_validators: [...definition.updateValidators],
      };
    }
    return contracts;
  }

  #token(): string {
    if (this.#registration === null) {
      throw new Error('the worker is not registered');
    }
    return this.#registration.registrationToken;
  }

  /**
   * Whether a poll was answered `stale_worker_registration`, once that is
   * dealt with. The Server also answers that when it only missed heartbeats,
   * in an outage or while this process was blocked. Registering again would
   * put the activities this worker is running back in the queue, so the
   * worker sends a heartbeat first: the Server accepts it, and holds polls
   * again, as long as the registration token is still the current one.
   */
  async #staleRegistration(answer: Record<string, unknown>, token: string): Promise<boolean> {
    if (answer['poll_status'] !== 'stale_worker_registration') {
      this.#confirmedStalePolls = 0;
      this.#pollRefused = false;
      return false;
    }
    if (this.#registration?.registrationToken === token) {
      this.#confirming ??= this.#confirmRegistration((this.#stop as AbortController).signal, token).finally(() => {
        this.#confirming = null;
      });
      await this.#confirming;
    }
    return true;
  }

  async #confirmRegistration(signal: AbortSignal, token: string): Promise<void> {
    if (++this.#confirmedStalePolls <= MAX_CONFIRMED_STALE_POLLS) {
      try {
        await this.#sendHeartbeat(signal, token);
        return;
      } catch (error) {
        if (signal.aborted || retryable(error) || tokenRefused(error)) {
          throw error;
        }
      }
    }
    this.#confirmedStalePolls = 0;
    await this.#reregister(signal, token);
  }

  /** The error that ends this worker because another process has its id, if one does. */
  #endedByOther(): WorkerIdInUseError | null {
    return this.#idInUse;
  }

  /**
   * Stops the worker when the Server refuses the heartbeat of its current
   * registration because another process has registered the same id. If both
   * registered again, they would take the id and the workflow tasks from each
   * other without end. The running activities get the usual grace period, and
   * the Server still takes their outcomes. A random id is this worker's alone:
   * only a registration of its own whose answer was lost can have replaced
   * this one, so it registers again.
   */
  #checkIdInUse(error: unknown, token: string): void {
    if (this.#options.workerId === undefined || this.#idInUse !== null || this.#registration?.registrationToken !== token) {
      return;
    }
    if (token === this.#lostToken) {
      // This worker is replacing that registration itself. The Server may already have the new one.
      return;
    }
    if (!(error instanceof ServerError) || error.reason !== 'lease_credential_mismatch') {
      return;
    }
    this.#idInUse = new WorkerIdInUseError(this.workerId, { cause: error });
    this.#logger.error?.(this.#idInUse.message, { workerId: this.workerId, runningActivities: this.#activeActivityTasks });
    this.#stop?.abort();
  }

  /** Registers again in place of the registration `stale`, unless that already happened. */
  async #reregister(signal: AbortSignal, stale: string): Promise<void> {
    if (this.#registration?.registrationToken !== stale) {
      return;
    }
    this.#reregistering ??= this.#recoverRegistration(signal, stale).finally(() => {
      this.#reregistering = null;
    });
    await this.#reregistering;
  }

  /**
   * Replaces a lost registration. Registering puts every activity leased to
   * this worker back in the queue, so the running ones finish and report
   * first, and the poll loops take no new work meanwhile. The Server still
   * accepts those reports when it only superseded the registration, as it
   * does after an outage in which another worker recovered a workflow task
   * of this one. Recoveries in a row are spaced further apart each time. A
   * shutdown ends the wait and always wins.
   */
  async #recoverRegistration(signal: AbortSignal, lost: string): Promise<void> {
    this.#lostToken = lost;
    const attempt = ++this.#recoveries;
    const delayMs = reregistrationDelay(attempt);
    this.#logger.warn?.(
      attempt === 1
        ? 'worker registration was lost; taking no new work until running activities have finished and the worker has registered again'
        : 'worker registration was lost again; taking no new work until the worker has registered again',
      { workerId: this.workerId, attempt, delayMs, runningActivities: this.#activeActivityTasks },
    );
    await Promise.all([sleep(delayMs, signal), this.#stopUnknownActivities(signal).then(() => this.#activitiesFinished(signal))]);
    if (signal.aborted) {
      return;
    }
    this.#cache.clear();
    this.#sticky.clear();
    this.#sessions?.clear();
    const { registrationToken } = await this.#register(signal).catch((error: unknown) => {
      if (registrationRefused(error)) {
        this.#registrationRefusal = error;
      }
      throw error;
    });
    this.#recoveredAt = performance.now();
    this.#pollRefused = false;
    this.#logger.warn?.('worker replaced its lost registration', {
      workerId: this.workerId,
      attempt,
      previousRegistration: await registrationLabel(lost),
      registration: await registrationLabel(registrationToken),
    });
  }

  /**
   * Stops the running activities that the Server has no record of, because it
   * now has another database. Nothing would take their outcome.
   */
  async #stopUnknownActivities(signal: AbortSignal): Promise<void> {
    await Promise.all(
      [...this.#activityControllers].map(async ([controller, task]) => {
        try {
          await this.#transport.request('read activity status', `/worker/activity-tasks/${segment(task.task_id)}/status`, {
            plane: 'worker',
            body: this.#activityFence(task),
            signal,
            timeoutMs: HEARTBEAT_TIMEOUT_MS,
          });
        } catch (error) {
          if (error instanceof ServerError && error.reason === 'task_not_found') {
            this.#unknownTasks.add(task);
            this.#stopActivity(controller, 'lease_lost', 'the Server has no record of this activity');
            this.#logger.warn?.('stopping an activity: the Server has no record of it any more, so nothing would take its outcome', {
              taskId: task.task_id,
              activityType: task.activity_type,
            });
          }
        }
      }),
    );
  }

  /** Waits until no activity runs whose outcome the Server may still accept, or `signal` aborts. */
  async #activitiesFinished(signal: AbortSignal): Promise<void> {
    const settled = (controller: AbortController): boolean => {
      const reason = stopReason(controller)?.reason;
      return reason === 'lease_lost' || reason === 'session_lost';
    };
    while (!signal.aborted && ![...this.#activityControllers.keys()].every(settled)) {
      await sleep(50, signal);
    }
  }

  async #deregister(): Promise<void> {
    const registration = this.#registration;
    if (registration === null) {
      return;
    }
    this.#registration = null;
    const timeout = new AbortController();
    const timer = setTimeout(() => {
      timeout.abort();
    }, this.#lost.length > 0 ? GOODBYE_AFTER_LOSS_MS : GOODBYE_TIMEOUT_MS);
    try {
      await this.#transport.request('deregister worker', `/worker/registrations/${segment(this.workerId)}/deregister`, {
        plane: 'worker',
        body: { registration_token: registration.registrationToken },
        signal: timeout.signal,
      });
    } catch (error) {
      this.#logger.warn?.('worker deregistration failed', { error: String(error) });
    } finally {
      clearTimeout(timer);
    }
  }

  async #heartbeatLoop(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      await sleep((this.#registration?.heartbeatIntervalSeconds ?? 10) * 1000, signal);
      if (signal.aborted || this.#registration === null) {
        return;
      }
      const token = this.#registration.registrationToken;
      try {
        await this.#sendHeartbeat(signal, token);
      } catch (error) {
        if (signal.aborted) {
          return;
        }
        if (registrationLost(error)) {
          await this.#reregister(signal, token).catch((cause: unknown) => {
            this.#logger.error?.('worker registration failed', { error: String(cause) });
          });
        } else {
          this.#logger.warn?.('worker heartbeat failed', { error: String(error) });
        }
      }
    }
  }

  async #sendHeartbeat(signal: AbortSignal, token: string): Promise<void> {
    const body: Record<string, unknown> = {
      worker_id: this.workerId,
      registration_token: token,
      process_metrics: PROCESS_METRICS,
      task_queues: [this.taskQueue],
      active_slots: this.#activeWorkflowTasks + this.#activeActivityTasks,
    };
    if (this.#sessions !== null) {
      body['available_worker_session_slots'] = this.#sessions.availableSlots();
    }
    try {
      await this.#transport.request('worker heartbeat', '/worker/heartbeat', { plane: 'worker', body, signal, timeoutMs: HEARTBEAT_TIMEOUT_MS });
    } catch (error) {
      this.#checkIdInUse(error, token);
      throw error;
    }
    const registration = this.#registration;
    if (!this.#pollRefused && registration?.registrationToken === token && performance.now() - this.#recoveredAt >= registration.heartbeatIntervalSeconds * 1000) {
      this.#recoveries = 0;
    }
  }

  async #sessionRenewalLoop(signal: AbortSignal): Promise<void> {
    const sessions = this.#sessions;
    if (sessions === null) {
      return;
    }
    while (!signal.aborted) {
      await sleep(WORKER_SESSION_RENEWAL_CHECK_MS, signal);
      if (signal.aborted || this.#registration === null) {
        return;
      }
      for (const held of sessions.due(Date.now())) {
        if (signal.aborted || this.#registration === null) {
          return;
        }
        await this.#renewHeldSession(held, signal);
      }
    }
  }

  async #renewHeldSession(held: HeldWorkerSession, signal: AbortSignal): Promise<void> {
    const registration = this.#registration;
    if (registration === null || this.#sessions === null) {
      return;
    }
    const startedAt = Date.now();
    const timeout = new AbortController();
    const budgetMs = Math.max(1_000, Math.floor((held.leaseSeconds * 1_000) / 4));
    const onStop = (): void => {
      timeout.abort();
    };
    signal.addEventListener('abort', onStop, { once: true });
    const timer = setTimeout(() => {
      timeout.abort();
    }, budgetMs);
    try {
      const answer = await this.#transport.request<Record<string, unknown>>(
        'renew worker session',
        `/worker/sessions/${segment(held.id)}/heartbeat`,
        {
          plane: 'worker',
          body: {
            worker_id: this.workerId,
            lease_seconds: held.leaseSeconds,
            registration_token: registration.registrationToken,
          },
          signal: timeout.signal,
        },
      );
      const session = objectBlock(answer['session']);
      const valid =
        answer['admitted'] === true &&
        answer['outcome'] === 'heartbeat_recorded' &&
        session?.['session_id'] === held.id &&
        session?.['status'] === 'active' &&
        session?.['lease_owner'] === this.workerId;
      if (!valid) {
        this.#sessions.drop(held);
        this.#logger.warn?.('worker no longer holds worker session', { workerId: this.workerId, sessionId: held.id, reason: 'invalid_worker_session_receipt' });
        return;
      }
      held.renewedAtMs = startedAt;
    } catch (error) {
      if (signal.aborted) {
        return;
      }
      if (error instanceof ServerError && error.status >= 400 && error.status < 500 && error.status !== 429 && !tokenRefused(error)) {
        this.#sessions.drop(held);
        this.#logger.warn?.('worker no longer holds worker session', { workerId: this.workerId, sessionId: held.id, status: error.status, reason: error.reason });
        return;
      }
      this.#logger.warn?.('worker session renewal failed', { workerId: this.workerId, sessionId: held.id, error: String(error) });
    } finally {
      clearTimeout(timer);
      signal.removeEventListener('abort', onStop);
    }
  }

  async #closeHeldSession(held: HeldWorkerSession, reason: string): Promise<void> {
    const registration = this.#registration;
    if (registration === null || this.#sessions === null) {
      this.#sessions?.drop(held);
      return;
    }
    const timeout = new AbortController();
    const timer = setTimeout(() => {
      timeout.abort();
    }, this.#lost.length > 0 ? GOODBYE_AFTER_LOSS_MS : GOODBYE_TIMEOUT_MS);
    try {
      const answer = await this.#transport.request<Record<string, unknown>>('close worker session', `/worker/sessions/${segment(held.id)}`, {
        plane: 'worker',
        method: 'DELETE',
        body: {
          worker_id: this.workerId,
          reason,
          registration_token: registration.registrationToken,
        },
        signal: timeout.signal,
      });
      const session = objectBlock(answer['session']);
      const outcome = answer['outcome'];
      if (answer['admitted'] !== true || (outcome !== 'closed' && outcome !== 'already_closed') || session?.['session_id'] !== held.id) {
        this.#logger.warn?.('worker session close returned an unexpected receipt', { workerId: this.workerId, sessionId: held.id });
      }
    } catch (error) {
      this.#logger.warn?.('could not close worker session', { workerId: this.workerId, sessionId: held.id, error: String(error) });
    } finally {
      clearTimeout(timer);
      this.#sessions.drop(held);
    }
  }

  async #closeAllHeldSessions(): Promise<void> {
    const sessions = this.#sessions;
    if (sessions === null) {
      return;
    }
    for (const held of sessions.all()) {
      await this.#closeHeldSession(held, 'worker_shutdown');
    }
  }

  // ------------------------------------------------------------------ polling

  async #pollLoop<T>(
    kind: string,
    slots: number,
    stop: AbortSignal,
    poll: (signal: AbortSignal, identity: PollIdentity) => Promise<T | null>,
    handle: (task: T) => Promise<void>,
  ): Promise<void> {
    const polls = (this.#polls as AbortController).signal;
    const inflight = new Set<Promise<void>>();
    let failures = 0;
    let refusal: { error: unknown } | null = null;
    const identity: PollIdentity = { id: null, token: '' };
    while (!stop.aborted) {
      await waitForSlot(inflight, slots, stop);
      // A worker that lost its registration takes no new work until it has another.
      await this.#reregistering?.catch(() => undefined);
      if (stop.aborted) {
        break;
      }
      let task: T | null;
      const started = performance.now();
      try {
        task = await poll(polls, identity);
        identity.id = null;
        failures = 0;
      } catch (refused) {
        let error: unknown = refused;
        if (!transient(error)) {
          identity.id = null;
        }
        if (stop.aborted) {
          break;
        }
        if (workerUnknown(error)) {
          this.#pollRefused = true;
          try {
            await this.#reregister(stop, identity.token);
            continue;
          } catch (cause) {
            error = cause;
          }
        }
        if (this.#options.pollTimeoutSeconds === undefined && transient(error) && performance.now() - started >= this.#pollTimeoutMs()) {
          // The Server chose the wait, and an operator can set it higher than
          // the time this poll was given. The next one repeats its ID, so it
          // gets any task the Server leased to this one.
          continue;
        }
        failures++;
        this.#logger.warn?.(`${kind} poll failed`, { error: String(error) });
        // A refusal that will not change (the protocol, or a new registration)
        // stops the loop. The whole worker stops, and tasks it already took
        // still finish.
        if (permanentPollRefusal(error) || (error !== null && error === this.#registrationRefusal)) {
          refusal = { error };
          this.#stop?.abort();
          break;
        }
        await sleep(backoff(failures, MAX_POLL_BACKOFF_MS), stop);
        continue;
      }
      if (task !== null) {
        this.#track(kind, inflight, handle(task));
      }
    }
    await Promise.allSettled([...inflight]);
    if (refusal !== null) {
      throw refusal.error;
    }
  }

  /**
   * Closes the polls of a stopping worker that runs nothing any more. While
   * it still runs a task it keeps them open, because the Server may just have
   * given one of them a task. The worker would hold that task until it signs
   * off. An idle one signs off right away, and that gives the task back.
   */
  #closeIdlePolls(): void {
    if (this.#stop?.signal.aborted === true && this.#runningTasks === 0) {
      this.#polls?.abort();
    }
  }

  /** Holds a running task in `inflight` until it settles, logging its failure. */
  #track(kind: string, inflight: Set<Promise<void>>, task: Promise<void>): void {
    const running = task
      .catch((error: unknown) => {
        if (error instanceof ServerError && error.status === 409) {
          // The run was closed, or the Server gave the task to another attempt, which finishes it.
          this.#logger.warn?.(`${kind} task is no longer this worker's; the Server refused its answer`, { error: String(error) });
          return;
        }
        this.#logger.error?.(`${kind} task failed`, { error: String(error) });
      })
      .finally(() => {
        inflight.delete(running);
        this.#runningTasks--;
        this.#closeIdlePolls();
      });
    inflight.add(running);
    this.#runningTasks++;
  }

  /**
   * A poll's request. Its ID stays the same while the poll is repeated after
   * a failure, so an answer the network lost is not a task lost until its
   * lease ends. Another registration starts over.
   */
  #pollBody(poll: PollIdentity, token: string): Record<string, unknown> {
    if (poll.id === null || poll.token !== token) {
      poll.id = `ts-poll-${randomUUID()}`;
      poll.token = token;
    }
    const body: Record<string, unknown> = { worker_id: this.workerId, task_queue: this.taskQueue, poll_request_id: poll.id, registration_token: token };
    if (this.#options.pollTimeoutSeconds !== undefined) {
      body['timeout_seconds'] = this.#options.pollTimeoutSeconds;
    }
    return body;
  }

  #pollTimeoutMs(): number {
    return (this.#options.pollTimeoutSeconds ?? MAX_POLL_WAIT_SECONDS) * 1_000 + POLL_ANSWER_MARGIN_MS;
  }

  /**
   * Notes when the lease of a task a poll was given ends. It counts from the
   * answer: the poll can have waited for the task longer than the lease lasts.
   * A repeat that is late by the time the answer travelled does no harm,
   * because the Server refuses it.
   */
  #leased<T extends WorkflowTask | ActivityTask>(task: T, receivedAt: number, answer: Record<string, unknown>): T {
    this.#holdLease(task, leaseEnd(receivedAt, task.lease_expires_at, answer['server_time']));
    return task;
  }

  #holdLease(task: object, ends: number | null): void {
    if (ends !== null) {
      this.#leases.set(task, ends);
    }
  }

  /**
   * Sends one request about a claimed task, and sends it again after a
   * transient failure until `ends`. A worker that is stopping gives up when
   * the shutdown grace period is over, but tries for 5 seconds at least, and
   * gives one request at most 10 seconds.
   * `send` gets the signal to pass on and whether this is a repeat. Throws
   * the last failure.
   */
  async #deliver<T>(
    operation: string,
    ends: number,
    fields: Record<string, unknown>,
    send: (signal: AbortSignal, repeated: boolean) => Promise<T>,
    repeatable: (error: unknown) => boolean = undecided,
  ): Promise<T> {
    const over = new AbortController();
    const stop = this.#stop?.signal;
    const began = performance.now();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let attempt = new AbortController();
    let attemptTimer: ReturnType<typeof setTimeout> | undefined;
    const limitAttempt = (): void => {
      const current = attempt;
      attemptTimer = setTimeout(() => current.abort(), STOPPING_REQUEST_TIMEOUT_MS);
    };
    const onStop = (): void => {
      timer ??= setTimeout(
        () => {
          over.abort();
        },
        Math.max(began + MIN_REPORT_DRAIN_MS, this.#stopEnds) - performance.now(),
      );
      limitAttempt();
    };
    if (stop?.aborted === true) {
      onStop();
    } else {
      stop?.addEventListener('abort', onStop, { once: true });
    }
    let last: unknown;
    try {
      for (let failures = 0; ; ) {
        try {
          const signal = AbortSignal.any([over.signal, attempt.signal]);
          return await unlessAborted(operation, send(signal, failures > 0), signal);
        } catch (failure) {
          if (over.signal.aborted) {
            throw last ?? failure;
          }
          const error = attempt.signal.aborted ? new TransportError(operation, 'request_failed', `no answer within ${STOPPING_REQUEST_TIMEOUT_MS / 1000} s while the worker stops`) : failure;
          if (!repeatable(error)) {
            throw error;
          }
          last = error;
          failures++;
          const wanted = Math.round(tokenRefused(error) ? backoff(failures) : repeatDelay(failures, error));
          // A stopping worker has little time, and a longer pause could end after it.
          const delayMs = stop?.aborted === true ? Math.min(wanted, STOPPING_PAUSE_MS) : wanted;
          if (performance.now() + delayMs >= ends) {
            throw error;
          }
          if (failures === 1) {
            this.#logger.warn?.(`could not ${operation}; trying again while the claim lasts`, { ...fields, error: String(error) });
          }
          await sleep(delayMs, over.signal);
          if (over.signal.aborted) {
            throw error;
          }
          clearTimeout(attemptTimer);
          attempt = new AbortController();
          if (stop?.aborted === true) {
            limitAttempt();
          }
        }
      }
    } finally {
      clearTimeout(timer);
      clearTimeout(attemptTimer);
      stop?.removeEventListener('abort', onStop);
    }
  }

  /** Until when requests about a claimed task are repeated. */
  #claimEnds(task: object): number {
    return this.#leases.get(task) ?? performance.now() + UNKNOWN_LEASE_MS;
  }

  async #pollWorkflowTask(signal: AbortSignal, poll: PollIdentity): Promise<WorkflowTask | null> {
    const token = this.#token();
    const body = this.#pollBody(poll, token);
    if (this.#options.buildId !== undefined) {
      body['build_id'] = this.#options.buildId;
    }
    const answer = await this.#transport.request<Record<string, unknown>>('poll workflow tasks', '/worker/workflow-tasks/poll', {
      plane: 'worker',
      body,
      signal,
      timeoutMs: this.#pollTimeoutMs(),
      ...this.#workflowProtocol(),
    });
    const receivedAt = performance.now();
    if (await this.#staleRegistration(answer, token)) {
      return null;
    }
    const task = answer['task'];
    return task !== null && typeof task === 'object' ? this.#leased(task as WorkflowTask, receivedAt, answer) : null;
  }

  async #pollActivityTask(signal: AbortSignal, poll: PollIdentity): Promise<ActivityDelivery | null> {
    const token = this.#token();
    const body = this.#pollBody(poll, token);
    if (this.#options.buildId !== undefined) {
      body['build_id'] = this.#options.buildId;
    }
    const answer = await this.#transport.request<Record<string, unknown>>('poll activity tasks', '/worker/activity-tasks/poll', {
      plane: 'worker',
      body,
      signal,
      timeoutMs: this.#pollTimeoutMs(),
    });
    const receivedAt = performance.now();
    if (await this.#staleRegistration(answer, token)) {
      return null;
    }
    const task = answer['task'];
    return task !== null && typeof task === 'object' ? { task: task as ActivityTask, token, receivedAt, answer } : null;
  }

  async #handleActivityDelivery(delivery: ActivityDelivery): Promise<void> {
    const confirmed = delivery.task.admission_required === true ? await this.#confirm(delivery) : delivery.task;
    if (confirmed === null) {
      return;
    }
    const task = this.#leased(confirmed, delivery.receivedAt, delivery.answer);
    if (performance.now() >= this.#claimEnds(task)) {
      this.#logger.warn?.('an activity did not start, because this process stood still until its lease had ended; the Server gives it to a worker again', {
        taskId: task.task_id,
        activityType: task.activity_type,
      });
      return;
    }
    await this.#handleActivityTask(task);
  }

  /**
   * Confirms an activity that the Server only reserved for the registration
   * that polled. That starts its attempt. Null if it must not run here: another
   * worker gets it then, and no attempt is used up. A worker that stood still
   * after its poll was answered finds the reservation gone.
   */
  async #confirm({ task, token, receivedAt, answer }: ActivityDelivery): Promise<ActivityTask | null> {
    const fields = { taskId: task.task_id, activityType: task.activity_type };
    const fence = { activity_attempt_id: task.activity_attempt_id, lease_owner: task.lease_owner, registration_token: token };
    const send = (operation: string, route: string, signal?: AbortSignal): Promise<Record<string, unknown>> =>
      this.#transport.request<Record<string, unknown>>(operation, `/worker/activity-tasks/${segment(task.task_id)}/${route}`, {
        plane: 'worker',
        body: fence,
        timeoutMs: ADMISSION_TIMEOUT_MS,
        ...(signal === undefined ? {} : { signal }),
      });
    if (this.#stop?.signal.aborted === true) {
      // Otherwise it would wait until this worker's activities have finished.
      await send('give an activity back', 'release').catch((error: unknown) => {
        this.#logger.info?.('a reserved activity was not given back; the Server offers it again when this worker deregisters', { ...fields, error: String(error) });
      });
      return null;
    }
    let grant: Record<string, unknown>;
    try {
      // An answer that got lost may have started the attempt. The same request again gets that attempt.
      const ends = leaseEnd(receivedAt, task.lease_expires_at, answer['server_time']) ?? receivedAt + UNKNOWN_LEASE_MS;
      grant = await this.#deliver('confirm an activity', ends, fields, (signal) => send('confirm an activity', 'admit', signal), unanswered);
    } catch (error) {
      this.#logger.info?.('an activity was not confirmed, so this worker does not run it', { ...fields, error: String(error) });
      return null;
    }
    if (grant['outcome'] !== 'admitted' || grant['activity_attempt_id'] !== task.activity_attempt_id || typeof grant['lease_expires_at'] !== 'string') {
      this.#logger.error?.('the Server did not confirm the start of an activity, so this worker does not run it', fields);
      return null;
    }
    return { ...task, lease_expires_at: grant['lease_expires_at'] };
  }

  async #pollQueryTask(signal: AbortSignal, poll: PollIdentity): Promise<QueryTask | null> {
    const token = this.#token();
    const body = this.#pollBody(poll, token);
    const answer = await this.#transport.request<Record<string, unknown>>('poll query tasks', '/worker/query-tasks/poll', {
      plane: 'worker',
      body,
      signal,
      timeoutMs: this.#pollTimeoutMs(),
    });
    if (await this.#staleRegistration(answer, token)) {
      return null;
    }
    const task = answer['task'];
    return task !== null && typeof task === 'object' ? (task as QueryTask) : null;
  }

  /** Replays the run's history into a fresh run and asks its query handler. */
  async #handleQueryTask(task: QueryTask): Promise<void> {
    const fail = async (reason: string, message: string): Promise<void> => {
      await this.#reportQuery(task, 'fail', { failure: { type: 'QueryFailed', reason, message: message.slice(0, 4096) } });
    };
    const definition = this.#workflows.get(task.workflow_type);
    if (definition === undefined || !definition.queries.includes(task.query_name)) {
      await fail('rejected_unknown_query', `workflow type ${task.workflow_type} declares no query ${task.query_name}`);
      return;
    }
    const longs = this.#options.longs ?? 'number';
    let run: WorkflowRun | undefined;
    try {
      await this.#resolvePayloads(task, ['workflow_arguments', 'query_arguments', 'history_events']);
      run = new WorkflowRun(definition, {
        input: decodeArguments(task.workflow_arguments, { longs }),
        missing: this.#missing(),
        decodePayload: (payload) => fromEnvelope(payload, { longs }),
        ...replayIdentity(task),
        startedAt: provedStart(task.replay_clock, task.run_id, task.history_events ?? []),
        ...this.#patchOptions(),
      });
      const replaying = run;
      const workflow = { workflowType: task.workflow_type, ...replayIdentity(task) };
      const replayed = await this.#inRun(replaying, workflow, () =>
        replaying.activate(Array.isArray(task.history_events) ? task.history_events : [], { readOnly: true }, undefined, this.#readOnlyTurns(task)),
      );
      if (replayed.outcome === 'refused' || replayed.outcome === 'nondeterminism') {
        const message = replayed.outcome === 'refused' ? replayed.refusal.message : replayed.nondeterminism.message;
        await fail('query_rejected', `the run could not be replayed for the query: ${message}`);
        return;
      }
      this.#reportPassedOver(run);
      const queryArguments = decodeArguments(task.query_arguments, { longs });
      const answer = await this.#inRun(replaying, workflow, () => replaying.query(task.query_name, queryArguments), true);
      if (!answer.found) {
        await fail('rejected_unknown_query', `the workflow set no handler for query ${task.query_name}`);
        return;
      }
      let envelope: unknown;
      try {
        envelope = toEnvelope(answer.value);
      } catch (error) {
        await fail('query_rejected', `the query result could not be encoded: ${error instanceof Error ? error.message : String(error)}`);
        return;
      }
      await this.#reportQuery(task, 'complete', { result_envelope: envelope });
    } catch (error) {
      if (error instanceof UnsupportedWorkflowPatchError) {
        await this.#reportQuery(task, 'fail', { failure: { type: 'worker_incompatibility', ...unsupportedPatch(error) } });
        return;
      }
      await fail('query_rejected', error instanceof Error ? error.message : String(error));
    } finally {
      run?.dispose();
    }
  }

  async #pollValidationTask(signal: AbortSignal, poll: PollIdentity): Promise<UpdateValidationTask | null> {
    const token = this.#token();
    const body = this.#pollBody(poll, token);
    const answer = await this.#transport.request<Record<string, unknown>>('poll update validation tasks', '/worker/update-validation-tasks/poll', {
      plane: 'worker',
      body,
      signal,
      timeoutMs: this.#pollTimeoutMs(),
    });
    if (await this.#staleRegistration(answer, token)) {
      return null;
    }
    const task = answer['task'];
    return task !== null && typeof task === 'object' ? (task as UpdateValidationTask) : null;
  }

  /**
   * Replays the run's history into a fresh run and runs the update's
   * validator, which approves the update or rejects it before Native accepts
   * it. The handler never runs, and nothing the validator changes is kept.
   */
  async #handleValidationTask(task: UpdateValidationTask): Promise<void> {
    const checked = this.#validationTarget(task);
    if ('failure' in checked) {
      await this.#reportValidation(task, checked.failure);
      return;
    }
    const { definition, name } = checked;
    const longs = this.#options.longs ?? 'number';
    let run: WorkflowRun | undefined;
    try {
      await this.#resolvePayloads(task, ['workflow_arguments', 'update_arguments', 'history_events']);
      run = new WorkflowRun(definition, {
        input: decodeArguments(task.workflow_arguments, { longs }),
        missing: this.#missing(),
        decodePayload: (payload) => fromEnvelope(payload, { longs }),
        ...replayIdentity(task),
        startedAt: provedStart(task.replay_clock, task.run_id, task.history_events ?? []),
        ...this.#patchOptions(),
      });
      const replaying = run;
      const outcome = await this.#inRun(
        replaying,
        { workflowType: task.workflow_type, ...replayIdentity(task) },
        () => validationOutcome(task, replaying, name, longs, this.#readOnlyTurns(task)),
        true,
      );
      await this.#reportValidation(task, outcome);
    } catch (error) {
      if (error instanceof UnsupportedWorkflowPatchError) {
        await this.#reportValidation(task, unsupportedPatch(error));
        return;
      }
      await this.#reportValidation(task, validationWorkerFailure(error instanceof Error ? error.message : String(error)));
    } finally {
      run?.dispose();
    }
  }

  /** The workflow and update a validation task names, or the failure to reject it with when this worker cannot validate it. */
  #validationTarget(task: UpdateValidationTask): { definition: WorkflowDefinition<readonly unknown[], unknown>; name: string } | { failure: Record<string, unknown> } {
    if (task.signal_name !== undefined && task.signal_name !== null) {
      // Protected signal validation is not advertised, so this is not ours.
      return { failure: { reason: 'protected_signal_validation_failed', message: 'this worker does not validate protected signals' } };
    }
    const name = typeof task.update_name === 'string' ? task.update_name : '';
    const definition = this.#workflows.get(task.workflow_type);
    if (definition === undefined || !definition.updateValidators.includes(name)) {
      return { failure: validationWorkerFailure(`workflow type ${task.workflow_type} declares no validator for update ${name}`) };
    }
    if (task.protected_update !== undefined && task.protected_update !== null) {
      return { failure: validationWorkerFailure('this worker does not read protected update arguments') };
    }
    return { definition, name };
  }

  /** Approves the update (`failure` null) or rejects it. */
  async #reportValidation(task: UpdateValidationTask, failure: Record<string, unknown> | null): Promise<void> {
    const action = failure === null ? 'approve' : 'reject';
    const operation = `${action} update validation task`;
    const body = {
      lease_owner: task.lease_owner ?? this.workerId,
      update_validation_attempt: task.update_validation_attempt,
      registration_token: this.#token(),
      ...(failure === null ? {} : { failure }),
    };
    const fields = { taskId: task.update_validation_task_id };
    try {
      await this.#deliver(operation, performance.now() + CALLER_WAITS_MS, fields, (signal) =>
        this.#transport.request(operation, `/worker/update-validation-tasks/${segment(task.update_validation_task_id)}/${action}`, {
          plane: 'worker',
          body,
          signal,
          timeoutMs: CALLER_WAITS_MS,
        }),
      );
    } catch (error) {
      if (undelivered(error)) {
        // Not a failure of the validator: the Server never heard its answer.
        this.#logger.error?.(`could not ${operation}`, { ...fields, error: String(error) });
        return;
      }
      if (error instanceof ServerError && (error.status === 409 || error.status === 404) && VALIDATION_FENCED.has(error.reason)) {
        this.#logger.debug?.('update validation task was no longer leased', { taskId: task.update_validation_task_id, reason: error.reason });
        return;
      }
      throw error;
    }
  }

  async #reportQuery(task: QueryTask, action: 'complete' | 'fail', fields: Record<string, unknown>): Promise<void> {
    const operation = `${action} query task`;
    const body = {
      lease_owner: task.lease_owner ?? this.workerId,
      query_task_attempt: task.query_task_attempt,
      registration_token: this.#token(),
      ...fields,
    };
    try {
      await this.#deliver(operation, performance.now() + CALLER_WAITS_MS, { queryTaskId: task.query_task_id }, (signal) =>
        this.#transport.request(operation, `/worker/query-tasks/${segment(task.query_task_id)}/${action}`, { plane: 'worker', body, signal, timeoutMs: CALLER_WAITS_MS }),
      );
    } catch (error) {
      if (undelivered(error)) {
        this.#logger.error?.(`could not ${operation}`, { queryTaskId: task.query_task_id, error: String(error) });
        return;
      }
      if (error instanceof ServerError && (error.status === 409 || error.status === 404)) {
        this.#logger.debug?.('query task was no longer leased', { queryTaskId: task.query_task_id, reason: error.reason });
        return;
      }
      throw error;
    }
  }

  // ----------------------------------------------------------- workflow tasks

  /** The run's turns for a query or an update validation, when the Server sent them. */
  #readOnlyTurns(task: QueryTask | UpdateValidationTask): WorkflowTurns | undefined {
    const turns = task.workflow_task_turns;
    return this.#stagedPatches && Array.isArray(turns) && turns.length > 0 ? { turns: turns as WorkflowTaskTurn[] } : undefined;
  }

  /**
   * The run's logical turns for a claim, or undefined for a run Native does
   * not track. The turns must end with the open turn the claim names, and the
   * patch states must be frozen for it.
   */
  #claimTurns(task: WorkflowTask, turns: readonly WorkflowTaskTurn[]): WorkflowTurns | undefined {
    const current = objectBlock(task.workflow_task_turn);
    if (!this.#stagedPatches || current === null) {
      return undefined;
    }
    const refuse = (problem: string): never => {
      throw new TransportError('read workflow task history', 'invalid_response', problem);
    };
    const last = turns.at(-1);
    if (last === undefined || last.turn_sequence !== current['turn_sequence'] || last.history_start_sequence !== current['history_start_sequence'] || last.history_end_sequence !== null) {
      return refuse("the workflow history does not end with the claim's open turn");
    }
    const frozen = objectBlock(task.staged_workflow_patch_state);
    const states = objectBlock(frozen?.['states']);
    if (states === null || frozen?.['turn_sequence'] !== last.turn_sequence) {
      return refuse("the claim's staged patch states do not name its turn");
    }
    for (const [changeId, state] of Object.entries(states)) {
      if (state !== 'unready' && state !== 'inactive' && state !== 'active') {
        return refuse(`the claim has an unknown state for staged patch ${changeId}`);
      }
      if (state !== 'unready' && this.#supportedPatches?.has(changeId) !== true) {
        return refuse(`the claim reports staged patch ${changeId} as ready, which this worker does not declare`);
      }
    }
    return { turns, patchStates: states as Record<string, StagedPatchState> };
  }

  /**
   * Reads a claim's remaining history pages. `turns` collects the turn list
   * each page carries beside its events; a page may hold only turns.
   */
  async #pageHistory(task: WorkflowTask, turns: WorkflowTaskTurn[], initial: HistoryEvent[], firstToken: string | null, fetchFirstPage = false): Promise<HistoryEvent[]> {
    const events = [...initial];
    // A refetch starts the turn list over with the history.
    turns.splice(0, turns.length, ...(fetchFirstPage || !Array.isArray(task.workflow_task_turns) ? [] : (task.workflow_task_turns as WorkflowTaskTurn[])));
    const seen = new Set<string>();
    let token = firstToken;
    for (let first = fetchFirstPage; first || (typeof token === 'string' && token !== ''); first = false) {
      const body: Record<string, unknown> = {
        lease_owner: task.lease_owner,
        workflow_task_attempt: task.workflow_task_attempt,
        registration_token: this.#token(),
      };
      if (typeof token === 'string' && token !== '') {
        if (seen.has(token)) {
          throw new TransportError('read workflow task history', 'invalid_response', 'a history page repeats an earlier next_history_page_token');
        }
        seen.add(token);
        body['next_history_page_token'] = token;
      }
      const page = await this.#deliver('read workflow task history', this.#claimEnds(task), { runId: task.run_id }, (signal) =>
        this.#transport.request<Record<string, unknown>>('read workflow task history', `/worker/workflow-tasks/${segment(task.task_id)}/history`, {
          plane: 'worker',
          body,
          signal,
          timeoutMs: REQUEST_TIMEOUT_MS,
          ...this.#workflowProtocol(),
        }),
      );
      const more = page['history_events'];
      if (!Array.isArray(more)) {
        throw new TransportError('read workflow task history', 'invalid_response', 'a history page has no history_events');
      }
      events.push(...(more as HistoryEvent[]));
      if (Array.isArray(page['workflow_task_turns'])) {
        turns.push(...(page['workflow_task_turns'] as WorkflowTaskTurn[]));
      }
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
  async #loadTaskHistory(task: WorkflowTask): Promise<{ events: HistoryEvent[]; warmRun: WorkflowRun | undefined; turns: WorkflowTurns | undefined }> {
    const turns: WorkflowTaskTurn[] = [];
    const loaded = await this.#loadHistory(task, turns);
    try {
      if (this.#stagedPatches && this.#supportedPatches !== null) {
        // Another worker can still run such a task, whatever its patch states say.
        refuseUndeclaredPatches(loaded.events, this.#supportedPatches);
      }
      return { ...loaded, turns: this.#claimTurns(task, turns) };
    } catch (error) {
      loaded.warmRun?.dispose();
      throw error;
    }
  }

  /** {@link #loadTaskHistory} without the claim's turns, which `turns` collects as they are read. */
  async #loadHistory(task: WorkflowTask, turns: WorkflowTaskTurn[]): Promise<{ events: HistoryEvent[]; warmRun: WorkflowRun | undefined }> {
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

    if (!this.#stickyEnabled()) {
      const events = after > 0 ? await this.#refetchFullHistory(task, turns, expectedLast) : reachingEnd(await this.#pageHistory(task, turns, rawInitial, initialToken), expectedLast);
      return { events, warmRun: undefined };
    }

    const cachedRun = this.#cache.take(task.run_id);
    try {
      return await this.#loadStickyHistory(task, turns, cachedRun, { initial: rawInitial, token: initialToken, after, expectedLast, forced });
    } catch (error) {
      cachedRun?.dispose();
      throw error;
    }
  }

  /** {@link #loadTaskHistory} for a worker with sticky execution; `cachedRun` is the warm run taken for the task. */
  async #loadStickyHistory(
    task: WorkflowTask,
    turns: WorkflowTaskTurn[],
    cachedRun: WorkflowRun | undefined,
    claim: { initial: HistoryEvent[]; token: string | null; after: number; expectedLast: number | null; forced: boolean },
  ): Promise<{ events: HistoryEvent[]; warmRun: WorkflowRun | undefined }> {
    const { initial: rawInitial, token: initialToken, after, expectedLast, forced } = claim;
    const record = this.#sticky.take(task.run_id);
    const buildId = this.#stickyBuildId();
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
        const suffix = await this.#pageHistory(task, turns, rawInitial, initialToken);
        if (isContiguousSuffix(suffix, after) && (expectedLast === null || after + suffix.length === expectedLast)) {
          this.#sticky.recordHit();
          return { events: [...record.events, ...suffix], warmRun: cachedRun };
        }
        // Suffix was discontinuous: drop the cached run and refetch from sequence 1.
        cachedRun.dispose();
        this.#sticky.recordForcedColdReplay();
        return { events: await this.#refetchFullHistory(task, turns, expectedLast), warmRun: undefined };
      }
      cachedRun?.dispose();
      if (forced) {
        this.#sticky.recordForcedColdReplay();
      } else {
        this.#sticky.recordMiss();
      }
      return { events: await this.#refetchFullHistory(task, turns, expectedLast), warmRun: undefined };
    }

    // Full history delivered (after === 0).
    const fullEvents = reachingEnd(await this.#pageHistory(task, turns, rawInitial, initialToken), expectedLast);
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
  async #refetchFullHistory(task: WorkflowTask, turns: WorkflowTaskTurn[], expectedLast: number | null): Promise<HistoryEvent[]> {
    const events = reachingEnd(await this.#pageHistory(task, turns, [], null, true), expectedLast);
    if (!isContiguousHistory(events)) {
      throw new TransportError('read workflow task history', 'invalid_response', 'the workflow history has a gap');
    }
    return expectedLast !== null && events.length > expectedLast ? events.slice(0, expectedLast) : events;
  }

  #rememberWarmRun(task: WorkflowTask, run: WorkflowRun, rawHistory: readonly HistoryEvent[]): void {
    if (!this.#stickyEnabled() || run.disposed || run.closed) {
      run.dispose();
      this.#sticky.delete(task.run_id);
      return;
    }
    if (!isContiguousHistory(rawHistory) || !this.#sticky.set(task.workflow_id, task.run_id, this.#stickyBuildId(), rawHistory, this.#stickyTtlSeconds)) {
      // Without its history the warm run could never be matched to a claim.
      this.#sticky.delete(task.run_id);
      run.dispose();
      return;
    }
    this.#cache.set(task.run_id, run);
  }

  #stickyCompletionClaim(task: WorkflowTask, rawHistory: readonly HistoryEvent[]): StickyCacheClaim | null {
    if (!this.#stickyEnabled() || !isContiguousHistory(rawHistory) || !this.#sticky.fits(rawHistory)) {
      return null;
    }
    const buildId = this.#stickyBuildId();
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
      ttl_seconds: this.#stickyTtlSeconds,
      metrics: this.#sticky.metrics(),
    };
    claim.history_last_sequence = rawHistory.length;
    return claim;
  }

  #newRun(definition: WorkflowDefinition<readonly unknown[], unknown>, task: WorkflowTask, history: readonly HistoryEvent[]): WorkflowRun {
    const longs = this.#options.longs ?? 'number';
    return new WorkflowRun(definition, {
      input: decodeArguments(task.arguments, { longs }),
      missing: this.#missing(),
      decodePayload: (payload) => fromEnvelope(payload, { longs }),
      workflowId: task.workflow_id,
      runId: task.run_id,
      startedAt: provedStart(task.replay_clock, task.run_id, history),
      logger: this.#logger,
      ...(this.#changedArguments === 'off' ? {} : { onChangedArguments: (change: ChangedArguments) => this.#argumentsChanged(task, change) }),
      ...this.#patchOptions(),
    });
  }

  /** Warns once about a step with changed arguments, or returns the message that blocks its run. */
  #argumentsChanged(task: WorkflowTask, change: ChangedArguments): string | null {
    if (this.#changedArguments === 'block') {
      return `the arguments of ${changedStep(change)} differ from the recorded ones at ${changedPaths(change)}`;
    }
    const step = `${task.run_id}:${change.sequence}`;
    if (!this.#warnedArguments.has(step)) {
      const oldest = this.#warnedArguments.size >= MAX_WARNED_ARGUMENTS ? this.#warnedArguments.values().next().value : undefined;
      if (oldest !== undefined) {
        this.#warnedArguments.delete(oldest);
      }
      this.#warnedArguments.add(step);
      this.#logger.warn?.(`the arguments of ${changedStep(change)} differ from the recorded ones; the run goes on with the recorded result`, {
        workflowId: task.workflow_id,
        runId: task.run_id,
        workflowType: task.workflow_type,
        differs: changedPaths(change),
      });
    }
    return null;
  }

  async #handleWorkflowTask(task: WorkflowTask): Promise<void> {
    this.#activeWorkflowTasks++;
    try {
      await this.#processWorkflowTask(task);
    } finally {
      if (performance.now() < this.#claimEnds(task)) {
        this.#localOutcomes.delete(task.run_id);
      }
      this.#activeWorkflowTasks--;
    }
  }

  async #processWorkflowTask(task: WorkflowTask): Promise<void> {
    const definition = this.#workflows.get(task.workflow_type);
    if (definition === undefined) {
      await this.#failWorkflowTask(task, {
        type: 'WorkflowNotRegistered',
        message: `workflow type ${task.workflow_type} is not registered on this worker`,
        reason: 'workflow_not_registered',
      });
      return;
    }
    let activated: { run: WorkflowRun; result: ActivationResult };
    let events: HistoryEvent[] = [];
    let warmRun: WorkflowRun | undefined;
    try {
      const loaded = await this.#loadTaskHistory(task);
      events = loaded.events;
      warmRun = loaded.warmRun;
      const history = await this.#payloads.resolve(structuredClone(events));
      await this.#resolvePayloads(task, ['arguments']);
      activated = await this.#activateRun(definition, task, events, history, loaded.turns, warmRun);
      warmRun = undefined;
    } catch (error) {
      warmRun?.dispose();
      if (claimLost(error)) {
        // Another attempt holds the task now (a cancellation route found
        // this claim superseded); it reports the task, so this one does not.
        this.#logger.debug?.('workflow task claim was superseded', { runId: task.run_id, reason: (error as ServerError).reason });
        return;
      }
      await this.#failWorkflowTask(task, await this.#workflowTaskFault(error, events));
      return;
    }
    const { run, result } = activated;
    this.#reportPassedOver(run);
    if (result.outcome === 'released' || result.outcome === 'refused' || result.outcome === 'nondeterminism') {
      await this.#settleWithoutCommands(task, run, result, events);
      return;
    }
    await this.#completeWorkflowTask(task, run, result, events);
  }

  /**
   * Runs `body`, which runs workflow code of `run`, and throws if that code
   * left a rejected promise behind. Node.js reports it once the microtask
   * queue is empty. An activation ends later than that; `turn` waits for it
   * after code that runs at once, such as a query handler.
   */
  async #inRun<T>(run: WorkflowRun, workflow: { workflowType: string; workflowId?: string; runId?: string }, body: () => T | Promise<T>, turn = false): Promise<T> {
    if (this.#rejections === null) {
      return await body();
    }
    let state = this.#runOwners.get(run);
    if (state === undefined) {
      const created: { owner: RejectionOwner; left: UnhandledWorkflowRejection | null } = {
        left: null,
        owner: new RejectionOwner((reason) => {
          created.left ??= new UnhandledWorkflowRejection(reason);
          this.#logger.error?.('workflow code left a promise that rejected and that nothing handles', { ...workflow, error: reasonStack(reason) });
        }),
      };
      state = created;
      this.#runOwners.set(run, state);
    }
    const { owner } = state;
    const value = await this.#rejections.run(owner, body);
    if (turn) {
      await macrotask();
    }
    if (state.left !== null) {
      throw state.left;
    }
    return value;
  }

  /** Logs once per type that replay passed over an event this SDK doesn't know. */
  #reportPassedOver(run: WorkflowRun): void {
    for (const type of run.passedOver) {
      if (!this.#passedOver.has(type)) {
        this.#passedOver.add(type);
        this.#logger.warn?.('replay passed over a history event that this SDK does not know; it names no step of the workflow', { eventType: type, sdkVersion: SDK_VERSION });
      }
    }
  }

  /**
   * Activates the task's warm run, or a fresh run replaying cold. A warm run
   * that cannot take this history (for example after a task retry) is
   * dropped, and the task replays cold once. Disposes the run and rethrows
   * when activation fails.
   */
  async #activateRun(
    definition: WorkflowDefinition<readonly unknown[], unknown>,
    task: WorkflowTask,
    rawHistory: HistoryEvent[],
    history: HistoryEvent[],
    turns: WorkflowTurns | undefined,
    warmRun?: WorkflowRun,
  ): Promise<{ run: WorkflowRun; result: ActivationResult }> {
    const routes: WorkflowTaskRoutes = { ...this.#taskRoutes(task, rawHistory), recordedSince: (known) => this.#recordedSince(task, rawHistory, history, known) };
    let run: WorkflowRun | undefined = warmRun;
    const workflow = { workflowType: task.workflow_type, workflowId: task.workflow_id, runId: task.run_id };
    const activate = (current: WorkflowRun): Promise<ActivationResult> => this.#inRun(current, workflow, () => current.activate(history, { startedAt: task.started_at ?? null }, routes, turns));
    try {
      if (run !== undefined) {
        try {
          return { run, result: await activate(run) };
        } catch (error) {
          if (claimLost(error) || error instanceof UnsupportedWorkflowPatchError || error instanceof UnhandledWorkflowRejection) {
            throw error;
          }
          this.#logger.debug?.('warm run could not take the task; replaying cold', { runId: task.run_id, error: String(error) });
          run.dispose();
          // The warm run may have had steps recorded already; the replay must not send them again.
          await this.#recordedSince(task, rawHistory, history, history.length);
        }
      }
      for (;;) {
        run = this.#newRun(definition, task, history);
        try {
          return { run, result: await activate(run) };
        } catch (error) {
          // The run delivered a cancellation, which history now records; it replays from there.
          if (!(error instanceof OutdatedRunError)) {
            throw error;
          }
          run.dispose();
        }
      }
    } catch (error) {
      run?.dispose();
      throw error;
    }
  }

  /**
   * Reads the events Native recorded since the task's history was read, adds
   * them to that history, as recorded and with their payloads, and returns
   * those after the first `known`.
   */
  async #recordedSince(task: WorkflowTask, rawHistory: HistoryEvent[], history: HistoryEvent[], known: number): Promise<HistoryEvent[]> {
    const events = await this.#pageHistory(task, [], [], HISTORY_START_TOKEN);
    if (!isContiguousHistory(events)) {
      throw new TransportError('read workflow task history', 'invalid_response', 'the workflow history has a gap');
    }
    const added = events.slice(rawHistory.length);
    const resolved = await this.#payloads.resolve(structuredClone(added));
    rawHistory.push(...added);
    history.push(...resolved);
    return history.slice(known);
  }

  /** Settles an activation that sends no commands: released, refused or nondeterministic. */
  async #settleWithoutCommands(
    task: WorkflowTask,
    run: WorkflowRun,
    result: Extract<ActivationResult, { outcome: 'released' | 'refused' | 'nondeterminism' }>,
    rawHistory: readonly HistoryEvent[],
  ): Promise<void> {
    if (result.outcome === 'released') {
      // Native released the claim while the run's cancellation waits for a
      // child or an activity; there is nothing to report.
      this.#rememberWarmRun(task, run, rawHistory);
      return;
    }
    run.dispose();
    this.#sticky.delete(task.run_id);
    if (result.outcome === 'refused') {
      await this.#failWorkflowTask(task, refusalFault(result.refusal));
      return;
    }
    // The Server holds a replay-blocked run for repair instead of retrying it.
    if (result.nondeterminism.reason === 'changed_arguments') {
      await this.#failWorkflowTask(task, { type: 'NondeterminismError', message: `${result.nondeterminism.message}. ${CHANGED_ARGUMENTS_ADVICE}`, reason: 'activity_identity_mismatch' });
      return;
    }
    await this.#failWorkflowTask(task, { type: 'NondeterminismError', message: `${result.nondeterminism.message}. ${CHANGED_CODE_ADVICE}`, reason: 'workflow_nondeterministic' });
  }

  /** Sends the activation's commands as the workflow task's completion, keeping the run warm while it stays open. */
  async #completeWorkflowTask(
    task: WorkflowTask,
    run: WorkflowRun,
    result: Exclude<ActivationResult, { outcome: 'released' | 'refused' | 'nondeterminism' }>,
    rawHistory: readonly HistoryEvent[],
  ): Promise<void> {
    let commands: Record<string, unknown>[];
    try {
      commands = result.steps.filter((step): step is Extract<Step, { kind: 'command' }> => step.kind === 'command').map((step) => toWireCommand(step.command, streamIdentity(task)));
    } catch (error) {
      run.dispose();
      this.#sticky.delete(task.run_id);
      if (error instanceof CodecError) {
        await this.#failWorkflowTask(task, { type: 'PayloadEncodeFailure', message: error.message, reason: error.code });
        return;
      }
      throw error;
    }
    if (commands.length === 0 && result.outcome === 'open') {
      // The workflow waits on something history has not recorded yet. Tell
      // the Server, so it releases the claim without an empty completion.
      this.#rememberWarmRun(task, run, rawHistory);
      await this.#failWorkflowTask(task, { type: WAITING_FOR_HISTORY, message: 'Workflow task waiting for scheduled history.', reason: null });
      return;
    }
    const completion: Record<string, unknown> = {
      lease_owner: task.lease_owner,
      workflow_task_attempt: task.workflow_task_attempt,
      registration_token: this.#token(),
      commands,
    };
    const streams = run.messageStreamProgress();
    if (streams.cursors.length > 0) {
      completion['message_stream_cursors'] = streams.cursors;
    }
    if (streams.waits.length > 0) {
      completion['message_stream_waits'] = streams.waits;
    }
    if (result.outcome === 'open' && !run.closed) {
      const stickyClaim = this.#stickyCompletionClaim(task, rawHistory);
      if (stickyClaim !== null) {
        completion['sticky_cache'] = stickyClaim;
      }
    }
    try {
      await this.#offloadCommands(completion, commands);
    } catch (error) {
      run.dispose();
      this.#sticky.delete(task.run_id);
      if (error instanceof ExternalPayloadError) {
        await this.#failWorkflowTask(task, { type: 'ExternalPayloadFailure', message: error.message, reason: error.code });
        return;
      }
      throw error;
    }
    const targeted = commands.find((command) => command['type'] === 'continue_as_new' && command['target_build'] !== undefined);
    let answer: Record<string, unknown> | undefined;
    try {
      // Native answers a repeat of the completion it recorded as `already_completed`.
      answer = await this.#deliver('complete workflow task', this.#claimEnds(task), { runId: task.run_id }, (signal) =>
        this.#transport.request<Record<string, unknown>>('complete workflow task', `/worker/workflow-tasks/${segment(task.task_id)}/complete`, {
          plane: 'worker',
          body: completion,
          signal,
          timeoutMs: REQUEST_TIMEOUT_MS,
          // Native reads a target build only at protocol 1.21 or later.
          ...this.#workflowProtocol(targeted === undefined ? undefined : TARGET_BUILD_PROTOCOL_VERSION),
        }),
      );
    } catch (error) {
      run.dispose();
      this.#sticky.delete(task.run_id);
      if (targeted?.['target_build'] === 'promoted' && error instanceof ServerError && error.status === 409 && error.reason === PROMOTED_BUILD_UNAVAILABLE) {
        // The task queue has no promoted build. Native recorded the refusal;
        // failing the task with its reason makes the task available again
        // later, as the Go SDK does.
        await this.#failWorkflowTask(task, {
          type: 'PromotedBuildUnavailable',
          message: 'The promoted build is unavailable for the successor workflow.',
          reason: PROMOTED_BUILD_UNAVAILABLE,
          protocolVersion: TARGET_BUILD_PROTOCOL_VERSION,
        });
        return;
      }
      if (error instanceof ServerError && error.body?.['task_status'] === 'ready') {
        // A cancellation overtook the task, or a condition's wait ended while
        // the task ran. The Server recorded nothing and offers it again.
        this.#logger.debug?.('the Server took the workflow task back and offers it again', { runId: task.run_id, reason: error.body['refused_reason'] ?? error.reason });
        return;
      }
      const undeclared = this.#undeclaredPatch(error, commands);
      if (undeclared !== undefined) {
        await this.#failWorkflowTask(task, await this.#workflowTaskFault(undeclared, rawHistory));
        return;
      }
      if (error instanceof ServerError && !undelivered(error) && !taskSettled(error) && (await this.#reportRefusal(task, error))) {
        return;
      }
      throw error;
    }
    const runStatus = typeof answer?.['run_status'] === 'string' ? answer['run_status'] : null;
    if (result.outcome === 'open' && (runStatus === null || !TERMINAL_RUN_STATUSES.has(runStatus))) {
      this.#rememberWarmRun(task, run, rawHistory);
    } else {
      run.dispose();
      this.#sticky.delete(task.run_id);
    }
  }

  /**
   * The staged patch that the Server refused because this worker doesn't
   * declare it. A worker without `supportedPatchIds` learns of it only here.
   */
  #undeclaredPatch(error: unknown, commands: ReadonlyArray<Record<string, unknown>>): WorkflowShapeError | undefined {
    if (!(error instanceof ServerError) || error.reason !== PATCH_UNREADY) {
      return undefined;
    }
    const markers = commands.filter((command) => command['type'] === 'record_version_marker' && this.#supportedPatches?.has(String(command['change_id'])) !== true);
    return markers.length === 0
      ? undefined
      : undeclaredPatch(
          markers.map((marker) => String(marker['change_id'])),
          markers.every((marker) => marker['min_supported'] === -1 && marker['max_supported'] === 1),
        );
  }

  /** The synchronous routes the engine calls while it holds this task's claim. */
  #taskRoutes(task: WorkflowTask, history: readonly HistoryEvent[]): WorkflowTaskRoutes {
    const answered = new Set<unknown>();
    const send = async (operation: string, path: string, body: Record<string, unknown>, signal?: AbortSignal, timeoutMs = TASK_ROUTE_TIMEOUT_MS): Promise<Record<string, unknown>> =>
      this.#transport.request<Record<string, unknown>>(operation, `/worker/workflow-tasks/${segment(task.task_id)}/${path}`, {
        plane: 'worker',
        timeoutMs,
        body: { lease_owner: task.lease_owner, workflow_task_attempt: task.workflow_task_attempt, registration_token: this.#token(), ...body },
        ...(signal === undefined ? {} : { signal }),
        ...(path === 'cancellation-scopes/checkpoint' ? this.#workflowProtocol() : {}),
      });
    // Native records a repeat once. Without the repeat the task would start
    // again, and with it the local activities that it ran.
    const route = async (operation: string, path: string, body: Record<string, unknown>): Promise<Record<string, unknown>> =>
      this.#deliver(operation, this.#claimEnds(task), { runId: task.run_id }, (signal) => send(operation, path, body, signal));
    const pending = (error: unknown): boolean =>
      error instanceof ServerError && error.status === 409 && error.reason === 'cancellation_scope_child_completion_not_established';
    const owesAnswer = (): boolean => {
      const ids = (type: string): unknown[] => history.filter((event) => event.event_type === type).map(({ payload }) => payload['update_id']);
      const closed = new Set([...answered, ...ids('UpdateCompleted')]);
      return ids('UpdateApplied').some((id) => !closed.has(id));
    };
    return {
      openScope: async (request) => {
        const answer = await route('open cancellation scope', 'cancellation-scopes/open', request);
        const scopeId = answer['scope_id'];
        if (answer['opened'] !== true || typeof scopeId !== 'string' || scopeId === '' || answer['sequence'] !== request.sequence) {
          throw new TransportError('open cancellation scope', 'invalid_response', 'the Server did not confirm the scope opening');
        }
        return { scope_id: scopeId };
      },
      checkpoint: async (request) => {
        const commands = request.commands.map((command) => toWireCommand(command, streamIdentity(task)));
        // One task can send several checkpoints from the same sequence, because
        // the answer to an update takes none. The Server refuses an ID that it
        // knows with other commands, so each has its own. A repeat keeps it.
        const body: Record<string, unknown> = { checkpoint_id: `ts:${randomUUID()}`, start_sequence: request.start_sequence, commands };
        await this.#offloadCommands(body, commands);
        const answer = await route('checkpoint scope prefix', 'cancellation-scopes/checkpoint', body).catch((error: unknown) => {
          throw this.#undeclaredPatch(error, commands) ?? error;
        });
        for (const { update_id: id } of commands) {
          answered.add(id);
        }
        const steps = request.commands.filter(({ type }) => !REPLIES.has(type)).length;
        if (answer['checkpointed'] !== true || answer['next_sequence'] !== request.start_sequence + steps) {
          throw new TransportError('checkpoint scope prefix', 'invalid_response', 'the Server did not confirm the scope prefix checkpoint');
        }
      },
      deliverScope: async (request) => {
        // The Server then also records when the cleanup time really ends. The deadline in history can be a year away.
        const body = { ...request, accepts_cleanup_ends_at: true };
        const expires = task.lease_expires_at === undefined || task.lease_expires_at === null ? Number.NaN : Date.parse(task.lease_expires_at);
        const deadline = Number.isFinite(expires) ? expires - STOP_PENDING_LEASE_MARGIN_MS : Date.now() + STOP_PENDING_BUDGET_MS;
        let prepared = false;
        /** Why the Server doesn't deliver yet, or null once it has. */
        const ask = async (): Promise<unknown> => {
          try {
            if (!prepared) {
              await route('prepare scope delivery', 'cancellation-scopes/prepare', body);
              prepared = true;
            }
            const answer = await route('deliver scope cancellation', 'cancellation-scopes/deliver', body);
            return answer['delivered'] === true ? null : answer['reason'];
          } catch (error) {
            if (pending(error)) {
              return (error as ServerError).reason;
            }
            throw error;
          }
        };
        for (let attempt = 0; ; attempt++) {
          const reason = await ask();
          if (reason === null) {
            return { delivered: true };
          }
          // The Server takes no task back that owes the answer to an update, so this one goes on asking.
          if ((reason !== STOP_PENDING && !owesAnswer()) || Date.now() >= deadline) {
            this.#logger.debug?.('scope delivery is waiting', { runId: task.run_id, scopeId: request.scope_id, reason });
            return { delivered: false };
          }
          await sleep(Math.min(100 * 2 ** attempt, 1_000));
        }
      },
      historyBudget: () => ({
        total_history_events: task.total_history_events,
        last_history_sequence: task.last_history_sequence,
        history_size_bytes: task.history_size_bytes,
        history_fan_out: task.history_fan_out,
        continue_as_new_recommended: task.continue_as_new_recommended,
        history_budget_pressure: task.history_budget_pressure,
        history_budget_pressure_dimensions: task.history_budget_pressure_dimensions,
      }),
      deliverRunCancellation: async (request) => {
        const answer = await route('deliver run cancellation', 'deliver-cancellation', request);
        return { delivered: answer['delivered'] === true };
      },
      runLocalActivity: async (request) => {
        // A refused renewal ends the claim. Without an answer, the local
        // activity goes on while the lease lasts that was confirmed last.
        const renew = async (): Promise<void> => {
          let answer: Record<string, unknown>;
          const sentAt = performance.now();
          const ends = this.#claimEnds(task) - LOCAL_LEASE_MARGIN_MS;
          try {
            answer = await send('heartbeat workflow task', 'heartbeat', {}, undefined, Math.min(TASK_ROUTE_TIMEOUT_MS, Math.max(Math.round(ends - sentAt), LOCAL_LEASE_MARGIN_MS)));
          } catch (error) {
            if (unanswered(error) && performance.now() < ends) {
              return;
            }
            throw new LocalClaimLost(`the workflow task lease could not be renewed: ${error instanceof Error ? error.message : String(error)}`);
          }
          if (answer['renewed'] !== true) {
            throw new LocalClaimLost('the Server did not renew the workflow task lease');
          }
          this.#holdLease(task, leaseEnd(sentAt, answer['lease_expires_at'], answer['server_time']));
          const requested = answer['cancellation_request'];
          const carried = task.cancellation_request;
          if (requested !== undefined && requested !== null && (carried === undefined || carried === null)) {
            claim.cancelled = true;
          }
        };
        const claim: LocalClaim = { renew, cancelled: false, stops: () => claim.cancelled && request.shielded !== true };
        const report = await this.#runLocalActivity(task, request, claim);
        return report !== null && claim.cancelled ? { ...report, cancelled: true } : report;
      },
    };
  }

  /** Replaces the external payloads in the named task fields with the inline envelopes they stand for. */
  async #resolvePayloads<T extends object>(task: T, fields: readonly (keyof T & string)[]): Promise<void> {
    for (const field of fields) {
      if (task[field] !== undefined && task[field] !== null) {
        task[field] = await this.#deliver('read an external payload', performance.now() + PAYLOAD_RETRY_MS, {}, () => this.#payloads.resolve(task[field]));
      }
    }
  }

  /**
   * Stores the command payloads the policy keeps by reference: the results of
   * workflows, updates and side effects, and the arguments of activities,
   * children and continue-as-new.
   */
  async #offloadCommands(body: Record<string, unknown>, commands: readonly Record<string, unknown>[]): Promise<void> {
    if (!this.#payloads.offloads) {
      return;
    }
    const slots: PayloadSlot[] = [];
    for (const command of commands) {
      switch (command['type']) {
        case 'complete_workflow':
        case 'complete_update':
        case 'record_side_effect':
          slots.push({ holder: command, key: 'result' });
          break;
        case 'schedule_activity':
        case 'start_child_workflow':
        case 'continue_as_new':
          slots.push({ holder: command, key: 'arguments' });
          break;
        default:
          break;
      }
    }
    await this.#deliver('store an external payload', performance.now() + PAYLOAD_RETRY_MS, {}, () => this.#payloads.offload(body, slots, 'completion', { kind: 'workflow' }));
  }

  // ---------------------------------------------------------- local activities

  /** Runs a local activity, or returns how it ended in an earlier task of the run whose lease ran out before the Server had the outcome. */
  async #runLocalActivity(task: WorkflowTask, request: LocalActivityRequest, claim: LocalClaim): Promise<LocalActivityReport | null> {
    const call = JSON.stringify([request.sequence, request.activity_type, encodeArguments(request.arguments)]);
    const kept = this.#localOutcomes.get(task.run_id)?.get(call);
    const report = kept ?? (await this.#localAttempts(task, request, claim));
    if (report === null) {
      return null;
    }
    // Before the renewal: the next task of the run may already be here.
    if (kept === undefined) {
      this.#keepLocalOutcome(task, request, call, report);
    }
    await claim.renew();
    return report;
  }

  /** Keeps how a local activity ended until its workflow task has recorded it. */
  #keepLocalOutcome(task: WorkflowTask, request: LocalActivityRequest, call: string, report: LocalActivityReport): void {
    const outcomes = this.#localOutcomes.get(task.run_id) ?? new Map<string, LocalActivityReport>();
    outcomes.set(call, report);
    this.#localOutcomes.delete(task.run_id);
    this.#localOutcomes.set(task.run_id, outcomes);
    const oldest = this.#localOutcomes.size > MAX_KEPT_LOCAL_RUNS ? this.#localOutcomes.keys().next().value : undefined;
    if (oldest !== undefined) {
      this.#localOutcomes.delete(oldest);
    }
    if (performance.now() >= this.#claimEnds(task)) {
      this.#logger.warn?.(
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
  async #localAttempts(task: WorkflowTask, request: LocalActivityRequest, claim: LocalClaim): Promise<LocalActivityReport | null> {
    const implementation = this.#activities.get(request.activity_type);
    if (implementation === undefined) {
      throw new Error(
        `local activity ${request.activity_type} is not registered on this worker; a local activity runs in the workflow worker, so register its implementation with implementActivity there`,
      );
    }
    const encoded = encodeArguments(request.arguments);
    const policy = request.retry_policy;
    const maxAttempts = Math.max(1, policy?.max_attempts ?? 1);
    const total = request.schedule_to_close_timeout === undefined ? null : Date.now() + request.schedule_to_close_timeout * 1000;
    const attempts: LocalActivityAttemptReport[] = [];
    let budget = MAX_LOCAL_HEARTBEATS;
    for (let number = 1; ; number++) {
      if (this.#graceOver) {
        throw new LocalClaimLost('the worker is shutting down');
      }
      const attemptId = await localAttemptId(task.task_id, task.workflow_task_attempt, request.sequence, number);
      await claim.renew();
      if (performance.now() >= this.#claimEnds(task)) {
        // This process stood still, and another worker may have the task by now. The Server knows.
        await claim.renew();
      }
      if (claim.stops()) {
        return null;
      }
      const startedAt = Date.now();
      const attempt: LocalAttempt | null =
        total !== null && startedAt >= total
          ? { kind: 'timed_out', timeoutKind: 'schedule_to_close', heartbeats: [] }
          : await this.#localAttempt(task, request, implementation, encoded, number, attemptId, total, budget, claim);
      if (attempt === null) {
        return null;
      }
      budget -= attempt.heartbeats.length;
      const report: LocalActivityAttemptReport = {
        attempt_id: attemptId,
        attempt_number: number,
        outcome: 'completed',
        duration_ms: Math.max(0, Date.now() - startedAt),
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
        await this.#localBackoffWait(backoff * 1000, total, claim);
        continue;
      }
      attempts.push(report);
      return terminalLocalReport(report.outcome, attempts, failed);
    }
  }

  /**
   * Runs one attempt until it settles, a timeout passes, or the claim ends. A
   * timed-out attempt's signal aborts and its outcome is discarded. If the run
   * is cancelled, the signal aborts too, and the attempt goes on until it
   * settles: null when it stopped for that reason, otherwise its outcome.
   */
  async #localAttempt(
    task: WorkflowTask,
    request: LocalActivityRequest,
    implementation: ActivityImplementation<readonly unknown[], unknown>,
    encoded: unknown,
    number: number,
    attemptId: string,
    total: number | null,
    budget: number,
    claim: LocalClaim,
  ): Promise<LocalAttempt | null> {
    const controller = new AbortController();
    const shutdown = new AbortController();
    shutdown.signal.addEventListener('abort', () => controller.abort(shutdown.signal.reason), { once: true });
    this.#localControllers.add(shutdown);
    const started = Date.now();
    const beats: LocalBeats = { active: true, last: started, elapsed: 0, reports: [], overflow: false };
    const info: ActivityInfo = Object.freeze({
      activityType: request.activity_type,
      taskId: task.task_id,
      activityExecutionId: `local:${task.run_id}:${request.sequence}`,
      activityAttemptId: attemptId,
      attemptNumber: number,
      workflowId: task.workflow_id,
      runId: task.run_id,
      workflowType: task.workflow_type,
      namespace: this.#transport.namespace,
      taskQueue: this.taskQueue,
      idempotencyKey: null,
      local: true,
      workerSessionId: null,
    });
    const context: ActivityContext = Object.freeze({
      info,
      signal: controller.signal,
      heartbeat: async (progress: HeartbeatOptions = {}): Promise<void> => {
        recordLocalHeartbeat(beats, controller.signal, budget, started, progress);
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
      this.#localControllers.delete(shutdown);
      return beats.reports;
    };
    let args: unknown[];
    try {
      args = decodeArguments(encoded, { longs: this.#options.longs ?? 'number' });
    } catch (error) {
      if (error instanceof CodecError) {
        return { kind: 'failed', failure: { type: 'ActivityCodecError', message: error.message, non_retryable: true }, heartbeats: close() };
      }
      close();
      throw error;
    }
    const settled = settleActivity(() => this.#runAttempt(implementation, context, args, controller));
    const attemptDeadline = request.start_to_close_timeout === undefined ? null : started + request.start_to_close_timeout * 1000;
    try {
      for (;;) {
        const { next, kind, wait } = nearestLocalDeadline(request, total, attemptDeadline, beats.last);
        const outcome = await within(settled, wait, shutdown.signal);
        if (outcome !== null) {
          if (claim.stops() && !outcome.value.ok && stoppedBySignal(outcome.value.error, controller.signal)) {
            return null;
          }
          return settledLocalAttempt(outcome.value, beats.overflow, close());
        }
        if (shutdown.signal.aborted) {
          throw new LocalClaimLost('the worker shut down while a local activity ran');
        }
        const deadline = localDeadlineState(request, next, kind, beats.last);
        if (deadline === 'extended') {
          continue;
        }
        if (deadline === 'passed') {
          controller.abort(new ActivityStopped('timed_out', `the local activity exceeded its ${kind.replaceAll('_', '-')} timeout`));
          return { kind: 'timed_out', timeoutKind: kind, heartbeats: close() };
        }
        await renewOrStop(claim.renew, controller);
        if (claim.stops() && !controller.signal.aborted) {
          controller.abort(new ActivityStopped('cancelled', 'the run was cancelled'));
        }
      }
    } finally {
      close();
    }
  }

  /** Waits out a retry's backoff, renewing the lease, until the schedule-to-close deadline or the run's cancellation at the latest. */
  async #localBackoffWait(ms: number, total: number | null, claim: LocalClaim): Promise<void> {
    const wake = Math.min(Date.now() + ms, total ?? Number.POSITIVE_INFINITY);
    const controller = new AbortController();
    this.#localControllers.add(controller);
    try {
      while (Date.now() < wake && !claim.stops()) {
        await sleep(Math.min(wake - Date.now(), LOCAL_LEASE_RENEWAL_MS), controller.signal);
        if (controller.signal.aborted) {
          throw new LocalClaimLost('the worker shut down during a local activity retry backoff');
        }
        await claim.renew();
      }
    } finally {
      this.#localControllers.delete(controller);
    }
  }

  /**
   * The failure a workflow task reports for an error thrown before its
   * commands were built. A payload this worker cannot decode, or an external
   * payload whose bytes do not match its reference, is `payload_type_mismatch`
   * with the history position of the event that carries it, as Go reports;
   * the message names the codec code and the event, never the payload.
   */
  async #workflowTaskFault(error: unknown, events: readonly HistoryEvent[]): Promise<WorkflowTaskFault> {
    if (error instanceof UnsupportedWorkflowPatchError) {
      // Native releases the task to a worker that declares the patch.
      return { type: 'worker_incompatibility', message: UNSUPPORTED_PATCH_MESSAGE, reason: UNSUPPORTED_PATCH, patch: error };
    }
    if (error instanceof WorkflowShapeError) {
      return refusalFault(error);
    }
    if (error instanceof UnhandledWorkflowRejection) {
      return { type: 'UnhandledRejection', message: error.message, reason: 'unhandled_rejection' };
    }
    if (error instanceof HistoryPayloadError) {
      return {
        type: 'PayloadDecodeFailure',
        message: `workflow history payload could not be decoded: ${error.code} in ${error.eventType} at history sequence ${error.sequence}`,
        reason: 'payload_type_mismatch',
        sequence: error.sequence,
      };
    }
    if (error instanceof CodecError) {
      return { type: 'PayloadDecodeFailure', message: `workflow arguments could not be decoded: ${error.code}`, reason: 'payload_type_mismatch' };
    }
    if (error instanceof ExternalPayloadError) {
      if (error.code !== 'external_payload_integrity_mismatch') {
        return { type: 'ExternalPayloadFailure', message: error.message, reason: error.code };
      }
      const event = await this.#unresolvableEvent(events);
      const fault: WorkflowTaskFault = {
        type: 'ExternalPayloadFailure',
        message: `external payload failed verification: ${error.code}${event === null ? '' : ` in ${event.event_type} at history sequence ${event.sequence}`}`,
        reason: 'payload_type_mismatch',
      };
      if (event !== null) {
        fault.sequence = event.sequence;
      }
      return fault;
    }
    return { type: 'WorkflowTaskFailure', message: error instanceof Error ? error.message : String(error), reason: 'workflow_task_failure' };
  }

  /** The first history event whose external payloads do not resolve, or null. Verified payloads are cached, so only the failing one is fetched again. */
  async #unresolvableEvent(events: readonly HistoryEvent[]): Promise<HistoryEvent | null> {
    for (const event of events) {
      try {
        await this.#payloads.resolve(structuredClone(event));
      } catch (error) {
        if (error instanceof ExternalPayloadError) {
          return event;
        }
        throw error;
      }
    }
    return null;
  }

  /**
   * Fails a task whose completion the Server refused. The Server recorded
   * nothing and still leases the task to this worker, so without the report
   * nobody gets the task until the lease ends, and `/debug` doesn't show why.
   * A run that is being cancelled may not have that long. False if the Server
   * refuses the report too.
   *
   * The report has a reason of its own, and the Server's is in the message: some
   * reasons, and without one some words in the message, would block the run.
   */
  async #reportRefusal(task: WorkflowTask, refusal: ServerError): Promise<boolean> {
    try {
      await this.#failWorkflowTask(task, { type: 'WorkflowTaskCompletionRefused', message: refusal.message, reason: 'workflow_task_completion_refused' });
      return true;
    } catch (error) {
      if (error instanceof ServerError) {
        return false;
      }
      throw error;
    }
  }

  async #failWorkflowTask(task: WorkflowTask, failure: WorkflowTaskFault): Promise<void> {
    const { patch, ...logged } = failure;
    // Routine: the run goes on when the event arrives.
    const level = failure.type === WAITING_FOR_HISTORY ? 'debug' : 'warn';
    this.#logger[level]?.('workflow task failed', { runId: task.run_id, workflowType: task.workflow_type, ...logged });
    const report: Record<string, unknown> = { type: failure.type, message: failure.message === '' ? failure.type : failure.message };
    if (failure.reason !== null) {
      report['reason'] = failure.reason;
    }
    if (failure.sequence !== undefined) {
      report['sequence'] = failure.sequence;
    }
    if (patch !== undefined) {
      Object.assign(report, unsupportedPatch(patch));
    }
    const body = {
      lease_owner: task.lease_owner,
      workflow_task_attempt: task.workflow_task_attempt,
      registration_token: this.#token(),
      failure: report,
    };
    await this.#deliver('fail workflow task', this.#claimEnds(task), { runId: task.run_id }, async (signal, repeated) => {
      try {
        await this.#transport.request('fail workflow task', `/worker/workflow-tasks/${segment(task.task_id)}/fail`, {
          plane: 'worker',
          ...this.#workflowProtocol(failure.protocolVersion),
          body,
          signal,
          timeoutMs: REQUEST_TIMEOUT_MS,
        });
      } catch (error) {
        // The first report ended the claim, or its lease did: either way the task is no longer this worker's.
        if (!(repeated && error instanceof ServerError && error.status === 409)) {
          throw error;
        }
      }
    });
  }

  // ----------------------------------------------------------- activity tasks

  /** Gives a stopping worker's activities, local ones too, the grace period, and then stops them. `idle` aborts when nothing runs any more. */
  async #drain(idle: AbortSignal): Promise<void> {
    const grace = this.#options.activityShutdownGraceMs ?? DEFAULT_SHUTDOWN_GRACE_MS;
    const running = this.#activeActivityTasks;
    if (running > 0 && grace > 0) {
      this.#logger.info?.(`stopping: waiting for ${running} running ${running === 1 ? 'activity' : 'activities'} to finish`, { forAtMostSeconds: grace / 1000 });
    }
    await sleep(grace, idle);
    if (idle.aborted) {
      return;
    }
    this.#graceOver = true;
    const reason = new ActivityStopped('worker_shutdown', 'the worker is shutting down');
    for (const controller of this.#localControllers) {
      controller.abort(reason);
    }
    for (const [controller, task] of this.#activityControllers) {
      if (!controller.signal.aborted && !this.#reported.has(task)) {
        this.#logger.warn?.('an activity still runs at the end of the shutdown time; its signal is aborted', {
          activityType: task.activity_type,
          workflowId: task.workflow_id,
          runId: task.run_id,
          attempt: task.attempt_number,
        });
      }
      controller.abort(reason);
    }
  }

  async #handleActivityTask(task: ActivityTask): Promise<void> {
    this.#activeActivityTasks++;
    const controller = new AbortController();
    this.#activityControllers.set(controller, task);
    if (this.#graceOver) {
      controller.abort(new ActivityStopped('worker_shutdown', 'the worker is shutting down'));
    }
    try {
      await this.#runActivity(task, controller);
    } finally {
      this.#endRenewal(task);
      this.#activityControllers.delete(controller);
      this.#activeActivityTasks--;
    }
  }

  async #runActivity(task: ActivityTask, controller: AbortController): Promise<void> {
    const resume: HeartbeatResume = heartbeatResume(task, this.#transport.namespace, this.taskQueue);
    if (resume.kind === 'invalid') {
      // Refused before the activity runs, as in the Go, PHP, Python and Rust
      // SDKs: nothing is reported, the lease expires and the Server offers
      // the attempt again.
      this.#logger.error?.('activity claim has an inconsistent heartbeat checkpoint; the attempt is not run', {
        taskId: task.task_id,
        activityType: task.activity_type,
        reason: resume.reason,
      });
      return;
    }
    // The claim admitted the session, so it is held from here on, even when
    // the attempt fails before its function runs.
    const claimedSession = this.#sessions === null ? null : parseClaimedWorkerSession(task.worker_session);
    const heldSession = this.#sessions === null ? null : this.#sessions.begin(claimedSession, this.workerId);
    let sessionEnded = false;
    const finishSession = async (): Promise<void> => {
      if (sessionEnded || heldSession === null || this.#sessions === null) {
        return;
      }
      sessionEnded = true;
      if (this.#sessions.end(heldSession)) {
        // The Server refuses to renew an activity whose session is closed.
        this.#endRenewal(task);
        await this.#closeHeldSession(heldSession, heldSession.closeReason ?? 'closed_by_activity');
      }
    };
    this.#keepLease(task, controller, heldSession);
    const implementation = this.#activities.get(task.activity_type);
    if (implementation === undefined) {
      await finishSession();
      await this.#failActivity(task, { type: 'ActivityNotRegistered', message: `activity type ${task.activity_type} is not registered on this worker`, non_retryable: false });
      return;
    }
    let args: unknown[] | null;
    try {
      args = await this.#activityArguments(task);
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
      namespace: task.namespace ?? this.#transport.namespace,
      taskQueue: this.taskQueue,
      idempotencyKey: task.idempotency_key ?? null,
      local: false,
      workerSessionId: heldSession?.id ?? claimedSession?.sessionId ?? null,
    });
    const context: ActivityContext = Object.freeze({
      info,
      signal: controller.signal,
      heartbeat: (progress?: HeartbeatOptions) => this.#heartbeatActivity(task, controller, heldSession, progress),
      lastHeartbeatCheckpoint: (): ActivityHeartbeatCheckpoint | null => {
        if (resume.kind !== 'available') {
          throw new ActivityHeartbeatResumeUnavailable();
        }
        return resume.checkpoint;
      },
      closeWorkerSession: (reason?: string): void => {
        if (this.#sessions === null || heldSession === null) {
          throw new NoWorkerSessionError();
        }
        let normalizedReason: string | undefined;
        if (reason !== undefined) {
          if (typeof reason !== 'string' || reason.trim() === '' || reason.trim().length > 255) {
            throw new TypeError('closeWorkerSession reason must be a non-empty string of at most 255 characters');
          }
          normalizedReason = reason.trim();
        }
        if (!this.#sessions.requestClose(heldSession, normalizedReason)) {
          throw new NoWorkerSessionError('the worker session has already ended');
        }
      },
    });
    let value: unknown;
    try {
      value = await this.#runAttempt(implementation, context, args, controller);
    } catch (error) {
      await finishSession();
      await this.#reportActivityError(task, controller, error);
      return;
    }
    await finishSession();
    await this.#completeActivity(task, controller, value);
  }

  /** The activity task's decoded arguments, or null once a failure that stops it was reported. */
  async #activityArguments(task: ActivityTask): Promise<unknown[] | null> {
    try {
      await this.#resolvePayloads(task, ['arguments']);
      return decodeArguments(task.arguments, { longs: this.#options.longs ?? 'number' });
    } catch (error) {
      if (error instanceof ExternalPayloadError) {
        await this.#failActivity(task, { type: 'ExternalPayloadFailure', message: error.message, non_retryable: !error.retryable });
        return null;
      }
      if (error instanceof CodecError) {
        await this.#failActivity(task, { type: 'ActivityCodecError', message: error.message, non_retryable: true, kind: 'decode_failure' });
        return null;
      }
      throw error;
    }
  }

  /** Reports an activity that threw, unless its attempt was stopped in a way the Server already settled. */
  async #reportActivityError(task: ActivityTask, controller: AbortController, error: unknown): Promise<void> {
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
      await this.#failActivity(task, WORKER_LOST);
      return;
    }
    const causes = failureCauses(error, this.#causeLimits ?? CAUSE_LIMITS);
    if (this.#causeLimits === null && causes.splice(0).length > 0 && !this.#causesWarned) {
      this.#causesWarned = true;
      this.#logger.warn?.('an activity failure has a FailureCause, but the Server takes none; failures are reported without their causes. Start the Server with DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true', { activityType: task.activity_type });
    }
    await this.#failActivity(task, { ...failureReport(error, 'TypeScriptActivityFailure'), ...(causes.length === 0 ? {} : { causes }) }, error);
  }

  /**
   * Runs the function of an activity attempt. If it leaves a rejected promise
   * behind while it runs, the attempt fails with that error and its signal
   * aborts. Later rejections of the function are only logged until it settles.
   */
  async #runAttempt(implementation: ActivityImplementation<readonly unknown[], unknown>, context: ActivityContext, args: readonly unknown[], controller: AbortController): Promise<unknown> {
    const rejections = this.#rejections;
    if (rejections === null) {
      return await implementation.run(context, ...args);
    }
    return await new Promise((resolve, reject) => {
      const { activityType, activityAttemptId, workflowId, runId } = context.info;
      const owner = new RejectionOwner((reason) => {
        this.#logger.error?.('activity code left a promise that rejected and that nothing handles; the attempt fails', {
          activityType,
          activityAttemptId,
          workflowId,
          runId,
          error: reasonStack(reason),
        });
        reject(reason);
        // The failure is reported first: an aborted signal also means that a claim was lost.
        void macrotask().then(() => controller.abort(reason));
      });
      // What the function left behind in its last turn still belongs to it.
      const settle = async (report: () => void): Promise<void> => {
        await macrotask();
        owner.active = false;
        report();
      };
      rejections.run(owner, async () => await implementation.run(context, ...args)).then(
        (value) => settle(() => resolve(value)),
        (error: unknown) => settle(() => reject(error)),
      );
    });
  }

  /** Completes the activity task with its encoded result, stored by reference when it is large. */
  async #completeActivity(task: ActivityTask, controller: AbortController, value: unknown): Promise<void> {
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
        await this.#failActivity(task, { type: 'ActivityCodecError', message: error.message, non_retryable: true, kind: 'malformed_output' });
        return;
      }
      throw error;
    }
    const body: Record<string, unknown> = { ...this.#activityFence(task), result };
    if (await this.#offloadActivityResult(task, body)) {
      await this.#reportActivity(task, 'complete', { result: body['result'] });
    }
  }

  /** Stores a large activity result by reference; false once the failure that stops it was reported. */
  async #offloadActivityResult(task: ActivityTask, body: Record<string, unknown>): Promise<boolean> {
    this.#reported.add(task);
    try {
      if (task.namespace !== undefined && task.namespace.toLowerCase() !== this.#transport.namespace.toLowerCase() && this.#payloads.offloads) {
        throw new ExternalPayloadError('upload activity result', 'external_payload_completion_invalid', `the activity claim names namespace ${task.namespace}, not this worker's`);
      }
      await this.#deliver('store an external payload', performance.now() + PAYLOAD_RETRY_MS, { taskId: task.task_id, activityType: task.activity_type }, () =>
        this.#payloads.offload(body, [{ holder: body, key: 'result' }], 'request', {
          kind: 'activity',
          taskId: task.task_id,
          attemptId: task.activity_attempt_id,
          leaseOwner: task.lease_owner,
        }),
      );
      return true;
    } catch (error) {
      if (error instanceof ExternalPayloadError) {
        await this.#failActivity(task, { type: 'ExternalPayloadFailure', message: error.message, non_retryable: !error.retryable });
        return false;
      }
      if (undelivered(error)) {
        this.#outcomeLost(task, 'complete', error);
        return false;
      }
      throw error;
    }
  }

  #activityFence(task: ActivityTask): Record<string, unknown> {
    return { activity_attempt_id: task.activity_attempt_id, lease_owner: task.lease_owner, registration_token: this.#token() };
  }

  #stopActivityForReason(controller: AbortController, heldSession: HeldWorkerSession | null, reason: string, fallbackMessage: string): void {
    if (SESSION_LOST_REASONS.has(reason)) {
      if (heldSession !== null) {
        this.#sessions?.drop(heldSession);
      }
      this.#stopActivity(controller, 'session_lost', `the activity worker session was lost (${reason})`);
      return;
    }
    this.#stopActivity(controller, 'lease_lost', fallbackMessage);
  }

  async #heartbeatActivity(
    task: ActivityTask,
    controller: AbortController,
    heldSession: HeldWorkerSession | null,
    progress: HeartbeatOptions = {},
  ): Promise<void> {
    if (controller.signal.aborted) {
      return;
    }
    const body: Record<string, unknown> = {
      activity_attempt_id: task.activity_attempt_id,
      lease_owner: task.lease_owner,
      registration_token: this.#token(),
    };
    for (const key of ['message', 'current', 'total', 'unit', 'details'] as const) {
      if (progress[key] !== undefined) {
        body[key] = progress[key];
      }
    }
    const startedAt = Date.now();
    const sentAt = performance.now();
    let answer: Record<string, unknown>;
    try {
      answer = await this.#transport.request<Record<string, unknown>>('record activity heartbeat', `/worker/activity-tasks/${segment(task.task_id)}/heartbeat`, {
        plane: 'worker',
        body,
        timeoutMs: HEARTBEAT_TIMEOUT_MS,
      });
    } catch (error) {
      if (error instanceof ServerError && error.status === 409) {
        this.#stopActivityForReason(controller, heldSession, error.reason, `the Server refused the heartbeat (${error.reason})`);
        return;
      }
      if (!unanswered(error)) {
        throw error;
      }
      this.#missedHeartbeat(task, controller, 'heartbeat', error);
      return;
    }
    this.#heldAttempt(task, controller, heldSession, answer, sentAt, startedAt);
  }

  /** Takes the Server's answer to a heartbeat or a lease renewal: the attempt goes on with a new lease, or stops. */
  #heldAttempt(task: ActivityTask, controller: AbortController, heldSession: HeldWorkerSession | null, answer: Record<string, unknown>, sentAt: number, startedAt: number): void {
    if (this.#missedHeartbeats.delete(task)) {
      this.#logger.info?.('activity heartbeats reach the Server again', { taskId: task.task_id, activityType: task.activity_type });
    }
    if (answer['cancel_requested'] === true) {
      this.#stopActivity(controller, 'cancelled', 'the activity was cancelled');
      return;
    }
    if (answer['can_continue'] === false) {
      const reason = typeof answer['reason'] === 'string' ? answer['reason'] : 'unknown';
      this.#stopActivityForReason(controller, heldSession, reason, `the attempt can no longer continue (${reason})`);
      return;
    }
    this.#holdLease(task, leaseEnd(sentAt, answer['lease_expires_at'], answer['server_time'] ?? answer['last_heartbeat_at']));
    if (heldSession !== null) {
      // Both also renew the session lease on the Server.
      heldSession.renewedAtMs = startedAt;
    }
    this.#renewLater(task);
  }

  /**
   * Renews the lease of an activity from its claim until its outcome is
   * reported or its signal aborts. A renewal is no heartbeat: the Server
   * records nothing, and the activity's timeouts go on.
   */
  #keepLease(task: ActivityTask, controller: AbortController, heldSession: HeldWorkerSession | null): void {
    this.#renewals.set(task, { controller, heldSession, timer: undefined, failures: 0 });
    controller.signal.addEventListener('abort', () => this.#endRenewal(task), { once: true });
    this.#renewLater(task);
  }

  #endRenewal(task: ActivityTask): void {
    clearTimeout(this.#renewals.get(task)?.timer);
    this.#renewals.delete(task);
  }

  /** Plans the next renewal. A heartbeat plans it anew, because its lease can be shorter than the one before. */
  #renewLater(task: ActivityTask, delayMs = Math.min((this.#claimEnds(task) - performance.now()) / 3, LEASE_RENEWAL_MS)): void {
    const renewal = this.#renewals.get(task);
    if (renewal !== undefined) {
      clearTimeout(renewal.timer);
      renewal.timer = setTimeout(() => void this.#renewLease(task, renewal), Math.max(delayMs, 0));
    }
  }

  async #renewLease(task: ActivityTask, renewal: LeaseRenewal): Promise<void> {
    const { controller, heldSession } = renewal;
    const lease = this.#leases.get(task);
    const startedAt = Date.now();
    const sentAt = performance.now();
    const left = this.#claimEnds(task) - sentAt;
    let answer: Record<string, unknown>;
    try {
      answer = await this.#transport.request<Record<string, unknown>>('renew activity lease', `/worker/activity-tasks/${segment(task.task_id)}/renew-lease`, {
        plane: 'worker',
        body: this.#activityFence(task),
        // Half of what is left, so that there is time for another attempt.
        timeoutMs: Math.round(Math.max(Math.min(left / 2, HEARTBEAT_TIMEOUT_MS), MIN_RENEWAL_TIMEOUT_MS)),
      });
    } catch (error) {
      if (this.#renewals.get(task) !== renewal) {
        return;
      }
      if (error instanceof ServerError && !unanswered(error)) {
        if (error.body?.['cancel_requested'] === true) {
          this.#stopActivity(controller, 'cancelled', 'the activity was cancelled');
        } else {
          this.#stopActivityForReason(controller, heldSession, error.reason, `the Server refused to renew the lease (${error.reason})`);
        }
        return;
      }
      this.#missedHeartbeat(task, controller, 'lease renewal', error);
      renewal.failures++;
      const wanted = tokenRefused(error) ? backoff(renewal.failures) : repeatDelay(renewal.failures, error);
      this.#renewLater(task, Math.min(wanted, this.#claimEnds(task) - performance.now()));
      return;
    }
    renewal.failures = 0;
    // A heartbeat was answered in the meantime: its lease may be the later one, and it planned the next renewal.
    if (this.#renewals.get(task) === renewal && this.#leases.get(task) === lease) {
      this.#heldAttempt(task, controller, heldSession, answer, sentAt, startedAt);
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
      await this.#deliver(
        operation,
        ends,
        named,
        async (signal) =>
          await this.#transport.request<Record<string, unknown>>(operation, `/worker/activity-tasks/${segment(task.task_id)}/${route}`, {
            plane: 'worker',
            body: { ...this.#activityFence(task), ...fields },
            signal,
            timeoutMs: HEARTBEAT_TIMEOUT_MS,
          }),
        unanswered,
      );
    try {
      const request = stopRequest(await send('read activity status', 'status', Math.max(this.#claimEnds(task), performance.now() + STOP_RETRY_MS)));
      if (request !== null) {
        await send('acknowledge activity cancellation', 'acknowledge-cancellation', request.ends, { request_id: request.id });
      }
    } catch (error) {
      this.#logger.warn?.('could not acknowledge the activity stop', { ...named, error: error instanceof Error ? error.message : String(error) });
    }
  }

  /**
   * A heartbeat or a lease renewal got no answer. That says nothing about the claim, so the
   * activity goes on until the lease ends that the Server last confirmed.
   */
  #missedHeartbeat(task: ActivityTask, controller: AbortController, request: 'heartbeat' | 'lease renewal', error: unknown): void {
    if (performance.now() >= this.#claimEnds(task)) {
      this.#stopActivity(controller, 'lease_lost', `the Server answered no ${request} until the lease ended (${String(error)})`);
      return;
    }
    if (!this.#missedHeartbeats.has(task)) {
      this.#missedHeartbeats.add(task);
      this.#logger.warn?.(`an activity ${request} got no answer; the activity goes on while its lease lasts`, {
        taskId: task.task_id,
        activityType: task.activity_type,
        error: String(error),
      });
    }
  }

  #stopActivity(controller: AbortController, reason: ActivityStopReason, message: string): void {
    if (!controller.signal.aborted) {
      controller.abort(new ActivityStopped(reason, message));
    }
  }

  /** Logs and reports a failed attempt. `thrown` is the error its function threw. */
  async #failActivity(task: ActivityTask, failure: FailureReport, thrown?: unknown): Promise<void> {
    const next = afterFailure(task, failure);
    const stack = thrown instanceof Error ? ownStack(thrown.stack) : undefined;
    this.#logger.warn?.('activity attempt failed', {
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
    await this.#reportActivity(task, 'fail', { failure }, causes === undefined ? undefined : { failure: bare });
  }

  /**
   * Logs that an attempt's outcome never reached the Server. If the worker
   * is stopping, `run()` rejects with it, unless the activity was `interrupted`
   * and so has no outcome of its own.
   */
  #outcomeLost(task: ActivityTask, action: 'complete' | 'fail', error: unknown, interrupted = false): void {
    const { activity_type: activityType, attempt_number: attempt } = task;
    const stopping = this.#stop?.signal.aborted === true;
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
      this.#logger.warn?.(`the Server could not be told ${when} that the activity was interrupted`, fields);
      return;
    }
    this.#logger.error?.(`activity ${action} could not be delivered ${when}, so its outcome is lost`, fields);
    if (stopping) {
      this.#lost.push({ outcome: { activityType, workflowId: task.workflow_id ?? null, runId: task.run_id ?? null, attempt }, error });
    }
  }

  /**
   * Reports an attempt's outcome, repeating the report until the Server answers
   * it or the lease ends. When the Server refuses the causes of a failure, it
   * recorded nothing, and `withoutCauses` is sent.
   */
  async #reportActivity(task: ActivityTask, action: 'complete' | 'fail', fields: Record<string, unknown>, withoutCauses?: Record<string, unknown>): Promise<void> {
    this.#reported.add(task);
    this.#endRenewal(task);
    const operation = `${action} activity task`;
    const named = { taskId: task.task_id, activityType: task.activity_type };
    let body = { ...this.#activityFence(task), ...fields };
    let refused = false;
    try {
      await this.#deliver(operation, this.#claimEnds(task), named, async (signal, repeated) => {
        const send = () => this.#transport.request(operation, `/worker/activity-tasks/${segment(task.task_id)}/${action}`, { plane: 'worker', body, signal, timeoutMs: REQUEST_TIMEOUT_MS });
        try {
          await send().catch((error: unknown) => {
            if (withoutCauses === undefined || !(error instanceof ServerError) || !CAUSES_REFUSED.has(String(error.reason))) {
              throw error;
            }
            this.#logger.warn?.('the Server refused the causes of an activity failure; the failure is reported without them', { ...named, reason: error.reason });
            body = { ...body, ...withoutCauses };
            return send();
          });
        } catch (error) {
          if (!(repeated && error instanceof ServerError && error.status === 409)) {
            throw error;
          }
          // The Server recorded an earlier copy whose answer was lost.
          if (!alreadyRecorded(error, task, action)) {
            if (action !== 'fail' || error.reason !== 'stale_attempt' || error.body?.['attempt_status'] !== undefined) {
              throw error;
            }
            // Native does not say how the attempt ended when it refuses a failure, so this is not taken for delivered.
            refused = true;
            this.#logger.warn?.('the attempt was already closed when its failure was sent again; the Server does not say whether it recorded the first copy', named);
          }
        }
      });
    } catch (error) {
      if (error instanceof ServerError && error.reason === 'task_not_found') {
        if (!this.#unknownTasks.has(task)) {
          this.#logger.warn?.('the Server has no record of this activity any more, so its outcome is lost', named);
        }
        return;
      }
      if (error instanceof ServerError && error.status === 409) {
        // The attempt was already closed, cancelled or reassigned.
        const replaced = this.#registration?.registrationToken === this.#lostToken || REGISTRATION_LOST.has(error.reason);
        this.#logger.warn?.(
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
}

export { WORKER_PROTOCOL_VERSION };
