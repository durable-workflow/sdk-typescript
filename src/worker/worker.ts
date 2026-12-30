// The worker: registration, long polls, heartbeats, workflow and activity
// task execution, and graceful shutdown through an AbortSignal.
//
// Payloads stored by reference are fetched and verified before a task runs,
// and large results are stored by reference in a namespace with external
// storage.
//
// It uses only global `fetch` and Web APIs (AbortController, setTimeout,
// crypto.randomUUID). The codec runs at the wire boundary: workflow inputs,
// activity arguments and results are decoded from and encoded to Avro
// envelopes here, and the replay engine only sees values.

import { CodecError } from '../codec/errors.ts';
import { randomUUID } from '../random.ts';
import { backoff, objectBlock, permanentPollRefusal, registrationLost, registrationRefused, retryable, transient, unanswered, undelivered, workerUnknown } from './answers.ts';
import { type ActivityDelivery, type ActivityTask, ActivityTasks } from './activity-tasks.ts';
import { HEARTBEAT_TIMEOUT_MS, PAYLOAD_RETRY_MS, REQUEST_TIMEOUT_MS, resolvePayloads, type WorkerContext } from './context.ts';
import { GOODBYE_AFTER_LOSS_MS, GOODBYE_TIMEOUT_MS, SessionLeases } from './session-leases.ts';
import { describeReason, reasonStack } from './thrown.ts';
import { Claims, leaseEnd } from './claims.ts';
import { sha256Hex } from './digest.ts';
import { LOCAL_LEASE_MARGIN_MS, LocalActivities, type LocalClaim, LocalClaimLost } from './local-activities.ts';
import { macrotask, sleep } from './sleep.ts';
import { toWireCommand } from './wire.ts';
import { openRejectionScope, RejectionOwner, type RejectionScope } from './rejections.ts';
import { SDK_IDENTITY, SDK_VERSION } from '../version.ts';
import { type CauseLimits, causeLimits, classifyFailure } from '../failure.ts';
import { ExternalPayloadError, ExternalPayloads, type ExternalPayloadOptions, type PayloadSlot } from '../transport/external-payload.ts';
import { HttpTransport, segment, ServerError, TransportError, type TransportOptions, WORKER_PROTOCOL_VERSION } from '../transport/http.ts';
import { checkServerVersion } from '../transport/version.ts';
import { decodeArguments, fromEnvelope, type LongDecoding, toEnvelope } from '../transport/payload.ts';
import { RunCache } from '../workflow/cache.ts';
import { provedStart } from '../workflow/clock.ts';
import { type ChangedArguments, changedPaths, changedStep } from '../workflow/argument-comparison.ts';
import { type ActivationResult, OutdatedRunError, WorkflowRun } from '../workflow/engine.ts';
import { HistoryPayloadError, type RefusalKind, WorkflowShapeError } from '../workflow/errors.ts';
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
import type { Command, HistoryEvent, WorkflowTaskRoutes } from '../workflow/protocol.ts';
import { definitionFingerprint, type WorkflowDefinition } from '../workflow/references.ts';
import {
  type ActivityImplementation,
  ActivityOutcomesLostError,
  ActivityStopped,
  WorkerIdInUseError,
} from './activity.ts';
import {
  type NormalizedWorkerSessionsConfig,
  normalizeWorkerSessionsOptions,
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
   * How many worker sessions this worker holds at once (default 10), and the
   * labels of what its machine offers. Every worker takes sessions.
   */
  workerSessions?: WorkerSessionsOptions;
  /**
   * External payload storage. Task arguments, history payloads, signal and
   * update arguments stored by reference are always fetched and verified.
   * Large activity results and workflow command payloads are stored by
   * reference if the namespace has external storage.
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
}

/** The protocol version at which Native reads a continue-as-new target build. */
const TARGET_BUILD_PROTOCOL_VERSION = '1.21';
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

const WAITING_FOR_HISTORY = 'WorkflowTaskWaitingForHistory';

/** TypeScript handlers take any arguments: one variadic, optional parameter. */
const VARIADIC_PARAMETERS = [
  { name: 'input', position: 0, required: false, variadic: true, default_available: false, default: null, type: '', allows_null: true },
];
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
/** The registration capability of a worker that confirms an activity before it runs it. */
const ACTIVITY_DELIVERY = 'activity_delivery_release_v1';
const CALLER_WAITS_MS = 10_000;
/** How long running activities may finish at shutdown. Kubernetes gives a container 30 seconds, and the worker still has to report. */
const DEFAULT_SHUTDOWN_GRACE_MS = 25_000;
/** For how many steps the worker remembers that it warned about their arguments. */
const MAX_WARNED_ARGUMENTS = 10_000;

/** Whether the Server only reserves an activity for a worker that confirms it. */
function reservesActivities(served: Record<string, unknown> | null): boolean {
  const delivery = objectBlock(served?.[ACTIVITY_DELIVERY]);
  return delivery?.['supported'] === true && delivery['version'] === 1;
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

/** Waits until fewer than `slots` tasks are in flight, or `stop` aborts. */
async function waitForSlot(inflight: ReadonlySet<Promise<void>>, slots: number, stop: AbortSignal): Promise<void> {
  while (inflight.size >= slots && !stop.aborted) {
    await Promise.race([...inflight, new Promise<void>((resolve) => stop.addEventListener('abort', () => resolve(), { once: true }))]);
  }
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
): Promise<Record<string, unknown> | null> {
  const replayed = await run.activate(Array.isArray(task.history_events) ? task.history_events : [], { readOnly: true });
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

/** Refusals that mean this workflow task claim is no longer the current one. */
const CLAIM_LOST = new Set(['workflow_task_attempt_mismatch', 'lease_owner_mismatch', 'lease_expired', 'stale_worker_registration', 'run_closed', 'task_not_found']);

function claimLost(error: unknown): boolean {
  return error instanceof LocalClaimLost || (error instanceof ServerError && (error.status === 409 || error.status === 404) && CLAIM_LOST.has(error.reason));
}

/** Whether a refused completion means that the task isn't this worker's to report: another claim holds it, or it's already settled. */
function taskSettled(error: ServerError): boolean {
  return claimLost(error) || registrationLost(error) || error.reason === 'task_not_leased' || error.reason === 'conflicting_completion';
}

/** The protocol version from which Native accepts `local_activities`. */
const LOCAL_ACTIVITIES_PROTOCOL_VERSION = '1.18';

/** Names a registration in logs without exposing its token, as the PHP SDK does. */
async function registrationLabel(token: string): Promise<string | undefined> {
  return (await sha256Hex(token))?.slice(0, 12);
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

/** A step of a workflow has a value that no payload can hold. */
class UnsendableStep extends Error {
  readonly refusal: CodecError;

  constructor(refusal: CodecError) {
    super(refusal.message);
    this.refusal = refusal;
  }
}

/** The steps of a task as they go to the Server. */
function toWireCommands(task: WorkflowTask, commands: readonly Command[]): Record<string, unknown>[] {
  try {
    return commands.map((command) => toWireCommand(command, streamIdentity(task)));
  } catch (error) {
    throw error instanceof CodecError ? new UnsendableStep(error) : error;
  }
}

/** The failure of a task whose workflow code the SDK refuses. No kind is a reason for which the Server takes the run for one that cannot be replayed. */
function refusalFault({ kind, message }: { readonly kind: RefusalKind; readonly message: string }): WorkflowTaskFault {
  return { type: `WorkflowRefusal:${kind}`, message, reason: kind };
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
  /** Set while the worker runs with a registration. */
  #refusals: TokenRefusals | null = null;
  readonly #options: WorkerOptions;
  readonly #workflows = new Map<string, WorkflowDefinition<readonly unknown[], unknown>>();
  readonly #activities = new Map<string, ActivityImplementation<readonly unknown[], unknown>>();
  readonly #logger: WorkerLogger;
  readonly #claims: Claims;
  readonly #localActivities: LocalActivities;
  readonly #cache: RunCache;
  readonly #sticky = new StickyState({
    onEvict: (runId) => {
      this.#cache.evict(runId);
    },
  });
  readonly #stickyCapacity: number;
  readonly #stickyTtlSeconds: number;
  readonly #workerSessionsConfig: NormalizedWorkerSessionsConfig;
  readonly #context: WorkerContext;
  readonly #sessionLeases: SessionLeases;
  readonly #activityTasks: ActivityTasks;
  readonly #payloads: ExternalPayloads;
  #registration: Registration | null = null;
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
  /** When the shutdown grace period of a stopping worker is over. */
  #stopEnds = 0;
  #running = false;
  #stop: AbortController | null = null;
  /** Aborts when a stopping worker runs nothing any more, and closes the polls that are still open. */
  #polls: AbortController | null = null;
  /** Tasks of every kind that run now. */
  #runningTasks = 0;
  /** Whether the worker is stopping and its activities had their grace period. */
  #graceOver = false;
  /** Event types already logged as passed over. */
  readonly #passedOver = new Set<string>();
  /** Takes the rejections that workflow and activity code leaves behind, while the worker runs. */
  #rejections: RejectionScope | null = null;
  /** The owner of the promises that each run's workflow code creates, and the first one it left behind. */
  readonly #runOwners = new WeakMap<WorkflowRun, { owner: RejectionOwner; left: UnhandledWorkflowRejection | null }>();
  #activeWorkflowTasks = 0;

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
    this.#payloads = new ExternalPayloads(this.#transport, options.externalPayloads ?? {});
    this.#claims = new Claims({
      logger: this.#logger,
      stopping: () => this.#stop?.signal,
      stopEnds: () => this.#stopEnds,
    });
    this.#context = {
      workerId: this.workerId,
      taskQueue: this.taskQueue,
      transport: this.#transport,
      logger: this.#logger,
      longs: options.longs ?? 'number',
      payloads: this.#payloads,
      claims: this.#claims,
      activities: this.#activities,
      token: () => this.#token(),
      stopping: () => this.#stop?.signal,
      graceOver: () => this.#graceOver,
      rejections: () => this.#rejections,
    };
    this.#sessionLeases = new SessionLeases(
      this.#context,
      new WorkerSessionManager(this.#workerSessionsConfig.maxConcurrentSessions),
      () => this.#registration,
      () => this.#activityTasks.lost.length > 0,
    );
    this.#activityTasks = new ActivityTasks(this.#context, this.#sessionLeases, {
      causeLimits: () => this.#causeLimits,
      registrationLost: () => this.#registration?.registrationToken === this.#lostToken,
    });
    this.#localActivities = new LocalActivities(this.#context);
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
    this.#activityTasks.lost.length = 0;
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
            (delivery) => this.#activityTasks.handle(delivery),
          ),
        );
      }
      // Activities still run while the worker drains, so their sessions'
      // leases are renewed until the last one has finished.
      const drained = new AbortController();
      const renewals = this.#sessionLeases.renewUntil(drained.signal);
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
      if (this.#activityTasks.lost.length > 0) {
        throw new ActivityOutcomesLostError(this.#activityTasks.lost.map(({ outcome }) => outcome), { cause: this.#activityTasks.lost.at(-1)?.error });
      }
    } finally {
      this.#refusals = null;
      external?.removeEventListener('abort', onAbort);
      this.#cache.clear();
      this.#sticky.clear();
      if (this.#endedByOther() === null) {
        await this.#sessionLeases.closeAll();
        await this.#deregister();
      } else {
        // The registration belongs to the other process now.
        this.#sessionLeases.held.clear();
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
        'worker_sessions',
        ...this.#workerSessionsConfig.capabilities,
        ...(this.#activities.size > 0 && this.#reservesActivities ? [ACTIVITY_DELIVERY] : []),
      ],
      max_concurrent_worker_sessions: this.#workerSessionsConfig.maxConcurrentSessions,
      workflow_command_contracts: this.#commandContracts(),
      capability_manifest: {
        // A worker that runs workflows can run their local activities.
        local_activities: { supported: this.#workflows.size > 0, minimum_protocol_version: LOCAL_ACTIVITIES_PROTOCOL_VERSION },
        worker_sessions: { supported: true, minimum_protocol_version: WORKER_SESSIONS_PROTOCOL_VERSION },
        sticky_execution: stickyEnabled ? { supported: true, minimum_protocol_version: STICKY_EXECUTION_PROTOCOL_VERSION } : { supported: false },
        parallel_group_policies: { supported: true, version: 1, policies: ['propagate', 'cancel_remaining', 'settle'] },
      },
    };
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
    this.#logger.error?.(this.#idInUse.message, { workerId: this.workerId, runningActivities: this.#activityTasks.active });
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
      { workerId: this.workerId, attempt, delayMs, runningActivities: this.#activityTasks.active },
    );
    await Promise.all([sleep(delayMs, signal), this.#activityTasks.stopUnknown(signal).then(() => this.#activityTasks.finished(signal))]);
    if (signal.aborted) {
      return;
    }
    this.#cache.clear();
    this.#sticky.clear();
    this.#sessionLeases.held.clear();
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

  async #deregister(): Promise<void> {
    const registration = this.#registration;
    if (registration === null) {
      return;
    }
    this.#registration = null;
    const timeout = new AbortController();
    const timer = setTimeout(() => {
      timeout.abort();
    }, this.#activityTasks.lost.length > 0 ? GOODBYE_AFTER_LOSS_MS : GOODBYE_TIMEOUT_MS);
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
      active_slots: this.#activeWorkflowTasks + this.#activityTasks.active,
    };
    body['available_worker_session_slots'] = this.#sessionLeases.held.availableSlots();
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
    });
    const receivedAt = performance.now();
    if (await this.#staleRegistration(answer, token)) {
      return null;
    }
    const task = answer['task'];
    return task !== null && typeof task === 'object' ? this.#claims.leased(task as WorkflowTask, receivedAt, answer) : null;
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
      await resolvePayloads(this.#context, task, ['workflow_arguments', 'query_arguments', 'history_events']);
      run = new WorkflowRun(definition, {
        input: decodeArguments(task.workflow_arguments, { longs }),
        decodePayload: (payload) => fromEnvelope(payload, { longs }),
        ...replayIdentity(task),
        startedAt: provedStart(task.replay_clock, task.run_id, task.history_events ?? []),
      });
      const replaying = run;
      const workflow = { workflowType: task.workflow_type, ...replayIdentity(task) };
      const replayed = await this.#inRun(replaying, workflow, () =>
        replaying.activate(Array.isArray(task.history_events) ? task.history_events : [], { readOnly: true }),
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
      await resolvePayloads(this.#context, task, ['workflow_arguments', 'update_arguments', 'history_events']);
      run = new WorkflowRun(definition, {
        input: decodeArguments(task.workflow_arguments, { longs }),
        decodePayload: (payload) => fromEnvelope(payload, { longs }),
        ...replayIdentity(task),
        startedAt: provedStart(task.replay_clock, task.run_id, task.history_events ?? []),
      });
      const replaying = run;
      const outcome = await this.#inRun(
        replaying,
        { workflowType: task.workflow_type, ...replayIdentity(task) },
        () => validationOutcome(task, replaying, name, longs),
        true,
      );
      await this.#reportValidation(task, outcome);
    } catch (error) {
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
      await this.#claims.deliver(operation, performance.now() + CALLER_WAITS_MS, fields, (signal) =>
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
      await this.#claims.deliver(operation, performance.now() + CALLER_WAITS_MS, { queryTaskId: task.query_task_id }, (signal) =>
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

  /** Reads a claim's remaining history pages. */
  async #pageHistory(task: WorkflowTask, initial: HistoryEvent[], firstToken: string | null, fetchFirstPage = false): Promise<HistoryEvent[]> {
    const events = [...initial];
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
      const page = await this.#claims.deliver('read workflow task history', this.#claims.ends(task), { runId: task.run_id }, (signal) =>
        this.#transport.request<Record<string, unknown>>('read workflow task history', `/worker/workflow-tasks/${segment(task.task_id)}/history`, {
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
  async #loadTaskHistory(task: WorkflowTask): Promise<{ events: HistoryEvent[]; warmRun: WorkflowRun | undefined }> {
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
      const events = after > 0 ? await this.#refetchFullHistory(task, expectedLast) : reachingEnd(await this.#pageHistory(task, rawInitial, initialToken), expectedLast);
      return { events, warmRun: undefined };
    }

    const cachedRun = this.#cache.take(task.run_id);
    try {
      return await this.#loadStickyHistory(task, cachedRun, { initial: rawInitial, token: initialToken, after, expectedLast, forced });
    } catch (error) {
      cachedRun?.dispose();
      throw error;
    }
  }

  /** {@link #loadTaskHistory} for a worker with sticky execution; `cachedRun` is the warm run taken for the task. */
  async #loadStickyHistory(
    task: WorkflowTask,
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
        const suffix = await this.#pageHistory(task, rawInitial, initialToken);
        if (isContiguousSuffix(suffix, after) && (expectedLast === null || after + suffix.length === expectedLast)) {
          this.#sticky.recordHit();
          return { events: [...record.events, ...suffix], warmRun: cachedRun };
        }
        // Suffix was discontinuous: drop the cached run and refetch from sequence 1.
        cachedRun.dispose();
        this.#sticky.recordForcedColdReplay();
        return { events: await this.#refetchFullHistory(task, expectedLast), warmRun: undefined };
      }
      cachedRun?.dispose();
      if (forced) {
        this.#sticky.recordForcedColdReplay();
      } else {
        this.#sticky.recordMiss();
      }
      return { events: await this.#refetchFullHistory(task, expectedLast), warmRun: undefined };
    }

    // Full history delivered (after === 0).
    const fullEvents = reachingEnd(await this.#pageHistory(task, rawInitial, initialToken), expectedLast);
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
  async #refetchFullHistory(task: WorkflowTask, expectedLast: number | null): Promise<HistoryEvent[]> {
    const events = reachingEnd(await this.#pageHistory(task, [], null, true), expectedLast);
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
      decodePayload: (payload) => fromEnvelope(payload, { longs }),
      workflowId: task.workflow_id,
      runId: task.run_id,
      startedAt: provedStart(task.replay_clock, task.run_id, history),
      logger: this.#logger,
      ...(this.#changedArguments === 'off' ? {} : { onChangedArguments: (change: ChangedArguments) => this.#argumentsChanged(task, change) }),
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
      await resolvePayloads(this.#context, task, ['arguments']);
      activated = await this.#activateRun(definition, task, events, history, warmRun);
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
    warmRun?: WorkflowRun,
  ): Promise<{ run: WorkflowRun; result: ActivationResult }> {
    const routes: WorkflowTaskRoutes = { ...this.#taskRoutes(task, rawHistory), recordedSince: (known) => this.#recordedSince(task, rawHistory, history, known) };
    let run: WorkflowRun | undefined = warmRun;
    const workflow = { workflowType: task.workflow_type, workflowId: task.workflow_id, runId: task.run_id };
    const activate = (current: WorkflowRun): Promise<ActivationResult> => this.#inRun(current, workflow, () => current.activate(history, { startedAt: task.started_at ?? null }, routes));
    try {
      if (run !== undefined) {
        try {
          return { run, result: await activate(run) };
        } catch (error) {
          if (claimLost(error) || error instanceof UnhandledWorkflowRejection) {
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
      await run?.recordFinished();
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
    const events = await this.#pageHistory(task, [], null, true);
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
      commands = toWireCommands(task, result.steps.flatMap((step) => (step.kind === 'command' ? [step.command] : [])));
    } catch (error) {
      await run.recordFinished();
      run.dispose();
      this.#sticky.delete(task.run_id);
      await this.#failWorkflowTask(task, await this.#workflowTaskFault(error, rawHistory));
      return;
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
      await run.recordFinished();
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
      answer = await this.#claims.deliver('complete workflow task', this.#claims.ends(task), { runId: task.run_id }, (signal) =>
        this.#transport.request<Record<string, unknown>>('complete workflow task', `/worker/workflow-tasks/${segment(task.task_id)}/complete`, {
          plane: 'worker',
          body: completion,
          signal,
          timeoutMs: REQUEST_TIMEOUT_MS,
          // Native reads a target build only at protocol 1.21 or later.
          ...(targeted === undefined ? {} : { protocolVersion: TARGET_BUILD_PROTOCOL_VERSION }),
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
      if (error instanceof ServerError && !undelivered(error) && !taskSettled(error) && (await this.#reportRefusal(task, error))) {
        return;
      }
      throw error;
    }
    this.#localActivities.recorded(task.run_id);
    const runStatus = typeof answer?.['run_status'] === 'string' ? answer['run_status'] : null;
    if (result.outcome === 'open' && (runStatus === null || !TERMINAL_RUN_STATUSES.has(runStatus))) {
      this.#rememberWarmRun(task, run, rawHistory);
    } else {
      run.dispose();
      this.#sticky.delete(task.run_id);
    }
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
      });
    // Native records a repeat once. Without the repeat the task would start
    // again, and with it the local activities that it ran.
    const route = async (operation: string, path: string, body: Record<string, unknown>): Promise<Record<string, unknown>> =>
      this.#claims.deliver(operation, this.#claims.ends(task), { runId: task.run_id }, (signal) => send(operation, path, body, signal));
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
        const commands = toWireCommands(task, request.commands);
        // One task can send several checkpoints from the same sequence, because
        // the answer to an update takes none. The Server refuses an ID that it
        // knows with other commands, so each has its own. A repeat keeps it.
        const body: Record<string, unknown> = { checkpoint_id: `ts:${randomUUID()}`, start_sequence: request.start_sequence, commands };
        await this.#offloadCommands(body, commands);
        const answer = await route('checkpoint scope prefix', 'cancellation-scopes/checkpoint', body);
        for (const { update_id: id } of commands) {
          answered.add(id);
        }
        if (answer['checkpointed'] !== true) {
          throw new TransportError('checkpoint scope prefix', 'invalid_response', 'the Server did not confirm the scope prefix checkpoint');
        }
        this.#localActivities.recorded(task.run_id, Number(answer['next_sequence']));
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
      runLocalActivity: async (request, unrecorded) => {
        toWireCommands(task, unrecorded);
        // A refused renewal ends the claim. Without an answer, the local
        // activity goes on while the lease lasts that was confirmed last.
        const renew = async (): Promise<void> => {
          let answer: Record<string, unknown>;
          const sentAt = performance.now();
          const ends = this.#claims.ends(task) - LOCAL_LEASE_MARGIN_MS;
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
          this.#claims.hold(task, leaseEnd(sentAt, answer['lease_expires_at'], answer['server_time']));
          const requested = answer['cancellation_request'];
          const carried = task.cancellation_request;
          if (requested !== undefined && requested !== null && (carried === undefined || carried === null)) {
            claim.cancelled = true;
          }
        };
        const claim: LocalClaim = { renew, cancelled: false, stops: () => claim.cancelled && request.shielded !== true };
        const report = await this.#localActivities.run(task, request, claim);
        return report !== null && claim.cancelled ? { ...report, cancelled: true } : report;
      },
    };
  }

  /**
   * Stores the command payloads the policy keeps by reference: the results of
   * workflows, updates and side effects, and the arguments of activities,
   * children and continue-as-new.
   */
  async #offloadCommands(body: Record<string, unknown>, commands: readonly Record<string, unknown>[]): Promise<void> {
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
    await this.#claims.deliver('store an external payload', performance.now() + PAYLOAD_RETRY_MS, {}, () => this.#payloads.offload(body, slots, 'completion', { kind: 'workflow' }));
  }

  /**
   * The failure a workflow task reports for an error thrown before its
   * commands were built. A payload this worker cannot decode, or an external
   * payload whose bytes do not match its reference, is `payload_type_mismatch`
   * with the history position of the event that carries it, as Go reports;
   * the message names the codec code and the event, never the payload.
   */
  async #workflowTaskFault(error: unknown, events: readonly HistoryEvent[]): Promise<WorkflowTaskFault> {
    if (error instanceof WorkflowShapeError) {
      return refusalFault(error);
    }
    if (error instanceof UnhandledWorkflowRejection) {
      return { type: 'UnhandledRejection', message: error.message, reason: 'unhandled_rejection' };
    }
    if (error instanceof UnsendableStep) {
      return { type: 'PayloadEncodeFailure', message: error.message, reason: error.refusal.code };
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
    // Routine: the run goes on when the event arrives.
    const level = failure.type === WAITING_FOR_HISTORY ? 'debug' : 'warn';
    this.#logger[level]?.('workflow task failed', { runId: task.run_id, workflowType: task.workflow_type, ...failure });
    const report: Record<string, unknown> = { type: failure.type, message: failure.message === '' ? failure.type : failure.message };
    if (failure.reason !== null) {
      report['reason'] = failure.reason;
    }
    if (failure.sequence !== undefined) {
      report['sequence'] = failure.sequence;
    }
    const body = {
      lease_owner: task.lease_owner,
      workflow_task_attempt: task.workflow_task_attempt,
      registration_token: this.#token(),
      failure: report,
    };
    await this.#claims.deliver('fail workflow task', this.#claims.ends(task), { runId: task.run_id }, async (signal, repeated) => {
      try {
        await this.#transport.request('fail workflow task', `/worker/workflow-tasks/${segment(task.task_id)}/fail`, {
          plane: 'worker',
          ...(failure.protocolVersion === undefined ? {} : { protocolVersion: failure.protocolVersion }),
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
    const running = this.#activityTasks.active;
    if (running > 0 && grace > 0) {
      this.#logger.info?.(`stopping: waiting for ${running} running ${running === 1 ? 'activity' : 'activities'} to finish`, { forAtMostSeconds: grace / 1000 });
    }
    await sleep(grace, idle);
    if (idle.aborted) {
      return;
    }
    this.#graceOver = true;
    const reason = new ActivityStopped('worker_shutdown', 'the worker is shutting down');
    this.#localActivities.stop(reason);
    this.#activityTasks.stop(reason);
  }

}

export { WORKER_PROTOCOL_VERSION };
