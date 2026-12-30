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

import { randomUUID } from '../random.ts';
import { backoff, objectBlock, permanentPollRefusal, registrationLost, registrationRefused, retryable, transient, workerUnknown } from './answers.ts';
import { type ActivityDelivery, type ActivityTask, ActivityTasks } from './activity-tasks.ts';
import { HEARTBEAT_TIMEOUT_MS, REQUEST_TIMEOUT_MS, type WorkerContext } from './context.ts';
import { GOODBYE_AFTER_LOSS_MS, GOODBYE_TIMEOUT_MS, SessionLeases } from './session-leases.ts';
import { Claims } from './claims.ts';
import { positiveInteger } from './options.ts';
import { QueryTasks, type QueryTask, type UpdateValidationTask } from './query-tasks.ts';
import { WarmRuns } from './warm-runs.ts';
import { WorkflowCode } from './workflow-code.ts';
import { TARGET_BUILD_PROTOCOL_VERSION, type WorkflowTask, WorkflowTasks } from './workflow-tasks.ts';
import { sha256Hex } from './digest.ts';
import { LocalActivities } from './local-activities.ts';
import { sleep } from './sleep.ts';
import { openRejectionScope, type RejectionScope } from './rejections.ts';
import { SDK_IDENTITY } from '../version.ts';
import { type CauseLimits, causeLimits } from '../failure.ts';
import { ExternalPayloads, type ExternalPayloadOptions } from '../transport/external-payload.ts';
import { HttpTransport, segment, ServerError, TransportError, type TransportOptions, WORKER_PROTOCOL_VERSION } from '../transport/http.ts';
import { checkServerVersion } from '../transport/version.ts';
import { type LongDecoding } from '../transport/payload.ts';
import {
  STICKY_EXECUTION_PROTOCOL_VERSION,
} from '../workflow/sticky.ts';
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

/** What registration returned. */
export interface Registration {
  /** The worker id that registered. */
  readonly workerId: string;
  /** The token every lease request carries. */
  readonly registrationToken: string;
  /** How often the worker sends its fleet heartbeat, in seconds (10 when the Server sent no usable value). */
  readonly heartbeatIntervalSeconds: number;
}

/** TypeScript handlers take any arguments: one variadic, optional parameter. */
const VARIADIC_PARAMETERS = [
  { name: 'input', position: 0, required: false, variadic: true, default_available: false, default: null, type: '', allows_null: true },
];
/** Cap failed poll waits so workers return quickly once an outage ends. */
const MAX_POLL_BACKOFF_MS = 5_000;
const MIN_HEARTBEAT_SECONDS = 1;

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
 * How long a worker that leaves the wait to the Server expects it to hold a
 * poll. The Server's default is 30 seconds, and it doesn't report its setting.
 */
const MAX_POLL_WAIT_SECONDS = 60;
/** How much longer than the Server's wait a poll's answer may take. */
const POLL_ANSWER_MARGIN_MS = 15_000;
/** The registration capability of a worker that confirms an activity before it runs it. */
const ACTIVITY_DELIVERY = 'activity_delivery_release_v1';
/** How long running activities may finish at shutdown. Kubernetes gives a container 30 seconds, and the worker still has to report. */
const DEFAULT_SHUTDOWN_GRACE_MS = 25_000;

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

/** Waits until fewer than `slots` tasks are in flight, or `stop` aborts. */
async function waitForSlot(inflight: ReadonlySet<Promise<void>>, slots: number, stop: AbortSignal): Promise<void> {
  while (inflight.size >= slots && !stop.aborted) {
    await Promise.race([...inflight, new Promise<void>((resolve) => stop.addEventListener('abort', () => resolve(), { once: true }))]);
  }
}

/** The protocol version from which Native accepts `local_activities`. */
const LOCAL_ACTIVITIES_PROTOCOL_VERSION = '1.18';

/** Names a registration in logs without exposing its token, as the PHP SDK does. */
async function registrationLabel(token: string): Promise<string | undefined> {
  return (await sha256Hex(token))?.slice(0, 12);
}

/**
 * Stale answers in a row, each after a heartbeat the Server accepted, that
 * make the worker register again after all, so it cannot stay without work.
 */
const MAX_CONFIRMED_STALE_POLLS = 10;

const MAX_REREGISTRATION_DELAY_MS = 60_000;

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
  /** Set while the worker runs with a registration. */
  #refusals: TokenRefusals | null = null;
  readonly #options: WorkerOptions;
  readonly #workflows = new Map<string, WorkflowDefinition<readonly unknown[], unknown>>();
  readonly #activities = new Map<string, ActivityImplementation<readonly unknown[], unknown>>();
  readonly #logger: WorkerLogger;
  readonly #claims: Claims;
  readonly #localActivities: LocalActivities;
  readonly #workerSessionsConfig: NormalizedWorkerSessionsConfig;
  readonly #context: WorkerContext;
  readonly #sessionLeases: SessionLeases;
  readonly #activityTasks: ActivityTasks;
  readonly #warmRuns: WarmRuns;
  readonly #workflowTasks: WorkflowTasks;
  readonly #queryTasks: QueryTasks;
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
  /** Takes the rejections that workflow and activity code leaves behind, while the worker runs. */
  #rejections: RejectionScope | null = null;

  constructor(options: WorkerOptions) {
    this.#transport = new HttpTransport(options, (operation, status, refusal) => this.#refusals?.note(operation, status, refusal));
    this.#options = options;
    if (typeof options.taskQueue !== 'string' || options.taskQueue === '') {
      throw new TypeError('a worker needs a task queue');
    }
    this.taskQueue = options.taskQueue;
    this.workerId = options.workerId ?? `ts-${randomUUID()}`;
    this.#logger = options.logger ?? CONSOLE_LOGGER;
    const changedArguments = options.changedArguments ?? 'off';
    if (!['off', 'warn', 'block'].includes(changedArguments)) {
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
      workflows: this.#workflows,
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
    this.#warmRuns = new WarmRuns(this.#context, options);
    const code = new WorkflowCode(this.#context);
    this.#workflowTasks = new WorkflowTasks(this.#context, code, this.#warmRuns, this.#localActivities, changedArguments);
    this.#queryTasks = new QueryTasks(this.#context, code);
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
            (task) => this.#workflowTasks.handle(task),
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
            (task) => this.#queryTasks.query(task),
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
            (task) => this.#queryTasks.validate(task),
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
      this.#warmRuns.clear();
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

  #registrationBody(): Record<string, unknown> {
    const stickyEnabled = this.#warmRuns.enabled();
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
    this.#warmRuns.clear();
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
      active_slots: this.#workflowTasks.active + this.#activityTasks.active,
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

  // ----------------------------------------------------------- workflow tasks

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
