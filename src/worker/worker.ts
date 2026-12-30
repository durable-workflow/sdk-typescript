// The worker: its options, its long polls, and its shutdown through an
// AbortSignal. Its parts are in the modules next to this one.
//
// The worker uses only global `fetch` and Web APIs (AbortController,
// setTimeout, crypto.randomUUID). The codec runs at the wire boundary: inputs,
// arguments and results are decoded from and encoded to Avro envelopes here,
// and the replay engine only sees values.

import { CONSOLE_LOGGER, type Logger } from '../logger.ts';
import { randomUUID } from '../random.ts';
import { type ExternalPayloadOptions, ExternalPayloads } from '../transport/external-payload.ts';
import { HttpTransport, ServerError, TransportError, type TransportOptions, WORKER_PROTOCOL_VERSION } from '../transport/http.ts';
import type { LongDecoding } from '../transport/payload.ts';
import type { WorkflowDefinition } from '../workflow/references.ts';
import { type ActivityDelivery, type ActivityTask, ActivityTasks } from './activity-tasks.ts';
import { type ActivityImplementation, ActivityOutcomesLostError, ActivityStopped, WorkerIdInUseError } from './activity.ts';
import { backoff, permanentPollRefusal, retryable, transient, workerUnknown } from './answers.ts';
import { Claims } from './claims.ts';
import type { WorkerContext } from './context.ts';
import { LocalActivities } from './local-activities.ts';
import { positiveInteger } from './options.ts';
import { type QueryTask, QueryTasks, type UpdateValidationTask } from './query-tasks.ts';
import { Registrar, type Registration } from './registration.ts';
import { openRejectionScope, type RejectionScope } from './rejections.ts';
import { SessionLeases } from './session-leases.ts';
import { normalizeWorkerSessionsOptions, WorkerSessionManager, type WorkerSessionsOptions } from './sessions.ts';
import { sleep } from './sleep.ts';
import { TokenRefusals } from './token-refusals.ts';
import { WarmRuns } from './warm-runs.ts';
import { WorkflowCode } from './workflow-code.ts';
import { type WorkflowTask, WorkflowTasks } from './workflow-tasks.ts';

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

/** Cap failed poll waits so workers return quickly once an outage ends. */
const MAX_POLL_BACKOFF_MS = 5_000;

/**
 * How long a worker that leaves the wait to the Server expects it to hold a
 * poll. The Server's default is 30 seconds, and it doesn't report its setting.
 */
const MAX_POLL_WAIT_SECONDS = 60;
/** How much longer than the Server's wait a poll's answer may take. */
const POLL_ANSWER_MARGIN_MS = 15_000;
/** How long running activities may finish at shutdown. Kubernetes gives a container 30 seconds, and the worker still has to report. */
const DEFAULT_SHUTDOWN_GRACE_MS = 25_000;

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
  readonly #context: WorkerContext;
  readonly #sessionLeases: SessionLeases;
  readonly #activityTasks: ActivityTasks;
  readonly #warmRuns: WarmRuns;
  readonly #workflowTasks: WorkflowTasks;
  readonly #queryTasks: QueryTasks;
  readonly #registrar: Registrar;
  readonly #payloads: ExternalPayloads;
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
    const sessions = normalizeWorkerSessionsOptions(options.workerSessions);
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
      token: () => this.#registrar.token(),
      stopping: () => this.#stop?.signal,
      graceOver: () => this.#graceOver,
      rejections: () => this.#rejections,
    };
    this.#sessionLeases = new SessionLeases(
      this.#context,
      new WorkerSessionManager(sessions.maxConcurrentSessions),
      () => this.#registrar.current,
      () => this.#activityTasks.lost.length > 0,
    );
    this.#activityTasks = new ActivityTasks(this.#context, this.#sessionLeases, {
      causeLimits: () => this.#registrar.causeLimits,
      registrationLost: () => this.#registrar.lost(),
    });
    this.#localActivities = new LocalActivities(this.#context);
    this.#warmRuns = new WarmRuns(this.#context, options);
    const code = new WorkflowCode(this.#context);
    this.#workflowTasks = new WorkflowTasks(this.#context, code, this.#warmRuns, this.#localActivities, changedArguments);
    this.#queryTasks = new QueryTasks(this.#context, code);
    this.#registrar = new Registrar(this.#context, options, {
      activityTasks: this.#activityTasks,
      workflowTasks: this.#workflowTasks,
      sessionLeases: this.#sessionLeases,
      warmRuns: this.#warmRuns,
      sessions,
      refusals: () => this.#refusals,
      stop: () => this.#stop?.abort(),
    });
  }

  /** The current registration, once `run()` has registered. */
  get registration(): Registration | null {
    return this.#registrar.current;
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
    this.#registrar.start();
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
        await this.#registrar.register(stop.signal);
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
      const loops: Promise<void>[] = [this.#registrar.heartbeatLoop(stop.signal)];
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
      if (this.#registrar.validates()) {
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
      const ended = this.#registrar.endedByOther() ?? refused ?? failures[0];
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
      if (this.#registrar.endedByOther() === null) {
        await this.#sessionLeases.closeAll();
        await this.#registrar.deregister();
      } else {
        // The registration belongs to the other process now.
        this.#sessionLeases.held.clear();
        this.#registrar.current = null;
      }
      rejections?.close();
      this.#rejections = null;
      this.#running = false;
      this.#stop = null;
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
      await this.#registrar.reregistering?.catch(() => undefined);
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
          this.#registrar.pollRefused = true;
          try {
            await this.#registrar.reregister(stop, identity.token);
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
        if (permanentPollRefusal(error) || (error !== null && error === this.#registrar.refusal)) {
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
    const token = this.#registrar.token();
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
    if (await this.#registrar.stale(answer, token)) {
      return null;
    }
    const task = answer['task'];
    return task !== null && typeof task === 'object' ? this.#claims.leased(task as WorkflowTask, receivedAt, answer) : null;
  }

  async #pollActivityTask(signal: AbortSignal, poll: PollIdentity): Promise<ActivityDelivery | null> {
    const token = this.#registrar.token();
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
    if (await this.#registrar.stale(answer, token)) {
      return null;
    }
    const task = answer['task'];
    return task !== null && typeof task === 'object' ? { task: task as ActivityTask, token, receivedAt, answer } : null;
  }

  async #pollQueryTask(signal: AbortSignal, poll: PollIdentity): Promise<QueryTask | null> {
    const token = this.#registrar.token();
    const body = this.#pollBody(poll, token);
    const answer = await this.#transport.request<Record<string, unknown>>('poll query tasks', '/worker/query-tasks/poll', {
      plane: 'worker',
      body,
      signal,
      timeoutMs: this.#pollTimeoutMs(),
    });
    if (await this.#registrar.stale(answer, token)) {
      return null;
    }
    const task = answer['task'];
    return task !== null && typeof task === 'object' ? (task as QueryTask) : null;
  }

  async #pollValidationTask(signal: AbortSignal, poll: PollIdentity): Promise<UpdateValidationTask | null> {
    const token = this.#registrar.token();
    const body = this.#pollBody(poll, token);
    const answer = await this.#transport.request<Record<string, unknown>>('poll update validation tasks', '/worker/update-validation-tasks/poll', {
      plane: 'worker',
      body,
      signal,
      timeoutMs: this.#pollTimeoutMs(),
    });
    if (await this.#registrar.stale(answer, token)) {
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

export type { Registration };
export { WORKER_PROTOCOL_VERSION };
