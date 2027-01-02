// Runs workflows in this process, without a Server or a worker: the engine a
// worker uses, a history recorded in memory, and a clock that skips waits.

import { type CleanupFailure, closedMessage, WorkflowClosedError, WorkflowFailedError, WorkflowQueryFailedError, WorkflowUpdateFailedError } from '../client/client.ts';
import { decodeArguments, encodeArguments, fromEnvelope, toEnvelope } from '../transport/payload.ts';
import { type ActivityContext, type ActivityFunction, ActivityHeartbeatCheckpoint, ActivityHeartbeatResumeUnavailable, type ActivityImplementation, ActivityStopped, type HeartbeatOptions, NoWorkerSessionError } from '../worker/activity.ts';
import { DEFAULT_LIMITS, payloadRefusal } from '../transport/external-payload.ts';
import { heartbeatReport, type LocalAttempt, localBackoff, localFailure, type LocalFailure, localRetries, recordLocalFailure, resultTooLarge, type Settled, settleActivity, settledLocalAttempt, terminalLocalReport } from '../worker/attempts.ts';
import { verdictFailure } from '../worker/query-tasks.ts';
import { toWireCommand } from '../worker/wire.ts';
import { CAUSE_LIMITS, failureCauses, failureReport } from '../failure.ts';
import { type ActivationResult, WorkflowRun, type WorkflowLogSink } from '../workflow/engine.ts';
import { NondeterminismError, ServiceOperationFailure, WorkflowShapeError } from '../workflow/errors.ts';
import type { Command, DeliveryAnswer, HistoryEvent, HostFeature, LocalActivityAttemptReport, LocalActivityReport, LocalActivityRequest, Step, WorkflowTaskRoutes } from '../workflow/protocol.ts';
import type { ActivityReference, CallOptions, QueryReference, ServiceOperationReference, SignalReference, UpdateReference, WorkflowDefinition } from '../workflow/references.ts';
import { type DeliveryBoundary, ServerHistory, UNNUMBERED } from './server-history.ts';

/** The options of a {@link WorkflowTestEnvironment}. */
export interface WorkflowTestEnvironmentOptions {
  /** The workflow types the environment runs, child workflows included. */
  workflows?: ReadonlyArray<WorkflowDefinition<readonly never[], unknown>>;
  /** The activities it runs with their real implementations. */
  activities?: ReadonlyArray<ActivityImplementation<readonly never[], unknown>>;
  /** Where the clock starts (default 2026-01-01T00:00:00Z). */
  startTime?: Date;
  /** Where `ctx.logger` writes (default none). */
  logger?: WorkflowLogSink;
}

/** How a mocked activity behaves; see {@link WorkflowTestEnvironment.mockActivity}. */
export interface MockActivityOptions {
  /**
   * How many seconds of the environment's clock each attempt takes (default
   * 0). An attempt that takes longer than its timeout is timed out.
   */
  takesSeconds?: number;
}

/** How {@link WorkflowTestEnvironment.start} starts a workflow. */
export interface TestStartOptions<Args extends readonly unknown[]> {
  /** The workflow's arguments. */
  args?: Args;
  /** The workflow id (default `workflow-1`, `workflow-2` and so on). */
  workflowId?: string;
}

/** What the environment doesn't have. */
const MISSING: readonly HostFeature[] = ['worker_sessions', 'timeout_cleanup', 'workflow_streams', 'target_build'];

/** How many turns of the event loop work that is under way gets to finish before a call returns. */
const QUIET_TURNS = 3;

/** The waits between attempts of an activity whose policy names none, in seconds; the last repeats. */
const DEFAULT_BACKOFF = [1, 2, 4, 8, 16, 32, 64, 100];

/** How long the Server gives a cancelled run to clean up. */
const CLEANUP_MS = 600_000;

/** How many attempts of an activity history takes one by one; of the later ones it takes the last. */
const ATTEMPTS_IN_HISTORY = 10;

/** After how many failures in a row an activity without a limit counts as one that never succeeds, if the run waits for nothing else. */
const HOPELESS_ATTEMPTS = 100;

/** The commands that end a run without a failure. */
const ENDS: ReadonlySet<string> = new Set(['complete_workflow', 'continue_as_new']);

/** The longest delay `setTimeout` takes, in ms. */
const MAX_TIMER_MS = 2 ** 31 - 1;

const encodeValue = (value: unknown): unknown => (Array.isArray(value) ? encodeArguments(value as unknown[]) : toEnvelope(value ?? null));

type AnyDefinition = WorkflowDefinition<readonly unknown[], unknown>;
type AnyActivity = { run: ActivityFunction<readonly unknown[], unknown>; takes: number };

/** One event of the environment's clock. */
interface Alarm {
  at: number;
  order: number;
  fire: () => void;
  /** Set for the retry of an activity that only fails: what to tell the test if nothing else is left. */
  hopeless?: string;
}

/** One activity execution of a run. */
interface Execution {
  readonly command: Command;
  readonly scheduledAt: number;
  attempt: number;
  controller: AbortController;
  /** Whether the current attempt's function is running. */
  running: boolean;
  closed: boolean;
  /** Called when the function of a stopped attempt has ended. */
  stopped: (() => void) | null;
  alarms: Alarm[];
  heartbeat: { details: Record<string, unknown> | unknown[]; at: string } | null;
}

/** One child workflow call of a run. */
interface ChildCall {
  readonly command: Command;
  workflowId: string;
  run: TestRun | null;
  attempt: number;
  closed: boolean;
  requested: boolean;
  /** How it ended, until a delivery has recorded that. */
  ended: string | null;
}

type Outcome =
  | { status: 'completed'; result: unknown }
  | { status: 'failed'; message: string; type: string | null; nonRetryable: boolean; exception: unknown }
  | { status: 'cancelled' | 'terminated'; message: string; closedReason: string; cleanupFailure: CleanupFailure | null };

/** One run of a workflow and what is open in it. */
class TestRun {
  readonly history: ServerHistory;
  readonly commands = new Map<number, Command>();
  readonly activities = new Map<number, Execution>();
  readonly children = new Map<number, ChildCall>();
  readonly timers = new Map<string, Alarm>();
  /** The service calls that run, by sequence. */
  readonly services = new Set<number>();
  /** Whether the run needs a workflow task. */
  ready = true;
  /** The number of events the environment has acted on. */
  seen = 1;
  outcome: Outcome | null = null;
  next: TestRun | null = null;
  readonly workflowId: string;
  readonly runId: string;
  readonly definition: AnyDefinition;
  readonly args: readonly unknown[];
  readonly parent: { run: TestRun; sequence: number } | null;

  constructor(workflowId: string, runId: string, definition: AnyDefinition, args: readonly unknown[], parent: TestRun['parent'], started: boolean, now: number) {
    this.workflowId = workflowId;
    this.runId = runId;
    this.definition = definition;
    this.args = args;
    this.parent = parent;
    this.history = new ServerHistory({
      whole: true,
      startedAt: now,
      encode: encodeValue,
      started: {
        workflow_instance_id: workflowId,
        workflow_run_id: runId,
        workflow_type: definition.name,
        // Only a client's start records the input: a child's and a continued run's is not in their history.
        ...(started ? { command: { type: 'start', payload: encodeArguments(args), accepted_at: new Date(now).toISOString() } } : {}),
      },
    });
  }

  get closed(): boolean {
    return this.outcome !== null || this.next !== null;
  }
}

/** What a call of the test waits for. */
interface Goal {
  /** Returns whether the goal is reached; throws to fail it. */
  done: () => boolean;
  /** How far the clock may go for it, in ms. */
  until: number;
  /** Whether a run that waits for nothing the environment can bring fails the goal. */
  needs: TestRun | null;
  resolve: () => void;
  reject: (error: unknown) => void;
}

/**
 * Runs workflows in the test's own process, without a Server or a worker.
 * Workflow code runs on the engine a worker uses, and every workflow task
 * replays the run from its history, so code that isn't deterministic fails
 * here too. Timers, timeouts and retry delays don't take real time: the
 * environment's clock skips to the next one. An activity that never succeeds
 * and has no limit fails the test after 100 attempts, unless the run waits
 * for something else as well.
 *
 * ```ts
 * const env = new WorkflowTestEnvironment({ workflows: [fulfil] });
 * env.mockActivity(charge, () => 'charge-1');
 * const handle = await env.start(fulfil, { args: ['order-7', 100] });
 * assert.equal(await handle.result(), 'charge-1');
 * ```
 *
 * Arguments and results go through the Avro encoding, as on the Server. It
 * does not run worker sessions, message streams or workflow
 * streams, and doesn't apply heartbeat timeouts, the limits of a run, or the
 * end of a cancellation's cleanup and of its wait for a step. Test those against a Server.
 */
export class WorkflowTestEnvironment {
  readonly #workflows = new Map<string, AnyDefinition>();
  readonly #activities = new Map<string, AnyActivity>();
  readonly #childMocks = new Map<string, (...args: unknown[]) => unknown>();
  readonly #serviceMocks = new Map<string, (...args: unknown[]) => unknown>();
  readonly #logger: WorkflowLogSink | undefined;
  /** The current run of each workflow id. */
  readonly #current = new Map<string, TestRun>();
  readonly #runs: TestRun[] = [];
  #now: number;
  #alarms: Alarm[] = [];
  #order = 0;
  #ids = 0;
  /** Activity functions and mocks that are running. */
  #running = 0;
  #arrival: (() => void) | null = null;
  #goals: Goal[] = [];
  #driving = false;
  /** How many calls the test has made. */
  #calls = 0;
  /** Queries and update validators that are being answered. */
  #questions = 0;
  #broken: { error: unknown } | null = null;

  constructor(options: WorkflowTestEnvironmentOptions = {}) {
    for (const definition of options.workflows ?? []) {
      this.#workflows.set(definition.name, definition as unknown as AnyDefinition);
    }
    for (const activity of options.activities ?? []) {
      this.#activities.set(activity.name, { run: activity.run as unknown as AnyActivity['run'], takes: 0 });
    }
    this.#logger = options.logger;
    this.#now = (options.startTime ?? new Date('2026-01-01T00:00:00Z')).getTime();
    if (!Number.isFinite(this.#now)) {
      throw new TypeError('startTime is not a valid date');
    }
  }

  /** The time on the environment's clock. */
  now(): Date {
    return new Date(this.#now);
  }

  /**
   * Runs `implementation` for an activity, local activities included, in
   * place of a registered one. It receives the activity's context and
   * arguments. An error it throws fails the attempt.
   */
  mockActivity<Args extends readonly unknown[], Result>(
    activity: string,
    implementation: ActivityFunction<Args, Awaited<Result>>,
    options?: MockActivityOptions,
  ): this;
  mockActivity<Args extends readonly unknown[], Result>(
    activity: ActivityReference<Args, Result> | string,
    implementation: NoInfer<ActivityFunction<Args, Awaited<Result>>>,
    options?: MockActivityOptions,
  ): this;
  mockActivity<Args extends readonly unknown[], Result>(
    activity: ActivityReference<Args, Result> | string,
    implementation: ActivityFunction<Args, Awaited<Result>>,
    options: MockActivityOptions = {},
  ): this {
    const takes = options.takesSeconds ?? 0;
    if (typeof implementation !== 'function' || !(takes >= 0 && Number.isFinite(takes))) {
      throw new TypeError('mockActivity(activity, implementation, { takesSeconds }) takes a function and a number of seconds from 0');
    }
    this.#activities.set(nameOf(activity), { run: implementation as unknown as AnyActivity['run'], takes });
    return this;
  }

  /** Runs `implementation` with a child workflow's arguments, in place of the workflow. An error it throws fails the child. */
  mockChildWorkflow<Args extends readonly unknown[], Result>(
    workflow: string,
    implementation: (...args: Args) => Result | PromiseLike<Result>,
  ): this;
  mockChildWorkflow<Args extends readonly unknown[], Result>(
    workflow: WorkflowDefinition<Args, Result> | string,
    implementation: NoInfer<(...args: Args) => Result | PromiseLike<Result>>,
  ): this;
  mockChildWorkflow<Args extends readonly unknown[], Result>(
    workflow: WorkflowDefinition<Args, Result> | string,
    implementation: (...args: Args) => Result | PromiseLike<Result>,
  ): this {
    this.#childMocks.set(nameOf(workflow), mockFunction('mockChildWorkflow', implementation));
    return this;
  }

  /** Runs `implementation` with the arguments of a service operation call. An error it throws fails the call; a `ServiceOperationFailure` arrives as it is. */
  mockServiceOperation<Args extends readonly unknown[], Result>(
    operation: ServiceOperationReference<Args, Result>,
    implementation: NoInfer<(...args: Args) => Result | PromiseLike<Result>>,
  ): this {
    this.#serviceMocks.set(serviceName(operation.endpoint, operation.service, operation.operation), mockFunction('mockServiceOperation', implementation));
    return this;
  }

  /**
   * Starts a workflow and runs it as far as it gets without the clock moving.
   * The workflow doesn't have to be in `workflows`.
   */
  async start<Args extends readonly unknown[], Result>(
    workflow: WorkflowDefinition<Args, Result>,
    ...[options = {}]: CallOptions<TestStartOptions<Args>, Args>
  ): Promise<WorkflowTestHandle<Result>> {
    const workflowId = options.workflowId ?? `workflow-${this.#current.size + 1}`;
    if (this.#current.has(workflowId)) {
      throw new Error(`workflow id ${JSON.stringify(workflowId)} was used in this environment already`);
    }
    const run = this.#open(workflowId, workflow as unknown as AnyDefinition, decodeArguments(encodeArguments(options.args ?? [])), null, true);
    await this.#settle();
    return new WorkflowTestHandle<Result>(this.#control, run);
  }

  /** A handle for a workflow that was started in this environment, such as a child. */
  handle<Result = unknown>(workflowId: string): WorkflowTestHandle<Result> {
    const run = this.#runs.find((candidate) => candidate.workflowId === workflowId);
    if (run === undefined) {
      throw new Error(`no workflow with the id ${JSON.stringify(workflowId)} was started in this environment`);
    }
    return new WorkflowTestHandle<Result>(this.#control, run);
  }

  /**
   * Moves the clock on by `seconds` and runs what comes due. An activity
   * whose function hasn't returned stays running, and times out if its limit
   * passes.
   */
  async sleep(seconds: number): Promise<void> {
    if (!(seconds >= 0 && Number.isFinite(seconds))) {
      throw new TypeError('sleep() takes a number of seconds from 0');
    }
    const until = this.#now + seconds * 1000;
    await this.#reach({ done: () => this.#now >= until, until, needs: null });
    await this.#settle();
  }

  readonly #control: RunControl = {
    result: (run) => this.#result(run),
    signal: (run, name, args) => this.#signal(run, name, args),
    query: (run, name, args) => this.#query(run, name, args),
    update: (run, name, args) => this.#update(run, name, args),
    cancel: async (run, reason) => {
      this.#requestCancellation(this.#open_(run, 'cancel'), reason);
      await this.#settle();
    },
    terminate: async (run, reason) => {
      const open = this.#open_(run, 'terminate');
      this.#at(open).closeByCommand('WorkflowTerminated', reason ?? null);
      this.#react(open);
      await this.#settle();
    },
  };

  // --------------------------------------------------------------- handles

  /** The last run of the chain `run` belongs to. */
  #last(run: TestRun): TestRun {
    let last = run;
    while (last.next !== null) {
      last = last.next;
    }
    return last;
  }

  #open_(run: TestRun, what: string): TestRun {
    this.#check();
    const last = this.#last(run);
    if (last.closed) {
      throw new Error(`cannot ${what} workflow ${JSON.stringify(run.workflowId)}: it is closed (${last.outcome?.status ?? 'continued'})`);
    }
    return last;
  }

  async #result(run: TestRun): Promise<unknown> {
    await this.#reach({ done: () => this.#last(run).outcome !== null, until: Number.POSITIVE_INFINITY, needs: run });
    const last = this.#last(run);
    const outcome = last.outcome as Outcome;
    switch (outcome.status) {
      case 'completed':
        return fromEnvelope(outcome.result);
      case 'failed':
        throw new WorkflowFailedError(last.workflowId, last.runId, outcome.message, { message: outcome.message, exception_type: outcome.type, non_retryable: outcome.nonRetryable, exception: outcome.exception });
      default:
        throw new WorkflowClosedError(
          last.workflowId,
          last.runId,
          outcome.status,
          outcome.closedReason,
          closedMessage(last.workflowId, outcome.status, outcome.closedReason, outcome.cleanupFailure),
          null,
          outcome.cleanupFailure,
        );
    }
  }

  async #signal(run: TestRun, name: string, args: readonly unknown[]): Promise<void> {
    const open = this.#open_(run, `send the signal ${JSON.stringify(name)} to`);
    declared(open, 'signal', open.definition.signals, name);
    this.#deliverSignal(open, name, decodeArguments(encodeArguments(args)));
    await this.#settle();
  }

  #deliverSignal(run: TestRun, name: string, args: unknown[]): void {
    this.#at(run).signal(name, args);
    run.ready = true;
  }

  async #query(run: TestRun, name: string, args: readonly unknown[]): Promise<unknown> {
    await this.#settle();
    const last = this.#last(run);
    declared(last, 'query', last.definition.queries, name);
    const refuse = (reason: string, message: string): never => {
      throw new WorkflowQueryFailedError(last.workflowId, name, reason, message);
    };
    return this.#replayed(last, (replayed) => {
      let answer: ReturnType<WorkflowRun['query']>;
      try {
        answer = replayed.query(name, decodeArguments(encodeArguments(args)));
      } catch (error) {
        return refuse('query_rejected', failureReport(error).message);
      }
      return answer.found ? fromEnvelope(toEnvelope(answer.value ?? null)) : refuse('rejected_unknown_query', `the workflow set no handler for query ${name}`);
    });
  }

  async #update(run: TestRun, name: string, args: readonly unknown[]): Promise<unknown> {
    await this.#settle();
    const open = this.#open_(run, `send the update ${JSON.stringify(name)} to`);
    declared(open, 'update', open.definition.updates, name);
    const values = decodeArguments(encodeArguments(args));
    if (open.definition.updateValidators.includes(name)) {
      const verdict = await this.#replayed(open, (replayed) => replayed.validateUpdate(name, values));
      const refusal = verdictFailure(verdict, name);
      if (refusal !== null) {
        this.#at(open).add('UpdateRejected', { update_name: name });
        throw new WorkflowUpdateFailedError(open.workflowId, null, String(refusal['message']), 'update_validator_rejected', { failureType: (refusal['type'] as string | undefined) ?? null });
      }
    }
    const updateId = this.#at(open).update(name, values);
    open.ready = true;
    const completed = (): HistoryEvent | undefined => open.history.events.find((event) => event.event_type === 'UpdateCompleted' && event.payload['update_id'] === updateId);
    await this.#reach({
      done: () => {
        if (completed() === undefined && open.closed) {
          throw new WorkflowUpdateFailedError(open.workflowId, updateId, `the workflow closed before it handled update ${name}`, 'run_closed');
        }
        return completed() !== undefined;
      },
      until: Number.POSITIVE_INFINITY,
      needs: open,
    });
    await this.#settle();
    const payload = (completed() as HistoryEvent).payload;
    if (payload['failure_id'] !== undefined) {
      throw new WorkflowUpdateFailedError(open.workflowId, updateId, String(payload['message']), null, { failureType: String(payload['exception_type']) });
    }
    return fromEnvelope(payload['result'] ?? null);
  }

  /** Replays a run from its history for a question about its state. */
  async #replayed<T>(run: TestRun, ask: (replayed: WorkflowRun) => T): Promise<T> {
    const replayed = this.#newRun(run);
    this.#questions++;
    try {
      accept(await replayed.activate([...run.history.events], { readOnly: true }));
      return ask(replayed);
    } finally {
      this.#questions--;
      replayed.dispose();
    }
  }

  #newRun(run: TestRun): WorkflowRun {
    return new WorkflowRun(run.definition, {
      input: run.args,
      missing: MISSING,
      decodePayload: (payload) => fromEnvelope(payload),
      workflowId: run.workflowId,
      runId: run.runId,
      startedAt: run.history.events[0]?.recorded_at ?? null,
      ...(this.#logger === undefined ? {} : { logger: this.#logger }),
    });
  }

  // -------------------------------------------------------------- the loop

  #check(): void {
    if (this.#broken !== null) {
      throw this.#broken.error;
    }
  }

  /** Runs everything that can run without the clock moving. */
  #settle(): Promise<void> {
    return this.#reach({ done: () => true, until: Number.NEGATIVE_INFINITY, needs: null });
  }

  #reach(goal: Omit<Goal, 'resolve' | 'reject'>): Promise<void> {
    return new Promise((resolve, reject) => {
      this.#goals.push({ ...goal, resolve, reject });
      this.#calls++;
      if (!this.#driving) {
        this.#driving = true;
        void this.#drive();
      }
      this.#arrived();
    });
  }

  /** Works until no call of the test waits any more. Never rejects: an error goes to every waiting call. */
  async #drive(): Promise<void> {
    while (this.#goals.length > 0) {
      try {
        this.#check();
        await this.#runReady();
        this.#finishGoals();
        if (this.#goals.length > 0) {
          // The test may be about to send something: it goes on before the clock does.
          const calls = this.#calls;
          await turn();
          if (calls === this.#calls && this.#questions === 0 && !this.#runs.some(hasWork)) {
            await this.#moveClock();
          }
        }
      } catch (error) {
        this.#broken ??= { error };
        for (const goal of this.#goals.splice(0)) {
          goal.reject(this.#broken.error);
        }
      }
    }
    // In the same step as the last look at the goals, so that the next call starts the loop again.
    this.#driving = false;
  }

  /** Runs workflow tasks, and the activities that finish at once, until nothing is left to run. */
  async #runReady(): Promise<void> {
    for (let quiet = 0; quiet < QUIET_TURNS; ) {
      const run = this.#runs.find(hasWork);
      if (run !== undefined) {
        await this.#task(run);
        quiet = 0;
        continue;
      }
      if (this.#running === 0) {
        return;
      }
      const arrived = this.#nextArrival();
      quiet = (await Promise.race([arrived.then(() => true), turn().then(() => false)])) ? 0 : quiet + 1;
      this.#check();
    }
  }

  #nextArrival(): Promise<void> {
    return new Promise((resolve) => {
      this.#arrival = resolve;
    });
  }

  /** Something outside workflow code happened that the loop has to look at. */
  #arrived(): void {
    this.#arrival?.();
    this.#arrival = null;
  }

  #finishGoals(): void {
    for (const goal of [...this.#goals]) {
      let done: boolean;
      try {
        done = goal.done();
      } catch (error) {
        this.#goals.splice(this.#goals.indexOf(goal), 1);
        goal.reject(error);
        continue;
      }
      if (done) {
        this.#goals.splice(this.#goals.indexOf(goal), 1);
        goal.resolve();
      }
    }
  }

  /** Nothing can run at the current time: goes to the next alarm, or waits for an activity's function. */
  async #moveClock(): Promise<void> {
    const until = Math.min(...this.#goals.map((goal) => goal.until));
    const alarm = this.#alarms.reduce<Alarm | null>((first, each) => (first === null || each.at < first.at || (each.at === first.at && each.order < first.order) ? each : first), null);
    if (until === Number.POSITIVE_INFINITY && this.#running > 0) {
      // Only calls that wait for an outcome are left: a function that takes
      // real time gets the time that is left until the next alarm. One that
      // waits for its signal then sees its timeout.
      if (await within(this.#nextArrival(), alarm === null ? Number.POSITIVE_INFINITY : alarm.at - this.#now)) {
        return;
      }
    }
    const hopeless = alarm?.hopeless;
    if (hopeless !== undefined && until === Number.POSITIVE_INFINITY && this.#alarms.every((each) => each.hopeless !== undefined)) {
      for (const goal of this.#goals.splice(0)) {
        goal.reject(new Error(hopeless));
      }
      return;
    }
    if (alarm !== null && alarm.at <= until) {
      this.#alarms.splice(this.#alarms.indexOf(alarm), 1);
      this.#now = Math.max(this.#now, alarm.at);
      alarm.fire();
      return;
    }
    if (until !== Number.POSITIVE_INFINITY) {
      this.#now = Math.max(this.#now, until);
      return;
    }
    for (const goal of this.#goals.splice(0)) {
      goal.reject(new Error(this.#stuck(goal.needs as TestRun)));
    }
  }

  /** Says what a run waits for that the environment can't bring. */
  #stuck(run: TestRun): string {
    const last = this.#last(run);
    const waits = openWaits(last.history.events);
    const child = [...last.children.values()].find((each) => !each.closed && each.run !== null);
    if (waits.length === 0 && child?.run != null) {
      return `workflow ${JSON.stringify(last.workflowId)} waits for its child: ${this.#stuck(child.run)}`;
    }
    if (waits.length === 0) {
      return `workflow ${JSON.stringify(last.workflowId)} waits for a promise that no durable call settles, such as one from setTimeout() or fetch(). Wait with ctx.sleep(), and use an activity for I/O.`;
    }
    const what = waits.join(' and ');
    return `workflow ${JSON.stringify(last.workflowId)} waits for ${what}, and nothing else is left to run. Send what it waits for with its handle before you ask for the result.`;
  }

  #alarm(at: number, fire: () => void): Alarm {
    const alarm: Alarm = { at, order: ++this.#order, fire };
    this.#alarms.push(alarm);
    return alarm;
  }

  #dropAlarm(alarm: Alarm | undefined): void {
    const index = alarm === undefined ? -1 : this.#alarms.indexOf(alarm);
    if (index >= 0) {
      this.#alarms.splice(index, 1);
    }
  }

  // -------------------------------------------------------- workflow tasks

  #open(workflowId: string, definition: AnyDefinition, args: readonly unknown[], parent: TestRun['parent'], started = false): TestRun {
    const run = new TestRun(workflowId, `run-${++this.#ids}`, definition, args, parent, started, this.#now);
    run.history.externalSignal = (command) => this.#externalSignal(run, command);
    run.history.refusesService = () => false;
    run.history.reaches = (sequence, scopeId) => this.#reachStep(run, sequence, scopeId);
    run.history.childScheduled = (sequence) => {
      this.#child(run, sequence);
    };
    this.#current.set(workflowId, run);
    this.#runs.push(run);
    return run;
  }

  /** The run's history, with its clock at the environment's time. */
  #at(run: TestRun): ServerHistory {
    run.history.now = this.#now;
    return run.history;
  }

  /** Runs one workflow task: replays the run from its history and records what it does. */
  async #task(run: TestRun): Promise<void> {
    run.ready = false;
    const history = this.#at(run);
    const start = history.handOut();
    const engine = this.#newRun(run);
    let result: ActivationResult;
    try {
      result = await engine.activate([...history.events], start, this.#routes(run));
    } finally {
      engine.dispose();
    }
    accept(result);
    this.#at(run);
    history.nextRunId = `run-${this.#ids + 1}`;
    // A signal that arrived meanwhile gets a task before the workflow ends.
    const goesOn = history.signalWaits;
    // What the task sent through its routes is recorded already.
    history.record(result.steps.filter((step) => step.kind === 'command' && !(goesOn && ENDS.has(step.command.type))).map((step) => this.#wire(run, step)));
    this.#react(run);
  }

  /** A step as the Server records it: values encoded, and a child workflow with its id. */
  #wire(run: TestRun, step: Step): Step {
    if (step.kind === 'route') {
      return step.route === 'cancellation-scopes/checkpoint'
        ? { ...step, commands: step.commands.map((entry) => ({ ...entry, command: this.#wireCommand(run, entry.command, entry.sequence) })) }
        : step;
    }
    return { ...step, command: this.#wireCommand(run, step.command, step.sequence) };
  }

  #wireCommand(run: TestRun, command: Command, sequence: number | null): Command {
    const wire = toWireCommand(command) as Command;
    if (command.type === 'start_child_workflow') {
      wire['workflow_id'] = command['workflow_id'] ?? this.#freeId(`${run.workflowId}-child-${String(sequence)}`);
    }
    if (sequence !== null) {
      run.commands.set(sequence, wire);
    }
    return wire;
  }

  #routes(run: TestRun): WorkflowTaskRoutes {
    const record = (step: Step): void => {
      this.#at(run).record([this.#wire(run, step)]);
    };
    const checked = new WeakSet<Command>();
    return {
      openScope: (request) => {
        const scope_id = `scope-${1 + run.history.events.filter((event) => event.event_type === 'CancellationScopeOpened').length}`;
        record({ kind: 'route', route: 'cancellation-scopes/open', scope_id, ...request });
        return { scope_id };
      },
      checkpoint: ({ start_sequence, commands }) => {
        let next = start_sequence;
        record({ kind: 'route', route: 'cancellation-scopes/checkpoint', start_sequence, commands: commands.map((command) => ({ sequence: UNNUMBERED.has(command.type) ? null : next++, command })) });
      },
      deliverScope: (request) => this.#deliverCancellation(run, request.scope_id, request),
      deliverRunCancellation: (request) => this.#deliverCancellation(run, null, request),
      recordedSince: (known) => run.history.events.slice(known),
      runLocalActivity: (request, unrecorded) => {
        // As in a worker: a step that can't be sent fails the task before the activity runs.
        for (const command of unrecorded.filter((command) => !checked.has(command))) {
          toWireCommand(command);
          checked.add(command);
        }
        return this.#localActivity(run, request);
      },
    };
  }

  /**
   * Answers whether a cancellation can be delivered now. A child or an
   * activity whose policy says so is asked to stop, and the delivery waits
   * until it has.
   */
  #deliverCancellation(run: TestRun, scopeId: string | null, boundary: DeliveryBoundary): DeliveryAnswer {
    const waits = (command: Command): boolean => command['cancellation_policy'] === 'wait_cancellation_completed';
    for (const sequence of run.history.reachedBy(scopeId, boundary)) {
      const child = run.children.get(sequence);
      const activity = run.activities.get(sequence);
      if ((child !== undefined && !child.closed && child.run !== null && waits(child.command)) || (activity !== undefined && !activity.closed && activity.running && waits(activity.command))) {
        this.#at(run).prepareDelivery(scopeId, boundary);
        return { delivered: false };
      }
    }
    if (scopeId === null || !this.#at(run).deliverPrepared(scopeId)) {
      this.#at(run).record([scopeId === null ? { kind: 'route', route: 'deliver-cancellation', ...boundary } : { kind: 'route', route: 'cancellation-scopes/deliver', scope_id: scopeId, ...boundary }] as Step[]);
    }
    return { delivered: true };
  }

  /** What a delivery does to one step in its boundary. True if nothing is left to record for it. */
  #reachStep(run: TestRun, sequence: number, scopeId: string | null): boolean {
    const child = run.children.get(sequence);
    if (child !== undefined) {
      if (child.closed) {
        this.#resolveChild(run, sequence, child);
      } else {
        this.#stopChild(run, sequence, child, scopeId);
      }
      return true;
    }
    if (run.services.delete(sequence)) {
      // A mock has no workflow to ask: the call ends as cancelled at once.
      this.#at(run).serviceCallEnded(sequence, 'Cancelled');
      return true;
    }
    const activity = run.activities.get(sequence);
    if (activity === undefined || activity.closed || activity.command['cancellation_policy'] !== 'wait_cancellation_completed') {
      return false;
    }
    // The Server records the cancellation at once, and holds the delivery until the activity has stopped.
    if (run.history.isOpen(sequence)) {
      this.#at(run).cancelActivity(sequence, run.history.requestBehind(scopeId).id, scopeId === null ? {} : { cancellation_scope: { scope_id: scopeId } });
    }
    this.#stopExecution(activity);
    const ended = (): void => {
      activity.closed = true;
      this.#wake(run);
    };
    if (activity.running) {
      activity.stopped = ended;
    } else {
      ended();
    }
    return true;
  }

  /** Asks a child to cancel, if its policy says so. */
  #stopChild(run: TestRun, sequence: number, child: ChildCall, scopeId: string | null): void {
    const policy = child.command['cancellation_policy'] ?? 'abandon';
    if (child.requested || child.run === null || (policy === 'abandon' && scopeId === null)) {
      return;
    }
    child.requested = true;
    const request = run.history.requestBehind(scopeId);
    // A scope's delivery also records the children that it leaves alone.
    this.#at(run).add('ChildCancellationRequested', {
      sequence,
      policy,
      ...(request.id === null ? {} : { parent_request_id: request.id }),
      ...(scopeId === null ? {} : { cancellation_scope: { scope_id: scopeId, request_id: request.id } }),
      child_workflow_instance_id: child.workflowId,
      child_workflow_run_id: child.run.runId,
    });
    if (policy !== 'abandon') {
      this.#requestCancellation(child.run, request.reason);
    }
  }

  /** A delivery that waited for a child records the child's end when it is made again. */
  #resolveChild(run: TestRun, sequence: number, child: ChildCall): void {
    if (child.requested && child.ended !== null && (child.command['cancellation_policy'] ?? 'abandon') !== 'abandon') {
      this.#at(run).add('ChildCancellationResolved', { sequence, child_workflow_instance_id: child.workflowId, child_workflow_run_id: child.run?.runId ?? null, child_status: child.ended });
      child.ended = null;
    }
  }

  #requestCancellation(run: TestRun, reason: string | null | undefined): void {
    if (run.history.runCancellation === null) {
      const at = new Date(this.#now);
      this.#at(run).requestRunCancellation(reason ?? null, {
        schema: 'durable-workflow.cancellation-context/v1',
        request_id: 'run-request-1',
        reason: reason ?? null,
        requester: { type: 'test', id: 'test', label: 'Test environment' },
        source: 'control_plane',
        requested_at: at.toISOString(),
        cleanup_deadline_at: new Date(at.getTime() + CLEANUP_MS).toISOString(),
        lineage: [{ request_id: 'run-request-1', workflow_instance_id: run.workflowId, workflow_run_id: run.runId }],
      });
      this.#wake(run);
    }
  }

  /** The run gets a workflow task for what its history now records. */
  #wake(run: TestRun): void {
    if (run.closed) {
      return;
    }
    run.ready = true;
    this.#react(run);
    this.#arrived();
  }

  // ------------------------------------------------ what the Server does next

  /** Acts on the events a workflow task or a command recorded. */
  #react(run: TestRun): void {
    while (run.seen < run.history.events.length) {
      this.#reactTo(run, run.history.events[run.seen++] as HistoryEvent);
    }
  }

  #reactTo(run: TestRun, event: HistoryEvent): void {
    const { payload } = event;
    const sequence = Number(payload['sequence']);
    switch (event.event_type) {
      case 'ActivityScheduled':
        // A workflow that ends in the same task cancels the activity before it starts.
        if (payload['execution_mode'] !== 'local' && !run.history.events.some((other) => other.event_type === 'ActivityCancelled' && other.payload['sequence'] === sequence)) {
          this.#schedule(run, sequence);
        }
        break;
      case 'TimerScheduled':
        this.#timer(run, sequence, String(payload['timer_kind'] ?? 'timer'), Number(payload['delay_seconds']));
        break;
      case 'TimerCancelled':
        this.#dropAlarm(run.timers.get(`${sequence}:${String(payload['timer_kind'] ?? 'timer')}`));
        break;
      case 'ActivityCancelled':
        this.#closeExecution(run.activities.get(sequence));
        break;
      case 'SelectionOperationCancelled': {
        const lost = run.children.get(Number(payload['member_base_sequence']));
        if (lost !== undefined && !lost.closed) {
          this.#stopChild(run, Number(payload['member_base_sequence']), lost, null);
        }
        break;
      }
      case 'CancellationScopeRequested':
      case 'ExternalSignalRequested':
        run.ready = true;
        break;
      case 'ServiceCallStarted':
        this.#service(run, sequence);
        break;
      case 'WorkflowContinuedAsNew':
        this.#continue(run, sequence);
        break;
      case 'WorkflowCompleted':
        this.#close(run, { status: 'completed', result: payload['output'] });
        break;
      case 'WorkflowFailed':
        this.#close(run, {
          status: 'failed',
          message: String(payload['message']),
          type: typeof payload['exception_type'] === 'string' ? payload['exception_type'] : null,
          nonRetryable: payload['non_retryable'] === true,
          exception: payload['exception'],
        });
        break;
      case 'WorkflowCancelled':
      case 'WorkflowTerminated':
        this.#close(run, {
          status: event.event_type === 'WorkflowCancelled' ? 'cancelled' : 'terminated',
          message: String(payload['message']),
          closedReason: String(payload['closed_reason']),
          cleanupFailure: ((payload['cancellation_cleanup'] as Record<string, unknown> | undefined)?.['failure'] as CleanupFailure | undefined) ?? null,
        });
        break;
      default:
        break;
    }
  }

  #timer(run: TestRun, sequence: number, kind: string, seconds: number): void {
    const key = `${sequence}:${kind}`;
    run.timers.set(
      key,
      this.#alarm(this.#now + seconds * 1000, () => {
        const history = this.#at(run);
        if (kind === 'signal_timeout') {
          history.signalTimeout(sequence);
        } else if (kind === 'condition_timeout') {
          history.conditionTimeout(sequence);
        } else {
          history.fire(sequence);
          this.#settled(run, sequence, true);
        }
        this.#wake(run);
      }),
    );
  }

  /** An activity, a timer or a child has ended: resolves the selection it is in, or stops the rest of a failed group. */
  #settled(run: TestRun, sequence: number, succeeded: boolean): void {
    const command = run.commands.get(sequence) as Command;
    const outer = (Array.isArray(command['parallel_group_path']) ? command['parallel_group_path'][0] : undefined) as Record<string, unknown> | undefined;
    const base = Number(command['parallel_group_base_sequence']);
    if (!succeeded && command['parallel_group_policy'] === 'cancel_remaining') {
      for (let other = base; other < base + Number(command['parallel_group_size']); other++) {
        this.#cancelMember(run, other);
      }
    }
    const selection = command['parallel_group_mode'] === 'select' ? command : outer?.['parallel_group_mode'] === 'select' ? outer : null;
    if (selection === null || run.history.resolved(String(selection['parallel_group_id']))) {
      return;
    }
    if (selection !== command && succeeded) {
      for (let other = base; other < base + Number(command['parallel_group_size']); other++) {
        if (!run.history.events.some((event) => event.payload['sequence'] === other && /^(ActivityCompleted|TimerFired|ChildRunCompleted)$/.test(event.event_type))) {
          return;
        }
      }
    }
    run.history.resolve(sequence, succeeded ? 'completed' : 'failed');
  }

  #cancelMember(run: TestRun, sequence: number): void {
    const activity = run.activities.get(sequence);
    const child = run.children.get(sequence);
    const timer = run.timers.get(`${sequence}:timer`);
    if (activity !== undefined && !activity.closed) {
      run.history.cancelActivity(sequence);
      this.#closeExecution(activity);
    } else if (child !== undefined && !child.closed) {
      this.#stopChild(run, sequence, child, null);
    } else if (timer !== undefined && this.#alarms.includes(timer)) {
      run.history.cancelTimer(sequence);
      this.#dropAlarm(timer);
    }
  }

  // ------------------------------------------------------------ activities

  #activity(name: string): AnyActivity {
    const activity = this.#activities.get(name);
    if (activity === undefined) {
      throw new Error(`the workflow calls the activity ${JSON.stringify(name)}, which the test environment does not have: pass its implementation in \`activities\`, or mock it with env.mockActivity()`);
    }
    return activity;
  }

  #schedule(run: TestRun, sequence: number): void {
    const command = run.commands.get(sequence) as Command;
    if (command['worker_session'] !== undefined) {
      throw new Error(`the workflow calls the activity ${JSON.stringify(command['activity_type'])} in a worker session; the test environment has none. Test it against a Server`);
    }
    const execution: Execution = {
      command,
      scheduledAt: this.#now,
      attempt: 0,
      controller: new AbortController(),
      running: false,
      closed: false,
      stopped: null,
      alarms: [],
      heartbeat: null,
    };
    run.activities.set(sequence, execution);
    this.#attempt(run, sequence, execution);
  }

  /** Starts the next attempt of an activity. */
  #attempt(run: TestRun, sequence: number, execution: Execution): void {
    const { command } = execution;
    const type = String(command['activity_type']);
    const activity = this.#activity(type);
    const attempt = ++execution.attempt;
    const controller = new AbortController();
    execution.controller = controller;
    execution.running = true;
    if (attempt <= ATTEMPTS_IN_HISTORY) {
      this.#at(run).add('ActivityStarted', { sequence, activity_type: type, attempt_number: attempt });
    }
    const due = this.#now + activity.takes * 1000;
    const current = (): boolean => !execution.closed && execution.attempt === attempt && !controller.signal.aborted;
    const timeouts: Array<[string, number | undefined]> = [
      ['start_to_close', later(this.#now, command['start_to_close_timeout'])],
      ['schedule_to_close', later(execution.scheduledAt, command['schedule_to_close_timeout'])],
    ];
    for (const [kind, at] of timeouts) {
      if (at !== undefined) {
        execution.alarms.push(
          this.#alarm(at, () => {
            if (current()) {
              controller.abort(new ActivityStopped('timed_out', `the activity passed its ${kind.replaceAll('_', '-')} timeout`));
              this.#attemptEnded(run, sequence, execution, { kind: 'timed_out', timeoutKind: kind, heartbeats: [] }, at);
            }
          }),
        );
      }
    }
    const args = decodeArguments(command['arguments']);
    const context = this.#activityContext(run, execution, type, `${run.runId}:${sequence}`, attempt, controller.signal);
    this.#call(() => activity.run(context, ...args), (settled) => {
      execution.running = false;
      const stopped = execution.stopped;
      execution.stopped = null;
      if (stopped !== null) {
        stopped();
        return;
      }
      const report = (): void => {
        if (current()) {
          const attempt = endedAttempt(settled);
          const causes = !settled.ok && attempt.kind === 'failed' ? failureCauses(settled.error, CAUSE_LIMITS) : [];
          this.#attemptEnded(run, sequence, execution, causes.length === 0 || attempt.kind !== 'failed' ? attempt : { ...attempt, failure: { ...attempt.failure, causes } }, null);
        }
      };
      if (due <= this.#now) {
        report();
      } else if (current()) {
        execution.alarms.push(this.#alarm(due, report));
      }
    });
  }

  /** Calls a function of the test and hands its outcome over; the loop knows that it runs. */
  #call(run: () => unknown, ended: (settled: Awaited<ReturnType<typeof settleActivity>>) => void): void {
    this.#running++;
    void settleActivity(run).then((settled) => {
      this.#running--;
      try {
        ended(settled);
      } catch (error) {
        this.#broken ??= { error };
      }
      this.#arrived();
    });
  }

  #attemptEnded(run: TestRun, sequence: number, execution: Execution, attempt: LocalAttempt, deadline: number | null): void {
    for (const alarm of execution.alarms.splice(0)) {
      this.#dropAlarm(alarm);
    }
    const history = this.#at(run);
    const type = String(execution.command['activity_type']);
    const number = execution.attempt;
    const lastAttempt = (): void => {
      if (number > ATTEMPTS_IN_HISTORY) {
        const first = ATTEMPTS_IN_HISTORY + 1;
        history.add('ActivityStarted', { sequence, activity_type: type, attempt_number: number, ...(number > first ? { attempts_not_recorded: { first, last: number - 1 } } : {}) });
      }
    };
    if (attempt.kind === 'completed') {
      execution.closed = true;
      lastAttempt();
      history.complete(sequence, attempt.result);
      this.#settled(run, sequence, true);
      this.#wake(run);
      return;
    }
    const policy = execution.command['retry_policy'] as LocalActivityRequest['retry_policy'];
    const failed = localFailure(attempt, policy);
    const limit = policy?.max_attempts ?? Number.POSITIVE_INFINITY;
    if (localRetries(number, limit, failed)) {
      const backoff = localBackoff({ backoff_seconds: policy?.backoff_seconds ?? DEFAULT_BACKOFF }, number);
      if (number <= ATTEMPTS_IN_HISTORY) {
        history.add('ActivityRetryScheduled', { sequence, activity_type: type, retry_after_attempt: number, retry_backoff_seconds: backoff, message: failed.message, exception_type: failed.type });
      }
      const again = (): void => {
        if (!execution.closed) {
          this.#attempt(run, sequence, execution);
        }
      };
      const retry = this.#alarm(this.#now + backoff * 1000, again);
      execution.alarms.push(retry);
      const total = later(execution.scheduledAt, execution.command['schedule_to_close_timeout']);
      if (limit === Number.POSITIVE_INFINITY && total === undefined && number >= HOPELESS_ATTEMPTS) {
        retry.hopeless = `activity ${JSON.stringify(type)} failed ${number} times in a row: ${failed.message}. Without retryPolicy.maxAttempts it is tried until it succeeds. To test what the workflow does when it fails for good, set maxAttempts or throw ApplicationFailure.nonRetryable().`;
      }
      if (total !== undefined && total < this.#now + backoff * 1000) {
        execution.alarms.push(this.#alarm(total, () => this.#attemptEnded(run, sequence, execution, { kind: 'timed_out', timeoutKind: 'schedule_to_close', heartbeats: [] }, total)));
      }
      return;
    }
    execution.closed = true;
    lastAttempt();
    this.#recordFailure(history, sequence, type, failed, deadline);
    this.#settled(run, sequence, false);
    this.#wake(run);
  }

  /** Records the failure of an activity's last attempt. */
  #recordFailure(history: ServerHistory, sequence: number, type: string, failed: LocalFailure, deadline: number | null): void {
    if (failed.timeoutKind !== null) {
      history.add('ActivityTimedOut', {
        sequence,
        activity_type: type,
        timeout_kind: failed.timeoutKind,
        message: `Activity ${type} ${failed.timeoutKind.replaceAll('_', '-')} deadline expired at ${new Date(deadline ?? this.#now).toISOString().replace(/\.\d+Z$/, '+00:00')}.`,
        exception_type: 'activity_timed_out',
        activity_execution_id: `activity-${sequence}`,
        activity: { exception: null },
      });
      return;
    }
    const exception = { type: failed.type, message: failed.message, non_retryable: failed.nonRetryable, ...(failed.failure.details === undefined ? {} : { details: failed.failure.details }), ...(failed.failure.causes === undefined ? {} : { causes: failed.failure.causes }) };
    // The Server repeats the exception on the activity, with the details as they came from the worker.
    const { details } = exception as { details?: { codec: string; blob: string } };
    const repeated = details === undefined ? exception : { ...exception, details: details.blob, details_payload_codec: details.codec };
    history.fail(sequence, failed.message, { activity_execution_id: `activity-${sequence}`, exception_type: failed.type, non_retryable: failed.nonRetryable, exception, activity: { exception: repeated } });
  }

  #stopExecution(execution: Execution): void {
    for (const alarm of execution.alarms.splice(0)) {
      this.#dropAlarm(alarm);
    }
    if (!execution.controller.signal.aborted) {
      execution.controller.abort(new ActivityStopped('cancelled', 'the activity was cancelled'));
    }
  }

  #closeExecution(execution: Execution | undefined): void {
    if (execution !== undefined && !execution.closed) {
      execution.closed = true;
      this.#stopExecution(execution);
    }
  }

  #activityContext(run: TestRun, execution: Execution | null, type: string, id: string, attempt: number, signal: AbortSignal): ActivityContext {
    const local = execution === null;
    // A retry sees the heartbeat of an earlier attempt, never its own.
    const recorded = execution?.heartbeat ?? null;
    return {
      info: Object.freeze({
        activityType: type,
        taskId: `task:${id}:${attempt}`,
        activityExecutionId: local ? `local:${id}` : `activity:${id}`,
        activityAttemptId: `attempt:${id}:${attempt}`,
        attemptNumber: attempt,
        workflowId: run.workflowId,
        runId: run.runId,
        workflowType: run.definition.name,
        namespace: 'default',
        taskQueue: 'test',
        idempotencyKey: local ? null : `activity:${id}`,
        local,
        workerSessionId: null,
      }),
      signal,
      heartbeat: async (progress = {}) => {
        const { details } = signal.aborted ? {} : (heartbeatReport(progress, DEFAULT_LIMITS.requestBytes) as HeartbeatOptions);
        if (execution !== null && details !== undefined) {
          execution.heartbeat = { details, at: new Date(this.#now).toISOString() };
        }
        await Promise.resolve();
      },
      lastHeartbeatCheckpoint: () => {
        if (local) {
          throw new ActivityHeartbeatResumeUnavailable();
        }
        return recorded === null ? null : new ActivityHeartbeatCheckpoint(recorded.details, recorded.at);
      },
      closeWorkerSession: () => {
        throw new NoWorkerSessionError();
      },
    };
  }

  /** Runs a local activity within its workflow task; its retry delays move the clock. */
  async #localActivity(run: TestRun, request: LocalActivityRequest): Promise<LocalActivityReport> {
    const activity = this.#activity(request.activity_type);
    const policy = request.retry_policy;
    const encoded = encodeArguments(request.arguments);
    const attempts: LocalActivityAttemptReport[] = [];
    const total = request.schedule_to_close_timeout === undefined ? Infinity : this.#now + request.schedule_to_close_timeout * 1000;
    for (let number = 1; ; number++) {
      const controller = new AbortController();
      const context = this.#activityContext(run, null, request.activity_type, `${run.runId}:${request.sequence}`, number, controller.signal);
      const limit = this.#now + (request.start_to_close_timeout ?? Infinity) * 1000;
      let attempt: LocalAttempt;
      if (this.#now >= total || this.#now + activity.takes * 1000 > Math.min(limit, total)) {
        this.#now = Math.min(limit, total);
        attempt = { kind: 'timed_out', timeoutKind: total <= limit ? 'schedule_to_close' : 'start_to_close', heartbeats: [] };
      } else {
        const settled = await settleActivity(() => activity.run(context, ...decodeArguments(encoded)));
        this.#now += activity.takes * 1000;
        attempt = endedAttempt(settled);
      }
      const report: LocalActivityAttemptReport = { attempt_number: number, outcome: 'completed', heartbeats: attempt.heartbeats };
      attempts.push(report);
      if (attempt.kind === 'completed') {
        return { outcome: 'completed', attempts, result: attempt.result };
      }
      const failed = localFailure(attempt, policy);
      recordLocalFailure(report, failed);
      if (!localRetries(number, Math.max(1, policy?.max_attempts ?? 1), failed)) {
        return terminalLocalReport(report.outcome, attempts, failed);
      }
      report.retry_reason = failed.timeoutKind === null ? 'failure' : 'timeout';
      report.backoff_seconds = localBackoff(policy, number);
      this.#now = Math.min(this.#now + report.backoff_seconds * 1000, total);
    }
  }

  // ------------------------------------------- children, services, signals

  #child(run: TestRun, sequence: number): void {
    const command = run.commands.get(sequence) as Command;
    const child: ChildCall = { command, workflowId: String(command['workflow_id']), run: null, attempt: 0, closed: false, requested: false, ended: null };
    run.children.set(sequence, child);
    this.#startChild(run, sequence, child);
  }

  #startChild(run: TestRun, sequence: number, child: ChildCall): void {
    const type = String(child.command['workflow_type']);
    const args = decodeArguments(child.command['arguments']);
    child.attempt++;
    const mock = this.#childMocks.get(type);
    const definition = this.#workflows.get(type);
    if (mock === undefined && definition === undefined) {
      throw new Error(`the workflow starts the child workflow ${JSON.stringify(type)}, which the test environment does not have: pass it in \`workflows\`, or mock it with env.mockChildWorkflow()`);
    }
    if (mock === undefined && child.attempt === 1 && this.#current.has(child.workflowId)) {
      throw new Error(`workflow id ${JSON.stringify(child.workflowId)} was used in this environment already`);
    }
    child.run = mock === undefined ? this.#open(child.workflowId, definition as AnyDefinition, args, { run, sequence }) : null;
    this.#childStarted(run, sequence, child);
    if (mock !== undefined) {
      this.#call(() => mock(...args), (settled) => {
        this.#childClosed(run, sequence, child, mockOutcome(settled));
      });
    }
  }

  #childStarted(run: TestRun, sequence: number, child: ChildCall): void {
    this.#at(run).add('ChildRunStarted', {
      sequence,
      child_workflow_instance_id: child.workflowId,
      child_workflow_run_id: child.run?.runId ?? 'mocked',
      child_workflow_type: child.run?.definition.name ?? child.command['workflow_type'],
    });
  }

  /** `id`, or with a number behind it if another run of the same workflow already gave it to a child. */
  #freeId(id: string): string {
    let free = id;
    for (let number = 2; this.#current.has(free); number++) {
      free = `${id}-${number}`;
    }
    return free;
  }

  /** Records a child's end in its parent, or runs it again under its retry policy. */
  #childClosed(run: TestRun, sequence: number, child: ChildCall, outcome: Outcome): void {
    if (child.closed || run.closed) {
      return;
    }
    const policy = child.command['retry_policy'] as LocalActivityRequest['retry_policy'];
    if (outcome.status === 'failed' && !outcome.nonRetryable && child.attempt < (policy?.max_attempts ?? 1) && !(policy?.non_retryable_error_types ?? []).includes(outcome.type ?? '')) {
      this.#alarm(this.#now + localBackoff(policy, child.attempt) * 1000, () => {
        if (!child.closed && !run.closed) {
          this.#startChild(run, sequence, child);
        }
      });
      return;
    }
    child.closed = true;
    const history = this.#at(run);
    const ids = { child_workflow_instance_id: child.workflowId, child_workflow_run_id: child.run?.runId ?? null };
    switch (outcome.status) {
      case 'completed':
        history.add('ChildRunCompleted', { sequence, ...ids, output: outcome.result });
        break;
      case 'failed':
        history.add('ChildRunFailed', { sequence, ...ids, message: outcome.message, exception_type: outcome.type, exception: { ...(outcome.exception as object | null), non_retryable: outcome.nonRetryable } });
        break;
      default:
        history.add(outcome.status === 'cancelled' ? 'ChildRunCancelled' : 'ChildRunTerminated', { sequence, ...ids, closed_reason: outcome.closedReason, exception_type: `workflow_${outcome.status}`, message: outcome.message });
        break;
    }
    child.ended = outcome.status;
    this.#settled(run, sequence, outcome.status === 'completed');
    this.#wake(run);
  }

  #service(run: TestRun, sequence: number): void {
    const command = run.commands.get(sequence) as Command;
    if (command['wait_for'] === 'accepted') {
      run.ready = true;
      return;
    }
    const name = serviceName(String(command['endpoint_name']), String(command['service_name']), String(command['operation_name']));
    const mock = this.#serviceMocks.get(name);
    if (mock === undefined) {
      throw new Error(`the workflow calls the service operation ${name}, which the test environment does not have: mock it with env.mockServiceOperation()`);
    }
    const args = decodeArguments(command['request_payload']);
    run.services.add(sequence);
    this.#call(() => mock(...args), (settled) => {
      if (run.closed || !run.services.delete(sequence)) {
        return;
      }
      const outcome = mockOutcome(settled);
      if (outcome.status === 'completed') {
        this.#at(run).serviceCallEnded(sequence, 'Completed', { response_payload: outcome.result });
      } else {
        const failed = outcome as Extract<Outcome, { status: 'failed' }>;
        // A mock that throws a ServiceOperationFailure says how the call ends, such as refused or timed out.
        const refusal = !settled.ok && settled.error instanceof ServiceOperationFailure ? settled.error : null;
        this.#at(run).serviceCallEnded(sequence, refusal?.closedReason === 'cancelled' ? 'Cancelled' : 'Failed', {
          message: failed.message,
          exception_type: refusal === null ? failed.type : refusal.failureType,
          ...(refusal === null || refusal.outcome === null ? {} : { outcome: refusal.outcome }),
        });
      }
      this.#wake(run);
    });
  }

  /** Signals another workflow of the environment, as Native does when the task completes. */
  #externalSignal(run: TestRun, command: Record<string, unknown>): { outcome: string; reason: string; message?: string } | null {
    const workflowId = String(command['workflow_id']);
    const name = String(command['signal_name']);
    const target = this.#current.get(workflowId);
    if (target === undefined) {
      return { outcome: 'target_not_found', reason: 'instance_not_found', message: `No workflow instance [${workflowId}] exists in this namespace.` };
    }
    if (target === run) {
      return { outcome: 'rejected', reason: 'self_target' };
    }
    if (target.closed || (typeof command['run_id'] === 'string' && command['run_id'] !== target.runId)) {
      return target.closed ? { outcome: 'target_closed', reason: 'run_not_active' } : { outcome: 'rejected', reason: 'historical_run' };
    }
    if (!target.definition.signals.includes(name)) {
      return { outcome: 'rejected', reason: 'unknown_signal' };
    }
    this.#deliverSignal(target, name, decodeArguments(command['arguments']));
    return null;
  }

  // ------------------------------------------------------------ run closes

  #continue(run: TestRun, sequence: number): void {
    const command = run.commands.get(sequence) as Command;
    const type = typeof command['workflow_type'] === 'string' ? command['workflow_type'] : run.definition.name;
    const definition = type === run.definition.name ? run.definition : this.#workflows.get(type);
    if (definition === undefined) {
      throw new Error(`the workflow continues as ${JSON.stringify(type)}, which the test environment does not have: pass it in \`workflows\``);
    }
    const next = this.#open(run.workflowId, definition, decodeArguments(command['arguments']), run.parent);
    run.next = next;
    for (const { name, args } of run.history.takeSignals()) {
      this.#deliverSignal(next, name, args);
    }
    const call = run.parent?.run.children.get(run.parent.sequence);
    if (run.parent !== null && call !== undefined) {
      call.run = next;
      if (!run.parent.run.closed) {
        this.#childStarted(run.parent.run, run.parent.sequence, call);
      }
    }
    this.#release(run);
  }

  #close(run: TestRun, outcome: Outcome): void {
    run.outcome = outcome;
    this.#release(run);
    for (const child of run.children.values()) {
      const policy = child.command['parent_close_policy'];
      if (child.closed || child.run === null || child.run.closed || policy === undefined || policy === 'abandon') {
        continue;
      }
      const reason = `Parent workflow closed (${outcome.status}); parent-close policy: ${String(policy)}.`;
      if (policy === 'request_cancellation') {
        this.#at(run).add('ParentCloseCancellationRequested', { cancellation: { reason } });
        this.#requestCancellation(child.run, reason);
      } else {
        this.#at(child.run).closeByCommand('WorkflowTerminated', reason);
        this.#react(child.run);
      }
      this.#at(run).add('ParentClosePolicyApplied', { child_instance_id: child.workflowId, child_run_id: child.run.runId, policy, reason });
    }
    if (run.parent !== null) {
      const { run: parent, sequence } = run.parent;
      this.#childClosed(parent, sequence, parent.children.get(sequence) as ChildCall, outcome);
    }
  }

  /** Stops what a closed run left open. */
  #release(run: TestRun): void {
    for (const alarm of run.timers.values()) {
      this.#dropAlarm(alarm);
    }
    for (const [sequence, execution] of run.activities) {
      // An activity that a cancelled run abandons runs on, and its end is recorded in the closed run.
      if (execution.command['cancellation_policy'] !== 'abandon' || !run.history.isOpen(sequence)) {
        this.#closeExecution(execution);
      }
    }
  }
}

/** What a handle asks its environment to do. */
interface RunControl {
  result(run: TestRun): Promise<unknown>;
  signal(run: TestRun, name: string, args: readonly unknown[]): Promise<void>;
  query(run: TestRun, name: string, args: readonly unknown[]): Promise<unknown>;
  update(run: TestRun, name: string, args: readonly unknown[]): Promise<unknown>;
  cancel(run: TestRun, reason: string | undefined): Promise<void>;
  terminate(run: TestRun, reason: string | undefined): Promise<void>;
}

/**
 * A workflow that runs in a {@link WorkflowTestEnvironment}, with the calls of
 * a client's `WorkflowHandle`. Each call returns once the workflow, and the
 * activities that finish at once, got as far as they can.
 */
export class WorkflowTestHandle<Result = unknown> {
  readonly #control: RunControl;
  readonly #run: TestRun;

  /** @internal */
  constructor(control: RunControl, run: TestRun) {
    this.#control = control;
    this.#run = run;
  }

  /** The workflow id. */
  get workflowId(): string {
    return this.#run.workflowId;
  }

  /**
   * Resolves with the workflow's result, following continue-as-new, and skips
   * timers on the way. Rejects as a client's `result()` does:
   * with a `WorkflowFailedError`, or a `WorkflowClosedError` for a cancelled or
   * terminated run. It also rejects when the workflow waits for something that
   * nothing will bring, such as a signal.
   */
  async result(): Promise<Result> {
    return (await this.#control.result(this.#run)) as Result;
  }

  /** Sends a signal. */
  async signal<Args extends readonly unknown[]>(signal: SignalReference<Args> | string, ...args: Args): Promise<void> {
    await this.#control.signal(this.#run, nameOf(signal), args);
  }

  /** Asks a query. It also works once the workflow has closed. */
  async query<Args extends readonly unknown[], R>(query: QueryReference<Args, R> | string, ...args: Args): Promise<R> {
    return (await this.#control.query(this.#run, nameOf(query), args)) as R;
  }

  /** Sends an update and resolves with its result. Rejects with a `WorkflowUpdateFailedError` when its handler throws or its validator rejects it. */
  async update<Args extends readonly unknown[], R>(update: UpdateReference<Args, R> | string, args: Args): Promise<R> {
    return (await this.#control.update(this.#run, nameOf(update), args)) as R;
  }

  /** Cancels the run. The workflow gets a `CancelledError`, can clean up, and closes as cancelled. */
  async cancel(reason?: string): Promise<void> {
    await this.#control.cancel(this.#run, reason);
  }

  /** Terminates the run at once, without running workflow code. */
  async terminate(reason?: string): Promise<void> {
    await this.#control.terminate(this.#run, reason);
  }

  /**
   * The history of the workflow's latest run, as the Server would record it,
   * for assertions on what the workflow did. {@link replay} accepts it.
   */
  history(): readonly HistoryEvent[] {
    let run = this.#run;
    while (run.next !== null) {
      run = run.next;
    }
    return structuredClone(run.history.events);
  }
}

/** Whether a run has a workflow task to run. */
function hasWork(run: TestRun): boolean {
  return !run.closed && run.ready;
}

/** Throws when a replay ended in an error of the workflow's code that a Server would keep retrying or hold for repair. */
function accept(result: ActivationResult): void {
  if (result.outcome === 'nondeterminism') {
    const { message, at_sequence: at, recorded_event_type: recorded } = result.nondeterminism as unknown as { message: string; at_sequence: number | null; recorded_event_type: string };
    throw new NondeterminismError(message, at, recorded);
  }
  if (result.outcome === 'refused') {
    const { kind, message, capability } = result.refusal;
    throw new WorkflowShapeError(kind, kind === 'unsupported_capability' ? `the test environment does not have this, so test it against a Server: ${message}` : message, capability);
  }
}

function nameOf(reference: { readonly name: string } | string): string {
  const name = typeof reference === 'string' ? reference : (reference as { name?: unknown } | null)?.name;
  if (typeof name !== 'string' || name === '') {
    throw new TypeError('expected a reference or a wire name');
  }
  return name;
}

function serviceName(endpoint: string, service: string, operation: string): string {
  return `${endpoint}/${service}/${operation}`;
}

function mockFunction(method: string, implementation: unknown): (...args: unknown[]) => unknown {
  if (typeof implementation !== 'function') {
    throw new TypeError(`${method}() takes a function`);
  }
  return implementation as (...args: unknown[]) => unknown;
}

function declared(run: TestRun, kind: string, names: readonly string[], name: string): void {
  if (!names.includes(name)) {
    throw new Error(`the workflow ${JSON.stringify(run.definition.name)} declares no ${kind} ${JSON.stringify(name)}; list it in the options of defineWorkflow()`);
  }
}

/** `seconds` after `from` in ms, or undefined without a limit. */
function later(from: number, seconds: unknown): number | undefined {
  return typeof seconds === 'number' ? from + seconds * 1000 : undefined;
}

/** How an attempt ended, on a Server without external payload storage. */
function endedAttempt(settled: Settled): LocalAttempt {
  const attempt = settledLocalAttempt(settled, []);
  const refusal = attempt.kind === 'completed' ? payloadRefusal(attempt.result, DEFAULT_LIMITS) : null;
  return refusal === null ? attempt : { kind: 'failed', failure: resultTooLarge(refusal), heartbeats: [] };
}

/** What a mocked child workflow or service operation comes to. */
function mockOutcome(settled: Awaited<ReturnType<typeof settleActivity>>): Outcome {
  const attempt = settledLocalAttempt(settled, []);
  if (attempt.kind === 'completed') {
    return { status: 'completed', result: attempt.result };
  }
  const { failure } = attempt as Extract<LocalAttempt, { kind: 'failed' }>;
  return { status: 'failed', message: failure.message, type: failure.type, nonRetryable: failure.non_retryable, exception: failure };
}

/** The sequences of the condition waits that are still open. */
function openConditions(events: readonly HistoryEvent[]): HistoryEvent[] {
  const ended = new Set(events.filter((event) => ['ConditionWaitSatisfied', 'ConditionWaitCancelled'].includes(event.event_type) || event.payload['timer_kind'] === 'condition_timeout' && event.event_type === 'TimerFired').map((event) => event.payload['sequence']));
  return events.filter((event) => event.event_type === 'ConditionWaitOpened' && !ended.has(event.payload['sequence']));
}

/** The signals and conditions a run waits for, in words. */
function openWaits(events: readonly HistoryEvent[]): string[] {
  const applied = new Set(events.filter((event) => ['SignalApplied', 'SignalWaitCancelled', 'TimerFired'].includes(event.event_type)).map((event) => event.payload['sequence']));
  const signals = events.filter((event) => event.event_type === 'SignalWaitOpened' && !applied.has(event.payload['sequence'])).map((event) => `the signal ${JSON.stringify(event.payload['signal_name'])}`);
  const conditions = openConditions(events).map(({ payload }) => {
    const stream = /^message-stream:(.+):\d+$/.exec(String(payload['condition_key']));
    return stream === null ? `the condition ${JSON.stringify(payload['condition_key'])}` : `the message stream ${JSON.stringify(stream[1])}, which the test environment does not have,`;
  });
  return [...signals, ...conditions];
}

/** Whether `arrival` comes within `ms` of real time. */
async function within(arrival: Promise<void>, ms: number): Promise<boolean> {
  if (ms > MAX_TIMER_MS) {
    await arrival;
    return true;
  }
  let timer: unknown;
  const late = new Promise<boolean>((resolve) => {
    timer = setTimeout(() => resolve(false), ms);
  });
  try {
    return await Promise.race([arrival.then(() => true), late]);
  } finally {
    clearTimeout(timer as Parameters<typeof clearTimeout>[0]);
  }
}

/** Resolves in a later turn of the event loop. */
function turn(): Promise<void> {
  const host = globalThis as { setImmediate?: (callback: () => void) => unknown };
  return new Promise((resolve) => {
    if (typeof host.setImmediate === 'function') {
      host.setImmediate(resolve);
    } else {
      setTimeout(resolve, 0);
    }
  });
}
