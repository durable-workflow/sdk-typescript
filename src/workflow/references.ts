// Typed references with explicit wire names.
//
// A workflow, activity, signal, query or update is identified on the wire by
// the string its author passes here. The SDK never derives an identity from
// `Function.name` or `Function.prototype.toString()`: both change under
// minification, bundling and refactoring, and a changed identity would break
// replay and cross-language calls.

import { checkTexts, shown, WrongCallError, wrongCall } from '../wrong-call.ts';
import type { WorkflowContext } from './engine.ts';

const MAX_NAME_LENGTH = 255;

function article(noun: string): string {
  return `${/^[aeiou]/.test(noun) ? 'an' : 'a'} ${noun}`;
}

/** Checks a wire name and returns it. */
export function wireName(kind: string, name: unknown): string {
  if (typeof name !== 'string') {
    throw wrongCall(`the name of ${article(kind)} is an explicit string, because the SDK never uses Function.name or source text as an identity`, name);
  }
  if (name.length === 0 || name.length > MAX_NAME_LENGTH) {
    throw wrongCall(`the name of ${article(kind)} is 1 to ${MAX_NAME_LENGTH} characters`, name);
  }
  if (name.trim() !== name || /[\u0000-\u001f\u007f]/.test(name)) {
    throw wrongCall(`the name of ${article(kind)} has no whitespace at its ends and no control characters`, name);
  }
  if (!name.isWellFormed()) {
    throw wrongCall(`the name of ${article(kind)} is well-formed Unicode`, name);
  }
  return name;
}

declare const argsType: unique symbol;
declare const resultType: unique symbol;

/** What the Server does with an activity whose cancellation scope (or run) is cancelled. */
export type ActivityCancellationPolicy = 'try_cancel' | 'wait_cancellation_completed' | 'abandon';

/** How a failed attempt of an activity, a local activity or a child workflow is retried. */
export interface ActivityRetryPolicy {
  /**
   * Attempts in all, including the first. Without it an activity has no limit,
   * while a local activity and a child workflow have one attempt.
   */
  maxAttempts?: number;
  /**
   * Whole seconds to wait before each retry; the last entry repeats. Without
   * it an activity waits 1, 2, 4 and so on up to 100 seconds. An empty list
   * retries at once.
   */
  backoffSeconds?: readonly number[];
  /** Failure types that are never retried. */
  nonRetryableErrorTypes?: readonly string[];
}

/** Default worker session lease in seconds, matching Native and Go. */
export const DEFAULT_WORKER_SESSION_LEASE_SECONDS = 120;
/** Default worker session absolute TTL in seconds, matching Native and Go. */
export const DEFAULT_WORKER_SESSION_TTL_SECONDS = 1800;
/** Maximum worker session lease in seconds (24 hours), matching Native and Go. */
export const MAX_WORKER_SESSION_LEASE_SECONDS = 86_400;
/** Maximum worker session absolute TTL in seconds (30 days), matching Native and Go. */
export const MAX_WORKER_SESSION_TTL_SECONDS = 2_592_000;
/** Maximum concurrent activities per worker session, matching Native and Go. */
export const MAX_WORKER_SESSION_CONCURRENT_ACTIVITIES = 1000;

/**
 * Worker-session affinity options for an activity (`schedule_activity.worker_session`).
 * Activities scheduled with the same `id` run on the single worker holding that
 * session until it closes, expires, or is taken over after holder loss.
 */
export interface WorkerSessionOptions {
  /** Session identifier within the namespace (1 to 255 characters). */
  id: string;
  /** Task queue whose workers may hold the session; must match the activity's `taskQueue` when both are set. */
  taskQueue?: string;
  /** Worker session capability labels required to hold the session (at most 1000, each 1 to 255 characters). */
  requirements?: readonly string[];
  /** Lease duration in whole seconds (1 to 86,400, default 120). */
  leaseSeconds?: number;
  /** Absolute session TTL in whole seconds from creation (1 to 2,592,000, default 1800). */
  ttlSeconds?: number;
  /** Maximum concurrent activities running in this session at once (1 to 1000, default 1). */
  maxConcurrentActivities?: number;
  /** When `true`, only run in an existing session (`create_if_missing: false`). */
  mustExist?: boolean;
  /** When `true`, refuse takeover after holder loss (`allow_reacquire_after_failure: false`). */
  noReacquire?: boolean;
}

/** Options for each call of an activity. Timeouts are whole seconds; omitted ones are left to the Server. */
export interface ActivityOptions {
  /** The activity's task queue; the workflow's by default. */
  taskQueue?: string;
  /** Seconds one attempt may run once it starts. */
  startToCloseTimeout?: number;
  /** Seconds an attempt may wait on its queue before a worker starts it. */
  scheduleToStartTimeout?: number;
  /** Across all attempts. `abandon` needs one. */
  scheduleToCloseTimeout?: number;
  /** Seconds a running attempt may go without a heartbeat. */
  heartbeatTimeout?: number;
  /** How failed attempts are retried. */
  retryPolicy?: ActivityRetryPolicy;
  /**
   * `try_cancel` (the Server's default) requests a stop and lets the
   * workflow carry on; `wait_cancellation_completed` holds the cancellation
   * until the activity stops, or the Server's wait for it ends: with the
   * activity's lease or one of its time limits, and in a cancelled run at the
   * latest after half of the cleanup time. After that the activity can still
   * run while the workflow cleans up. `abandon` lets the activity run to its own
   * deadline while the workflow carries on.
   */
  cancellationPolicy?: ActivityCancellationPolicy;
  /** Routes the activity to the single worker holding this worker session. */
  workerSession?: WorkerSessionOptions;
}

/** A typed activity reference from {@link defineActivity}. */
export interface ActivityReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `activity`. */
  readonly kind: 'activity';
  /** The activity's wire name. */
  readonly name: string;
  /** Options every call of this reference uses. */
  readonly options?: Readonly<ActivityOptions>;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Args;
  /** Carries the result type for type checking only; never set at runtime. */
  readonly [resultType]?: Result;
}

/** A typed signal reference from {@link defineSignal}. */
export interface SignalReference<Payload extends readonly unknown[] = readonly unknown[]> {
  /** Always `signal`. */
  readonly kind: 'signal';
  /** The signal's wire name. */
  readonly name: string;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Payload;
}

/** A typed query reference from {@link defineQuery}. */
export interface QueryReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `query`. */
  readonly kind: 'query';
  /** The query's wire name. */
  readonly name: string;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Args;
  /** Carries the result type for type checking only; never set at runtime. */
  readonly [resultType]?: Result;
}

/** A typed update reference from {@link defineUpdate}. */
export interface UpdateReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `update`. */
  readonly kind: 'update';
  /** The update's wire name. */
  readonly name: string;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Args;
  /** Carries the result type for type checking only; never set at runtime. */
  readonly [resultType]?: Result;
}

/** A workflow implementation: receives the {@link WorkflowContext} followed by the workflow's arguments. */
export type WorkflowFunction<Args extends readonly unknown[], Result> = (
  ctx: WorkflowContext,
  ...args: Args
) => Promise<Result>;

/** A workflow type from {@link defineWorkflow}: its wire name, implementation and declared messages. */
export interface WorkflowDefinition<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `workflow`. */
  readonly kind: 'workflow';
  /** The workflow type's wire name. */
  readonly name: string;
  /** The workflow function the worker runs. */
  readonly run: WorkflowFunction<Args, Result>;
  /** The signal, query and update names the worker declares for this type when it registers. */
  readonly signals: readonly string[];
  /** The query names declared for this type. */
  readonly queries: readonly string[];
  /** The update names declared for this type. */
  readonly updates: readonly string[];
  /** The updates whose validator runs before Native accepts them. */
  readonly updateValidators: readonly string[];
  /**
   * The definition's authored revision, or `null` when it has none. The
   * worker registers it as the workflow definition fingerprint
   * `revision:v1:<revision>`, which Native records on each run it starts and
   * compares before it redrives one.
   */
  readonly revision: string | null;
}

/** The signals, queries and updates a workflow type accepts, passed to {@link defineWorkflow}. */
export interface WorkflowMessages {
  /** Signals the workflow waits for or handles. Native refuses a signal the worker did not declare. */
  signals?: ReadonlyArray<SignalReference<readonly unknown[]>>;
  /** Queries the workflow answers. Native refuses a query the worker did not declare. */
  queries?: ReadonlyArray<QueryReference<readonly unknown[], unknown>>;
  /** Updates the workflow handles. Native refuses an update the worker did not declare. */
  updates?: ReadonlyArray<UpdateReference<readonly unknown[], unknown>>;
  /**
   * Updates (also listed in `updates`) whose validator, set with
   * `ctx.setUpdateHandler(ref, handler, { validator })`, Native runs before
   * it accepts them.
   */
  updateValidators?: ReadonlyArray<UpdateReference<readonly unknown[], unknown>>;
}

/** The options of {@link defineWorkflow}: the messages a workflow type accepts and its revision. */
export interface WorkflowDefinitionOptions extends WorkflowMessages {
  /**
   * The definition's revision: 1 to 128 ASCII letters, digits, dots,
   * underscores or hyphens, starting with a letter or digit. The worker
   * registers it as the workflow definition fingerprint
   * `revision:v1:<revision>`, the same fingerprint a Go worker registers for
   * the same revision. Native records the fingerprint on each run it starts,
   * routes the run's tasks to workers with that fingerprint, and redrives a
   * failed run only while the workers on its task queue still register it.
   * Keep the revision when the code changes compatibly (a refactor, a
   * rebuild, a move), and change it when the workflow's code changes in a
   * way that would replay its existing histories differently. Without a
   * revision the worker registers no fingerprint, and Native refuses to
   * redrive the type's runs.
   */
  revision?: string;
}

/** A workflow revision, as Native and the Go SDK accept it. */
export const REVISION_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

function messageNames(kind: 'signal' | 'query' | 'update', references: ReadonlyArray<{ kind: string; name: string }> | undefined): readonly string[] {
  if (references === undefined) {
    return Object.freeze([]);
  }
  if (!Array.isArray(references)) {
    throw new TypeError(`defineWorkflow() ${kind}s is an array of ${kind} references`);
  }
  const names = references.map((reference) => {
    if (reference === null || typeof reference !== 'object' || reference.kind !== kind) {
      throw new TypeError(`defineWorkflow() ${kind}s takes references from define${kind[0]?.toUpperCase()}${kind.slice(1)}(name)`);
    }
    return wireName(kind, reference.name);
  });
  return Object.freeze([...new Set(names)]);
}

const POLICIES: ReadonlySet<string> = new Set(['try_cancel', 'wait_cancellation_completed', 'abandon']);

function checkSeconds(field: string, value: unknown): void {
  if (value !== undefined && (!Number.isSafeInteger(value) || (value as number) < 1)) {
    throw wrongCall(`${field} is a whole number of seconds, 1 or more`, value);
  }
}

function checkBoundedSessionInt(field: string, value: unknown, max: number): void {
  if (value !== undefined && (!Number.isSafeInteger(value) || (value as number) < 1 || (value as number) > max)) {
    throw wrongCall(`workerSession.${field} is a whole number from 1 to ${max}`, value);
  }
}

function checkOptionalBoolean(field: string, value: unknown): void {
  if (value !== undefined && typeof value !== 'boolean') {
    throw wrongCall(`workerSession.${field} is true or false`, value);
  }
}

function compareCodeUnits(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  return left > right ? 1 : 0;
}

function checkSessionRequirements(raw: readonly string[] | undefined): readonly string[] | undefined {
  if (raw === undefined) {
    return undefined;
  }
  if (!Array.isArray(raw)) {
    throw wrongCall('workerSession.requirements is an array of strings', raw);
  }
  if (raw.length > MAX_WORKER_SESSION_CONCURRENT_ACTIVITIES) {
    throw wrongCall(`workerSession.requirements has at most ${MAX_WORKER_SESSION_CONCURRENT_ACTIVITIES} entries`, raw);
  }
  const unique = [...new Set(raw.map((item) => wireName('worker session requirement', item)))].sort(compareCodeUnits);
  return Object.freeze(unique);
}

function checkWorkerSessionOptions(
  session: WorkerSessionOptions,
  activityTaskQueue: string | undefined,
): Readonly<WorkerSessionOptions> {
  if (session === null || typeof session !== 'object') {
    throw wrongCall('workerSession is an object', session);
  }
  const id = wireName('worker session id', session.id);
  const taskQueue = session.taskQueue === undefined ? undefined : wireName('worker session task queue', session.taskQueue);
  if (taskQueue !== undefined && activityTaskQueue !== undefined && taskQueue !== activityTaskQueue) {
    throw wrongCall(`workerSession.taskQueue is the activity's own task queue ${shown(activityTaskQueue)}`, taskQueue);
  }
  const requirements = checkSessionRequirements(session.requirements);
  checkBoundedSessionInt('leaseSeconds', session.leaseSeconds, MAX_WORKER_SESSION_LEASE_SECONDS);
  checkBoundedSessionInt('ttlSeconds', session.ttlSeconds, MAX_WORKER_SESSION_TTL_SECONDS);
  checkBoundedSessionInt('maxConcurrentActivities', session.maxConcurrentActivities, MAX_WORKER_SESSION_CONCURRENT_ACTIVITIES);
  checkOptionalBoolean('mustExist', session.mustExist);
  checkOptionalBoolean('noReacquire', session.noReacquire);
  return Object.freeze({
    id,
    ...(taskQueue === undefined ? {} : { taskQueue }),
    ...(requirements === undefined ? {} : { requirements }),
    ...(session.leaseSeconds === undefined ? {} : { leaseSeconds: session.leaseSeconds }),
    ...(session.ttlSeconds === undefined ? {} : { ttlSeconds: session.ttlSeconds }),
    ...(session.maxConcurrentActivities === undefined ? {} : { maxConcurrentActivities: session.maxConcurrentActivities }),
    ...(session.mustExist === undefined ? {} : { mustExist: session.mustExist }),
    ...(session.noReacquire === undefined ? {} : { noReacquire: session.noReacquire }),
  });
}

function checkActivityOptions(options: ActivityOptions): Readonly<ActivityOptions> {
  if (options === null || typeof options !== 'object') {
    throw wrongCall('the options are an object', options);
  }
  if (options.taskQueue !== undefined) {
    wireName('task queue', options.taskQueue);
  }
  for (const field of ['startToCloseTimeout', 'scheduleToStartTimeout', 'scheduleToCloseTimeout', 'heartbeatTimeout'] as const) {
    checkSeconds(field, options[field]);
  }
  const retry = options.retryPolicy;
  if (retry !== undefined) {
    checkRetryPolicy(retry);
  }
  if (options.cancellationPolicy !== undefined && !POLICIES.has(options.cancellationPolicy)) {
    throw wrongCall("cancellationPolicy is 'try_cancel', 'wait_cancellation_completed' or 'abandon'", options.cancellationPolicy);
  }
  if (options.cancellationPolicy === 'abandon' && options.scheduleToCloseTimeout === undefined) {
    throw new WrongCallError("with the cancellationPolicy 'abandon' it needs a scheduleToCloseTimeout, so it cannot run forever");
  }
  const workerSession = options.workerSession === undefined ? undefined : checkWorkerSessionOptions(options.workerSession, options.taskQueue);
  return Object.freeze({
    ...options,
    ...(retry === undefined ? {} : { retryPolicy: frozenRetryPolicy(retry) }),
    ...(workerSession === undefined ? {} : { workerSession }),
  });
}

/** For a message, the first item of a list that `allowed` doesn't take, or what came in place of the list. */
function wrongItem(list: unknown, allowed: (item: unknown) => boolean): unknown {
  return Array.isArray(list) ? list.find((item) => !allowed(item)) : list;
}

/** Checks an activity's or a child workflow's retry policy. */
export function checkRetryPolicy(retry: ActivityRetryPolicy): void {
  if (retry === null || typeof retry !== 'object') {
    throw wrongCall('retryPolicy is an object', retry);
  }
  if (retry.maxAttempts !== undefined && (!Number.isSafeInteger(retry.maxAttempts) || retry.maxAttempts < 1)) {
    throw wrongCall('retryPolicy.maxAttempts is a whole number, 1 or more', retry.maxAttempts);
  }
  if (retry.backoffSeconds !== undefined && (!Array.isArray(retry.backoffSeconds) || !retry.backoffSeconds.every((value) => Number.isSafeInteger(value) && value >= 0))) {
    throw wrongCall('retryPolicy.backoffSeconds is an array of whole numbers, 0 or more', wrongItem(retry.backoffSeconds, (value) => Number.isSafeInteger(value) && (value as number) >= 0));
  }
  if (retry.nonRetryableErrorTypes !== undefined && (!Array.isArray(retry.nonRetryableErrorTypes) || !retry.nonRetryableErrorTypes.every((value) => typeof value === 'string' && value !== ''))) {
    throw wrongCall('retryPolicy.nonRetryableErrorTypes is an array of failure type names', wrongItem(retry.nonRetryableErrorTypes, (value) => typeof value === 'string' && value !== ''));
  }
  checkTexts('an entry of retryPolicy.nonRetryableErrorTypes', retry.nonRetryableErrorTypes);
}

/** A frozen copy of a checked retry policy, with frozen copies of its lists. */
export function frozenRetryPolicy(retry: NonNullable<ActivityOptions['retryPolicy']>): NonNullable<ActivityOptions['retryPolicy']> {
  return Object.freeze({
    ...retry,
    ...(retry.backoffSeconds === undefined ? {} : { backoffSeconds: Object.freeze([...retry.backoffSeconds]) }),
    ...(retry.nonRetryableErrorTypes === undefined ? {} : { nonRetryableErrorTypes: Object.freeze([...retry.nonRetryableErrorTypes]) }),
  });
}

/**
 * An activity type, called from workflow code with `ctx.activity(reference, ...args)`.
 * `options` apply to every call; `withActivityOptions` derives a reference with others.
 *
 * An activity is tried until it succeeds, with growing waits of up to 100
 * seconds, and a worker that is lost counts as a failed attempt. What ends it
 * sooner is a failure marked as not retryable, a `scheduleToCloseTimeout` or
 * `retryPolicy.maxAttempts`. An activity that must not run twice needs
 * `maxAttempts: 1`.
 *
 * ```ts
 * const charge = defineActivity<[orderId: string, amount: number], string>('orders.charge', {
 *   startToCloseTimeout: 30,
 *   retryPolicy: { maxAttempts: 5, backoffSeconds: [1, 5, 30], nonRetryableErrorTypes: ['CardDeclined'] },
 * });
 * ```
 */
export function defineActivity<Args extends readonly unknown[] = readonly unknown[], Result = unknown>(
  name: string,
  options?: ActivityOptions,
): ActivityReference<Args, Result> {
  return activityReference(name, options);
}

/**
 * Workflow code can make a reference from data, just before it calls the
 * activity. A wrong name or option counts there as a wrong call, even if the code
 * catches the error. So the reference is made, and {@link calledActivity} throws.
 */
function activityReference<Args extends readonly unknown[], Result>(name: string, options: ActivityOptions | undefined): ActivityReference<Args, Result> {
  let about = '';
  try {
    wireName('activity', name);
    about = `activity ${name}: `;
    return Object.freeze({ kind: 'activity', name, ...(options === undefined ? {} : { options: checkActivityOptions(options) }) });
  } catch (error) {
    if (!(error instanceof WrongCallError)) {
      throw error;
    }
    return Object.freeze({ kind: 'activity', name, wrong: new WrongCallError(about + error.message) });
  }
}

/** What is wrong with a reference, if something is. */
function wrongReference(reference: object): WrongCallError | undefined {
  return (reference as { readonly wrong?: WrongCallError }).wrong;
}

/** The name of the activity that a reference stands for, once the reference is found to be right. */
export function calledActivity(reference: ActivityReference<readonly unknown[], unknown>): string {
  const error = wrongReference(reference);
  if (error !== undefined) {
    throw error;
  }
  return wireName('activity', reference.name);
}

/** The arguments of a call, in its options. */
export interface ArgsOption<Args extends readonly unknown[]> {
  /** The callee's arguments. */
  args: Args;
}

/** Asks for `args` in a call's options when the callee takes arguments that can't be left out. */
export type RequiredArgs<Args extends readonly unknown[]> = [] extends Args ? unknown : ArgsOption<Args>;

/** A call's options: they can be left out when the callee needs no arguments. */
export type CallOptions<Options, Args extends readonly unknown[]> = [] extends Args ? [options?: Options & Partial<ArgsOption<Args>>] : [options: Options & ArgsOption<Args>];

/** A service operation that a namespace publishes, from {@link defineServiceOperation}. */
export interface ServiceOperationReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `service-operation`. */
  readonly kind: 'service-operation';
  /** The endpoint's name in the catalog. */
  readonly endpoint: string;
  /** The service's name. */
  readonly service: string;
  /** The operation's name. */
  readonly operation: string;
  /** The namespace that publishes the operation, when the reference names it. */
  readonly namespace?: string;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Args;
  /** Carries the result type for type checking only; never set at runtime. */
  readonly [resultType]?: Result;
}

/**
 * An operation in a namespace's service catalog, called from workflow code
 * with `ctx.serviceOperation(reference, { args })`. A call can name another
 * `namespace` than the one given here.
 */
export function defineServiceOperation<Args extends readonly unknown[] = readonly unknown[], Result = unknown>(
  endpoint: string,
  service: string,
  operation: string,
  options: {
    /** The namespace that publishes the operation. Default: the calling workflow's own. */
    namespace?: string;
  } = {},
): ServiceOperationReference<Args, Result> {
  return Object.freeze({
    ...(options.namespace === undefined ? {} : { namespace: options.namespace }),
    kind: 'service-operation',
    endpoint,
    service,
    operation,
  });
}

/** The same activity with `options` merged over the reference's own. */
export function withActivityOptions<Args extends readonly unknown[], Result>(
  reference: ActivityReference<Args, Result>,
  options: ActivityOptions,
): ActivityReference<Args, Result> {
  if (reference === null || typeof reference !== 'object' || reference.kind !== 'activity') {
    throw wrongCall('withActivityOptions() takes a reference from defineActivity(name)', reference);
  }
  return wrongReference(reference) !== undefined ? reference : activityReference(reference.name, { ...reference.options, ...options });
}

/** The `schedule_activity` fields an activity's options set. */
export function activityOptionFields(options: Readonly<ActivityOptions> | undefined): Record<string, unknown> {
  const fields: Record<string, unknown> = {};
  if (options === undefined) {
    return fields;
  }
  if (options.taskQueue !== undefined) {
    fields['queue'] = options.taskQueue;
  }
  const timeouts = [
    ['startToCloseTimeout', 'start_to_close_timeout'],
    ['scheduleToStartTimeout', 'schedule_to_start_timeout'],
    ['scheduleToCloseTimeout', 'schedule_to_close_timeout'],
    ['heartbeatTimeout', 'heartbeat_timeout'],
  ] as const;
  for (const [option, field] of timeouts) {
    if (options[option] !== undefined) {
      fields[field] = options[option];
    }
  }
  if (options.retryPolicy !== undefined) {
    fields['retry_policy'] = retryPolicyField(options.retryPolicy);
  }
  if (options.cancellationPolicy !== undefined) {
    fields['cancellation_policy'] = options.cancellationPolicy;
  }
  if (options.workerSession !== undefined) {
    const ws = options.workerSession;
    const wireSession: Record<string, unknown> = {
      session_id: ws.id,
      requirements: ws.requirements === undefined ? [] : [...ws.requirements],
      lease_seconds: ws.leaseSeconds ?? DEFAULT_WORKER_SESSION_LEASE_SECONDS,
      ttl_seconds: ws.ttlSeconds ?? DEFAULT_WORKER_SESSION_TTL_SECONDS,
      max_concurrent_activities: ws.maxConcurrentActivities ?? 1,
      create_if_missing: !(ws.mustExist ?? false),
      allow_reacquire_after_failure: !(ws.noReacquire ?? false),
    };
    if (ws.taskQueue !== undefined) {
      wireSession['queue'] = ws.taskQueue;
    }
    fields['worker_session'] = wireSession;
  }
  return fields;
}

/** The `retry_policy` field of a command for a checked policy: what it names, for the Server fills in the rest. */
export function retryPolicyField(retry: Readonly<ActivityRetryPolicy>): Record<string, unknown> {
  const policy: Record<string, unknown> = {};
  if (retry.maxAttempts !== undefined) {
    policy['max_attempts'] = retry.maxAttempts;
  }
  if (retry.backoffSeconds !== undefined) {
    policy['backoff_seconds'] = [...retry.backoffSeconds];
  }
  if (retry.nonRetryableErrorTypes !== undefined) {
    policy['non_retryable_error_types'] = [...retry.nonRetryableErrorTypes];
  }
  return policy;
}

/** A signal type, sent with `handle.signal(reference, ...args)` and received with `ctx.waitForSignal` or `ctx.setSignalHandler`. */
export function defineSignal<Payload extends readonly unknown[] = readonly unknown[]>(
  name: string,
): SignalReference<Payload> {
  return Object.freeze({ kind: 'signal', name: wireName('signal', name) });
}

/** A query type, sent with `handle.query(reference, ...args)` and answered by `ctx.setQueryHandler`. */
export function defineQuery<Args extends readonly unknown[] = readonly unknown[], Result = unknown>(
  name: string,
): QueryReference<Args, Result> {
  return Object.freeze({ kind: 'query', name: wireName('query', name) });
}

/** An update type, sent with `handle.update(reference, args)` and handled by `ctx.setUpdateHandler`. */
export function defineUpdate<Args extends readonly unknown[] = readonly unknown[], Result = unknown>(
  name: string,
): UpdateReference<Args, Result> {
  return Object.freeze({ kind: 'update', name: wireName('update', name) });
}

/**
 * A workflow type. The first argument is its wire name, never taken from
 * `run`. `options` declares the signals, queries and updates it accepts,
 * and its revision.
 *
 * A wire name has 1 to 255 characters, without control characters or spaces
 * around it.
 *
 * ```ts
 * const fulfil = defineWorkflow('orders.fulfil', async (ctx, orderId: string, amount: number) => {
 *   const receipt = await ctx.activity(charge, orderId, amount);
 *   await ctx.sleep(5);
 *   return { orderId, receipt };
 * });
 * ```
 *
 * The worker runs the function again from the start and gives it the recorded
 * results, so it must do the same each time:
 *
 * - Call other systems from activities.
 * - Wait with `ctx.sleep()` and `ctx.condition()`, not with `setTimeout`.
 * - Take random numbers and IDs from `ctx.sideEffect()`.
 * - Wait for several durable calls with `ctx.all()` or `ctx.race()`. The worker
 *   refuses `Promise.all()` and `Promise.race()` of them
 *   (`ungrouped_concurrent_await`), because their order would depend on timing.
 */
export function defineWorkflow<Args extends readonly unknown[], Result>(
  name: string,
  run: WorkflowFunction<Args, Result>,
  options: WorkflowDefinitionOptions = {},
): WorkflowDefinition<Args, Result> {
  const checked = wireName('workflow', name);
  if (typeof run !== 'function') {
    throw new TypeError('defineWorkflow(name, run) needs the workflow function as its second argument');
  }
  if (options === null || typeof options !== 'object') {
    throw new TypeError('defineWorkflow() options is an object');
  }
  const messages = options;
  const revision = options.revision;
  if (revision !== undefined && (typeof revision !== 'string' || !REVISION_PATTERN.test(revision))) {
    throw new TypeError('a workflow revision is 1 to 128 ASCII letters, digits, dots, underscores or hyphens, starting with a letter or digit');
  }
  const updates = messageNames('update', messages.updates);
  const updateValidators = messageNames('update', messages.updateValidators);
  for (const validated of updateValidators) {
    if (!updates.includes(validated)) {
      throw new TypeError(`defineWorkflow() updateValidators names update ${validated}, which updates does not list`);
    }
  }
  return Object.freeze({
    kind: 'workflow',
    name: checked,
    run,
    signals: messageNames('signal', messages.signals),
    queries: messageNames('query', messages.queries),
    updates,
    updateValidators,
    revision: revision ?? null,
  });
}

/** The workflow definition fingerprint a worker registers for `definition`, or null without a revision. */
export function definitionFingerprint(definition: { readonly revision?: string | null }): string | null {
  const revision = definition.revision;
  return typeof revision === 'string' && revision !== '' ? `revision:v1:${revision}` : null;
}
