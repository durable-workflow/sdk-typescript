// The workflow authoring core and replay engine.
//
// A workflow is a plain `async` function. The engine runs it without a
// sandbox and decides every step from three rules:
//
// 1. Quiescence. Workflow code runs until the microtask queue is empty (one
//    macrotask turn). Durable calls made meanwhile are intents. Nothing is
//    numbered or sent while code is still running.
// 2. Slots. At quiescence, intents become steps in the order they claimed a
//    slot: a standalone call claims one when it is made, an SDK combinator
//    claims one when it is called, and its members take consecutive
//    sequences in member position. When a member branch reaches its durable
//    call does not matter.
// 3. History order. The engine applies one history event at a time and lets
//    workflow code run to quiescence before the next, so outcomes follow the
//    recorded order, never timing.
//
// Shapes the worker protocol cannot express are refused before any step is
// sent, and replay that would send a step other than the recorded one stops
// with a nondeterminism error. Either way the task fails, not the run.

import { ApplicationFailure } from '../failure.ts';
import { abandon, consumed, DurablePromise, inspect, listen, settle } from './durable-promise.ts';
import {
  ActivityFailure,
  CancelledError,
  NondeterminismError,
  type Refusal,
  WorkflowShapeError,
} from './errors.ts';
import {
  admittedSelectionPairs,
  type Command,
  FRAME_FIELDS,
  groupPrefix,
  type HistoryEvent,
  INFORMATION_EVENTS,
  RECORD_EVENTS,
  START_PREFIX_EVENTS,
  selectionKind,
  type ServerCapabilities,
  type Step,
  WAKE_EVENTS,
  type WorkflowTaskRoutes,
} from './protocol.ts';
import { type ActivityReference, type WorkflowDefinition, wireName } from './references.ts';

const MAX_GROUP_SIZE = 1000;
const MAX_SCOPE_REASON_LENGTH = 1000;

type OpKind = 'activity' | 'timer';
type GroupPolicy = 'propagate' | 'settle' | 'cancel_remaining';
type SelectionMode = 'race' | 'any';

interface ScopeState {
  readonly root: boolean;
  readonly parent: ScopeState | null;
  readonly shieldParent: boolean;
  readonly controller: AbortController;
  readonly ops: Set<OpState>;
  readonly combinators: Set<CombinatorState>;
  readonly children: Set<ScopeState>;
  id: string | null;
  seq: number | null;
  requested: boolean;
  reason: string | null;
  requestId: string | null;
  accepted: boolean;
  delivered: boolean;
}

interface OpState {
  readonly kind: OpKind;
  readonly promise: DurablePromise<unknown>;
  readonly scope: ScopeState;
  readonly fields: Record<string, unknown>;
  readonly label: string;
  seq: number | null;
  frame: Record<string, unknown> | null;
  role: 'standalone' | 'member';
  identity: string | null;
  cancelRequested: boolean;
}

interface MemberState {
  readonly index: number;
  readonly key: string | null;
  op: OpState | null;
  settled: boolean;
  fulfilled: boolean;
  value: unknown;
}

interface CombinatorState {
  readonly type: 'group' | 'selection';
  readonly policy: GroupPolicy | null;
  readonly mode: SelectionMode | null;
  readonly scope: ScopeState;
  readonly members: MemberState[];
  readonly handle: DurablePromise<unknown>;
  readonly label: string;
  base: number | null;
  id: string | null;
  winner: number | null;
  done: boolean;
}

type Slot =
  | { type: 'op'; op: OpState }
  | { type: 'combinator'; combinator: CombinatorState }
  | { type: 'scope'; scope: ScopeState }
  | { type: 'request-cancel'; scope: ScopeState }
  | { type: 'cancel-selection'; combinator: CombinatorState; member: MemberState }
  | { type: 'complete'; result: unknown }
  | { type: 'fail'; error: unknown };

interface OutboxEntry {
  readonly step: Step;
  readonly activation: number;
  readonly sequence: number | null;
  readonly match: (event: HistoryEvent) => string | null;
  readonly onAck?: (event: HistoryEvent) => void;
}

type Waitable = { readonly promise: DurablePromise<unknown>; readonly label: string };

/** Schedules a callback on a later macrotask, after every pending microtask. */
export type MacrotaskScheduler = (callback: () => void) => void;

export interface ChaosOptions {
  /**
   * A random source in [0, 1). The engine then varies, at random, the number
   * of macrotask turns in each quiescence wait, the unrelated microtask
   * traffic during it, and the microtask hops before each history event.
   * None of these may change a step; the randomized replay tests rely on it.
   */
  random: () => number;
}

export interface WorkflowRunOptions {
  /** The workflow's input arguments. */
  input?: readonly unknown[];
  /** The Server's capabilities, as worker registration or discovery returned them. */
  capabilities?: ServerCapabilities;
  /** Synchronous workflow-task routes for steps history has not recorded yet. */
  routes?: WorkflowTaskRoutes;
  /** Converts a recorded result payload into the value workflow code sees. */
  decodePayload?: (payload: unknown) => unknown;
  /** Aborting this signal (worker shutdown, cache eviction) disposes the run. */
  signal?: AbortSignal;
  scheduler?: MacrotaskScheduler;
  /** Testing seam; see ChaosOptions. */
  chaos?: ChaosOptions;
}

export interface NondeterminismReport {
  at_sequence: number | null;
  recorded_event_type: string;
  message: string;
  cause?: Refusal;
}

/** What one workflow task produced. `steps` are the new steps to send, in order. */
export type ActivationResult =
  | { outcome: 'open'; steps: Step[] }
  | { outcome: 'completed'; steps: Step[]; result: unknown }
  | { outcome: 'failed'; steps: Step[]; failure: { message: string; type: string } }
  | { outcome: 'refused'; steps: []; refusal: Refusal }
  | { outcome: 'nondeterminism'; steps: []; nondeterminism: NondeterminismReport };

/** A selection's settled value. */
export interface SelectionResult<T = unknown> {
  /** The key of the member that won. */
  readonly key: string;
  readonly value: T;
  /** Cancels every open losing member. Resolves once the cancellations are decided. */
  cancelLosers(): DurablePromise<void>;
}

export interface AllOptions {
  /** `cancel_remaining` asks the Server to cancel the open siblings when a member fails. */
  onFailure?: 'propagate' | 'cancel_remaining';
}

export interface CancellationScopeOptions {
  /** A shielded scope is not cancelled when its parent is. */
  shieldParent?: boolean;
}

/** A combinator member: a durable promise from the same context, or a member branch. */
export type Member = DurablePromise<unknown> | ((member: MemberContext) => PromiseLike<unknown> | unknown);

type MemberValue<M> = M extends DurablePromise<infer T>
  ? T
  : M extends (member: MemberContext) => infer R
    ? Awaited<R>
    : never;

type SelectionMembers = Readonly<Record<string, Member>> | ReadonlyArray<readonly [string, Member]>;

type SelectionValue<M> = M extends ReadonlyArray<readonly [string, infer V]>
  ? MemberValue<V>
  : M extends Readonly<Record<string, infer V>>
    ? MemberValue<V>
    : never;

function defaultScheduler(): MacrotaskScheduler {
  const host = globalThis as { setImmediate?: (callback: () => void) => unknown };
  if (typeof host.setImmediate === 'function') {
    const setImmediate = host.setImmediate;
    return (callback) => {
      setImmediate(callback);
    };
  }
  return (callback) => {
    setTimeout(callback, 0);
  };
}

type SignalCleanup = { signal: AbortSignal; listener: () => void };

// Removes the abort listener of a run that was dropped without dispose(). The
// held value references the run only through a WeakRef.
const signalCleanup =
  typeof FinalizationRegistry === 'function'
    ? new FinalizationRegistry<SignalCleanup>(({ signal, listener }) => {
        signal.removeEventListener('abort', listener);
      })
    : null;

function describe(value: unknown): string {
  if (value === null) {
    return 'null';
  }
  if (typeof value === 'object' && typeof (value as { then?: unknown }).then === 'function') {
    return 'a native promise or another thenable';
  }
  return typeof value;
}

function deepEqual(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) {
    return true;
  }
  if (typeof left !== 'object' || typeof right !== 'object' || left === null || right === null) {
    return false;
  }
  if (Array.isArray(left) !== Array.isArray(right)) {
    return false;
  }
  const leftKeys = Object.keys(left);
  const rightKeys = Object.keys(right);
  if (leftKeys.length !== rightKeys.length) {
    return false;
  }
  for (const key of leftKeys) {
    if (!Object.hasOwn(right, key)) {
      return false;
    }
    if (!deepEqual((left as Record<string, unknown>)[key], (right as Record<string, unknown>)[key])) {
      return false;
    }
  }
  return true;
}

function text(value: unknown): string | null {
  return typeof value === 'string' && value !== '' ? value : null;
}

/** The failure an `ActivityFailed` or `ActivityTimedOut` event records. */
function recordedActivityFailure(eventType: string, payload: Record<string, unknown>, activityType: string): ActivityFailure {
  const nested = [payload['failure'], payload['exception'], (payload['activity'] as Record<string, unknown> | undefined)?.['exception']].find(
    (candidate): candidate is Record<string, unknown> => candidate !== null && typeof candidate === 'object' && !Array.isArray(candidate),
  );
  const source = nested ?? {};
  const timeoutKind = text(payload['timeout_kind']) ?? text(payload['timeout_type']);
  const message =
    text(source['message']) ??
    text(payload['message']) ??
    (eventType === 'ActivityTimedOut' ? `activity ${activityType} timed out${timeoutKind === null ? '' : ` (${timeoutKind})`}` : `activity ${activityType} failed`);
  const failureType =
    text(source['type']) ?? text(source['exception_type']) ?? text(source['class']) ?? text(payload['exception_type']) ?? text(payload['exception_class']) ??
    (eventType === 'ActivityTimedOut' ? 'ActivityTimedOut' : null);
  const nonRetryable = source['non_retryable'] === true || payload['non_retryable'] === true;
  return new ActivityFailure(message, activityType, { failureType, nonRetryable, timeoutKind });
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** The state of one workflow run as a worker replays it. Not exported from the package. */
class RunCore {
  readonly #options: WorkflowRunOptions;
  readonly #pairs: ReadonlySet<string>;
  readonly #scheduler: MacrotaskScheduler;
  #definition: WorkflowDefinition<readonly unknown[], unknown> | null;
  #history: HistoryEvent[] = [];
  #cursor = 0;
  #startIndex = 0;
  #seq = 0;
  #slots: Slot[] = [];
  #ops = new Map<number, OpState>();
  #opsByPromise = new WeakMap<DurablePromise<unknown>, OpState>();
  #selections = new Map<string, CombinatorState>();
  #waitables = new Set<Waitable>();
  #scopes: ScopeState[] = [];
  #promises = new Set<DurablePromise<unknown>>();
  #outbox: OutboxEntry[] = [];
  #activation = 0;
  #active = false;
  #started = false;
  #completion: { kind: 'completed'; result: unknown } | { kind: 'failed'; error: unknown } | null = null;
  #closed = false;
  #disposed = false;
  #refusal: WorkflowShapeError | null = null;
  #nondeterminism: NondeterminismError | null = null;
  #signalCleanup: SignalCleanup | null = null;
  readonly rootScope: ScopeState;

  constructor(definition: WorkflowDefinition<readonly unknown[], unknown>, options: WorkflowRunOptions) {
    if (definition === null || typeof definition !== 'object' || definition.kind !== 'workflow') {
      throw new TypeError('WorkflowRun needs a definition from defineWorkflow(name, run)');
    }
    this.#definition = definition;
    this.#options = options;
    this.#pairs = admittedSelectionPairs(options.capabilities ?? {});
    this.#scheduler = options.scheduler ?? defaultScheduler();
    this.rootScope = this.#newScope(null, false);
    this.rootScope.id = 'root';
    const signal = options.signal;
    if (signal !== undefined) {
      if (signal.aborted) {
        this.dispose();
      } else {
        const self = new WeakRef(this);
        const listener = () => {
          self.deref()?.dispose();
        };
        signal.addEventListener('abort', listener, { once: true });
        this.#signalCleanup = { signal, listener };
        signalCleanup?.register(this, this.#signalCleanup, this);
      }
    }
  }

  get disposed(): boolean {
    return this.#disposed;
  }

  get closed(): boolean {
    return this.#closed;
  }

  /** Disposed, refused or nondeterministic: workflow code's durable calls become inert. */
  get halted(): boolean {
    return this.#disposed || this.#poisoned();
  }

  /** A durable promise that never settles, for a call the run will not send. */
  inert<T>(): DurablePromise<T> {
    const promise = new DurablePromise<T>();
    return this.#disposed ? promise : this.#track(promise);
  }

  inertSelection<T>(): SelectionHandle<T> {
    const handle = new SelectionHandle<T>(() => this.inert<void>());
    return this.#disposed ? handle : this.#track(handle);
  }

  // ---------------------------------------------------------------- activation

  async activate(events: readonly HistoryEvent[]): Promise<ActivationResult> {
    if (this.#disposed) {
      throw new Error('the workflow run was disposed');
    }
    if (this.#active) {
      throw new Error('a workflow task is already being processed for this run');
    }
    if (this.#closed) {
      throw new Error('the workflow run is closed');
    }
    if (this.#poisoned()) {
      return this.#result();
    }
    this.#ingest(events);
    this.#activation++;
    this.#active = true;
    try {
      if (!this.#started) {
        this.#started = true;
        this.#cursor = this.#startIndex + 1;
        this.#start();
        await this.#settleTurn();
      }
      for (;;) {
        if (this.#poisoned() || this.#disposed) {
          break;
        }
        this.#acknowledge();
        if (this.#poisoned()) {
          break;
        }
        if (this.#outbox.length === 0 && (await this.#deliverCancellation())) {
          await this.#settleTurn();
          continue;
        }
        if (this.#poisoned() || this.#cursor >= this.#history.length) {
          break;
        }
        const event = this.#history[this.#cursor] as HistoryEvent;
        if (RECORD_EVENTS.has(event.event_type)) {
          this.#nondeterministic(
            `history records ${event.event_type} at sequence ${String(event.payload['sequence'] ?? 'none')}, which this workflow did not produce`,
            typeof event.payload['sequence'] === 'number' ? event.payload['sequence'] : null,
            event.event_type,
          );
          break;
        }
        this.#cursor++;
        await this.#chaosHops();
        this.#apply(event);
        await this.#settleTurn();
      }
    } catch (error) {
      if (error instanceof WorkflowShapeError) {
        this.#refuse(error);
      } else {
        // An engine or payload-decoding error fails the task. The run may
        // have applied part of the history, so it is never reused: the next
        // task replays cold.
        this.#active = false;
        this.dispose();
        throw error;
      }
    } finally {
      this.#active = false;
    }
    if (this.#disposed) {
      throw new Error('the workflow run was disposed during the task');
    }
    return this.#result();
  }

  dispose(): void {
    if (this.#disposed) {
      return;
    }
    this.#disposed = true;
    if (this.#signalCleanup !== null) {
      this.#signalCleanup.signal.removeEventListener('abort', this.#signalCleanup.listener);
      signalCleanup?.unregister(this);
      this.#signalCleanup = null;
    }
    for (const promise of this.#promises) {
      abandon(promise);
    }
    this.#promises.clear();
    this.#slots = [];
    this.#ops.clear();
    this.#selections.clear();
    this.#waitables.clear();
    this.#scopes = [];
    this.#outbox = [];
    this.#history = [];
    this.#definition = null;
  }

  #ingest(events: readonly HistoryEvent[]): void {
    if (!Array.isArray(events) || events.length < this.#history.length) {
      throw new Error('a workflow task must carry the run history from its first event');
    }
    events.forEach((event, index) => {
      if (event === null || typeof event !== 'object' || event.sequence !== index + 1 || typeof event.event_type !== 'string') {
        throw new Error(`history event ${index + 1} is malformed or out of order`);
      }
      const known = this.#history[index];
      if (known !== undefined && known.event_type !== event.event_type) {
        throw new Error(`history event ${index + 1} changed from ${known.event_type} to ${event.event_type}`);
      }
    });
    const start = events.findIndex((event) => event.event_type === 'WorkflowStarted');
    if (start < 0 || events.slice(0, start).some((event) => !START_PREFIX_EVENTS.has(event.event_type))) {
      throw new Error('history must start with WorkflowStarted, after at most its StartAccepted record');
    }
    this.#startIndex = start;
    for (let index = this.#history.length; index < events.length; index++) {
      this.#history.push(events[index] as HistoryEvent);
    }
  }

  #start(): void {
    const definition = this.#definition as WorkflowDefinition<readonly unknown[], unknown>;
    const ctx = new WorkflowContext(this, this.rootScope);
    let promise: Promise<unknown>;
    try {
      promise = Promise.resolve(definition.run(ctx, ...(this.#options.input ?? [])));
    } catch (error) {
      promise = Promise.reject(error);
    }
    promise.then(
      (result) => this.#finish({ kind: 'completed', result: result === undefined ? null : result }),
      (error: unknown) => this.#finish({ kind: 'failed', error }),
    );
  }

  #finish(completion: { kind: 'completed'; result: unknown } | { kind: 'failed'; error: unknown }): void {
    if (this.#disposed || this.#poisoned() || this.#completion !== null) {
      return;
    }
    if (completion.kind === 'failed' && completion.error instanceof WorkflowShapeError) {
      this.#refuse(completion.error);
      return;
    }
    if (!this.#active) {
      this.#refuse(
        new WorkflowShapeError(
          'operation_outside_activation',
          'the workflow function settled while no workflow task was running; workflow code awaited something outside history',
        ),
      );
      return;
    }
    this.#completion = completion;
    this.#slots.push(
      completion.kind === 'completed' ? { type: 'complete', result: completion.result } : { type: 'fail', error: completion.error },
    );
  }

  async #settleTurn(): Promise<void> {
    await this.#drain();
    await this.#commit();
  }

  async #drain(): Promise<void> {
    const chaos = this.#options.chaos;
    const turns = chaos === undefined ? 1 : 1 + Math.floor(chaos.random() * 3);
    for (let turn = 0; turn < turns; turn++) {
      if (chaos !== undefined) {
        this.#noise(chaos);
      }
      await new Promise<void>((resolve) => {
        this.#scheduler(resolve);
      });
    }
  }

  #noise(chaos: ChaosOptions): void {
    const chains = Math.floor(chaos.random() * 4);
    for (let chain = 0; chain < chains; chain++) {
      let depth = Math.floor(chaos.random() * 25);
      const step = (): void => {
        if (depth-- > 0) {
          queueMicrotask(step);
        }
      };
      queueMicrotask(step);
    }
  }

  async #chaosHops(): Promise<void> {
    const chaos = this.#options.chaos;
    if (chaos === undefined) {
      return;
    }
    const hops = Math.floor(chaos.random() * 6);
    for (let hop = 0; hop < hops; hop++) {
      await null;
    }
  }

  // ------------------------------------------------------------------ intents

  #assertCanSchedule(): void {
    if (this.#disposed) {
      throw new Error('the workflow run was disposed');
    }
    if (this.#refusal !== null) {
      throw this.#refusal;
    }
    if (!this.#active) {
      throw this.#poison(
        new WorkflowShapeError(
          'operation_outside_activation',
          'a durable call was made while no workflow task was running; workflow code awaited something outside history',
        ),
      );
    }
    if (this.#completion !== null) {
      throw this.#poison(
        new WorkflowShapeError('operation_after_completion', 'a durable call was made after the workflow returned'),
      );
    }
  }

  #track<P extends DurablePromise<unknown>>(promise: P): P {
    this.#promises.add(promise);
    return promise;
  }

  #delivered(scope: ScopeState): boolean {
    for (let current: ScopeState | null = scope; current !== null; current = current.shieldParent ? null : current.parent) {
      if (current.delivered) {
        return true;
      }
    }
    return false;
  }

  createOp(
    scope: ScopeState,
    member: { combinator: CombinatorState; member: MemberState } | null,
    kind: OpKind,
    fields: Record<string, unknown>,
    label: string,
  ): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const promise = this.#track(new DurablePromise<unknown>());
    if (this.#delivered(scope)) {
      settle(promise, false, new CancelledError(`${label} was not started: its cancellation scope was cancelled`, scope.id, scope.reason));
      return promise;
    }
    const op: OpState = {
      kind,
      promise,
      scope,
      fields,
      label,
      seq: null,
      frame: null,
      role: 'standalone',
      identity: null,
      cancelRequested: false,
    };
    this.#opsByPromise.set(promise, op);
    scope.ops.add(op);
    if (member !== null) {
      if (member.member.op !== null) {
        throw this.#poison(
          new WorkflowShapeError(
            'group_member_extra_call',
            `${member.combinator.label} member ${member.member.index} made a second durable call (${label}); a member branch makes exactly one`,
          ),
        );
      }
      op.role = 'member';
      member.member.op = op;
      listen(promise, (fulfilled, value) => this.#memberSettled(member.combinator, member.member, fulfilled, value));
    } else {
      this.#slots.push({ type: 'op', op });
      this.#waitables.add(op);
    }
    return promise;
  }

  createGroup(scope: ScopeState, members: readonly unknown[], policy: GroupPolicy): DurablePromise<unknown> {
    this.#assertCanSchedule();
    if (!Array.isArray(members)) {
      throw new TypeError('ctx.all() and ctx.allSettled() take an array of members');
    }
    const handle = this.#track(new DurablePromise<unknown>());
    if (members.length === 0) {
      settle(handle, true, []);
      return handle;
    }
    if (members.length > MAX_GROUP_SIZE) {
      throw this.#poison(
        new WorkflowShapeError('unsupported_group_member', `a group has at most ${MAX_GROUP_SIZE} members`),
      );
    }
    const combinator: CombinatorState = {
      type: 'group',
      policy,
      mode: null,
      scope,
      members: [],
      handle,
      label: policy === 'settle' ? 'ctx.allSettled()' : 'ctx.all()',
      base: null,
      id: null,
      winner: null,
      done: false,
    };
    this.#slots.push({ type: 'combinator', combinator });
    scope.combinators.add(combinator);
    this.#waitables.add({ promise: combinator.handle, label: combinator.label });
    members.forEach((member, index) => {
      this.#attachMember(combinator, index, null, member);
    });
    return handle;
  }

  createSelection(scope: ScopeState, members: SelectionMembers, mode: SelectionMode): SelectionHandle<unknown> {
    this.#assertCanSchedule();
    const entries: Array<readonly [string, unknown]> = Array.isArray(members)
      ? (members as ReadonlyArray<readonly [string, unknown]>).slice()
      : Object.entries(members as Record<string, unknown>);
    const label = mode === 'race' ? 'ctx.race()' : 'ctx.any()';
    if (entries.length !== 2) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_selection_shape',
          `${label} takes exactly two members; Native selections have two`,
          'selection_member_pairs',
        ),
      );
    }
    const [first, second] = entries as [readonly [string, unknown], readonly [string, unknown]];
    for (const [key] of entries) {
      if (typeof key !== 'string' || key.length === 0) {
        throw new TypeError(`${label} member keys must be non-empty strings`);
      }
    }
    if (first[0] === second[0]) {
      throw new TypeError(`${label} member keys must differ`);
    }
    const combinator: CombinatorState = {
      type: 'selection',
      policy: null,
      mode,
      scope,
      members: [],
      handle: undefined as unknown as DurablePromise<unknown>,
      label,
      base: null,
      id: null,
      winner: null,
      done: false,
    };
    const handle = this.#track(
      new SelectionHandle<unknown>(() => guarded(this, () => this.cancelLosers(combinator), () => this.inert<void>())),
    );
    (combinator as { handle: DurablePromise<unknown> }).handle = handle;
    this.#slots.push({ type: 'combinator', combinator });
    scope.combinators.add(combinator);
    this.#waitables.add({ promise: combinator.handle, label: combinator.label });
    entries.forEach(([key, member], index) => {
      this.#attachMember(combinator, index, key, member);
    });
    if (combinator.members.every((member) => member.op !== null)) {
      this.#checkPair(combinator);
    }
    return handle;
  }

  #attachMember(combinator: CombinatorState, index: number, key: string | null, member: unknown): void {
    const state: MemberState = { index, key, op: null, settled: false, fulfilled: false, value: undefined };
    combinator.members.push(state);
    if (member instanceof DurablePromise) {
      const op = this.#opsByPromise.get(member as DurablePromise<unknown>);
      if (op === undefined) {
        throw this.#poison(
          new WorkflowShapeError(
            'unsupported_group_member',
            `${combinator.label} member ${index} is not an activity or timer of this run; nested combinators and scopes are not members`,
          ),
        );
      }
      if (op.role !== 'standalone' || op.seq !== null || inspect(op.promise).settled) {
        throw this.#poison(
          new WorkflowShapeError(
            'group_member_already_started',
            `${combinator.label} member ${index} (${op.label}) was already sent, settled or claimed; create members in the activation that calls the combinator`,
          ),
        );
      }
      if (op.scope !== combinator.scope) {
        throw this.#poison(
          new WorkflowShapeError(
            'group_member_scope_mismatch',
            `${combinator.label} member ${index} (${op.label}) belongs to another cancellation scope`,
          ),
        );
      }
      const slot = this.#slots.findIndex((candidate) => candidate.type === 'op' && candidate.op === op);
      if (slot >= 0) {
        this.#slots.splice(slot, 1);
      }
      this.#waitables.delete(op);
      op.role = 'member';
      state.op = op;
      listen(op.promise, (fulfilled, value) => this.#memberSettled(combinator, state, fulfilled, value));
      return;
    }
    if (typeof member === 'function') {
      const context = new MemberContext(this, combinator.scope, combinator, state);
      let result: unknown;
      try {
        result = (member as (member: MemberContext) => unknown)(context);
      } catch (error) {
        result = Promise.reject(error);
      }
      Promise.resolve(result).then(
        (value) => this.#memberSettled(combinator, state, true, value),
        (error: unknown) => this.#memberSettled(combinator, state, false, error),
      );
      return;
    }
    if (member !== null && typeof member === 'object' && typeof (member as { then?: unknown }).then === 'function') {
      // The SDK will never await a refused thenable member, so it observes
      // the member's rejection rather than let it go unhandled.
      Promise.resolve(member).catch(() => undefined);
    }
    throw this.#poison(
      new WorkflowShapeError(
        'unsupported_group_member',
        `${combinator.label} member ${index} is ${describe(member)}; pass a durable promise from this context or a member branch (m) => ...`,
      ),
    );
  }

  #checkPair(combinator: CombinatorState): void {
    const [first, second] = combinator.members.map((member) => (member.op as OpState).kind);
    if (!this.#pairs.has(`${String(first)}+${String(second)}`)) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_selection_shape',
          `${combinator.label} of a ${String(first)} and a ${String(second)} is not in server_capabilities.selection_member_pairs; Native would refuse it, and ungrouped commands would not record which member won`,
          'selection_member_pairs',
        ),
      );
    }
  }

  cancelLosers(combinator: CombinatorState): DurablePromise<void> {
    this.#assertCanSchedule();
    if (combinator.winner === null) {
      throw new TypeError(`${combinator.label}.cancelLosers() needs a resolved selection`);
    }
    for (const member of combinator.members) {
      const op = member.op;
      if (member.index === combinator.winner || op === null || op.cancelRequested || inspect(op.promise).settled) {
        continue;
      }
      op.cancelRequested = true;
      this.#slots.push({ type: 'cancel-selection', combinator, member });
    }
    const done = this.#track(new DurablePromise<void>());
    settle(done as DurablePromise<unknown>, true, undefined);
    return done;
  }

  createScope<T>(
    parent: ScopeState,
    body: (scope: ScopeContext) => PromiseLike<T> | T,
    options: CancellationScopeOptions,
  ): DurablePromise<T> {
    this.#assertCanSchedule();
    if (typeof body !== 'function') {
      throw new TypeError('ctx.cancellationScope() takes an async function');
    }
    if (this.#options.capabilities?.cancellation_scopes?.supported !== true) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_capability',
          'the Server does not advertise cancellation_scopes (worker protocol 1.20)',
          'cancellation_scopes',
        ),
      );
    }
    const handle = this.#track(new DurablePromise<T>());
    if (this.#delivered(parent)) {
      settle(handle as DurablePromise<unknown>, false, new CancelledError('the parent cancellation scope was cancelled', parent.id, parent.reason));
      return handle;
    }
    const scope = this.#newScope(parent, options.shieldParent === true);
    this.#slots.push({ type: 'scope', scope });
    const context = new ScopeContext(this, scope);
    let result: unknown;
    try {
      result = body(context);
    } catch (error) {
      result = Promise.reject(error);
    }
    Promise.resolve(result).then(
      (value) => {
        settle(handle as DurablePromise<unknown>, true, value);
      },
      (error: unknown) => {
        settle(handle as DurablePromise<unknown>, false, error);
      },
    );
    return handle;
  }

  #newScope(parent: ScopeState | null, shieldParent: boolean): ScopeState {
    const scope: ScopeState = {
      root: parent === null,
      parent,
      shieldParent,
      controller: new AbortController(),
      ops: new Set(),
      combinators: new Set(),
      children: new Set(),
      id: null,
      seq: null,
      requested: false,
      reason: null,
      requestId: null,
      accepted: false,
      delivered: false,
    };
    if (parent !== null) {
      parent.children.add(scope);
      this.#scopes.push(scope);
    }
    return scope;
  }

  requestCancellation(scope: ScopeState, reason: string | undefined): void {
    this.#assertCanSchedule();
    if (scope.root) {
      throw new TypeError('the root scope is cancelled by cancelling the workflow run');
    }
    if (reason !== undefined && (typeof reason !== 'string' || reason.length > MAX_SCOPE_REASON_LENGTH)) {
      throw new TypeError(`a scope cancellation reason is a string of at most ${MAX_SCOPE_REASON_LENGTH} characters`);
    }
    if (scope.requested) {
      return;
    }
    scope.requested = true;
    scope.reason = reason ?? null;
    this.#slots.push({ type: 'request-cancel', scope });
  }

  refuseOperation(message: string): never {
    this.#assertCanSchedule();
    throw this.#poison(new WorkflowShapeError('unsupported_operation', message));
  }

  // ----------------------------------------------------------- settlement

  #memberSettled(combinator: CombinatorState, member: MemberState, fulfilled: boolean, value: unknown): void {
    if (this.#disposed || combinator.done || member.settled) {
      return;
    }
    member.settled = true;
    member.fulfilled = fulfilled;
    member.value = value;
    if (member.op === null) {
      // The branch settled before its durable call; the commit refuses the combinator.
      return;
    }
    if (combinator.type === 'selection') {
      this.#finishSelection(combinator);
      return;
    }
    if (combinator.policy !== 'settle' && !fulfilled) {
      combinator.done = true;
      settle(combinator.handle, false, value);
      return;
    }
    if (combinator.members.every((candidate) => candidate.settled)) {
      combinator.done = true;
      settle(
        combinator.handle,
        true,
        combinator.policy === 'settle'
          ? combinator.members.map((candidate) =>
              candidate.fulfilled
                ? { status: 'fulfilled', value: candidate.value }
                : { status: 'rejected', reason: candidate.value },
            )
          : combinator.members.map((candidate) => candidate.value),
      );
    }
  }

  #selectionResult(combinator: CombinatorState, member: MemberState): SelectionResult {
    return Object.freeze({
      key: member.key as string,
      value: member.value,
      cancelLosers: () => guarded(this, () => this.cancelLosers(combinator), () => this.inert<void>()),
    });
  }

  #finishSelection(combinator: CombinatorState): void {
    if (combinator.done || combinator.winner === null) {
      return;
    }
    const winner = combinator.members[combinator.winner] as MemberState;
    if (!winner.settled) {
      return;
    }
    if (winner.fulfilled) {
      combinator.done = true;
      settle(combinator.handle, true, this.#selectionResult(combinator, winner));
      return;
    }
    if (combinator.mode === 'race') {
      combinator.done = true;
      settle(combinator.handle, false, winner.value);
      return;
    }
    // Native has no first-success selection: any() awaits the remaining member.
    const remaining = combinator.members[1 - combinator.winner] as MemberState;
    if (!remaining.settled) {
      return;
    }
    combinator.done = true;
    if (remaining.fulfilled) {
      settle(combinator.handle, true, this.#selectionResult(combinator, remaining));
    } else {
      settle(
        combinator.handle,
        false,
        new AggregateError(
          combinator.members.map((member) => member.value),
          `every member of ${combinator.label} failed`,
        ),
      );
    }
  }

  #apply(event: HistoryEvent): void {
    const type = event.event_type;
    if (INFORMATION_EVENTS.has(type)) {
      return;
    }
    if (!WAKE_EVENTS.has(type)) {
      throw this.#poison(
        new WorkflowShapeError('unsupported_history_event', `history event ${type} is not supported by this SDK`),
      );
    }
    const payload = event.payload;
    if (type === 'SelectionResolved') {
      const combinator = this.#selections.get(String(payload['selection_group_id']));
      const index = payload['member_index'];
      if (combinator === undefined || typeof index !== 'number' || combinator.members[index]?.key !== payload['member_key']) {
        this.#nondeterministic(
          `SelectionResolved names ${String(payload['selection_group_id'])} member ${String(payload['member_key'])}, which this workflow did not select`,
          null,
          type,
        );
        return;
      }
      combinator.winner = index;
      this.#finishSelection(combinator);
      return;
    }
    const sequence = payload['sequence'];
    const op = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    const kind: OpKind = type.startsWith('Activity') ? 'activity' : 'timer';
    if (op === undefined || op.kind !== kind) {
      this.#nondeterministic(`${type} settles sequence ${String(sequence)}, which this workflow did not schedule as a ${kind}`, typeof sequence === 'number' ? sequence : null, type);
      return;
    }
    switch (type) {
      case 'ActivityCompleted': {
        settle(op.promise, true, this.#recordedValue(payload['result']));
        break;
      }
      case 'ActivityFailed':
      case 'ActivityTimedOut':
        settle(op.promise, false, recordedActivityFailure(type, payload, String(op.fields['activity_type'])));
        break;
      case 'TimerFired':
        settle(op.promise, true, undefined);
        break;
      default:
        settle(op.promise, false, new CancelledError(`${op.label} was cancelled`, op.scope.id, op.scope.reason));
        break;
    }
  }

  // ------------------------------------------------------------- commit

  #checkWaits(): void {
    const waiting: string[] = [];
    for (const waitable of this.#waitables) {
      if (inspect(waitable.promise).settled) {
        this.#waitables.delete(waitable);
      } else if (consumed(waitable.promise)) {
        waiting.push(waitable.label);
      }
    }
    if (waiting.length > 1) {
      throw this.#poison(
        new WorkflowShapeError(
          'ungrouped_concurrent_await',
          `workflow code is waiting on ${waiting.join(' and ')} at once outside an SDK combinator; native Promise.all, race, any and allSettled cannot record an all-group or selection. Use ctx.all, ctx.allSettled, ctx.race or ctx.any`,
        ),
      );
    }
  }

  async #commit(): Promise<void> {
    if (this.#poisoned() || this.#disposed) {
      this.#slots = [];
      return;
    }
    try {
      this.#checkWaits();
      for (const slot of this.#slots) {
        if (slot.type !== 'combinator') {
          continue;
        }
        for (const member of slot.combinator.members) {
          if (member.op === null) {
            throw this.#poison(
              new WorkflowShapeError(
                'group_member_not_ready',
                `${slot.combinator.label} member ${member.index} did not reach its durable call before the workflow went quiet${member.settled ? ` (it settled first: ${errorMessage(member.value)})` : ''}; every member branch must make its one activity or timer call through its member context without awaiting history`,
              ),
            );
          }
        }
        if (slot.combinator.type === 'selection') {
          this.#checkPair(slot.combinator);
        }
      }
    } catch (error) {
      this.#slots = [];
      if (error instanceof WorkflowShapeError) {
        this.#refuse(error);
        return;
      }
      throw error;
    }
    const slots = this.#slots;
    this.#slots = [];
    for (const slot of slots) {
      switch (slot.type) {
        case 'op':
          this.#commitOp(slot.op, ++this.#seq);
          break;
        case 'combinator':
          this.#commitCombinator(slot.combinator);
          break;
        case 'scope':
          await this.#commitScope(slot.scope);
          break;
        case 'request-cancel':
          this.#commitRequest(slot.scope);
          break;
        case 'cancel-selection':
          this.#commitCancelSelection(slot.combinator, slot.member);
          break;
        case 'complete':
          this.#push(
            { kind: 'command', sequence: null, command: { type: 'complete_workflow', result: slot.result } },
            null,
            (event) =>
              event.event_type === 'WorkflowCompleted' && deepEqual(this.#recordedValue(event.payload['output']), slot.result)
                ? null
                : `the workflow completed with a different result than history records`,
            () => {
              this.#closed = true;
            },
          );
          break;
        case 'fail': {
          const message = errorMessage(slot.error);
          const type = slot.error instanceof Error ? slot.error.name : 'Error';
          const command: Command = { type: 'fail_workflow', message, exception_type: type };
          if (slot.error instanceof ApplicationFailure) {
            command['exception_type'] = slot.error.type;
            command['non_retryable'] = slot.error.nonRetryable;
            if (slot.error.details !== undefined) {
              command['details'] = slot.error.details;
            }
          }
          this.#push(
            { kind: 'command', sequence: null, command },
            null,
            (event) => (event.event_type === 'WorkflowFailed' ? null : 'the workflow failed where history records otherwise'),
            () => {
              this.#closed = true;
            },
          );
          break;
        }
      }
    }
  }

  #recordedValue(payload: unknown): unknown {
    const decode = this.#options.decodePayload;
    return decode === undefined ? payload : decode(payload);
  }

  #scopeField(scope: ScopeState): Record<string, unknown> {
    return scope.root ? {} : { cancellation_scope_id: scope.id };
  }

  #recordedScopeId(payload: Record<string, unknown>): unknown {
    const activity = payload['activity'];
    if (activity !== null && typeof activity === 'object' && 'cancellation_scope_id' in activity) {
      return (activity as Record<string, unknown>)['cancellation_scope_id'];
    }
    return payload['cancellation_scope_id'] ?? null;
  }

  #commitOp(op: OpState, sequence: number): void {
    op.seq = sequence;
    this.#ops.set(sequence, op);
    const scopeId = op.scope.root ? null : op.scope.id;
    const command: Command =
      op.kind === 'activity'
        ? { type: 'schedule_activity', ...op.fields, ...this.#scopeField(op.scope), ...(op.frame ?? {}) }
        : { type: 'start_timer', ...op.fields, ...this.#scopeField(op.scope), ...(op.frame ?? {}) };
    const eventType = op.kind === 'activity' ? 'ActivityScheduled' : 'TimerScheduled';
    this.#push({ kind: 'command', sequence, command }, sequence, (event) => {
      const payload = event.payload;
      if (event.event_type !== eventType || payload['sequence'] !== sequence) {
        return `the workflow scheduled ${op.label} at sequence ${sequence}, where history records ${event.event_type}`;
      }
      if (op.kind === 'activity' && payload['activity_type'] !== op.fields['activity_type']) {
        return `the workflow scheduled ${op.label}, where history records activity ${String(payload['activity_type'])}`;
      }
      if (op.kind === 'timer' && payload['delay_seconds'] !== op.fields['delay_seconds']) {
        return `the workflow started ${op.label}, where history records a ${String(payload['delay_seconds'])}-second timer`;
      }
      if ((this.#recordedScopeId(payload) ?? null) !== scopeId) {
        return `${op.label} at sequence ${sequence} belongs to another cancellation scope than history records`;
      }
      for (const field of FRAME_FIELDS) {
        const authored = op.frame?.[field];
        if (!deepEqual(authored, payload[field])) {
          return `${op.label} at sequence ${sequence} has ${field} ${JSON.stringify(authored)}, where history records ${JSON.stringify(payload[field])}`;
        }
      }
      return null;
    }, (event) => {
      const identity = op.kind === 'activity' ? event.payload['activity_execution_id'] : event.payload['timer_id'];
      op.identity = typeof identity === 'string' ? identity : null;
    });
  }

  #commitCombinator(combinator: CombinatorState): void {
    const base = this.#seq + 1;
    const size = combinator.members.length;
    combinator.base = base;
    const ops = combinator.members.map((member) => member.op as OpState);
    if (combinator.type === 'group') {
      const kinds = new Set(ops.map((op) => op.kind));
      const kind = kinds.size === 1 ? (ops[0] as OpState).kind : 'mixed';
      combinator.id = `${groupPrefix(kind)}:${base}:${size}`;
      ops.forEach((op, index) => {
        const frame: Record<string, unknown> = {
          parallel_group_id: combinator.id,
          parallel_group_kind: kind,
          parallel_group_base_sequence: base,
          parallel_group_size: size,
          parallel_group_index: index,
          parallel_group_policy: combinator.policy,
        };
        op.frame = { ...frame, parallel_group_path: [frame] };
      });
    } else {
      const kind = selectionKind((ops[0] as OpState).kind, (ops[1] as OpState).kind);
      combinator.id = `select-calls:${base}:${size}`;
      this.#selections.set(combinator.id, combinator);
      ops.forEach((op, index) => {
        const frame: Record<string, unknown> = {
          parallel_group_id: combinator.id,
          parallel_group_kind: kind,
          parallel_group_mode: 'select',
          parallel_group_base_sequence: base,
          parallel_group_size: size,
          parallel_group_index: index,
          selection_member_key: combinator.members[index]?.key,
          selection_member_index: index,
          selection_member_base_sequence: base + index,
          selection_member_size: 1,
          selection_member_kind: op.kind,
        };
        op.frame = { ...frame, parallel_group_path: [frame] };
      });
    }
    ops.forEach((op, index) => {
      this.#commitOp(op, base + index);
    });
    this.#seq = base + size - 1;
  }

  #lookahead(eventType: string, matches: (payload: Record<string, unknown>) => boolean): HistoryEvent | undefined {
    for (let index = this.#cursor; index < this.#history.length; index++) {
      const event = this.#history[index] as HistoryEvent;
      if (event.event_type === eventType && matches(event.payload)) {
        return event;
      }
    }
    return undefined;
  }

  async #commitScope(scope: ScopeState): Promise<void> {
    const sequence = ++this.#seq;
    scope.seq = sequence;
    const parent = scope.parent as ScopeState;
    const parentId = parent.root ? 'root' : (parent.id as string);
    const recorded = this.#lookahead('CancellationScopeOpened', (payload) => payload['sequence'] === sequence);
    if (recorded !== undefined) {
      scope.id = String(recorded.payload['scope_id']);
    } else {
      const routes = this.#options.routes;
      if (routes === undefined) {
        throw new Error('opening a cancellation scope needs workflow-task routes');
      }
      const opened = await routes.openScope({ sequence, parent_scope_id: parentId, shield_parent: scope.shieldParent });
      scope.id = opened.scope_id;
    }
    const scopeId = scope.id;
    this.#push(
      {
        kind: 'route',
        route: 'cancellation-scopes/open',
        sequence,
        scope_id: scopeId,
        parent_scope_id: parentId,
        shield_parent: scope.shieldParent,
      },
      sequence,
      (event) =>
        event.event_type === 'CancellationScopeOpened' &&
        event.payload['sequence'] === sequence &&
        event.payload['scope_id'] === scopeId &&
        event.payload['parent_scope_id'] === parentId &&
        event.payload['shield_parent'] === scope.shieldParent
          ? null
          : `the workflow opened a cancellation scope at sequence ${sequence}, where history records ${event.event_type}`,
    );
  }

  #commitRequest(scope: ScopeState): void {
    const sequence = ++this.#seq;
    const command: Command = { type: 'request_scope_cancellation', scope_id: scope.id };
    if (scope.reason !== null) {
      command['reason'] = scope.reason;
    }
    this.#push(
      { kind: 'command', sequence, command },
      sequence,
      (event) =>
        event.event_type === 'ScopeCancellationRequested' &&
        event.payload['sequence'] === sequence &&
        event.payload['scope_id'] === scope.id
          ? null
          : `the workflow requested cancellation of scope ${String(scope.id)} at sequence ${sequence}, where history records ${event.event_type}`,
      (event) => {
        const outcome = event.payload['request_outcome'];
        if (outcome === 'accepted' || outcome === 'existing') {
          scope.accepted = true;
          scope.requestId = typeof event.payload['request_id'] === 'string' ? event.payload['request_id'] : null;
        }
      },
    );
  }

  #commitCancelSelection(combinator: CombinatorState, member: MemberState): void {
    const op = member.op as OpState;
    const command: Command = {
      type: 'cancel_selection_operation',
      selection_group_id: combinator.id,
      member_key: member.key,
      member_index: member.index,
      member_base_sequence: op.seq,
      member_size: 1,
      operation_kind: op.kind,
      operation_identity: op.identity,
    };
    this.#push({ kind: 'command', sequence: null, command }, null, (event) =>
      event.event_type === 'SelectionOperationCancelled' &&
      event.payload['selection_group_id'] === combinator.id &&
      event.payload['member_key'] === member.key &&
      event.payload['member_index'] === member.index &&
      event.payload['operation_identity'] === op.identity
        ? null
        : `the workflow cancelled selection member ${String(member.key)}, where history records ${event.event_type}`,
    );
  }

  #push(
    step: Step,
    sequence: number | null,
    match: (event: HistoryEvent) => string | null,
    onAck?: (event: HistoryEvent) => void,
  ): void {
    const entry: OutboxEntry =
      onAck === undefined
        ? { step, sequence, activation: this.#activation, match }
        : { step, sequence, activation: this.#activation, match, onAck };
    this.#outbox.push(entry);
  }

  #acknowledge(): void {
    while (this.#outbox.length > 0 && this.#cursor < this.#history.length) {
      const event = this.#history[this.#cursor] as HistoryEvent;
      if (!RECORD_EVENTS.has(event.event_type)) {
        return;
      }
      const entry = this.#outbox[0] as OutboxEntry;
      const mismatch = entry.match(event);
      if (mismatch !== null) {
        const recorded = event.payload['sequence'];
        this.#nondeterministic(mismatch, entry.sequence ?? (typeof recorded === 'number' ? recorded : null), event.event_type);
        return;
      }
      this.#outbox.shift();
      this.#cursor++;
      entry.onAck?.(event);
    }
  }

  // ----------------------------------------------------- scope delivery

  #deliveryBoundary(scope: ScopeState): { kind: string; sequence: number; op: OpState | null } | null {
    let best: { kind: string; sequence: number; op: OpState | null } | null = null;
    const visit = (current: ScopeState): void => {
      for (const op of current.ops) {
        if (op.role === 'standalone' && op.seq !== null && !inspect(op.promise).settled && consumed(op.promise)) {
          if (best === null || op.seq < best.sequence) {
            best = { kind: op.kind, sequence: op.seq, op };
          }
        }
      }
      for (const combinator of current.combinators) {
        if (combinator.base !== null && !combinator.done && consumed(combinator.handle)) {
          if (best === null || combinator.base < best.sequence) {
            best = { kind: combinator.type === 'group' ? 'parallel' : 'selection_handle', sequence: combinator.base, op: null };
          }
        }
      }
      for (const child of current.children) {
        if (!child.shieldParent) {
          visit(child);
        }
      }
    };
    visit(scope);
    return best;
  }

  async #deliverCancellation(): Promise<boolean> {
    for (const scope of this.#scopes) {
      if (!scope.accepted || scope.delivered || scope.requestId === null || this.#delivered(scope)) {
        continue;
      }
      const boundary = this.#deliveryBoundary(scope);
      if (boundary === null) {
        continue;
      }
      const capability = this.#options.capabilities?.cancellation_scopes;
      if (boundary.op === null || (capability?.delivery_call_kinds !== undefined && !capability.delivery_call_kinds.includes(boundary.kind))) {
        throw this.#poison(
          new WorkflowShapeError(
            'unsupported_delivery_boundary',
            `cancellation of scope ${String(scope.id)} reached a ${boundary.kind} await, which this SDK does not deliver at`,
            'cancellation_scopes',
          ),
        );
      }
      const scopeId = scope.id as string;
      const sequence = boundary.sequence;
      const recorded = this.#lookahead(
        'CancellationScopeDeliveryPrepared',
        (payload) => payload['scope_id'] === scopeId && payload['sequence'] === sequence,
      );
      if (recorded === undefined) {
        const routes = this.#options.routes;
        if (routes === undefined) {
          throw new Error('delivering a scope cancellation needs workflow-task routes');
        }
        await routes.deliverScope({ sequence, scope_id: scopeId, request_id: scope.requestId, call_kind: boundary.kind });
      }
      this.#push(
        { kind: 'route', route: 'cancellation-scopes/deliver', sequence, scope_id: scopeId, call_kind: boundary.kind },
        sequence,
        (event) =>
          event.event_type === 'CancellationScopeDeliveryPrepared' &&
          event.payload['scope_id'] === scopeId &&
          event.payload['sequence'] === sequence &&
          event.payload['call_kind'] === boundary.kind
            ? null
            : `the workflow delivered the cancellation of scope ${scopeId} at sequence ${sequence}, where history records ${event.event_type}`,
      );
      const reason = new CancelledError(`cancellation scope ${scopeId} was cancelled`, scopeId, scope.reason);
      const deliver = (current: ScopeState): void => {
        current.delivered = true;
        current.controller.abort(reason);
        for (const op of current.ops) {
          settle(op.promise, false, reason);
        }
        for (const child of current.children) {
          if (!child.shieldParent) {
            deliver(child);
          }
        }
      };
      deliver(scope);
      return true;
    }
    return false;
  }

  // ------------------------------------------------------------- outcome

  #poisoned(): boolean {
    return this.#refusal !== null || this.#nondeterminism !== null;
  }

  #poison(error: WorkflowShapeError): WorkflowShapeError {
    this.#refuse(error);
    return this.#refusal ?? error;
  }

  #refuse(error: WorkflowShapeError): void {
    if (!this.#poisoned()) {
      this.#refusal = error;
    }
  }

  #nondeterministic(message: string, atSequence: number | null, recordedEventType: string): void {
    if (!this.#poisoned()) {
      this.#nondeterminism = new NondeterminismError(message, atSequence, recordedEventType);
    }
  }

  #result(): ActivationResult {
    if (this.#refusal !== null) {
      // Replay that cannot express the recorded shape is a nondeterminism
      // error at the first recorded step it could not produce.
      for (let index = this.#cursor; index < this.#history.length; index++) {
        const event = this.#history[index] as HistoryEvent;
        if (RECORD_EVENTS.has(event.event_type)) {
          const sequence = event.payload['sequence'];
          return {
            outcome: 'nondeterminism',
            steps: [],
            nondeterminism: {
              at_sequence: typeof sequence === 'number' ? sequence : null,
              recorded_event_type: event.event_type,
              message: `replay cannot produce the recorded ${event.event_type}: ${this.#refusal.message}`,
              cause: this.#refusal.toRefusal(),
            },
          };
        }
      }
      return { outcome: 'refused', steps: [], refusal: this.#refusal.toRefusal() };
    }
    if (this.#nondeterminism !== null) {
      return {
        outcome: 'nondeterminism',
        steps: [],
        nondeterminism: {
          at_sequence: this.#nondeterminism.atSequence,
          recorded_event_type: this.#nondeterminism.recordedEventType,
          message: this.#nondeterminism.message,
        },
      };
    }
    const steps = this.#outbox.filter((entry) => entry.activation === this.#activation).map((entry) => entry.step);
    if (this.#completion?.kind === 'completed') {
      return { outcome: 'completed', steps, result: this.#completion.result };
    }
    if (this.#completion?.kind === 'failed') {
      const error = this.#completion.error;
      return {
        outcome: 'failed',
        steps,
        failure: { message: errorMessage(error), type: error instanceof Error ? error.name : 'Error' },
      };
    }
    return { outcome: 'open', steps };
  }
}

// ------------------------------------------------------------------ contexts

const coreOf = new WeakMap<object, RunCore>();

function core(context: object): RunCore {
  const found = coreOf.get(context);
  if (found === undefined) {
    throw new TypeError('workflow contexts are created by the SDK');
  }
  return found;
}

/**
 * Runs a durable call for workflow code. A refusal never throws into workflow
 * code: the call returns a durable promise that never settles, the run is
 * halted, and the task reports the refusal. Workflow code that would have
 * caught the error cannot carry on and send something else, and a refusal can
 * never become an unhandled rejection.
 */
function guarded<T>(run: RunCore, call: () => T, inert: () => T): T {
  if (run.halted) {
    return inert();
  }
  try {
    return call();
  } catch (error) {
    if (error instanceof WorkflowShapeError) {
      return inert();
    }
    throw error;
  }
}

function activityCall(
  run: RunCore,
  scope: ScopeState,
  member: { combinator: CombinatorState; member: MemberState } | null,
  reference: ActivityReference<readonly unknown[], unknown>,
  args: readonly unknown[],
): DurablePromise<unknown> {
  if (reference === null || typeof reference !== 'object' || reference.kind !== 'activity') {
    throw new TypeError('ctx.activity() takes a reference from defineActivity(name)');
  }
  const name = wireName('activity', reference.name);
  return run.createOp(scope, member, 'activity', { activity_type: name, arguments: [...args] }, `activity ${name}`);
}

function timerCall(
  run: RunCore,
  scope: ScopeState,
  member: { combinator: CombinatorState; member: MemberState } | null,
  seconds: number,
): DurablePromise<unknown> {
  if (!Number.isSafeInteger(seconds) || seconds < 0) {
    throw new TypeError('ctx.sleep() takes a whole, non-negative number of seconds');
  }
  return run.createOp(scope, member, 'timer', { delay_seconds: seconds }, `a ${seconds}-second timer`);
}

const scopeOf = new WeakMap<object, ScopeState>();

/** The API workflow code uses. Every durable call belongs to the context it is made on. */
export class WorkflowContext {
  constructor(run: unknown, scope: unknown) {
    if (!(run instanceof RunCore)) {
      throw new TypeError('workflow contexts are created by the SDK');
    }
    coreOf.set(this, run);
    scopeOf.set(this, scope as ScopeState);
  }

  /** Schedules an activity. The command is sent when the workflow next goes quiet. */
  activity<Args extends readonly unknown[], Result>(
    reference: ActivityReference<Args, Result>,
    ...args: Args
  ): DurablePromise<Result> {
    const run = core(this);
    return guarded(
      run,
      () =>
        activityCall(
          run,
          scopeOf.get(this) as ScopeState,
          null,
          reference as ActivityReference<readonly unknown[], unknown>,
          args,
        ),
      () => run.inert(),
    ) as DurablePromise<Result>;
  }

  /** Starts a durable timer of a whole number of seconds. */
  sleep(seconds: number): DurablePromise<void> {
    const run = core(this);
    return guarded(
      run,
      () => timerCall(run, scopeOf.get(this) as ScopeState, null, seconds),
      () => run.inert(),
    ) as DurablePromise<void>;
  }

  /**
   * An all-group (`parallel_group_policy` `propagate`, or `cancel_remaining`
   * with `{ onFailure: 'cancel_remaining' }`). Members take consecutive
   * sequences in array position. Resolves with the values in member order,
   * or rejects with the first failure history records.
   */
  all<const M extends readonly Member[]>(
    members: M,
    options: AllOptions = {},
  ): DurablePromise<{ -readonly [K in keyof M]: MemberValue<M[K]> }> {
    const policy = options.onFailure === 'cancel_remaining' ? 'cancel_remaining' : 'propagate';
    if (options.onFailure !== undefined && options.onFailure !== 'propagate' && options.onFailure !== 'cancel_remaining') {
      throw new TypeError("ctx.all() onFailure is 'propagate' or 'cancel_remaining'");
    }
    const run = core(this);
    return guarded(
      run,
      () => run.createGroup(scopeOf.get(this) as ScopeState, members, policy),
      () => run.inert(),
    ) as DurablePromise<{
      -readonly [K in keyof M]: MemberValue<M[K]>;
    }>;
  }

  /** An all-group with `parallel_group_policy` `settle`. Resolves with `PromiseSettledResult`s in member order. */
  allSettled<const M extends readonly Member[]>(
    members: M,
  ): DurablePromise<{ -readonly [K in keyof M]: PromiseSettledResult<MemberValue<M[K]>> }> {
    const run = core(this);
    return guarded(
      run,
      () => run.createGroup(scopeOf.get(this) as ScopeState, members, 'settle'),
      () => run.inert(),
    ) as DurablePromise<{
      -readonly [K in keyof M]: PromiseSettledResult<MemberValue<M[K]>>;
    }>;
  }

  /**
   * A two-member durable selection. The member that `SelectionResolved`
   * names wins, whether it succeeded or failed. The pair must be in
   * `server_capabilities.selection_member_pairs`, or the race is refused
   * before anything is sent.
   */
  race<const M extends SelectionMembers>(members: M): SelectionHandle<SelectionValue<M>> {
    const run = core(this);
    return guarded(
      run,
      () => run.createSelection(scopeOf.get(this) as ScopeState, members, 'race'),
      () => run.inertSelection(),
    ) as SelectionHandle<
      SelectionValue<M>
    >;
  }

  /**
   * The same selection, resolving with the first member to succeed. Native
   * has no first-success selection, so when the recorded winner failed this
   * awaits the remaining member. If both fail it rejects with an
   * AggregateError in member order.
   */
  any<const M extends SelectionMembers>(members: M): SelectionHandle<SelectionValue<M>> {
    const run = core(this);
    return guarded(
      run,
      () => run.createSelection(scopeOf.get(this) as ScopeState, members, 'any'),
      () => run.inertSelection(),
    ) as SelectionHandle<
      SelectionValue<M>
    >;
  }

  /** Runs `body` in a new cancellation scope, opened at the next authored sequence. */
  cancellationScope<T>(
    body: (scope: ScopeContext) => PromiseLike<T> | T,
    options: CancellationScopeOptions = {},
  ): DurablePromise<T> {
    const run = core(this);
    return guarded(
      run,
      () => run.createScope(scopeOf.get(this) as ScopeState, body, options),
      () => run.inert<T>(),
    );
  }

  /**
   * A condition wait. Its identity is the explicit `key`, never the
   * predicate's source text. This SDK validates the key and refuses the
   * wait; condition waits arrive with the worker protocol adapter.
   */
  condition(key: string, predicate: () => boolean): DurablePromise<void> {
    wireName('condition', key);
    if (typeof predicate !== 'function') {
      throw new TypeError('ctx.condition(key, predicate) takes a predicate function');
    }
    const run = core(this);
    return guarded(
      run,
      () => run.refuseOperation(`condition wait ${key} is not implemented by this SDK`),
      () => run.inert<void>(),
    );
  }

  /** Aborts when a cancellation of this context's scope is delivered. */
  get signal(): AbortSignal {
    return (scopeOf.get(this) as ScopeState).controller.signal;
  }
}

/** The context inside `ctx.cancellationScope()`. */
export class ScopeContext extends WorkflowContext {
  /**
   * Requests cancellation of this scope (`request_scope_cancellation`, the
   * next authored sequence). Workflow code observes it once the Server
   * accepts it and the SDK delivers it at the scope's current await.
   */
  cancel(reason?: string): void {
    const run = core(this);
    guarded(
      run,
      () => run.requestCancellation(scopeOf.get(this) as ScopeState, reason),
      () => undefined,
    );
  }

  /** The Server's id for the scope, known once the scope is opened. */
  get scopeId(): string | null {
    return (scopeOf.get(this) as ScopeState).id;
  }
}

const memberOf = new WeakMap<object, { combinator: CombinatorState; member: MemberState; scope: ScopeState }>();

/**
 * The context a member branch receives. Its one durable call is the member;
 * it takes the member's position in the group, whenever the branch reaches
 * it.
 */
export class MemberContext {
  constructor(run: unknown, scope: unknown, combinator: unknown, member: unknown) {
    if (!(run instanceof RunCore)) {
      throw new TypeError('member contexts are created by the SDK');
    }
    coreOf.set(this, run);
    memberOf.set(this, {
      combinator: combinator as CombinatorState,
      member: member as MemberState,
      scope: scope as ScopeState,
    });
  }

  activity<Args extends readonly unknown[], Result>(
    reference: ActivityReference<Args, Result>,
    ...args: Args
  ): DurablePromise<Result> {
    const slot = memberOf.get(this) as { combinator: CombinatorState; member: MemberState; scope: ScopeState };
    const run = core(this);
    return guarded(
      run,
      () => activityCall(run, slot.scope, slot, reference as ActivityReference<readonly unknown[], unknown>, args),
      () => run.inert(),
    ) as DurablePromise<Result>;
  }

  sleep(seconds: number): DurablePromise<void> {
    const slot = memberOf.get(this) as { combinator: CombinatorState; member: MemberState; scope: ScopeState };
    const run = core(this);
    return guarded(run, () => timerCall(run, slot.scope, slot, seconds), () => run.inert()) as DurablePromise<void>;
  }
}

/** The handle `ctx.race()` and `ctx.any()` return. */
export class SelectionHandle<T> extends DurablePromise<SelectionResult<T>> {
  readonly #cancel: () => DurablePromise<void>;

  constructor(cancel: () => DurablePromise<void>) {
    super();
    this.#cancel = cancel;
  }

  /** Cancels every open losing member (`cancel_selection_operation`, no sequence). */
  cancelLosers(): DurablePromise<void> {
    return this.#cancel();
  }
}

/**
 * One workflow run as a worker processes it. `activate` takes the run's
 * history so far and returns the steps to send.
 */
export class WorkflowRun {
  readonly #core: RunCore;

  constructor(definition: WorkflowDefinition<readonly unknown[], unknown>, options: WorkflowRunOptions = {}) {
    this.#core = new RunCore(definition, options);
  }

  /**
   * Processes one workflow task. `history` is the run's history from its
   * first event; events the run has already seen are skipped.
   */
  activate(history: readonly HistoryEvent[]): Promise<ActivationResult> {
    return this.#core.activate(history);
  }

  /** Releases the run. Pending durable promises are dropped without running workflow code. */
  dispose(): void {
    this.#core.dispose();
  }

  get disposed(): boolean {
    return this.#core.disposed;
  }

  get closed(): boolean {
    return this.#core.closed;
  }
}

/** Replays a complete history offline and disposes the run. */
export async function replay(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  history: readonly HistoryEvent[],
  options: WorkflowRunOptions = {},
): Promise<ActivationResult> {
  const run = new WorkflowRun(definition, options);
  try {
    return await run.activate(history);
  } finally {
    run.dispose();
  }
}
