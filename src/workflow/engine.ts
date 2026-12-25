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

import {
  streamAppendFields,
  streamCloseFields,
  streamItems,
  streamName,
  type WorkflowStreamAppendOptions,
  type WorkflowStreamCloseOptions,
  type WorkflowStreamItemInput,
} from '../streams.ts';
import { SDK_VERSION } from '../version.ts';
import { CodecError } from '../codec/errors.ts';
import { promiseHints } from '../codec/hints.ts';
import { type ActivityFailureCause, ApplicationFailure, classifyFailure, failureReport, messageOf, utf8Length } from '../failure.ts';
import { phpTrim } from '../php-trim.ts';
import { decodeArguments, fromEnvelope } from '../transport/payload.ts';
import { type ChangedArguments, changedStep, changedValues, compareArguments } from './argument-comparison.ts';
import { instant, later, outcomeInstant } from './clock.ts';
import { abandon, type CallSite, callSite, consumed, DurablePromise, inspect, lineOf, listen, misuse, onReceived, onText, passedSince, settle, watch } from './durable-promise.ts';
import {
  ActivityFailure,
  type CancellationRequest,
  CancelledError,
  ChildWorkflowFailure,
  HistoryPayloadError,
  NondeterminismError,
  type Refusal,
  ServiceOperationFailure,
  WorkflowShapeError,
} from './errors.ts';
import {
  admitsPair,
  cleanupOutcome,
  type Command,
  type DeliverScopeStep,
  FRAME_FIELDS,
  groupPrefix,
  type HistoryBudgetFigures,
  type HistoryEvent,
  type HostFeature,
  INFORMATION_EVENTS,
  isRecordEvent,
  type LocalActivityReport,
  NON_BLOCKING_COMMANDS,
  observableEvents,
  passesOver,
  resumesAtAdmission,
  START_PREFIX_EVENTS,
  selectionKind,
  type Step,
  type TaskStart,
  timeoutCleanupOutcome,
  WAIT_TIMER_KINDS,
  WAKE_EVENTS,
  type WorkflowTaskRoutes,
} from './protocol.ts';
import {
  type ActivityOptions,
  type ActivityReference,
  type ActivityRetryPolicy,
  checkRetryPolicy,
  type QueryReference,
  retryPolicyField,
  type ServiceOperationReference,
  type SignalReference,
  type UpdateReference,
  activityOptionFields,
  REVISION_PATTERN,
  type WorkflowDefinition,
  wireName,
  type CallOptions,
} from './references.ts';
import { HistoryIndex, type IndexedEvent } from './history-index.ts';
import { checkStagedPatchIds, refuseUndeclaredPatches, TurnCursor, turnListProblem, undeclaredPatch, type WorkflowTaskTurn, type WorkflowTurns } from './turns.ts';
import { newSaga, type Saga } from './saga.ts';
import { snapshot } from './snapshot.ts';

/** The outcomes that move `ctx.now()`. */
const CLOCK_EVENTS: ReadonlySet<string> = new Set([
  'ActivityCompleted',
  'ActivityFailed',
  'ActivityTimedOut',
  'TimerFired',
  'ChildRunCompleted',
  'ChildRunFailed',
  'ChildRunCancelled',
  'ChildRunTerminated',
  'ServiceCallStarted',
  'ServiceCallCompleted',
  'ServiceCallFailed',
]);

const MAX_GROUP_SIZE = 1000;
/** How many calls in a row may end at once in a cancelled scope. A whole group fits twice. */
const MAX_NOT_STARTED_STEPS = 2 * MAX_GROUP_SIZE;
/** The runtime-reserved signal Native delivers message stream messages and cursor checkpoints as. */
export const MESSAGE_STREAM_SIGNAL = '__durable_workflow_message_stream';
const MESSAGE_STREAM_SCHEMA = 'durable-workflow.v2.message-stream.message';
const MESSAGE_STREAM_CURSOR_SCHEMA = 'durable-workflow.v2.message-stream.cursor';
/** The most messages one `receive` returns. */
const MESSAGE_STREAM_MAX_BATCH = 100;
const MESSAGE_STREAM_NAME = /^[A-Za-z0-9._:-]{1,128}$/;
/** The largest timeout cleanup allowance Native admits. */
const MAX_TIMEOUT_CLEANUP_SECONDS = 86_400;
/** Tags a recorded history budget reading, as the Go, PHP, Python and Rust SDKs record it. */
const HISTORY_BUDGET_RECORD_TYPE = 'durable-workflow.history-budget';
const HISTORY_BUDGET_PRESSURES: ReadonlySet<string> = new Set(['ok', 'approaching', 'continue_as_new_recommended']);
const HISTORY_BUDGET_DIMENSIONS: ReadonlySet<string> = new Set(['event_count', 'size_bytes', 'fan_out']);
const HISTORY_BUDGET_FIELDS = ['type', 'event_count', 'size_bytes', 'fan_out', 'continue_as_new_recommended', 'pressure', 'pressure_dimensions'];
const MAX_SCOPE_REASON_LENGTH = 1000;
const MAX_SCOPE_CLEANUP_SECONDS = 3_600;

/**
 * The start-to-close timeout of a local activity that sets no start-to-close,
 * schedule-to-close or heartbeat timeout, as the Go and Rust SDKs default it.
 */
const DEFAULT_LOCAL_START_TO_CLOSE_SECONDS = 3600;
/** Native's limits on a `record_local_activity` report. */
const MAX_LOCAL_ATTEMPTS = 100;
const MAX_LOCAL_BACKOFF_SECONDS = 86_400;

type OpKind = 'activity' | 'timer' | 'signal' | 'condition' | 'child' | 'service' | 'local';

/** The version `getVersion` returns for a change made before the marker existed. */
export const DEFAULT_VERSION = -1;

const RECORDED_EVENT: Record<OpKind, string> = {
  activity: 'ActivityScheduled',
  timer: 'TimerScheduled',
  signal: 'SignalWaitOpened',
  condition: 'ConditionWaitOpened',
  child: 'ChildWorkflowScheduled',
  service: 'ServiceCallStarted',
  local: 'ActivityScheduled',
};

const COMMAND_TYPE: Record<OpKind, string> = {
  activity: 'schedule_activity',
  timer: 'start_timer',
  signal: 'open_signal_wait',
  condition: 'open_condition_wait',
  child: 'start_child_workflow',
  service: 'start_service_operation',
  local: 'record_local_activity',
};

const IDENTITY_FIELD: Record<OpKind, string> = {
  activity: 'activity_execution_id',
  timer: 'timer_id',
  signal: 'signal_wait_id',
  condition: 'condition_wait_id',
  child: 'child_workflow_instance_id',
  service: 'service_call_id',
  local: 'activity_execution_id',
};
const CALL_KIND: Record<OpKind, string> = {
  activity: 'activity',
  timer: 'timer',
  signal: 'signal',
  condition: 'condition',
  child: 'child',
  service: 'service_operation',
  local: 'local_activity',
};

/** The fences a run delivery records before `CooperativeCancellationDelivered`. */
const RUN_DELIVERY_FENCES: ReadonlySet<string> = new Set(['ActivityCancelled', 'TimerCancelled', 'SignalWaitCancelled', 'ConditionWaitCancelled']);

/** Commands a scope-prefix checkpoint cannot carry: they close the turn or report an outcome. */
const NOT_CHECKPOINTABLE: ReadonlySet<string> = new Set([
  'open_signal_wait',
  'open_condition_wait',
  'complete_workflow',
  'fail_workflow',
  'continue_as_new',
  'cancel_selection_operation',
  'signal_external_workflow',
  'start_service_operation',
  'request_scope_cancellation',
]);

interface Boundary {
  readonly call_kind: string;
  /** The boundary's sequence, or null for a selection handle, which takes the next authored sequence. */
  readonly sequence: number | null;
  readonly sequence_span: number;
  readonly operation_sequence: number | null;
  readonly operation_sequence_span: number;
  readonly op: OpState | null;
  readonly combinator: CombinatorState | null;
}

/** A boundary, and where its first unsent step is in the outbox (-1 when the Server has it), after `before` unsent steps. */
interface UnsentBoundary {
  readonly boundary: Boundary;
  readonly at: number;
  readonly before: number;
}

type GroupPolicy = 'propagate' | 'settle' | 'cancel_remaining';
type SelectionMode = 'race' | 'any';

interface ScopeState {
  readonly root: boolean;
  readonly parent: ScopeState | null;
  shieldParent: boolean;
  /** Its place in the order in which this run opened scopes and began shields. */
  openedAt: number;
  /** Whether the request for its cancellation is among the steps so far. `cancel()` sets `requested` before the steps called earlier are sent. */
  /** Whether workflow code has called `cancel()` on it. */
  cancelCalled: boolean;
  requestSent: boolean;
  /** Whether the task that Native offered for delivering its cancellation went to opening another scope. */
  taskUsed: boolean;
  readonly controller: AbortController;
  /** What `ctx.cancellationScope()` returned; null for the root scope. */
  handle: DurablePromise<unknown> | null;
  readonly ops: Set<OpState>;
  readonly combinators: Set<CombinatorState>;
  readonly children: Set<ScopeState>;
  id: string | null;
  seq: number | null;
  requested: boolean;
  reason: string | null;
  cleanupTimeoutSeconds: number | null;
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
  /** The combinator a member belongs to. */
  combinator: CombinatorState | null;
  identity: string | null;
  cancelRequested: boolean;
  /** When its recorded outcome happened, or null while there is none, and for a cancellation. */
  at: number | null;
  /** What a condition wait waits for. */
  condition: ConditionState | null;
  /** A member that lost its race and that workflow code awaited afterwards: another operation has its promise now. */
  replaced: boolean;
  /** Holds the stack of the call, to name its line. */
  readonly call: CallSite;
}

interface DueLocal {
  readonly slot: Extract<Slot, { type: 'local' }>;
  readonly sequence: number;
  readonly command: Command;
  readonly run: NonNullable<WorkflowTaskRoutes['runLocalActivity']>;
  /** Hands its outcome to workflow code, once it has run. */
  end: (() => void) | null;
  /** Runs before the workflow goes on from the conditions that this task found true. */
  first?: boolean;
}

interface ConditionState {
  readonly key: string;
  readonly predicate: () => boolean;
  readonly options: ConditionOptions;
  /** Whether it was true when the workflow reached it or its race began. It is not evaluated again. */
  held: boolean;
  /** On replay: whether the task that opened it also found it true, so no delivery is at this wait. */
  passed?: boolean;
  /** When the task began that told the Server that it is true. */
  foundAt: number | null;
  done: boolean;
}

type HandlerFunction = (...args: unknown[]) => unknown;

interface UpdateOutcome {
  settled: boolean;
  ok: boolean;
  value: unknown;
}

/** What a combinator needs to know about a wait that settled as it was created. */
interface HeldWait {
  kind: 'condition' | 'signal';
  name: string;
  label: string;
  timed: boolean;
  /** When its signal arrived. */
  at: number | null;
}

interface MemberState {
  readonly index: number;
  readonly key: string | null;
  op: OpState | null;
  /** Settled before it was sent, so it sends nothing: a wait that already held, or a call that was not started. */
  held: boolean;
  /** The kind of a wait that already held. */
  heldKind: HeldWait['kind'];
  /** When the signal of a wait that already held arrived. */
  heldAt: number | null;
  /** A call in a scope that was already cancelled. */
  notStarted: boolean;
  /** A selection member that is a child all-group. */
  group: CombinatorState | null;
  settled: boolean;
  fulfilled: boolean;
  value: unknown;
}

interface CombinatorState {
  readonly type: 'group' | 'selection';
  readonly policy: GroupPolicy | null;
  readonly mode: SelectionMode | null;
  readonly scope: ScopeState;
  /** The members attached so far; `size` of them once the call that builds the combinator returns. */
  readonly members: MemberState[];
  /** How many members the workflow passed. */
  readonly size: number;
  readonly handle: DurablePromise<unknown>;
  readonly label: string;
  /**
   * A signal decided this race, but the Server doesn't know: it had given the
   * signal to an earlier wait that lost. So the winner that it records when
   * another member ends doesn't count, and it refuses to cancel a loser.
   */
  decidedUnsent: boolean;
  /** The run's counters before the members were numbered. */
  before: { authored: number; live: number | null } | null;
  /** A signal took one of its waits, and `SelectionResolved` follows. */
  resolving: boolean;
  /** The condition that was true when the race began: only this member was sent, outside the race. */
  alone: OpState | null;
  /** The first sequence of the members sent, and how many sequences they take. A held member takes none. */
  base: number | null;
  span: number;
  id: string | null;
  winner: number | null;
  done: boolean;
  /** When history records that the selection was decided. */
  decidedAt: number | null;
  /** Whether it is a member of a selection. */
  nested: boolean;
}

type Slot =
  | { type: 'op'; op: OpState }
  | { type: 'combinator'; combinator: CombinatorState }
  | { type: 'scope'; scope: ScopeState }
  | { type: 'request-cancel'; scope: ScopeState; alreadyRequested: boolean }
  | { type: 'cancel-selection'; combinator: CombinatorState; member: MemberState }
  | {
      type: 'side-effect';
      promise: DurablePromise<unknown>;
      fn: () => unknown;
      /** Reads the recorded value into what workflow code gets; `undefined` when the record is not one this call makes. */
      read?: (recorded: unknown) => unknown;
      /** What the call records, for a nondeterminism report. */
      label?: string;
    }
  | { type: 'upsert'; command: Command; event: 'MemoUpserted' | 'SearchAttributesUpserted'; label: string }
  | { type: 'stream'; directive: Record<string, unknown>; label: string }
  | { type: 'external-signal'; promise: DurablePromise<unknown>; command: Command; label: string }
  | { type: 'local'; promise: DurablePromise<unknown>; activityType: string; args: unknown[]; fields: Record<string, unknown>; label: string }
  | { type: 'version'; promise: DurablePromise<unknown>; changeId: string; min: number; max: number; staged: boolean; patch: boolean }
  | {
      type: 'update';
      updateId: string;
      name: string;
      outcome: UpdateOutcome;
    }
  | { type: 'continue'; command: Command }
  | { type: 'complete'; result: unknown }
  | { type: 'fail'; error: unknown };

interface OutboxEntry {
  readonly step: Step;
  /** The task that sends the step. Non-blocking steps a task cannot send alone move to the next task. */
  activation: number;
  /** Where the workflow was in history when it reached the step. */
  readonly at: number;
  /** A reply (update outcome, condition resolution) history confirms by other events; never matched. */
  readonly auto?: boolean;
  /** Sent ahead of the completion by a scope-prefix checkpoint; matched, but not sent again. */
  checkpointed?: boolean;
  /** A staged patch marker, which the turn that decided it must record. */
  staged?: boolean;
  readonly sequence: number | null;
  readonly match: (event: HistoryEvent) => string | null;
  readonly onAck?: (event: HistoryEvent) => void;
  /** Whether history shows that the Server had nothing to record for the step, which is then dropped. */
  readonly unrecorded?: () => boolean;
}

type Waitable = { readonly promise: DurablePromise<unknown>; readonly label: string; readonly waitsFor?: CombinatorState };

/** Schedules a callback on a later macrotask, after every pending microtask. */
export type MacrotaskScheduler = (callback: () => void) => void;

/** Randomized scheduling for replay tests; see {@link WorkflowRunOptions.chaos}. */
export interface ChaosOptions {
  /**
   * A random source in [0, 1). The engine then varies, at random, the number
   * of macrotask turns in each quiescence wait, the unrelated microtask
   * traffic during it, and the microtask hops before each history event.
   * None of these may change a step; the randomized replay tests rely on it.
   */
  random: () => number;
}

/** Options for {@link WorkflowRun} and {@link replay}. */
export interface WorkflowRunOptions {
  /** The workflow's input arguments. */
  input?: readonly unknown[];
  /** What the run's host lacks (default nothing). A workflow that uses one of these is refused. */
  missing?: readonly HostFeature[];
  /** Synchronous workflow-task routes for steps history has not recorded yet. */
  routes?: WorkflowTaskRoutes;
  /** Converts a recorded result payload into the value workflow code sees. */
  decodePayload?: (payload: unknown) => unknown;
  /** Aborting this signal (worker shutdown, cache eviction) disposes the run. */
  signal?: AbortSignal;
  /** How the engine waits a macrotask turn to detect that workflow code went quiet (default `setImmediate`, or `setTimeout(0)` where it is missing). */
  scheduler?: MacrotaskScheduler;
  /** Testing seam; see ChaosOptions. */
  chaos?: ChaosOptions;
  /**
   * The workflow id `ctx.workflowId` returns. Without it, the
   * `workflow_instance_id` the run's `WorkflowStarted` event records, or
   * an empty string.
   */
  workflowId?: string;
  /**
   * The run id `ctx.runId` returns. Without it, the `workflow_run_id` the
   * run's `WorkflowStarted` event records, or an empty string.
   */
  runId?: string;
  /**
   * Where `ctx.logger` writes while the run executes new code (default
   * none). Nothing is written while the run replays history, or outside a
   * workflow task.
   */
  logger?: WorkflowLogSink;
  /**
   * The change ids of the staged patches this workflow code supports, as
   * `WorkerOptions.supportedPatchIds` declares them. `ctx.patched` with one
   * of them follows the decision history records. Without one it takes the
   * old branch, unless the task's {@link WorkflowTurns} let it decide.
   */
  stagedPatchIds?: readonly string[];
  /**
   * When the run started, which `ctx.now()` returns before the first result.
   * It is `startedAt` of the run's description; for a redriven run, of the
   * original run's. Without it, `ctx.now()` is refused until the first result.
   */
  startedAt?: Date | string | null;
  /**
   * Called for a recorded activity, local activity or signal to another
   * workflow that the code now gives other arguments. Return null to go on
   * with the recorded step, or the message of the nondeterminism that ends
   * the replay. Without it, arguments aren't compared.
   */
  onChangedArguments?: (change: ChangedArguments) => string | null;
}

/**
 * A structured log sink. Every method is optional; `console` and the
 * worker's `logger` option fit.
 */
export interface WorkflowLogSink {
  /** Routine detail. */
  debug?(message: string, fields?: Record<string, unknown>): void;
  /** Ordinary progress. */
  info?(message: string, fields?: Record<string, unknown>): void;
  /** A recoverable problem. */
  warn?(message: string, fields?: Record<string, unknown>): void;
  /** A failure. */
  error?(message: string, fields?: Record<string, unknown>): void;
}

/**
 * The replay-aware logger of {@link WorkflowContext.logger}. A record is
 * written only while the run executes code for the first time, so a line
 * appears once even though every workflow task replays the run from its
 * history. Each record carries `workflowId`, `runId` and `workflowType`.
 */
export interface WorkflowLogger {
  /** Writes a debug record, unless the run is replaying. */
  debug(message: string, fields?: Record<string, unknown>): void;
  /** Writes an info record, unless the run is replaying. */
  info(message: string, fields?: Record<string, unknown>): void;
  /** Writes a warning record, unless the run is replaying. */
  warn(message: string, fields?: Record<string, unknown>): void;
  /** Writes an error record, unless the run is replaying. */
  error(message: string, fields?: Record<string, unknown>): void;
}

type LogLevel = 'debug' | 'info' | 'warn' | 'error';

/** The workflow {@link WorkflowContext.signalExternalWorkflow} signals: an id, or an id and one of its runs. */
export interface ExternalWorkflowTarget {
  /** The target workflow id, in this workflow's namespace (1 to 191 characters). */
  workflowId: string;
  /** Signal only this run of the target. Without it the signal goes to the target's current run. */
  runId?: string;
}

/**
 * How a signal sent by {@link WorkflowContext.signalExternalWorkflow}
 * ended, as the sender's history records it. A target that does not exist,
 * has closed or refuses the signal is a result, not an error.
 */
export interface ExternalSignalResult {
  /** Whether the target's run admitted the signal. */
  readonly delivered: boolean;
  /** `delivered`, `target_not_found`, `target_closed` or `rejected`; a newer Server may report another. */
  readonly outcome: 'delivered' | 'target_not_found' | 'target_closed' | 'rejected' | (string & {});
  /**
   * Why the signal was not delivered, or `null`: for example
   * `instance_not_found`, `run_not_found`, `run_not_active`,
   * `historical_run`, `unknown_signal`, `invalid_signal_arguments`,
   * `self_target` or `request_id_conflict`.
   */
  readonly reason: string | null;
  /** The Server's message for an undelivered signal, or `null`. */
  readonly message: string | null;
  /** The target workflow id. */
  readonly targetWorkflowId: string;
  /** The run that received the signal; for a failure, the run the target resolved to, or `null`. */
  readonly targetRunId: string | null;
  /** The signal name. */
  readonly signalName: string;
  /** The command the target recorded, for a delivered or rejected signal. */
  readonly targetCommandId: string | null;
  /** The target's record of a delivered signal. */
  readonly targetSignalId: string | null;
  /** The delivery's command key on the target, which the Server derives from this run and sequence. */
  readonly requestId: string | null;
  /** Whether the key had already been delivered with the same signal, so the target admitted it once. */
  readonly retained: boolean;
}

/** Why replay diverged from history, as an `outcome: 'nondeterminism'` activation reports it. */
export interface NondeterminismReport {
  /** The authored sequence where replay diverged, when known. */
  at_sequence: number | null;
  /** The type of the recorded history event replay did not match. */
  recorded_event_type: string;
  /** A human-readable explanation. */
  message: string;
  /** When replay could not express the recorded shape, the refusal that stopped it. */
  cause?: Refusal;
  /** `changed_arguments` when the step is the recorded one and only its arguments differ. */
  reason?: 'changed_arguments';
}

/** What one workflow task produced. `steps` are the new steps to send, in order. */
export type ActivationResult =
  | {
      /** The run is still open and waits for more history. */
      outcome: 'open';
      /** The new steps to send, in order. */
      steps: Step[];
    }
  | {
      /** The workflow function returned. */
      outcome: 'completed';
      /** The new steps to send, in order. */
      steps: Step[];
      /** The workflow's return value. */
      result: unknown;
    }
  | {
      /** The workflow continued as new. */
      outcome: 'continued';
      /** The new steps to send, in order. */
      steps: Step[];
    }
  | {
      /** The workflow function threw. */
      outcome: 'failed';
      /** The new steps to send, in order. */
      steps: Step[];
      /** The thrown error. */
      failure: {
        /** The error's message. */
        message: string;
        /** The error's name, or `Error` for a thrown non-error. */
        type: string;
      };
    }
  | {
      /** The SDK refused the authored shape before sending anything. */
      outcome: 'refused';
      /** Always empty. */
      steps: [];
      /** Why the shape was refused. */
      refusal: Refusal;
    }
  | {
      /** Native released the task while a run cancellation waits for a child or an activity; report nothing for it. */
      outcome: 'released';
      /** Always empty. */
      steps: [];
    }
  | {
      /** Replay diverged from the recorded history. */
      outcome: 'nondeterminism';
      /** Always empty. */
      steps: [];
      /** Where and how replay diverged. */
      nondeterminism: NondeterminismReport;
    };

/** A selection's settled value. */
export interface SelectionResult<T = unknown> {
  /** The key of the member that won. */
  readonly key: string;
  /** The winning member's value. */
  readonly value: T;
  /** Cancels every open losing member. Resolves once the cancellations are decided. */
  cancelLosers(): DurablePromise<void>;
}

/** Options for `ctx.all()`. */
export interface AllOptions {
  /** `cancel_remaining` asks the Server to cancel the open siblings when a member fails. */
  onFailure?: 'propagate' | 'cancel_remaining';
}

/** What {@link WorkflowRun.validateUpdate} found. */
export type UpdateValidation =
  | {
      /** No validator is set for the update. */
      found: false;
    }
  | {
      /** A validator ran. */
      found: true;
      /** What the validator threw, when it rejected the update. Absent when it approved. */
      rejection?: unknown;
      /** Why the validator could not be run to a verdict (it was async or made a durable call). */
      fault?: string;
    };

/** A search attribute type Native indexes. */
export type SearchAttributeType = 'string' | 'keyword' | 'keyword_list' | 'int' | 'float' | 'bool' | 'datetime';

const SEARCH_ATTRIBUTE_TYPES: ReadonlySet<string> = new Set(['string', 'keyword', 'keyword_list', 'int', 'float', 'bool', 'datetime']);

/** Ends every refusal of steps that are awaited at once. */
const IGNORE_ADVICE = "A .then() or .catch() on a step counts as waiting for it: for a step that the workflow doesn't wait for, call .ignore() instead";

/** The steps that a workflow can await beside others without `ctx.all()`. */
const PLAIN_KINDS: ReadonlySet<OpKind> = new Set(['activity', 'timer', 'child', 'signal']);

const RFC3339 = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)$/i;

/**
 * A search attribute as Server 3.77 takes it, where Server 3.76 dropped the
 * spaces itself: a date without spaces around it, a text without those that
 * put it over its limit, and null, which clears the attribute, for an empty
 * text that the declared type doesn't allow. Everything else stays as written.
 */
function sendableAttribute(value: unknown, type: string | undefined): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => sendableAttribute(item, 'keyword'));
  }
  if (typeof value !== 'string') {
    return value;
  }
  const trimmed = phpTrim(value);
  if (trimmed === '' && type !== undefined && type !== 'string' && type !== 'keyword') {
    return null;
  }
  const limits = type === 'string' ? [2048] : type === 'keyword' ? [255] : [255, 2048];
  const date = type === 'datetime' || (type === undefined && RFC3339.test(trimmed));
  return date || limits.some((limit) => utf8Length(value) > limit && utf8Length(trimmed) <= limit) ? trimmed : value;
}

const MEMO_KEY = /^(?!-?[0-9]+$)[A-Za-z0-9_.:-]{1,64}$/;

function namedValues(label: string, values: Record<string, unknown>): Record<string, unknown> {
  if (values === null || typeof values !== 'object' || Array.isArray(values)) {
    throw new TypeError(`${label}() takes an object of named values`);
  }
  const copy: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(values)) {
    if (!MEMO_KEY.test(key)) {
      throw new TypeError(`${label}() key ${JSON.stringify(key)} must be 1 to 64 letters, digits or _.:- and not a number`);
    }
    copy[key] = value === undefined ? null : snapshot(value);
  }
  if (Object.keys(copy).length === 0) {
    throw new TypeError(`${label}() needs at least one entry`);
  }
  return copy;
}

/** Options for `ctx.setUpdateHandler()`. */
export interface UpdateHandlerOptions<Args extends readonly unknown[]> {
  /**
   * Runs before Native accepts the update, against the workflow's state
   * replayed from history, and throws to reject it. A rejected update is
   * never delivered to the handler. It must return synchronously, must not
   * make durable calls, and its changes to workflow state are discarded.
   * The update must be listed in `defineWorkflow(..., { updateValidators })`.
   */
  validator?: (...args: Args) => void;
}

/** Options for `ctx.waitForSignal()`. */
export interface SignalWaitOptions {
  /** Whole seconds to wait before resolving with `null`. */
  timeout?: number;
}

/** Options for `ctx.condition()`. */
export interface ConditionOptions {
  /** Whole seconds to wait. The condition then resolves `false` if the predicate still does not hold. */
  timeout?: number;
  /**
   * The predicate's revision, recorded as its definition fingerprint. Change
   * it when the predicate's meaning changes; replay refuses a different one.
   */
  revision?: string;
}

/** Options for `ctx.serviceOperation()` and `ctx.startServiceOperation()`. */
export interface ServiceOperationOptions {
  /** The operation's arguments. */
  args?: readonly unknown[];
  /** The namespace that publishes the operation. Default: the reference's, else the workflow's own. */
  namespace?: string;
  /** Names the call: a second call of this run with the same key takes the first one's outcome. Default: one key per call. */
  idempotencyKey?: string;
  /** The workflow that an operation signals, updates or queries, when the operation doesn't name one itself. */
  targetWorkflowId?: string;
  /** A run of `targetWorkflowId`. Default: its current run. */
  targetRunId?: string;
  /** The task queue of the workflow or activity the operation starts, when the operation doesn't name one itself. */
  taskQueue?: string;
  /** Start options of the workflow the operation starts. The operation's own values come first. */
  businessKey?: string;
  /** Labels of the workflow the operation starts. */
  labels?: Readonly<Record<string, string>>;
  /** The memo of the workflow the operation starts. */
  memo?: Readonly<Record<string, unknown>>;
  /** Search attributes of the workflow the operation starts. */
  searchAttributes?: Readonly<Record<string, unknown>>;
  /** What to do when the workflow the operation starts is running already: fail the call (`fail`, the default), or wait for that run (`use-existing`). */
  duplicatePolicy?: 'fail' | 'use-existing';
}

/** A service operation call the target namespace has admitted. */
export interface ServiceCall {
  /** The call's id, for the target namespace's service-call routes. */
  readonly serviceCallId: string;
  /** `accepted`, `started`, or `completed` for a call that ended at once. */
  readonly status: string;
  /** The workflow the call started or addressed, if any. */
  readonly linkedWorkflowId: string | null;
  /** That workflow's run. */
  readonly linkedRunId: string | null;
}

/** Options for `ctx.child()`. */
export interface ChildWorkflowOptions {
  /** The child's arguments (default none). */
  args?: readonly unknown[];
  /** The child's workflow id; the Server derives one when omitted. */
  workflowId?: string;
  /** The child's task queue; the parent's by default. */
  taskQueue?: string;
  /**
   * What happens to the child when the parent closes. By default, `abandon`,
   * it runs on. `request_cancellation` cancels it, so it can clean up, and
   * `terminate` closes it at once.
   */
  parentClosePolicy?: 'abandon' | 'request_cancellation' | 'terminate';
  /**
   * What a cancellation does to the child: of its scope, or of the run while
   * it waits for the child, or the failure of another member in a group with
   * `cancel_remaining`. `try_cancel` (the default, as for an activity)
   * cancels the child, which can clean up. `wait_cancellation_completed`
   * also waits until it has closed. `abandon` leaves it running.
   */
  cancellationPolicy?: 'try_cancel' | 'wait_cancellation_completed' | 'abandon';
  /** Caps the child's whole execution, across retries and continue-as-new runs, in whole seconds. */
  executionTimeoutSeconds?: number;
  /** Caps each child run, in whole seconds. */
  runTimeoutSeconds?: number;
  /**
   * Starts a new run of the child after a failed run, up to `maxAttempts`
   * runs in all, waiting `backoffSeconds` between runs. A failure marked
   * non-retryable, or whose type `nonRetryableErrorTypes` lists, is not
   * retried. Without a policy the child runs once. Each retry is a new run
   * of the same child workflow id, and the parent sees only the last run's
   * outcome.
   */
  retryPolicy?: ActivityRetryPolicy;
  /**
   * Reserves the last part of the child's execution or run timeout, in
   * whole seconds (1 to 86,400), for its own timeout cleanup: at the work
   * deadline the child's workflow code receives a {@link CancelledError}
   * with `cancellationCause: 'timeout'` and may clean up before the hard
   * deadline. Needs `executionTimeoutSeconds` or `runTimeoutSeconds`, each
   * longer than the allowance, and a worker on the child's queue that runs
   * this workflow type.
   */
  timeoutCleanupSeconds?: number;
}

/** Options for `ctx.continueAsNew()`. */
export interface ContinueAsNewOptions {
  /** The workflow type of the new run; this one by default. */
  workflowType?: string;
  /** The task queue of the new run; this one by default. */
  taskQueue?: string;
  /**
   * The build the new run starts on: `inherited` (the Server's default)
   * keeps this run's build, and `promoted` moves it to the task queue's
   * promoted build. When the queue has no promoted build, the Server
   * refuses the completion and the worker fails the task, so it is retried
   * later.
   */
  targetBuild?: 'inherited' | 'promoted';
}

/** One message a {@link MessageStream} received, in the order Native assigned. */
export interface MessageStreamMessage {
  /** The stream's name. */
  readonly streamName: string;
  /** The producer's id for the message, which Native deduplicates on. */
  readonly messageId: string;
  /** The message's position in the stream, from 1. */
  readonly position: number;
  /** The arguments the producer appended. */
  readonly args: readonly unknown[];
}

/** One `message_stream_cursors` entry: the position a run consumed a stream through. */
export interface MessageStreamCursor {
  /** The stream's name. */
  readonly stream_name: string;
  /** The last position the run consumed. */
  readonly through_position: number;
}

/** One `message_stream_waits` entry: a stream a receive waits on. */
export interface MessageStreamWait {
  /** The stream's name. */
  readonly stream_name: string;
  /** The position the receive waits after: the stream's cursor. */
  readonly after_position: number;
}

/** What a run's message streams send with a workflow task completion. */
export interface MessageStreamProgress {
  /** Each stream's consumed position, as `message_stream_cursors` entries. */
  readonly cursors: readonly MessageStreamCursor[];
  /** Each stream a `receive` waits on, as `message_stream_waits` entries. */
  readonly waits: readonly MessageStreamWait[];
}

/**
 * The schedule fire that started a run, from its `ScheduleTriggered` event.
 * See {@link WorkflowContext.scheduleOrigin}.
 */
export interface ScheduleOrigin {
  /** The schedule's id in the run's namespace. */
  readonly scheduleId: string;
  /**
   * The time the scheduler evaluated, as the Server recorded it (RFC 3339):
   * the jittered fire time of a tick, or the enumerated time of a backfill.
   * It is not the run's start time. `null` for a fire recorded without
   * one, such as a manual trigger.
   */
  readonly occurrenceTime: string | null;
  /** Which of the schedule's fires started the run, counting from 1, or `null` when none was recorded. */
  readonly triggerNumber: number | null;
}

/** How close a run's history is to the Server's continue-as-new thresholds. */
export type HistoryBudgetPressure = 'ok' | 'approaching' | 'continue_as_new_recommended';

/** One measure of a run's history. */
export type HistoryBudgetDimension = 'event_count' | 'size_bytes' | 'fan_out';

/**
 * The Server's history budget for a run, as {@link WorkflowContext.historyBudget}
 * recorded it: the figures when the workflow task that made the reading
 * began.
 */
export interface HistoryBudget {
  /** The number of history events. */
  readonly eventCount: number;
  /** The Server's measure of the history's size, or `null` when it reported none. */
  readonly sizeBytes: number | null;
  /** The activities, children and other work the run opened, or `null` when the Server reported none. */
  readonly fanOut: number | null;
  /** Whether the history reached one of the Server's continue-as-new thresholds. */
  readonly continueAsNewRecommended: boolean;
  /** How close the history is to the thresholds, or `null` when the Server reported none. */
  readonly pressure: HistoryBudgetPressure | null;
  /** The measures behind `pressure`. */
  readonly pressureDimensions: readonly HistoryBudgetDimension[];
}

/** Options for `ctx.cancellationScope()`. */
export interface CancellationScopeOptions {
  /** A shielded scope is not cancelled when its parent is. */
  shieldParent?: boolean;
}

/** Options for {@link ScopeContext.cancel}. */
export interface ScopeCancelOptions {
  /**
   * How many seconds the scope has to end after the request: 1 to 3,600
   * (default 30). A longer time helps when all workers can be away for a
   * while: once it is over, the Server no longer delivers the cancellation,
   * and the run stays open.
   */
  cleanupTimeoutSeconds?: number;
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
function recordedActivityFailure(
  eventType: string,
  payload: Record<string, unknown>,
  activityType: string,
  decode: (payload: unknown) => unknown,
): ActivityFailure {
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
  const recordedDetails = source['details'] ?? (payload['exception'] as Record<string, unknown> | null | undefined)?.['details'];
  const failure: { failureType: string | null; nonRetryable: boolean; timeoutKind: string | null; details?: unknown } = { failureType, nonRetryable, timeoutKind };
  if (recordedDetails !== undefined && recordedDetails !== null) {
    failure.details = decode(recordedDetails);
  }
  const causes = eventType === 'ActivityFailed' ? (payload['exception'] as Record<string, unknown> | null | undefined)?.['causes'] : undefined;
  return new ActivityFailure(message, activityType, Array.isArray(causes) ? { ...failure, causes: (causes as ActivityFailureCause[]).map(({ type, message }) => ({ type, message })) } : failure);
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return value !== null && (typeof value === 'object' || typeof value === 'function') && typeof (value as { then?: unknown }).then === 'function';
}

function recordedTime(event: HistoryEvent): number | null {
  const at = typeof event.recorded_at === 'string' ? Date.parse(event.recorded_at) : Number.NaN;
  return Number.isFinite(at) ? at : null;
}

/** The failure a `ChildRunFailed`, `ChildRunCancelled` or `ChildRunTerminated` event records. */
function recordedChildFailure(eventType: string, payload: Record<string, unknown>, op: OpState): ChildWorkflowFailure {
  const workflowType = String(op.fields['workflow_type']);
  const exception = payload['exception'];
  const source = exception !== null && typeof exception === 'object' && !Array.isArray(exception) ? (exception as Record<string, unknown>) : {};
  const ended = eventType === 'ChildRunCancelled' ? 'cancelled' : eventType === 'ChildRunTerminated' ? 'terminated' : 'failed';
  const message = text(payload['message']) ?? text(source['message']) ?? `child workflow ${workflowType} ${ended === 'failed' ? 'failed' : `was ${ended}`}`;
  return new ChildWorkflowFailure(message, workflowType, {
    failureType: text(payload['exception_type']) ?? text(source['type']) ?? null,
    nonRetryable: payload['non_retryable'] === true || source['non_retryable'] === true,
    closedReason: (ended === 'cancelled' ? text(payload['closed_reason']) : null) ?? ended,
    childWorkflowId: op.identity ?? text(payload['child_workflow_instance_id']),
    childRunId: text(payload['child_workflow_run_id']),
  });
}

/** The admitted call a `ServiceCallStarted` records. */
function serviceCall(event: HistoryEvent): ServiceCall {
  const payload = event.payload;
  return Object.freeze({
    serviceCallId: String(payload['service_call_id']),
    status: text(payload['status']) ?? 'started',
    linkedWorkflowId: text(payload['linked_workflow_instance_id']),
    linkedRunId: text(payload['linked_workflow_run_id']),
  });
}

/** The failure a `ServiceCallFailed` or `ServiceCallCancelled` event records. */
function serviceOperationFailure(event: HistoryEvent, op: OpState): ServiceOperationFailure {
  const payload = event.payload;
  const cancelled = event.event_type === 'ServiceCallCancelled';
  const message = text(payload['message']) ?? `${op.label} ${cancelled ? 'was cancelled' : 'failed'}`;
  const namespace = text(op.fields['namespace']);
  return new ServiceOperationFailure(
    // The Server's text doesn't say which name it looked for.
    text(payload['exception_type']) === 'unknown_target' ? `${message} (${op.label} in ${namespace === null ? "the workflow's own namespace" : `the namespace ${namespace}`})` : message,
    {
      endpoint: String(op.fields['endpoint_name']),
      service: String(op.fields['service_name']),
      operation: String(op.fields['operation_name']),
      namespace,
    },
    {
      failureType: text(payload['exception_type']),
      closedReason: cancelled ? 'cancelled' : 'failed',
      outcome: text(payload['outcome']),
      serviceCallId: text(payload['service_call_id']),
    },
  );
}

/** The run's cooperative cancellation request. */
interface RunRequest {
  requestId: string;
  reason: string | null;
  delivered: boolean;
  cause: 'cancellation' | 'timeout';
  rootTimeout: boolean;
  recorded: CancellationRequest | null;
}

/** The request as a cancellation context (`durable-workflow.cancellation-context/v1` or `/v2`) records it. */
function recordedRequest(context: Record<string, unknown>): CancellationRequest | null {
  const { request_id: requestId, requester, source, lineage } = context;
  const requestedAt = new Date(String(context['requested_at']));
  const cleanupDeadlineAt = new Date(String(context['cleanup_deadline_at']));
  if (typeof requestId !== 'string' || typeof source !== 'string' || !isRecord(requester) || !Array.isArray(lineage) || Number.isNaN(requestedAt.getTime()) || Number.isNaN(cleanupDeadlineAt.getTime())) {
    return null;
  }
  return {
    requestId,
    reason: text(context['reason']),
    requester: { ...requester },
    source,
    requestedAt,
    cleanupDeadlineAt,
    lineage: lineage.filter(isRecord).map((entry) => ({ requestId: String(entry['request_id']), workflowId: String(entry['workflow_instance_id']), runId: String(entry['workflow_run_id']) })),
  };
}

/** The reason a recorded cancellation request carries, if any. */
function recordedReason(payload: Record<string, unknown>): string | null {
  const direct = text(payload['reason']);
  if (direct !== null) {
    return direct;
  }
  const cancellation = payload['cancellation'];
  if (cancellation !== null && typeof cancellation === 'object') {
    const root = (cancellation as Record<string, unknown>)['root_context'];
    if (root !== null && typeof root === 'object') {
      return text((root as Record<string, unknown>)['reason']);
    }
  }
  return null;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** The result an `ExternalSignalDelivered` or `ExternalSignalFailed` event records. */
function externalSignalResult(event: HistoryEvent): ExternalSignalResult {
  const payload = event.payload;
  const delivered = event.event_type === 'ExternalSignalDelivered';
  return Object.freeze({
    delivered,
    outcome: text(payload['outcome']) ?? (delivered ? 'delivered' : 'rejected'),
    reason: text(payload['reason']),
    message: text(payload['message']),
    targetWorkflowId: text(payload['target_workflow_instance_id']) ?? '',
    targetRunId: text(payload['target_workflow_run_id']),
    signalName: text(payload['signal_name']) ?? '',
    targetCommandId: text(payload['target_command_id']),
    targetSignalId: text(payload['target_signal_id']),
    requestId: text(payload['request_id']),
    retained: payload['retained'] === true,
  });
}

/** Whether `event` is a signal or an update that the Server applied when it handed out a task. */
function isArrival({ event_type: type }: HistoryEvent): boolean {
  return type === 'SignalApplied' || type === 'UpdateApplied';
}

/** Whether a task's completion records `event` behind its steps: the answer to an update, or a condition that it found true. */
function isTaskOutcome({ event_type: type }: HistoryEvent): boolean {
  return type === 'UpdateCompleted' || type === 'ConditionWaitSatisfied';
}

/** The events that end a local activity. Its own task goes on from them. */
const LOCAL_ENDS: ReadonlySet<string> = new Set(['ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'ActivityCancelled']);

const DELIVERY_EVENTS: ReadonlySet<string> = new Set(['CancellationScopeDeliveryPrepared', 'CooperativeCancellationDelivered']);

/** A scope's or the run's cancellation, from its request to its delivery. */
const CANCELLATION_EVENTS: ReadonlySet<string> = new Set([...DELIVERY_EVENTS, 'CancellationScopeRequested', 'CancellationScopeDelivered', 'CooperativeCancellationRequested']);

/** Outcomes that Native records by itself, also while a workflow task is leased. */
const OUTSIDE_OUTCOMES: ReadonlySet<string> = new Set([
  'ActivityCompleted',
  'ActivityFailed',
  'ActivityTimedOut',
  'TimerFired',
  'ChildRunCompleted',
  'ChildRunFailed',
  'ChildRunCancelled',
  'ChildRunTerminated',
  'ServiceCallCompleted',
  'ServiceCallFailed',
  'ServiceCallCancelled',
  'SelectionResolved',
]);

/** What ends an activity or a timer. */
const OPERATION_OUTCOMES: ReadonlySet<string> = new Set(['ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'ActivityCancelled', 'TimerFired', 'TimerCancelled']);

const FULFILLING_OUTCOMES: ReadonlySet<string> = new Set(['ActivityCompleted', 'TimerFired', 'ChildRunCompleted', 'SignalApplied']);

function isOutsideOutcome(event: HistoryEvent): boolean {
  return OUTSIDE_OUTCOMES.has(event.event_type) && !writtenByTask(event);
}

/** What became of a pending cancellation; `recorded` when the delivery is now in history and is replayed from there. */
type Delivery = 'none' | 'delivered' | 'recorded' | 'waiting' | 'released';

/**
 * History has an outcome before something that this run did without seeing the
 * outcome. The task replays cold.
 */
export class OutdatedRunError extends Error {
  constructor() {
    super('an operation finished while the last task ran; the run has to replay it');
    this.name = 'OutdatedRunError';
  }
}

/**
 * What a cancellation of the scope settles beside `boundary`, without the
 * operations in `cancelled`: each may have finished before the delivery.
 */
function uncertainOperations(scope: ScopeState, boundary: Boundary, cancelled: ReadonlySet<number> | undefined): DurablePromise<unknown>[] {
  const open = [...scope.ops].filter((op) => op !== boundary.op && op.seq !== null && cancelled?.has(op.seq) !== true).map((op) => op.promise);
  const nested = [...scope.combinators].filter((combinator) => combinator !== boundary.combinator).map((combinator) => combinator.handle);
  const uncertain = open.length === 0 ? [] : [...open, ...nested].filter((promise) => !inspect(promise).settled);
  return [...scope.children].reduce((all, child) => (child.shieldParent ? all : [...all, ...uncertainOperations(child, boundary, cancelled)]), uncertain);
}

/** The groups that are still open after they lost a race. Workflow code may await one, though no delivery names it. */
function losingGroups(scope: ScopeState): DurablePromise<unknown>[] {
  return [...scope.combinators].flatMap((race) => (race.type === 'selection' && race.done ? race.members.flatMap(({ group }) => (group === null || group.done ? [] : [group.handle])) : []));
}

/** The operations and groups that are still open after they lost a race, and that workflow code awaits. */
function awaitedLosers(scopes: readonly ScopeState[]): Waitable[] {
  const races = scopes.flatMap(({ combinators }) => [...combinators]).filter(({ type, done }) => type === 'selection' && done);
  const losers = races.flatMap(({ members }) => members.flatMap(({ group, op }): Waitable[] => (group !== null ? [{ promise: group.handle, label: group.label, waitsFor: group }] : op !== null ? [op] : [])));
  return losers.filter(({ promise }) => consumed(promise) && !inspect(promise).settled);
}

/** The open members of a group or selection, nested groups included, unless only one operation is open: its outcome ends the wait. */
function uncertainMembers(combinator: CombinatorState): DurablePromise<unknown>[] {
  const operations = (current: CombinatorState): number => current.members.reduce((open, member) => open + (member.group !== null ? operations(member.group) : member.settled ? 0 : 1), 0);
  return operations(combinator) > 1 ? openMembers(combinator) : [];
}

function openMembers(combinator: CombinatorState): DurablePromise<unknown>[] {
  return combinator.members.flatMap((member) => {
    if (member.settled) {
      return [];
    }
    return member.group !== null ? [member.group.handle, ...openMembers(member.group)] : member.op !== null ? [member.op.promise] : [];
  });
}

function article(noun: string): string {
  return `${/^[aeiou]/.test(noun) ? 'an' : 'a'} ${noun}`;
}

/** Whether `events`, recorded since a run delivered a cancellation, hold an outcome from before the delivery. */
function overtakenDelivery(events: readonly HistoryEvent[]): boolean {
  const delivery = events.findIndex((event) => DELIVERY_EVENTS.has(event.event_type));
  return events.slice(0, Math.max(delivery, 0)).some(isOutsideOutcome);
}

/** The failed run a redriven run continues, from its `WorkflowStarted`, or null for any other run. */
function redriveSource(started: HistoryEvent): string | null {
  return started.payload?.['recovery_kind'] === 'redrive' ? text(started.payload['continued_from_run_id']) : null;
}

/** The run a redrive copied `event` from, or null for an event this run recorded. */
function reusedFrom(event: HistoryEvent): string | null {
  const source = event.payload?.['reused_from_run_id'];
  return source === undefined || source === null ? null : String(source);
}

/** Whether a workflow task wrote the event: one of its steps, or an outcome its completion recorded. */
function writtenByTask(event: HistoryEvent): boolean {
  return isRecordEvent(event) || isArrival(event) || isTaskOutcome(event) || isLocalRecord(event.payload ?? {});
}

/** Whether a recorded `ActivityScheduled` is a local activity's. */
function isLocalRecord(payload: Record<string, unknown>): boolean {
  return payload['local_activity'] === true || payload['execution_mode'] === 'local';
}

/** The local activity a recorded event names, for nondeterminism messages. */
function recordedLabel(event: HistoryEvent): string {
  if (event.event_type === 'ActivityScheduled') {
    return `${isLocalRecord(event.payload) ? 'local activity' : 'activity'} ${String(event.payload['activity_type'])}`;
  }
  return event.event_type;
}

/**
 * The `record_local_activity` fields a local activity's options set, or the
 * reason the options cannot be sent. A local activity runs in the workflow
 * worker, so the options that route a task (`taskQueue`,
 * `scheduleToStartTimeout`) do not apply, and Native refuses a report that
 * breaks its timeout ordering or retry limits after the activity has run.
 */
function localActivityFields(options: Readonly<ActivityOptions> | undefined): { fields: Record<string, unknown> } | { refusal: string } {
  const given = options ?? {};
  const refusal = localRoutingRefusal(given) ?? localTimeoutRefusal(given);
  if (refusal !== null) {
    return { refusal };
  }
  const fields = localTimeoutFields(given);
  const retry = given.retryPolicy;
  if (retry !== undefined) {
    const policy = localRetryPolicy(retry);
    if ('refusal' in policy) {
      return policy;
    }
    fields['retry_policy'] = policy.policy;
  }
  return { fields };
}

/** Why a local activity's routing or cancellation options cannot be sent, or null. */
function localRoutingRefusal(given: Readonly<ActivityOptions>): string | null {
  if (given.taskQueue !== undefined) {
    return 'it sets a task queue; a local activity runs in the workflow worker and takes no queue';
  }
  if (given.workerSession !== undefined) {
    return 'it sets a worker session; a local activity runs in the workflow worker and cannot join a worker session';
  }
  if (given.scheduleToStartTimeout !== undefined) {
    return 'it sets a schedule-to-start timeout; a local activity is never queued';
  }
  if (given.cancellationPolicy === 'abandon') {
    return "it sets cancellationPolicy 'abandon'; a local activity cannot outlive the workflow task that runs it";
  }
  return null;
}

/** Why a local activity's timeouts break Native's ordering, or null. */
function localTimeoutRefusal(given: Readonly<ActivityOptions>): string | null {
  const start = given.startToCloseTimeout;
  const close = given.scheduleToCloseTimeout;
  const heartbeat = given.heartbeatTimeout;
  if (start !== undefined && close !== undefined && close < start) {
    return `its schedule-to-close timeout (${close}s) is shorter than its start-to-close timeout (${start}s)`;
  }
  if (start !== undefined && heartbeat !== undefined && heartbeat > start) {
    return `its heartbeat timeout (${heartbeat}s) is longer than its start-to-close timeout (${start}s)`;
  }
  return null;
}

/** The timeout fields of a local activity, with the default start-to-close timeout when none is set. */
function localTimeoutFields(given: Readonly<ActivityOptions>): Record<string, unknown> {
  const fields: Record<string, unknown> = {};
  const start = given.startToCloseTimeout;
  const close = given.scheduleToCloseTimeout;
  const heartbeat = given.heartbeatTimeout;
  if (start === undefined && close === undefined && heartbeat === undefined) {
    fields['start_to_close_timeout'] = DEFAULT_LOCAL_START_TO_CLOSE_SECONDS;
  }
  for (const [value, field] of [
    [start, 'start_to_close_timeout'],
    [close, 'schedule_to_close_timeout'],
    [heartbeat, 'heartbeat_timeout'],
  ] as const) {
    if (value !== undefined) {
      fields[field] = value;
    }
  }
  return fields;
}

/** A local activity's `retry_policy` field, or why Native would refuse it. */
function localRetryPolicy(retry: NonNullable<ActivityOptions['retryPolicy']>): { policy: Record<string, unknown> } | { refusal: string } {
  const attempts = retry.maxAttempts ?? 1;
  if (attempts > MAX_LOCAL_ATTEMPTS) {
    return { refusal: `it allows ${attempts} attempts; Native records at most ${MAX_LOCAL_ATTEMPTS} for a local activity` };
  }
  const backoff = retry.backoffSeconds ?? [];
  if (backoff.length > attempts - 1) {
    return { refusal: `its retry policy lists ${backoff.length} backoff entries for ${attempts - 1} possible retries` };
  }
  if (backoff.some((seconds) => seconds > MAX_LOCAL_BACKOFF_SECONDS)) {
    return { refusal: `a backoff entry exceeds ${MAX_LOCAL_BACKOFF_SECONDS} seconds` };
  }
  const types = retry.nonRetryableErrorTypes ?? [];
  if (new Set(types.map(phpTrim)).size !== types.length || types.some((type) => phpTrim(type) === '')) {
    return { refusal: 'its non-retryable error types repeat a type or name an empty one' };
  }
  return { policy: { max_attempts: 1, ...retryPolicyField(retry) } };
}

const LOCAL_OUTCOMES: ReadonlySet<string> = new Set(['completed', 'failed', 'timed_out']);

/**
 * Checks a local activity route's report and returns the command fields it
 * sets, with the message and failure type trimmed as Native records them.
 */
function localReportFields(report: LocalActivityReport): Record<string, unknown> {
  if (report === null || typeof report !== 'object' || !LOCAL_OUTCOMES.has(report.outcome) || !Array.isArray(report.attempts) || report.attempts.length === 0) {
    throw new Error('the local activity route returned a report without an outcome and its attempts');
  }
  const last = report.attempts[report.attempts.length - 1];
  if (last === undefined || last === null || last.outcome !== report.outcome) {
    throw new Error("the local activity route's last attempt does not end with the report's outcome");
  }
  const fields: Record<string, unknown> = { outcome: report.outcome, attempts: report.attempts };
  if (report.outcome === 'completed') {
    if (!('result' in report)) {
      throw new Error('the local activity route reported a completion without a result');
    }
    fields['result'] = report.result ?? null;
    return fields;
  }
  const message = typeof report.message === 'string' ? phpTrim(report.message) : '';
  if (message === '') {
    throw new Error('the local activity route reported a failure without a message');
  }
  fields['message'] = message;
  const type = typeof report.exception_type === 'string' ? phpTrim(report.exception_type) : '';
  if (type !== '') {
    fields['exception_type'] = type;
  }
  fields['non_retryable'] = report.non_retryable === true;
  if (report.outcome === 'timed_out') {
    if (typeof report.timeout_kind !== 'string') {
      throw new Error('the local activity route reported a timeout without its kind');
    }
    fields['timeout_kind'] = report.timeout_kind;
  } else if (report.failure_details !== undefined && report.failure_details !== null) {
    fields['failure_details'] = report.failure_details;
  }
  return fields;
}

/**
 * The terminal event payload Native records for a failed or timed-out local
 * activity, so the failure workflow code sees live equals the one replay
 * builds from history.
 */
function localFailurePayload(fields: Record<string, unknown>): Record<string, unknown> {
  if (fields['outcome'] === 'timed_out') {
    return { message: fields['message'], exception_class: fields['exception_type'] ?? null, timeout_kind: fields['timeout_kind'] };
  }
  const payload: Record<string, unknown> = { message: fields['message'], exception_type: fields['exception_type'] ?? null, non_retryable: fields['non_retryable'] === true };
  if (fields['failure_details'] !== undefined) {
    payload['exception'] = { details: fields['failure_details'], details_payload_codec: 'avro' };
  }
  return payload;
}

/** The state of one workflow run as a worker replays it. Not exported from the package. */
class RunCore {
  /** Event types this SDK doesn't know, which replay passed over. */
  readonly passedOver = new Set<string>();
  /** The steps whose recorded arguments can't be read, and why. */
  readonly notCompared: string[] = [];
  #argumentsChanged = false;
  readonly #options: WorkflowRunOptions;
  readonly #scheduler: MacrotaskScheduler;
  #definition: WorkflowDefinition<readonly unknown[], unknown> | null;
  #history: HistoryEvent[] = [];
  #index = new HistoryIndex();
  #cursor = 0;
  #startIndex = 0;
  /** What `ctx.now()` returns: the latest time of a result the workflow has received, or null while no time is known. */
  #now: number | null = null;
  /**
   * The history sequences of the activity results a redrive copied from the
   * failed run without their `ActivityScheduled`. Each records its step and
   * settles it: replay matches the step against it, then applies it.
   */
  readonly #reusedResults = new Set<number>();
  /** The reused results whose step replay has matched; they are applied next. */
  readonly #reusedMatched = new Set<number>();
  /**
   * One past the last event an earlier workflow task wrote: a recorded step,
   * or a signal, update or condition outcome a completion recorded. While
   * the cursor has not passed it, workflow code runs where it ran before.
   */
  #horizon = 0;
  /** Operations that a delivery ended and whose outcome may come before it in history. */
  #unread: DurablePromise<unknown>[] = [];
  #unreadObserved = false;
  /** The last event before the Server closed the run by itself, or the end of history. */
  #observable = 0;
  /** The highest sequence of a step other than an update reply. The next task's steps count from it. */
  #authored = 0;
  /** The sequence counter of the steps this task sends, or null before its first one. */
  #live: number | null = null;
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
  #completion: { kind: 'completed'; result: unknown } | { kind: 'failed'; error: unknown } | { kind: 'continued' } | null = null;
  /** When the task began, for `ctx.now()` after a condition that it finds true. */
  #taskStart: number | null = null;
  /** A query or an update validation: it decides nothing. */
  #readOnly = false;
  /** The routes of the task being processed, or the run's default routes. */
  #routes: WorkflowTaskRoutes | undefined;
  /** The code runs for the first time: no earlier task recorded anything after the event it goes on from. */
  #fresh = false;
  /** The task ends without steps: a delivery waits for history, or Native released the task. */
  #halt: 'waiting' | 'released' | null = null;
  /** The run's cooperative cancellation request, from CooperativeCancellationRequested. */
  #runRequest: RunRequest | null = null;
  /** The errors that gave workflow code this run's own cancellation or time limit. `fail_workflow` marks one that escapes unchanged. */
  readonly #interruptions = new WeakSet<object>();
  #handledUpdates = new Set<string>();
  #signalBuffer = new Map<string, unknown[][]>();
  /** Where history applied each signal, by its arguments. */
  readonly #appliedAt = new WeakMap<unknown[], number>();
  /** When each signal arrived, by its arguments. */
  readonly #signalTimes = new WeakMap<unknown[], number>();
  /** Received, unconsumed message stream messages by stream, in position order. */
  #streamMessages = new Map<string, MessageStreamMessage[]>();
  /** The highest consumed (or checkpointed) position of each stream. */
  #streamCursors = new Map<string, number>();
  /** The position each waiting `receive` waits after. */
  #streamWaits = new Map<string, number>();
  #signalHandlers = new Map<string, HandlerFunction>();
  #queryHandlers = new Map<string, HandlerFunction>();
  #updateHandlers = new Map<string, HandlerFunction>();
  #updateValidators = new Map<string, HandlerFunction>();
  /** The open signal and condition waits. */
  #messageWaits = new Set<OpState>();
  /** The `UpdateCompleted` of each update that was answered. */
  readonly #answers = new Map<string, HistoryEvent>();
  /** Applied updates whose handler the workflow has not set yet. */
  #unhandledUpdates: Array<{ event: HistoryEvent; answer: HistoryEvent | undefined }> = [];
  /** The conditions that this task found true and named, and that the workflow has not gone on from. */
  #trueConditions: OpState[] = [];
  /** The conditions that this task opened and named in one go. */
  #namedAtOnce: OpState[] = [];
  /** The recorded ends of conditions by the last event that the task had which found them true. */
  #foundTrue = new Map<number, HistoryEvent[]>();
  /** By the event of a condition that a task found true: the ends of the local activities that the task ran before. */
  readonly #localsBefore = new Map<number, HistoryEvent[]>();
  /** Where replay last went on from one. */
  #foundTrueAt = -1;
  /** Where a replay is while the task it replays ended early, because the next scope had to open in another task. */
  #scopeHeldAt = -1;
  /** The number of that scope, the first step of the other task. */
  #heldScope = 0;
  /** Waits that settled as they were created and sent nothing: a condition that already held, or a wait that took a signal applied earlier. */
  #heldWaits = new WeakMap<DurablePromise<unknown>, HeldWait>();
  /** Calls made in a scope that was already cancelled: rejected at once, never sent. */
  #notStarted = new WeakSet<DurablePromise<unknown>>();
  /** Each all-group by its handle, so a race can take a child group as a member. */
  #groupsByHandle = new WeakMap<DurablePromise<unknown>, CombinatorState>();
  /** Whether this task leaves the run's cancellation to the next one, after the steps that come before it. */
  #deliveryHeld = false;
  /** The recorded delivery whose group {@link #passReplacedGroup} has counted as one step. */
  #replacedGroup: HistoryEvent | null = null;
  #versions = new Map<string, { promise: DurablePromise<unknown>; staged: boolean }>();
  /** The staged patches this code supports. */
  readonly #stagedPatches: ReadonlySet<string>;
  /** The run's logical turns for the task being processed, when Native tracks them. */
  #turns: WorkflowTurns | undefined;
  readonly #turnCursor = new TurnCursor();
  /** The signals, by event, that a wait of the workflow took. */
  readonly #givenToWait = new Set<number>();
  /** The messages applied before the history cursor reached them. */
  readonly #appliedAhead = new Set<number>();
  /**
   * Local activities that this task called and workflow code hasn't seen the
   * end of. It sees them when it waits, because a replay settles the side
   * effects and versions beside them first too.
   */
  #dueLocals: DueLocal[] = [];
  /** Local activities of this task that the run's cancellation takes the place of, if it's delivered there. */
  #replacedLocals: DueLocal[] = [];
  /** Local activities by sequence, until history's terminal event for them is applied. */
  #locals = new Map<number, { promise: DurablePromise<unknown>; activityType: string; label: string; acknowledged: boolean; /** On replay: whether the run's cancellation held it back when it was called. */ heldBack?: boolean }>();
  /** What to say if text that was made from a step's promise is sent. */
  #madeText: { readonly say: () => string; readonly activation: number } | null = null;
  #localPromises = new Map<DurablePromise<unknown>, { readonly label: string; readonly call: CallSite }>();
  /** Signals sent to other workflows, by sequence, until their recorded outcome settles them. */
  #externalSignals = new Map<number, { promise: DurablePromise<unknown>; label: string; acknowledged: boolean }>();
  #externalPromises = new WeakSet<DurablePromise<unknown>>();
  /** The sequences of the service operation calls history records as admitted and still open. */
  #serviceCalls = new Set<unknown>();
  /** How many workflow stream directives the run has made. */
  #streamDirectives = 0;
  #resettle = false;
  /** The shields that are running, each by its place in the order of scopes and shields. */
  /** The open shields, each with the last step that the workflow had reached before it. */
  readonly #shields = new Map<number, number>();
  /** How many calls in a row ended at once because their scope was already cancelled. */
  #notStartedSteps = 0;
  /** Steps that start with a scope which can't open in this task, because it requests another scope's cancellation first, or because it is a query's replay. */
  #heldSlots: Slot[] = [];
  /** The steps that other branches reached while `#heldSlots` waited. A replay commits them after those. */
  #behindHeld: Slot[] = [];
  /** A scope, and the steps behind it, that open once the replay is past a delivery. */
  #afterDelivery: Slot[] = [];
  #opened = 0;
  #closed = false;
  /** The run was cancelled while a local activity ran, so this task ends in front of it, or behind its outcome. The next one replays cold. */
  #cut = false;
  #disposed = false;
  #refusal: WorkflowShapeError | null = null;
  #nondeterminism: NondeterminismError | null = null;
  #signalCleanup: SignalCleanup | null = null;
  readonly rootScope: ScopeState;
  /** What `ctx.now()` returned in 0.7.0: it also counted results that the workflow had not awaited. */
  #earlierNow: number | null = null;
  readonly #earlierClock: boolean;
  /** Whether workflow code read a time that 0.7.0 would have read differently. */
  clocksDiffer = false;

  constructor(definition: WorkflowDefinition<readonly unknown[], unknown>, options: WorkflowRunOptions, earlierClock = false) {
    if (definition === null || typeof definition !== 'object' || definition.kind !== 'workflow') {
      throw new TypeError('WorkflowRun needs a definition from defineWorkflow(name, run)');
    }
    this.#definition = definition;
    this.#options = options;
    this.#earlierClock = earlierClock;
    this.#stagedPatches = checkStagedPatchIds('stagedPatchIds', options.stagedPatchIds ?? []);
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

  /**
   * Runs `body` with the run's cooperative cancellation held back: while it
   * runs, a pending run cancellation is not delivered at the root awaits it
   * makes, as the Go, PHP, Python and Rust SDKs shield saga compensation.
   */
  async shielded<T>(body: () => PromiseLike<T> | T): Promise<T> {
    const shield = ++this.#opened;
    this.#shields.set(shield, Math.max(this.#authored, this.#live ?? 0));
    try {
      return await body();
    } finally {
      this.#shields.delete(shield);
    }
  }

  /**
   * Where a step made in `scope` belongs: under a shield that began in a
   * cancelled scope, the nearest scope around that isn't cancelled, or the run.
   */
  #target(scope: ScopeState): ScopeState {
    for (let target: ScopeState | null = scope; target !== null; ) {
      let cancelled: ScopeState | null = target;
      while (cancelled !== null && !cancelled.delivered) {
        cancelled = cancelled.shieldParent ? null : cancelled.parent;
      }
      if (cancelled === null) {
        return target;
      }
      const from = cancelled.openedAt;
      if (![...this.#shields.keys()].some((shield) => shield > from)) {
        return scope;
      }
      target = cancelled.parent;
    }
    return scope;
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

  async activate(
    events: readonly HistoryEvent[],
    task?: TaskStart,
    routes?: WorkflowTaskRoutes,
    turns?: WorkflowTurns,
  ): Promise<ActivationResult> {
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
    if (turns !== undefined) {
      const problem = turnListProblem(turns.turns, events.length);
      if (problem !== null) {
        throw new Error(problem);
      }
      refuseUndeclaredPatches(events, this.#stagedPatches);
    }
    this.#settleUnread(events.slice(this.#history.length));
    this.#turns = turns;
    this.#turnCursor.load(turns?.turns ?? []);
    this.#checkArrivals(events);
    this.#ingest(events);
    this.#activation++;
    this.#taskStart = instant(task?.startedAt) ?? recordedTime(this.#history.at(-1) as HistoryEvent);
    this.#readOnly = task?.readOnly === true;
    this.#fresh = false;
    if (this.#heldSlots.length === 0) {
      this.#trueConditions = [];
    }
    this.#dueLocals = [];
    this.#deliveryHeld = false;
    this.#routes = routes ?? this.#options.routes;
    const run = this.#routes?.runLocalActivity;
    this.#replacedLocals = run === undefined ? [] : this.#replacedLocals.map((local) => ({ ...local, run }));
    this.#halt = null;
    this.#live = null;
    // Replies an earlier task sent are confirmed by events that are not matched.
    this.#outbox = this.#outbox.filter((entry) => entry.auto !== true && entry.unrecorded?.() !== true);
    this.#active = true;
    try {
      await this.#runTask();
      this.#refuseUnhandledUpdates();
      this.#checkLocalOutcomes();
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

  /** Starts the workflow on its first task, then replays history and settles until the task has nothing left to do. */
  async #runTask(): Promise<void> {
    // Where a task ended early for a delivery, a replay goes on from its true conditions first.
    this.#trueConditions.push(...this.#namedAtOnce.splice(0));
    if (!this.#started) {
      this.#started = true;
      this.#cursor = this.#startIndex + 1;
      this.#start();
      await this.#drain();
      // The first task runs the workflow up to its first step, then its messages, then sends the step.
      if (!(await this.#applyArrivals())) {
        await this.#settleTurn();
      }
    } else if (this.#heldSlots.length > 0) {
      // Before anything that history gained since: a replay opens the scope at this point too.
      const behind = [...this.#behindHeld, ...this.#slots];
      this.#slots = this.#heldSlots;
      this.#heldSlots = [];
      this.#behindHeld = [];
      await this.#commit(behind);
      await this.#settleTurn();
    }
    for (;;) {
      if (this.#scopeHeldAt === this.#cursor && this.#heldSlots.length === 0 && !this.#poisoned() && this.#goOnFromRecordedCondition()) {
        await this.#settleTurn();
        continue;
      }
      if (this.#trueConditions.length > 0 && this.#heldSlots.length === 0 && !this.#poisoned()) {
        if (this.#keepReplacedBefore(this.#trueConditions[0] as OpState)) {
          continue;
        }
        this.#goOnFromCondition(this.#trueConditions.shift() as OpState);
        await this.#settleTurn();
        continue;
      }
      if (this.#dueLocals.length > 0 && this.#heldSlots.length === 0 && !this.#poisoned() && !this.#aheadOfLocals()) {
        if ((this.#dueLocals[0] as DueLocal).first !== true && this.#nameTrueConditions((this.#dueLocals[0] as DueLocal).sequence)) {
          await this.#settleTurn();
          continue;
        }
        this.#enterTurnOf(undefined);
        const due = this.#dueLocals[0] as DueLocal;
        if (!(await this.#runLocals([due]))) {
          break;
        }
        this.#dueLocals.shift();
        due.end?.();
        this.#resettle = true;
        await this.#settleTurn();
        continue;
      }
      if (this.#heldSlots.length > 0) {
        this.#compareRecorded();
        break;
      }
      if (this.#unreadObserved) {
        await this.#checkUnread();
      }
      let step: 'stop' | 'settle' | 'next' | 'again' | 'apply' = this.#acknowledgeStep();
      if (step === 'settle') {
        // The turn that opened the wait ended there; the next one saw it settle.
        this.#turnCursor.enterAfter(this.#cursor);
      }
      const next = this.#history[this.#cursor];
      if (step === 'next' && next !== undefined && (isArrival(next) || this.#goesOnAfter(next)) && (await this.#applyArrivals())) {
        continue;
      }
      if (step === 'next' && (this.#unsentSteps().length === 0 || this.#cancellationAhead() || this.#deliversRunAt(next) || (next === undefined ? this.#deliversInPlace() : this.#replacesStep(next) || this.#deliversBetween(next)))) {
        const recorded = this.#deliveryBefore(next) ?? next;
        step = this.#deliveryStep(await (this.#deliverOvertaken(next) ?? this.#deliverCancellation(recorded)));
        if (step === 'settle') {
          this.#enterTurnOf(recorded);
        }
        if (step === 'again') {
          continue;
        }
      }
      if (step === 'next' && this.#goOnFromRecordedCondition()) {
        step = 'settle';
      }
      if (step === 'next') {
        step = this.#historyStep();
      }
      if (step === 'stop') {
        break;
      }
      if (step === 'apply') {
        const event = this.#history[this.#cursor++] as HistoryEvent;
        if (this.#appliedAhead.has(event.sequence) || this.#unseenByReader(event)) {
          continue;
        }
        await this.#chaosHops();
        this.#dropUnhandledUpdates(event);
        this.#enterTurnOf(event);
        this.#apply(event);
      }
      await this.#settleTurn();
    }
    if (!this.#poisoned() && !this.#disposed) {
      await this.#runSent(this.#outbox.filter(({ activation }) => activation === this.#activation));
    }
  }

  /**
   * Moves to the logical turn that runs workflow code after `event`: the turn
   * that recorded it when a workflow task wrote it, otherwise the first turn
   * that opened after it. Without an event, the turn this task holds.
   */
  #enterTurnOf(event: HistoryEvent | undefined): void {
    if (this.#turns === undefined) {
      return;
    }
    if (event === undefined) {
      this.#turnCursor.enterLast();
      return;
    }
    // Native records a selection's winner right after the outcome that won.
    const cause = event.event_type === 'SelectionResolved' ? (this.#history[event.sequence - 2] ?? event) : event;
    // The Server applies a task's messages before it opens the task's turn.
    if (writtenByTask(cause)) {
      this.#turnCursor.enterWriterOf(event.sequence);
    } else {
      this.#turnCursor.enterAfter(event.sequence);
    }
  }

  // ----------------------------------------------- signals and updates of a task

  /**
   * Whether history ends a workflow task with `event` or goes on in one: a
   * step, or something else that a completion or a delivery records.
   */
  #recordedByTask(event: HistoryEvent): boolean {
    return this.#isRecord(event) || DELIVERY_EVENTS.has(event.event_type) || isTaskOutcome(event);
  }

  /** Whether the workflow goes on from the step it waits for when `event` is applied. */
  #goesOnAfter(event: HistoryEvent): boolean {
    if (isArrival(event)) {
      return this.#takenByWait(event);
    }
    if (event.event_type === 'SelectionResolved' && (this.#selections.get(String(event.payload['selection_group_id']))?.winner ?? null) !== null) {
      return false; // the workflow went on when the winner settled
    }
    return WAKE_EVENTS.has(event.event_type) && !this.#recordedByTask(event) && !isLocalRecord(event.payload) && !CANCELLATION_EVENTS.has(event.event_type);
  }

  /** Whether `event` is an outcome from outside a workflow task, or a signal that a wait takes. */
  #endsWait(event: HistoryEvent): boolean {
    return isOutsideOutcome(event) || (isArrival(event) && this.#takenByWait(event));
  }

  /** Whether `event` is a signal that a wait of the workflow takes. */
  #takenByWait(event: HistoryEvent): boolean {
    const { sequence } = event.payload;
    const op = event.event_type === 'SignalApplied' && typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    return op !== undefined && !this.#passesSignalOn(op) && !this.#lostBefore(op, event);
  }

  /** Whether history decides the race of `op` before the signal `event`, so another member wins. */
  #lostBefore(op: OpState, event: HistoryEvent): boolean {
    const race = op.combinator?.type === 'selection' ? op.combinator.id : null;
    return race !== null && this.#unseenBefore(event, 'SelectionResolved', (payload) => payload['selection_group_id'] === race);
  }

  /** Whether history has such an event before `event`, which the workflow hasn't reached yet. */
  #unseenBefore(event: HistoryEvent, eventType: string, matches: (payload: Record<string, unknown>) => boolean): boolean {
    for (let index = this.#cursor; index < event.sequence - 1; index++) {
      const { event_type: type, payload } = this.#history[index] as HistoryEvent;
      if (type === eventType && matches(payload)) {
        return true;
      }
    }
    return false;
  }

  /**
   * The next signal or update from `from` on that the workflow sees before it
   * goes on: what the Server applied before the next step that history
   * records. A signal that a wait takes isn't one: the workflow goes on from it.
   */
  #nextArrival(from: number): HistoryEvent | undefined {
    for (let index = from; index < this.#history.length; index++) {
      const event = this.#history[index] as HistoryEvent;
      if (isArrival(event)) {
        if (!this.#appliedAhead.has(event.sequence) && !this.#takenByWait(event) && !this.#unseenByReader(event)) {
          return event;
        }
      } else if (this.#recordedByTask(event)) {
        return undefined;
      }
    }
    return undefined;
  }

  /** Applies the messages of a task, before the workflow goes on. Returns whether there were any. */
  async #applyArrivals(): Promise<boolean> {
    let event = this.#nextArrival(this.#cursor);
    if (event === undefined) {
      return false;
    }
    for (; event !== undefined && !this.#poisoned() && !this.#disposed; event = this.#nextArrival(this.#cursor)) {
      this.#appliedAhead.add(event.sequence);
      this.#dropUnhandledUpdates(event);
      this.#fresh ||= event.sequence > this.#horizon;
      this.#enterTurnOf(event);
      this.#apply(event);
      await this.#drain();
      const later = this.#nextArrival(this.#cursor);
      if (later !== undefined && this.#turnCursor.endedBefore(later.sequence)) {
        break; // the turn that had this message ended without a step
      }
    }
    await this.#settleTurn();
    return true;
  }

  /**
   * The Server applies messages only when it hands out a task. If the run went
   * on from an outcome without recording anything, a replay sees the new
   * messages before that outcome. The task then replays cold.
   */
  #checkArrivals(events: readonly HistoryEvent[]): void {
    if (this.#history.length === 0 || !Array.isArray(events)) {
      return;
    }
    const recorded = this.#history.findLastIndex((event) => this.#recordedByTask(event));
    const wentOn = (event: HistoryEvent): boolean => (isArrival(event) ? this.#givenToWait.has(event.sequence) : isOutsideOutcome(event));
    if (!this.#history.slice(recorded + 1).some(wentOn)) {
      return;
    }
    for (let index = this.#history.length; index < events.length; index++) {
      const event = events[index] as HistoryEvent;
      if (isArrival(event)) {
        throw new OutdatedRunError();
      }
      if (isRecordEvent(event) || isTaskOutcome(event) || event.event_type === 'MessageCursorAdvanced' || DELIVERY_EVENTS.has(event.event_type)) {
        return;
      }
    }
  }

  /** Runs the handler of an applied update, once the workflow has set it. */
  #applyUpdate(event: HistoryEvent, answer: HistoryEvent | undefined): void {
    const updateId = String(event.payload['update_id']);
    if (this.#handledUpdates.has(updateId)) {
      return;
    }
    this.#handledUpdates.add(updateId);
    if (this.#updateHandlers.has(String(event.payload['update_name']))) {
      this.#runUpdate(event, answer);
    } else {
      this.#unhandledUpdates.push({ event, answer });
    }
  }

  /** The task that applied an update ended before the workflow set a handler for it. */
  #dropUnhandledUpdates(next: HistoryEvent): void {
    if (this.#unhandledUpdates.length === 0 || (!isArrival(next) && !this.#goesOnAfter(next))) {
      return;
    }
    this.#unhandledUpdates = this.#unhandledUpdates.filter(({ event, answer }) => {
      if (!this.#history.slice(event.sequence, next.sequence - 1).some((between) => this.#recordedByTask(between))) {
        return true;
      }
      if (answer !== undefined && !failedUpdate(answer)) {
        const name = String(event.payload['update_name']);
        this.#nondeterministic(`history records that update ${name} succeeded, and the workflow sets no handler for it`, null, event.event_type);
      }
      return false;
    });
  }

  /** Answers the updates that the workflow has no handler for at the end of the task that applied them. */
  #refuseUnhandledUpdates(): void {
    if (this.#readOnly || this.halted || this.#cursor < this.#history.length) {
      return;
    }
    for (const { event, answer } of this.#unhandledUpdates.splice(0)) {
      if (answer === undefined) {
        const name = String(event.payload['update_name']);
        this.#pushReply(failUpdateCommand(String(event.payload['update_id']), new ApplicationFailure(`the workflow has no handler for update ${name}`, { type: 'UpdateHandlerNotRegistered', nonRetryable: true })));
      }
    }
  }


  // --------------------------------------------------------------- conditions

  /**
   * At the end of history: names each open condition that is true, and in a
   * race only the first one in member order. The workflow goes on from them in
   * this task. Before a local activity runs, that's only the conditions opened
   * `before` it: a replay goes by history. Returns whether it goes on.
   */
  #nameTrueConditions(before = Infinity): boolean {
    if (this.#readOnly || this.#completion !== null || this.#closed || this.#deliveryHeld) {
      return false;
    }
    this.#trueConditions.push(...this.#namedAtOnce.filter(({ seq }) => (seq as number) < before));
    this.#namedAtOnce = this.#namedAtOnce.filter(({ seq }) => (seq as number) >= before);
    const open = [...this.#messageWaits].filter((op) => op.condition !== null && op.seq !== null && op.seq < before && !op.condition.done).sort((left, right) => (left.seq as number) - (right.seq as number));
    const decided = new Set<CombinatorState>();
    const thrown: Array<{ op: OpState; error: unknown }> = [];
    for (const op of open) {
      const race = op.combinator?.type === 'selection' ? op.combinator : null;
      if (race !== null && (race.winner !== null || decided.has(race))) {
        continue;
      }
      const condition = op.condition as ConditionState;
      try {
        if (!condition.held && !condition.predicate()) {
          continue;
        }
      } catch (error) {
        thrown.push({ op, error });
        continue;
      }
      if (race !== null) {
        decided.add(race);
      }
      this.#nameCondition(op);
      this.#trueConditions.push(op);
    }
    if (this.#trueConditions.length > 0) {
      this.#fresh = true;
      this.#enterTurnOf(undefined);
      return true;
    }
    return this.#rejectConditions(thrown);
  }

  /** Tells the Server that the open condition `op` is true. */
  #nameCondition(op: OpState): void {
    const condition = op.condition as ConditionState;
    condition.done = true;
    condition.foundAt = this.#taskStart;
    this.#pushReply({ type: 'resolve_condition_wait', sequence: op.seq as number });
  }

  /**
   * Opens a condition that is true when the workflow reaches it. A task that
   * sends the opening names it right behind, and goes on from it like from the
   * others that it names: when it has read its history.
   */
  #commitHeld(op: OpState, sequence: number): void {
    const recorded = this.#nextRecord();
    this.#commitOp(op, sequence);
    if (recorded !== undefined) {
      (op.condition as ConditionState).passed = this.#openedAndNamed(recorded);
    } else if (!this.#readOnly && !this.#deliveryHeld) {
      this.#nameCondition(op);
      this.#namedAtOnce.push(op);
    }
  }

  /**
   * A condition that throws ends its wait for the workflow, and history doesn't
   * say so. Replay finds it where the workflow has nothing else to go on from.
   */
  #rejectConditions(thrown: ReadonlyArray<{ op: OpState; error: unknown }>): boolean {
    for (const { op, error } of thrown) {
      (op.condition as ConditionState).done = true;
      this.#messageWaits.delete(op);
      settle(op.promise, false, error);
    }
    return thrown.length > 0;
  }

  /** The open conditions that throw when they are evaluated now. */
  #throwingConditions(): Array<{ op: OpState; error: unknown }> {
    const thrown: Array<{ op: OpState; error: unknown }> = [];
    for (const op of this.#messageWaits) {
      if (op.condition === null || op.condition.done || op.condition.held || op.seq === null) {
        continue;
      }
      try {
        op.condition.predicate();
      } catch (error) {
        thrown.push({ op, error });
      }
    }
    return thrown;
  }

  /** The workflow goes on from a condition that this task found true. The time is the task's. */
  #goOnFromCondition(op: OpState): void {
    this.#endCondition(op, true, (op.condition as ConditionState).foundAt);
  }

  /**
   * Replays what a task did after the last event that it had: it went on from
   * the next condition it found true, before it saw what ended while it ran.
   * Local activities that it ran before ended first.
   */
  #goOnFromRecordedCondition(): boolean {
    const event = this.#nextFoundTrue();
    if (event === undefined) {
      return false;
    }
    const local = this.#localsBefore.get(event.sequence)?.find(({ sequence }) => sequence > this.#cursor && !this.#appliedAhead.has(sequence));
    if (local !== undefined && !this.#trueBefore(event, local)) {
      if (!this.#locals.has(local.payload['sequence'] as number)) {
        return false;
      }
      this.#appliedAhead.add(local.sequence);
      this.#enterTurnOf(local);
      this.#applySettlement(local);
      return true;
    }
    this.#appliedAhead.add(event.sequence);
    this.#foundTrueAt = this.#cursor;
    this.#enterTurnOf(event);
    this.#applyConditionSatisfied(event, event.payload['sequence']);
    return true;
  }

  /**
   * Whether the condition that `event` ends was true before the local activity
   * of `end` ran. A task looks at the conditions opened before a local activity
   * before it runs it, and names them behind it in history. One that the run's
   * cancellation held back ran because the workflow went on from a condition
   * found true, or took a step behind it, so it comes first.
   */
  #trueBefore(event: HistoryEvent, end: HistoryEvent): boolean {
    const sequence = event.payload['sequence'] as number;
    const condition = this.#ops.get(sequence)?.condition ?? null;
    const local = end.payload['sequence'] as number;
    if (condition === null || sequence > local || this.#locals.get(local)?.heldBack === true) {
      return false;
    }
    try {
      return condition.held || condition.predicate();
    } catch {
      return false;
    }
  }

  /** The next open condition that a task found true with the history up to here. Behind that, history first has the scopes that the task opened. */
  #nextFoundTrue(): HistoryEvent | undefined {
    for (const [had, events] of this.#foundTrue) {
      if (had > this.#cursor) {
        break;
      }
      const left = events.filter(({ sequence }) => sequence > this.#cursor && !this.#appliedAhead.has(sequence));
      if (left.length === 0) {
        this.#foundTrue.delete(had);
      }
      const next = left.find(({ payload }) => this.#ops.get(payload['sequence'] as number)?.condition?.done === false);
      if (next !== undefined) {
        return next;
      }
    }
    return undefined;
  }

  /** Ends a condition wait: true for its condition, false for its time limit. */
  #endCondition(op: OpState, holds: boolean, at: number | null): void {
    (op.condition as ConditionState).done = true;
    this.#messageWaits.delete(op);
    op.at = at;
    if (op.combinator === null) {
      this.#advanceOn(op.promise, at);
    }
    settle(op.promise, true, holds);
  }

  /**
   * Whether a read-only replay leaves `event` out: an outcome recorded after
   * the last committed turn. Applying it would run code, and decide patches, that the
   * run's next turn may run differently.
   */
  #unseenByReader(event: HistoryEvent): boolean {
    return (
      this.#readOnly &&
      this.#turns !== undefined &&
      (WAKE_EVENTS.has(event.event_type) || event.event_type.startsWith('Timer')) &&
      (!writtenByTask(event) || isArrival(event)) &&
      !this.#turnCursor.committed(event.sequence)
    );
  }

  /** Acknowledges matched replies: stop when the run is poisoned or disposed, settle when an opening settled a wait. */
  #acknowledgeStep(): 'stop' | 'settle' | 'next' {
    if (this.#poisoned() || this.#disposed) {
      return 'stop';
    }
    this.#acknowledge();
    if (this.#poisoned()) {
      return 'stop';
    }
    // An acknowledged opening settled a wait (it took a buffered signal).
    return this.#resettle ? 'settle' : 'next';
  }

  /** What a cancellation delivery leaves to do: settle after a delivery, or stop where the task halts. */
  #deliveryStep(delivery: Delivery): 'stop' | 'settle' | 'next' | 'again' {
    if (delivery === 'delivered') {
      return 'settle';
    }
    if (delivery === 'recorded') {
      return 'again';
    }
    if (delivery !== 'none') {
      this.#halt = delivery;
      return 'stop';
    }
    return 'next';
  }

  /**
   * The next history step: apply the event at the cursor, settle after a
   * condition ended at the end of history, or stop.
   */
  #historyStep(): 'stop' | 'settle' | 'apply' {
    if (this.#poisoned() || this.#cursor >= this.#history.length) {
      return !this.#poisoned() && (this.#dueLocals.length > 0 || this.#nameTrueConditions()) ? 'settle' : 'stop';
    }
    const event = this.#history[this.#cursor] as HistoryEvent;
    if (this.#isRecord(event)) {
      if (this.#unsentSteps().length === 0 && this.#rejectConditions(this.#throwingConditions())) {
        return 'settle';
      }
      this.#nondeterministic(
        `history records ${event.event_type} at sequence ${String(event.payload['sequence'] ?? 'none')}, which this workflow did not produce`,
        typeof event.payload['sequence'] === 'number' ? event.payload['sequence'] : null,
        event.event_type,
      );
      return 'stop';
    }
    return 'apply';
  }

  /**
   * Native records a local activity's schedule, attempts and outcome in one
   * completion, so a recorded local activity whose outcome history lacks was
   * started through the prepared local activity routes, by another SDK.
   * Continuing it would need those routes.
   */
  #checkLocalOutcomes(): void {
    if (this.#poisoned() || this.#disposed || this.#halt !== null || this.#cursor < this.#history.length) {
      return;
    }
    for (const [sequence, external] of this.#externalSignals) {
      if (external.acknowledged) {
        this.#refuse(
          new WorkflowShapeError(
            'unsupported_history_event',
            `history records ${external.label} at sequence ${sequence} without its outcome; Native records ExternalSignalDelivered or ExternalSignalFailed in the completion that sends the signal`,
          ),
        );
        return;
      }
    }
    for (const [sequence, local] of this.#locals) {
      if (local.acknowledged && !inspect(local.promise).settled) {
        this.#refuse(
          new WorkflowShapeError(
            'unsupported_history_event',
            `history records ${local.label} at sequence ${sequence} without its outcome; this SDK records a local activity's attempts and outcome together and cannot continue an attempt started through the prepared local activity routes`,
          ),
        );
        return;
      }
    }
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
    this.#index = new HistoryIndex();
    this.#definition = null;
    this.#signalBuffer.clear();
    this.#signalHandlers.clear();
    this.#queryHandlers.clear();
    this.#updateHandlers.clear();
    this.#updateValidators.clear();
    this.#messageWaits.clear();
    this.#answers.clear();
    this.#unhandledUpdates = [];
    this.#trueConditions = [];
    this.#namedAtOnce = [];
    this.#foundTrue.clear();
    this.#localsBefore.clear();
    this.#versions.clear();
    this.#locals.clear();
    this.#externalSignals.clear();
    this.#serviceCalls.clear();
    this.#reusedResults.clear();
    this.#reusedMatched.clear();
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
    const redrivenFrom = redriveSource(events[start] as HistoryEvent);
    for (let index = this.#history.length; index < events.length; index++) {
      const event = events[index] as HistoryEvent;
      if (index > start && reusedFrom(event) !== null) {
        this.#checkReused(event, index, redrivenFrom, events);
      }
      if (this.#settlesAtAdmission(event)) {
        this.#reusedResults.add(event.sequence);
      }
      this.#append(event);
      if (!isArrival(event) && (writtenByTask(event) || this.#reusedResults.has(event.sequence))) {
        this.#horizon = index + 1;
      }
      if (event.event_type === 'ConditionWaitSatisfied' && typeof event.payload['history_sequence'] === 'number') {
        // Its task may have delivered a cancellation before it looked at the conditions.
        const seen = Math.max(event.payload['history_sequence'], this.#index.lastDelivery);
        const ends = this.#index.localEndsAfter(event.payload['history_sequence']).filter((end) => end.sequence > seen);
        if (ends.length > 0) {
          this.#localsBefore.set(event.sequence, ends);
        }
        this.#foundTrue.set(seen, [...(this.#foundTrue.get(seen) ?? []), event]);
      }
      if (event.event_type === 'UpdateCompleted') {
        this.#answers.set(String(event.payload['update_id']), event);
      }
      this.#seedStreamCheckpoint(event);
    }
    this.#observable = observableEvents(events);
  }

  #append(event: HistoryEvent): void {
    this.#history.push(event);
    this.#index.add(event, { isStep: this.#isRecord(event), isDelivery: DELIVERY_EVENTS.has(event.event_type), isLocalEnd: LOCAL_ENDS.has(event.event_type) && isLocalRecord(event.payload) });
  }

  /**
   * A continued run's cursor checkpoints describe the instance's streams
   * before this run, so they count from the history's first task, before
   * any receive reports a wait: Native requires a wait to start at its
   * durable cursor. Native delivers them when the run starts.
   */
  #seedStreamCheckpoint(event: HistoryEvent): void {
    if (event.event_type !== 'SignalReceived' || event.payload['signal_name'] !== MESSAGE_STREAM_SIGNAL) {
      return;
    }
    const [delivery] = this.#recordedArgs(event.payload['arguments'], event);
    if (isRecord(delivery) && delivery['schema'] === MESSAGE_STREAM_CURSOR_SCHEMA) {
      this.#acceptMessageStream([delivery], event);
    }
  }

  /**
   * Takes one reserved delivery: a message, kept until a receive consumes
   * it unless the stream's cursor already passed it or it is already held,
   * or a cursor checkpoint, which moves the cursor and drops what it passed.
   * Anything else is ignored, as in the Python and Rust SDKs.
   */
  #acceptMessageStream(args: unknown[], event: HistoryEvent | undefined): void {
    const delivery = args.length === 1 ? args[0] : undefined;
    if (!isRecord(delivery)) {
      return;
    }
    const stream = delivery['stream_name'];
    if (typeof stream !== 'string') {
      return;
    }
    if (delivery['schema'] === MESSAGE_STREAM_CURSOR_SCHEMA) {
      const through = streamPosition(delivery['through_position'], 0);
      if (through !== null) {
        this.#streamCursors.set(stream, Math.max(through, this.#streamCursors.get(stream) ?? 0));
        const held = (this.#streamMessages.get(stream) ?? []).filter((message) => message.position > through);
        this.#streamMessages.set(stream, held);
      }
      return;
    }
    const messageId = delivery['message_id'];
    const position = streamPosition(delivery['position'], 1);
    if (delivery['schema'] !== MESSAGE_STREAM_SCHEMA || typeof messageId !== 'string' || position === null || !isRecord(delivery['payload_envelope'])) {
      return;
    }
    if (position <= (this.#streamCursors.get(stream) ?? 0)) {
      return;
    }
    const held = this.#streamMessages.get(stream) ?? [];
    if (held.some((message) => message.position === position || message.messageId === messageId)) {
      return;
    }
    const values = this.#recordedValue(delivery['payload_envelope'], event);
    const messageArgs = Array.isArray(values) ? [...(values as unknown[])] : values === null || values === undefined ? [] : [values];
    held.push(Object.freeze({ streamName: stream, messageId, position, args: Object.freeze(messageArgs) }));
    held.sort((left, right) => left.position - right.position);
    this.#streamMessages.set(stream, held);
  }

  /** Whether a received message of `stream` waits to be consumed. */
  streamPending(stream: string): boolean {
    return (this.#streamMessages.get(stream)?.length ?? 0) > 0;
  }

  /** The position a receive of `stream` waits after: the stream's cursor. */
  streamCursor(stream: string): number {
    return this.#streamCursors.get(stream) ?? 0;
  }

  /** Records, or clears, the wait a receive of `stream` reports with the completion. */
  setStreamWait(stream: string, after: number | null): void {
    if (after === null) {
      this.#streamWaits.delete(stream);
    } else {
      this.#streamWaits.set(stream, after);
    }
  }

  /** Consumes up to `max` held messages of `stream`, in position order, and moves its cursor past them. */
  takeStreamBatch(stream: string, max: number): MessageStreamMessage[] {
    const held = this.#streamMessages.get(stream) ?? [];
    const batch = held.splice(0, max);
    const last = batch.at(-1);
    if (last !== undefined) {
      this.#streamCursors.set(stream, last.position);
    }
    return batch;
  }

  /** The cursors and waits the run's next completion reports, by stream name. */
  messageStreamProgress(): MessageStreamProgress {
    const byName = (left: [string, number], right: [string, number]): number => (left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0);
    return {
      cursors: [...this.#streamCursors].sort(byName).map(([stream_name, through_position]) => ({ stream_name, through_position })),
      waits: [...this.#streamWaits].sort(byName).map(([stream_name, after_position]) => ({ stream_name, after_position })),
    };
  }

  /**
   * Checks an event a redrive copied from the failed run: it names that run,
   * and the run started as its redrive. A copied `ActivityCompleted` without
   * its `ActivityScheduled` records its step as well as the result.
   */
  #checkReused(event: HistoryEvent, index: number, redrivenFrom: string | null, events: readonly HistoryEvent[]): void {
    if (redrivenFrom === null || reusedFrom(event) !== redrivenFrom) {
      throw new Error(`history event ${index + 1} was reused from run ${String(reusedFrom(event))}, which this run was not redriven from`);
    }
    if (event.event_type !== 'ActivityCompleted') {
      return;
    }
    const sequence = event.payload['sequence'];
    const scheduled = events
      .slice(this.#startIndex + 1, index)
      .some((candidate) => candidate.event_type === 'ActivityScheduled' && candidate.payload['sequence'] === sequence);
    if (!scheduled) {
      this.#reusedResults.add(event.sequence);
    }
  }

  /**
   * Whether `event` both records a service operation call and settles it: the
   * workflow waits only for the admission, or the call ended with it.
   */
  #settlesAtAdmission(event: HistoryEvent): boolean {
    if (event.event_type === 'ServiceCallStarted') {
      if (!resumesAtAdmission(event)) {
        this.#serviceCalls.add(event.payload['sequence']);
        return false;
      }
      return true;
    }
    return event.event_type.startsWith('ServiceCall') && !this.#serviceCalls.has(event.payload['sequence']);
  }

  /**
   * Whether `event` records a step this worker sends: a record event, or a
   * reused activity result whose step replay has not matched yet. A condition
   * wait that opened again isn't one.
   */
  #isRecord(event: HistoryEvent): boolean {
    return isRecordEvent(event) || (this.#reusedResults.has(event.sequence) && !this.#reusedMatched.has(event.sequence));
  }

  /**
   * Whether workflow code is running where an earlier task already ran it:
   * outside a task, or before the cursor passes the last event an earlier
   * task wrote.
   */
  get replaying(): boolean {
    return !this.#active || (!this.#fresh && this.#cursor <= this.#horizon);
  }

  /** The run's workflow id, from the options or its `WorkflowStarted` event. */
  get workflowId(): string {
    return this.#options.workflowId ?? this.#startedField('workflow_instance_id');
  }

  /** The run's id, from the options or its `WorkflowStarted` event. */
  get runId(): string {
    return this.#options.runId ?? this.#startedField('workflow_run_id');
  }

  #startedField(field: string): string {
    const value = this.#history[this.#startIndex]?.payload[field];
    return typeof value === 'string' ? value : '';
  }

  /** Writes a log record through the run's sink, unless the run is replaying. A throwing sink is ignored. */
  log(level: LogLevel, message: string, fields: Record<string, unknown> | undefined): void {
    const sink = this.#options.logger;
    if (sink === undefined || this.#disposed || this.replaying) {
      return;
    }
    const write = sink[level];
    if (typeof write !== 'function') {
      return;
    }
    const record: Record<string, unknown> = {
      ...(fields !== null && typeof fields === 'object' ? fields : {}),
      workflowId: this.workflowId,
      runId: this.runId,
      workflowType: this.#definition?.name ?? '',
    };
    try {
      write.call(sink, String(message), record);
    } catch {
      // A log sink cannot fail the workflow task or change what it sends.
    }
  }

  #start(): void {
    const definition = this.#definition as WorkflowDefinition<readonly unknown[], unknown>;
    this.#now = instant(this.#options.startedAt);
    this.#earlierNow = this.#now;
    const ctx = new WorkflowContext(this, this.rootScope);
    // The executor turns a synchronous throw from a non-async workflow
    // function into a rejection, so both end in #finish as a failure.
    const promise = new Promise<unknown>((resolve) => {
      resolve(definition.run(ctx, ...snapshot([...(this.#options.input ?? [])])));
    });
    promise.then(
      (result) => this.#finish({ kind: 'completed', result: result === undefined ? null : snapshot(result) }),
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
          'the workflow function settled while no workflow task was running; workflow code awaited something outside history. Wait with ctx.sleep(), and use an activity for fetch and other I/O',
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
    // A commit can settle a durable promise itself (a side effect, a version,
    // a condition whose predicate holds); workflow code then runs again.
    do {
      this.#resettle = false;
      await this.#drain();
      await this.#commit();
    } while (this.#resettle && !this.#poisoned() && !this.#disposed);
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
      await Promise.resolve();
    }
  }

  // ------------------------------------------------------------------ intents

  /** Whether the workflow returned or failed, so that a step of another branch of it no longer counts. */
  get ended(): boolean {
    return this.#completion !== null && this.#completion.kind !== 'continued';
  }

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
          'a durable call was made while no workflow task was running; workflow code awaited something outside history. Wait with ctx.sleep(), and use an activity for fetch and other I/O',
        ),
      );
    }
    if (this.#completion !== null) {
      throw this.#poison(
        new WorkflowShapeError('operation_after_completion', 'a durable call was made after the workflow returned or continued as new; write `return ctx.continueAsNew(…)`, and await every durable call'),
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

  /**
   * Refuses a loop that goes on in a cancelled scope: each step there ends at
   * once, so the task would never end. A run that got past it replays as recorded.
   */
  #countNotStarted(scope: ScopeState): void {
    if (++this.#notStartedSteps > MAX_NOT_STARTED_STEPS && this.#nextRecord() === undefined) {
      throw this.#poison(
        new WorkflowShapeError(
          'cancelled_scope_loop',
          `the workflow made more than ${MAX_NOT_STARTED_STEPS} calls in cancellation scope ${String(scope.id)} after its cancellation arrived, and each one ended at once. Leave the scope when it is cancelled, or make the call in ctx.cancellationShield()`,
        ),
      );
    }
  }

  createOp(
    scope: ScopeState,
    member: { combinator: CombinatorState; member: MemberState } | null,
    kind: OpKind,
    fields: Record<string, unknown>,
    label: string,
    existing?: DurablePromise<unknown>,
  ): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const promise = existing ?? this.#track(new DurablePromise<unknown>());
    scope = member === null ? this.#target(scope) : scope;
    if (this.#delivered(scope)) {
      this.#countNotStarted(scope);
      settle(promise, false, this.#notStartedError(label, scope));
      this.#notStarted.add(promise);
      if (member !== null) {
        this.#memberNotStarted(member.combinator, member.member, promise);
      }
      return promise;
    }
    if (!scope.root) {
      this.#admitScopeMember(kind, member !== null, label);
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
      combinator: null,
      identity: null,
      cancelRequested: false,
      at: null,
      condition: null,
      replaced: false,
      call: kind === 'activity' ? callSite(WorkflowContext.prototype.activity) : kind === 'timer' ? callSite(WorkflowContext.prototype.sleep) : null,
    };
    this.#opsByPromise.set(promise, op);
    this.#refuseAsValue(promise, label, op.call);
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
      op.combinator = member.combinator;
      member.member.op = op;
      listen(promise, (fulfilled, value) => this.#memberSettled(member.combinator, member.member, fulfilled, value));
    } else {
      this.#slots.push({ type: 'op', op });
      this.#waitables.add(op);
    }
    return promise;
  }

  /** Whether the run's host lacks something that a new step needs. A recorded step replays anywhere. */
  #lacks(feature: HostFeature): boolean {
    return this.#options.missing?.includes(feature) === true;
  }

  /** Refuses, before anything is sent, a scope member that the Server does not admit. */
  #admitScopeMember(kind: OpKind, grouped: boolean, label: string): void {
    if (kind === 'service') {
      throw this.#poison(new WorkflowShapeError('unsupported_operation', `${label} cannot run in a cancellation scope: the Server does not admit a service operation there`));
    }
    if (kind === 'child' && grouped) {
      throw this.#poison(new WorkflowShapeError('unsupported_group_member', `${label} cannot be grouped in a cancellation scope: the Server does not admit a grouped child workflow there`));
    }
  }

  createGroup(scope: ScopeState, members: readonly unknown[], policy: GroupPolicy): DurablePromise<unknown> {
    this.#assertCanSchedule();
    scope = this.#target(scope);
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
      size: members.length,
      handle,
      label: policy === 'settle' ? 'ctx.allSettled()' : 'ctx.all()',
      decidedUnsent: false,
      resolving: false,
      alone: null,
      before: null,
      base: null,
      span: 0,
      id: null,
      winner: null,
      decidedAt: null,
      nested: false,
      done: false,
    };
    this.#slots.push({ type: 'combinator', combinator });
    scope.combinators.add(combinator);
    this.#waitables.add({ promise: combinator.handle, label: combinator.label, waitsFor: combinator });
    this.#groupsByHandle.set(handle, combinator);
    members.forEach((member, index) => {
      this.#attachMember(combinator, index, null, member);
    });
    return handle;
  }

  createSelection(scope: ScopeState, members: SelectionMembers, mode: SelectionMode): SelectionHandle<unknown> {
    this.#assertCanSchedule();
    scope = this.#target(scope);
    const entries: Array<readonly [string, unknown]> = Array.isArray(members)
      ? (members as ReadonlyArray<readonly [string, unknown]>).slice()
      : Object.entries(members as Record<string, unknown>);
    const label = mode === 'race' ? 'ctx.race()' : 'ctx.any()';
    if (entries.length !== 2) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_selection_shape',
          `${label} takes exactly two members; Native selections have two`,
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
      size: entries.length,
      handle: undefined as unknown as DurablePromise<unknown>,
      label,
      decidedUnsent: false,
      resolving: false,
      alone: null,
      before: null,
      base: null,
      span: 0,
      id: null,
      winner: null,
      decidedAt: null,
      nested: false,
      done: false,
    };
    const handle = this.#track(
      new SelectionHandle<unknown>(() => guarded(this, () => this.cancelLosers(combinator), () => this.inert<void>())),
    );
    (combinator as { handle: DurablePromise<unknown> }).handle = handle;
    this.#slots.push({ type: 'combinator', combinator });
    scope.combinators.add(combinator);
    this.#waitables.add({ promise: combinator.handle, label: combinator.label, waitsFor: combinator });
    entries.forEach(([key, member], index) => {
      this.#attachMember(combinator, index, key, member);
    });
    if (combinator.members.every((member) => member.op !== null || member.group !== null)) {
      this.#checkPair(combinator);
    }
    this.#watchLosers(combinator);
    return handle;
  }

  #attachMember(combinator: CombinatorState, index: number, key: string | null, member: unknown): void {
    const state: MemberState = { index, key, op: null, held: false, heldKind: 'condition', heldAt: null, notStarted: false, group: null, settled: false, fulfilled: false, value: undefined };
    combinator.members.push(state);
    if (member instanceof DurablePromise) {
      this.#attachPromiseMember(combinator, state, member as DurablePromise<unknown>);
      return;
    }
    if (typeof member === 'function') {
      this.#attachBranchMember(combinator, state, member as (member: MemberContext) => unknown);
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

  /** Attaches a durable promise member: an operation of this run, a child group, or a wait that already held. */
  #attachPromiseMember(combinator: CombinatorState, state: MemberState, member: DurablePromise<unknown>): void {
    const op = this.#opsByPromise.get(member);
    if (op === undefined) {
      this.#attachOpenMember(combinator, state, member);
      return;
    }
    this.#checkMemberOp(combinator, state.index, op);
    const slot = this.#slots.findIndex((candidate) => candidate.type === 'op' && candidate.op === op);
    if (slot >= 0) {
      this.#slots.splice(slot, 1);
    }
    this.#waitables.delete(op);
    op.role = 'member';
    op.combinator = combinator;
    state.op = op;
    listen(op.promise, (fulfilled, value) => this.#memberSettled(combinator, state, fulfilled, value));
  }

  /** Attaches a durable promise member that is not an operation: a child group or a wait that already held, else refuses it. */
  #attachOpenMember(combinator: CombinatorState, state: MemberState, member: DurablePromise<unknown>): void {
    const index = state.index;
    const group = this.#groupsByHandle.get(member);
    if (group !== undefined && combinator.type === 'selection') {
      this.#attachGroupMember(combinator, state, group);
      return;
    }
    const held = this.#heldWaits.get(member);
    if (held !== undefined) {
      // The wait already held: it settles at once and sends nothing.
      if (held.kind === 'signal') {
        this.#checkSignalMember(combinator, index, held.label, held.timed);
      }
      state.held = true;
      state.heldKind = held.kind;
      state.heldAt = held.at;
      if (held.kind === 'signal' && combinator.winner !== null) {
        // The loser of two waits: its signal goes to the next wait.
        const args = inspect(member).value as unknown[];
        this.#signalBuffer.set(held.name, [args, ...(this.#signalBuffer.get(held.name) ?? [])]);
      }
      this.#memberSettled(combinator, state, true, inspect(member).value);
      return;
    }
    if (this.#notStarted.has(member)) {
      this.#memberNotStarted(combinator, state, member);
      return;
    }
    if (this.#externalPromises.has(member)) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_group_member',
          `${combinator.label} member ${index} is a signal to another workflow; Native has no group or selection leaf for signal_external_workflow. Await it before or after the combinator`,
        ),
      );
    }
    if (this.#localPromises.has(member)) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_group_member',
          `${combinator.label} member ${index} is a local activity; it runs and settles inside the workflow task, so Native has no group or selection leaf for it. Await it before or after the combinator`,
        ),
      );
    }
    throw this.#poison(
      new WorkflowShapeError(
        'unsupported_group_member',
        `${combinator.label} member ${index} is not an activity or timer of this run; nested combinators and scopes are not members`,
      ),
    );
  }

  /** Settles a member whose scope was already cancelled with that cancellation; nothing is sent for it. */
  #memberNotStarted(combinator: CombinatorState, state: MemberState, member: DurablePromise<unknown>): void {
    state.held = true;
    state.notStarted = true;
    this.#memberSettled(combinator, state, false, inspect(member).value);
  }

  /** Refuses an operation that cannot be a member of the combinator. */
  #checkMemberOp(combinator: CombinatorState, index: number, op: OpState): void {
    if (op.kind === 'service') {
      throw this.#poison(
        new WorkflowShapeError('unsupported_group_member', `${combinator.label} member ${index} is ${op.label}; Native runs a service operation only by itself. Await each one, or call it from a child workflow`),
      );
    }
    if (op.kind === 'signal') {
      this.#checkSignalMember(combinator, index, op.label, op.fields['timeout_seconds'] !== undefined);
    }
    if (op.role !== 'standalone' || op.seq !== null || inspect(op.promise).settled) {
      throw this.#poison(
        new WorkflowShapeError(
          'group_member_already_started',
          `${combinator.label} member ${index} (${op.label}) was already sent, settled or claimed; create members in the activation that calls the combinator`,
        ),
      );
    }
    if (op.kind === 'child' && !combinator.scope.root) {
      throw this.#poison(
        new WorkflowShapeError('unsupported_group_member', `${combinator.label} member ${index} (${op.label}) cannot be grouped in a cancellation scope: the Server does not admit a grouped child workflow there`),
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
  }

  /** Refuses a signal wait with a timeout, and any signal wait in an all-group. */
  #checkSignalMember(combinator: CombinatorState, index: number, label: string, timed: boolean): void {
    if (timed) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_group_member',
          `${combinator.label} member ${index} is ${label} with a timeout; a timed signal wait is not a combinator member (race an untimed wait instead)`,
        ),
      );
    }
    if (combinator.type === 'group') {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_group_member',
          `${combinator.label} member ${index} is ${label}; Native does not admit a signal wait in an all-group (a race can take one)`,
        ),
      );
    }
  }

  /** Attaches a member branch `(m) => ...`, which settles the member when it returns or throws. */
  #attachBranchMember(combinator: CombinatorState, state: MemberState, member: (member: MemberContext) => unknown): void {
    const context = new MemberContext(this, combinator.scope, combinator, state);
    let result: unknown;
    try {
      result = member(context);
    } catch (error) {
      result = Promise.reject(error);
    }
    Promise.resolve(result).then(
      (value) => this.#memberSettled(combinator, state, true, value),
      (error: unknown) => this.#memberSettled(combinator, state, false, error),
    );
  }

  /**
   * A child all-group as a selection member: Native sends its children as
   * the member's leaves and resolves the member when the last child
   * completes, or at the first failure.
   */
  #attachGroupMember(combinator: CombinatorState, state: MemberState, group: CombinatorState): void {
    if (group.base === null && group.done && group.members.some((member) => member.notStarted)) {
      // Its scope was already cancelled, so nothing of the group is sent.
      this.#memberNotStarted(combinator, state, group.handle);
      return;
    }
    const slot = this.#slots.findIndex((candidate) => candidate.type === 'combinator' && candidate.combinator === group);
    if (slot < 0 || group.base !== null || group.done) {
      throw this.#poison(
        new WorkflowShapeError(
          'group_member_already_started',
          `${combinator.label} member ${state.index} (${group.label}) was already sent or settled; create it in the activation that calls the race`,
        ),
      );
    }
    if (group.policy !== 'propagate') {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_group_member',
          `${combinator.label} member ${state.index} is ${group.label} with policy ${String(group.policy)}; a group member of a selection resolves at its first failure, as ctx.all() does`,
        ),
      );
    }
    if (group.scope !== combinator.scope) {
      throw this.#poison(
        new WorkflowShapeError('group_member_scope_mismatch', `${combinator.label} member ${state.index} (${group.label}) belongs to another cancellation scope`),
      );
    }
    this.#slots.splice(slot, 1);
    for (const waitable of this.#waitables) {
      if (!('kind' in waitable) && waitable.promise === group.handle) {
        this.#waitables.delete(waitable);
      }
    }
    group.scope.combinators.delete(group);
    state.group = group;
    group.nested = true;
    listen(group.handle, (fulfilled, value) => this.#memberSettled(combinator, state, fulfilled, value));
  }

  /** A group member's children, checked when the selection commits. */
  #checkGroupMember(combinator: CombinatorState, member: MemberState): void {
    const group = member.group as CombinatorState;
    for (const leaf of group.members) {
      if (leaf.op === null || leaf.op.kind !== 'child') {
        throw this.#poison(
          new WorkflowShapeError(
            'unsupported_group_member',
            `${combinator.label} member ${member.index} is a group of ${leaf.held ? 'a condition' : (leaf.op?.label ?? 'a branch with no durable call')}; a group member of a selection is a group of child workflows`,
          ),
        );
      }
    }
  }

  #checkPair(combinator: CombinatorState): void {
    const [first, second] = combinator.members.map((member) => (member.held ? member.heldKind : member.group !== null ? 'group' : (member.op as OpState).kind));
    if (!admitsPair(String(first), String(second))) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_selection_shape',
          `${combinator.label} of ${article(String(first))} and ${article(String(second))} is a pair that the Server refuses, and ungrouped commands would not record which member won`,
        ),
      );
    }
  }

  cancelLosers(combinator: CombinatorState): DurablePromise<void> {
    this.#assertCanSchedule();
    if (combinator.winner === null) {
      throw new TypeError(`${combinator.label}.cancelLosers() needs a resolved selection`);
    }
    for (const member of combinator.decidedUnsent ? [] : combinator.members) {
      const op = member.op;
      if (member.group !== null && member.index !== combinator.winner && !member.settled) {
        throw new TypeError(`${combinator.label}.cancelLosers() cancels activity and timer losers; Native does not cancel a losing child group`);
      }
      if (member.index === combinator.winner || op === null || op.cancelRequested || inspect(op.promise).settled) {
        continue;
      }
      if (op.kind !== 'activity' && op.kind !== 'timer') {
        if (op.kind === 'condition' || (op.kind === 'signal' && combinator.done)) {
          // A losing condition is never evaluated again, and a losing signal
          // wait stays open for the next signal of its name.
          continue;
        }
        throw new TypeError(`${combinator.label}.cancelLosers() cancels activity and timer losers; Native does not cancel a losing ${op.label}`);
      }
      if (op.seq === null) {
        // A condition that already held won, so this member was never sent.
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
    const handle = this.#track(new DurablePromise<T>());
    parent = this.#target(parent);
    if (this.#delivered(parent)) {
      this.#countNotStarted(parent);
      settle(handle as DurablePromise<unknown>, false, this.#interrupts(new CancelledError('the parent cancellation scope was cancelled', parent.id, parent.reason), this.#cancelledByRun(parent)));
      return handle;
    }
    // Only a shield that began in the parent scope is between the two. A scope
    // whose parent is inside the same shield is still cancelled with its parent.
    const shielded = [...this.#shields.keys()].some((shield) => shield > parent.openedAt);
    const scope = this.#newScope(parent, options.shieldParent === true || shielded);
    scope.handle = handle as DurablePromise<unknown>;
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
      openedAt: ++this.#opened,
      requestSent: false,
      taskUsed: false,
      controller: new AbortController(),
      handle: null,
      ops: new Set(),
      combinators: new Set(),
      children: new Set(),
      id: null,
      seq: null,
      requested: false,
      cancelCalled: false,
      reason: null,
      cleanupTimeoutSeconds: null,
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

  requestCancellation(scope: ScopeState, reason: string | undefined, options: ScopeCancelOptions): void {
    this.#assertCanSchedule();
    if (scope.root) {
      throw new TypeError('the root scope is cancelled by cancelling the workflow run');
    }
    if (reason !== undefined && (typeof reason !== 'string' || reason.length > MAX_SCOPE_REASON_LENGTH)) {
      throw new TypeError(`a scope cancellation reason is a string of at most ${MAX_SCOPE_REASON_LENGTH} characters`);
    }
    const seconds = options.cleanupTimeoutSeconds;
    if (seconds !== undefined && (!Number.isSafeInteger(seconds) || seconds < 1 || seconds > MAX_SCOPE_CLEANUP_SECONDS)) {
      throw new TypeError(`cleanupTimeoutSeconds is a whole number of seconds from 1 to ${MAX_SCOPE_CLEANUP_SECONDS}`);
    }
    if (scope.cancelCalled) {
      return;
    }
    scope.cancelCalled = true;
    const alreadyRequested = scope.requested;
    if (!alreadyRequested) {
      scope.requested = true;
      scope.reason = reason ?? null;
      scope.cleanupTimeoutSeconds = seconds ?? null;
    }
    this.#slots.push({ type: 'request-cancel', scope, alreadyRequested });
  }

  refuseOperation(message: string): never {
    this.#assertCanSchedule();
    throw this.#poison(new WorkflowShapeError('unsupported_operation', message));
  }

  // ------------------------------------------------------------ messages

  createSignalWait(scope: ScopeState, name: string, timeout: number | null = null, existing?: DurablePromise<unknown>): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const buffered = this.#signalBuffer.get(name);
    if (buffered !== undefined && buffered.length > 0) {
      // Native already applied this signal while no wait could take it.
      const promise = existing ?? this.#track(new DurablePromise<unknown>());
      const args = buffered.shift() as unknown[];
      const at = this.#signalTimes.get(args) ?? null;
      this.#advanceOn(promise, at);
      settle(promise, true, args);
      this.#heldWaits.set(promise, { kind: 'signal', name, label: `the wait for signal ${name}`, timed: timeout !== null, at });
      return promise;
    }
    const fields: Record<string, unknown> = timeout === null ? { signal_name: name } : { signal_name: name, timeout_seconds: timeout };
    const promise = this.createOp(scope, null, 'signal', fields, `the wait for signal ${name}`, existing);
    const op = this.#opsByPromise.get(promise);
    if (op !== undefined) {
      this.#messageWaits.add(op);
    }
    return promise;
  }

  setHandler(kind: 'signal' | 'query' | 'update', name: string, handler: HandlerFunction | undefined, validator?: HandlerFunction): void {
    if (this.#disposed) {
      return;
    }
    const handlers = kind === 'signal' ? this.#signalHandlers : kind === 'query' ? this.#queryHandlers : this.#updateHandlers;
    if (kind === 'update') {
      if (handler === undefined || validator === undefined) {
        this.#updateValidators.delete(name);
      } else {
        this.#updateValidators.set(name, validator);
      }
    }
    if (handler === undefined) {
      handlers.delete(name);
      return;
    }
    handlers.set(name, handler);
    if (kind === 'signal') {
      const buffered = this.#signalBuffer.get(name) ?? [];
      this.#signalBuffer.delete(name);
      for (const args of buffered) {
        this.#invokeSignalHandler(handler, args);
      }
    }
    if (kind === 'update') {
      const due = this.#unhandledUpdates.filter(({ event }) => event.payload['update_name'] === name);
      this.#unhandledUpdates = this.#unhandledUpdates.filter((update) => !due.includes(update));
      for (const { event, answer } of due) {
        this.#runUpdate(event, answer);
      }
    }
  }

  #invokeSignalHandler(handler: HandlerFunction, args: unknown[]): void {
    let result: unknown;
    try {
      result = handler(...args);
    } catch (error) {
      this.#finish({ kind: 'failed', error });
      return;
    }
    if (isThenable(result)) {
      Promise.resolve(result).then(undefined, (error: unknown) => {
        this.#finish({ kind: 'failed', error });
      });
    }
  }

  #noteArrival(args: unknown[], event: HistoryEvent | undefined): void {
    const at = event?.event_type === 'SignalReceived' ? recordedTime(event) : null;
    if (at !== null) {
      this.#signalTimes.set(args, at);
    }
  }

  /** Settles a signal wait with a signal's arguments. The clock moves on to when the signal arrived. */
  #receive(op: OpState, args: unknown[]): void {
    op.at = this.#signalTimes.get(args) ?? null;
    if (op.role === 'standalone') {
      this.#advanceOn(op.promise, op.at);
    }
    settle(op.promise, true, args);
  }

  /** A signal the Server applied when it handed out the task. */
  #applySignal(event: HistoryEvent): void {
    const { signal_name: signal, signal_id: signalId, sequence } = event.payload;
    const name = String(signal);
    const received = this.#receivedSignal(String(signalId));
    const args = this.#recordedArgs(received?.payload['arguments'], received);
    this.#appliedAt.set(args, event.sequence);
    if (name === MESSAGE_STREAM_SIGNAL) {
        this.#acceptMessageStream(args, received ?? event);
      return;
    }
    this.#noteArrival(args, received);
    const op = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    if (typeof sequence === 'number' && (op === undefined || op.kind !== 'signal' || op.fields['signal_name'] !== name)) {
      this.#nondeterministic(`SignalApplied resolves sequence ${sequence}, which this workflow did not open as a wait for signal ${name}`, sequence, event.event_type);
      return;
    }
    if (op !== undefined && this.#takenByWait(event)) {
      if (op.combinator !== null) {
        op.combinator.resolving = true;
      }
      this.#givenToWait.add(event.sequence);
      this.#receive(op, args);
      return;
    }
    const handler = this.#signalHandlers.get(name);
    if (handler !== undefined) {
      this.#invokeSignalHandler(handler, args);
    } else if (this.#giveToWait(event, name, args)) {
      this.#givenToWait.add(event.sequence);
    } else {
      this.#bufferSignal(name, args);
    }
  }

  /** Keeps a signal for the next wait, in the order in which history applied them. */
  #bufferSignal(name: string, args: unknown[]): void {
    const at = (signal: unknown[]): number => this.#appliedAt.get(signal) ?? 0;
    const buffered = this.#signalBuffer.get(name) ?? [];
    let place = buffered.length;
    while (place > 0 && at(buffered[place - 1] as unknown[]) > at(args)) {
      place--;
    }
    buffered.splice(place, 0, args);
    this.#signalBuffer.set(name, buffered);
  }

  /** A cancellation ends `race`, so the workflow doesn't get the signal that had decided it: the next wait does. */
  #keepUnread(race: CombinatorState): void {
    if (race.type !== 'selection' || inspect(race.handle).settled) {
      return;
    }
    for (const { op } of race.members) {
      if (op?.kind === 'signal' && inspect(op.promise).fulfilled && inspect(op.promise).value !== null) {
        this.#bufferSignal(String(op.fields['signal_name']), inspect(op.promise).value as unknown[]);
      }
    }
  }

  /** The signals of this task whose waits a cancellation has just ended go to the next waits, before the workflow asks for them. */
  #passSignalsOn(): void {
    for (let event = this.#nextArrival(this.#cursor); event !== undefined; event = this.#nextArrival(this.#cursor)) {
      this.#appliedAhead.add(event.sequence);
      this.#apply(event);
    }
  }

  /**
   * Gives a signal that the Server bound to no open wait to the oldest one of
   * the workflow: one that this task was about to open, or one that opened
   * while the signal went to an earlier wait that had lost its race. An
   * earlier signal that the workflow hasn't seen yet keeps its wait.
   */
  #giveToWait(event: HistoryEvent, name: string, args: unknown[]): boolean {
    const taken = (op: OpState): boolean => op.seq !== null && this.#unseenBefore(event, 'SignalApplied', ({ sequence }) => sequence === op.seq);
    const wait = [...this.#messageWaits].find((op) => op.kind === 'signal' && op.fields['signal_name'] === name && !this.#passesSignalOn(op) && !this.#lostBefore(op, event) && !taken(op));
    if (wait === undefined) {
      return false;
    }
    if (wait.combinator !== null && wait.seq !== null && !this.#withdrawRace(wait.combinator)) {
      wait.combinator.decidedUnsent = true;
    }
    this.#receive(wait, args);
    return true;
  }

  /** Whether the workflow went on without the signal wait `op`: it lost a race, or got an earlier signal. */
  #passesSignalOn(op: OpState): boolean {
    const race = op.role === 'member' && op.combinator?.type === 'selection' ? op.combinator : null;
    return inspect(op.promise).settled || (race !== null && (race.winner === null ? inspect(race.handle).settled : race.members[race.winner]?.op !== op));
  }

  createCondition(scope: ScopeState, key: string, predicate: () => boolean, options: ConditionOptions, existing?: DurablePromise<unknown>): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const label = `condition ${key}`;
    const held = Boolean(predicate());
    if (held && this.#delivered(this.#target(scope))) {
      // A cancelled scope starts nothing, and a condition that is true waits for nothing.
      const promise = existing ?? this.#track(new DurablePromise<unknown>());
      settle(promise, true, true);
      this.#heldWaits.set(promise, { kind: 'condition', name: key, label, timed: false, at: null });
      return promise;
    }
    const fields: Record<string, unknown> = {
      condition_key: key,
      condition_definition_fingerprint: `revision:v1:${options.revision ?? '1'}`,
      ...(options.timeout === undefined ? {} : { timeout_seconds: options.timeout }),
    };
    const promise = this.createOp(scope, null, 'condition', fields, label, existing);
    const op = this.#opsByPromise.get(promise);
    if (op !== undefined) {
      op.condition = { key, predicate, options, held, foundAt: null, done: false };
      this.#messageWaits.add(op);
    }
    return promise;
  }

  createChild(
    scope: ScopeState,
    member: { combinator: CombinatorState; member: MemberState } | null,
    workflowType: string,
    options: ChildWorkflowOptions,
  ): DurablePromise<unknown> {
    const fields: Record<string, unknown> = { workflow_type: workflowType, arguments: snapshot([...(options.args ?? [])]) };
    if (options.workflowId !== undefined) {
      fields['workflow_id'] = options.workflowId;
    }
    if (options.taskQueue !== undefined) {
      fields['queue'] = options.taskQueue;
    }
    if (options.parentClosePolicy !== undefined) {
      fields['parent_close_policy'] = options.parentClosePolicy;
    }
    if (options.executionTimeoutSeconds !== undefined) {
      fields['execution_timeout_seconds'] = options.executionTimeoutSeconds;
    }
    if (options.runTimeoutSeconds !== undefined) {
      fields['run_timeout_seconds'] = options.runTimeoutSeconds;
    }
    // The Server takes a child without a policy as `abandon`.
    fields['cancellation_policy'] = options.cancellationPolicy ?? 'try_cancel';
    if (options.retryPolicy !== undefined) {
      fields['retry_policy'] = { max_attempts: 1, ...retryPolicyField(options.retryPolicy) };
    }
    if (options.timeoutCleanupSeconds !== undefined) {
      fields['timeout_cleanup_seconds'] = options.timeoutCleanupSeconds;
    }
    return this.createOp(scope, member, 'child', fields, `child workflow ${workflowType}`);
  }

  createServiceOperation(scope: ScopeState, fields: Record<string, unknown>): DurablePromise<unknown> {
    this.#assertCanSchedule();
    scope = this.#target(scope);
    const label = `service operation ${String(fields['endpoint_name'])}/${String(fields['service_name'])}/${String(fields['operation_name'])}`;
    if (!scope.root) {
      throw this.#poison(new WorkflowShapeError('unsupported_operation', `${label} was called in a cancellation scope; Native does not admit start_service_operation as a scope member. Call it outside the scope`));
    }
    return this.createOp(scope, null, 'service', fields, label);
  }

  createSideEffect(fn: () => unknown): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const promise = this.#track(new DurablePromise<unknown>());
    this.#slots.push({ type: 'side-effect', promise, fn });
    return promise;
  }

  /**
   * Records the task's history budget as a side effect, tagged so replay
   * never reads another side effect as a budget, or replays the recorded
   * reading.
   */
  createHistoryBudget(): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const promise = this.#track(new DurablePromise<unknown>());
    this.#slots.push({
      type: 'side-effect',
      promise,
      fn: () => historyBudgetRecord(this.#routes?.historyBudget?.() ?? {}, this.#history.length),
      read: readHistoryBudget,
      label: 'a history budget reading',
    });
    return promise;
  }

  /** The fire that started the run, from its first `ScheduleTriggered` event, or null. */
  scheduleOrigin(): ScheduleOrigin | null {
    const event = this.#history.find((candidate) => candidate.event_type === 'ScheduleTriggered');
    const scheduleId = event === undefined ? null : text(event.payload['schedule_id']);
    if (event === undefined || scheduleId === null) {
      return null;
    }
    const occurrence = event.payload['occurrence_time'];
    const trigger = event.payload['trigger_number'];
    return Object.freeze({
      scheduleId,
      occurrenceTime: typeof occurrence === 'string' && occurrence !== '' ? occurrence : null,
      triggerNumber: typeof trigger === 'number' && Number.isSafeInteger(trigger) && trigger > 0 ? trigger : null,
    });
  }

  /** Records a memo or search-attribute upsert at its place in the command stream. */
  upsert(kind: 'memo' | 'search attributes', command: Command): void {
    this.#assertCanSchedule();
    this.#slots.push({
      type: 'upsert',
      command,
      event: kind === 'memo' ? 'MemoUpserted' : 'SearchAttributesUpserted',
      label: kind === 'memo' ? 'a memo upsert' : 'a search-attribute upsert',
    });
  }

  /** Records a workflow stream directive in order with the other commands. */
  emitStream(directive: Record<string, unknown>, label: string): void {
    this.#assertCanSchedule();
    this.#slots.push({ type: 'stream', directive, label });
  }

  /** Sends `signal_external_workflow` when the workflow next goes quiet; the promise settles at the recorded outcome. */
  createExternalSignal(scope: ScopeState, workflowId: string, runId: string | null, signalName: string, args: readonly unknown[]): DurablePromise<unknown> {
    this.#assertCanSchedule();
    scope = this.#target(scope);
    const label = `signal ${signalName} to workflow ${workflowId}${runId === null ? '' : ` run ${runId}`}`;
    if (!scope.root) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `${label} was sent in a cancellation scope; Native does not admit signal_external_workflow as a scope member. Send it outside the scope`,
        ),
      );
    }
    const promise = this.#track(new DurablePromise<unknown>());
    this.#externalPromises.add(promise);
    const command: Command = { type: 'signal_external_workflow', workflow_id: workflowId, run_id: runId, signal_name: signalName, arguments: snapshot([...args]) };
    this.#slots.push({ type: 'external-signal', promise, command, label });
    this.#waitables.add({ promise, label });
    return promise;
  }

  createLocalActivity(scope: ScopeState, activityType: string, args: readonly unknown[], options: Readonly<ActivityOptions> | undefined): DurablePromise<unknown> {
    this.#assertCanSchedule();
    scope = this.#target(scope);
    const label = `local activity ${activityType}`;
    if (!scope.root) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `${label} was called through a cancellation scope, where a local activity can't run. Use an ordinary activity there: scope.activity(...), with the same reference. Or run the local activity outside the scope: ctx.localActivity(...)`,
        ),
      );
    }
    const checked = localActivityFields(options);
    if ('refusal' in checked) {
      throw this.#poison(new WorkflowShapeError('unsupported_operation', `${label} cannot be sent: ${checked.refusal}`));
    }
    const promise = this.#track(new DurablePromise<unknown>());
    const call = callSite(WorkflowContext.prototype.localActivity);
    this.#localPromises.set(promise, { label, call });
    this.#refuseAsValue(promise, label, call);
    if (this.#delivered(scope)) {
      this.#countNotStarted(scope);
      settle(promise, false, this.#notStartedError(label, scope));
      return promise;
    }
    this.#slots.push({ type: 'local', promise, activityType, args: snapshot([...args]), fields: checked.fields, label });
    this.#waitables.add({ promise, label });
    return promise;
  }

  /** The version of a change point. `patch` marks a `patched` call, which decides a declared staged patch. */
  getVersion(changeId: string, min: number, max: number, patch = false): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const declared = this.#stagedPatches.has(changeId);
    if (declared && !patch) {
      throw this.#poison(
        new WorkflowShapeError('staged_patch_version_conflict', `change ${changeId} is a staged patch, so ctx.getVersion() cannot select it; use ctx.patched()`),
      );
    }
    const known = this.#versions.get(changeId);
    if (known !== undefined) {
      return known.promise;
    }
    const promise = this.#track(new DurablePromise<unknown>());
    this.#versions.set(changeId, { promise, staged: declared });
    this.#slots.push({ type: 'version', promise, changeId, min, max, staged: declared, patch });
    return promise;
  }

  /** A durable promise that settles with `map` of the source's value. */
  derive(source: DurablePromise<unknown>, map: (value: unknown) => unknown): DurablePromise<unknown> {
    const promise = this.#track(new DurablePromise<unknown>());
    listen(source, (fulfilled, value) => {
      settle(promise, fulfilled, fulfilled ? map(value) : value);
    });
    return promise;
  }

  continueAsNew(args: readonly unknown[], options: ContinueAsNewOptions): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const command: Command = { type: 'continue_as_new', arguments: snapshot([...args]) };
    if (options.workflowType !== undefined) {
      command['workflow_type'] = options.workflowType;
    }
    if (options.taskQueue !== undefined) {
      command['queue'] = options.taskQueue;
    }
    if (options.targetBuild !== undefined) {
      command['target_build'] = options.targetBuild;
    }
    this.#completion = { kind: 'continued' };
    this.#slots.push({ type: 'continue', command });
    return this.inert();
  }

  /** Runs a query handler against the replayed state. */
  query(name: string, args: readonly unknown[]): { found: false } | { found: true; value: unknown } {
    if (this.#disposed) {
      throw new Error('the workflow run was disposed');
    }
    const handler = this.#queryHandlers.get(name);
    if (handler === undefined) {
      return { found: false };
    }
    const value = handler(...args);
    if (isThenable(value)) {
      Promise.resolve(value).catch(() => undefined);
      throw new TypeError(`the handler for query ${name} returned a promise; query handlers return their answer synchronously`);
    }
    return { found: true, value: value === undefined ? null : value };
  }

  /**
   * Runs the validator set for update `name` against the replayed state.
   * Returns the rejection when it throws. A validator cannot make durable
   * calls, and must return synchronously.
   */
  validateUpdate(name: string, args: readonly unknown[]): UpdateValidation {
    if (this.#disposed) {
      throw new Error('the workflow run was disposed');
    }
    const validator = this.#updateValidators.get(name);
    if (validator === undefined) {
      return { found: false };
    }
    const refused = this.#refusal;
    const durableCall = (): UpdateValidation => ({ found: true, fault: `the validator for update ${name} made a durable call; validators only read workflow state` });
    let value: unknown;
    try {
      value = validator(...args);
    } catch (error) {
      if (error instanceof WorkflowShapeError || this.#refusal !== refused) {
        return durableCall();
      }
      return { found: true, rejection: error };
    }
    if (this.#refusal !== refused) {
      // The durable call was refused and swallowed by the call's guard.
      return durableCall();
    }
    if (isThenable(value)) {
      Promise.resolve(value).catch(() => undefined);
      return { found: true, fault: `the validator for update ${name} returned a promise; validators return synchronously` };
    }
    return { found: true };
  }

  /**
   * Runs the handler of an update. This task answers it, or `answer` did. A
   * replay ignores what an answered one throws or returns.
   */
  #runUpdate(event: HistoryEvent, answer: HistoryEvent | undefined): void {
    const updateId = String(event.payload['update_id']);
    const name = String(event.payload['update_name']);
    const handler = this.#updateHandlers.get(name) as HandlerFunction;
    const accepted = this.#index.all('UpdateAccepted', updateId)[0];
    const outcome: UpdateOutcome = { settled: false, ok: false, value: undefined };
    if (answer === undefined) {
      this.#slots.push({ type: 'update', updateId, name, outcome });
    }
    if (this.#completion?.kind === 'continued' && (answer === undefined || failedUpdate(answer))) {
      // The next run's arguments are fixed, so what the handler changes would be lost.
      outcome.settled = true;
      outcome.value = new ApplicationFailure(`the workflow continued as new before it handled update ${name}; send the update again`, { type: 'UpdateNotHandled', nonRetryable: false });
      return;
    }
    let args: unknown[];
    try {
      args = this.#recordedArgs(event.payload['arguments'] ?? accepted?.payload['arguments'], accepted);
    } catch (error) {
      // A worker that can't decode what another one did can't go on. An open
      // update fails, with no value in the message.
      if (!(error instanceof CodecError) || (answer !== undefined && !failedUpdate(answer))) {
        throw error;
      }
      outcome.settled = true;
      outcome.value = new ApplicationFailure(`the arguments of update ${name} could not be decoded`, { type: 'update_argument_decode_failed', nonRetryable: true });
      return;
    }
    let result: unknown;
    try {
      result = handler(...args);
    } catch (error) {
      outcome.settled = true;
      outcome.value = error;
      return;
    }
    if (isThenable(result)) {
      Promise.resolve(result).then(
        (value) => {
          outcome.settled = true;
          outcome.ok = true;
          outcome.value = answer === undefined ? snapshot(value) : undefined;
        },
        (error: unknown) => {
          outcome.settled = true;
          outcome.value = error;
        },
      );
    } else {
      outcome.settled = true;
      outcome.ok = true;
      outcome.value = answer === undefined ? snapshot(result) : undefined;
    }
  }

  #commitUpdate(slot: Extract<Slot, { type: 'update' }>): boolean {
    const { outcome } = slot;
    if (!outcome.settled) {
      this.#refuse(
        new WorkflowShapeError(
          'update_handler_not_settled',
          `the handler for update ${slot.name} did not settle before the workflow went quiet; update handlers cannot await durable calls`,
        ),
      );
      return false;
    }
    this.#pushReply(
      outcome.ok ? { type: 'complete_update', update_id: slot.updateId, result: outcome.value === undefined ? null : outcome.value } : failUpdateCommand(slot.updateId, outcome.value),
    );
    return true;
  }

  /**
   * The recorded event the next step will be matched against, or undefined
   * at the frontier. Steps already committed and not yet matched come first.
   */
  #nextRecord(): HistoryEvent | undefined {
    let pending = 0;
    for (const entry of this.#outbox) {
      if (entry.auto !== true) {
        pending++;
      }
    }
    for (let index = this.#cursor; index < this.#history.length; index++) {
      const event = this.#history[index] as HistoryEvent;
      if (this.#replacesStep(event) && this.#authored < Number(event.payload['sequence']) + Number(event.payload['sequence_span'] ?? 1) - 1) {
        // The next step is a later member of the group that was never sent.
        return undefined;
      }
      if (this.#deliveredAhead(event) && !this.#namesNextStep(event)) {
        // It stands for the steps that it was delivered at, if they were never sent.
        const { sequence, sequence_span: span } = event.payload;
        const sent = this.#history.slice(this.#cursor, index).some((record) => this.#isRecord(record) && record.payload['sequence'] === sequence);
        if (!sent && this.#outbox.some((entry) => !isSent(entry) && entry.auto !== true && entry.sequence === sequence)) {
          pending -= typeof span === 'number' ? span : 1;
        }
        continue;
      }
      if (this.#deliversBetween(event)) {
        continue;
      }
      if (this.#isRecord(event) && pending-- === 0) {
        return event;
      }
    }
    return undefined;
  }

  /** Whether `event` records a scope delivery that is still to come at a step the Server has. Another branch may go on before it. */
  #deliversBetween(event: HistoryEvent): boolean {
    const { scope_id: id, sequence, sequence_span: span } = event.payload;
    return (
      event.event_type === 'CancellationScopeDeliveryPrepared' &&
      this.#scopes.some((scope) => scope.id === id && this.#scopePending(scope)) &&
      Number(sequence) + (typeof span === 'number' ? span : 1) - 1 <= this.#authored &&
      !this.#outbox.some((entry) => !isSent(entry) && entry.auto !== true && entry.sequence === sequence)
    );
  }

  /**
   * Whether `event` records a delivery that this run hasn't replayed yet and
   * that no step of the workflow matches: the run's, or a scope's that took the
   * place of the step the scope waits on.
   */
  #deliveredAhead(event: HistoryEvent): boolean {
    return (event.event_type === 'CooperativeCancellationDelivered' && this.#runRequest?.delivered !== true) || this.#replacesStep(event);
  }

  /** Whether `event` records a scope delivery at a step of the outbox, which was then never sent. */
  #replacesStep(event: HistoryEvent): boolean {
    return event.event_type === 'CancellationScopeDeliveryPrepared' && this.#outbox.some((entry) => !isSent(entry) && entry.sequence === event.payload['sequence']);
  }

  /** Whether a recorded run delivery is at the workflow's next step, which was then never sent. */
  #namesNextStep(event: HistoryEvent): boolean {
    const { sequence, operation_sequence: operation } = event.payload;
    return typeof sequence === 'number' && sequence > this.#authored && (operation === undefined || operation === null);
  }

  /**
   * The sequence of the next step. Replay takes it from the event that
   * records the step. A new step counts on within its task.
   */
  #allocate(): number {
    this.#notStartedSteps = 0;
    this.#passReplacedGroup();
    let sequence: number;
    const at = this.#nextRecord()?.payload['sequence'];
    if (typeof at === 'number') {
      sequence = at;
      if (this.#live !== null) {
        // The task has read what it recorded so far: new steps come after that.
        this.#live = Math.max(this.#live, sequence);
      }
    } else {
      sequence = (this.#live ?? this.#authored) + 1;
      if (this.#takenAhead() === sequence) {
        sequence++;
      }
      this.#live = sequence;
    }
    this.#authored = Math.max(this.#authored, sequence);
    return sequence;
  }

  /**
   * A recorded run delivery that this run hasn't replayed yet can stand for a
   * group or race that was never sent. Native counts it as one step, so a step
   * that another branch starts before it takes the number after the first one.
   */
  #passReplacedGroup(): void {
    const event = this.#deliveryAhead();
    const { sequence, sequence_span: span, operation_sequence: operation } = event?.payload ?? {};
    if (event === undefined || this.#replacedGroup === event || typeof sequence !== 'number' || typeof span !== 'number' || span === 1 || typeof operation === 'number') {
      return;
    }
    if (this.#authored === sequence + span - 1 && this.#outbox.some((entry) => !isSent(entry) && entry.auto !== true && entry.sequence === sequence)) {
      this.#replacedGroup = event;
      this.#authored = sequence;
      this.#live = null;
    }
  }

  /** The run delivery that history has and this run hasn't replayed yet. */
  #deliveryAhead(): HistoryEvent | undefined {
    return this.#runRequest === null || this.#runRequest.delivered ? undefined : this.#lookahead('CooperativeCancellationDelivered', null);
  }

  /**
   * The number that a recorded run delivery has for itself, if this run hasn't
   * replayed it yet. An outcome recorded before the delivery can let another
   * branch go on, and the branch's new steps come after the delivery.
   */
  #takenAhead(): number | null {
    const { sequence, operation_sequence: operation } = this.#deliveryAhead()?.payload ?? {};
    return typeof sequence === 'number' && typeof operation === 'number' ? sequence : null;
  }

  #recordedArgs(payload: unknown, event?: HistoryEvent): unknown[] {
    const value = this.#recordedValue(payload ?? null, event);
    if (Array.isArray(value)) {
      return [...(value as unknown[])];
    }
    return value === null || value === undefined ? [] : [value];
  }

  #receivedSignal(signalId: string): HistoryEvent | undefined {
    return this.#index.all('SignalReceived', signalId)[0];
  }

  #applyWaitTimer(event: HistoryEvent): void {
    const sequence = event.payload['sequence'];
    const op = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    const condition = op?.condition ?? null;
    if (op !== undefined && op.kind === 'signal') {
      // A timed signal wait resolves with null when its timeout fires first.
      if (event.event_type === 'TimerFired' && !inspect(op.promise).settled) {
        op.at = outcomeInstant(event);
        if (op.role === 'standalone') {
          this.#advanceOn(op.promise, op.at);
        }
        settle(op.promise, true, null);
      }
      return;
    }
    if (op === undefined || condition === null) {
      return;
    }
    if (event.event_type === 'TimerFired' && !condition.done) {
      this.#endCondition(op, false, outcomeInstant(event));
    }
  }

  /** Whether one task opened the wait and named it as true. */
  #openedAndNamed(opening: HistoryEvent): boolean {
    return this.#index
      .all('ConditionWaitSatisfied', opening.payload['sequence'])
      .some(({ payload }) => typeof payload['history_sequence'] === 'number' && payload['history_sequence'] < opening.sequence);
  }

  /** Whether nothing holds `waitable` up: its condition was true at once, alone or as a member that decides its race. */
  #endsNow({ promise, waitsFor }: Waitable): boolean {
    const held = (op: OpState | null | undefined): boolean => op?.condition?.held === true;
    if (waitsFor === undefined) {
      return held(this.#opsByPromise.get(promise));
    }
    return waitsFor.type === 'selection' ? waitsFor.members.some(({ op }) => held(op)) : waitsFor.members.every(({ op }) => held(op));
  }

  /**
   * Takes back a race that was committed and not sent, because a signal that
   * is applied after the outcome that led to the race already decides it. A
   * race that is already decided starts nothing. Returns false for a race
   * that was sent.
   */
  #withdrawRace(race: CombinatorState): boolean {
    const { base, span, before } = race;
    if (race.type !== 'selection' || race.winner !== null || base === null || before === null) {
      return false;
    }
    const leaves = race.members.flatMap(({ op, group }) => (group === null ? [op] : group.members.map((leaf) => leaf.op)));
    const at = this.#outbox.findIndex(({ sequence }) => sequence === base);
    const sent = this.#outbox.slice(at, at + span);
    if (at < 0 || sent.length !== span || sent.some((entry, index) => entry.sequence !== leaves[index]?.seq || entry.activation !== this.#activation)) {
      return false;
    }
    if (this.#outbox.slice(at + span).some(({ sequence }) => sequence !== null)) {
      // A later step has its number already. The answer to an update has none.
      return false;
    }
    this.#outbox.splice(at, span);
    this.#authored = before.authored;
    this.#live = before.live === null ? null : Math.max(before.live, this.#authored);
    this.#selections.delete(race.id as string);
    race.base = null;
    race.id = null;
    for (const { group } of race.members) {
      if (group !== null) {
        group.base = null;
        group.id = null;
      }
    }
    for (const op of leaves) {
      if (op !== null) {
        this.#ops.delete(op.seq as number);
        op.seq = null;
        op.frame = null;
      }
    }
    return true;
  }

  // ----------------------------------------------------------- settlement

  #memberSettled(combinator: CombinatorState, member: MemberState, fulfilled: boolean, value: unknown): void {
    if (this.#disposed || combinator.done || member.settled) {
      return;
    }
    member.settled = true;
    member.fulfilled = fulfilled;
    member.value = value;
    if (member.op === null && !member.held && member.group === null) {
      // The branch settled before its durable call; the commit refuses the combinator.
      return;
    }
    if (combinator.type === 'selection') {
      if (combinator.winner === null && (member.held || (member.op?.kind === 'signal' && !combinator.resolving) || member.op?.kind === 'condition')) {
        // A wait wins when it settles. For a signal that the Server gave to the
        // wait, SelectionResolved follows and says when.
        this.#selectWinner(combinator, member.index);
      }
      this.#finishSelection(combinator);
      return;
    }
    if (combinator.policy !== 'settle' && !fulfilled) {
      combinator.done = true;
      this.#advanceTo(combinator);
      settle(combinator.handle, false, value);
      return;
    }
    // A condition that already holds settles while the group is being built,
    // before the members after it are attached.
    if (combinator.members.length === combinator.size && combinator.members.every((candidate) => candidate.settled)) {
      combinator.done = true;
      this.#advanceTo(combinator);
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

  /** Records the selection's winner. A losing condition is not evaluated again. */
  #selectWinner(combinator: CombinatorState, index: number): void {
    combinator.winner = index;
    for (const member of combinator.members) {
      const condition = member.op?.condition ?? null;
      if (member.index !== index && condition !== null && !condition.done) {
        condition.done = true;
      }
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
    this.#settleSelection(combinator);
    this.#watchLosers(combinator);
  }

  /**
   * Starts a loser of a finished selection when workflow code awaits it: a
   * member that never started, because the selection was decided when it
   * began, or a wait. The Server may still have the wait of a member that
   * lost, but the workflow no longer follows it.
   */
  #watchLosers(selection: CombinatorState): void {
    if (!selection.done || selection.members.length < selection.size) {
      return;
    }
    for (const { op, group } of selection.members) {
      if (op !== null && !inspect(op.promise).settled) {
        if (op.seq === null) {
          op.scope.ops.delete(op);
          this.#messageWaits.delete(op);
        } else if (op.kind !== 'signal' && op.kind !== 'condition') {
          continue;
        }
        watch(op.promise, () => this.#startLoser(op));
      } else if (group !== null && group.base === null && !group.done) {
        watch(group.handle, () => this.#startLosingGroup(group));
      }
    }
  }

  #settleSelection(combinator: CombinatorState): void {
    if (combinator.done || combinator.winner === null) {
      return;
    }
    const winner = combinator.members[combinator.winner] as MemberState;
    if (!winner.settled) {
      return;
    }
    if (winner.fulfilled) {
      combinator.done = true;
      this.#advanceTo(combinator);
      settle(combinator.handle, true, this.#selectionResult(combinator, winner));
      return;
    }
    if (combinator.mode === 'race') {
      combinator.done = true;
      this.#advanceTo(combinator);
      settle(combinator.handle, false, winner.value);
      return;
    }
    // Native has no first-success selection: any() awaits the remaining member.
    const remaining = combinator.members[1 - combinator.winner];
    if (remaining === undefined || !remaining.settled) {
      return;
    }
    combinator.done = true;
    this.#advanceTo(combinator);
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
    if (this.#applyWithoutWake(event)) {
      return;
    }
    if (!WAKE_EVENTS.has(type)) {
      if (passesOver(event)) {
        this.passedOver.add(type);
        return;
      }
      throw this.#poison(
        new WorkflowShapeError('unsupported_history_event', `history event ${type} is not supported by this SDK (${SDK_VERSION}); a newer version may support it`),
      );
    }
    if (type === 'SelectionResolved') {
      this.#applySelectionResolved(event);
      return;
    }
    if (this.#applyMessageEvent(event)) {
      return;
    }
    this.#applySettlement(event);
  }

  /**
   * Applies an event that wakes no step: a wait timer, an information event,
   * a fence recorded before a run delivery, or what the Server recorded when
   * it closed the run by itself. False for any other.
   */
  #applyWithoutWake(event: HistoryEvent): boolean {
    const type = event.event_type;
    if (event.sequence > this.#observable) {
      return true;
    }
    if (type.startsWith('Timer') && WAIT_TIMER_KINDS.has(String(event.payload['timer_kind']))) {
      this.#applyWaitTimer(event);
      return true;
    }
    if (type === 'MessageCursorAdvanced') {
      return true;
    }
    if (INFORMATION_EVENTS.has(type)) {
      return true;
    }
    // Native records the run delivery's fence before the delivery itself;
    // the workflow observes the cancellation at the delivery.
    return RUN_DELIVERY_FENCES.has(type) && (this.#fencedByRunDelivery(event) || this.#fencedByHeldDelivery(event));
  }

  /** Applies a recorded `SelectionResolved`: the winner it names must be this workflow's. */
  #applySelectionResolved(event: HistoryEvent): void {
    const type = event.event_type;
    const payload = event.payload;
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
    if (combinator.winner !== null && combinator.winner !== index) {
      if (combinator.decidedUnsent) {
        return;
      }
      this.#nondeterministic(
        `SelectionResolved names ${String(payload['selection_group_id'])} member ${String(payload['member_key'])}, where this workflow's member ${String(combinator.members[combinator.winner]?.key)} already won`,
        null,
        type,
      );
      return;
    }
    if (combinator.winner === null) {
      combinator.decidedAt = outcomeInstant(event);
    }
    this.#selectWinner(combinator, index);
    this.#finishSelection(combinator);
  }

  /** Applies a cancellation request, a wait cancellation, a signal, an update or a satisfied condition. False for any other event. */
  #applyMessageEvent(event: HistoryEvent): boolean {
    const payload = event.payload;
    const sequence = payload['sequence'];
    switch (event.event_type) {
      case 'CancellationScopeRequested':
        this.#applyScopeRequested(payload);
        return true;
      case 'CooperativeCancellationRequested':
        this.#applyRunCancellationRequested(payload);
        return true;
      case 'SignalWaitCancelled':
      case 'ConditionWaitCancelled':
        this.#applyWaitCancelled(payload, sequence);
        return true;
      case 'SignalApplied':
        this.#applySignal(event);
        return true;
      case 'UpdateApplied':
        this.#applyUpdate(event, this.#answers.get(String(payload['update_id'])));
        return true;
      case 'UpdateCompleted':
        return true;
      case 'ConditionWaitSatisfied':
        this.#applyConditionSatisfied(event, sequence);
        return true;
      case 'ExternalSignalDelivered':
      case 'ExternalSignalFailed':
        this.#applyExternalSignalOutcome(event, sequence);
        return true;
      default:
        return false;
    }
  }

  /**
   * A request for a scope: one workflow code made, or one Native
   * propagated from the run's cancellation or an ancestor's delivery.
   */
  #applyScopeRequested(payload: Record<string, unknown>): void {
    const scope = this.#scopes.find((candidate) => candidate.id === payload['scope_id']);
    const requestId = text(payload['request_id']);
    if (scope !== undefined && requestId !== null && scope.requestId === null) {
      scope.requested = true;
      scope.accepted = true;
      scope.requestId = requestId;
      scope.reason ??= recordedReason(payload);
    }
  }

  /** Records the run's cooperative cancellation request, once. */
  #applyRunCancellationRequested(payload: Record<string, unknown>): void {
    const requestId = text(payload['workflow_command_id']) ?? text(payload['request_id']);
    if (requestId !== null && this.#runRequest === null) {
      const block = payload['cancellation'];
      const context = block !== null && typeof block === 'object' ? (block as Record<string, unknown>) : {};
      const cause = context['cause'] === 'timeout' ? 'timeout' : 'cancellation';
      // The run's own timeout request: the engine's, at the root of its lineage.
      const rootTimeout =
        cause === 'timeout' &&
        text(context['request_id']) === requestId &&
        text(context['root_request_id']) === requestId &&
        (context['parent_request_id'] ?? null) === null;
      this.#runRequest = { requestId, reason: text(payload['reason']), delivered: false, cause, rootTimeout, recorded: recordedRequest(context) };
    }
  }

  /** Cancels the signal or condition wait a recorded wait cancellation names. */
  #applyWaitCancelled(payload: Record<string, unknown>, sequence: unknown): void {
    const op = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    if (op !== undefined && (op.kind === 'signal' || op.kind === 'condition')) {
      const block = payload['cancellation_scope'];
      const scopeId = block !== null && typeof block === 'object' ? text((block as Record<string, unknown>)['scope_id']) : null;
      const scope = this.#scopes.find(({ id }) => id === scopeId) ?? op.scope;
      this.#cancelOp(op, this.#interrupts(new CancelledError(`${op.label} was cancelled`, scopeId ?? op.scope.id, op.scope.reason), this.#cancelledByRun(scope)));
    }
  }

  /** Ends the condition wait that a recorded `ConditionWaitSatisfied` names. */
  #applyConditionSatisfied(event: HistoryEvent, sequence: unknown): void {
    const op = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    const condition = op?.condition ?? null;
    if (op === undefined || condition === null) {
      this.#nondeterministic(`ConditionWaitSatisfied closes sequence ${String(sequence)}, which this workflow did not open as a condition wait`, typeof sequence === 'number' ? sequence : null, event.event_type);
      return;
    }
    if (!condition.done) {
      this.#endCondition(op, true, instant(text(event.payload['resolved_at'])));
    }
  }

  /** Settles the activity, child or timer (or replayed local activity) a recorded outcome names. */
  #applySettlement(event: HistoryEvent): void {
    const type = event.event_type;
    const sequence = event.payload['sequence'];
    const local = type.startsWith('Activity') && typeof sequence === 'number' ? this.#locals.get(sequence) : undefined;
    if (local !== undefined) {
      // A local activity the task ran settled when it ran; one replayed
      // settles here, at its recorded outcome.
      this.#locals.delete(sequence as number);
      this.#settleReplayedLocal(event, local);
      return;
    }
    const op = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    const kind = settledKind(type);
    if (op === undefined || op.kind !== kind) {
      this.#nondeterministic(`${type} settles sequence ${String(sequence)}, which this workflow did not schedule as a ${kind}`, typeof sequence === 'number' ? sequence : null, type);
      return;
    }
    this.#settleRecordedOp(event, op);
  }

  /** Settles a replayed local activity at its recorded outcome. */
  #settleReplayedLocal(event: HistoryEvent, local: { promise: DurablePromise<unknown>; activityType: string; label: string }): void {
    const type = event.event_type;
    const payload = event.payload;
    if (type === 'ActivityCompleted') {
      settle(local.promise, true, this.#recordedValue(payload['result'] ?? null, event));
    } else if (type === 'ActivityFailed' || type === 'ActivityTimedOut') {
      settle(local.promise, false, recordedActivityFailure(type, payload, local.activityType, (value) => this.#recordedValue(value, event)));
    } else {
      settle(local.promise, false, this.#interrupts(new CancelledError(`${local.label} was cancelled`, 'root', null), this.#runRequest !== null));
    }
  }

  /**
   * The clock moves on to a result's time, never back, once the workflow goes
   * on with the result. One that nobody has awaited yet leaves it: the task may
   * not have seen it, as history can list it before what the task did.
   */
  #advanceOn(promise: DurablePromise<unknown>, at: number | null): void {
    this.#earlierNow = later(this.#earlierNow, at);
    if (!inspect(promise).settled) {
      onReceived(promise, () => {
        this.#now = later(this.#now, at);
      });
    }
  }

  /**
   * The clock moves on with a group or selection, not with each member:
   * a group to its latest member, a selection to the time it was decided. The
   * losing member's result doesn't count.
   */
  #advanceTo(combinator: CombinatorState): void {
    if (!combinator.nested) {
      this.#advanceOn(combinator.handle, this.#settledAt(combinator));
    }
  }

  #settledAt(combinator: CombinatorState): number | null {
    const memberAt = (member: MemberState | undefined): number | null => (member?.group ? this.#settledAt(member.group) : (member?.op?.at ?? member?.heldAt ?? null));
    if (combinator.type === 'group') {
      return combinator.members.map(memberAt).reduce((latest, at) => later(latest, at), null);
    }
    const winner = combinator.members[combinator.winner as number];
    const decided = combinator.decidedAt ?? memberAt(winner);
    return combinator.mode === 'race' || winner?.fulfilled === true ? decided : later(decided, memberAt(combinator.members[1 - (combinator.winner as number)]));
  }

  /** Reads the replay-safe clock. */
  now(): Date {
    this.clocksDiffer ||= !Object.is(this.#now, this.#earlierNow);
    const now = this.#earlierClock ? this.#earlierNow : this.#now;
    if (now === null || Number.isNaN(now)) {
      const problem =
        now === null
          ? "ctx.now() has no time yet: nothing says when the run started. In a worker, the Server didn't prove it: read the time after the first result, or pass it in as an argument. In replay(), pass startedAt"
          : 'ctx.now() has no time: an event of this history has no recorded_at';
      throw this.#poison(new WorkflowShapeError('replay_clock_unavailable', problem));
    }
    return new Date(now);
  }

  /** Settles an activity, child or timer at the outcome its event records. */
  #settleRecordedOp(event: HistoryEvent, op: OpState): void {
    const type = event.event_type;
    const payload = event.payload;
    if (CLOCK_EVENTS.has(type)) {
      op.at = outcomeInstant(event);
      if (op.role === 'standalone') {
        this.#advanceOn(op.promise, op.at);
      }
    }
    switch (type) {
      case 'ActivityCompleted': {
        settle(op.promise, true, this.#recordedValue(payload['result'], event));
        break;
      }
      case 'ActivityFailed':
      case 'ActivityTimedOut': {
        const failure = recordedActivityFailure(type, payload, String(op.fields['activity_type']), (value) => this.#recordedValue(value, event));
        const executionId = text(payload['activity_execution_id']);
        if (typeof payload['sequence'] === 'number' && Number.isSafeInteger(payload['sequence']) && payload['sequence'] > 0 && executionId !== null) {
          failedActivities.set(failure, { sequence: payload['sequence'], executionId });
        }
        settle(op.promise, false, failure);
        break;
      }
      case 'TimerFired':
        settle(op.promise, true, undefined);
        break;
      case 'ChildRunCompleted':
        settle(op.promise, true, this.#recordedValue(payload['output'] ?? payload['result'] ?? null, event));
        break;
      case 'ChildRunFailed':
      case 'ChildRunCancelled':
      case 'ChildRunTerminated':
        settle(op.promise, false, recordedChildFailure(type, payload, op));
        break;
      case 'ServiceCallStarted':
        settle(op.promise, true, serviceCall(event));
        break;
      case 'ServiceCallCompleted':
        settle(op.promise, true, op.fields['wait_for'] === 'accepted' ? serviceCall(event) : this.#recordedValue(payload['response_payload'] ?? null, event));
        break;
      case 'ServiceCallFailed':
      case 'ServiceCallCancelled':
        settle(op.promise, false, serviceOperationFailure(event, op));
        break;
      default:
        settle(op.promise, false, this.#interrupts(new CancelledError(`${op.label} was cancelled`, op.scope.id, op.scope.reason), !op.cancelRequested && this.#cancelledByRun(op.scope)));
        break;
    }
  }

  // ------------------------------------------------------------- commit

  #checkWaits(): void {
    const waiting: Waitable[] = [];
    for (const waitable of this.#waitables) {
      if (inspect(waitable.promise).settled) {
        this.#waitables.delete(waitable);
      } else if (consumed(waitable.promise) && !this.#endsNow(waitable)) {
        waiting.push(waitable);
      }
    }
    if (waiting.length === 1 && this.#localPromises.has((waiting[0] as Waitable).promise)) {
      // What lost a race may finish while the local activity runs. History has its outcome first then, though the workflow saw it later.
      waiting.unshift(...awaitedLosers([this.rootScope, ...this.#scopes]));
    }
    const scopes = new Set(waiting.map((waitable) => this.#scopeOfWait(waitable)));
    if (waiting.length < 2 || (scopes.size === 1 && this.#runCancellationWaits())) {
      return; // the run's cancellation ends every wait of a scope, so none of them is recorded beside another
    }
    const advice = this.#adviceFor(waiting) ?? (scopes.size > 1 ? 'Wait in one cancellation scope at a time, or start a child workflow for each' : null);
    if (advice === null && !this.#lacks('awaited_steps')) {
      return;
    }
    const names = waiting.map(({ label }) => label).join(' and ');
    throw this.#poison(
      advice === null
        ? new WorkflowShapeError('unsupported_capability', `workflow code is waiting on ${names} at once, for example with Promise.all. That needs Server ${AWAITED_STEPS_SERVER_VERSION} or later. Use ctx.all, ctx.allSettled, ctx.race or ctx.any, which this Server takes. ${IGNORE_ADVICE}`, 'awaited_steps')
        : new WorkflowShapeError('ungrouped_concurrent_await', `workflow code is waiting on ${names} at once outside an SDK combinator. ${advice}. ${IGNORE_ADVICE}`),
    );
  }

  /** The cancellation scope that a wait belongs to. */
  #scopeOfWait({ promise, waitsFor }: Waitable): ScopeState {
    return waitsFor?.scope ?? this.#opsByPromise.get(promise)?.scope ?? this.rootScope;
  }

  /**
   * What to write instead when `waiting` has something that can't be awaited
   * beside another wait, or null when it has only what can: activities,
   * timers, child workflows, signals, and groups and races of them.
   */
  #adviceFor(waiting: readonly Waitable[]): string | null {
    const kinds = ({ promise, waitsFor }: Waitable): Array<OpKind | undefined> => (waitsFor === undefined ? [this.#opsByPromise.get(promise)?.kind] : combinatorOps(waitsFor).map(({ kind }) => kind));
    const readsStream = ({ label }: Waitable): boolean => label.startsWith('condition message-stream:');
    const alone = waiting.find((waitable) => !readsStream(waitable) && kinds(waitable).some((kind) => kind === undefined || (kind !== 'condition' && !PLAIN_KINDS.has(kind))));
    if (alone !== undefined) {
      return `Await ${alone.label} on its own, before or after the other steps: ctx.all and the other combinators don't take it`;
    }
    if (waiting.some(readsStream)) {
      return 'Read a message stream on its own, before or after the other steps';
    }
    return waiting.some((waitable) => kinds(waitable).includes('condition')) ? 'Use ctx.all, ctx.allSettled, ctx.race or ctx.any for a condition' : null;
  }

  /**
   * A scope opens after a checkpoint of the task's earlier commands, and a
   * checkpoint cannot carry a command that closes the turn. Refuses, before
   * anything is sent, a scope this task would open after one.
   */
  #checkScopeOpenings(): void {
    let closer: string | null = null;
    // The checkpoint of a task that ended a condition may open other waits.
    const waits = this.#resolvesCondition() || this.#foundTrueAt === this.#cursor;
    for (const entry of this.#outbox) {
      const type = entry.activation === this.#activation && entry.checkpointed !== true && entry.step.kind === 'command' ? entry.step.command.type : null;
      if (type !== null && type !== 'request_scope_cancellation' && NOT_CHECKPOINTABLE.has(type) && !(type === 'open_condition_wait' && (waits || this.#opensNamed(entry))) && !this.#recordedAhead(entry)) {
        closer = type;
      }
    }
    // Scopes that history has were opened by an earlier task.
    let recorded = this.#index.count('CancellationScopeOpened') - this.#scopes.filter((scope) => scope.seq !== null).length;
    for (const slot of this.#slots) {
      if (slot.type === 'scope') {
        if (recorded-- <= 0) {
          this.#checkScopeAfter(closer);
        }
        continue;
      }
      const type = this.#endsAtOnce(slot) ? null : slotCommandType(slot);
      if (type !== null && type !== 'request_scope_cancellation' && (NOT_CHECKPOINTABLE.has(type) || type === 'a signal or condition wait')) {
        closer = type;
      }
    }
  }

  /** Whether history has the condition that `entry` opens as named by the task that opened it. */
  #opensNamed({ sequence }: OutboxEntry): boolean {
    const opening = this.#lookahead('ConditionWaitOpened', sequence);
    return opening !== undefined && this.#openedAndNamed(opening);
  }

  /** Whether `slot` is a condition, or a race with one, that is true at once: its end stands right behind its opening. */
  #endsAtOnce(slot: Slot): boolean {
    if (slot.type === 'op') {
      return slot.op.condition?.held === true;
    }
    return slot.type === 'combinator' && (slot.combinator.type === 'selection' ? slot.combinator.members.some(({ op }) => op?.condition?.held === true) : false);
  }

  /**
   * Whether an earlier task sent the step. History may have it further on:
   * behind the outcomes that were recorded while that task ran.
   */
  #recordedAhead(entry: OutboxEntry): boolean {
    const receipt = entry.step.kind === 'command' && entry.step.command.type === 'cancel_selection_operation';
    return this.#history.slice(this.#cursor).some((event) => (receipt || (this.#isRecord(event) && event.payload['sequence'] === entry.sequence)) && entry.match(event) === null);
  }

  /** Refuses a scope opened after `closer`, a command a checkpoint cannot carry. */
  #checkScopeAfter(closer: string | null): void {
    if (closer !== null) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `a cancellation scope was opened after ${closer} in the same workflow task; Native opens a scope only after a checkpoint of the task's earlier commands, which cannot carry ${closer}. Open the scope before it, or after waiting for an activity or a timer`,
        ),
      );
    }
  }

  /**
   * Keeps a scope that opens in the next task, and every step behind it: a
   * replay opens the scope first. Only the answers to updates go out now.
   */
  #hold(slots: readonly Slot[], held = this.#heldSlots): void {
    for (const slot of slots) {
      if (slot.type !== 'update') {
        held.push(slot);
      } else if (!this.#commitUpdate(slot)) {
        return;
      }
    }
  }

  /**
   * Before a replay opens a scope: a recorded task that requested another
   * scope's cancellation had ended there, without the history that follows.
   * The next one opened the scope, then went on from the conditions that the
   * first had found true.
   */
  #findHeldScope(): void {
    const sequence = this.#peekSequence();
    const opened = this.#lookahead('CancellationScopeOpened', sequence);
    // An outcome behind a recorded step came while the task ran, so the workflow saw it in a later one.
    const later = (at: number): boolean => {
      const read = this.#history.slice(at, this.#cursor);
      const step = read.findIndex((event) => this.#isRecord(event) && Number(event.payload['sequence']) >= this.#heldScope);
      return step >= 0 && read.slice(step).some((event) => !this.#recordedByTask(event));
    };
    if (!this.#outbox.some(({ step, at }) => step.kind === 'command' && step.command.type === 'request_scope_cancellation' && !later(at))) {
      return;
    }
    this.#scopeHeldAt = this.#cursor;
    this.#heldScope = sequence;
    const found = [...this.#foundTrue].flatMap(([had, events]) => {
      const early = had > this.#cursor ? events.filter((event) => opened === undefined || event.sequence < opened.sequence) : [];
      if (early.length > 0) {
        this.#foundTrue.set(had, events.filter((event) => !early.includes(event)));
      }
      return early;
    });
    if (found.length > 0) {
      this.#foundTrue.set(this.#cursor, [...(this.#foundTrue.get(this.#cursor) ?? []), ...found]);
      this.#foundTrue = new Map([...this.#foundTrue].sort(([left], [right]) => left - right));
    }
  }

  /** Commits what the workflow reached. `behind` comes with the next commit, before what this one leads to. */
  async #commit(behind: Slot[] = []): Promise<void> {
    if (this.#poisoned() || this.#disposed) {
      this.#slots = [];
      return;
    }
    if (!this.#checkSlots()) {
      return;
    }
    const slots = this.#slots;
    this.#slots = behind;
    if (this.#heldSlots.length > 0) {
      this.#hold(slots, this.#behindHeld);
      return;
    }
    for (const [index, slot] of slots.entries()) {
      if (this.#afterDelivery.length > 0 || (slot.type === 'scope' && this.#opensAfterDelivery())) {
        this.#afterDelivery.push(...slots.slice(index));
        return;
      }
      if (slot.type === 'scope') {
        if (this.#opensInNextTask() || this.#cannotOpen()) {
          this.#hold(slots.slice(index));
          return;
        }
        if (!(await this.#runSent(this.#outbox))) {
          this.#dueLocals = [];
          return;
        }
        // Other branches go on while the Server opens the scope. A replay doesn't wait for it, so they go on first.
        await this.#drain();
        if (this.#poisoned() || this.#disposed) {
          return;
        }
        this.#findHeldScope();
        await this.#commitScope(slot.scope);
        continue;
      }
      if (slot.type === 'local') {
        if (!this.#commitLocal(slot)) {
          return;
        }
        continue;
      }
      if (!this.#commitSlot(slot)) {
        return;
      }
    }
  }

  /** Checks the slots before any is committed; false, with the slots dropped, when the run was refused. */
  #checkSlots(): boolean {
    try {
      this.#checkSlotsReady();
    } catch (error) {
      this.#slots = [];
      if (error instanceof WorkflowShapeError) {
        this.#refuse(error);
        return false;
      }
      throw error;
    }
    return true;
  }

  /** Throws when an update handler, a wait or a combinator member is not ready to commit. */
  #checkSlotsReady(): void {
    for (const slot of this.#slots) {
      if (slot.type === 'update' && !slot.outcome.settled) {
        throw this.#poison(
          new WorkflowShapeError(
            'update_handler_not_settled',
            `the handler for update ${slot.name} did not settle before the workflow went quiet; update handlers cannot await durable calls`,
          ),
        );
      }
    }
    this.#checkWaits();
    this.#checkScopeOpenings();
    for (const slot of this.#slots) {
      if (slot.type === 'combinator') {
        this.#checkCombinatorReady(slot.combinator);
      }
    }
  }

  /** Throws when a combinator member did not reach its durable call. */
  #checkCombinatorReady(combinator: CombinatorState): void {
    for (const member of combinator.members) {
      if (member.group !== null) {
        this.#checkGroupMember(combinator, member);
        continue;
      }
      if (member.op === null && !member.held) {
        throw this.#poison(
          new WorkflowShapeError(
            'group_member_not_ready',
            `${combinator.label} member ${member.index} did not reach its durable call before the workflow went quiet${member.settled ? ` (it settled first: ${errorMessage(member.value)})` : ''}; every member branch must make its one activity or timer call through its member context without awaiting history`,
          ),
        );
      }
    }
    if (combinator.type === 'selection' && !combinator.members.some((member) => member.notStarted)) {
      this.#checkPair(combinator);
    }
  }

  /** Commits one slot that commits synchronously; false when the run stopped (refused or nondeterministic). */
  #commitSlot(slot: Exclude<Slot, { type: 'scope' | 'local' }>): boolean {
    switch (slot.type) {
      case 'op':
        if (this.#refusesNewChild([slot.op])) {
          return false;
        }
        if (slot.op.kind === 'signal' && inspect(slot.op.promise).settled) {
          return true; // the task's messages had its signal
        }
        if (slot.op.condition?.held === true) {
          this.#commitHeld(slot.op, this.#allocate());
        } else {
          this.#commitOp(slot.op, this.#allocate());
        }
        return true;
      case 'combinator':
        if (this.#refusesNewChild(slot.combinator.members.flatMap((member) => (member.group === null ? [member.op] : member.group.members.map((inner) => inner.op))))) {
          return false;
        }
        this.#commitCombinator(slot.combinator);
        return true;
      case 'request-cancel':
        if (!slot.alreadyRequested || this.#requestRecorded(slot.scope)) {
          this.#commitRequest(slot.scope);
        }
        return true;
      case 'cancel-selection':
        this.#commitCancelSelection(slot.combinator, slot.member);
        return true;
      case 'update':
        return this.#commitUpdate(slot);
      case 'side-effect':
        return this.#commitSideEffect(slot);
      case 'upsert':
        return this.#commitUpsert(slot);
      case 'stream':
        return this.#commitStream(slot);
      case 'external-signal':
        return this.#commitExternalSignal(slot);
      case 'version':
        return this.#commitVersion(slot);
      case 'continue':
        this.#commitContinue(slot.command);
        return true;
      case 'complete':
        this.#commitComplete(slot.result);
        return true;
      case 'fail':
        this.#commitFail(slot.error);
        return true;
    }
  }

  /** Sends continue-as-new. */
  #commitContinue(command: Command): void {
    if (command['target_build'] !== undefined && this.#nextRecord() === undefined && this.#lacks('target_build')) {
      this.#refuse(
        new WorkflowShapeError(
          'unsupported_capability',
          'continue-as-new with a target build needs a Server that routes runs to builds',
          'target_build',
        ),
      );
      return;
    }
    this.#refuseForgotten();
    const sequence = this.#allocate();
    this.#push(
      { kind: 'command', sequence, command },
      sequence,
      (event) =>
        (event.event_type === 'WorkflowContinuedAsNew' && (event.payload['sequence'] === undefined || event.payload['sequence'] === sequence)) || this.#cancelledClose(event)
          ? null
          : `the workflow continued as new at sequence ${sequence}, where history records ${event.event_type}`,
      () => {
        this.#closed = true;
      },
    );
  }

  /** A step's promise that is sent as a value, also inside a text, stands for a result that was never awaited. */
  #refuseAsValue(promise: DurablePromise<unknown>, label: string, call: CallSite): void {
    const say = (): string => `the workflow used ${label} as a value without awaiting it${calledAt(call)}. Add the missing \`await\``;
    promiseHints.set(promise, say);
    onText(promise, () => {
      if (!consumed(promise) && this.#cursor >= this.#history.length) {
        this.#madeText = { say, activation: this.#activation };
      }
    });
  }

  /**
   * Text made from a promise is harmless in a log or an error, but no step or
   * result may carry it. Only text that this task made at the end of history
   * counts: a worker that replays the run can't tell which task made the rest.
   */
  #refuseMadeText(sent: unknown): boolean {
    if (this.#madeText?.activation !== this.#activation || this.#nextRecord() !== undefined || !holdsText(sent, PROMISE_TEXT, new Set())) {
      return false;
    }
    this.#refuse(new WorkflowShapeError('step_never_awaited', this.#madeText.say()));
    return true;
  }

  /**
   * Refuses to complete a workflow, or to continue it as new, while an
   * activity or a timer that it called in this task was never awaited: the
   * Server would cancel the step before it began, and the run would look like
   * a success. A run that ended this way still replays.
   *
   * It is only logged when the workflow got past another `await` after the
   * call: that one may have decided that the step isn't needed, and whether it
   * took a new task is a matter of timing. So is whether a step that did start
   * ends, or fails, before the workflow does.
   */
  #refuseForgotten(): void {
    if (this.#nextRecord() !== undefined || this.#runRequest !== null) {
      return;
    }
    const warn = (label: string, call: CallSite, promise: DurablePromise<unknown>, sequence: number | null, never = false): void => {
      const { settled, fulfilled, value } = inspect(promise);
      if (!fulfilled) {
        this.log('warn', `the workflow ended without awaiting ${label}${calledAt(call)}, which ${settled ? `had failed: ${errorMessage(value)}` : never ? 'never started' : 'was still open and is cancelled'}. Add the missing \`await\`, or call .ignore() on the step if you left it out on purpose`, { sequence });
      }
    };
    for (const [promise, { label, call }] of this.#localPromises) {
      if (!consumed(promise) && !misuse(promise).ignored) {
        warn(label, call, promise, null);
      }
    }
    const fresh = new Set(this.#unrecordedCommands().map(({ sequence }) => sequence));
    for (const [sequence, op] of this.#ops) {
      if (!forgotten(op)) {
        continue;
      }
      if (!fresh.has(sequence) || this.#decidedSince(op)) {
        warn(op.label, op.call, op.promise, sequence, fresh.has(sequence));
        continue;
      }
      throw this.#poison(
        new WorkflowShapeError(
          'step_never_awaited',
          `the workflow ended without awaiting ${op.label}, so it would never run${calledAt(op.call)}. Add the missing \`await\`, or call .ignore() on the step if you left it out on purpose`,
        ),
      );
    }
  }

  /** Whether the workflow got past an `await` since it called the step. That the step's own scope returned is none. */
  #decidedSince(op: OpState): boolean {
    const around = new Set<DurablePromise<unknown>>();
    for (let scope: ScopeState | null = op.scope; scope?.handle != null; scope = scope.parent) {
      if (inspect(scope.handle).fulfilled) {
        around.add(scope.handle);
      }
    }
    return [...this.#promises].some((promise) => !around.has(promise) && passedSince(promise, op.promise));
  }

  /**
   * Refuses a `TypeError` that comes from a missing `await`: workflow code
   * read a property of a step's promise that only the result has, on the line
   * that threw, and never awaited the step. Any other error is the workflow's
   * own result.
   */
  #refuseMisread(error: unknown): void {
    if (!(error instanceof TypeError) || this.#nextRecord() !== undefined || this.#runRequest !== null) {
      return;
    }
    const place = placeOf(error);
    for (const op of this.#ops.values()) {
      const read = misuse(op.promise).reads.find(({ call }) => place !== null && placeOf(call) === place)?.property;
      if (read !== undefined && forgotten(op)) {
        throw this.#poison(
          new WorkflowShapeError(
            'step_never_awaited',
            `the workflow read "${read}" from ${op.label} without awaiting it${calledAt(op.call)}, and then failed: ${errorMessage(error)}. Add the missing \`await\``,
          ),
        );
      }
    }
  }

  /** Completes the workflow with `result`. */
  #commitComplete(result: unknown): void {
    this.#refuseForgotten();
    this.#push(
      { kind: 'command', sequence: null, command: { type: 'complete_workflow', result } },
      null,
      (event) =>
        (event.event_type === 'WorkflowCompleted' && deepEqual(this.#recordedValue(event.payload['output'], event), result)) ||
        (this.#cancelledClose(event) && cleanupOutcome(event) !== 'failed')
          ? null
          : `the workflow completed with a different result than history records`,
      () => {
        this.#closed = true;
      },
    );
  }

  /** Fails the workflow with the error its code threw. */
  #commitFail(error: unknown): void {
    this.#refuseMisread(error);
    this.#push(
      { kind: 'command', sequence: null, command: failWorkflowCommand(error, this.#interruption(error)) },
      null,
      (event) => (event.event_type === 'WorkflowFailed' || this.#cancelledClose(event) ? null : 'the workflow failed where history records otherwise'),
      () => {
        this.#closed = true;
      },
    );
  }

  /**
   * Which interruption ended the workflow: the kind of the run's own request
   * if `error` is what it raised, and hides no other error. Native records
   * any other failure as a failed cleanup.
   */
  #interruption(error: unknown): 'cancellation' | 'timeout_cleanup' | null {
    if (!(error instanceof CancelledError) || error.cause !== undefined || !this.#interruptions.has(error)) {
      return null;
    }
    return this.#runRequest?.rootTimeout === true ? 'timeout_cleanup' : 'cancellation';
  }

  /** Remembers `error` as the run's own interruption if it is `byRun`. */
  #interrupts(error: CancelledError, byRun: boolean): CancelledError {
    if (byRun) {
      this.#interruptions.add(error);
    }
    return error;
  }

  #notStartedError(label: string, scope: ScopeState): CancelledError {
    return this.#interrupts(new CancelledError(`${label} was not started: its cancellation scope was cancelled`, scope.id, scope.reason), this.#cancelledByRun(scope));
  }

  /**
   * Whether the run's own request cancelled `scope`, and not a request of
   * workflow code for the scope or one around it. In a child, the lineage
   * begins with the parent's request, so every entry counts.
   */
  #cancelledByRun(scope: ScopeState): boolean {
    const request = this.#runRequest;
    let current: ScopeState | null = scope;
    while (current !== null && !current.root && current.requestId === null) {
      current = current.shieldParent ? null : current.parent;
    }
    if (request === null || current === null || current.root) {
      return request !== null && current !== null;
    }
    const { requestId } = current;
    return this.#index.all('CancellationScopeRequested', current.id).some(({ payload }) => {
      const lineage = isRecord(payload['cancellation']) ? payload['cancellation']['lineage'] : null;
      return payload['request_id'] === requestId && Array.isArray(lineage) && lineage.some((entry) => isRecord(entry) && entry['scope_id'] === 'root' && entry['request_id'] === request.requestId);
    });
  }

  /**
   * Once the run's cancellation is requested, delivered or not, Native closes
   * the run as cancelled whatever terminal command it gets; during timeout
   * cleanup, as timed out, with the command's cleanup outcome.
   */
  #cancelledClose(event: HistoryEvent): boolean {
    if (this.#runRequest === null) {
      return false;
    }
    if (event.event_type === 'WorkflowTimedOut') {
      return this.#runRequest.cause === 'timeout' && timeoutCleanupOutcome(event) !== null;
    }
    return event.event_type === 'WorkflowCancelled';
  }

  #commitSideEffect(slot: Extract<Slot, { type: 'side-effect' }>): boolean {
    const recorded = this.#nextRecord();
    let value: unknown;
    if (recorded !== undefined) {
      if (recorded.event_type !== 'SideEffectRecorded') {
        const at = recorded.payload['sequence'];
        this.#nondeterministic(`the workflow recorded a side effect where history records ${recorded.event_type}`, typeof at === 'number' ? at : null, recorded.event_type);
        return false;
      }
      value = this.#recordedValue(recorded.payload['result'] ?? null, recorded);
      if (slot.read !== undefined && slot.read(value) === undefined) {
        const at = recorded.payload['sequence'];
        this.#nondeterministic(`the workflow read ${slot.label ?? 'a side effect'} where history records another side effect`, typeof at === 'number' ? at : null, recorded.event_type);
        return false;
      }
    } else {
      try {
        value = slot.fn();
      } catch (error) {
        if (this.halted) {
          return false;
        }
        value = sideEffectFailure(error);
      }
      if (isThenable(value)) {
        Promise.resolve(value).catch(() => undefined);
        this.#refuse(
          new WorkflowShapeError(
            'side_effect_not_synchronous',
            'a side effect function returned a promise; ctx.sideEffect() records a value the function computes synchronously',
          ),
        );
        return false;
      }
      if (value === undefined) {
        value = null;
      }
    }
    const sequence = this.#allocate();
    this.#push({ kind: 'command', sequence, command: { type: 'record_side_effect', result: snapshot(value) } }, sequence, (event) =>
      event.event_type === 'SideEffectRecorded' && event.payload['sequence'] === sequence
        ? null
        : `the workflow recorded a side effect at sequence ${sequence}, where history records ${event.event_type}`,
    );
    const failure = slot.read === undefined ? readSideEffectFailure(value) : null;
    settle(slot.promise, failure === null, failure ?? (slot.read === undefined ? value : slot.read(value)));
    this.#resettle = true;
    return true;
  }

  #commitUpsert(slot: Extract<Slot, { type: 'upsert' }>): boolean {
    const recorded = this.#nextRecord();
    if (recorded !== undefined && recorded.event_type !== slot.event) {
      const at = recorded.payload['sequence'];
      this.#nondeterministic(`the workflow made ${slot.label} where history records ${recorded.event_type}`, typeof at === 'number' ? at : null, recorded.event_type);
      return false;
    }
    const sequence = this.#allocate();
    this.#push({ kind: 'command', sequence, command: slot.command }, sequence, (event) =>
      event.event_type === slot.event && event.payload['sequence'] === sequence
        ? null
        : `the workflow made ${slot.label} at sequence ${sequence}, where history records ${event.event_type}`,
    );
    return true;
  }

  /**
   * A workflow stream directive. The Server applies it in the completion that
   * records its side effect, so replay takes the recorded side effect and
   * appends nothing again. Its ordinal counts the run's directives, and the
   * worker derives the items' idempotency keys from it.
   */
  #commitStream(slot: Extract<Slot, { type: 'stream' }>): boolean {
    const recorded = this.#nextRecord();
    if (recorded !== undefined && recorded.event_type !== 'SideEffectRecorded') {
      const at = recorded.payload['sequence'];
      this.#nondeterministic(`the workflow made ${slot.label} where history records ${recordedLabel(recorded)}`, typeof at === 'number' ? at : null, recorded.event_type);
      return false;
    }
    if (recorded === undefined && this.#lacks('workflow_streams')) {
      this.#refuse(
        new WorkflowShapeError('unsupported_capability', `${slot.label} needs a Server that stores workflow streams`, 'workflow_streams'),
      );
      return false;
    }
    const sequence = this.#allocate();
    const directive = { ...slot.directive, command_ordinal: this.#streamDirectives++ };
    this.#push({ kind: 'command', sequence, command: { type: 'record_side_effect', result: null, workflow_stream: directive } }, sequence, (event) =>
      event.event_type === 'SideEffectRecorded' && event.payload['sequence'] === sequence
        ? null
        : `the workflow made ${slot.label} at sequence ${sequence}, where history records ${recordedLabel(event)}`,
    );
    return true;
  }

  /**
   * A signal to another workflow. Native delivers it in the completion that
   * records it and records the outcome beside it, so replay takes the
   * recorded `ExternalSignalRequested` and settles at the outcome after it;
   * nothing is sent again.
   */
  #commitExternalSignal(slot: Extract<Slot, { type: 'external-signal' }>): boolean {
    const recorded = this.#nextRecord();
    if (recorded !== undefined && recorded.event_type !== 'ExternalSignalRequested') {
      const at = recorded.payload['sequence'];
      this.#nondeterministic(`the workflow sent a ${slot.label} where history records ${recordedLabel(recorded)}`, typeof at === 'number' ? at : null, recorded.event_type);
      return false;
    }
    const sequence = this.#allocate();
    const external = { promise: slot.promise, label: slot.label, acknowledged: false };
    this.#externalSignals.set(sequence, external);
    const command = slot.command;
    this.#push(
      { kind: 'command', sequence, command },
      sequence,
      (event) => {
        const payload = event.payload;
        if (event.event_type !== 'ExternalSignalRequested' || payload['sequence'] !== sequence) {
          return `the workflow sent a ${slot.label} at sequence ${sequence}, where history records ${recordedLabel(event)}`;
        }
        if (payload['target_workflow_instance_id'] !== command['workflow_id'] || (payload['target_workflow_run_id'] ?? null) !== command['run_id'] || payload['signal_name'] !== command['signal_name']) {
          const run = typeof payload['target_workflow_run_id'] === 'string' ? ` run ${payload['target_workflow_run_id']}` : '';
          return `the workflow sent a ${slot.label} at sequence ${sequence}, where history records signal ${String(payload['signal_name'])} to workflow ${String(payload['target_workflow_instance_id'])}${run}`;
        }
        return null;
      },
      (event) => {
        external.acknowledged = true;
        this.#checkArguments('signal', command['signal_name'], sequence, command['arguments'], event);
      },
    );
    return true;
  }

  /** Compares the arguments of a recorded step with the ones that the code gives it now. */
  #checkArguments(kind: ChangedArguments['kind'], stepName: unknown, sequence: number, current: unknown, event: HistoryEvent): void {
    const { onChangedArguments, decodePayload } = this.#options;
    if (onChangedArguments === undefined) {
      return;
    }
    const step = { kind, name: String(stepName), sequence };
    let differences: ChangedArguments['differences'] | null;
    try {
      const recorded = kind === 'signal' ? event.payload['arguments'] : record(event.payload['activity'])['arguments'];
      differences = compareArguments(recorded, current as readonly unknown[], decodePayload);
    } catch (error) {
      this.notCompared.push(`${changedStep({ ...step, differences: [] })}: ${errorMessage(error)}`);
      return;
    }
    if (differences !== null && differences.length > 0) {
      const message = onChangedArguments({ ...step, differences });
      if (message !== null) {
        this.#argumentsChanged = true;
        this.#nondeterministic(message, sequence, event.event_type);
      }
    }
  }

  /** Settles the signal to another workflow that a recorded outcome resolves. */
  #applyExternalSignalOutcome(event: HistoryEvent, sequence: unknown): void {
    const external = typeof sequence === 'number' ? this.#externalSignals.get(sequence) : undefined;
    if (external === undefined) {
      this.#nondeterministic(`${event.event_type} resolves sequence ${String(sequence)}, which this workflow did not send as a signal to another workflow`, typeof sequence === 'number' ? sequence : null, event.event_type);
      return;
    }
    this.#externalSignals.delete(sequence as number);
    settle(external.promise, true, externalSignalResult(event));
  }

  /**
   * A local activity. Replay takes the recorded `ActivityScheduled` and waits
   * for its terminal event. At the frontier the worker's route runs every
   * attempt now, during the task, and the call settles with the report before
   * workflow code continues; the report is sent as `record_local_activity`,
   * which Native records as the activity's schedule, attempts and outcome.
   */
  #commitLocal(slot: Extract<Slot, { type: 'local' }>): boolean {
    const recorded = this.#nextRecord();
    const base: Command = { type: 'record_local_activity', activity_type: slot.activityType, arguments: slot.args, ...slot.fields };
    const match = (sequence: number) => (event: HistoryEvent): string | null =>
      event.event_type === 'ActivityScheduled' && event.payload['sequence'] === sequence && isLocalRecord(event.payload) && event.payload['activity_type'] === slot.activityType
        ? null
        : `the workflow ran ${slot.label} at sequence ${sequence}, where history records ${recordedLabel(event)}`;
    if ((recorded?.event_type === 'CooperativeCancellationDelivered' && recorded.payload['call_kind'] === CALL_KIND.local) || this.#deliveredInstead(slot.promise, recorded)) {
      this.#commitReplaced(slot, base, match);
      return true;
    }
    if (recorded !== undefined) {
      if (recorded.event_type !== 'ActivityScheduled' || !isLocalRecord(recorded.payload) || recorded.payload['activity_type'] !== slot.activityType) {
        const at = recorded.payload['sequence'];
        this.#nondeterministic(`the workflow ran ${slot.label}, where history records ${recordedLabel(recorded)}`, typeof at === 'number' ? at : null, recorded.event_type);
        return false;
      }
      const sequence = this.#allocate();
      const local = { promise: slot.promise, activityType: slot.activityType, label: slot.label, acknowledged: false, heldBack: this.#cancelledBefore(slot.promise) };
      this.#locals.set(sequence, local);
      this.#push({ kind: 'command', sequence, command: base }, sequence, match(sequence), (event) => {
        local.acknowledged = true;
        this.#checkArguments('local activity', slot.activityType, sequence, slot.args, event);
      });
      return true;
    }
    const run = this.#routes?.runLocalActivity;
    if (this.#cancelledBefore(slot.promise)) {
      this.#commitReplaced(slot, base, match);
      return true;
    }
    if (run === undefined) {
      // A query or update validation replays without running anything; the
      // call stays pending at the frontier, as a side effect's would not.
      return true;
    }
    if (this.#refuseMadeText(slot.args)) {
      return false;
    }
    const sequence = this.#allocate();
    const local = { promise: slot.promise, activityType: slot.activityType, label: slot.label, acknowledged: false };
    this.#locals.set(sequence, local);
    // The command gets its outcome when the activity has run, before the task ends.
    this.#push({ kind: 'command', sequence, command: base }, sequence, match(sequence), () => {
      local.acknowledged = true;
    });
    this.#dueLocals.push({ slot, sequence, command: base, run, end: null });
    return true;
  }

  /** Whether the run's cancellation is to be delivered at a new local activity, which then doesn't run. */
  #cancelledBefore(promise: DurablePromise<unknown>): boolean {
    const requested = this.#runRequest === null && this.#shields.size === 0 && this.#history.slice(this.#cursor).some((event) => event.event_type === 'CooperativeCancellationRequested');
    return (requested || this.#runCancellationWaits()) && consumed(promise);
  }

  /** Whether history delivers the run's cancellation before `recorded`, its next step, so the local activity didn't run. */
  #deliveredInstead(promise: DurablePromise<unknown>, recorded: HistoryEvent | undefined): boolean {
    const delivery = this.#lookahead('CooperativeCancellationDelivered', null);
    return delivery !== undefined && (recorded === undefined || delivery.sequence < recorded.sequence) && this.#cancelledBefore(promise);
  }

  /** Takes the place of a local activity that doesn't run, because the run's cancellation is delivered there. */
  #commitReplaced(slot: Extract<Slot, { type: 'local' }>, command: Command, match: (sequence: number) => OutboxEntry['match']): void {
    const sequence = this.#allocate();
    const op: OpState = {
      kind: 'local',
      promise: slot.promise,
      scope: this.rootScope,
      fields: {},
      label: slot.label,
      seq: sequence,
      frame: null,
      role: 'standalone',
      combinator: null,
      identity: null,
      cancelRequested: false,
      at: null,
      condition: null,
      replaced: false,
      call: null,
    };
    this.#ops.set(sequence, op);
    this.rootScope.ops.add(op);
    this.#push({ kind: 'command', sequence, command }, sequence, match(sequence), () => {
      // It ran after all, because the workflow took steps behind it.
      const local = this.#locals.get(sequence) ?? this.#runInstead(slot, sequence);
      local.acknowledged = true;
    });
    const run = this.#routes?.runLocalActivity;
    if (run !== undefined) {
      this.#replacedLocals.push({ slot, sequence, command, run, end: null });
    }
  }

  /**
   * Whether this task still has something to apply that history lists before
   * the outcome of a local activity it runs. A replay applies it first, so the
   * activity waits for it too.
   */
  #aheadOfLocals(): boolean {
    const rest = this.#history.slice(this.#cursor);
    if (this.#shields.size === 0 && (this.#runCancellationWaits() || rest.some((event) => event.event_type === 'CooperativeCancellationRequested'))) {
      // The cancellation is delivered at the step that waits for it, but what an earlier task found comes first.
      return rest.some(isTaskOutcome);
    }
    return rest.length > 0;
  }

  /** Whether `event` belongs to a cancellation that the workflow hasn't seen yet. */
  #cancelsAhead({ event_type: type, payload }: HistoryEvent): boolean {
    if (type === 'CooperativeCancellationDelivered') {
      return this.#runRequest?.delivered !== true;
    }
    return CANCELLATION_EVENTS.has(type) && this.#scopes.find(({ id }) => id !== null && id === payload['scope_id'])?.delivered !== true;
  }

  /**
   * Runs the local activities that workflow code has called. A scope that
   * opens behind them needs it: the checkpoint before it carries their
   * outcomes. Workflow code sees them when it waits, as on replay. False when
   * the task ends at one of them.
   */
  async #runLocals(locals: readonly DueLocal[]): Promise<boolean> {
    for (const due of locals) {
      if (due.end === null && !(await this.#runLocal(due))) {
        return false;
      }
    }
    return true;
  }

  /**
   * Runs the local activities among the steps that go to the Server now, also
   * one that a cancellation would have taken the place of. Workflow code sees
   * their outcomes when it waits, or in the next task, from history.
   */
  #runSent(entries: readonly OutboxEntry[]): Promise<boolean> {
    const sent = ({ command }: DueLocal): boolean => entries.some(({ step }) => step.kind === 'command' && step.command === command);
    this.#keepReplaced(sent);
    return this.#runLocals(this.#dueLocals.filter(sent));
  }

  /** Makes local activities that the run's cancellation would have taken the place of run after all, and returns them. */
  #keepReplaced(which: (local: DueLocal) => boolean): DueLocal[] {
    // The delivery takes some out of the outbox, and later steps have their numbers then. The others stay unsent until it, also into the next task.
    this.#replacedLocals = this.#replacedLocals.filter(({ command }) => this.#outbox.some(({ step }) => step.kind === 'command' && step.command === command));
    const kept = this.#replacedLocals.filter(which);
    this.#replacedLocals = this.#replacedLocals.filter((local) => !kept.includes(local));
    for (const { slot, sequence } of kept) {
      this.#runInstead(slot, sequence);
    }
    this.#dueLocals = [...this.#dueLocals, ...kept].sort((left, right) => left.sequence - right.sequence);
    return kept;
  }

  /** A local activity that the run's cancellation doesn't take the place of. */
  #runInstead(slot: Extract<Slot, { type: 'local' }>, sequence: number): { acknowledged: boolean } {
    const local = { promise: slot.promise, activityType: slot.activityType, label: slot.label, acknowledged: false };
    this.rootScope.ops.delete(this.#ops.get(sequence) as OpState);
    this.#ops.delete(sequence);
    this.#locals.set(sequence, local);
    return local;
  }

  /**
   * The workflow goes on from the true condition `op`, so the cancellation
   * comes later than the local activities called before the condition was
   * found true. They run, and end first, as in the history that this task records.
   */
  #keepReplacedBefore(op: OpState): boolean {
    const commands = this.#outbox.map(({ step }) => (step.kind === 'command' ? step.command : null));
    const named = commands.findIndex((command) => command?.type === 'resolve_condition_wait' && command['sequence'] === op.seq);
    const kept = this.#keepReplaced(({ command }) => commands.indexOf(command) < named);
    if (kept.length === 0) {
      return false;
    }
    for (const local of kept) {
      local.first = true;
    }
    this.#namedAtOnce.unshift(...this.#trueConditions.splice(0));
    return true;
  }

  /** Runs a local activity in this process. False when its task ends without going on: the worker stops, or the Server cancelled it. */
  async #runLocal(due: DueLocal): Promise<boolean> {
    const { slot, sequence, command, run } = due;
    const report = await run({ sequence, activity_type: slot.activityType, arguments: [...slot.args], ...slot.fields, ...(this.#shields.size > 0 ? { shielded: true } : {}) });
    if (this.#disposed) {
      return false;
    }
    const fields = report === null ? {} : localReportFields(report);
    Object.assign(command, fields);
    if (report === null || report.cancelled === true) {
      const last = report === null ? sequence - 1 : sequence;
      this.#cut = true;
      this.#closed = true;
      this.#outbox = this.#outbox.filter((entry) => entry.sequence === null || entry.sequence <= last);
      return false;
    }
    if (fields['outcome'] === 'completed') {
      due.end = () => settle(slot.promise, true, this.#recordedValue(fields['result']));
    } else {
      const eventType = fields['outcome'] === 'timed_out' ? 'ActivityTimedOut' : 'ActivityFailed';
      due.end = () => settle(slot.promise, false, recordedActivityFailure(eventType, localFailurePayload(fields), slot.activityType, (value) => this.#recordedValue(value)));
    }
    return true;
  }

  /**
   * What a staged patch without a marker decides: the open turn's frozen
   * state, or null to take the old branch and record nothing. A committed
   * turn ran this code without deciding, an unready patch may still be
   * unknown to a live worker, and a step recorded after this point means the
   * code here already ran.
   */
  #stagedDecision(changeId: string): 1 | -1 | null {
    const turns = this.#turns;
    const turn = this.#turnCursor.current;
    if (turns === undefined || this.#readOnly || turn === undefined || turn.history_end_sequence !== null || this.#nextRecord() !== undefined) {
      return null;
    }
    const state = turns.patchStates !== undefined && Object.hasOwn(turns.patchStates, changeId) ? turns.patchStates[changeId] : 'unready';
    return state === 'active' ? 1 : state === 'inactive' ? -1 : null;
  }

  /** The recorded marker of a staged patch, when the turn running this code recorded it. */
  #stagedMarker(changeId: string): HistoryEvent | undefined {
    const recorded = this.#nextRecord();
    if (recorded?.event_type !== 'VersionMarkerRecorded' || recorded.payload['change_id'] !== changeId) {
      return undefined;
    }
    const end = this.#turnCursor.current?.history_end_sequence ?? null;
    return end === null || recorded.sequence <= end ? recorded : undefined;
  }

  /** Decides a staged patch: its recorded marker, the open turn's frozen state, or the old branch. */
  #commitStagedPatch(slot: Extract<Slot, { type: 'version' }>): boolean {
    const marker = this.#stagedMarker(slot.changeId);
    let version: number;
    if (marker !== undefined) {
      const { version: recorded, min_supported: min, max_supported: max, sequence } = marker.payload;
      if ((recorded !== 1 && recorded !== -1) || min !== DEFAULT_VERSION || max !== 1) {
        this.#nondeterministic(
          `history records version ${String(recorded)} in the range ${String(min)} to ${String(max)} for change ${slot.changeId}, which this workflow declares as a staged patch`,
          typeof sequence === 'number' ? sequence : null,
          marker.event_type,
        );
        return false;
      }
      version = recorded;
    } else {
      const decided = this.#stagedDecision(slot.changeId);
      if (decided === null) {
        settle(slot.promise, true, DEFAULT_VERSION);
        this.#resettle = true;
        return true;
      }
      version = decided;
    }
    this.#pushVersionMarker(slot, version);
    settle(slot.promise, true, version);
    this.#resettle = true;
    return true;
  }

  /** Sends, or matches, the marker of a decided version. */
  #pushVersionMarker(slot: Pick<Extract<Slot, { type: 'version' }>, 'changeId' | 'min' | 'max'> & { staged?: boolean }, version: number): void {
    const sequence = this.#allocate();
    const command: Command = {
      type: 'record_version_marker',
      change_id: slot.changeId,
      version,
      min_supported: slot.min,
      max_supported: slot.max,
    };
    this.#push({ kind: 'command', sequence, command }, sequence, (event) =>
      event.event_type === 'VersionMarkerRecorded' && event.payload['sequence'] === sequence && event.payload['change_id'] === slot.changeId
        ? null
        : `the workflow recorded version marker ${slot.changeId} at sequence ${sequence}, where history records ${event.event_type}`,
    );
    if (slot.staged === true) {
      (this.#outbox.at(-1) as OutboxEntry).staged = true;
    }
  }

  #commitVersion(slot: Extract<Slot, { type: 'version' }>): boolean {
    if (slot.staged) {
      return this.#commitStagedPatch(slot);
    }
    const recorded = this.#nextRecord();
    const recordedAt = recorded?.payload['sequence'];
    const at = typeof recordedAt === 'number' ? recordedAt : null;
    let version: number;
    if (recorded?.event_type === 'VersionMarkerRecorded') {
      if (recorded.payload['change_id'] !== slot.changeId) {
        this.#nondeterministic(
          `the workflow checked change ${slot.changeId}, where history records change ${String(recorded.payload['change_id'])}`,
          at,
          recorded.event_type,
        );
        return false;
      }
      version = Number(recorded.payload['version']);
    } else if (recorded !== undefined) {
      // History from before the change: it recorded another step here.
      version = DEFAULT_VERSION;
    } else {
      if (Object.hasOwn(this.#turns?.patchStates ?? {}, slot.changeId)) {
        this.#refuse(undeclaredPatch([slot.changeId], slot.patch));
        return false;
      }
      version = slot.max;
    }
    if (!Number.isSafeInteger(version) || version < slot.min || version > slot.max) {
      this.#nondeterministic(
        `change ${slot.changeId} has version ${String(version)} in history, outside the supported range ${slot.min} to ${slot.max}`,
        at,
        recorded?.event_type ?? 'VersionMarkerRecorded',
      );
      return false;
    }
    if (recorded === undefined || recorded.event_type === 'VersionMarkerRecorded') {
      this.#pushVersionMarker(slot, version);
    }
    settle(slot.promise, true, version);
    this.#resettle = true;
    return true;
  }

  /**
   * Decodes a recorded payload. A codec refusal of a payload that `event`
   * carries becomes a {@link HistoryPayloadError} at that event, which fails
   * the task as `payload_type_mismatch`.
   */
  #recordedValue(payload: unknown, event?: HistoryEvent): unknown {
    const decode = this.#options.decodePayload;
    if (decode === undefined) {
      return payload;
    }
    try {
      return decode(payload);
    } catch (error) {
      if (event !== undefined && error instanceof CodecError && !(error instanceof HistoryPayloadError)) {
        throw new HistoryPayloadError(event.event_type, event.sequence, error);
      }
      throw error;
    }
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
    if (op.kind === 'activity' && op.fields['worker_session'] !== undefined && this.#lacks('worker_sessions') && this.#nextRecord() === undefined) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_capability',
          `${op.label} runs in a worker session, which needs the option workerSessions on the workflow worker`,
          'worker_sessions',
        ),
      );
    }
    op.seq = sequence;
    this.#ops.set(sequence, op);
    const scopeId = op.scope.root ? null : op.scope.id;
    const command: Command = { type: COMMAND_TYPE[op.kind], ...op.fields, ...this.#scopeField(op.scope), ...(op.frame ?? {}) };
    const eventType = RECORDED_EVENT[op.kind];
    this.#push({ kind: 'command', sequence, command }, sequence, (event) => {
      const reused = (op.kind === 'activity' || (op.kind === 'service' && event.event_type.startsWith('ServiceCall'))) && this.#reusedResults.has(event.sequence);
      if ((event.event_type !== eventType && !reused) || event.payload['sequence'] !== sequence) {
        return `the workflow scheduled ${op.label} at sequence ${sequence}, where history records ${event.event_type}`;
      }
      return opKindMismatch(op, sequence, event.payload) ?? this.#opPlacementMismatch(op, sequence, scopeId, event.payload);
    }, (event) => {
      const identity = event.payload[IDENTITY_FIELD[op.kind]];
      op.identity = typeof identity === 'string' ? identity : null;
      if (op.kind === 'activity' || op.kind === 'child') {
        const surface = isRecord(event.payload['activity']) ? event.payload['activity'] : event.payload;
        // The recorded policy counts, also the `abandon` of a child whose command had none.
        op.fields['cancellation_policy'] = surface['cancellation_policy'] ?? (op.kind === 'child' ? 'abandon' : op.fields['cancellation_policy']);
      }
      if (op.kind === 'activity') {
        this.#checkArguments('activity', op.fields['activity_type'], sequence, op.fields['arguments'], event);
      }
    });
  }

  /**
   * Refuses a new child that reserves timeout cleanup where the host has none.
   */
  #refusesNewChild(ops: ReadonlyArray<OpState | null>): boolean {
    const reserves = ops.some((op) => op !== null && op.kind === 'child' && op.fields['timeout_cleanup_seconds'] !== undefined);
    if (!reserves || !this.#lacks('timeout_cleanup') || this.#nextRecord() !== undefined) {
      return false;
    }
    this.#refuse(
      new WorkflowShapeError('unsupported_capability', "a child's timeoutCleanupSeconds needs a Server that gives a run time to clean up", 'timeout_cleanup'),
    );
    return true;
  }

  /** How a recorded op differs from this one in cancellation scope or frame, or null. */
  #opPlacementMismatch(op: OpState, sequence: number, scopeId: string | null, payload: Record<string, unknown>): string | null {
    if ((this.#recordedScopeId(payload) ?? null) !== scopeId) {
      return `${op.label} at sequence ${sequence} belongs to another cancellation scope than history records`;
    }
    for (const field of FRAME_FIELDS) {
      const authored = op.frame?.[field];
      if (!deepEqual(withoutSiblings(authored), withoutSiblings(payload[field]))) {
        return `${op.label} at sequence ${sequence} has ${field} ${JSON.stringify(authored)}, where history records ${JSON.stringify(payload[field])}`;
      }
    }
    return null;
  }

  /** Workflow code awaits a member that lost its race and never started, or a wait that lost: it starts now, as a call of its own. */
  #startLoser(op: OpState): void {
    watch(op.promise, null);
    if (inspect(op.promise).settled || this.halted) {
      return;
    }
    op.replaced = true;
    op.scope.ops.delete(op);
    this.#messageWaits.delete(op);
    guarded(
      this,
      () => {
        if (op.condition !== null) {
          op.condition.done = true;
          return this.createCondition(op.scope, op.condition.key, op.condition.predicate, op.condition.options, op.promise);
        }
        return op.kind === 'signal' ? this.createSignalWait(op.scope, String(op.fields['signal_name']), null, op.promise) : this.createOp(op.scope, null, op.kind, op.fields, op.label, op.promise);
      },
      () => op.promise,
    );
  }

  #startLosingGroup(group: CombinatorState): void {
    watch(group.handle, null);
    if (this.halted) {
      return;
    }
    guarded(
      this,
      () => {
        this.#assertCanSchedule();
        if (this.#delivered(group.scope)) {
          group.done = true;
          settle(group.handle, false, this.#notStartedError(group.label, group.scope));
          return;
        }
        this.#slots.push({ type: 'combinator', combinator: group });
        group.scope.combinators.add(group);
        this.#waitables.add({ promise: group.handle, label: group.label, waitsFor: group });
      },
      () => undefined,
    );
  }

  #commitCombinator(combinator: CombinatorState): void {
    const decided = combinator.members.some((member) => member.held);
    if (combinator.type === 'selection' && (decided || combinator.winner !== null || this.#commitDecided(combinator))) {
      // A race that is decided when it begins starts nothing else.
      return;
    }
    const sent = combinator.members.filter((member) => !member.held && !member.settled);
    if (sent.length === 0) {
      return;
    }
    if (combinator.policy === 'cancel_remaining' && this.#nextRecord() === undefined) {
      // Native refuses a cancel_remaining member that waits for its own
      // cancellation to complete (parallel_group_wait_cancellation_unqualified).
      const waiting = sent.find((member) => member.op?.fields['cancellation_policy'] === 'wait_cancellation_completed');
      if (waiting !== undefined) {
        throw this.#poison(
          new WorkflowShapeError(
            'unsupported_group_member',
            `${combinator.label} member ${waiting.index} (${(waiting.op as OpState).label}) sets cancellationPolicy 'wait_cancellation_completed'; Native does not admit it in a cancel_remaining group. Use 'try_cancel' or 'abandon', or the propagate policy`,
          ),
        );
      }
    }
    combinator.before = { authored: this.#authored, live: this.#live };
    const next = this.#nextRecord();
    const base = this.#allocate();
    const size = sent.length;
    combinator.base = base;
    const ops = sent.map((member) => member.op as OpState);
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
      const kinds = combinator.members.map((member) => (member.group !== null ? 'group' : (member.op as OpState).kind));
      const kind = selectionKind(kinds[0] as string, kinds[1] as string);
      const size = combinator.members.reduce((total, member) => total + (member.group?.members.length ?? 1), 0);
      combinator.id = `select-calls:${base}:${size}`;
      this.#selections.set(combinator.id, combinator);
      ops.length = 0;
      let memberBase = base;
      combinator.members.forEach((member, index) => {
        const width = member.group?.members.length ?? 1;
        const leaves = member.group !== null ? member.group.members.map((leaf) => leaf.op as OpState) : [member.op as OpState];
        if (member.group !== null) {
          member.group.base = memberBase;
          member.group.id = `${groupPrefix('child')}:${memberBase}:${width}`;
        }
        leaves.forEach((op, offset) => {
          const frame: Record<string, unknown> = {
            parallel_group_id: combinator.id,
            parallel_group_kind: kind,
            parallel_group_mode: 'select',
            parallel_group_base_sequence: base,
            parallel_group_size: size,
            parallel_group_index: ops.length,
            selection_member_key: member.key,
            selection_member_index: index,
            selection_member_base_sequence: memberBase,
            selection_member_size: width,
            selection_member_kind: kinds[index],
          };
          if (member.group !== null) {
            const inner: Record<string, unknown> = {
              parallel_group_id: member.group.id,
              parallel_group_kind: 'child',
              parallel_group_base_sequence: memberBase,
              parallel_group_size: width,
              parallel_group_index: offset,
            };
            op.frame = { ...inner, parallel_group_path: [frame, inner] };
          } else {
            op.frame = { ...frame, parallel_group_path: [frame] };
          }
          ops.push(op);
        });
        memberBase += width;
      });
    }
    combinator.span = ops.length;
    // The run's cancellation took the place of the whole group, as one step. So
    // the other members have no number in history, and mustn't take one there.
    const replaced = next?.event_type === 'CooperativeCancellationDelivered' && next.payload['call_kind'] === 'parallel' && next.payload['sequence'] === base;
    ops.forEach((op, index) => {
      this.#commitOp(op, index === 0 ? base : replaced ? -base - index : this.#allocate());
    });
  }

  /**
   * Commits a race with a condition that is true when the race begins: it wins,
   * and only its wait is opened, outside the race. Returns false for any other race.
   */
  #commitDecided(race: CombinatorState): boolean {
    const conditions = race.members.flatMap(({ op }) => (op?.condition ? [op] : []));
    const recorded = this.#nextRecord();
    let op: OpState | undefined;
    if (recorded === undefined) {
      op = conditions.find((candidate) => (candidate.condition as ConditionState).held || predicateHolds(candidate.condition as ConditionState));
    } else {
      // A cancellation that comes next was delivered at an earlier step, or at the one behind this condition.
      const opening = DELIVERY_EVENTS.has(recorded.event_type) ? this.#lookahead('ConditionWaitOpened', this.#peekSequence()) : recorded;
      if (opening?.event_type === 'ConditionWaitOpened' && opening.payload['parallel_group_path'] === undefined && this.#openedAndNamed(opening)) {
        op = conditions.find((candidate) => conditionWaitMismatch(candidate, opening.payload) === null);
      }
    }
    if (op === undefined) {
      return false;
    }
    (op.condition as ConditionState).held = true;
    race.alone = op;
    race.base = this.#allocate();
    race.span = 1;
    this.#commitHeld(op, race.base);
    return true;
  }

  #lookahead(type: IndexedEvent, key: unknown, matches: (payload: Record<string, unknown>) => boolean = () => true): HistoryEvent | undefined {
    return this.#index.all(type, key).find((event) => event.sequence > this.#cursor && matches(event.payload));
  }

  async #commitScope(scope: ScopeState): Promise<void> {
    for (const other of this.#scopes) {
      other.taskUsed ||= other.requestSent && !other.delivered;
    }
    const sequence = this.#allocate();
    scope.seq = sequence;
    const parent = scope.parent as ScopeState;
    const parentId = parent.root ? 'root' : (parent.id as string);
    const recorded = this.#lookahead('CancellationScopeOpened', sequence);
    if (recorded !== undefined) {
      scope.id = String(recorded.payload['scope_id']);
      scope.shieldParent = recorded.payload['shield_parent'] === true;
    } else {
      const routes = this.#routes;
      if (routes === undefined) {
        throw new Error('opening a cancellation scope needs workflow-task routes');
      }
      await this.#checkpoint(routes, sequence);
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
        event.payload['parent_scope_id'] === parentId
          ? null
          : `the workflow opened a cancellation scope at sequence ${sequence}, where history records ${event.event_type}`,
    );
  }

  /**
   * Native opens a scope at the next sequence it has recorded, so the
   * commands this task authored before the scope are committed first. The
   * completion then leaves them out. `next` is the sequence after them. An earlier attempt of the task may have
   * committed some of them already: history records those, and the Server
   * refuses them a second time.
   */
  async #checkpoint(routes: WorkflowTaskRoutes, next: number, entries: readonly OutboxEntry[] = this.#outbox): Promise<void> {
    const prefix = this.#unrecordedCommands().filter((entry) => entries.includes(entry));
    if (prefix.length === 0) {
      return;
    }
    const start = prefix.find((entry) => entry.sequence !== null)?.sequence ?? next;
    if (routes.checkpoint === undefined) {
      throw new Error('opening a cancellation scope after other steps needs the checkpoint route');
    }
    const commands = prefix.map((entry) => (entry.step as Extract<Step, { kind: 'command' }>).command);
    const checkpointId = `ts:scope-prefix:${start}`;
    await routes.checkpoint({ checkpoint_id: checkpointId, start_sequence: start, commands });
    for (const entry of prefix) {
      entry.checkpointed = true;
    }
    this.#outbox.push({
      step: {
        kind: 'route',
        route: 'cancellation-scopes/checkpoint',
        checkpoint_id: checkpointId,
        start_sequence: start,
        commands: prefix.map((entry) => ({ sequence: entry.sequence, command: (entry.step as Extract<Step, { kind: 'command' }>).command })),
      },
      sequence: null,
      activation: this.#activation,
      at: this.#cursor,
      auto: true,
      match: () => null,
    });
  }

  /** This task's commands that neither history nor a checkpoint has yet. */
  #unrecordedCommands(): OutboxEntry[] {
    const recorded = this.#index.lastStep;
    return answersFirst(this.#outbox).filter(
      (entry) =>
        entry.activation === this.#activation &&
        entry.checkpointed !== true &&
        entry.step.kind === 'command' &&
        (entry.sequence === null ? !this.#recordedAhead(entry) : entry.sequence > recorded),
    );
  }

  /**
   * Whether a scope has to wait for the next task: this one requests the
   * cancellation of another scope, which a checkpoint cannot carry. The task
   * ends with the request, and Native then creates the next one, unless that
   * scope's cancellation was requested before (server#2100).
   */
  #opensInNextTask(): boolean {
    const request = this.#unrecordedCommands().find((entry) => entry.step.kind === 'command' && entry.step.command.type === 'request_scope_cancellation');
    if (request === undefined) {
      return false;
    }
    const scopeId = (request.step as Extract<Step, { kind: 'command' }>).command['scope_id'];
    if (this.#index.all('CancellationScopeRequested', scopeId).length > 0) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `a cancellation scope was opened right after scope.cancel() on a scope whose cancellation was already requested, which leaves the run without a next task on Native. Open the scope before scope.cancel(), or after waiting for an activity or a timer`,
        ),
      );
    }
    return true;
  }

  /**
   * Whether history has a delivery ahead and not the next scope before it. The
   * task delivered before it knew the outcome that leads to the scope.
   */
  #opensAfterDelivery(): boolean {
    const sequence = this.#peekSequence();
    const next = this.#history.slice(this.#cursor).find((event) => {
      const { event_type: type, payload } = event;
      if (type === 'CancellationScopeDeliveryPrepared') {
        return this.#scopes.some((scope) => scope.id === payload['scope_id'] && this.#scopePending(scope));
      }
      return type === 'CooperativeCancellationDelivered' ? this.#runCancellationWaits(event) : type === 'CancellationScopeOpened' && payload['sequence'] === sequence;
    });
    return next !== undefined && next.event_type !== 'CancellationScopeOpened';
  }

  /**
   * Whether the scope that comes next can't be opened: history records another
   * step there, or history ends before it and this is a replay without routes,
   * such as a query's.
   */
  #cannotOpen(): boolean {
    if (this.#routes !== undefined && this.#peekSequence() > this.#index.lastStep) {
      return false;
    }
    const sequence = this.#peekSequence();
    if (this.#lookahead('CancellationScopeOpened', sequence) !== undefined) {
      return false;
    }
    const recorded = this.#nextRecord();
    if (recorded !== undefined) {
      this.#nondeterministic(`the workflow opened a cancellation scope at sequence ${sequence}, where history records ${recorded.event_type}`, sequence, recorded.event_type);
    }
    return this.#routes === undefined || recorded !== undefined;
  }

  /**
   * Whether history records workflow code's own request for a scope that was
   * already being cancelled. A worker sends one if it can't know that yet:
   * Native cancels a scope that opens in a run with a pending cancellation at
   * once, and the worker sees that with its next task.
   */
  #requestRecorded(scope: ScopeState): boolean {
    const sequence = this.#peekSequence();
    return this.#lookahead('ScopeCancellationRequested', sequence, (payload) => payload['scope_id'] === scope.id) !== undefined;
  }

  #commitRequest(scope: ScopeState): void {
    scope.requestSent = true;
    const sequence = this.#allocate();
    const command: Command = { type: 'request_scope_cancellation', scope_id: scope.id };
    if (scope.reason !== null) {
      command['reason'] = scope.reason;
    }
    if (scope.cleanupTimeoutSeconds !== null) {
      command['cleanup_timeout_seconds'] = scope.cleanupTimeoutSeconds;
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
      // The Server knows the ID of a loser that this task starts.
      ...(op.identity === null ? {} : { operation_identity: op.identity }),
    };
    const receipt = (event: HistoryEvent): boolean =>
      event.event_type === 'SelectionOperationCancelled' &&
      event.payload['selection_group_id'] === combinator.id &&
      event.payload['member_key'] === member.key &&
      event.payload['member_index'] === member.index &&
      (op.identity === null || event.payload['operation_identity'] === op.identity);
    // The Server records nothing for a loser that ended before the command
    // arrived: history then has the loser's own outcome and no receipt.
    const unrecorded = (): boolean =>
      this.#history.some((event) => OPERATION_OUTCOMES.has(event.event_type) && event.payload['sequence'] === op.seq) && !this.#history.some(receipt);
    if (unrecorded()) {
      return;
    }
    this.#push(
      { kind: 'command', sequence: null, command },
      null,
      (event) => (receipt(event) ? null : `the workflow cancelled selection member ${String(member.key)}, where history records ${event.event_type}`),
      undefined,
      unrecorded,
    );
  }

  #push(
    step: Step,
    sequence: number | null,
    match: (event: HistoryEvent) => string | null,
    onAck?: (event: HistoryEvent) => void,
    unrecorded?: () => boolean,
  ): void {
    if (step.kind !== 'command' || step.command['type'] !== 'fail_workflow') {
      this.#refuseMadeText(step);
    }
    this.#outbox.push({
      step,
      sequence,
      activation: this.#activation,
      at: this.#cursor,
      match,
      ...(onAck === undefined ? {} : { onAck }),
      ...(unrecorded === undefined ? {} : { unrecorded }),
    });
  }

  /** The answer to an update, or a condition that is true. Neither takes a sequence, and replay doesn't match them. */
  #pushReply(command: Command): void {
    this.#outbox.push({ step: { kind: 'command', sequence: null, command }, sequence: null, activation: this.#activation, at: this.#cursor, auto: true, match: () => null });
  }

  /** Whether this task ended a condition wait, which the Server has open until it gets the task's commands. */
  #resolvesCondition(): boolean {
    return this.#outbox.some((entry) => entry.auto === true && !isSent(entry) && entry.step.kind === 'command' && entry.step.command.type === 'resolve_condition_wait');
  }

  /** The steps that the Server may not have, without the replies. */
  #unsentSteps(): OutboxEntry[] {
    return this.#outbox.filter((entry) => entry.auto !== true);
  }

  /**
   * Matches the steps with what history records. A reply, such as the answer
   * to an update, is none: it stays until the task sends it. The Server may
   * have taken back the task that got the update after that delivered a
   * cancellation, which history then records behind the update.
   */
  #acknowledge(): void {
    while (this.#cursor < this.#history.length) {
      const event = this.#history[this.#cursor] as HistoryEvent;
      const at = this.#outbox.findIndex(({ auto }) => auto !== true);
      if (at < 0 || !this.#isRecord(event) || this.#deliveredAhead(event) || this.#deliversBetween(event)) {
        return;
      }
      const entry = this.#outbox[at] as OutboxEntry;
      const mismatch = entry.match(event);
      if (mismatch !== null) {
        const recorded = event.payload['sequence'];
        this.#nondeterministic(mismatch, entry.sequence ?? (typeof recorded === 'number' ? recorded : null), event.event_type);
        return;
      }
      this.#outbox.splice(at, 1);
      if (this.#reusedResults.has(event.sequence)) {
        // A reused result records the step and settles it: it is applied next.
        this.#reusedMatched.add(event.sequence);
      } else {
        this.#cursor++;
      }
      entry.onAck?.(event);
      if (this.#nondeterminism !== null) {
        return;
      }
    }
  }

  /** What history records for a step that isn't matched yet. */
  #recordOf(entry: OutboxEntry): HistoryEvent | undefined {
    return entry.sequence === null ? undefined : this.#history.slice(this.#cursor).find((event) => this.#isRecord(event) && event.payload['sequence'] === entry.sequence);
  }

  /**
   * Compares the steps that history has further on. A cold replay that holds a
   * scope back for the next task ends before it reaches them.
   */
  #compareRecorded(): void {
    for (const entry of this.#outbox) {
      const event = this.#recordOf(entry);
      const mismatch = event === undefined ? null : entry.match(event);
      if (event !== undefined && mismatch !== null) {
        this.#nondeterministic(mismatch, entry.sequence, event.event_type);
        return;
      }
    }
  }

  // ----------------------------------------------------- scope delivery

  /**
   * Where a cancellation interrupts the workflow: every call or combinator
   * that it is waiting on in `scope` (and, with `descend`, its unshielded
   * descendants), in the order of their sequences.
   */
  #boundaries(scope: ScopeState, descend: boolean): Boundary[] {
    const found: Array<{ at: number; boundary: Boundary }> = [];
    const visit = (current: ScopeState): void => {
      for (const op of current.ops) {
        const boundary = hasEnded(op) ? null : opBoundary(op);
        if (boundary !== null) {
          found.push({ at: op.seq as number, boundary });
        }
      }
      for (const combinator of current.combinators) {
        // A race that began with a true condition has ended with it.
        const boundary = combinator.alone !== null && hasEnded(combinator.alone) ? null : combinatorBoundary(combinator);
        if (boundary !== null) {
          found.push({ at: combinator.base as number, boundary });
        }
      }
      if (descend) {
        for (const child of current.children) {
          if (!child.shieldParent) {
            visit(child);
          }
        }
      }
    };
    visit(scope);
    return found.sort((left, right) => left.at - right.at).map(({ boundary }) => boundary);
  }

  /** The first of the {@link #boundaries}, which a delivery names. */
  #boundary(scope: ScopeState, descend: boolean): Boundary | null {
    return this.#boundaries(scope, descend)[0] ?? null;
  }

  /** The sequence a new authored step would take, without taking it. */
  #peekSequence(): number {
    const recorded = this.#nextRecord()?.payload['sequence'];
    return typeof recorded === 'number' ? recorded : (this.#live ?? this.#authored) + 1;
  }

  #boundaryFields(boundary: Boundary, sequence: number): Pick<DeliverScopeStep, 'sequence' | 'call_kind' | 'sequence_span' | 'operation_sequence' | 'operation_sequence_span'> {
    const fields: Pick<DeliverScopeStep, 'sequence' | 'call_kind' | 'sequence_span' | 'operation_sequence' | 'operation_sequence_span'> = {
      sequence,
      call_kind: boundary.call_kind,
    };
    if (boundary.sequence_span !== 1) {
      fields.sequence_span = boundary.sequence_span;
    }
    if (boundary.operation_sequence !== null) {
      fields.operation_sequence = boundary.operation_sequence;
      fields.operation_sequence_span = boundary.operation_sequence_span;
    }
    return fields;
  }

  /** Whether a recorded preparation or delivery names this boundary. */
  #boundaryMatches(payload: Record<string, unknown>, boundary: Boundary, sequence: number): boolean {
    return (
      payload['sequence'] === sequence &&
      payload['call_kind'] === boundary.call_kind &&
      (payload['sequence_span'] ?? 1) === boundary.sequence_span &&
      (payload['operation_sequence'] ?? null) === boundary.operation_sequence &&
      (payload['operation_sequence_span'] ?? 1) === boundary.operation_sequence_span
    );
  }

  #scopePending(scope: ScopeState): boolean {
    return scope.accepted && !scope.delivered && scope.requestId !== null && !this.#delivered(scope);
  }

  /**
   * Whether the scope's cancellation is still to be delivered and no shield
   * holds it back: one that began in the scope, on a Server that takes the
   * delivery at any time. A delivery that history records is replayed where it
   * is, also in a shield.
   */
  #scopeCancellationWaits(scope: ScopeState): boolean {
    return this.#scopePending(scope) && !(this.#routes?.lateScopeDelivery === true && [...this.#shields.keys()].some((shield) => shield > scope.openedAt));
  }

  /** Whether `event`, a cancellation fence, belongs to the run delivery recorded right after it. */
  #fencedByRunDelivery(event: HistoryEvent): boolean {
    const sequence = event.payload['sequence'];
    if (typeof sequence !== 'number' || event.payload['cancellation_scope'] !== undefined) {
      return false;
    }
    for (let index = this.#cursor; index < this.#history.length; index++) {
      const next = this.#history[index] as HistoryEvent;
      if (!this.#isRecord(next) && (RUN_DELIVERY_FENCES.has(next.event_type) || next.event_type === 'ChildCancellationRequested')) {
        continue;
      }
      if (next.event_type !== 'CooperativeCancellationDelivered') {
        return false;
      }
      const within = (start: unknown, span: unknown): boolean =>
        typeof start === 'number' && sequence >= start && sequence < start + (typeof span === 'number' ? span : 1);
      const { awaited } = next.payload;
      return (
        within(next.payload['sequence'], next.payload['sequence_span']) ||
        within(next.payload['operation_sequence'], next.payload['operation_sequence_span']) ||
        (Array.isArray(awaited) && awaited.includes(sequence))
      );
    }
    return false;
  }

  /**
   * Whether the run's cancellation is still to be delivered and no shield holds
   * it back. A shield that another branch opened behind the step that the
   * `recorded` delivery names came later than the delivery.
   */
  #runCancellationWaits(recorded?: HistoryEvent): boolean {
    if (this.#runRequest === null || this.#runRequest.delivered) {
      return false;
    }
    const { sequence, operation_sequence: operation } = recorded?.payload ?? {};
    const step = Number(operation ?? sequence ?? Infinity);
    return [...this.#shields.values()].every((reached) => step <= reached);
  }

  /**
   * Whether a cancellation is to be delivered before the steps of this task.
   * The workflow sees the run's cancellation before it starts anything else,
   * in the root as in a scope. The Server also offers the task for a scope's
   * delivery only once, so if that task opened a scope, the delivery can't
   * wait for another one.
   */
  #cancellationAhead(): boolean {
    return this.#runCancellationWaits() || this.#scopes.some((scope) => (this.#runRequest !== null || scope.taskUsed) && this.#scopeCancellationWaits(scope));
  }

  /**
   * Whether the workflow went on in a cancelled scope, for example after a
   * shield, and waits there for a step that isn't sent yet. The Server offers
   * no other task for the delivery before that step has ended, so this one
   * delivers, unless there are steps that can't be sent by themselves before.
   */
  #deliversInPlace(): boolean {
    if (this.#resolvesCondition()) {
      return false;
    }
    for (const scope of this.#scopes) {
      const waiting = this.#scopeCancellationWaits(scope) ? this.#unsentBoundary(this.#boundary(scope, true)) : null;
      if (waiting !== null && waiting.at >= 0) {
        const follow = this.#outbox.length - waiting.at > waiting.boundary.sequence_span;
        const first = this.#outbox.slice(0, follow ? undefined : waiting.at);
        scope.taskUsed ||= !first.some((entry) => !isSent(entry) && entry.step.kind === 'command' && NOT_CHECKPOINTABLE.has(entry.step.command.type));
        return scope.taskUsed;
      }
    }
    return false;
  }

  /** Where the run's cancellation interrupts the workflow. */
  #runBoundary(): UnsentBoundary | null {
    return this.#unsentBoundary(this.#boundary(this.rootScope, false));
  }

  /**
   * `boundary` with the index in the outbox of the first step it waits on, or
   * -1 when the Server already has it, and the number of unsent steps before.
   * A group or selection that was never sent is one `parallel` boundary.
   */
  #unsentBoundary(boundary: Boundary | null): UnsentBoundary | null {
    if (boundary === null) {
      return null;
    }
    const first = boundary.sequence ?? boundary.operation_sequence;
    const at = this.#outbox.findIndex((entry) => entry.sequence === first && entry.step.kind === 'command' && entry.auto !== true && entry.checkpointed !== true);
    if (at < 0) {
      return { boundary, at, before: 0 };
    }
    const before = this.#outbox.slice(0, at).filter((entry) => entry.auto !== true && !isSent(entry)).length;
    if (boundary.combinator === null || boundary.combinator.alone !== null) {
      return { boundary, at, before };
    }
    const { span } = boundary.combinator;
    return {
      boundary: { ...boundary, call_kind: 'parallel', sequence: first, sequence_span: span, operation_sequence: null, operation_sequence_span: 1 },
      at,
      before,
    };
  }

  /**
   * Delivers a pending cancellation where history records it, or at the
   * frontier when workflow code waits at a boundary. The delivery precedes
   * the task's steps, as Native records it. A scope's cancellation is
   * delivered only while no step of this task is outstanding.
   */
  async #deliverCancellation(event: HistoryEvent | undefined): Promise<Delivery> {
    if (event !== undefined) {
      return this.#deliverRecorded(event);
    }
    // The frontier. A query replays without routes and leaves the delivery to a task.
    if (this.#completion !== null || this.#routes === undefined) {
      return 'none';
    }
    if (this.#resolvesCondition()) {
      return this.#deliverAfterCondition();
    }
    return this.#unsentSteps().length > 0 ? this.#deliverBeforeSteps() : this.#deliverPending();
  }

  /**
   * At the frontier, delivers the run's cancellation while steps of this task
   * are unsent. A step that the workflow waits on would only be started to be
   * cancelled, so it isn't sent: the delivery takes its place. Steps before it
   * are sent first, by themselves, and Native then offers another task for the
   * delivery.
   */
  #deliverBeforeSteps(): 'none' | Promise<Delivery> {
    for (const scope of this.#scopes) {
      const waiting = this.#scopeCancellationWaits(scope) ? this.#unsentBoundary(this.#boundary(scope, true)) : null;
      if (waiting === null || waiting.at < 0) {
        continue;
      }
      if (waiting.before > 0 || this.#outbox.length - waiting.at > waiting.boundary.sequence_span) {
        return this.#deliverAfter(scope, waiting);
      }
      return this.#deliverScope(scope, waiting.boundary, null, true);
    }
    const waiting = this.#runCancellationWaits() ? this.#runBoundary() : null;
    if (waiting === null) {
      return 'none';
    }
    const { boundary, at, before } = waiting;
    if (at < 0) {
      // A selection handle is awaited after every step already authored.
      return boundary.sequence === null ? 'none' : this.#deliverRun(boundary, null);
    }
    if (before > 0) {
      return this.#holdFrom(at);
    }
    if (boundary.sequence_span > 1 && this.#outbox.length - at > boundary.sequence_span) {
      // Native counts an unsent group as one step, which would renumber the steps after it.
      return 'none';
    }
    return this.#deliverRun(boundary, null, true);
  }

  /**
   * This task ended a condition, which the Server doesn't know yet. So the
   * task sends that by itself, and the next one delivers the cancellation in
   * place of the step that the workflow waits on now. A step that was started
   * before the condition goes with it, and the next task delivers at that step.
   */
  #deliverAfterCondition(): 'none' | Promise<Delivery> {
    const ended = this.#outbox.findLastIndex((entry) => entry.activation === this.#activation && entry.step.kind === 'command' && entry.step.command.type === 'resolve_condition_wait');
    const passes = ({ boundary, at }: UnsentBoundary): boolean => at < 0 || boundary.op?.condition?.done === true;
    for (const scope of this.#scopes) {
      const waiting = this.#scopeCancellationWaits(scope) ? this.#unsentBoundary(this.#boundary(scope, true)) : null;
      if (waiting !== null && !passes(waiting)) {
        return waiting.at > ended ? this.#deliverAfter(scope, waiting) : this.#deliverStarted(scope);
      }
    }
    const waiting = this.#runCancellationWaits() ? this.#runBoundary() : null;
    return waiting === null || passes(waiting) || waiting.at < ended ? 'none' : this.#holdFrom(waiting.at);
  }

  /** Sends the steps before the scope's wait first. The next task delivers, or this one if Native won't offer another. */
  #deliverAfter(scope: ScopeState, waiting: UnsentBoundary): 'none' | Promise<Delivery> {
    if (this.#outbox.length - waiting.at > waiting.boundary.sequence_span) {
      return this.#deliverStarted(scope); // the scope's steps behind the wait go with it
    }
    return scope.taskUsed && this.#runRequest === null ? this.#deliverAfterCheckpoint(scope, waiting) : this.#holdFrom(waiting.at);
  }

  /** Whether a branch goes on from a condition that was true at once, before this task delivers. A replay finds that order in history. */
  #goesOnFirst(): boolean {
    this.#trueConditions.push(...this.#namedAtOnce.splice(0));
    return this.#trueConditions.length > 0;
  }

  /** Sends every step of the task. The next one delivers at the wait, or this one if Native won't offer another. */
  async #deliverStarted(scope: ScopeState): Promise<Delivery> {
    if (!scope.taskUsed || this.#runRequest !== null) {
      return 'none';
    }
    if (this.#goesOnFirst()) {
      return 'recorded';
    }
    if (!(await this.#checkpointBeforeDelivery((this.#live ?? this.#authored) + 1, this.#outbox.slice()))) {
      return 'none';
    }
    const boundary = this.#boundary(scope, true);
    return boundary === null ? 'none' : await this.#deliverScope(scope, boundary, null);
  }

  /** Sends the steps before the wait by themselves and delivers in this task, because Native won't offer another one. */
  async #deliverAfterCheckpoint(scope: ScopeState, { boundary, at }: UnsentBoundary): Promise<Delivery> {
    if (this.#goesOnFirst()) {
      return 'recorded';
    }
    if (!(await this.#checkpointBeforeDelivery(boundary.sequence as number, this.#outbox.slice(0, at)))) {
      return 'none';
    }
    return await this.#deliverScope(scope, boundary, null, true);
  }

  /** Sends `before` by themselves. `next` is the sequence after them. False when the task ends at a local activity among them. */
  async #checkpointBeforeDelivery(next: number, before: readonly OutboxEntry[]): Promise<boolean> {
    // The checkpoint of a task that ended a condition may open the wait that it ended.
    const allowed = this.#resolvesCondition() ? 'open_condition_wait' : null;
    const closer = before.find((entry) => !isSent(entry) && entry.step.kind === 'command' && entry.step.command.type !== allowed && NOT_CHECKPOINTABLE.has(entry.step.command.type));
    if (closer !== undefined) {
      const { type } = (closer.step as Extract<Step, { kind: 'command' }>).command;
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `${type} was called after scope.cancel() and before the next await in that scope, in the workflow task that also opened another scope. Call it before scope.cancel(), or after waiting for an activity or a timer`,
        ),
      );
    }
    if (!(await this.#runSent(before))) {
      return false;
    }
    await this.#checkpoint(this.#routes as WorkflowTaskRoutes, next, before);
    return true;
  }

  /** Keeps the steps from `at` on for the next task, which delivers in their place. */
  #holdFrom(at: number): 'none' {
    this.#deliveryHeld = true;
    for (const entry of this.#outbox.slice(at)) {
      if (!isAnswer(entry)) {
        entry.activation = this.#activation + 1;
      }
    }
    return 'none';
  }

  /**
   * The recorded delivery that the workflow observed instead of `event`, an
   * outcome that history lists first. Native accepts a delivery at a wait
   * that closed after the request, so the outcome can be recorded while the
   * task that delivers is running and can't see it. A delivery names the wait
   * the workflow was held at, so an outcome that would have ended that wait
   * was never seen. Any other outcome keeps its place in history: the
   * workflow may have read one member of a group that was still open.
   */
  #deliveryBefore(event: HistoryEvent | undefined): HistoryEvent | null {
    if (event === undefined || !this.#endsWait(event)) {
      return null;
    }
    // The run's delivery stands before the steps that its task sent, but behind a scope that the task opened.
    let unsent = this.#unsentSteps().length;
    let passed = false;
    for (let index = this.#cursor + 1; index < this.#history.length; index++) {
      const later = this.#history[index] as HistoryEvent;
      if (DELIVERY_EVENTS.has(later.event_type)) {
        // A task sends its steps before it delivers a scope's cancellation.
        const boundary = passed && later.event_type !== 'CooperativeCancellationDelivered' ? null : this.#awaitedDelivery(later);
        if (boundary === null) {
          return null;
        }
        // It took the next number, so the step that follows this outcome came later.
        const numbered = !isArrival(event) && later.event_type !== 'CooperativeCancellationDelivered' && boundary.sequence === null && unsent === 0 && later.payload['sequence'] === this.#authored + 1;
        return numbered || [boundary, ...this.#waitsBeside(later)].some((wait) => this.#ends(wait, event)) ? later : null;
      }
      if (this.#isRecord(later)) {
        passed = true;
        if (unsent-- <= 0) {
          return null;
        }
      }
    }
    return null;
  }

  /** The waits of other branches that `delivery` ended too: every one in its scope, or those that the run's delivery names. */
  #waitsBeside(delivery: HistoryEvent): Boundary[] {
    const { awaited, scope_id: id } = delivery.payload;
    if (delivery.event_type !== 'CooperativeCancellationDelivered') {
      const scope = this.#scopes.find((candidate) => candidate.id === id);
      return scope === undefined ? [] : this.#boundaries(scope, true);
    }
    return Array.isArray(awaited) ? this.#boundaries(this.rootScope, false).filter((wait) => boundaryOps(wait).every(({ seq }) => awaited.includes(seq))) : [];
  }

  /**
   * The scope whose requested cancellation is still undelivered where `event`,
   * an outcome no task has continued from, would end its wait. The request
   * came first, so the workflow sees the cancellation. Continuing instead
   * could lose it: Native may have offered only this task for the delivery.
   */
  #overtakenScope(event: HistoryEvent | undefined): { scope: ScopeState; boundary: Boundary } | null {
    if (event === undefined || this.#routes === undefined || this.#completion !== null || this.#unsentSteps().length > 0 || !this.#endsWait(event)) {
      return null;
    }
    for (const scope of this.#scopes) {
      const boundary = this.#scopeCancellationWaits(scope) ? this.#boundary(scope, true) : null;
      if (boundary !== null && this.#boundaries(scope, true).some((wait) => this.#ends(wait, event))) {
        const continued = this.#history.slice(this.#cursor + 1).some((later) => this.#isRecord(later));
        return continued ? null : { scope, boundary };
      }
    }
    return null;
  }

  /** Delivers the scope's or the run's cancellation at the wait that `event` would end, if the workflow must see it there. */
  #deliverOvertaken(event: HistoryEvent | undefined): Promise<Delivery> | null {
    const overtaken = this.#overtakenScope(event);
    if (overtaken !== null) {
      return this.#deliverScope(overtaken.scope, overtaken.boundary, null);
    }
    if (event === undefined || this.#routes === undefined || this.#completion !== null || this.#unsentSteps().length > 0 || !this.#endsWait(event)) {
      return null;
    }
    const boundary = this.#heldRunBoundary() ?? this.#overtakenRunBoundary();
    if (boundary === null || !this.#boundaries(this.rootScope, false).some((wait) => this.#ends(wait, event))) {
      return null;
    }
    // This task may have delivered it already, and read the history that has it.
    const delivered = this.#history.slice(this.#cursor).some(({ event_type: type }) => type === 'CooperativeCancellationDelivered');
    return delivered ? null : this.#deliverRun(boundary, null);
  }

  /**
   * The wait that still has to see the run's cancellation although its outcome
   * is next in history: the request came first, and no task has gone on from
   * the outcome. If the workflow took the outcome and had no further step, it
   * would never learn of the cancellation.
   *
   * The same goes for a step that started after a scope had seen its
   * cancellation: that is a cleanup in a shield, and what it achieved counts.
   */
  #overtakenRunBoundary(): Boundary | null {
    if (!this.#runCancellationWaits() || this.#history.slice(this.#cursor + 1).some((later) => this.#isRecord(later))) {
      return null;
    }
    const boundary = this.#boundary(this.rootScope, false);
    if (boundary === null) {
      return null;
    }
    const before = this.#history.slice(0, this.#cursor);
    const requested = before.findLastIndex(({ event_type: type }) => type === 'CooperativeCancellationRequested');
    const scopeSaw = before.findIndex(({ event_type: type }, index) => index > requested && type === 'CancellationScopeDelivered');
    const sequences = boundaryOps(boundary).map((op) => op.seq);
    const cleansUp = scopeSaw !== -1 && before.slice(scopeSaw + 1).some((event) => this.#isRecord(event) && sequences.includes(event.payload['sequence'] as number));
    return cleansUp ? null : boundary;
  }

  /**
   * The wait at which Native holds the run's delivery, until an activity or a
   * child with the policy `wait_cancellation_completed` has stopped. Native
   * asked it to stop because the workflow was waiting there, so the workflow
   * sees the cancellation at that wait, not the outcome that follows.
   */
  #heldRunBoundary(): Boundary | null {
    return this.#runCancellationWaits() && this.#deliveryHeldFor(this.#runRequest?.requestId) ? (this.#boundaries(this.rootScope, false)[0] ?? null) : null;
  }

  /** Whether history records that the run's cancellation `requestId` asked an activity or a child to stop. */
  #deliveryHeldFor(requestId: unknown): boolean {
    return this.#history.some(
      ({ event_type: type, payload }) =>
        (type === 'ActivityCancelled' && payload['workflow_command_id'] === requestId) || (type === 'ChildCancellationRequested' && payload['parent_request_id'] === requestId),
    );
  }

  /**
   * Whether `event`, just taken from history, fences a step for the run's
   * cancellation, while Native holds the delivery. The workflow sees the
   * cancellation at the delivery, and only then may it start its cleanup.
   */
  #fencedByHeldDelivery(event: HistoryEvent): boolean {
    const { payload } = event;
    if (this.#runRequest === null || this.#runRequest.delivered || payload['cancellation_scope'] !== undefined || payload['parallel_group_cancellation'] !== undefined) {
      return false;
    }
    const { requestId } = this.#runRequest;
    return event.event_type === 'ActivityCancelled' ? payload['workflow_command_id'] === requestId : this.#runCancellationWaits() && this.#deliveryHeldFor(requestId);
  }

  /** The boundary that `delivery` names, if the workflow waits there now with that cancellation pending. */
  #awaitedDelivery(delivery: HistoryEvent): Boundary | null {
    const { payload } = delivery;
    let boundary: Boundary | null = null;
    if (delivery.event_type === 'CooperativeCancellationDelivered') {
      boundary = this.#runCancellationWaits(delivery) ? this.#boundary(this.rootScope, false) : null;
    } else {
      const scope = this.#scopes.find((candidate) => candidate.id === payload['scope_id']);
      boundary = scope !== undefined && this.#scopePending(scope) ? this.#boundary(scope, true) : null;
    }
    return boundary !== null && this.#boundaryMatches(payload, boundary, boundary.sequence ?? (payload['sequence'] as number)) ? boundary : null;
  }

  /** Whether `event` would end the wait at `boundary`. */
  #ends(boundary: Boundary, event: HistoryEvent): boolean {
    if (boundary.combinator !== null) {
      return this.#outcomeOf(boundary.combinator, event) !== null;
    }
    return boundary.op !== null && event.payload['sequence'] === boundary.op.seq;
  }

  /** Whether the combinator would fulfil (true) or reject (false) if `event` were applied, or null if it would stay open. */
  #outcomeOf(combinator: CombinatorState, event: HistoryEvent): boolean | null {
    const { members, winner } = combinator;
    if (event.event_type === 'SelectionResolved') {
      const index = event.payload['member_index'];
      const won = event.payload['selection_group_id'] === combinator.id && typeof index === 'number' ? members[index] : undefined;
      return won?.settled === true ? selectionOutcome(combinator, won, won.fulfilled) : null;
    }
    for (const member of members) {
      const fulfilled =
        member.group !== null ? this.#outcomeOf(member.group, event) : member.op !== null && member.op.seq === event.payload['sequence'] ? FULFILLING_OUTCOMES.has(event.event_type) : null;
      if (fulfilled === null || member.settled) {
        continue;
      }
      if (combinator.type === 'selection') {
        // Native names the winner of a selection in SelectionResolved, right after the outcome.
        return winner === null ? null : selectionOutcome(combinator, members[winner] as MemberState, winner === member.index ? fulfilled : false, member.index === winner ? null : fulfilled);
      }
      if (combinator.policy !== 'settle' && !fulfilled) {
        return false;
      }
      return members.every((other) => other === member || other.settled) ? true : null;
    }
    return null;
  }

  /** Replays the cancellation delivery that `event` records, if it records one. */
  #deliverRecorded(event: HistoryEvent): 'none' | Promise<Delivery> {
    if (event.event_type === 'CancellationScopeDeliveryPrepared') {
      return this.#unsentSteps().length === 0 ? this.#deliverRecordedScope(event) : this.#deliverRecordedUnsent(event);
    }
    if (event.event_type === 'CooperativeCancellationDelivered') {
      return this.#deliverRecordedRun(event);
    }
    return 'none';
  }

  /** Replays a recorded scope delivery, which must find the scope's pending cancellation waiting. */
  #deliverRecordedScope(event: HistoryEvent): 'none' | Promise<Delivery> {
    const scope = this.#scopes.find((candidate) => candidate.id === event.payload['scope_id']);
    const boundary = scope === undefined ? null : this.#boundary(scope, true);
    if (scope === undefined || boundary === null || !this.#scopePending(scope)) {
      this.#nondeterministic(
        `history delivers the cancellation of scope ${String(event.payload['scope_id'])} at sequence ${String(event.payload['sequence'])}, where this workflow has no pending cancellation waiting there`,
        typeof event.payload['sequence'] === 'number' ? event.payload['sequence'] : null,
        event.event_type,
      );
      return 'none';
    }
    return this.#deliverScope(scope, boundary, event);
  }

  /** Replays a scope delivery that took the place of the step the scope waits on. */
  #deliverRecordedUnsent(event: HistoryEvent): 'none' | Promise<Delivery> {
    const scope = this.#scopes.find((candidate) => candidate.id === event.payload['scope_id']);
    const waiting = scope !== undefined && this.#scopePending(scope) ? this.#unsentBoundary(this.#boundary(scope, true)) : null;
    if (scope === undefined || waiting === null) {
      return 'none';
    }
    if (waiting.at < 0) {
      // The unsent steps belong to a branch that went on from an outcome recorded while the task delivered. They follow the delivery.
      if (!this.#boundaryMatches(event.payload, waiting.boundary, waiting.boundary.sequence ?? Number(event.payload['sequence']))) {
        return 'none';
      }
      this.#withdrawAtEnd(this.#boundaries(scope, true), 0);
      return this.#deliverScope(scope, waiting.boundary, event);
    }
    return waiting.before > 0 ? 'none' : this.#deliverScope(scope, waiting.boundary, event, true);
  }

  /** Takes the steps out of the outbox that history doesn't have before `delivery`. */
  #takeRecordedAfter(delivery: HistoryEvent): OutboxEntry[] {
    let before = true;
    const following: OutboxEntry[] = [];
    const ahead = this.#outbox.filter((entry) => {
      // A reply stays with the step in front of it.
      before = entry.auto === true ? before : (this.#recordOf(entry)?.sequence ?? Infinity) < delivery.sequence;
      if (!before) {
        following.push(entry);
      }
      return before;
    });
    this.#outbox = ahead;
    return following;
  }

  /** Whether history has the run's delivery here, or instead of `event`. */
  #deliversRunAt(event: HistoryEvent | undefined): boolean {
    const next = this.#deliveryBefore(event) ?? event;
    return next?.event_type === 'CooperativeCancellationDelivered' && this.#runCancellationWaits(next);
  }

  /** Replays a recorded run delivery, which must find the run's pending cancellation waiting. */
  #deliverRecordedRun(event: HistoryEvent): 'none' | Promise<Delivery> {
    const at = this.#runCancellationWaits(event) ? this.#runBoundary() : null;
    if (at === null || at.before > 0) {
      this.#nondeterministic(
        `history delivers the run's cancellation at sequence ${String(event.payload['sequence'])}, where this workflow has no pending run cancellation waiting there`,
        typeof event.payload['sequence'] === 'number' ? event.payload['sequence'] : null,
        event.event_type,
      );
      return 'none';
    }
    return this.#deliverRun(at.boundary, event, at.at >= 0);
  }

  /** At the frontier, delivers the first pending scope cancellation that is waiting, else the run's. */
  #deliverPending(): 'none' | Promise<Delivery> {
    for (const scope of this.#scopes) {
      if (!this.#scopeCancellationWaits(scope)) {
        continue;
      }
      const boundary = this.#boundary(scope, true);
      if (boundary !== null) {
        return this.#deliverScope(scope, boundary, null);
      }
    }
    if (this.#runCancellationWaits()) {
      const boundary = this.#boundary(this.rootScope, false);
      if (boundary !== null) {
        return this.#deliverRun(boundary, null);
      }
    }
    return 'none';
  }

  /** Delivers a scope's cancellation. `unsent` says that the outbox holds the steps of `boundary`, which the delivery replaces. */
  async #deliverScope(scope: ScopeState, boundary: Boundary, recorded: HistoryEvent | null, unsent = false): Promise<Delivery> {
    const scopeId = scope.id as string;
    const sequence = boundary.sequence ?? this.#peekSequence();
    if (recorded !== null && !this.#boundaryMatches(recorded.payload, boundary, sequence)) {
      this.#nondeterministic(
        `the workflow would deliver the cancellation of scope ${scopeId} at a ${boundary.call_kind} await at sequence ${sequence}, where history records a ${String(recorded.payload['call_kind'])} boundary at sequence ${String(recorded.payload['sequence'])}`,
        typeof recorded.payload['sequence'] === 'number' ? recorded.payload['sequence'] : null,
        recorded.event_type,
      );
      return 'none';
    }
    const requestId = scope.requestId as string;
    const delivered =
      recorded !== null &&
      this.#lookahead('CancellationScopeDelivered', scopeId, (payload) => payload['request_id'] === requestId) !== undefined;
    if (!delivered) {
      // A preparation history recorded without its delivery waits for a
      // child; delivering again reuses it.
      if (recorded !== null && this.#cursor + 1 < this.#history.length && this.#resolvesCondition()) {
        return 'none';
      }
      const routes = this.#routes;
      if (routes === undefined) {
        // A query, an update check or an offline replay stops where the
        // workflow task stops while the scope's work comes to an end.
        return 'waiting';
      }
      const answer = await routes.deliverScope({
        sequence,
        scope_id: scopeId,
        request_id: requestId,
        call_kind: boundary.call_kind,
        sequence_span: boundary.sequence_span,
        operation_sequence: boundary.operation_sequence,
        operation_sequence_span: boundary.operation_sequence_span,
      });
      if (answer !== undefined && answer.delivered === false) {
        return 'waiting';
      }
      if (recorded === null && (await this.#readRecorded([...uncertainOperations(scope, boundary, answer?.cancelled), ...this.#awaitedOutside(scope)]))) {
        return 'recorded';
      }
    }
    if (boundary.sequence === null) {
      // A selection-handle boundary takes the next authored sequence.
      this.#allocate();
    }
    if (unsent) {
      // Native counts every member of a group that a scope's delivery replaces.
      this.#withdraw(boundary, sequence + boundary.sequence_span - 1);
    }
    // Before a step that another branch started behind the wait.
    const following = unsent ? this.#outbox.splice(this.#outbox.findLastIndex(isSent) + 1) : recorded !== null ? this.#outbox.splice(0) : [];
    this.#push(
      { kind: 'route', route: 'cancellation-scopes/deliver', scope_id: scopeId, ...this.#boundaryFields(boundary, sequence) },
      sequence,
      (event) =>
        event.event_type === 'CancellationScopeDeliveryPrepared' && event.payload['scope_id'] === scopeId && this.#boundaryMatches(event.payload, boundary, sequence)
          ? null
          : `the workflow delivered the cancellation of scope ${scopeId} at sequence ${sequence}, where history records ${event.event_type}`,
    );
    this.#outbox.push(...following);
    const reason = this.#interrupts(new CancelledError(`cancellation scope ${scopeId} was cancelled`, scopeId, scope.reason), this.#cancelledByRun(scope));
    const deliver = (current: ScopeState): void => {
      current.delivered = true;
      for (const combinator of current.combinators) {
        if (!combinator.done) {
          combinator.done = true;
          this.#keepUnread(combinator);
          settle(combinator.handle, false, reason);
        }
      }
      for (const op of current.ops) {
        this.#cancelOp(op, reason);
      }
      for (const child of current.children) {
        if (!child.shieldParent) {
          deliver(child);
        }
      }
    };
    deliver(scope);
    this.#slots.unshift(...this.#afterDelivery.splice(0));
    // Listeners on scope signals run last, after every promise has settled.
    const abort = (current: ScopeState): void => {
      current.controller.abort(reason);
      for (const child of current.children) {
        if (!child.shieldParent) {
          abort(child);
        }
      }
    };
    abort(scope);
    this.#passSignalsOn();
    return 'delivered';
  }

  /** What other branches wait for outside `scope`. Its outcome may stand before the scope's delivery. */
  #awaitedOutside(scope: ScopeState): DurablePromise<unknown>[] {
    const inside = new Set(this.#boundaries(scope, true).flatMap(boundaryOps));
    const waits = this.#boundaries(this.rootScope, true)
      .flatMap(boundaryOps)
      .filter((op) => op.seq !== null && !inside.has(op) && !inspect(op.promise).settled)
      .map((op) => op.combinator?.handle ?? op.promise);
    return [...waits, ...[this.rootScope, ...this.#scopes].flatMap(losingGroups)];
  }

  /** Delivers the run's cancellation. `unsent` says that the outbox starts with the steps of `boundary`. */
  async #deliverRun(boundary: Boundary, recorded: HistoryEvent | null, unsent = false): Promise<Delivery> {
    const request = this.#runRequest as RunRequest;
    const sequence = boundary.sequence ?? (recorded === null ? this.#peekSequence() : (recorded.payload['sequence'] as number));
    if (recorded !== null && !this.#boundaryMatches(recorded.payload, boundary, sequence)) {
      this.#nondeterministic(
        `the workflow would deliver the run's cancellation at a ${boundary.call_kind} await at sequence ${sequence}, where history records a ${String(recorded.payload['call_kind'])} boundary at sequence ${String(recorded.payload['sequence'])}`,
        typeof recorded.payload['sequence'] === 'number' ? recorded.payload['sequence'] : null,
        recorded.event_type,
      );
      return 'none';
    }
    let awaited: readonly number[] = [];
    if (recorded === null) {
      const routes = this.#routes;
      if (routes?.deliverRunCancellation === undefined) {
        throw new Error("delivering the run's cancellation needs workflow-task routes");
      }
      const waits = this.#otherWaits(boundary);
      const others = waits.filter((other) => boundaryOps(other).every((op) => !this.#isUnsent(op)));
      awaited = others.length === 0 ? [] : [...(unsent ? [] : [boundary]), ...others].flatMap(boundaryOps).flatMap(({ seq }) => seq ?? []).sort((left, right) => left - right);
      // The outcome of another wait may be recorded before the delivery, and this task doesn't know it yet.
      const losers = losingGroups(this.rootScope);
      const uncertain = [
        ...(unsent || boundary.combinator === null ? [] : uncertainMembers(boundary.combinator)),
        ...(waits.length > 0 || losers.some(consumed) ? [...uncertainOperations(this.rootScope, boundary, undefined), ...losers] : []),
      ];
      const answer = await routes.deliverRunCancellation({
        request_id: request.requestId,
        sequence,
        call_kind: boundary.call_kind,
        sequence_span: boundary.sequence_span,
        operation_sequence: boundary.operation_sequence,
        operation_sequence_span: boundary.operation_sequence_span,
        ...(awaited.length === 0 ? {} : { awaited }),
      });
      if (!answer.delivered) {
        return 'released';
      }
      if (await this.#readRecorded(uncertain)) {
        return 'recorded';
      }
    }
    if (boundary.sequence === null) {
      // A selection-handle boundary takes the next authored sequence.
      this.#live = recorded === null ? sequence : this.#live;
      this.#authored = Math.max(this.#authored, sequence);
    }
    if (unsent) {
      // Native counts the run's delivery as one step, whatever its span.
      this.#withdraw(boundary, sequence);
    }
    // Behind what the Server already has from this task, such as a scope's delivery.
    const following = recorded === null ? this.#outbox.splice(this.#outbox.findLastIndex(isSent) + 1) : this.#takeRecordedAfter(recorded);
    this.#push(
      { kind: 'route', route: 'deliver-cancellation', ...this.#boundaryFields(boundary, sequence), ...(awaited.length === 0 ? {} : { awaited }) },
      sequence,
      (event) =>
        event.event_type === 'CooperativeCancellationDelivered' && this.#boundaryMatches(event.payload, boundary, sequence)
          ? null
          : `the workflow delivered the run's cancellation at sequence ${sequence}, where history records ${event.event_type}`,
    );
    this.#outbox.push(...following);
    request.delivered = true;
    this.#slots.unshift(...this.#afterDelivery.splice(0));
    const reason = this.#interrupts(
      new CancelledError(
        request.cause === 'timeout' ? "the workflow run's work deadline passed" : 'the workflow run was cancelled',
        'root',
        request.reason,
        request.cause,
        request.recorded,
      ),
      true,
    );
    this.#cancelAtBoundary(boundary, reason, unsent);
    this.#cancelOtherWaits(boundary, reason, boundary.sequence === null || unsent ? sequence : 0);
    this.rootScope.controller.abort(reason);
    this.#passSignalsOn();
    return 'delivered';
  }

  /**
   * Reads what Native recorded while this task ran, once the task delivered a
   * cancellation, and adds it to the run's history. The run then replays it,
   * the delivery included, so it takes the path that every later replay takes.
   * Needed only if workflow code observes one of the `uncertain` operations by
   * itself, as its outcome may come before the delivery. While no code does,
   * the read waits until it does, or until the next task brings the history.
   */
  async #readRecorded(uncertain: readonly DurablePromise<unknown>[]): Promise<boolean> {
    const read = this.#routes?.recordedSince;
    if (uncertain.length === 0 || read === undefined) {
      return false;
    }
    if (!uncertain.some(consumed)) {
      this.#unread.push(...uncertain);
      for (const promise of uncertain) {
        watch(promise, () => {
          this.#unreadObserved = true;
        });
      }
      return false;
    }
    const events = await read.call(this.#routes, this.#history.length);
    for (const event of events) {
      if (event.sequence !== this.#history.length + 1 || typeof event.event_type !== 'string') {
        throw new Error(`history event ${this.#history.length + 1} is malformed or out of order`);
      }
      this.#append(event);
    }
    this.#observable = observableEvents(this.#history);
    if (!events.some((event) => DELIVERY_EVENTS.has(event.event_type))) {
      throw new Error('history does not record the cancellation that this task delivered');
    }
    return true;
  }

  /** Workflow code looks at an operation whose outcome may come before a delivery: replays cold if one does. */
  async #checkUnread(): Promise<void> {
    const events = (await this.#routes?.recordedSince?.(this.#history.length)) ?? [];
    this.#settleUnread(events);
  }

  /** Compares what was recorded since a delivery with what this run made of it. */
  #settleUnread(events: readonly HistoryEvent[]): void {
    if (this.#unread.length > 0 && overtakenDelivery(events)) {
      throw new OutdatedRunError();
    }
    for (const promise of this.#unread) {
      watch(promise, null);
    }
    this.#unread = [];
    this.#unreadObserved = false;
  }

  /**
   * Takes back the steps of a boundary that a cancellation was delivered at
   * before they were sent. `last` is the last sequence the delivery takes.
   */
  #withdraw(boundary: Boundary, last: number): void {
    const { combinator } = boundary;
    const members = combinator?.members.flatMap((member) => member.group?.members ?? [member]);
    const taken = new Set<unknown>();
    for (const op of members?.map((member) => member.op) ?? [boundary.op]) {
      if (op !== null && op.seq !== null) {
        taken.add(op.seq);
        if (this.#ops.get(op.seq) === op) {
          this.#ops.delete(op.seq);
        }
      }
    }
    if (combinator !== null && combinator.id !== null) {
      this.#selections.delete(combinator.id);
    }
    // Behind a group that a delivery replaced, other steps can have its numbers again.
    const gone = new Map<unknown, boolean>();
    const goes = ({ sequence, step }: OutboxEntry): boolean => {
      if (sequence !== null) {
        gone.set(sequence, taken.delete(sequence));
        return gone.get(sequence) === true;
      }
      // The end of a condition that was already true goes with its opening.
      return step.kind === 'command' && step.command.type === 'resolve_condition_wait' && gone.get(step.command['sequence']) === true;
    };
    this.#outbox = this.#outbox.filter((entry) => isSent(entry) || !goes(entry));
    if (this.#unsentSteps().every(isSent)) {
      this.#authored = last;
      this.#live = null;
    }
  }

  /** What else the workflow awaits beside `boundary`, for example in another branch of a `Promise.all`. */
  #otherWaits(boundary: Boundary): Boundary[] {
    return this.#boundaries(this.rootScope, false).filter(({ op, combinator }) => (combinator === null ? op !== boundary.op : combinator !== boundary.combinator));
  }

  /** Whether this task still has the step of `op` in its outbox. */
  #isUnsent(op: OpState): boolean {
    return this.#outbox.some((entry) => entry.sequence === op.seq && !isSent(entry) && entry.auto !== true);
  }

  /**
   * Takes back the steps of `waits` that weren't sent yet, because a delivery
   * ends the waits and would only start the steps to cancel them. A step that
   * another one follows stays, as the number of that one would change. The
   * delivery itself took the number `taken`, or none.
   */
  #withdrawAtEnd(waits: readonly Boundary[], taken: number): void {
    for (const other of [...waits].reverse()) {
      const sequences = boundaryOps(other).flatMap(({ seq }) => seq ?? []);
      const steps = this.#unsentSteps().filter((entry) => !isSent(entry) && entry.sequence !== null);
      const last = steps.slice(-sequences.length).map(({ sequence }) => sequence);
      if (sequences.length > 0 && last.length === sequences.length && last.every((sequence) => sequences.includes(sequence as number))) {
        const [first] = sequences;
        this.#withdraw(other, (first as number) - 1);
        this.#authored = Math.max((first as number) - 1, taken);
        this.#live = null;
      }
    }
  }

  /** Every branch that waits sees the run's cancellation, which took the number `taken`, or none. */
  #cancelOtherWaits(boundary: Boundary, reason: CancelledError, taken: number): void {
    const others = this.#otherWaits(boundary);
    this.#withdrawAtEnd(others, taken);
    for (const other of others) {
      this.#cancelAtBoundary(other, reason, true);
    }
  }

  /** Cancels what the run's cancellation is delivered at: Native fences only the boundary; other calls keep running. */
  #cancelAtBoundary(boundary: Boundary, reason: CancelledError, unsent: boolean): void {
    if (boundary.combinator !== null) {
      boundary.combinator.done = true;
      this.#keepUnread(boundary.combinator);
      settle(boundary.combinator.handle, false, reason);
      for (const member of boundary.combinator.members) {
        if (member.op !== null) {
          this.#cancelOp(member.op, reason);
        }
        if (unsent && member.group !== null) {
          // Its children were never started, so nothing else ends the group.
          member.group.done = true;
          settle(member.group.handle, false, reason);
          for (const child of member.group.members) {
            if (child.op !== null) {
              this.#cancelOp(child.op, reason);
            }
          }
        }
      }
    } else if (boundary.op !== null) {
      this.#cancelOp(boundary.op, reason);
    }
  }

  #cancelOp(op: OpState, reason: CancelledError): void {
    if (op.condition !== null) {
      if (op.condition.done) {
        return;
      }
      op.condition.done = true;
    }
    settle(op.promise, false, reason);
  }

  // ------------------------------------------------------------- outcome

  #poisoned(): boolean {
    return this.#refusal !== null || this.#nondeterminism !== null || this.#cut;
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
      return this.#refusalResult(this.#refusal);
    }
    if (this.#nondeterminism !== null) {
      return {
        outcome: 'nondeterminism',
        steps: [],
        nondeterminism: {
          at_sequence: this.#nondeterminism.atSequence,
          recorded_event_type: this.#nondeterminism.recordedEventType,
          message: this.#nondeterminism.message,
          ...(this.#argumentsChanged ? { reason: 'changed_arguments' as const } : {}),
        },
      };
    }
    if (this.#halt === 'released') {
      return { outcome: 'released', steps: [] };
    }
    const steps = this.#taskSteps();
    if (this.#completion?.kind === 'continued') {
      return { outcome: 'continued', steps };
    }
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

  /**
   * A refused run's result. Replay that cannot express the recorded shape
   * is a nondeterminism error at the first recorded step it could not
   * produce. Steps the refused turn did produce are none: an earlier attempt
   * records them ahead of its completion when it opens a scope. A clock that
   * lacks the run's start says nothing about the code, so it stays refused.
   */
  #refusalResult(refusal: WorkflowShapeError): ActivationResult {
    const produced = this.#unsentSteps();
    for (let index = refusal.kind === 'replay_clock_unavailable' ? this.#history.length : this.#cursor; index < this.#history.length; index++) {
      const event = this.#history[index] as HistoryEvent;
      if (this.#isRecord(event)) {
        if (produced[0]?.match(event) === null) {
          produced.shift();
          continue;
        }
        const sequence = event.payload['sequence'];
        return {
          outcome: 'nondeterminism',
          steps: [],
          nondeterminism: {
            at_sequence: typeof sequence === 'number' ? sequence : null,
            recorded_event_type: event.event_type,
            message: `replay cannot produce the recorded ${event.event_type}: ${refusal.message}`,
            cause: refusal.toRefusal(),
          },
        };
      }
    }
    return { outcome: 'refused', steps: [], refusal: refusal.toRefusal() };
  }

  /**
   * The steps this task sends, the answers to updates first. Native creates no task for a completion of
   * only side effects and version markers, which would strand the run, so
   * those wait for the next task's blocking or terminal command. Items of a
   * workflow stream go out at once, because someone is reading along.
   */
  #taskSteps(): Step[] {
    const entries = answersFirst(this.#outbox).filter(
      (entry) => entry.activation === this.#activation && entry.checkpointed !== true && (this.#heldSlots.length === 0 || this.#recordOf(entry) === undefined),
    );
    if (
      this.#completion === null &&
      // The Server has another task for a cancelled run.
      !this.#cut &&
      entries.length > 0 &&
      // Native offers another task for a cancellation the run has yet to observe.
      !(this.#deliveryHeld && this.#cancellationAhead()) &&
      // A staged decision belongs to the turn that made it. The workflow
      // still waits for something it opened before, so the run goes on.
      !entries.some((entry) => entry.staged === true || (entry.step.kind === 'command' && entry.step.command['workflow_stream'] !== undefined)) &&
      entries.every((entry) => entry.step.kind === 'command' && NON_BLOCKING_COMMANDS.has(entry.step.command.type))
    ) {
      for (const entry of entries) {
        entry.activation++;
      }
      return [];
    }
    return entries.map((entry) => entry.step);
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
/** The checked workflow id and run id of a `signalExternalWorkflow` target. */
function externalTarget(target: unknown): { workflowId: string; runId: string | null } {
  const record = target !== null && typeof target === 'object' ? (target as Record<string, unknown>) : null;
  const workflowId = typeof target === 'string' ? target : record?.['workflowId'];
  const runId = record?.['runId'] ?? null;
  if (typeof workflowId !== 'string' || workflowId.trim() === '' || !workflowId.isWellFormed() || [...workflowId].length > 191) {
    throw new TypeError('ctx.signalExternalWorkflow() takes a target workflow id of 1 to 191 characters, or { workflowId, runId }');
  }
  if (runId !== null && (typeof runId !== 'string' || runId.trim() === '' || !runId.isWellFormed() || [...runId].length > 191)) {
    throw new TypeError('a signalExternalWorkflow() target runId is a non-blank string of at most 191 characters');
  }
  return { workflowId, runId };
}

function guarded<T>(run: RunCore, call: () => T, inert: () => T): T {
  if (run.halted) {
    return inert();
  }
  if (run.ended) {
    run.log('warn', 'the workflow has ended, so a step that another branch of it called does not start. If it should, await every branch, for example with Promise.allSettled', undefined);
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
  return run.createOp(scope, member, 'activity', { activity_type: name, arguments: snapshot([...args]), ...activityOptionFields(reference.options) }, `activity ${name}`);
}

const PROMISE_TEXT = '[object DurablePromise]';

/** Whether a value of a step holds `text` in one of its strings. */
function holdsText(value: unknown, text: string, seen: Set<object>): boolean {
  if (typeof value === 'string') {
    return value.includes(text);
  }
  if (typeof value !== 'object' || value === null || value instanceof Uint8Array || seen.has(value)) {
    return false;
  }
  seen.add(value);
  return (value instanceof Map ? [...value] : Object.values(value)).some((item) => holdsText(item, text, seen));
}

/** Whether workflow code never awaited an activity or a timer, nor the call that groups it, and neither cancelled it nor left it out on purpose. */
function forgotten(op: OpState): boolean {
  if ((op.kind !== 'activity' && op.kind !== 'timer') || op.cancelRequested || op.replaced || misuse(op.promise).ignored) {
    return false;
  }
  for (let scope: ScopeState | null = op.scope; scope !== null; scope = scope.parent) {
    if (scope.requested) {
      return false;
    }
  }
  return op.combinator === null ? !consumed(op.promise) : !op.combinator.nested && !consumed(op.combinator.handle) && !misuse(op.combinator.handle).ignored;
}

/** Where a step was called, for a message: ` (called at …/order.ts:12:9)`. */
function calledAt(call: CallSite): string {
  const line = lineOf(call);
  return line === null ? '' : ` (called ${line})`;
}

/** The file and line in a stack's innermost line, without the column. */
function placeOf(call: CallSite): string | null {
  return /(\S+?):\d+\)*$/.exec(lineOf(call) ?? '')?.[1]?.replace(/^\(/, '') ?? null;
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

const MAX_CONDITION_KEY_LENGTH = 191;
const PARENT_CLOSE_POLICIES: ReadonlySet<string> = new Set(['abandon', 'request_cancellation', 'terminate']);
const CHILD_CANCELLATION_POLICIES: ReadonlySet<string> = new Set(['try_cancel', 'wait_cancellation_completed', 'abandon']);

function messageName(kind: 'signal' | 'query' | 'update', reference: { kind: string; name: string } | string): string {
  if (typeof reference === 'string') {
    return wireName(kind, reference);
  }
  if (reference === null || typeof reference !== 'object' || reference.kind !== kind) {
    throw new TypeError(`expected a ${kind} reference from define${kind[0]?.toUpperCase()}${kind.slice(1)}(name), or its wire name`);
  }
  return wireName(kind, reference.name);
}

function setMessageHandler(
  context: object,
  kind: 'signal' | 'query' | 'update',
  reference: { kind: string; name: string } | string,
  handler: HandlerFunction | undefined,
  validator?: HandlerFunction,
): void {
  const name = messageName(kind, reference);
  if (handler !== undefined && typeof handler !== 'function') {
    throw new TypeError(`a ${kind} handler is a function, or undefined to remove it`);
  }
  core(context).setHandler(kind, name, handler, validator);
}

function emitStream(context: WorkflowContext, directive: Record<string, unknown>, what: string): void {
  const run = core(context);
  guarded(run, () => run.emitStream(directive, `${what} of the workflow stream ${String(directive['stream_name'])}`), () => undefined);
}

/** The most items one command appends. */
const MAX_STREAM_ITEMS = 100;

/** The command types a slot sends, other than for an op or a combinator. */
const SLOT_COMMAND_TYPES: ReadonlyMap<string, string> = new Map([
  ['cancel-selection', 'cancel_selection_operation'],
  ['request-cancel', 'request_scope_cancellation'],
  ['update', 'complete_update'],
  ['local', 'record_local_activity'],
  ['external-signal', 'signal_external_workflow'],
]);

/**
 * The command type a slot sends, `'a signal or condition wait'` for a
 * combinator with such a member, or null.
 */
function slotCommandType(slot: Slot): string | null {
  if (slot.type === 'op') {
    return COMMAND_TYPE[slot.op.kind];
  }
  if (slot.type === 'combinator') {
    return slot.combinator.members.some((member) => member.op?.kind === 'signal' || member.op?.kind === 'condition') ? 'a signal or condition wait' : null;
  }
  return SLOT_COMMAND_TYPES.get(slot.type) ?? null;
}

/** The kind of step a recorded outcome event settles. */
function settledKind(type: string): OpKind {
  if (type.startsWith('Activity')) {
    return 'activity';
  }
  if (type.startsWith('ServiceCall')) {
    return 'service';
  }
  return type.startsWith('Child') ? 'child' : 'timer';
}

/** Whether a condition's predicate holds; a predicate that throws does not. */
function predicateHolds(condition: { readonly predicate: () => boolean }): boolean {
  try {
    return Boolean(condition.predicate());
  } catch {
    return false;
  }
}

/** Puts the answers to updates before the other commands, which they never are in between. */
function answersFirst(entries: readonly OutboxEntry[]): OutboxEntry[] {
  const answers = entries.filter(isAnswer);
  return answers.length === 0 ? [...entries] : [...answers, ...entries.filter((entry) => !answers.includes(entry))];
}

/** Whether the step answers an update, which the Server takes only from the task that got the update. */
function isAnswer({ step }: OutboxEntry): boolean {
  return step.kind === 'command' && (step.command.type === 'complete_update' || step.command.type === 'fail_update');
}

/** Whether an `UpdateCompleted` says that the update failed. */
function failedUpdate({ payload }: HistoryEvent): boolean {
  return (payload['failure_id'] ?? null) !== null;
}

/** Whether the Server already has the step: a route call, or a command a checkpoint sent. */
function isSent(entry: OutboxEntry): boolean {
  return entry.step.kind !== 'command' || entry.checkpointed === true;
}

/** The boundary at an op workflow code awaits: a standalone call, or a losing member awaited after its selection resolved. */
function opBoundary(op: OpState): Boundary | null {
  if (op.seq === null || op.replaced || inspect(op.promise).settled || !consumed(op.promise)) {
    return null;
  }
  if (op.role === 'standalone') {
    return { call_kind: CALL_KIND[op.kind], sequence: op.seq, sequence_span: 1, operation_sequence: null, operation_sequence_span: 1, op, combinator: null };
  }
  if (op.combinator?.type === 'selection' && op.combinator.winner !== null) {
    // A losing member awaited after its selection resolved.
    return { call_kind: 'selection_handle', sequence: null, sequence_span: 1, operation_sequence: op.seq, operation_sequence_span: 1, op, combinator: null };
  }
  return null;
}

/**
 * How a selection ends once its winner settled: `fulfilled` is the winner's
 * outcome and `remaining` that of the other member of an `any`, null while it
 * is open. Null when the selection stays open.
 */
function selectionOutcome(combinator: CombinatorState, winner: MemberState, fulfilled: boolean, remaining: boolean | null = null): boolean | null {
  if (fulfilled || combinator.mode === 'race') {
    return fulfilled;
  }
  const other = combinator.members[1 - winner.index];
  return remaining ?? (other?.settled === true ? other.fulfilled : null);
}

/** The boundary at a committed combinator workflow code awaits. */
function combinatorBoundary(combinator: CombinatorState): Boundary | null {
  if (combinator.base === null || combinator.done || !consumed(combinator.handle)) {
    return null;
  }
  if (combinator.alone !== null) {
    return { call_kind: 'condition', sequence: combinator.base, sequence_span: 1, operation_sequence: null, operation_sequence_span: 1, op: combinator.alone, combinator };
  }
  const { span } = combinator;
  return combinator.type === 'group'
    ? { call_kind: 'parallel', sequence: combinator.base, sequence_span: span, operation_sequence: null, operation_sequence_span: 1, op: null, combinator }
    : { call_kind: 'selection_handle', sequence: null, sequence_span: 1, operation_sequence: combinator.base, operation_sequence_span: span, op: null, combinator };
}

/** The calls of a group or race, those of nested groups included. */
function combinatorOps(combinator: CombinatorState): OpState[] {
  return combinator.members.flatMap((member) => (member.group !== null ? combinatorOps(member.group) : member.op !== null ? [member.op] : []));
}

/** Whether `op` is a condition that the workflow goes on from, so it doesn't wait there. */
function hasEnded({ condition }: OpState): boolean {
  return condition !== null && (condition.done || condition.passed === true);
}

/** The calls that `boundary` waits for. */
function boundaryOps(boundary: Boundary): OpState[] {
  return boundary.combinator === null ? (boundary.op === null ? [] : [boundary.op]) : combinatorOps(boundary.combinator);
}

/**
 * A frame field without what a failure does to the other members of the
 * group. That is an option, and replay compares no options: the recorded ones
 * apply to a step that is in history.
 */
function withoutSiblings(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((frame) => (isRecord(frame) && 'parallel_group_policy' in frame ? { ...frame, parallel_group_policy: withoutSiblings(frame['parallel_group_policy']) } : frame));
  }
  return value === 'cancel_remaining' ? 'propagate' : value;
}

/** How the recorded scheduling of an op differs from the op in what its kind schedules, or null. */
function opKindMismatch(op: OpState, sequence: number, payload: Record<string, unknown>): string | null {
  switch (op.kind) {
    case 'activity':
      return activityMismatch(op, sequence, payload);
    case 'signal':
      return payload['signal_name'] === op.fields['signal_name'] ? null : `the workflow opened ${op.label}, where history records a wait for signal ${String(payload['signal_name'])}`;
    case 'condition':
      return conditionWaitMismatch(op, payload);
    case 'child':
      return childMismatch(op, payload);
    case 'service':
      return serviceOperationMismatch(op, payload);
    default:
      return null;
  }
}

/** How a recorded service operation call differs from the call op, or null. */
function serviceOperationMismatch(op: OpState, payload: Record<string, unknown>): string | null {
  for (const field of ['endpoint_name', 'service_name', 'operation_name']) {
    if (payload[field] !== op.fields[field]) {
      return `the workflow called ${op.label}, where history records service operation ${['endpoint_name', 'service_name', 'operation_name'].map((name) => String(payload[name])).join('/')}`;
    }
  }
  const surface = isRecord(payload['service_call']) ? payload['service_call'] : {};
  const recorded = text(surface['namespace']);
  const target = text(op.fields['namespace'])?.toLowerCase() ?? text(surface['caller_namespace']);
  if (recorded !== null && target !== null && recorded !== target) {
    return `the workflow called ${op.label} in namespace ${target}, where history records namespace ${recorded}`;
  }
  const waitFor = text(payload['wait_for'])?.toLowerCase() ?? op.fields['wait_for'];
  return waitFor === op.fields['wait_for'] ? null : `the workflow waits until ${op.label} is ${String(op.fields['wait_for'])}, where history records a wait until it is ${String(waitFor)}`;
}

/** How a recorded activity scheduling differs from the activity op, or null. */
function activityMismatch(op: OpState, sequence: number, payload: Record<string, unknown>): string | null {
  if (isLocalRecord(payload)) {
    return `the workflow scheduled ${op.label} at sequence ${sequence}, where history records local activity ${String(payload['activity_type'])}`;
  }
  if (payload['activity_type'] !== op.fields['activity_type']) {
    return `the workflow scheduled ${op.label}, where history records activity ${String(payload['activity_type'])}`;
  }
  return null;
}

/** How a recorded child workflow differs from the child op, or null. */
function childMismatch(op: OpState, payload: Record<string, unknown>): string | null {
  const type = payload['child_workflow_type'] ?? payload['workflow_type'];
  if (type !== op.fields['workflow_type']) {
    return `the workflow started ${op.label}, where history records child workflow ${String(type)}`;
  }
  const authored = op.fields['workflow_id'];
  const recorded = payload['child_workflow_instance_id'];
  return authored === undefined || recorded === undefined || recorded === authored
    ? null
    : `the workflow started ${op.label} with the workflow ID ${String(authored)}, where history records ${String(recorded)}`;
}

/** How a recorded condition wait differs from the condition wait op, or null. */
function conditionWaitMismatch(op: OpState, payload: Record<string, unknown>): string | null {
  for (const field of ['condition_key', 'condition_definition_fingerprint']) {
    if (payload[field] !== op.fields[field]) {
      return `the workflow opened ${op.label} with ${field} ${String(op.fields[field])}, where history records ${String(payload[field])}`;
    }
  }
  return null;
}

/**
 * The step and execution of each remote activity that history records as failed
 * or timed out, by the `ActivityFailure` that settled its call. A failure that escapes the
 * workflow names its step on `fail_workflow`.
 */
const failedActivities = new WeakMap<ActivityFailure, { sequence: number; executionId: string }>();

/** The first Server release that takes `awaited` in a delivery. A worker reads it from the capability `cancellation_awaited_steps`. */
const AWAITED_STEPS_SERVER_VERSION = '3.79.0';

/** How many `cause` links {@link failedActivityBoundary} follows. */
const MAX_CAUSE_DEPTH = 32;

/**
 * The recorded activity failure `error` is or wraps through its `cause`
 * chain, as a `fail_workflow` boundary. Native records the step on
 * `WorkflowFailed` only when the activity's end is the run's last event,
 * which makes the run redrivable from that step.
 */
function failedActivityBoundary(error: unknown): { sequence: number; executionId: string } | null {
  let current: unknown = error;
  for (let depth = 0; depth < MAX_CAUSE_DEPTH && current instanceof Error; depth++) {
    if (current instanceof ActivityFailure) {
      const boundary = failedActivities.get(current);
      if (boundary !== undefined) {
        return boundary;
      }
    }
    current = current.cause;
  }
  return null;
}

/** A record: a non-null, non-array object. */
function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

/** A stream position (a whole number from `min`), or null. A bigint (from `longs: 'bigint'`) is read as a number. */
function streamPosition(value: unknown, min: number): number | null {
  const number = typeof value === 'bigint' ? Number(value) : value;
  return typeof number === 'number' && Number.isSafeInteger(number) && number >= min ? number : null;
}

/** A non-negative whole figure, or null. A bigint (from `longs: 'bigint'`) is read as a number. */
function budgetCount(value: unknown): number | null {
  const number = typeof value === 'bigint' ? Number(value) : value;
  return typeof number === 'number' && Number.isSafeInteger(number) && number >= 0 ? number : null;
}

/**
 * The value a history budget reading records, from the task's figures.
 * Missing or malformed figures fall back to the history the run received,
 * as the Go, PHP, Python and Rust SDKs read them.
 */
function historyBudgetRecord(figures: HistoryBudgetFigures, historyLength: number): Record<string, unknown> {
  const pressure = figures.history_budget_pressure;
  const dimensions = figures.history_budget_pressure_dimensions;
  return {
    type: HISTORY_BUDGET_RECORD_TYPE,
    event_count: budgetCount(figures.total_history_events) ?? budgetCount(figures.last_history_sequence) ?? historyLength,
    size_bytes: budgetCount(figures.history_size_bytes),
    fan_out: budgetCount(figures.history_fan_out),
    continue_as_new_recommended: figures.continue_as_new_recommended === true,
    pressure: typeof pressure === 'string' && HISTORY_BUDGET_PRESSURES.has(pressure) ? pressure : null,
    pressure_dimensions: Array.isArray(dimensions) ? dimensions.filter((dimension) => typeof dimension === 'string' && HISTORY_BUDGET_DIMENSIONS.has(dimension)) : [],
  };
}

/** Tells a side effect whose function threw from one that returned a value. */
const SIDE_EFFECT_FAILURE_TYPE = 'durable-workflow.side-effect-failure';

/** What history records of a side effect whose function threw, so that a replay throws too. */
function sideEffectFailure(error: unknown): Record<string, unknown> {
  const { type, details, ...report } = failureReport(error, 'Error');
  // The record is encoded as a whole, so the details go in as they are, if the codec takes them.
  return { type: SIDE_EFFECT_FAILURE_TYPE, exception_type: type, ...report, ...(details === undefined ? {} : { details: fromEnvelope(details) }) };
}

/** The error that workflow code gets from such a record, in the first run as on replay, or null for a side effect's value. */
function readSideEffectFailure(value: unknown): ApplicationFailure | null {
  if (!isRecord(value) || value['type'] !== SIDE_EFFECT_FAILURE_TYPE) {
    return null;
  }
  const { message, exception_type: type, non_retryable: nonRetryable, details } = value;
  return new ApplicationFailure(String(message), { type: String(type), nonRetryable: nonRetryable === true, ...(details === undefined ? {} : { details }) });
}

/** A recorded history budget reading as workflow code gets it, or `undefined` when the record is not one. */
function readHistoryBudget(record: unknown): HistoryBudget | undefined {
  if (record === null || typeof record !== 'object' || Array.isArray(record)) {
    return undefined;
  }
  const value = record as Record<string, unknown>;
  const keys = Object.keys(value);
  if (keys.length !== HISTORY_BUDGET_FIELDS.length || !HISTORY_BUDGET_FIELDS.every((field) => field in value) || value['type'] !== HISTORY_BUDGET_RECORD_TYPE) {
    return undefined;
  }
  const eventCount = budgetCount(value['event_count']);
  const sizeBytes = value['size_bytes'] === null ? null : budgetCount(value['size_bytes']);
  const fanOut = value['fan_out'] === null ? null : budgetCount(value['fan_out']);
  const pressure = value['pressure'];
  const dimensions = value['pressure_dimensions'];
  if (
    eventCount === null ||
    (value['size_bytes'] !== null && sizeBytes === null) ||
    (value['fan_out'] !== null && fanOut === null) ||
    typeof value['continue_as_new_recommended'] !== 'boolean' ||
    (pressure !== null && !(typeof pressure === 'string' && HISTORY_BUDGET_PRESSURES.has(pressure))) ||
    !Array.isArray(dimensions) ||
    !dimensions.every((dimension) => typeof dimension === 'string' && HISTORY_BUDGET_DIMENSIONS.has(dimension))
  ) {
    return undefined;
  }
  return Object.freeze({
    eventCount,
    sizeBytes,
    fanOut,
    continueAsNewRecommended: value['continue_as_new_recommended'] as boolean,
    pressure: pressure as HistoryBudgetPressure | null,
    pressureDimensions: Object.freeze([...(dimensions as HistoryBudgetDimension[])]),
  });
}

/**
 * The `fail_workflow` command for workflow code that threw `error`.
 * `interruption` says that the run's own cancellation or timeout cleanup ended
 * the workflow, which Native records as completed cleanup.
 */
function failWorkflowCommand(error: unknown, interruption: 'cancellation' | 'timeout_cleanup' | null = null): Command {
  const classified = classifyFailure(error);
  const type = classified !== null ? classified.failure.type : error instanceof Error ? error.name : 'Error';
  const command: Command = { type: 'fail_workflow', message: messageOf(errorMessage(classified === null ? error : classified.failure), type), exception_type: type };
  if (classified !== null) {
    command['non_retryable'] = classified.nonRetryable;
    if (classified.failure.details !== undefined) {
      command['details'] = classified.failure.details;
    }
  }
  const boundary = failedActivityBoundary(error);
  if (boundary !== null) {
    command['failed_step_sequence'] = boundary.sequence;
    command['failed_activity_execution_id'] = boundary.executionId;
  }
  if (interruption !== null) {
    command['failure'] = { interruption };
  }
  return command;
}

/** The `fail_update` command for an update handler that threw `error`. */
function failUpdateCommand(updateId: string, error: unknown): Command {
  const classified = classifyFailure(error);
  if (classified !== null) {
    return {
      type: 'fail_update',
      update_id: updateId,
      message: messageOf(errorMessage(classified.failure), classified.failure.type),
      exception_type: classified.failure.type,
      non_retryable: classified.nonRetryable,
    };
  }
  const type = error instanceof Error ? error.name : 'Error';
  return {
    type: 'fail_update',
    update_id: updateId,
    message: messageOf(errorMessage(error), type),
    exception_type: type,
    non_retryable: false,
  };
}

function childWorkflowType(workflow: { kind: string; name: string } | string, options: ChildWorkflowOptions): string {
  const workflowType = childWorkflowName(workflow);
  checkChildOptions(options);
  return workflowType;
}

/** Checks a service operation call, and returns the fields of its command. */
function serviceOperationFields(call: string, operation: ServiceOperationReference, options: ServiceOperationOptions, waitFor: 'completed' | 'accepted'): Record<string, unknown> {
  if (operation === null || typeof operation !== 'object' || operation.kind !== 'service-operation') {
    throw new TypeError(`${call} takes a reference from defineServiceOperation(endpoint, service, operation)`);
  }
  if (options === null || typeof options !== 'object') {
    throw new TypeError(`${call} options is an object`);
  }
  if (options.args !== undefined && !Array.isArray(options.args)) {
    throw new TypeError(`${call} args is an array`);
  }
  if (options.duplicatePolicy !== undefined && options.duplicatePolicy !== 'fail' && options.duplicatePolicy !== 'use-existing') {
    throw new TypeError(`${call} duplicatePolicy is 'fail' or 'use-existing'`);
  }
  if (options.namespace === undefined && operation.namespace !== undefined) {
    options = { ...options, namespace: operation.namespace };
  }
  const fields: Record<string, unknown> = {
    endpoint_name: operation.endpoint,
    service_name: operation.service,
    operation_name: operation.operation,
    request_payload: snapshot([...(options.args ?? [])]),
    mode_override: waitFor === 'completed' ? 'sync' : 'async',
    wait_for: waitFor,
    metadata: { caller_sdk_language: 'sdk-typescript' },
  };
  for (const [option, field] of [
    ['namespace', 'namespace'],
    ['idempotencyKey', 'idempotency_key'],
    ['targetWorkflowId', 'target_workflow_instance_id'],
    ['targetRunId', 'target_workflow_run_id'],
    ['taskQueue', 'queue'],
    ['businessKey', 'business_key'],
  ] as const) {
    if (options[option] !== undefined) {
      fields[field] = wireName(option, options[option]);
    }
  }
  for (const [option, field] of [
    ['labels', 'labels'],
    ['memo', 'memo'],
    ['searchAttributes', 'search_attributes'],
  ] as const) {
    const value = options[option];
    if (value !== undefined) {
      if (value === null || typeof value !== 'object' || Array.isArray(value)) {
        throw new TypeError(`${call} ${option} is an object`);
      }
      fields[field] = { ...value };
    }
  }
  if (options.duplicatePolicy !== undefined) {
    fields['duplicate_start_policy'] = options.duplicatePolicy === 'fail' ? 'reject_duplicate' : 'return_existing_active';
  }
  return fields;
}

/** The wire name of the workflow a child call names. */
function childWorkflowName(workflow: { kind: string; name: string } | string): string {
  if (typeof workflow === 'string') {
    return wireName('workflow', workflow);
  }
  if (workflow !== null && typeof workflow === 'object' && workflow.kind === 'workflow') {
    return workflow.name;
  }
  throw new TypeError('ctx.child() takes a workflow definition or its wire name');
}

/** Checks the options of a child workflow call. */
function checkChildOptions(options: ChildWorkflowOptions): void {
  if (options === null || typeof options !== 'object') {
    throw new TypeError('ctx.child() options is an object');
  }
  if (options.args !== undefined && !Array.isArray(options.args)) {
    throw new TypeError('ctx.child() args is an array');
  }
  if (options.workflowId !== undefined) {
    wireName('workflow id', options.workflowId);
  }
  if (options.taskQueue !== undefined) {
    wireName('task queue', options.taskQueue);
  }
  if (options.parentClosePolicy !== undefined && !PARENT_CLOSE_POLICIES.has(options.parentClosePolicy)) {
    throw new TypeError("ctx.child() parentClosePolicy is 'abandon', 'request_cancellation' or 'terminate'");
  }
  if (options.cancellationPolicy !== undefined && !CHILD_CANCELLATION_POLICIES.has(options.cancellationPolicy)) {
    throw new TypeError("ctx.child() cancellationPolicy is 'try_cancel', 'wait_cancellation_completed' or 'abandon'");
  }
  for (const field of ['executionTimeoutSeconds', 'runTimeoutSeconds'] as const) {
    const value = options[field];
    if (value !== undefined && (!Number.isSafeInteger(value) || value < 1)) {
      throw new TypeError(`ctx.child() ${field} is a whole, positive number of seconds`);
    }
  }
  if (options.retryPolicy !== undefined) {
    checkRetryPolicy(options.retryPolicy, 'ctx.child() retryPolicy');
  }
  const cleanup = options.timeoutCleanupSeconds;
  if (cleanup !== undefined) {
    if (!Number.isSafeInteger(cleanup) || cleanup < 1 || cleanup > MAX_TIMEOUT_CLEANUP_SECONDS) {
      throw new TypeError(`ctx.child() timeoutCleanupSeconds is a whole number of seconds from 1 to ${MAX_TIMEOUT_CLEANUP_SECONDS}`);
    }
    const timeouts = [options.executionTimeoutSeconds, options.runTimeoutSeconds].filter((value): value is number => value !== undefined);
    if (timeouts.length === 0 || timeouts.some((timeout) => cleanup >= timeout)) {
      throw new TypeError('ctx.child() timeoutCleanupSeconds needs executionTimeoutSeconds or runTimeoutSeconds, each longer than the allowance');
    }
  }
}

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

  /**
   * Runs an activity in this workflow worker, during the workflow task,
   * without an activity task. The worker must register the activity's
   * implementation. It runs every attempt now, retrying and enforcing the
   * timeouts from the reference's options, and the call settles before
   * workflow code continues. The outcome is recorded as
   * `record_local_activity`; replay returns it without running the
   * activity again.
   *
   * A worker lost before the task completes runs the activity again, so it
   * must be idempotent, and it should be short: the workflow task holds its
   * lease until the activity finishes. The worker renews that lease, but not
   * while the activity blocks the event loop, so move long computations to a
   * worker thread. Use {@link WorkflowContext.activity} for long work. A
   * failure or timeout rejects with an {@link ActivityFailure}.
   *
   * The options may not set a task queue, a schedule-to-start timeout or
   * cancellation policy `abandon`. With no timeout set, each attempt gets a
   * one-hour start-to-close timeout. A local activity cannot be called through
   * a cancellation scope or be a combinator member; those shapes are refused.
   * Use an ordinary activity there.
   *
   * The wait before a retry also holds the workflow task, so use an activity
   * for long retry schedules.
   */
  localActivity<Args extends readonly unknown[], Result>(
    reference: ActivityReference<Args, Result>,
    ...args: Args
  ): DurablePromise<Result> {
    const run = core(this);
    return guarded(
      run,
      () => {
        if (reference === null || typeof reference !== 'object' || reference.kind !== 'activity') {
          throw new TypeError('ctx.localActivity() takes a reference from defineActivity(name)');
        }
        return run.createLocalActivity(scopeOf.get(this) as ScopeState, wireName('activity', reference.name), args, reference.options);
      },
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
   *
   * ```ts
   * const [ups, dhl] = await ctx.all([ctx.activity(quote, 'ups', orderId), ctx.activity(quote, 'dhl', orderId)]);
   * ```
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
   * names wins, whether it succeeded or failed. The Server takes these
   * pairs, in either order: an activity and a timer; a child workflow or a
   * group with a signal, a condition or a timer; a timer and a condition; and
   * two signals. Any other race is refused before anything is sent.
   *
   * If a member is already decided when the race begins (a signal that has
   * arrived, a condition that is true), it wins at once and the race starts
   * nothing: a payment that races with a cancellation doesn't start if the
   * cancellation is there. If both are decided, the first one wins. You can
   * await the member that lost: one that wasn't started starts then, and a
   * signal or condition wait begins anew.
   *
   * ```ts
   * const first = await ctx.race({ shipped: ctx.activity(ship, orderId), timeout: ctx.sleep(3_600) });
   * await first.cancelLosers();
   * return first.key;
   * ```
   *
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
   * AggregateError in member order. What {@link WorkflowContext.race} says
   * about updates and cancellation applies here too.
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

  /**
   * Runs `body` in a new cancellation scope, opened at the next authored
   * sequence. The steps in it can be cancelled together, for example by a signal:
   *
   * ```ts
   * try {
   *   await ctx.cancellationScope(async (scope) => {
   *     ctx.setSignalHandler(stop, () => scope.cancel('stopped by operator'));
   *     await scope.activity(ship, orderId);
   *   });
   * } catch (error) {
   *   await ctx.cancellationShield(() => ctx.activity(releaseStock, orderId));
   *   throw error;
   * }
   * ```
   *
   * A cleanup after a scope needs {@link WorkflowContext.cancellationShield}. If
   * the run itself is cancelled while the workflow waits in the scope, the scope
   * rejects with its own {@link CancelledError}, and the next step outside it gets
   * the run's, whose `scopeId` is `'root'`. Without the shield, that is the first
   * step of the cleanup, and it never starts. {@link WorkflowContext.saga} has a
   * shield of its own.
   *
   * A scope can't open after a signal or condition wait in the same
   * workflow task, and a child workflow inside a group can't belong to
   * one.
   */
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
   * Waits until `predicate` holds. Its identity is the explicit `key`, never
   * the predicate's source text. The predicate is checked now and again
   * whenever Native wakes the wait: after a signal is applied outside a
   * signal wait, or after an update. Resolves `true` once it holds, or
   * `false` when `timeout` seconds pass first.
   *
   * ```ts
   * const paid = await ctx.condition('order-paid', () => payments > 0, { timeout: 3_600 });
   * ```
   */
  condition(key: string, predicate: () => boolean, options: ConditionOptions = {}): DurablePromise<boolean> {
    wireName('condition', key);
    if (key.length > MAX_CONDITION_KEY_LENGTH) {
      throw new TypeError(`a condition key is at most ${MAX_CONDITION_KEY_LENGTH} characters`);
    }
    if (typeof predicate !== 'function') {
      throw new TypeError('ctx.condition(key, predicate) takes a predicate function');
    }
    if (options.timeout !== undefined && (!Number.isSafeInteger(options.timeout) || options.timeout < 1)) {
      throw new TypeError('a condition timeout is a whole, positive number of seconds');
    }
    if (options.revision !== undefined && (typeof options.revision !== 'string' || !REVISION_PATTERN.test(options.revision))) {
      throw new TypeError('a condition revision is 1 to 128 letters, digits, dots, underscores or hyphens, starting with a letter or digit');
    }
    const run = core(this);
    return guarded(
      run,
      () => run.createCondition(scopeOf.get(this) as ScopeState, key, predicate, options),
      () => run.inert(),
    ) as DurablePromise<boolean>;
  }

  /**
   * Signals another workflow in this namespace (`signal_external_workflow`)
   * and resolves with how the signal ended. `target` is a workflow id, or
   * `{ workflowId, runId }` to signal only that run; without a run id the
   * signal goes to the target's current run. The arguments are the target
   * handler's, encoded as for a child workflow.
   *
   * Native delivers the signal in the transaction that records it, keyed on
   * this run and the command's sequence, so the target admits it once
   * however often the task is retried, and the sender resumes on its next
   * workflow task. A target that does not exist, has closed or refuses the
   * signal resolves with `delivered: false` and the recorded `outcome` and
   * `reason`, so workflow code decides what to do. Replay returns the
   * recorded result and never sends the signal again; a different target or
   * signal name at that sequence is nondeterminism.
   *
   * The Server must advertise `signal_external_workflow`. A signal cannot
   * be sent in a cancellation scope or as a combinator member, and two
   * signals are not awaited at once with native `Promise.all`; await each
   * one. Those shapes are refused before anything is sent.
   *
   * ```ts
   * const sent = await ctx.signalExternalWorkflow(ticketId, escalated, orderId, 'payment declined');
   * if (!sent.delivered) {
   *   ctx.logger.warn('escalation not delivered', { outcome: sent.outcome, reason: sent.reason });
   * }
   * ```
   */
  signalExternalWorkflow<Args extends readonly unknown[]>(
    target: string | ExternalWorkflowTarget,
    signal: SignalReference<Args> | string,
    ...args: Args
  ): DurablePromise<ExternalSignalResult> {
    const { workflowId, runId } = externalTarget(target);
    const name = messageName('signal', signal);
    if ([...name].length > 191) {
      throw new TypeError('a signal sent to another workflow has a name of at most 191 characters');
    }
    const run = core(this);
    return guarded(
      run,
      () => run.createExternalSignal(scopeOf.get(this) as ScopeState, workflowId, runId, name, args),
      () => run.inert(),
    ) as DurablePromise<ExternalSignalResult>;
  }

  /**
   * Waits for the next signal of this name and resolves with its arguments.
   * A signal Native applied earlier, while no wait could take it and no
   * handler was set, is taken first without opening a wait. Several waits
   * may be open at once; Native gives a signal to the newest open wait of
   * its name. With `timeout` (whole seconds) the wait resolves with `null`
   * if no signal arrives in time.
   *
   * ```ts
   * const approval = await ctx.waitForSignal(approve, { timeout: 86_400 });
   * const approver = approval?.[0] ?? null;
   * ```
   */
  waitForSignal<Payload extends readonly unknown[]>(signal: SignalReference<Payload> | string): DurablePromise<Payload>;
  waitForSignal<Payload extends readonly unknown[]>(
    signal: SignalReference<Payload> | string,
    options: SignalWaitOptions & { timeout: number },
  ): DurablePromise<Payload | null>;
  waitForSignal<Payload extends readonly unknown[]>(
    signal: SignalReference<Payload> | string,
    options?: SignalWaitOptions,
  ): DurablePromise<Payload | null>;
  waitForSignal<Payload extends readonly unknown[]>(
    signal: SignalReference<Payload> | string,
    options: SignalWaitOptions = {},
  ): DurablePromise<Payload | null> {
    const name = messageName('signal', signal);
    if (options.timeout !== undefined && (!Number.isSafeInteger(options.timeout) || options.timeout < 1)) {
      throw new TypeError('a signal wait timeout is a whole, positive number of seconds');
    }
    const run = core(this);
    return guarded(
      run,
      () => run.createSignalWait(scopeOf.get(this) as ScopeState, name, options.timeout ?? null),
      () => run.inert(),
    ) as DurablePromise<Payload | null>;
  }

  /**
   * Handles each signal of this name Native applies outside a signal wait.
   * Signals that arrived before the handler was set are passed to it now, in
   * order. A handler that throws fails the workflow.
   *
   * ```ts
   * const notes: string[] = [];
   * ctx.setSignalHandler(addNote, (note) => {
   *   notes.push(note);
   * });
   * ```
   */
  setSignalHandler<Payload extends readonly unknown[]>(
    signal: string,
    handler: ((...args: Payload) => void | PromiseLike<void>) | undefined,
  ): void;
  setSignalHandler<Payload extends readonly unknown[]>(
    signal: SignalReference<Payload> | string,
    handler: NoInfer<(...args: Payload) => void | PromiseLike<void>> | undefined,
  ): void;
  setSignalHandler<Payload extends readonly unknown[]>(
    signal: SignalReference<Payload> | string,
    handler: ((...args: Payload) => void | PromiseLike<void>) | undefined,
  ): void {
    setMessageHandler(this, 'signal', signal, handler as HandlerFunction | undefined);
  }

  /**
   * Answers a query from the workflow's state. The handler returns its answer synchronously and must not change state.
   *
   * A query replays the run in a fresh copy and calls the handler there.
   *
   * ```ts
   * ctx.setQueryHandler(itemCount, () => items.length);
   * ```
   */
  setQueryHandler<Args extends readonly unknown[], Result>(
    query: string,
    handler: ((...args: Args) => Result) | undefined,
  ): void;
  setQueryHandler<Args extends readonly unknown[], Result>(
    query: QueryReference<Args, Result> | string,
    handler: NoInfer<(...args: Args) => Result> | undefined,
  ): void;
  setQueryHandler<Args extends readonly unknown[], Result>(
    query: QueryReference<Args, Result> | string,
    handler: ((...args: Args) => Result) | undefined,
  ): void {
    setMessageHandler(this, 'query', query, handler as HandlerFunction | undefined);
  }

  /**
   * Handles an update. The handler may change state and returns the update's
   * result, or throws to fail it. It may be async, but it cannot await a
   * durable call: it must settle before the workflow goes quiet. An optional
   * `validator` can reject the update before Native accepts it.
   *
   * A handler that waits for a durable call is refused with
   * `update_handler_not_settled`. Change state in it, and let the workflow
   * wait for that state with `ctx.condition()`:
   *
   * ```ts
   * ctx.setUpdateHandler(close, () => {
   *   closed = true;
   * });
   * await ctx.condition('order-closed', () => closed);
   * ```
   */
  setUpdateHandler<Args extends readonly unknown[], Result>(
    update: string,
    handler: ((...args: Args) => Result | PromiseLike<Result>) | undefined,
    options?: UpdateHandlerOptions<Args>,
  ): void;
  setUpdateHandler<Args extends readonly unknown[], Result>(
    update: UpdateReference<Args, Result> | string,
    handler: NoInfer<(...args: Args) => Result | PromiseLike<Result>> | undefined,
    options?: NoInfer<UpdateHandlerOptions<Args>>,
  ): void;
  setUpdateHandler<Args extends readonly unknown[], Result>(
    update: UpdateReference<Args, Result> | string,
    handler: ((...args: Args) => Result | PromiseLike<Result>) | undefined,
    options: UpdateHandlerOptions<Args> = {},
  ): void {
    if (options === null || typeof options !== 'object' || (options.validator !== undefined && typeof options.validator !== 'function')) {
      throw new TypeError('ctx.setUpdateHandler() options.validator is a function');
    }
    setMessageHandler(this, 'update', update, handler as HandlerFunction | undefined, options.validator as HandlerFunction | undefined);
  }

  /**
   * Starts a child workflow and resolves with its result, or rejects with a ChildWorkflowFailure.
   *
   * A child in another language is called by its wire name. The Server refuses a
   * workflow ID that was used before (`child_workflow_id_unavailable`), so derive
   * it from something unique to the run, or leave it out.
   *
   * ```ts
   * const parcel = await ctx.child(shipParcel, { args: [`${orderId}-1`], workflowId: `${orderId}-parcel-1` });
   * const invoice = await ctx.child<[string], string>('billing.invoice', { args: [orderId], taskQueue: 'billing' });
   * ```
   */
  child<Args extends readonly unknown[], Result>(
    workflow: WorkflowDefinition<Args, Result> | string,
    ...[options = {}]: CallOptions<ChildWorkflowOptions, Args>
  ): DurablePromise<Result> {
    const workflowType = childWorkflowType(workflow, options);
    const run = core(this);
    return guarded(
      run,
      () => run.createChild(scopeOf.get(this) as ScopeState, null, workflowType, options),
      () => run.inert(),
    ) as DurablePromise<Result>;
  }

  /**
   * Calls an operation in the service catalog, usually of another namespace,
   * and resolves with its result, or rejects with a `ServiceOperationFailure`.
   * The target namespace runs its handler: it starts, signals, updates or
   * queries a workflow, or runs an activity.
   *
   * The operation's `deadline_policy` in the catalog bounds the call. Replay
   * returns the recorded outcome and never calls again. If the run is
   * cancelled meanwhile, the Server asks the workflow the call started to
   * cancel and the call rejects with a `CancelledError` once that workflow
   * has closed; the operation's `cancellation_policy` has to allow it.
   *
   * It can't be called in a cancellation scope, or as a member of `ctx.all`,
   * `ctx.race` and the like.
   */
  serviceOperation<Args extends readonly unknown[], Result>(
    operation: ServiceOperationReference<Args, Result>,
    ...[options = {}]: CallOptions<ServiceOperationOptions, Args>
  ): DurablePromise<Result> {
    const fields = serviceOperationFields('ctx.serviceOperation()', operation, options, 'completed');
    const run = core(this);
    return guarded(run, () => run.createServiceOperation(scopeOf.get(this) as ScopeState, fields), () => run.inert()) as DurablePromise<Result>;
  }

  /**
   * Calls an operation in the service catalog and resolves once the target
   * namespace has admitted the call and started its handler, with the call's
   * id. The call goes on by itself: its result or failure doesn't reach this
   * workflow. Rejects with a `ServiceOperationFailure` if the call is refused.
   */
  startServiceOperation<Args extends readonly unknown[], Result>(
    operation: ServiceOperationReference<Args, Result>,
    ...[options = {}]: CallOptions<ServiceOperationOptions, Args>
  ): DurablePromise<ServiceCall> {
    const fields = serviceOperationFields('ctx.startServiceOperation()', operation, options, 'accepted');
    const run = core(this);
    return guarded(run, () => run.createServiceOperation(scopeOf.get(this) as ScopeState, fields), () => run.inert()) as DurablePromise<ServiceCall>;
  }

  /**
   * Sets or deletes (with `null`) entries of the run's memo: plain values
   * shown in its description and not indexed. Keys are 1 to 64 letters,
   * digits or `_.:-`, and not a number. Recorded in order with the
   * workflow's other commands; replay sends nothing again.
   */
  upsertMemo(entries: Record<string, unknown>): void {
    const checked = namedValues('upsertMemo', entries);
    const run = core(this);
    guarded(run, () => run.upsert('memo', { type: 'upsert_memo', entries: checked }), () => undefined);
  }

  /**
   * Sets or clears (with `null`) the run's search attributes, which workflow
   * listing can filter on. Each name must be a search attribute registered in
   * the namespace. `types` optionally declares each attribute's type.
   *
   * ```ts
   * ctx.upsertSearchAttributes({ OrderTotal: 42.5 }, { OrderTotal: 'float' });
   * ```
   */
  upsertSearchAttributes(attributes: Record<string, unknown>, types?: Record<string, SearchAttributeType>): void {
    const checked = namedValues('upsertSearchAttributes', attributes);
    const command: Command = { type: 'upsert_search_attributes', attributes: checked };
    if (types !== undefined) {
      const declared = namedValues('upsertSearchAttributes types', types as Record<string, unknown>);
      for (const [name, type] of Object.entries(declared)) {
        if (!SEARCH_ATTRIBUTE_TYPES.has(String(type)) || !(name in checked)) {
          throw new TypeError(`upsertSearchAttributes() types names ${name} as ${String(type)}; types must name upserted attributes and one of ${[...SEARCH_ATTRIBUTE_TYPES].join(', ')}`);
        }
      }
      command['attribute_types'] = declared;
    }
    for (const [name, value] of Object.entries(checked)) {
      checked[name] = sendableAttribute(value, types?.[name]);
    }
    const run = core(this);
    guarded(run, () => run.upsert('search attributes', command), () => undefined);
  }

  /**
   * Appends items to one of the run's output streams, for example progress or
   * the tokens of a language model. The first append opens the stream. Clients
   * read it with `handle.workflowStream(name)`, also while the run goes on.
   *
   * The items are stored together with the workflow task's other commands, in
   * order, and replay doesn't append them again. When more than
   * `maxPendingItems` items (default 10,000) would wait for a reader, or the
   * stream has ended, the Server refuses the task's completion, and the task
   * is offered again. So a stream that nobody reads stops the workflow; a
   * client that reads it to its end lets it go on.
   */
  appendWorkflowStream(name: string, items: readonly WorkflowStreamItemInput[], options: WorkflowStreamAppendOptions = {}): void {
    const [stream_name, fields] = [streamName(name), streamAppendFields(options)];
    const wire = streamItems(items);
    for (let first = 0; first < wire.length; first += MAX_STREAM_ITEMS) {
      emitStream(this, { operation: 'append', stream_name, items: wire.slice(first, first + MAX_STREAM_ITEMS), ...fields }, 'an append');
    }
  }

  /** Ends one of the run's output streams normally. Its items can be read until the retention is over. */
  closeWorkflowStream(name: string, options: WorkflowStreamCloseOptions = {}): void {
    emitStream(this, { operation: 'close', stream_name: streamName(name), ...streamCloseFields(options) }, 'a close');
  }

  /** Ends one of the run's output streams with an error reason that readers see, at most 191 bytes. */
  failWorkflowStream(name: string, reason: string, options: WorkflowStreamCloseOptions = {}): void {
    emitStream(this, { operation: 'error', stream_name: streamName(name), ...streamCloseFields(options, reason) }, 'a failure');
  }

  /**
   * Runs `fn` once and records its result. Replay returns the recorded value
   * without calling `fn` again. `fn` must return its value synchronously. If it
   * throws, the call rejects with an {@link ApplicationFailure} that has the
   * error's message and, as its `type`, the error's name.
   *
   * ```ts
   * const quoteId = await ctx.sideEffect(() => crypto.randomUUID());
   * ```
   */
  sideEffect<T>(fn: () => T): DurablePromise<T> {
    if (typeof fn !== 'function') {
      throw new TypeError('ctx.sideEffect(fn) takes a function');
    }
    const run = core(this);
    return guarded(run, () => run.createSideEffect(fn), () => run.inert()) as DurablePromise<T>;
  }

  /**
   * The version of a code change. New runs record `maxSupported`; a run whose
   * history predates the change gets DEFAULT_VERSION (-1). The answer is
   * fixed for the run once known.
   */
  getVersion(changeId: string, minSupported: number, maxSupported: number): DurablePromise<number> {
    wireName('change', changeId);
    if (!Number.isSafeInteger(minSupported) || !Number.isSafeInteger(maxSupported) || minSupported < DEFAULT_VERSION || maxSupported < minSupported) {
      throw new TypeError('ctx.getVersion() takes whole numbers with DEFAULT_VERSION <= minSupported <= maxSupported');
    }
    const run = core(this);
    return guarded(run, () => run.getVersion(changeId, minSupported, maxSupported), () => run.inert()) as DurablePromise<number>;
  }

  /**
   * Whether this run takes the patched code path: true for new runs, false
   * for runs started before the patch.
   *
   * For a change id in the worker's `supportedPatchIds` the rollout on the
   * Server decides instead. The run takes the old branch until every live
   * workflow worker on the task queue declares the id and an operator
   * activates it, and keeps its first decision from then on.
   *
   * ```ts
   * const total = (await ctx.patched('pricing-v2')) ? await ctx.activity(priceV2, orderId) : await ctx.activity(priceV1, orderId);
   * ```
   */
  patched(changeId: string): DurablePromise<boolean> {
    wireName('change', changeId);
    const run = core(this);
    return guarded(
      run,
      () => run.derive(run.getVersion(changeId, DEFAULT_VERSION, 1, true), (version) => version === 1),
      () => run.inert(),
    ) as DurablePromise<boolean>;
  }

  /**
   * Keeps a patch's change point after the old branch is deleted.
   * Replace `patched(changeId)` with `deprecatePatch(changeId)` at the same
   * place, with the same id, once no open run took the old branch (check
   * version usage with a minimum version of 1). Runs that recorded the
   * marker still find a call that matches it, and a new run records version
   * 1, as `patched()` would. It returns no decision.
   */
  deprecatePatch(changeId: string): DurablePromise<void> {
    wireName('change', changeId);
    const run = core(this);
    return guarded(
      run,
      () => run.derive(run.getVersion(changeId, DEFAULT_VERSION, 1, true), () => undefined),
      () => run.inert(),
    ) as DurablePromise<void>;
  }

  /**
   * The time, the same on every replay. `Date.now()` isn't: a replay would see
   * another time and could take another branch.
   *
   * It is when the run started, and then when the latest result was recorded
   * that the workflow received: an activity's, a timer's, a child workflow's,
   * a service operation's or a timeout's. `ctx.waitForSignal()` moves it to
   * when the signal arrived, unless that was earlier. After a group it is the
   * latest member's time, and after a race the time it was decided. It doesn't
   * move while the code runs. After a condition it is when the condition became
   * true. A result that nobody has awaited yet, a signal's handler, a side
   * effect, a local activity and a cancellation leave it unchanged. To record
   * the time after one of those, use `ctx.sideEffect(() => Date.now())`.
   */
  now(): Date {
    return core(this).now();
  }

  /**
   * The schedule fire that started this run, or `null` when no schedule
   * started it. It is read from the run's recorded `ScheduleTriggered`
   * event, which a run that continued as new keeps, so it is the same on
   * every replay. Reading it sends nothing.
   */
  scheduleOrigin(): ScheduleOrigin | null {
    return core(this).scheduleOrigin();
  }

  /**
   * The run's inbound message stream `name` (1 to 128 letters, digits,
   * `.`, `_`, `:` or `-`), which producers append to with
   * `handle.appendMessage(name, messageId, ...args)`. Native orders the
   * messages, drops a repeated message id, and carries unconsumed messages
   * and the consumed position across continue-as-new.
   *
   * ```ts
   * for (const message of await ctx.messageStream('chat-turns').receive(5)) {
   *   transcript.push(message.args[0]);
   * }
   * ```
   */
  messageStream(name: string): MessageStream {
    if (typeof name !== 'string' || !MESSAGE_STREAM_NAME.test(name)) {
      throw new TypeError('a message stream name is 1 to 128 letters, digits, dots, underscores, colons or hyphens');
    }
    core(this);
    return new MessageStream(this, name);
  }

  /**
   * Reads the Server's history budget for the run: the event count, size,
   * fan-out and pressure when the current workflow task began. The first
   * time a call is reached it records the reading as a side effect, and
   * replay returns the recorded reading, so a loop that continues as new on
   * the Server's recommendation decides the same way on replay:
   *
   * ```ts
   * const budget = await ctx.historyBudget();
   * if (budget.continueAsNewRecommended) {
   *   await ctx.continueAsNew([state]);
   * }
   * ```
   *
   * Each call records its own reading. A recorded side effect that is not a
   * budget reading at this position is nondeterminism. Without the
   * Server's figures, as in offline replay that reaches a new reading, the
   * event count is the history the run received and the other figures are
   * `null`. The Go, PHP, Python and Rust SDKs record the same value.
   */
  historyBudget(): DurablePromise<HistoryBudget> {
    const run = core(this);
    return guarded(run, () => run.createHistoryBudget(), () => run.inert()) as DurablePromise<HistoryBudget>;
  }

  /**
   * Closes this run and starts a new run of the workflow with `args`. The
   * returned promise never settles; nothing after it runs.
   *
   * Await a step before it, for example `ctx.historyBudget()`. A run handles
   * the messages of its first task when the workflow gets to its first
   * `await`. If that is `ctx.continueAsNew()`, `args` are fixed already: what
   * a signal's handler changes isn't in them, and an update fails with
   * `UpdateNotHandled`, so that the caller can send it again.
   *
   * The next run doesn't get signals that this one received and didn't wait
   * for. Take them with {@link WorkflowContext.waitForSignal} or a handler
   * before, and pass on what they said in `args`.
   */
  continueAsNew(args: readonly unknown[] = [], options: ContinueAsNewOptions = {}): DurablePromise<never> {
    if (!Array.isArray(args)) {
      throw new TypeError('ctx.continueAsNew(args, options) takes the new run\'s arguments as an array');
    }
    const checked: ContinueAsNewOptions = {};
    if (options.workflowType !== undefined) {
      checked.workflowType = wireName('workflow', options.workflowType);
    }
    if (options.taskQueue !== undefined) {
      checked.taskQueue = wireName('task queue', options.taskQueue);
    }
    if (options.targetBuild !== undefined) {
      if (options.targetBuild !== 'inherited' && options.targetBuild !== 'promoted') {
        throw new TypeError("ctx.continueAsNew() targetBuild is 'inherited' or 'promoted'");
      }
      checked.targetBuild = options.targetBuild;
    }
    const run = core(this);
    return guarded(run, () => run.continueAsNew(args, checked), () => run.inert()) as DurablePromise<never>;
  }

  /**
   * The workflow id of the run this code executes. It is the same on every
   * replay, and a run that continued as new keeps it.
   */
  get workflowId(): string {
    return core(this).workflowId;
  }

  /**
   * The id of the run this code executes. It is the same on every replay; a
   * run started by continue-as-new has its own.
   */
  get runId(): string {
    return core(this).runId;
  }

  /**
   * A logger that writes only while the run executes code for the first
   * time, and drops records while it replays history. It writes to the
   * worker's `logger` (the run's `logger` option offline), adding
   * `workflowId`, `runId` and `workflowType` to every record. A task that
   * fails and is retried can write its records again.
   */
  get logger(): WorkflowLogger {
    const run = core(this);
    return Object.freeze({
      debug: (message: string, fields?: Record<string, unknown>) => run.log('debug', message, fields),
      info: (message: string, fields?: Record<string, unknown>) => run.log('info', message, fields),
      warn: (message: string, fields?: Record<string, unknown>) => run.log('warn', message, fields),
      error: (message: string, fields?: Record<string, unknown>) => run.log('error', message, fields),
    });
  }

  /**
   * A new {@link Saga}: register a compensation after each forward step
   * succeeds, and `compensate()` runs them in reverse order when a later
   * step fails. Compensations are ordinary durable calls made in the root
   * scope under a cancellation shield, so they run even when the run, or
   * the scope this context belongs to, was cancelled.
   *
   * ```ts
   * return await ctx.saga().run(async (saga) => {
   *   const reservationId = await ctx.activity(reserve, orderId);
   *   saga.addCompensation(release, reservationId);
   *   return await ctx.activity(ship, orderId);
   * });
   * ```
   */
  saga(): Saga {
    const run = core(this);
    return newSaga(new WorkflowContext(run, run.rootScope), (body) => run.shielded(body));
  }

  /**
   * Runs `body` with the run's cancellation held back, so that a cleanup can
   * finish, and resolves with its result. Use it to clean up around a
   * cancellation scope: when the run is cancelled while the workflow waits in
   * the scope, the wait receives the scope's cancellation, and the first call
   * after the scope would receive the run's own.
   *
   * ```ts
   * try {
   *   await ctx.cancellationScope((scope) => scope.activity(ship, orderId));
   * } catch (error) {
   *   if (error instanceof CancelledError) {
   *     await ctx.cancellationShield(() => ctx.activity(releaseStock, orderId));
   *   }
   *   throw error;
   * }
   * ```
   *
   * The run's cancellation arrives at the first wait after `body`, if it
   * hasn't yet. A scope opened while `body` runs isn't cancelled with the run
   * or the scope around the shield either; its own `cancel()` works as always.
   *
   * In a scope that is already cancelled, the calls of `body` go to the nearest
   * scope around it that isn't, or to the run, also when they are made through
   * the cancelled scope's context. If a scope is cancelled while a
   * shield in it runs, the steps made through the scope finish too, and the
   * cancellation arrives at the scope's first wait after the shield. That takes
   * Server 3.79.0. With an older one such a step is cancelled at once, so start
   * the steps with `ctx` there.
   *
   * Shields can be nested, and `ctx.saga()` compensates under one.
   */
  cancellationShield<T>(body: () => PromiseLike<T> | T): Promise<T> {
    if (typeof body !== 'function') {
      throw new TypeError('ctx.cancellationShield(body) takes a function');
    }
    return core(this).shielded(body);
  }

  /** Aborts when a cancellation of this context's scope is delivered. */
  get signal(): AbortSignal {
    return (scopeOf.get(this) as ScopeState).controller.signal;
  }
}

/**
 * A run's inbound message stream; see {@link WorkflowContext.messageStream}.
 * The PHP, Python and Rust SDKs receive the same streams.
 */
export class MessageStream {
  /** The stream's name. */
  readonly name: string;
  readonly #context: WorkflowContext;

  constructor(context: WorkflowContext, name: string) {
    this.#context = context;
    this.name = name;
  }

  /**
   * Waits for the stream's next message, then resolves with up to
   * `maxItems` (1 to 100, default 1) of the messages received so far, in
   * position order. Each message is returned once: the run's completion
   * reports the consumed position to Native, and replay consumes the same
   * messages at the same calls. While no message is held, it waits on a
   * condition (`message-stream:<name>:<position>`) that the next message
   * satisfies, and the completion reports the wait.
   *
   * Native applies one message per workflow task, so a batch holds the
   * messages applied while the workflow was busy elsewhere. A receive is
   * awaited on its own, as in the PHP, Python and Rust SDKs: it is not a
   * combinator member, and two receives awaited at once are refused like
   * any other ungrouped wait.
   */
  async receive(maxItems = 1): Promise<MessageStreamMessage[]> {
    if (!Number.isSafeInteger(maxItems) || maxItems < 1 || maxItems > MESSAGE_STREAM_MAX_BATCH) {
      throw new TypeError(`a message stream receive takes 1 to ${MESSAGE_STREAM_MAX_BATCH} messages`);
    }
    const run = core(this.#context);
    const name = this.name;
    const cursor = run.streamCursor(name);
    const key = `message-stream:${name}:${cursor}`;
    while (!run.streamPending(name)) {
      run.setStreamWait(name, cursor);
      let opened = false;
      try {
        const wait = this.#context.condition(key, () => opened && run.streamPending(name));
        opened = true;
        await wait;
      } catch (error) {
        run.setStreamWait(name, null);
        throw error;
      }
    }
    run.setStreamWait(name, null);
    return run.takeStreamBatch(name, maxItems);
  }

  /** Waits for the stream's next message and resolves with it. */
  async receiveOne(): Promise<MessageStreamMessage> {
    const [message] = await this.receive(1);
    return message as MessageStreamMessage;
  }
}

/** The context inside `ctx.cancellationScope()`. */
export class ScopeContext extends WorkflowContext {
  /**
   * Requests cancellation of this scope (`request_scope_cancellation`, the
   * next authored sequence). Workflow code observes it once the Server
   * accepts it and the SDK delivers it at the scope's current await.
   *
   * ```ts
   * scope.cancel('stopped by operator', { cleanupTimeoutSeconds: 300 });
   * ```
   */
  cancel(reason?: string, options: ScopeCancelOptions = {}): void {
    const run = core(this);
    guarded(
      run,
      () => run.requestCancellation(scopeOf.get(this) as ScopeState, reason, options),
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
 *
 * A second durable call is refused with `group_member_extra_call`, because the
 * Server admits a group's calls together. For a member of several steps, use a
 * child workflow.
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

  /** Schedules an activity as this branch's member. */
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

  /** Starts a durable timer of a whole number of seconds as this branch's member. */
  sleep(seconds: number): DurablePromise<void> {
    const slot = memberOf.get(this) as { combinator: CombinatorState; member: MemberState; scope: ScopeState };
    const run = core(this);
    return guarded(run, () => timerCall(run, slot.scope, slot, seconds), () => run.inert()) as DurablePromise<void>;
  }

  /** Starts a child workflow as this branch's member, which makes the group a child all-group. */
  child<Args extends readonly unknown[], Result>(
    workflow: WorkflowDefinition<Args, Result> | string,
    ...[options = {}]: CallOptions<ChildWorkflowOptions, Args>
  ): DurablePromise<Result> {
    const workflowType = childWorkflowType(workflow, options);
    const slot = memberOf.get(this) as { combinator: CombinatorState; member: MemberState; scope: ScopeState };
    const run = core(this);
    return guarded(run, () => run.createChild(slot.scope, slot, workflowType, options), () => run.inert()) as DurablePromise<Result>;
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
  #core: RunCore;
  /** Makes a run that reads the time as 0.7.0 did, until the first activation. */
  #withEarlierClock: (() => RunCore) | null;

  constructor(definition: WorkflowDefinition<readonly never[], unknown>, options: WorkflowRunOptions = {}) {
    // Any typed definition is accepted, as Worker's `workflows` option does.
    const core = (earlierClock: boolean): RunCore => new RunCore(definition as unknown as WorkflowDefinition<readonly unknown[], unknown>, options, earlierClock);
    this.#core = core(false);
    this.#withEarlierClock = () => core(true);
  }

  /**
   * Processes one workflow task. `history` is the run's history from its
   * first event; events the run has already seen are skipped. `routes` are
   * the task's synchronous routes; they default to `options.routes`.
   * `turns` are the run's logical turns, when Native tracks them; staged
   * patches are decided from them. It rejects with an
   * {@link UnsupportedWorkflowPatchError}, before any workflow code runs,
   * when history records a staged patch `options.stagedPatchIds` lacks.
   */
  async activate(history: readonly HistoryEvent[], task?: TaskStart, routes?: WorkflowTaskRoutes, turns?: WorkflowTurns): Promise<ActivationResult> {
    const withEarlierClock = this.#withEarlierClock;
    this.#withEarlierClock = null;
    const result = await this.#core.activate(history, task, routes, turns);
    if (result.outcome !== 'nondeterminism' || withEarlierClock === null || !this.#core.clocksDiffer) {
      return result;
    }
    // A run of 0.7.0 may have gone another way because of the time that it read.
    this.#core.dispose();
    const core = this.#core;
    this.#core = withEarlierClock();
    const earlier = await this.#core.activate(history, task, routes, turns);
    if (earlier.outcome === 'nondeterminism') {
      this.#core.dispose();
      this.#core = core;
      return result;
    }
    return earlier;
  }

  /**
   * Runs a query handler against the state the last activation replayed.
   * `found` is false when the workflow set no handler for the name.
   */
  query(name: string, args: readonly unknown[] = []): {
    /** No handler is set for the name. */
    found: false;
  } | {
    /** A handler answered. */
    found: true;
    /** The handler's answer. */
    value: unknown;
  } {
    return this.#core.query(name, args);
  }

  /**
   * Runs the update validator the workflow set for `name`, as an update
   * validation task does after replaying the run's history.
   */
  validateUpdate(name: string, args: readonly unknown[] = []): UpdateValidation {
    return this.#core.validateUpdate(name, args);
  }

  /**
   * The message stream cursors and waits the run's next workflow task
   * completion reports (`message_stream_cursors`, `message_stream_waits`),
   * after the last activation.
   */
  messageStreamProgress(): MessageStreamProgress {
    return this.#core.messageStreamProgress();
  }

  /** Releases the run. Pending durable promises are dropped without running workflow code. */
  dispose(): void {
    this.#core.dispose();
  }

  /** Whether the run has been disposed. */
  get disposed(): boolean {
    return this.#core.disposed;
  }

  /**
   * The types of the events that replay passed over, because this SDK doesn't
   * know them and they name no step of the workflow.
   */
  get passedOver(): ReadonlySet<string> {
    return this.#core.passedOver;
  }

  /** The recorded steps whose arguments couldn't be read, so that `onChangedArguments` didn't see them. Each says why. */
  get notCompared(): readonly string[] {
    return this.#core.notCompared;
  }

  /** Whether history has recorded the run's completion, failure or continue-as-new. */
  get closed(): boolean {
    return this.#core.closed;
  }
}

/** Options for {@link replay}. */
export interface ReplayOptions extends WorkflowRunOptions {
  /**
   * The run's logical turns, `workflow_task_turns` of its history export
   * (`schema_version=3`), for a run whose workers declare staged patches. They place an outcome that
   * was recorded while a workflow task ran after what that task applied.
   */
  turns?: readonly WorkflowTaskTurn[];
  /**
   * Activity types and signal names whose arguments may differ from the
   * recorded ones. Every other difference is a nondeterminism.
   */
  acceptChangedArguments?: readonly string[];
}

/** What {@link replay} found. */
export type ReplayResult = ActivationResult & {
  /**
   * The recorded steps whose arguments couldn't be compared with the ones that
   * the code gives them now, each with the reason. Their payloads may be
   * encrypted, or stored outside the history.
   */
  readonly notCompared: readonly string[];
};

/**
 * A run's history export: the parsed JSON file that
 * `dw workflow:history-export` writes, or the answer of the Server's
 * `history/export` route. {@link replay} reads only these fields.
 */
export interface HistoryExport {
  /** The run's events, whose type is in `type`. */
  history_events: readonly unknown[];
  /** False for a run that is open, or whose details the Server has deleted. */
  history_complete?: boolean;
  /** The run: `started_at` is when it started; `details_state` is `pruned` once the Server has deleted the details. */
  workflow?: unknown;
  /** The run's input, in `arguments`. */
  payloads?: unknown;
  /** The run's logical turns, in an export with `schema_version=3`. */
  workflow_task_turns?: unknown;
}

/** The parts of a recorded run that a replay needs. */
interface RecordedRun {
  events: readonly HistoryEvent[];
  /** The recorded input, undecoded; undefined when the history doesn't say. */
  input?: unknown;
  /** The run started, and nothing says with which input: a parent, a schedule or the run before started it. */
  inputUnknown?: boolean;
  startedAt?: unknown;
  turns?: unknown;
}

const record = (value: unknown): Record<string, unknown> => (value !== null && typeof value === 'object' ? (value as Record<string, unknown>) : {});

function recordedRun(history: readonly HistoryEvent[] | HistoryExport): RecordedRun {
  if ('history_events' in history) {
    // `history_complete` is also false while the run is open.
    if (history.history_complete === false && record(history.workflow)['details_state'] === 'pruned') {
      throw new TypeError('replay() needs a whole history, and the Server has already deleted the details of this run');
    }
    const { data } = record(record(history.payloads)['arguments']);
    return {
      events: history.history_events.map((event) => ({ ...record(event), event_type: record(event)['event_type'] ?? record(event)['type'] }) as unknown as HistoryEvent),
      startedAt: record(history.workflow)['started_at'],
      turns: history.workflow_task_turns,
      ...(data === undefined || data === null ? { inputUnknown: true } : { input: typeof data === 'string' ? { codec: record(history.payloads)['codec'], blob: data } : data }),
    };
  }
  const started = history.find((event) => event.event_type === 'WorkflowStarted');
  if (started === undefined) {
    return { events: history };
  }
  // A client's start records the input and the time.
  const { type, payload, accepted_at: startedAt } = record(started.payload['command']);
  return type === 'start' ? { events: history, startedAt, input: payload ?? null } : { events: history, input: started.payload['arguments'], inputUnknown: started.payload['arguments'] === undefined };
}

/**
 * Whether the function has a parameter after the context. `length` doesn't
 * count one with a default value or a rest parameter, so the source is read.
 */
function takesInput(run: (...args: never[]) => unknown): boolean {
  if (run.length > 1) {
    return true;
  }
  const source = Function.prototype.toString.call(run);
  if (/^(?:async\s+)?[\w$]+\s*=>/.test(source)) {
    return false;
  }
  let depth = 0;
  for (let index = source.indexOf('('); index >= 0 && index < source.length; index++) {
    const character = source[index] as string;
    if ('([{'.includes(character)) {
      depth++;
    } else if (')]}'.includes(character) && --depth === 0) {
      return false;
    } else if (depth === 1 && (character === ',' || source.startsWith('...', index))) {
      return character !== ',' || !/^,\s*\)/.test(source.slice(index));
    }
  }
  return false;
}

/** `options` with what they lack and the history has. */
function withRecorded(run: RecordedRun, options: ReplayOptions): ReplayOptions {
  const complete = { ...options };
  if (options.startedAt === undefined && typeof run.startedAt === 'string') {
    complete.startedAt = run.startedAt;
  }
  if (options.turns === undefined && Array.isArray(run.turns)) {
    complete.turns = run.turns as readonly WorkflowTaskTurn[];
  }
  if (options.input === undefined && run.input !== undefined) {
    try {
      const decoded = run.input === null ? [] : options.decodePayload === undefined ? decodeArguments(run.input) : options.decodePayload(run.input);
      complete.input = Array.isArray(decoded) ? decoded : [decoded];
    } catch (error) {
      // It may be encrypted, or stored outside the history.
      throw new TypeError('replay() cannot read the input that the history records; pass it as the option `input`', { cause: error });
    }
  }
  return complete;
}

/**
 * Replays a complete history offline and disposes the run.
 *
 * ```ts
 * const result = await replay(fulfil, await handle.history());
 * if (result.outcome === 'nondeterminism') {
 *   throw new Error(result.nondeterminism.message);
 * }
 * ```
 *
 * It also takes an export of the run, as `dw workflow:history-export` writes it:
 *
 * ```ts
 * await replay(fulfil, JSON.parse(await readFile('replay/order-7.json', 'utf8')));
 * ```
 *
 * The outcome is `completed`, `failed` or `open` when the code still fits the
 * history, and `nondeterminism` when it doesn't. That includes an activity, a
 * local activity or a signal to another workflow that gets other arguments than
 * the recorded ones, as after a renamed input field. If you changed them on
 * purpose, name the activity or the signal in `acceptChangedArguments`.
 * The input and the start time
 * come from the export, or from the events if a client started the run. The
 * events of a child, a scheduled run or a run that continued another one lack
 * both. So replay the export of such a run, or give `input` and `startedAt`.
 *
 * Recorded payloads are decoded. Give `decodePayload` only if your payloads
 * are encrypted, or if the worker sets `longs`: then pass
 * `(payload) => fromEnvelope(payload, { longs: 'bigint' })`. A payload that can't be decoded rejects with an error that
 * says so.
 *
 * With `options.stagedPatchIds`, a staged patch follows its recorded
 * decision, or the old branch where history records none, and a recorded
 * staged patch the list lacks rejects with an
 * {@link UnsupportedWorkflowPatchError}.
 */
export async function replay(
  definition: WorkflowDefinition<readonly never[], unknown>,
  history: readonly HistoryEvent[] | HistoryExport,
  options: ReplayOptions = {},
): Promise<ReplayResult> {
  const recorded = recordedRun(history);
  if (recorded.inputUnknown === true && options.input === undefined && takesInput(definition.run)) {
    // Without it, the code would run with other arguments, and look changed.
    throw new TypeError("this history doesn't record the run's input; pass it as the option `input`. An export of the run usually has it");
  }
  const { turns, acceptChangedArguments = [], ...complete } = withRecorded(recorded, options);
  const run = new WorkflowRun(definition, {
    // A history written by hand may hold plain values. An external or foreign payload is refused, not passed on as it is.
    decodePayload: (payload) => (typeof (payload as Record<string, unknown> | null)?.['codec'] === 'string' ? fromEnvelope(payload) : snapshot(payload)),
    onChangedArguments: (change) =>
      acceptChangedArguments.includes(change.name)
        ? null
        : `the arguments of ${changedStep(change)} differ from the recorded ones (recorded -> now):\n${changedValues(change)}\nA renamed input field that is read as undefined looks like this. If you changed the arguments on purpose, accept it: replay(workflow, history, { acceptChangedArguments: [${JSON.stringify(change.name)}] })`,
    ...complete,
  });
  try {
    if (options.stagedPatchIds !== undefined) {
      refuseUndeclaredPatches(recorded.events, new Set(options.stagedPatchIds));
    }
    const result = await run.activate(recorded.events, { readOnly: turns !== undefined }, undefined, turns === undefined ? undefined : { turns });
    return { ...result, notCompared: [...run.notCompared] };
  } finally {
    run.dispose();
  }
}
