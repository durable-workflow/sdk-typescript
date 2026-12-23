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
import { type ActivityFailureCause, ApplicationFailure, classifyFailure } from '../failure.ts';
import { phpTrim } from '../php-trim.ts';
import { decodeArguments, fromEnvelope } from '../transport/payload.ts';
import { type ChangedArguments, changedStep, changedValues, compareArguments } from './argument-comparison.ts';
import { instant, later, outcomeInstant } from './clock.ts';
import { abandon, type CallSite, callSite, consumed, DurablePromise, inspect, lineOf, listen, misuse, onText, passedSince, settle, watch } from './durable-promise.ts';
import {
  ActivityFailure,
  CancelledError,
  ChildWorkflowFailure,
  HistoryPayloadError,
  NondeterminismError,
  type Refusal,
  ServiceOperationFailure,
  WorkflowShapeError,
} from './errors.ts';
import {
  admittedSelectionPairs,
  type Command,
  type DeliverScopeStep,
  FRAME_FIELDS,
  groupPrefix,
  type HistoryBudgetFigures,
  type HistoryEvent,
  INFORMATION_EVENTS,
  isRecordEvent,
  type LocalActivityReport,
  NON_BLOCKING_COMMANDS,
  observableEvents,
  passesOver,
  resumesAtAdmission,
  START_PREFIX_EVENTS,
  selectionKind,
  type ServerCapabilities,
  type Step,
  type TaskClaim,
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
import { checkStagedPatchIds, refuseUndeclaredPatches, TurnCursor, turnListProblem, type WorkflowTaskTurn, type WorkflowTurns } from './turns.ts';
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

/**
 * The start-to-close timeout of a local activity that sets no start-to-close,
 * schedule-to-close or heartbeat timeout, as the Go and Rust SDKs default it.
 */
const DEFAULT_LOCAL_START_TO_CLOSE_SECONDS = 3600;
/** Native's limits on a `record_local_activity` report. */
const MAX_LOCAL_ATTEMPTS = 100;
const MAX_LOCAL_BACKOFF_SECONDS = 86_400;

type OpKind = 'activity' | 'timer' | 'signal' | 'condition' | 'child' | 'service';

/** The version `getVersion` returns for a change made before the marker existed. */
export const DEFAULT_VERSION = -1;

const RECORDED_EVENT: Record<OpKind, string> = {
  activity: 'ActivityScheduled',
  timer: 'TimerScheduled',
  signal: 'SignalWaitOpened',
  condition: 'ConditionWaitOpened',
  child: 'ChildWorkflowScheduled',
  service: 'ServiceCallStarted',
};

const COMMAND_TYPE: Record<OpKind, string> = {
  activity: 'schedule_activity',
  timer: 'start_timer',
  signal: 'open_signal_wait',
  condition: 'open_condition_wait',
  child: 'start_child_workflow',
  service: 'start_service_operation',
};

const IDENTITY_FIELD: Record<OpKind, string> = {
  activity: 'activity_execution_id',
  timer: 'timer_id',
  signal: 'signal_wait_id',
  condition: 'condition_wait_id',
  child: 'child_workflow_instance_id',
  service: 'service_call_id',
};
const CALL_KIND: Record<OpKind, string> = {
  activity: 'activity',
  timer: 'timer',
  signal: 'signal',
  condition: 'condition',
  child: 'child',
  service: 'service_operation',
};

/** The scope member kind of each operation, as `cancellation_scopes.member_kinds` names it. */
const MEMBER_KIND: Record<OpKind, string> = {
  activity: 'activity',
  timer: 'timer',
  signal: 'signal_wait',
  condition: 'condition_wait',
  child: 'child_workflow',
  service: 'service_operation',
};

/** A Server whose capability has no `delivery_call_kinds` delivers at every kind except `selection_handle`. */
/** The fences a run delivery records before `CooperativeCancellationDelivered`. */
const RUN_DELIVERY_FENCES: ReadonlySet<string> = new Set(['ActivityCancelled', 'TimerCancelled', 'SignalWaitCancelled', 'ConditionWaitCancelled']);

const DEFAULT_DELIVERY_CALL_KINDS: readonly string[] = ['activity', 'local_activity', 'timer', 'condition', 'signal', 'child', 'parallel'];

/** Commands a scope-prefix checkpoint cannot carry: they close the turn or report an outcome. */
const NOT_CHECKPOINTABLE: ReadonlySet<string> = new Set([
  'open_signal_wait',
  'open_condition_wait',
  'record_local_activity',
  'complete_workflow',
  'fail_workflow',
  'continue_as_new',
  'cancel_selection_operation',
  'signal_external_workflow',
  'start_service_operation',
  'request_scope_cancellation',
  'complete_update',
  'fail_update',
  'resolve_condition_wait',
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
  /** Whether `shieldParent` comes from a cancellation shield around the call, not from its options. */
  shieldedByBody: boolean;
  /** Its place in the order in which this run opened scopes and began shields. */
  openedAt: number;
  /** Whether the request for its cancellation is among the steps so far. `cancel()` sets `requested` before the steps called earlier are sent. */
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
  /** For a condition wait: the logical wait this opening belongs to. */
  condition: ConditionState | null;
  /** A condition wait reopened after a false wake; its timeout is the remaining time. */
  reopen: boolean;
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
}

interface ConditionState {
  readonly promise: DurablePromise<unknown>;
  readonly key: string;
  readonly predicate: () => boolean;
  readonly options: ConditionOptions;
  readonly scope: ScopeState;
  readonly fields: Record<string, unknown>;
  readonly label: string;
  readonly timeout: number | null;
  /** When the wait times out (ms since the epoch), from its timeout timer's `fire_at`. */
  deadline: number | null;
  /** When its timeout timer fired, once it has. */
  firedAt: number | null;
  /** Whether its first opening fixed the time it ends, whatever opens it again. */
  fixedDeadline: boolean;
  /** The opening history has not closed yet. */
  current: OpState | null;
  /** The first opening, whose frame a combinator member's reopenings repeat. */
  origin: OpState | null;
  /** The next opening, if history records it before the check that needs it. See `#reopenAsRecorded`. */
  reopened: OpState | null;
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
}

interface MemberState {
  readonly index: number;
  readonly key: string | null;
  op: OpState | null;
  /** Settled before it was sent, so it sends nothing: a wait that already held, or a call that was not started. */
  held: boolean;
  /** The kind of a wait that already held. */
  heldKind: HeldWait['kind'];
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
   * A signal decided this race, but the Server doesn't know: SDK 0.5.6 and
   * earlier sent a decided race all the same, and the Server may give a signal
   * to an earlier wait that lost. So the winner that it records when another
   * member ends doesn't count, and it refuses to cancel a loser.
   */
  decidedUnsent: boolean;
  /** The run's counters before the members were numbered. */
  before: { authored: number; live: number | null } | null;
  /** The first sequence of the members sent, and how many sequences they take. A held condition takes none. */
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
  | { type: 'request-cancel'; scope: ScopeState }
  | { type: 'cancel-selection'; combinator: CombinatorState; member: MemberState }
  | { type: 'condition-check'; condition: ConditionState; at: number | null; timedOut: boolean; open: OpState | null }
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
  | { type: 'version'; promise: DurablePromise<unknown>; changeId: string; min: number; max: number; staged: boolean }
  | {
      type: 'update';
      updateId: string;
      name: string;
      outcome: UpdateOutcome;
      /** `live` for a claimed update; otherwise replay of a recorded application or failure. */
      mode: 'live' | 'applied' | 'failed';
      recordedSequence: number | null;
    }
  | { type: 'continue'; command: Command }
  | { type: 'complete'; result: unknown }
  | { type: 'fail'; error: unknown };

interface OutboxEntry {
  readonly step: Step;
  /** The task that sends the step. Non-blocking steps a task cannot send alone move to the next task. */
  activation: number;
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

type Waitable = { readonly promise: DurablePromise<unknown>; readonly label: string };

/** Schedules a callback on a later macrotask, after every pending microtask. */
export type MacrotaskScheduler = (callback: () => void) => void;

/** The outermost `ctx.all()` around a condition wait, or null outside one or in a race. The Server closes its conditions together. */
function allGroupOf(op: OpState): unknown {
  const path = op.frame?.['parallel_group_path'];
  const groups = Array.isArray(path) ? (path as Record<string, unknown>[]) : [];
  return groups.length === 0 || groups.some((group) => 'selection_member_key' in group) ? null : groups[0]?.['parallel_group_id'];
}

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
  /**
   * The Server's capabilities, as worker registration or discovery returned
   * them. {@link replay} assumes all of them without this option.
   */
  capabilities?: ServerCapabilities;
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
  /**
   * Whether new condition waits follow the rule that `ctx.now()` moves on when
   * a signal or an update makes them true. Recorded waits keep their own rule.
   *
   * @internal
   */
  conditionsMoveClock?: boolean;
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
   * What happens to the child when the parent closes: `abandon` (default),
   * `request_cancel`, `request_cancellation` (cooperative) or `terminate`.
   */
  parentClosePolicy?: 'abandon' | 'request_cancel' | 'request_cancellation' | 'terminate';
  /**
   * What a cancellation of the child's scope does to it: `abandon` (the
   * Server's default) leaves it running, `try_cancel` requests its
   * cooperative cancellation, and `wait_cancellation_completed` also holds
   * the scope's delivery until the child closes.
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
   * outcome. Needs the Server's `child_workflow_retry_policy` capability.
   */
  retryPolicy?: ActivityRetryPolicy;
  /**
   * Reserves the last part of the child's execution or run timeout, in
   * whole seconds (1 to 86,400), for its own timeout cleanup: at the work
   * deadline the child's workflow code receives a {@link CancelledError}
   * with `cancellationCause: 'timeout'` and may clean up before the hard
   * deadline. Needs `executionTimeoutSeconds` or `runTimeoutSeconds`, each
   * longer than the allowance, and the Server's `timeout_cleanup`
   * capability; a worker on the child's queue must advertise it too.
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
   * promoted build. Needs the `continue_as_new_target_build` capability,
   * which the worker negotiates at registration (protocol 1.21). When the
   * queue has no promoted build, the Server refuses the completion and the
   * worker fails the task, so it is retried later.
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
  const closedReason = eventType === 'ChildRunCancelled' ? 'cancelled' : eventType === 'ChildRunTerminated' ? 'terminated' : 'failed';
  const message =
    text(payload['message']) ?? text(source['message']) ?? `child workflow ${workflowType} ${closedReason === 'failed' ? 'failed' : `was ${closedReason}`}`;
  return new ChildWorkflowFailure(message, workflowType, {
    failureType: text(payload['exception_type']) ?? text(source['type']) ?? null,
    nonRetryable: payload['non_retryable'] === true || source['non_retryable'] === true,
    closedReason,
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

/** Outcomes a workflow-task completion records, besides the steps it sends. */
const TASK_OUTCOME_EVENTS: ReadonlySet<string> = new Set(['SignalApplied', 'UpdateApplied', 'UpdateCompleted', 'ConditionWaitSatisfied']);

/** Whether the event records what a task's completion applied: a signal, an update or a satisfied condition. */
function isApplication(event: HistoryEvent): boolean {
  return TASK_OUTCOME_EVENTS.has(event.event_type) || event.event_type === 'MessageCursorAdvanced';
}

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

const FULFILLING_OUTCOMES: ReadonlySet<string> = new Set(['ActivityCompleted', 'TimerFired', 'ChildRunCompleted']);

function isOutsideOutcome(event: HistoryEvent): boolean {
  return OUTSIDE_OUTCOMES.has(event.event_type) && !writtenByTask(event);
}

/** What became of a pending cancellation; `recorded` when the delivery is now in history and is replayed from there. */
type Delivery = 'none' | 'delivered' | 'recorded' | 'waiting' | 'released';

/**
 * The run lacks an outcome that history records before a cancellation the run
 * delivered, and its code looks at that outcome now. The task replays cold.
 */
export class OutdatedRunError extends Error {
  constructor() {
    super('an operation finished while its cancellation was delivered; the run has to replay it');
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
  return isRecordEvent(event) || TASK_OUTCOME_EVENTS.has(event.event_type) || isLocalRecord(event.payload ?? {});
}

/** The group ID of the race that `event` records the first step of, or null. */
function raceOpenedBy(event: HistoryEvent): string | null {
  const { sequence, parallel_group_path: path, parallel_group_id: own } = event.payload;
  const id = Array.isArray(path) ? record(path[0])['parallel_group_id'] : own;
  return typeof id === 'string' && id.startsWith(`select-calls:${String(sequence)}:`) ? id : null;
}

/** What the marker of a released wait begins with; its sequence follows. */
const RELEASED_WAIT = 'durable-workflow:signal-wait:';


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
  const policy: Record<string, unknown> = { max_attempts: attempts };
  if (retry.backoffSeconds !== undefined) {
    policy['backoff_seconds'] = [...retry.backoffSeconds];
  }
  if (retry.nonRetryableErrorTypes !== undefined) {
    policy['non_retryable_error_types'] = [...retry.nonRetryableErrorTypes];
  }
  return { policy };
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
  readonly #pairs: ReadonlySet<string>;
  readonly #scheduler: MacrotaskScheduler;
  #definition: WorkflowDefinition<readonly unknown[], unknown> | null;
  #history: HistoryEvent[] = [];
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
  #claim: TaskClaim | null = null;
  /** The routes of the task being processed, or the run's default routes. */
  #routes: WorkflowTaskRoutes | undefined;
  /** The task's claim was applied; a delivery after it would be recorded out of order, so it waits for the next task. */
  #claimApplied = false;
  /** The task reached its claim, which no earlier task applied; code from here on runs for the first time. */
  #atClaim = false;
  /** The task ends without steps: a delivery waits for history, or Native released the task. */
  #halt: 'waiting' | 'released' | null = null;
  /** The run's cooperative cancellation request, from CooperativeCancellationRequested. */
  #runRequest: { requestId: string; reason: string | null; delivered: boolean; cause: 'cancellation' | 'timeout'; rootTimeout: boolean } | null = null;
  /** The interruption a root timeout-cleanup delivery gave workflow code; `fail_workflow` marks it when it escapes unchanged. */
  #timeoutInterruption: CancelledError | null = null;
  #appliedSignals = new Set<string>();
  #handledUpdates = new Set<string>();
  #signalBuffer = new Map<string, unknown[][]>();
  /** When each signal arrived, by its arguments. */
  readonly #signalTimes = new WeakMap<unknown[], number>();
  /** When the signal or update that was applied last had arrived. */
  #messageAt: number | null = null;
  /** Signals a wait took ahead of their application, by signal id, and whether the run has reached that application. */
  #takenAhead = new Map<string, 'taken' | 'applied'>();
  /** A wait or a race was decided ahead and recorded nothing, and no step was sent since. */
  #decidedAhead = false;
  /** Sequences of the waits that {@link #releaseStuckWait} gave a signal, and that the Server still has open. */
  #releasedWaits = new Set<number>();
  /** Received, unconsumed message stream messages by stream, in position order. */
  #streamMessages = new Map<string, MessageStreamMessage[]>();
  /** The highest consumed (or checkpointed) position of each stream. */
  #streamCursors = new Map<string, number>();
  /** The position each waiting `receive` waits after. */
  #streamWaits = new Map<string, number>();
  /** Buffered signals by the wait identity Native gave them, for a wait that takes one when it opens. */
  #bufferedByWait = new Map<string, { name: string; args: unknown[] }>();
  #signalHandlers = new Map<string, HandlerFunction>();
  #queryHandlers = new Map<string, HandlerFunction>();
  #updateHandlers = new Map<string, HandlerFunction>();
  #updateValidators = new Map<string, HandlerFunction>();
  #messageWaits = new Set<OpState>();
  /** The condition waits that the Server has open, by sequence. A wait that lost a race stays open there. */
  readonly #openConditions = new Map<number, OpState>();
  /** Waits that settled as they were created and sent nothing: a condition that already held, or a wait that took a signal applied earlier. */
  #heldWaits = new WeakMap<DurablePromise<unknown>, HeldWait>();
  /** Calls made in a scope that was already cancelled: rejected at once, never sent. */
  #notStarted = new WeakSet<DurablePromise<unknown>>();
  /** Each all-group by its handle, so a race can take a child group as a member. */
  #groupsByHandle = new WeakMap<DurablePromise<unknown>, CombinatorState>();
  /** Whether this task leaves the run's cancellation to the next one, after the steps that come before it. */
  #deliveryHeld = false;
  #conditionOrdinal = 0;
  #versions = new Map<string, { promise: DurablePromise<unknown>; staged: boolean }>();
  /** The staged patches this code supports. */
  readonly #stagedPatches: ReadonlySet<string>;
  /** The run's logical turns for the task being processed, when Native tracks them. */
  #turns: WorkflowTurns | undefined;
  readonly #turnCursor = new TurnCursor();
  /** The recorded applications applied before the history cursor reached them. */
  readonly #appliedAhead = new Set<number>();
  /** Local activities by sequence, until history's terminal event for them is applied. */
  /** Local activities that this task called and hasn't run yet. */
  #dueLocals: DueLocal[] = [];
  #locals = new Map<number, { promise: DurablePromise<unknown>; activityType: string; label: string; acknowledged: boolean }>();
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
  readonly #shields = new Set<number>();
  /** How many calls in a row ended at once because their scope was already cancelled. */
  #notStartedSteps = 0;
  /** Steps that start with a scope which can't open in this task, because it requests another scope's cancellation first, or because it is a query's replay. */
  #heldSlots: Slot[] = [];
  #opened = 0;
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
    this.#shields.add(shield);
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
      if (![...this.#shields].some((shield) => shield > from)) {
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
    claim?: TaskClaim,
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
    if (turns === undefined) {
      // With its turns, a run applies a claim where its turn did instead.
      this.#checkClaimOrder(events);
    }
    this.#ingest(events);
    this.#activation++;
    this.#claim = claim ?? null;
    this.#claimApplied = false;
    this.#dueLocals = [];
    this.#deliveryHeld = false;
    this.#atClaim = false;
    this.#routes = routes ?? this.#options.routes;
    this.#halt = null;
    this.#live = null;
    // Replies an earlier task sent are confirmed by events that are not matched.
    this.#outbox = this.#outbox.filter((entry) => entry.auto !== true && entry.unrecorded?.() !== true);
    this.#active = true;
    try {
      await this.#runTask();
      this.#holdRace();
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
    if (!this.#started) {
      this.#started = true;
      this.#cursor = this.#startIndex + 1;
      this.#start();
      await this.#settleTurn();
    } else if (this.#heldSlots.length > 0) {
      // Before anything that history gained since: a replay opens the scope at this point too.
      this.#slots = [...this.#heldSlots, ...this.#slots];
      this.#heldSlots = [];
      await this.#settleTurn();
    }
    for (;;) {
      if (this.#dueLocals.length > 0 && !this.#poisoned() && (this.#heldSlots.length > 0 || !this.#aheadOfLocals())) {
        this.#enterTurnOf(undefined);
        if (!(await this.#runDueLocal())) {
          break;
        }
        await this.#settleTurn();
        continue;
      }
      if (this.#heldSlots.length > 0) {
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
      if (step === 'next' && (this.#outbox.length === 0 || this.#cancellationAhead())) {
        const next = this.#history[this.#cursor];
        const recorded = this.#deliveryBefore(next) ?? next;
        step = this.#deliveryStep(await (this.#deliverOvertaken(next) ?? this.#deliverCancellation(recorded)));
        if (step === 'settle') {
          this.#enterTurnOf(recorded);
        }
        if (step === 'again') {
          continue;
        }
      }
      if (step === 'next') {
        step = this.#historyStep();
      }
      if (step === 'stop') {
        break;
      }
      if (step === 'apply') {
        let event = this.#history[this.#cursor] as HistoryEvent;
        const ahead = this.#applicationAhead(event);
        if (ahead === 'claim') {
          this.#applyPendingClaim();
          await this.#settleTurn();
          continue;
        }
        if (ahead !== null) {
          this.#appliedAhead.add(ahead.sequence);
          event = ahead;
        } else {
          this.#cursor++;
          if (this.#appliedAhead.has(event.sequence) || this.#unseenByReader(event)) {
            continue;
          }
        }
        await this.#chaosHops();
        this.#enterTurnOf(event);
        this.#apply(event);
      }
      await this.#settleTurn();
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
    if (writtenByTask(cause) || isApplication(cause)) {
      this.#turnCursor.enterWriterOf(event.sequence);
    } else {
      this.#turnCursor.enterAfter(event.sequence);
    }
  }

  /**
   * What a turn applied before `event`, an outcome recorded while the turn
   * held its lease: the claim this task still has to apply, or the recorded
   * application of the turn's claim, which history lists after the outcome.
   * Null for any other event, and for a run without turns.
   */
  #applicationAhead(event: HistoryEvent): HistoryEvent | 'claim' | null {
    if (this.#turns === undefined || writtenByTask(event) || !WAKE_EVENTS.has(event.event_type)) {
      return null;
    }
    const end = this.#turnCursor.leaseEnd(event.sequence);
    if (end === null) {
      return null;
    }
    for (let index = this.#cursor + 1; index < this.#history.length; index++) {
      const later = this.#history[index] as HistoryEvent;
      if (later.sequence > end) {
        break;
      }
      if (isApplication(later) && !this.#appliedAhead.has(later.sequence)) {
        return later;
      }
    }
    return end === Number.POSITIVE_INFINITY && this.#claim !== null ? 'claim' : null;
  }

  /** Applies the claim this task was leased for, once. Returns whether anything changed. */
  #applyPendingClaim(): boolean {
    const pending = this.#claim;
    this.#claim = null;
    if (pending === null) {
      return false;
    }
    // No earlier task applied the claim: from here on code runs for the first time.
    this.#atClaim = true;
    this.#enterTurnOf(undefined);
    this.#claimApplied = this.#applyClaim(pending);
    return this.#claimApplied;
  }

  /**
   * Whether a read-only replay leaves `event` out: an outcome recorded after
   * the last committed turn. Applying it would run code, and decide patches, that the
   * run's next turn may run differently.
   */
  #unseenByReader(event: HistoryEvent): boolean {
    return (
      this.#turns?.readOnly === true &&
      (WAKE_EVENTS.has(event.event_type) || event.event_type.startsWith('Timer')) &&
      !writtenByTask(event) &&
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
   * The next history step: apply the event at the cursor, settle after the
   * claim is applied at the end of history, or stop.
   */
  #historyStep(): 'stop' | 'settle' | 'apply' {
    if (this.#poisoned() || this.#cursor >= this.#history.length) {
      return !this.#poisoned() && (this.#applyPendingClaim() || this.#dueLocals.length > 0 || this.#releaseStuckWait()) ? 'settle' : 'stop';
    }
    const event = this.#history[this.#cursor] as HistoryEvent;
    if (this.#isRecord(event)) {
      if (this.#replayRelease(event)) {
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
            'signal_external_workflow',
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
            'local_activities',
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
    this.#definition = null;
    this.#signalBuffer.clear();
    this.#bufferedByWait.clear();
    this.#signalHandlers.clear();
    this.#queryHandlers.clear();
    this.#updateHandlers.clear();
    this.#updateValidators.clear();
    this.#messageWaits.clear();
    this.#openConditions.clear();
    this.#versions.clear();
    this.#locals.clear();
    this.#externalSignals.clear();
    this.#serviceCalls.clear();
    this.#reusedResults.clear();
    this.#reusedMatched.clear();
    this.#claim = null;
  }

  /**
   * Refuses a task this run cannot take because it saw another order than
   * history records. A claimed signal, update or condition input is applied
   * at the end of its task's history, but Native records the application when
   * the task completes. An outcome recorded in between comes first in
   * history, so a cold replay applies it first. The caller replays the
   * history cold instead.
   */
  #checkClaimOrder(events: readonly HistoryEvent[]): void {
    if (!this.#claimApplied || !Array.isArray(events)) {
      return;
    }
    let outcome: HistoryEvent | undefined;
    for (const event of events.slice(this.#history.length)) {
      if (isApplication(event)) {
        if (outcome !== undefined) {
          throw new Error(`history records ${outcome.event_type} before the ${event.event_type} this run had already applied`);
        }
        return;
      }
      if (WAKE_EVENTS.has(event.event_type) && !writtenByTask(event)) {
        outcome ??= event;
      }
    }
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
      this.#history.push(event);
      if (this.#settlesAtAdmission(event)) {
        this.#reusedResults.add(event.sequence);
      }
      if (writtenByTask(event) || this.#reusedResults.has(event.sequence)) {
        this.#horizon = index + 1;
      }
      this.#seedStreamCheckpoint(event);
    }
    this.#observable = observableEvents(events);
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

  /**
   * Native records no `SignalApplied` for its reserved message stream
   * signal. The task that applied one records the instance's message cursor
   * moving past the signal's `message_sequence` first, so replay applies
   * each reserved signal the cursor passed there, in message order, as the
   * live task applied its claim.
   */
  #applyInstanceCursor(event: HistoryEvent): void {
    const key = event.payload['stream_key'];
    const previous = streamPosition(event.payload['previous_position'], 0);
    const next = streamPosition(event.payload['new_position'], 0);
    if (typeof key !== 'string' || !key.startsWith('instance:') || previous === null || next === null) {
      return;
    }
    const passed: Array<{ sequence: number; signalId: string }> = [];
    for (const candidate of this.#history) {
      if (candidate.event_type !== 'SignalReceived' || candidate.payload['signal_name'] !== MESSAGE_STREAM_SIGNAL) {
        continue;
      }
      const command = candidate.payload['command'];
      const sequence = isRecord(command) ? streamPosition(command['message_sequence'], 1) : null;
      const signalId = candidate.payload['signal_id'];
      if (sequence !== null && sequence > previous && sequence <= next && typeof signalId === 'string') {
        passed.push({ sequence, signalId });
      }
    }
    passed.sort((left, right) => left.sequence - right.sequence);
    for (const { signalId } of passed) {
      this.#applyStreamDelivery(signalId);
    }
  }

  /** Applies a recorded reserved message stream signal once. */
  #applyStreamDelivery(signalId: string): void {
    if (this.#appliedSignals.has(signalId)) {
      return;
    }
    const received = this.#findEvent('SignalReceived', (payload) => payload['signal_id'] === signalId);
    if (received === undefined || received.payload['signal_name'] !== MESSAGE_STREAM_SIGNAL) {
      return;
    }
    this.#appliedSignals.add(signalId);
    this.#deliverSignal(MESSAGE_STREAM_SIGNAL, this.#recordedArgs(received.payload['arguments'], received), recordedTime(received), null, received);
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
   * reused activity result whose step replay has not matched yet.
   */
  #isRecord(event: HistoryEvent): boolean {
    return isRecordEvent(event) || (this.#reusedResults.has(event.sequence) && !this.#reusedMatched.has(event.sequence));
  }

  /**
   * Whether workflow code is running where an earlier task already ran it:
   * outside a task, or before the cursor passes the last event an earlier
   * task wrote. A claim the task applies at the end of history is new.
   */
  get replaying(): boolean {
    return !this.#active || (!this.#atClaim && this.#cursor <= this.#horizon);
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
    const ctx = new WorkflowContext(this, this.rootScope);
    // The executor turns a synchronous throw from a non-async workflow
    // function into a rejection, so both end in #finish as a failure.
    const promise = new Promise<unknown>((resolve) => {
      resolve(definition.run(ctx, ...snapshot([...(this.#options.input ?? [])])));
    });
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
      settle(promise, false, new CancelledError(`${label} was not started: its cancellation scope was cancelled`, scope.id, scope.reason));
      this.#notStarted.add(promise);
      if (member !== null) {
        this.#memberNotStarted(member.combinator, member.member, promise);
      }
      return promise;
    }
    if (!scope.root) {
      this.#admitScopeMember(kind, member !== null, fields, label);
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
      reopen: false,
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

  /** Refuses, before anything is sent, a scope member the Server's `cancellation_scopes` capability does not admit. */
  #admitScopeMember(kind: OpKind, grouped: boolean, fields: Record<string, unknown>, label: string): void {
    const capability = this.#options.capabilities?.cancellation_scopes;
    let refusal: string | null = null;
    const policy = fields['cancellation_policy'];
    if (capability?.member_kinds !== undefined && !capability.member_kinds.includes(MEMBER_KIND[kind])) {
      refusal = `the Server does not admit a ${MEMBER_KIND[kind]} in a cancellation scope (member_kinds)`;
    } else if (kind === 'child' && grouped) {
      refusal = 'Native does not admit a grouped child workflow in a cancellation scope';
    } else if (kind === 'activity' && typeof policy === 'string' && capability?.activity_cancellation_policies !== undefined && !capability.activity_cancellation_policies.includes(policy)) {
      refusal = `the Server does not admit cancellation policy ${policy} for a scoped activity (activity_cancellation_policies)`;
    } else if (kind === 'child' && typeof policy === 'string' && capability?.child_cancellation_policies !== undefined && !capability.child_cancellation_policies.includes(policy)) {
      refusal = `the Server does not admit cancellation policy ${policy} for a scoped child workflow (child_cancellation_policies)`;
    }
    if (refusal !== null) {
      throw this.#poison(new WorkflowShapeError('unsupported_capability', `${label} cannot join its cancellation scope: ${refusal}`, 'cancellation_scopes'));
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
    this.#waitables.add({ promise: combinator.handle, label: combinator.label });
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
      size: entries.length,
      handle: undefined as unknown as DurablePromise<unknown>,
      label,
      decidedUnsent: false,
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
    this.#waitables.add({ promise: combinator.handle, label: combinator.label });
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
    const state: MemberState = { index, key, op: null, held: false, heldKind: 'condition', notStarted: false, group: null, settled: false, fulfilled: false, value: undefined };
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
        new WorkflowShapeError('unsupported_capability', `${combinator.label} member ${index} (${op.label}) cannot be grouped in a cancellation scope; Native does not admit a grouped child workflow in a scope`, 'cancellation_scopes'),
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
    // A recorded pair replays on any Server, and offline.
    if (!this.#pairs.has(`${String(first)}+${String(second)}`) && this.#nextRecord() === undefined) {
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
    parent = this.#target(parent);
    if (this.#delivered(parent)) {
      this.#countNotStarted(parent);
      settle(handle as DurablePromise<unknown>, false, new CancelledError('the parent cancellation scope was cancelled', parent.id, parent.reason));
      return handle;
    }
    // Only a shield that began in the parent scope is between the two. A scope
    // whose parent is inside the same shield is still cancelled with its parent.
    const shielded = [...this.#shields].some((shield) => shield > parent.openedAt);
    const scope = this.#newScope(parent, options.shieldParent === true || shielded);
    scope.shieldedByBody = options.shieldParent !== true && shielded;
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
      shieldedByBody: false,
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

  // ------------------------------------------------------------ messages

  createSignalWait(scope: ScopeState, name: string, timeout: number | null = null, existing?: DurablePromise<unknown>): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const buffered = this.#signalBuffer.get(name);
    if (buffered !== undefined && buffered.length > 0) {
      // Native already applied this signal while no wait could take it.
      const promise = existing ?? this.#track(new DurablePromise<unknown>());
      const args = buffered.shift() as unknown[];
      this.#advance(this.#signalTimes.get(args) ?? null);
      settle(promise, true, args);
      this.#heldWaits.set(promise, { kind: 'signal', name, label: `the wait for signal ${name}`, timed: timeout !== null });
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

  /** A signal Native applied outside a signal wait: the handler takes it, or it waits for the next `waitForSignal`. */
  #deliverSignal(name: string, args: unknown[], at: number | null, waitId: string | null = null, event?: HistoryEvent): void {
    if (name === MESSAGE_STREAM_SIGNAL) {
      // Native's reserved delivery goes to the message streams, never to
      // a signal wait or handler, and wakes the conditions receives wait on.
      this.#acceptMessageStream(args, event);
      this.#wakeConditions(at, event);
      return;
    }
    this.#noteArrival(args, event);
    const handler = this.#signalHandlers.get(name);
    const taker = waitId === null ? undefined : this.#waitWithIdentity(waitId, name);
    if (taker !== undefined) {
      // A wait whose opening took this signal's identity receives it.
      this.#receive(taker, args);
    } else if (handler !== undefined) {
      this.#invokeSignalHandler(handler, args);
    } else if (!this.#decideRace(name, args)) {
      const buffered = this.#signalBuffer.get(name) ?? [];
      buffered.push(args);
      this.#signalBuffer.set(name, buffered);
      if (waitId !== null) {
        this.#bufferedByWait.set(waitId, { name, args });
      }
    }
    this.#wakeConditions(at, event);
  }

  /** Notes the signal or update that is applied: a condition it makes true resolves at the time it arrived. */
  #noteMessage(event: HistoryEvent | undefined): void {
    if (event?.event_type === 'SignalReceived' || event?.event_type === 'UpdateAccepted') {
      this.#messageAt = recordedTime(event);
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
      this.#advance(op.at);
    }
    settle(op.promise, true, args);
  }

  /** Gives the signal to a member of the race that this task was about to send, and takes the race back. */
  #decideRace(name: string, args: unknown[]): boolean {
    const race = [...this.#selections.values()].at(-1);
    const op = race?.members.find((member) => member.op?.kind === 'signal' && member.op.fields['signal_name'] === name)?.op;
    if (race === undefined || op === undefined || op === null || !this.#withdrawRace(race)) {
      return false;
    }
    this.#receive(op, args);
    this.#resettle = true;
    return true;
  }

  /** An unsettled wait for `name` whose recorded opening took the identity `waitId`. */
  #waitWithIdentity(waitId: string, name: string): OpState | undefined {
    if (!waitId.startsWith('signal-command:')) {
      return undefined;
    }
    for (const op of this.#messageWaits) {
      if (op.kind === 'signal' && op.identity === waitId && op.fields['signal_name'] === name && !inspect(op.promise).settled) {
        return op;
      }
    }
    return undefined;
  }

  /**
   * A wait Native opened in the completion that applied a buffered signal
   * takes that signal's identity (`signal-command:…`) and receives it, as in
   * the Go SDK. Called when the wait's opening is matched.
   */
  #takeBufferedSignal(op: OpState): void {
    const identity = op.identity;
    if (op.kind !== 'signal' || identity === null || !identity.startsWith('signal-command:') || inspect(op.promise).settled) {
      return;
    }
    const entry = this.#bufferedByWait.get(identity);
    if (entry === undefined || entry.name !== op.fields['signal_name']) {
      return;
    }
    this.#bufferedByWait.delete(identity);
    const buffered = this.#signalBuffer.get(entry.name) ?? [];
    const index = buffered.indexOf(entry.args);
    if (index < 0) {
      // Workflow code or a handler already took it.
      return;
    }
    buffered.splice(index, 1);
    if (buffered.length === 0) {
      this.#signalBuffer.delete(entry.name);
    }
    this.#receive(op, entry.args);
    this.#resettle = true;
  }

  /**
   * Checks the open conditions after a signal, bound to a wait or not. The
   * Server closes only the ones of `#closedConditions`. One of these that is
   * still false opens again, and any other false one is still open.
   */
  #wakeConditions(at: number | null, received?: HistoryEvent): void {
    this.#noteMessage(received);
    const closed = this.#closedConditions(received?.payload['signal_id']);
    for (const op of closed) {
      this.#openConditions.delete(op.seq as number);
    }
    for (const op of this.#messageWaits) {
      if (op.condition !== null) {
        if (op.condition.done) {
          this.#messageWaits.delete(op);
        } else {
          const { current } = op.condition;
          this.#wakeCondition(op.condition, at, false, current === null || closed.has(current) ? null : current);
        }
      } else if (inspect(op.promise).settled) {
        this.#messageWaits.delete(op);
      }
    }
  }

  /**
   * The condition waits that the Server closes when it applies the signal:
   * the latest one that is open, and with it the others of its `ctx.all()`.
   * History names them once the signal is applied.
   */
  #closedConditions(signalId: unknown): Set<OpState> {
    const recorded = this.#history
      .filter((event) => event.event_type === 'ConditionWaitSatisfied' && signalId !== undefined && event.payload['workflow_signal_id'] === signalId)
      .map((event) => this.#openConditions.get(event.payload['sequence'] as number));
    if (recorded.length > 0) {
      return new Set(recorded.filter((op) => op !== undefined));
    }
    const latest = this.#openConditions.get(Math.max(...this.#openConditions.keys()));
    if (latest === undefined) {
      return new Set();
    }
    const group = allGroupOf(latest);
    return new Set(group === null ? [latest] : [...this.#openConditions.values()].filter((op) => allGroupOf(op) === group));
  }

  /**
   * A signal Native bound to the wait `op`. A selection member that lost
   * keeps its wait open, so a signal it takes goes on like one applied
   * outside a wait: to the handler, or to the next `waitForSignal`.
   */
  #applyBoundSignal(op: OpState, name: string, args: unknown[], at: number | null, received?: HistoryEvent): void {
    if (this.#passesSignalOn(op)) {
      this.#deliverSignal(name, args, at, null, received);
      return;
    }
    this.#noteArrival(args, received);
    this.#receive(op, args);
    this.#wakeConditions(at, received);
  }

  /** Whether the Server still has the wait `op` open although the workflow went on without it: it lost a race, or got an earlier signal. */
  #passesSignalOn(op: OpState): boolean {
    const race = op.role === 'member' && op.combinator?.type === 'selection' ? op.combinator : null;
    return (op.seq !== null && this.#releasedWaits.has(op.seq)) || (race !== null && race.winner !== null && race.members[race.winner]?.op !== op);
  }

  createCondition(scope: ScopeState, key: string, predicate: () => boolean, options: ConditionOptions, existing?: DurablePromise<unknown>): DurablePromise<unknown> {
    this.#assertCanSchedule();
    const ordinal = ++this.#conditionOrdinal;
    const promise = existing ?? this.#track(new DurablePromise<unknown>());
    if (predicate()) {
      settle(promise, true, true);
      this.#heldWaits.set(promise, { kind: 'condition', name: key, label: `condition ${key}`, timed: false });
      return promise;
    }
    const timeout = options.timeout ?? null;
    const fields: Record<string, unknown> = {
      condition_key: key,
      condition_definition_fingerprint: `revision:v1:${options.revision ?? '1'}`,
      condition_wait_occurrence_id: `${this.#options.conditionsMoveClock === true ? CLOCKED_CONDITION : UNCLOCKED_CONDITION}${ordinal}`,
    };
    const condition: ConditionState = {
      promise,
      key,
      predicate,
      options,
      scope,
      fields,
      label: `condition ${key}`,
      timeout,
      deadline: null,
      firedAt: null,
      fixedDeadline: false,
      current: null,
      origin: null,
      reopened: null,
      done: false,
    };
    this.createOp(scope, null, 'condition', timeout === null ? fields : { ...fields, timeout_seconds: timeout }, condition.label, promise);
    const op = this.#opsByPromise.get(promise);
    if (op !== undefined) {
      op.condition = condition;
      condition.current = op;
      condition.origin = op;
      this.#messageWaits.add(op);
    }
    return promise;
  }

  /** Checks the predicate. `open` is the wait if the Server still has it open. */
  #wakeCondition(condition: ConditionState, at: number | null, timedOut: boolean, open: OpState | null = null): void {
    if (condition.done || condition.current === null) {
      return;
    }
    const pending = condition.current;
    if (pending.identity === null && !timedOut) {
      // Native has not recorded this wait's opening, so the signal was
      // applied before the wait opened and did not close it. Re-check the
      // predicate instead of opening a second wait: a false one keeps the
      // wait; a true one drops it if it has not been sent.
      let holds = false;
      try {
        holds = Boolean(condition.predicate());
      } catch {
        holds = false;
      }
      if (!holds) {
        return;
      }
      if (pending.combinator !== null && this.#withdrawRace(pending.combinator)) {
        this.#messageWaits.delete(pending);
        condition.current = null;
        condition.done = true;
        settle(condition.promise, true, true);
        this.#resettle = true;
        return;
      }
      if (pending.combinator !== null) {
        pending.combinator.decidedUnsent = true;
      }
      const slot = pending.seq === null && pending.role === 'standalone' ? this.#slots.findIndex((candidate) => candidate.type === 'op' && candidate.op === pending) : -1;
      if (slot >= 0) {
        this.#slots.splice(slot, 1);
        this.#messageWaits.delete(pending);
        this.#waitables.delete(pending);
        condition.current = null;
        condition.done = true;
        settle(condition.promise, true, true);
        this.#resettle = true;
        return;
      }
    }
    condition.current = null;
    this.#slots.push({ type: 'condition-check', condition, at, timedOut, open });
  }

  #checkCondition({ condition, at, timedOut, open }: Extract<Slot, { type: 'condition-check' }>): void {
    if (condition.done) {
      return;
    }
    let holds: boolean;
    try {
      holds = Boolean(condition.predicate());
    } catch (error) {
      condition.done = true;
      settle(condition.promise, false, error);
      this.#resettle = true;
      return;
    }
    if (!holds && !timedOut && open !== null) {
      condition.current = open;
      return;
    }
    let timeout: number | null = null;
    if (!holds && !timedOut && condition.timeout !== null) {
      timeout = condition.timeout;
      if (condition.deadline !== null && at !== null) {
        timeout = Math.min(condition.timeout, Math.ceil((condition.deadline - at) / 1000));
      }
    }
    if (holds || timedOut || (timeout !== null && timeout <= 0)) {
      condition.done = true;
      this.#settleCondition(condition, holds, timedOut);
      this.#resettle = true;
      return;
    }
    // A false wake: the same logical wait opens again, at the next sequence
    // or where history records it.
    condition.current = condition.reopened ?? (this.#completion === null ? this.#reopen(condition, timeout) : this.#reopenAfterEnd(condition, timeout));
    condition.reopened = null;
  }

  /** Settles a condition. The clock moves on to its timeout, or to when the signal or update that made it true arrived. */
  #settleCondition(condition: ConditionState, holds: boolean, timedOut: boolean): void {
    // One that is decided before history has its opening leaves the clock, like one that is true at the start.
    const opened = condition.origin !== null && condition.origin.identity !== null;
    const clocked = opened && String(condition.fields['condition_wait_occurrence_id']).startsWith(CLOCKED_CONDITION);
    const at = !holds ? condition.firedAt : clocked && !timedOut ? this.#messageAt : null;
    if (condition.origin?.role === 'member') {
      condition.origin.at = at;
    } else {
      this.#advance(at);
    }
    settle(condition.promise, true, holds);
  }

  /** Opens a condition again at the next sequence. A combinator member keeps its original frame. */
  #reopen(condition: ConditionState, timeout: number | null): OpState {
    const { origin } = condition;
    const op: OpState = {
      kind: 'condition',
      promise: condition.promise,
      scope: condition.scope,
      fields: timeout === null ? condition.fields : { ...condition.fields, timeout_seconds: timeout },
      label: condition.label,
      seq: null,
      frame: origin?.role === 'member' ? origin.frame : null,
      role: origin?.role ?? 'standalone',
      combinator: origin?.combinator ?? null,
      identity: null,
      cancelRequested: false,
      at: null,
      condition,
      reopen: true,
      replaced: false,
      call: null,
    };
    condition.scope.ops.add(op);
    this.#commitOp(op, this.#allocate());
    return op;
  }

  /**
   * The workflow has ended, so the condition doesn't open again. The Server
   * holds the end back while signals wait to be applied. SDK 0.5.7 and earlier
   * opened the condition again then, and replay follows what they recorded.
   */
  #reopenAfterEnd(condition: ConditionState, timeout: number | null): OpState | null {
    const last = this.#outbox.at(-1);
    const end = last !== undefined && last.sequence === null && last.auto !== true ? this.#outbox.pop() : undefined;
    const recorded = this.#nextRecord();
    const again = recorded?.event_type === 'ConditionWaitOpened' && recorded.payload['condition_wait_occurrence_id'] === condition.fields['condition_wait_occurrence_id'];
    const op = again ? this.#reopen(condition, timeout) : null;
    if (end !== undefined) {
      this.#outbox.push(end);
    }
    return op;
  }

  /**
   * A signal's or update's task opens a condition again if it finds it still
   * false. Another step can end while that task runs. History then records the
   * end first, and the workflow goes on from it before replay reaches the
   * signal. The opening keeps the sequence that history gives it: it comes
   * before the workflow's next step.
   */
  #reopenAsRecorded(): void {
    for (;;) {
      const recorded = this.#nextRecord();
      if (recorded?.event_type !== 'ConditionWaitOpened') {
        return;
      }
      const occurrence = recorded.payload['condition_wait_occurrence_id'];
      const condition = [...this.#messageWaits].find((op) => op.condition?.fields['condition_wait_occurrence_id'] === occurrence)?.condition;
      if (condition === undefined || condition === null || condition.done || condition.reopened !== null || condition.current === null || condition.current.identity === null) {
        return;
      }
      const timeout = recorded.payload['timeout_seconds'];
      condition.reopened = this.#reopen(condition, typeof timeout === 'number' ? timeout : null);
    }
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
    if (options.cancellationPolicy !== undefined) {
      fields['cancellation_policy'] = options.cancellationPolicy;
    }
    if (options.retryPolicy !== undefined) {
      fields['retry_policy'] = retryPolicyField(options.retryPolicy);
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
    const refusal = !scope.root
      ? 'was called in a cancellation scope; Native does not admit start_service_operation as a scope member. Call it outside the scope'
      : this.#runRequest?.delivered === true
        ? 'was called while the run cleans up after its cancellation; Native does not accept start_service_operation then'
        : null;
    if (refusal !== null) {
      throw this.#poison(new WorkflowShapeError('unsupported_operation', `${label} ${refusal}`, 'start_service_operation'));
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
    const capability = kind === 'memo' ? 'memo_upserts' : 'search_attribute_upserts';
    if (this.#options.capabilities?.[capability] !== true) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_capability',
          kind === 'memo'
            ? 'the Server does not advertise workflow_memo_updates, so a workflow cannot upsert its memo'
            : 'the Server does not advertise typed_search_attributes, so a workflow cannot upsert search attributes',
          kind === 'memo' ? 'workflow_memo_updates' : 'typed_search_attributes',
        ),
      );
    }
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
          'signal_external_workflow',
        ),
      );
    }
    if (this.#runRequest?.delivered === true) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `${label} was sent while the run cleans up after its cancellation; Native does not accept signal_external_workflow then`,
          'signal_external_workflow',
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
          `${label} was called in a cancellation scope; Native admits a local activity into a scope only through its prepared local activity routes, which this SDK does not use. Call it outside the scope`,
          'local_activities',
        ),
      );
    }
    const checked = localActivityFields(options);
    if ('refusal' in checked) {
      throw this.#poison(new WorkflowShapeError('unsupported_operation', `${label} cannot be sent: ${checked.refusal}`, 'local_activities'));
    }
    const promise = this.#track(new DurablePromise<unknown>());
    const call = callSite(WorkflowContext.prototype.localActivity);
    this.#localPromises.set(promise, { label, call });
    this.#refuseAsValue(promise, label, call);
    if (this.#delivered(scope)) {
      this.#countNotStarted(scope);
      settle(promise, false, new CancelledError(`${label} was not started: its cancellation scope was cancelled`, scope.id, scope.reason));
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
    this.#slots.push({ type: 'version', promise, changeId, min, max, staged: declared });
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

  #applyUpdate(updateId: string, name: string, argumentsPayload: unknown, mode: 'live' | 'applied' | 'failed', recordedSequence: number | null): void {
    if (this.#handledUpdates.has(updateId)) {
      return;
    }
    const handler = this.#updateHandlers.get(name);
    // The arguments are decoded before the handler runs. Replaying an
    // update history records as applied with arguments this worker cannot
    // decode fails the task at the update's UpdateAccepted, so a compatible
    // worker resumes the run; a live or recorded-failed update fails as
    // update_argument_decode_failed, with no value in the message.
    let args: unknown[] | null = null;
    if (handler !== undefined) {
      const accepted = this.#findEvent('UpdateAccepted', (payload) => payload['update_id'] === updateId);
      try {
        args = this.#recordedArgs(argumentsPayload, accepted);
      } catch (error) {
        if (mode === 'applied' || !(error instanceof CodecError)) {
          throw error;
        }
      }
    }
    this.#handledUpdates.add(updateId);
    this.#noteMessage(this.#findEvent('UpdateAccepted', (payload) => payload['update_id'] === updateId));
    const outcome: UpdateOutcome = { settled: false, ok: false, value: undefined };
    // The reply goes before any step the handler makes, so Native records
    // UpdateApplied first and replay runs the handler before matching them.
    this.#slots.push({ type: 'update', updateId, name, outcome, mode, recordedSequence });
    if (handler === undefined) {
      outcome.settled = true;
      outcome.value = new ApplicationFailure(`the workflow has no handler for update ${name}`, {
        type: 'UpdateHandlerNotRegistered',
        nonRetryable: true,
      });
    } else if (args === null) {
      outcome.settled = true;
      outcome.value = new ApplicationFailure(`the arguments of update ${name} could not be decoded`, {
        type: 'update_argument_decode_failed',
        nonRetryable: true,
      });
    } else {
      let result: unknown;
      try {
        result = handler(...args);
      } catch (error) {
        result = Promise.reject(error);
      }
      if (isThenable(result)) {
        Promise.resolve(result).then(
          (value) => {
            outcome.settled = true;
            outcome.ok = true;
            outcome.value = snapshot(value);
          },
          (error: unknown) => {
            outcome.settled = true;
            outcome.value = error;
          },
        );
      } else {
        outcome.settled = true;
        outcome.ok = true;
        outcome.value = snapshot(result);
      }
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
    if (slot.mode !== 'live') {
      return this.#matchRecordedUpdate(slot);
    }
    const sequence = this.#allocate(true);
    const command: Command = outcome.ok
      ? { type: 'complete_update', update_id: slot.updateId, result: outcome.value === undefined ? null : outcome.value }
      : failUpdateCommand(slot.updateId, outcome.value);
    this.#pushReply({ kind: 'command', sequence, command }, sequence);
    return true;
  }

  /** Whether a replayed update's outcome matches the one history records; reports nondeterminism when not. */
  #matchRecordedUpdate(slot: Extract<Slot, { type: 'update' }>): boolean {
    const { outcome } = slot;
    const recordedType = slot.mode === 'applied' ? 'UpdateApplied' : 'UpdateCompleted';
    const sequence = slot.recordedSequence;
    if ((slot.mode === 'applied') !== outcome.ok) {
      this.#nondeterministic(
        `the handler for update ${slot.name} ${outcome.ok ? 'succeeded' : 'failed'}, where history records that it ${slot.mode === 'applied' ? 'succeeded' : 'failed'}`,
        sequence,
        recordedType,
      );
      return false;
    }
    return true;
  }

  #findEvent(eventType: string, matches: (payload: Record<string, unknown>) => boolean): HistoryEvent | undefined {
    return this.#history.find((event) => event.event_type === eventType && matches(event.payload));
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
      if (this.#replacesStep(event)) {
        // The next step is a later member of the group that was never sent.
        return undefined;
      }
      if (this.#deliveredAhead(event) && !this.#namesNextStep(event)) {
        continue;
      }
      if (this.#isRecord(event) && pending-- === 0) {
        return event;
      }
    }
    return undefined;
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
   * records the step. A new step counts on within its task; Native numbers a
   * task's steps consecutively, update replies included, but starts the next
   * task after the highest step that is not an update reply.
   */
  #allocate(update = false): number {
    this.#notStartedSteps = 0;
    let sequence: number;
    const recorded = update ? undefined : this.#nextRecord();
    const at = recorded?.payload['sequence'];
    if (typeof at === 'number') {
      sequence = at;
    } else {
      this.#live = (this.#live ?? this.#authored) + 1;
      sequence = this.#live;
    }
    if (!update) {
      this.#authored = Math.max(this.#authored, sequence);
      this.#decidedAhead = false;
    }
    return sequence;
  }

  #recordedArgs(payload: unknown, event?: HistoryEvent): unknown[] {
    const value = this.#recordedValue(payload ?? null, event);
    if (Array.isArray(value)) {
      return [...(value as unknown[])];
    }
    return value === null || value === undefined ? [] : [value];
  }

  #receivedSignal(signalId: string): HistoryEvent | undefined {
    return this.#findEvent('SignalReceived', (candidate) => candidate['signal_id'] === signalId);
  }

  #appliedSignalArgs(event: HistoryEvent, received: HistoryEvent | undefined): unknown[] {
    if (received !== undefined) {
      return this.#recordedArgs(received.payload['arguments'], received);
    }
    // SignalApplied's value is the one argument, the argument list, or true for none.
    const value = this.#recordedValue(event.payload['value'] ?? null, event);
    if (Array.isArray(value)) {
      return [...(value as unknown[])];
    }
    return value === true || value === null ? [] : [value];
  }

  /**
   * Gives the unsent wait `op` a signal that is applied after the outcome
   * that brought the workflow to the wait: history lists its application
   * later, or this task was leased for it. A wait opened now would stay open,
   * because Native never offers an applied signal again. Returns whether the
   * wait took one; then nothing is sent for it. A race isn't given a signal
   * ahead of other applications: {@link #decideRace} takes it back when its
   * signal is applied.
   */
  #takeSignalAhead(op: OpState): boolean {
    const ahead: HistoryEvent[] = [];
    let index = this.#cursor;
    for (; index < this.#history.length && !this.#isRecord(this.#history[index] as HistoryEvent); index++) {
      const event = this.#history[index] as HistoryEvent;
      const { sequence } = event.payload;
      const bound = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
      if (event.event_type === 'SignalApplied' && (typeof sequence !== 'number' || (bound !== undefined && this.#passesSignalOn(bound)))) {
        ahead.push(event);
      }
    }
    const claimed = this.#claim?.kind === 'signal' && index === this.#history.length ? this.#receivedSignal(this.#claim.signalId) : undefined;
    if (claimed !== undefined) {
      const wait = this.#waitForClaim(claimed);
      if (wait === undefined || this.#passesSignalOn(wait)) {
        ahead.push(claimed);
      }
    }
    return ahead.some((event) => this.#takeSignal(op, event));
  }

  /** Gives the wait `op` the signal of `event`, unless it's another one or something else takes it. */
  #takeSignal(op: OpState, event: HistoryEvent): boolean {
    const name = event.payload['signal_name'];
    const id = String(event.payload['signal_id']);
    const waitId = event.payload['signal_wait_id'];
    if (
      op.fields['signal_name'] !== name ||
      this.#appliedSignals.has(id) ||
      this.#signalHandlers.has(String(name)) ||
      // The signal belongs to the wait whose recorded opening took its identity.
      this.#lookahead('SignalWaitOpened', (payload) => payload['signal_wait_id'] === waitId) !== undefined ||
      [...this.#messageWaits].some((wait) => wait.kind === 'signal' && wait.identity !== null && wait.identity === waitId && !this.#passesSignalOn(wait))
    ) {
      return false;
    }
    this.#appliedSignals.add(id);
    this.#takenAhead.set(id, 'taken');
    this.#messageWaits.delete(op);
    op.scope.ops.delete(op);
    settle(op.promise, true, this.#appliedSignalArgs(event, this.#receivedSignal(id)));
    this.#resettle = true;
    return true;
  }

  /** Reaches the application of a signal that a wait took ahead of it: the open conditions are checked now. */
  #reachTakenSignal(signalId: string, at: number | null): boolean {
    if (this.#takenAhead.get(signalId) !== 'taken') {
      return false;
    }
    this.#takenAhead.set(signalId, 'applied');
    this.#wakeConditions(at, this.#receivedSignal(signalId));
    return true;
  }

  /**
   * SDK 0.5.6 and earlier opened a wait although the workflow already had the
   * signal, and the run then waited forever. History tells: the wait `op` is
   * recorded and still open, and a signal of its name is in the buffer. Such
   * a run goes on once a task finds it, which gives the wait the signal and
   * records that, so that a replay does it at the same place. The same happens
   * to a signal that arrives while the task that opens a wait or a race runs,
   * if the Server gives it to an earlier wait that lost its race.
   */
  #releaseStuckWait(): boolean {
    if (this.#routes === undefined || this.#turns?.readOnly === true || this.#completion !== null || this.#closed) {
      return false;
    }
    for (const op of this.#ops.values()) {
      if (op.kind === 'signal' && op.identity !== null && !this.#passesSignalOn(op) && this.#giveBuffered(op)) {
        return true;
      }
    }
    return false;
  }

  /** Replays what {@link #releaseStuckWait} recorded. Returns whether `event` is such a record. */
  #replayRelease(event: HistoryEvent): boolean {
    const id = event.event_type === 'VersionMarkerRecorded' ? String(event.payload['change_id']) : '';
    const op = id.startsWith(RELEASED_WAIT) ? this.#ops.get(Number(id.slice(RELEASED_WAIT.length))) : undefined;
    return op !== undefined && op.kind === 'signal' && this.#giveBuffered(op);
  }

  /** Gives the recorded wait `op` the oldest buffered signal of its name, and records it. */
  #giveBuffered(op: OpState): boolean {
    const name = String(op.fields['signal_name']);
    const buffered = this.#signalBuffer.get(name) ?? [];
    if (buffered.length === 0 || inspect(op.promise).settled) {
      return false;
    }
    const waitSequence = op.seq as number;
    this.#releasedWaits.add(waitSequence);
    // This task records it, even if it sends nothing else: the next task may have another signal.
    this.#pushVersionMarker({ changeId: `${RELEASED_WAIT}${waitSequence}`, min: 1, max: 1, staged: true }, 1);
    if (op.combinator !== null) {
      op.combinator.decidedUnsent = true;
    }
    this.#receive(op, buffered.shift() as unknown[]);
    return true;
  }

  #applyRecordedSignal(event: HistoryEvent): void {
    const payload = event.payload;
    const signalId = String(payload['signal_id']);
    if (this.#appliedSignals.has(signalId)) {
      this.#reachTakenSignal(signalId, recordedTime(this.#receivedSignal(signalId) ?? event));
      return;
    }
    this.#appliedSignals.add(signalId);
    const name = String(payload['signal_name']);
    const received = this.#receivedSignal(signalId);
    const args = this.#appliedSignalArgs(event, received);
    const sequence = payload['sequence'];
    if (typeof sequence === 'number') {
      const op = this.#ops.get(sequence);
      if (op === undefined || op.kind !== 'signal' || op.fields['signal_name'] !== name) {
        this.#nondeterministic(`SignalApplied resolves sequence ${sequence}, which this workflow did not open as a wait for signal ${name}`, sequence, 'SignalApplied');
        return;
      }
      this.#applyBoundSignal(op, name, args, recordedTime(received ?? event), received ?? event);
      return;
    }
    const waitId = payload['signal_wait_id'];
    this.#deliverSignal(name, args, recordedTime(received ?? event), typeof waitId === 'string' ? waitId : null, received ?? event);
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
          this.#advance(op.at);
        }
        settle(op.promise, true, null);
      }
      return;
    }
    if (op === undefined || condition === null) {
      return;
    }
    if (event.event_type === 'TimerScheduled') {
      const fireAt = Date.parse(String(event.payload['fire_at']));
      if (condition.deadline === null && Number.isFinite(fireAt)) {
        condition.deadline = fireAt;
      }
    } else if (event.event_type === 'TimerFired') {
      this.#openConditions.delete(sequence as number);
      if (condition.current === op) {
        condition.firedAt = outcomeInstant(event);
        this.#wakeCondition(condition, null, true);
      }
    }
  }

  /** Applies the signal, update or condition input the task was leased for. Returns whether anything changed. */
  #applyClaim(claim: TaskClaim): boolean {
    if (this.#completion !== null || this.#closed) {
      return false;
    }
    switch (claim.kind) {
      case 'signal':
        return this.#applySignalClaim(claim.signalId);
      case 'update':
        return this.#applyUpdateClaim(claim.updateId);
      case 'condition_input':
        return this.#applyConditionClaim(claim.conditionWaitId, claim.resumeSourceId);
    }
  }

  /**
   * The recorded wait that Native binds a signal to when its task completes:
   * the one the signal reserved, or else, for a signal that was received
   * behind another one of its name, the latest wait of the name that is still
   * open and that no signal has reserved.
   */
  #waitForClaim(received: HistoryEvent): OpState | undefined {
    const { signal_name: name, signal_wait_id: reserved } = received.payload;
    const opened = this.#findEvent('SignalWaitOpened', (payload) => payload['signal_name'] === name && payload['signal_wait_id'] === reserved);
    if (opened !== undefined || typeof reserved !== 'string' || !reserved.startsWith('signal-command:')) {
      return this.#ops.get(opened?.payload['sequence'] as number);
    }
    const open = new Map<unknown, number>();
    const close = (closes: (sequence: number) => boolean): void => {
      for (const [id, sequence] of open) {
        if (closes(sequence)) {
          open.delete(id);
        }
      }
    };
    for (const { event_type: type, payload } of this.#history) {
      const { signal_wait_id: id, sequence } = payload;
      if (type === 'SignalWaitOpened' && payload['signal_name'] === name && typeof sequence === 'number') {
        open.set(id, sequence);
      } else if (type === 'SignalReceived' || type === 'SignalApplied' || type === 'SignalWaitCancelled') {
        open.delete(id);
      } else if ((type === 'TimerFired' || type === 'TimerCancelled') && payload['timer_kind'] === 'signal_timeout') {
        open.delete(id);
        close((at) => at === sequence);
      } else if (type === 'SelectionOperationCancelled') {
        const { member_base_sequence: base, member_size: size } = payload as { member_base_sequence: number; member_size: number };
        close((at) => at >= base && at < base + size);
      }
    }
    return this.#ops.get(Math.max(...open.values()));
  }

  /** Applies a claimed signal to the wait it is bound to, or delivers it by name. */
  #applySignalClaim(signalId: string): boolean {
    if (this.#appliedSignals.has(signalId)) {
      const taken = this.#receivedSignal(signalId);
      return this.#reachTakenSignal(signalId, taken === undefined ? null : recordedTime(taken));
    }
    const received = this.#findEvent('SignalReceived', (payload) => payload['signal_id'] === signalId);
    if (received === undefined) {
      return false;
    }
    this.#appliedSignals.add(signalId);
    const args = this.#recordedArgs(received.payload['arguments'], received);
    const op = this.#waitForClaim(received);
    if (op !== undefined && (this.#passesSignalOn(op) || !inspect(op.promise).settled)) {
      this.#applyBoundSignal(op, String(received.payload['signal_name']), args, recordedTime(received), received);
      return true;
    }
    this.#deliverSignal(String(received.payload['signal_name']), args, recordedTime(received), null, received);
    return true;
  }

  /** Applies a claimed update live. */
  #applyUpdateClaim(updateId: string): boolean {
    if (this.#handledUpdates.has(updateId)) {
      return false;
    }
    const accepted = this.#findEvent('UpdateAccepted', (payload) => payload['update_id'] === updateId);
    if (accepted === undefined) {
      return false;
    }
    this.#applyUpdate(updateId, String(accepted.payload['update_name']), accepted.payload['arguments'], 'live', null);
    return true;
  }

  /** Resolves a condition wait that an applied update's input satisfies, when its predicate now holds. */
  #applyConditionClaim(conditionWaitId: string, resumeSourceId: string): boolean {
    let op: OpState | undefined;
    for (const candidate of this.#ops.values()) {
      if (candidate.kind === 'condition' && candidate.identity === conditionWaitId && candidate.condition?.current === candidate) {
        op = candidate;
      }
    }
    const applied = this.#history.find((event) => event.id === resumeSourceId);
    const updateId = applied?.payload['update_id'];
    const accepted =
      typeof updateId === 'string' ? this.#findEvent('UpdateAccepted', (payload) => payload['update_id'] === updateId) : undefined;
    const condition = op?.condition ?? null;
    if (condition === null || accepted === undefined || !predicateHolds(condition)) {
      return false;
    }
    condition.current = null;
    condition.done = true;
    this.#pushReply(
      {
        kind: 'command',
        sequence: null,
        command: {
          type: 'resolve_condition_wait',
          condition_wait_id: conditionWaitId,
          satisfied: true,
          input_receipt_sequence: accepted.sequence,
        },
      },
      null,
    );
    this.#settleCondition(condition, true, false);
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
      if (combinator.winner === null && (member.held || member.op?.kind === 'signal' || member.op?.kind === 'condition')) {
        // A wait member wins in the task that settles it; Native records
        // that SelectionResolved when the task completes.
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
      this.#applyInstanceCursor(event);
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
        this.#openConditions.delete(sequence as number);
        this.#applyWaitCancelled(payload, sequence);
        return true;
      case 'SignalApplied':
        this.#applyRecordedSignal(event);
        return true;
      case 'UpdateApplied':
        this.#applyUpdate(
          String(payload['update_id']),
          String(payload['update_name']),
          payload['arguments'],
          'applied',
          typeof sequence === 'number' ? sequence : null,
        );
        return true;
      case 'UpdateCompleted':
        this.#applyUpdateCompleted(payload, sequence);
        return true;
      case 'ConditionWaitSatisfied': {
        // A message that satisfied the wait was applied by the same task.
        const signalId = payload['workflow_signal_id'];
        if (payload['signal_name'] === MESSAGE_STREAM_SIGNAL && typeof signalId === 'string') {
          this.#applyStreamDelivery(signalId);
        }
        this.#applyConditionSatisfied(event, sequence);
        return true;
      }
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
      this.#runRequest = { requestId, reason: text(payload['reason']), delivered: false, cause, rootTimeout };
    }
  }

  /** Cancels the signal or condition wait a recorded wait cancellation names. */
  #applyWaitCancelled(payload: Record<string, unknown>, sequence: unknown): void {
    const op = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    if (op !== undefined && (op.kind === 'signal' || op.kind === 'condition')) {
      const block = payload['cancellation_scope'];
      const scopeId = block !== null && typeof block === 'object' ? text((block as Record<string, unknown>)['scope_id']) : null;
      this.#cancelOp(op, new CancelledError(`${op.label} was cancelled`, scopeId ?? op.scope.id, op.scope.reason));
    }
  }

  /** A failed update records no UpdateApplied: its handler runs here. */
  #applyUpdateCompleted(payload: Record<string, unknown>, sequence: unknown): void {
    const updateId = String(payload['update_id']);
    if (payload['failure_id'] !== undefined && payload['failure_id'] !== null && !this.#handledUpdates.has(updateId)) {
      const accepted = this.#findEvent('UpdateAccepted', (candidate) => candidate['update_id'] === updateId);
      this.#applyUpdate(
        updateId,
        String(payload['update_name']),
        accepted?.payload['arguments'],
        'failed',
        typeof sequence === 'number' ? sequence : null,
      );
    }
  }

  /** Wakes the condition wait a recorded `ConditionWaitSatisfied` closes. */
  #applyConditionSatisfied(event: HistoryEvent, sequence: unknown): void {
    const op = typeof sequence === 'number' ? this.#ops.get(sequence) : undefined;
    this.#openConditions.delete(sequence as number);
    if (op === undefined || op.condition === null) {
      this.#nondeterministic(`ConditionWaitSatisfied closes sequence ${String(sequence)}, which this workflow did not open as a condition wait`, typeof sequence === 'number' ? sequence : null, event.event_type);
      return;
    }
    if (op.condition.current === op) {
      this.#wakeCondition(op.condition, recordedTime(event), false);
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
      settle(local.promise, false, new CancelledError(`${local.label} was cancelled`, 'root', null));
    }
  }

  /** The clock moves on to a result's time, never back. */
  #advance(at: number | null): void {
    this.#now = later(this.#now, at);
  }

  /**
   * The clock moves on when a group or selection settles, not with each member:
   * a group to its latest member, a selection to the time it was decided. The
   * losing member's result doesn't count.
   */
  #advanceTo(combinator: CombinatorState): void {
    if (!combinator.nested) {
      this.#advance(this.#settledAt(combinator));
    }
  }

  #settledAt(combinator: CombinatorState): number | null {
    const memberAt = (member: MemberState | undefined): number | null => (member?.group ? this.#settledAt(member.group) : (member?.op?.at ?? null));
    if (combinator.type === 'group') {
      return combinator.members.map(memberAt).reduce((latest, at) => later(latest, at), null);
    }
    const winner = combinator.members[combinator.winner as number];
    const decided = combinator.decidedAt ?? memberAt(winner);
    return combinator.mode === 'race' || winner?.fulfilled === true ? decided : later(decided, memberAt(combinator.members[1 - (combinator.winner as number)]));
  }

  /** Reads the replay-safe clock. */
  now(): Date {
    if (this.#now === null || Number.isNaN(this.#now)) {
      const problem =
        this.#now === null
          ? "ctx.now() has no time yet: nothing says when the run started. In a worker, the Server didn't prove it: read the time after the first result, or pass it in as an argument. In replay(), pass startedAt"
          : 'ctx.now() has no time: an event of this history has no recorded_at';
      throw this.#poison(new WorkflowShapeError('replay_clock_unavailable', problem));
    }
    return new Date(this.#now);
  }

  /** Settles an activity, child or timer at the outcome its event records. */
  #settleRecordedOp(event: HistoryEvent, op: OpState): void {
    const type = event.event_type;
    const payload = event.payload;
    if (CLOCK_EVENTS.has(type)) {
      op.at = outcomeInstant(event);
      if (op.role === 'standalone') {
        this.#advance(op.at);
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
        if (type === 'ActivityFailed' && typeof payload['sequence'] === 'number' && Number.isSafeInteger(payload['sequence']) && payload['sequence'] > 0 && executionId !== null) {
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
          `workflow code is waiting on ${waiting.join(' and ')} at once outside an SDK combinator; native Promise.all, race, any and allSettled cannot record an all-group or selection. ${
            waiting.some((label) => label.startsWith('service operation ')) ? 'Await each service operation on its own: ctx.all and the other combinators take none' : 'Use ctx.all, ctx.allSettled, ctx.race or ctx.any'
          }`,
        ),
      );
    }
  }

  /**
   * A scope opens after a checkpoint of the task's earlier commands, and a
   * checkpoint cannot carry a command that closes the turn. Refuses, before
   * anything is sent, a scope this task would open after one.
   */
  #checkScopeOpenings(): void {
    let closer: string | null = null;
    for (const entry of this.#outbox) {
      const type = entry.activation === this.#activation && entry.checkpointed !== true && entry.step.kind === 'command' ? entry.step.command.type : null;
      if (type !== null && type !== 'request_scope_cancellation' && NOT_CHECKPOINTABLE.has(type)) {
        closer = type;
      }
    }
    for (const slot of this.#slots) {
      if (slot.type === 'scope') {
        this.#checkScopeAfter(closer);
        continue;
      }
      const type = slotCommandType(slot);
      if (type !== null && type !== 'request_scope_cancellation' && (NOT_CHECKPOINTABLE.has(type) || type === 'a signal or condition wait')) {
        closer = type;
      }
    }
  }

  /** Refuses a scope opened after `closer`, a command a checkpoint cannot carry. */
  #checkScopeAfter(closer: string | null): void {
    if (closer !== null) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `a cancellation scope was opened after ${closer} in the same workflow task; Native opens a scope only after a checkpoint of the task's earlier commands, which cannot carry ${closer}. Open the scope before it, or after waiting for an activity or a timer`,
          'cancellation_scopes',
        ),
      );
    }
  }

  async #commit(): Promise<void> {
    if (this.#poisoned() || this.#disposed) {
      this.#slots = [];
      return;
    }
    if (!this.#checkSlots()) {
      return;
    }
    const slots = this.#slots;
    this.#slots = [];
    for (const [index, slot] of slots.entries()) {
      this.#reopenAsRecorded();
      if (slot.type === 'op' && slot.op.kind === 'signal' && !this.#opensAsRecorded() && this.#takeSignalAhead(slot.op)) {
        this.#decidedAhead = true;
        continue;
      }
      if (slot.type === 'scope') {
        if (this.#opensInNextTask() || this.#cannotOpen()) {
          this.#heldSlots = slots.slice(index);
          return;
        }
        await this.#commitScope(slot.scope);
        continue;
      }
      if (slot.type === 'local') {
        if (!(await this.#commitLocal(slot))) {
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
        if (slot.op.kind === 'signal') {
          this.#separate();
        }
        this.#commitOp(slot.op, this.#allocate());
        return true;
      case 'combinator':
        if (this.#refusesNewChild(slot.combinator.members.flatMap((member) => (member.group === null ? [member.op] : member.group.members.map((inner) => inner.op))))) {
          return false;
        }
        this.#commitCombinator(slot.combinator);
        return true;
      case 'request-cancel':
        this.#commitRequest(slot.scope);
        return true;
      case 'cancel-selection':
        this.#commitCancelSelection(slot.combinator, slot.member);
        return true;
      case 'condition-check':
        this.#checkCondition(slot);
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
    if (command['target_build'] !== undefined && this.#nextRecord() === undefined && this.#options.capabilities?.continue_as_new_target_build !== true) {
      // A recorded continuation replays on any worker; a new one needs the negotiated capability.
      this.#refuse(
        new WorkflowShapeError(
          'unsupported_capability',
          "continue-as-new with a target build needs the continue_as_new_target_build capability, which this worker's registration did not negotiate",
          'continue_as_new_target_build',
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
        event.event_type === 'WorkflowContinuedAsNew' && (event.payload['sequence'] === undefined || event.payload['sequence'] === sequence)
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
        this.#cancelledClose(event)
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
      { kind: 'command', sequence: null, command: failWorkflowCommand(error, error !== null && error === this.#timeoutInterruption) },
      null,
      (event) => (event.event_type === 'WorkflowFailed' || this.#cancelledClose(event) ? null : 'the workflow failed where history records otherwise'),
      () => {
        this.#closed = true;
      },
    );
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
        settle(slot.promise, false, error);
        this.#resettle = true;
        return true;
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
    settle(slot.promise, true, slot.read === undefined ? value : slot.read(value));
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
    if (recorded === undefined && this.#options.capabilities?.workflow_stream_directives !== true) {
      // A recorded directive replays on any Server; a new one needs a Server that applies it.
      this.#refuse(
        new WorkflowShapeError('unsupported_capability', `${slot.label} needs the Server's workflow_stream_directives capability, which it does not advertise`, 'workflow_stream_directives'),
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
    if (recorded === undefined && this.#options.capabilities?.signal_external_workflow !== true) {
      // A recorded signal replays on any Server; a new one needs the command.
      this.#refuse(
        new WorkflowShapeError('unsupported_capability', `${slot.label} needs the Server's signal_external_workflow capability, which it does not advertise`, 'signal_external_workflow'),
      );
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
  async #commitLocal(slot: Extract<Slot, { type: 'local' }>): Promise<boolean> {
    const recorded = this.#nextRecord();
    const base: Command = { type: 'record_local_activity', activity_type: slot.activityType, arguments: slot.args, ...slot.fields };
    const match = (sequence: number) => (event: HistoryEvent): string | null =>
      event.event_type === 'ActivityScheduled' && event.payload['sequence'] === sequence && isLocalRecord(event.payload) && event.payload['activity_type'] === slot.activityType
        ? null
        : `the workflow ran ${slot.label} at sequence ${sequence}, where history records ${recordedLabel(event)}`;
    if (recorded !== undefined) {
      if (recorded.event_type !== 'ActivityScheduled' || !isLocalRecord(recorded.payload) || recorded.payload['activity_type'] !== slot.activityType) {
        const at = recorded.payload['sequence'];
        this.#nondeterministic(`the workflow ran ${slot.label}, where history records ${recordedLabel(recorded)}`, typeof at === 'number' ? at : null, recorded.event_type);
        return false;
      }
      const sequence = this.#allocate();
      const local = { promise: slot.promise, activityType: slot.activityType, label: slot.label, acknowledged: false };
      this.#locals.set(sequence, local);
      this.#push({ kind: 'command', sequence, command: base }, sequence, match(sequence), (event) => {
        local.acknowledged = true;
        this.#checkArguments('local activity', slot.activityType, sequence, slot.args, event);
      });
      return true;
    }
    const run = this.#routes?.runLocalActivity;
    if (run === undefined) {
      // A query or update validation replays without running anything; the
      // call stays pending at the frontier, as a side effect's would not.
      return true;
    }
    if (this.#options.capabilities?.local_activities?.supported !== true) {
      this.#refuse(
        new WorkflowShapeError('unsupported_capability', `${slot.label} needs the Server's local_activities capability, which it does not advertise`, 'local_activities'),
      );
      return false;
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
    this.#dueLocals.push({ slot, sequence, command: base, run });
    return this.#dueLocals.length > 1 || this.#aheadOfLocals() || (await this.#runDueLocal());
  }

  /**
   * Whether this task still has something to apply that history lists before
   * the outcome of a local activity it runs: events that arrived with the
   * task, and the signal it was leased for. A replay applies them first, so the
   * activity waits for them too. An update isn't among them: it's recorded with
   * the task's commands, after the activity.
   */
  #aheadOfLocals(): boolean {
    const rest = this.#history.slice(this.#cursor);
    if (this.#runRequest !== null || this.#scopes.some((scope) => this.#scopePending(scope)) || rest.some((event) => CANCELLATION_EVENTS.has(event.event_type))) {
      return false; // a cancellation is delivered at the step that waits for it
    }
    return rest.length > 0 || this.#claim?.kind === 'signal';
  }

  /** Runs the local activity that was called first, and settles it; false when the run was disposed meanwhile. */
  async #runDueLocal(): Promise<boolean> {
    const { slot, sequence, command, run } = this.#dueLocals.shift() as DueLocal;
    const report = await run({ sequence, activity_type: slot.activityType, arguments: [...slot.args], ...slot.fields });
    if (this.#disposed) {
      return false;
    }
    const fields = localReportFields(report);
    Object.assign(command, fields);
    if (fields['outcome'] === 'completed') {
      settle(slot.promise, true, this.#recordedValue(fields['result']));
    } else {
      const eventType = fields['outcome'] === 'timed_out' ? 'ActivityTimedOut' : 'ActivityFailed';
      settle(slot.promise, false, recordedActivityFailure(eventType, localFailurePayload(fields), slot.activityType, (value) => this.#recordedValue(value)));
    }
    this.#resettle = true;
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
    if (turns === undefined || turns.readOnly === true || turn === undefined || turn.history_end_sequence !== null || this.#nextRecord() !== undefined) {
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
    if (op.kind === 'activity' && op.fields['worker_session'] !== undefined && this.#options.capabilities?.worker_sessions !== true && this.#nextRecord() === undefined) {
      // A recorded session activity replays on any worker; a new one needs
      // workerSessions on the workflow worker and Server support.
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_capability',
          `${op.label} runs in a worker session, which needs workerSessions on the workflow worker and a Server that supports worker_sessions`,
          'worker_sessions',
        ),
      );
    }
    if (op.kind === 'child' && op.fields['retry_policy'] !== undefined && this.#options.capabilities?.child_workflow_retry_policy !== true && this.#nextRecord() === undefined) {
      // A recorded child replays on any Server; a new one needs the field.
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_capability',
          `${op.label} sets a retry policy, which needs the Server's child_workflow_retry_policy capability; it does not advertise it`,
          'child_workflow_retry_policy',
        ),
      );
    }
    if (op.kind === 'service' && this.#options.capabilities?.service_operations !== true && this.#nextRecord() === undefined) {
      // A recorded call replays on any Server; a new one needs the command.
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_capability',
          `${op.label} needs the start_service_operation command, which the Server does not advertise`,
          'start_service_operation',
        ),
      );
    }
    op.seq = sequence;
    this.#ops.set(sequence, op);
    const scopeId = op.scope.root ? null : op.scope.id;
    const command: Command = { type: COMMAND_TYPE[op.kind], ...op.fields, ...this.#memberDeadline(op), ...this.#scopeField(op.scope), ...(op.frame ?? {}) };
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
      if (op.kind === 'activity') {
        this.#checkArguments('activity', op.fields['activity_type'], sequence, op.fields['arguments'], event);
      }
      if (op.kind === 'condition') {
        this.#openConditions.set(sequence, op);
        const condition = op.condition as ConditionState;
        condition.fixedDeadline = event.payload['deadline_policy'] === 'occurrence';
        // The recorded wait says which rule for the clock it follows, also when it opens again.
        op.fields['condition_wait_occurrence_id'] = event.payload['condition_wait_occurrence_id'];
        condition.fields['condition_wait_occurrence_id'] = event.payload['condition_wait_occurrence_id'];
      }
      this.#takeBufferedSignal(op);
    });
  }

  /**
   * The time limit of a condition in a combinator. The Server opens such a wait
   * again with less time only if its first opening fixed the deadline. An
   * opening without that, from SDK 0.6.1 and earlier or an older Server, opens
   * again with its whole limit, and the limit starts again.
   */
  #memberDeadline(op: OpState): Record<string, unknown> {
    const { condition } = op;
    if (condition === null || condition.timeout === null || op.frame === null) {
      return {};
    }
    if (!op.reopen) {
      condition.fixedDeadline = this.#options.capabilities?.condition_wait_occurrence_deadline === true;
    }
    return condition.fixedDeadline
      ? { deadline_policy: 'occurrence', condition_wait_timeout_budget_seconds: condition.timeout }
      : { timeout_seconds: condition.timeout };
  }

  /**
   * Refuses a new child that reserves timeout cleanup when the Server does
   * not advertise it. A recorded child replays on any Server.
   */
  #refusesNewChild(ops: ReadonlyArray<OpState | null>): boolean {
    const reserves = ops.some((op) => op !== null && op.kind === 'child' && op.fields['timeout_cleanup_seconds'] !== undefined);
    if (!reserves || this.#options.capabilities?.timeout_cleanup === true || this.#nextRecord() !== undefined) {
      return false;
    }
    this.#refuse(
      new WorkflowShapeError('unsupported_capability', "a child's timeoutCleanupSeconds needs the Server's timeout_cleanup capability, which it does not advertise", 'timeout_cleanup'),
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
      if (!deepEqual(authored, payload[field])) {
        return `${op.label} at sequence ${sequence} has ${field} ${JSON.stringify(authored)}, where history records ${JSON.stringify(payload[field])}`;
      }
    }
    return null;
  }

  /**
   * Whether history records that the next wait was sent, as SDK 0.5.6 and
   * earlier did although its signal was there. It then goes on as recorded.
   * {@link #separate} keeps a later wait from looking like it.
   */
  #opensAsRecorded(): boolean {
    const recorded = this.#nextRecord();
    return recorded?.event_type === 'SignalWaitOpened' && raceOpenedBy(recorded) === null;
  }

  /** Records an empty side effect if the last wait or race was decided without a record, and nothing was recorded since. */
  #separate(): void {
    if (this.#decidedAhead) {
      const sequence = this.#allocate();
      this.#push({ kind: 'command', sequence, command: { type: 'record_side_effect', result: null } }, sequence, (event) =>
        event.event_type === 'SideEffectRecorded' ? null : `the workflow went on after a signal that had already arrived, where history records ${event.event_type}`,
      );
    }
  }

  /**
   * Takes back a race that was committed and not sent, because a signal that
   * is applied after the outcome that led to the race already decides it. A
   * race that is already decided starts nothing. Returns false for a race
   * that history records as sent.
   */
  #withdrawRace(race: CombinatorState, decided = true): boolean {
    const { base, span, before } = race;
    if (race.type !== 'selection' || race.winner !== null || base === null || before === null) {
      return false;
    }
    const sent = this.#outbox.slice(-span);
    if (sent.length !== span || sent.some((entry, index) => entry.sequence !== base + index || entry.activation !== this.#activation)) {
      return false;
    }
    if (this.#history.slice(this.#cursor).some((event) => this.#isRecord(event) && raceOpenedBy(event) === race.id)) {
      return false;
    }
    this.#outbox.splice(-span);
    this.#authored = before.authored;
    this.#live = before.live;
    this.#selections.delete(race.id as string);
    race.base = null;
    race.id = null;
    for (const { op, group } of race.members) {
      if (group !== null) {
        group.base = null;
        group.id = null;
      }
      for (const each of group === null ? [op] : group.members.map((leaf) => leaf.op)) {
        if (each !== null) {
          this.#ops.delete(each.seq as number);
          each.seq = null;
          each.frame = null;
        }
      }
    }
    this.#decidedAhead ||= decided;
    return true;
  }

  /**
   * A signal that this task's history has, but that a later task applies, may
   * decide the race that the workflow waits for. Then the race isn't sent: the
   * signal's own task follows at once, and the race begins there.
   */
  #holdRace(): void {
    if (this.#heldSlots.length > 0 || this.#completion !== null || this.#closed || this.halted) {
      return;
    }
    const race = [...this.#selections.values()].at(-1);
    if (race === undefined || race.done || race.winner !== null || !this.#awaitsSignal(race)) {
      return;
    }
    if (this.#withdrawRace(race, false)) {
      this.#heldSlots = [{ type: 'combinator', combinator: race }];
    }
  }

  /** Whether history has a signal that a member of the race can use, and that isn't applied yet. */
  #awaitsSignal(race: CombinatorState): boolean {
    const waiting = new Set<unknown>();
    for (const { event_type: type, payload } of this.#history) {
      if (type === 'UpdateAccepted') {
        waiting.add(payload['update_id']);
      } else if (type === 'UpdateApplied' || type === 'UpdateCompleted' || type === 'UpdateFailed') {
        waiting.delete(payload['update_id']);
      }
    }
    if (waiting.size > 0) {
      // The Server delivers an update first, and it takes a sequence of its own.
      return false;
    }
    return this.#history.some((event) => {
      if (event.event_type !== 'SignalReceived' || this.#appliedSignals.has(String(event.payload['signal_id']))) {
        return false;
      }
      const name = String(event.payload['signal_name']);
      if (this.#definition?.signals.includes(name) !== true) {
        // The Server delivers only a declared signal without an open wait.
        return false;
      }
      if (this.#signalHandlers.has(name)) {
        return race.members.some(({ op }) => op?.kind === 'condition');
      }
      const wait = this.#waitForClaim(event);
      return race.members.some(({ op }) => op?.fields['signal_name'] === name) && (wait === undefined || this.#passesSignalOn(wait) || wait.combinator === race);
    });
  }

  /** Workflow code awaits a member that lost its race and never started, or a wait that lost: it starts now, as a call of its own. */
  #startLoser(op: OpState): void {
    watch(op.promise, null);
    const next = this.#nextRecord()?.payload;
    if (inspect(op.promise).settled || this.halted || (op.seq !== null && next?.['operation_sequence'] === op.seq)) {
      // SDK 0.5.6 and earlier waited for a wait that lost, and the run's cancellation was delivered there.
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
          settle(group.handle, false, new CancelledError(`${group.label} was not started: its cancellation scope was cancelled`, group.scope.id, group.scope.reason));
          return;
        }
        this.#slots.push({ type: 'combinator', combinator: group });
        group.scope.combinators.add(group);
        this.#waitables.add({ promise: group.handle, label: group.label });
      },
      () => undefined,
    );
  }

  #commitCombinator(combinator: CombinatorState): void {
    const sent = combinator.members.filter((member) => !member.held);
    if (sent.length === 0 || (combinator.type === 'selection' && sent.length < combinator.members.length)) {
      // A wait that already held settled the selection (or the whole group)
      // without a command; the other members are never sent.
      return;
    }
    if (combinator.policy === 'cancel_remaining') {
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
    if (combinator.type === 'selection') {
      this.#separate();
    }
    combinator.before = { authored: this.#authored, live: this.#live };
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
    ops.forEach((op, index) => {
      this.#commitOp(op, index === 0 ? base : this.#allocate());
    });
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
    for (const other of this.#scopes) {
      other.taskUsed ||= other.requestSent && !other.delivered;
    }
    const sequence = this.#allocate();
    scope.seq = sequence;
    const parent = scope.parent as ScopeState;
    const parentId = parent.root ? 'root' : (parent.id as string);
    const recorded = this.#lookahead('CancellationScopeOpened', (payload) => payload['sequence'] === sequence);
    if (recorded !== undefined) {
      scope.id = String(recorded.payload['scope_id']);
      if (scope.shieldedByBody) {
        // 0.5.0 and earlier opened a scope inside a shield like any other.
        scope.shieldParent = recorded.payload['shield_parent'] === true;
      }
    } else {
      const routes = this.#routes;
      if (routes === undefined) {
        throw new Error('opening a cancellation scope needs workflow-task routes');
      }
      await this.#checkpoint(routes);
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

  /**
   * Native opens a scope at the next sequence it has recorded, so the
   * commands this task authored before the scope are committed first. The
   * completion then leaves them out. An earlier attempt of the task may have
   * committed some of them already: history records those, and the Server
   * refuses them a second time.
   */
  async #checkpoint(routes: WorkflowTaskRoutes, entries: readonly OutboxEntry[] = this.#outbox): Promise<void> {
    const prefix = this.#unrecordedCommands().filter((entry) => entries.includes(entry));
    if (prefix.length === 0) {
      return;
    }
    const first = prefix[0] as OutboxEntry;
    if (routes.checkpoint === undefined || first.sequence === null) {
      throw new Error('opening a cancellation scope after other steps needs the checkpoint route');
    }
    const commands = prefix.map((entry) => (entry.step as Extract<Step, { kind: 'command' }>).command);
    const checkpointId = `ts:scope-prefix:${first.sequence}`;
    await routes.checkpoint({ checkpoint_id: checkpointId, start_sequence: first.sequence, commands });
    for (const entry of prefix) {
      entry.checkpointed = true;
    }
    this.#outbox.push({
      step: {
        kind: 'route',
        route: 'cancellation-scopes/checkpoint',
        checkpoint_id: checkpointId,
        start_sequence: first.sequence,
        commands: prefix.map((entry) => ({ sequence: entry.sequence as number, command: (entry.step as Extract<Step, { kind: 'command' }>).command })),
      },
      sequence: null,
      activation: this.#activation,
      auto: true,
      match: () => null,
    });
  }

  /** This task's commands that neither history nor a checkpoint has yet. */
  #unrecordedCommands(): OutboxEntry[] {
    const recorded = this.#recordedThrough();
    return this.#outbox.filter(
      (entry) =>
        entry.activation === this.#activation &&
        entry.auto !== true &&
        entry.checkpointed !== true &&
        entry.step.kind === 'command' &&
        (entry.sequence === null || entry.sequence > recorded),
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
    if (this.#history.some((event) => event.event_type === 'CancellationScopeRequested' && event.payload['scope_id'] === scopeId)) {
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `a cancellation scope was opened right after scope.cancel() on a scope whose cancellation was already requested, which leaves the run without a next task on Native. Open the scope before scope.cancel(), or after waiting for an activity or a timer`,
          'cancellation_scopes',
        ),
      );
    }
    return true;
  }

  /**
   * Whether this is a replay without routes, such as a query's, and history
   * doesn't have the scope that comes next: either history ends before it, or
   * it records another step there.
   */
  #cannotOpen(): boolean {
    if (this.#routes !== undefined) {
      return false;
    }
    const sequence = this.#peekSequence();
    if (this.#lookahead('CancellationScopeOpened', (payload) => payload['sequence'] === sequence) !== undefined) {
      return false;
    }
    const recorded = this.#nextRecord();
    if (recorded !== undefined) {
      this.#nondeterministic(`the workflow opened a cancellation scope at sequence ${sequence}, where history records ${recorded.event_type}`, sequence, recorded.event_type);
    }
    return true;
  }

  /** The highest sequence of a step that history records, or 0. */
  #recordedThrough(): number {
    let last = 0;
    for (const event of this.#history) {
      const sequence = event.payload['sequence'];
      if (typeof sequence === 'number' && sequence > last && this.#isRecord(event)) {
        last = sequence;
      }
    }
    return last;
  }

  #commitRequest(scope: ScopeState): void {
    scope.requestSent = true;
    const sequence = this.#allocate();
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
    const receipt = (event: HistoryEvent): boolean =>
      event.event_type === 'SelectionOperationCancelled' &&
      event.payload['selection_group_id'] === combinator.id &&
      event.payload['member_key'] === member.key &&
      event.payload['member_index'] === member.index &&
      event.payload['operation_identity'] === op.identity;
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
      match,
      ...(onAck === undefined ? {} : { onAck }),
      ...(unrecorded === undefined ? {} : { unrecorded }),
    });
  }

  /** A reply the Server confirms with events replay does not match: an update outcome or a condition resolution. */
  #pushReply(step: Step, sequence: number | null): void {
    this.#outbox.push({ step, sequence, activation: this.#activation, auto: true, match: () => null });
  }

  #acknowledge(): void {
    while (this.#outbox.length > 0 && this.#cursor < this.#history.length) {
      const event = this.#history[this.#cursor] as HistoryEvent;
      if (!this.#isRecord(event) || this.#deliveredAhead(event)) {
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

  // ----------------------------------------------------- scope delivery

  /**
   * Where a cancellation interrupts the workflow: the call or combinator it
   * is waiting on in `scope` (and, with `descend`, its unshielded
   * descendants). Workflow code waits on at most one durable thing at a time
   * outside combinators, so there is at most one candidate; the lowest
   * sequence wins if a side-effect `.then` adds another.
   *
   * A condition wait that opened again is awaited at its latest opening.
   * `recorded` is the sequence of a delivery in history, which may name an
   * earlier opening: SDK 0.4.3 and earlier always chose the first one, and
   * Native accepted it if the wait closed after the request.
   */
  #boundary(scope: ScopeState, descend: boolean, recorded: unknown = null): Boundary | null {
    let best: Boundary | null = null;
    let order = Number.POSITIVE_INFINITY;
    const consider = (at: number, boundary: Boundary): void => {
      if (at < order) {
        order = at;
        best = boundary;
      }
    };
    const visit = (current: ScopeState): void => {
      for (const op of current.ops) {
        const closed = op.condition !== null && op.condition.current !== op;
        const boundary = closed && op.seq !== recorded ? null : opBoundary(op);
        if (boundary !== null) {
          consider(op.seq as number, boundary);
        }
      }
      for (const combinator of current.combinators) {
        const boundary = combinatorBoundary(combinator);
        if (boundary !== null) {
          consider(combinator.base as number, boundary);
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
    return best;
  }

  #admitBoundary(boundary: Boundary, owner: string): void {
    const kinds = this.#options.capabilities?.cancellation_scopes?.delivery_call_kinds ?? DEFAULT_DELIVERY_CALL_KINDS;
    let refusal: string | null = null;
    if (boundary.call_kind === 'service_operation') {
      if (this.#options.capabilities?.service_operation_cancellation !== true) {
        refusal = 'the Server does not advertise nexus_cooperative_cancellation';
      }
    } else if (!kinds.includes(boundary.call_kind)) {
      refusal = `the Server does not deliver at a ${boundary.call_kind} await (delivery_call_kinds)`;
    } else if (boundary.combinator?.type === 'group' && boundary.combinator.members.some((member) => member.op?.kind === 'child')) {
      refusal = 'Native does not deliver at a parallel group that holds a child workflow';
    }
    if (refusal !== null) {
      throw this.#poison(
        new WorkflowShapeError('unsupported_delivery_boundary', `the cancellation of ${owner} reached a ${boundary.call_kind} await; ${refusal}`, 'cancellation_scopes'),
      );
    }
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

  /** Whether `event`, a cancellation fence, belongs to the run delivery recorded right after it. */
  #fencedByRunDelivery(event: HistoryEvent): boolean {
    const sequence = event.payload['sequence'];
    if (typeof sequence !== 'number' || event.payload['cancellation_scope'] !== undefined) {
      return false;
    }
    for (let index = this.#cursor; index < this.#history.length; index++) {
      const next = this.#history[index] as HistoryEvent;
      if (!this.#isRecord(next) && RUN_DELIVERY_FENCES.has(next.event_type)) {
        continue;
      }
      if (next.event_type !== 'CooperativeCancellationDelivered') {
        return false;
      }
      const within = (start: unknown, span: unknown): boolean =>
        typeof start === 'number' && sequence >= start && sequence < start + (typeof span === 'number' ? span : 1);
      return within(next.payload['sequence'], next.payload['sequence_span']) || within(next.payload['operation_sequence'], next.payload['operation_sequence_span']);
    }
    return false;
  }

  /** Whether the run's cancellation is still to be delivered and nothing holds it back. */
  #runCancellationWaits(): boolean {
    return this.#runRequest !== null && !this.#runRequest.delivered && this.#shields.size === 0;
  }

  /**
   * Whether a cancellation is to be delivered before the steps of this task.
   * Native refuses most steps of a run that is being cancelled, in the root as
   * in a scope, so neither waits until they are sent. It also offers the task
   * for a scope's delivery only once, so if that task opened a scope, the
   * delivery can't wait for another one.
   */
  #cancellationAhead(): boolean {
    return this.#runCancellationWaits() || this.#scopes.some((scope) => (this.#runRequest !== null || scope.taskUsed) && this.#scopePending(scope));
  }

  /** Where the run's cancellation interrupts the workflow. */
  #runBoundary(recorded: unknown = null): UnsentBoundary | null {
    return this.#unsentBoundary(this.#boundary(this.rootScope, false, recorded));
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
    const before = this.#outbox.slice(0, at).filter((entry) => !isSent(entry)).length;
    if (boundary.combinator === null) {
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
    // The frontier. A delivery after the claim was applied would land after
    // it in history, so it waits for the next task.
    // A query replays without routes and leaves the delivery to a task.
    if (this.#completion !== null || this.#routes === undefined) {
      return 'none';
    }
    if (this.#outbox.length > 0) {
      return this.#deliverBeforeSteps();
    }
    if (this.#claimApplied) {
      return 'none';
    }
    return this.#deliverPending();
  }

  /**
   * At the frontier, delivers the run's cancellation while steps of this task
   * are unsent. Native refuses most steps of a run that has yet to observe
   * its cancellation, so the step the workflow waits on isn't sent: the
   * delivery takes its place. Steps before it are sent first, by themselves,
   * and Native then offers another task for the delivery.
   */
  #deliverBeforeSteps(): 'none' | Promise<Delivery> {
    for (const scope of this.#scopes) {
      const waiting = this.#scopePending(scope) ? this.#unsentBoundary(this.#boundary(scope, true)) : null;
      if (waiting === null || waiting.at < 0) {
        continue;
      }
      // Steps of the scope that follow the wait would have to go with it, so they are sent as before.
      if (this.#claimApplied || this.#outbox.length - waiting.at > waiting.boundary.sequence_span) {
        return 'none';
      }
      if (waiting.before > 0) {
        return scope.taskUsed && this.#runRequest === null ? this.#deliverAfterCheckpoint(scope, waiting) : this.#holdFrom(waiting.at);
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
      return this.#claimApplied || boundary.sequence === null ? 'none' : this.#deliverRun(boundary, null);
    }
    if (before > 0) {
      return this.#holdFrom(at);
    }
    if (this.#claimApplied) {
      return 'none';
    }
    if (boundary.sequence_span > 1 && this.#outbox.length - at > boundary.sequence_span) {
      // Native counts an unsent group as one step, which would renumber the steps after it.
      return 'none';
    }
    return this.#deliverRun(boundary, null, true);
  }

  /** Sends the steps before the wait by themselves and delivers in this task, because Native won't offer another one. */
  async #deliverAfterCheckpoint(scope: ScopeState, { boundary, at }: UnsentBoundary): Promise<Delivery> {
    const before = this.#outbox.slice(0, at);
    const closer = before.find((entry) => !isSent(entry) && entry.auto !== true && entry.step.kind === 'command' && NOT_CHECKPOINTABLE.has(entry.step.command.type));
    if (closer !== undefined) {
      const { type } = (closer.step as Extract<Step, { kind: 'command' }>).command;
      throw this.#poison(
        new WorkflowShapeError(
          'unsupported_operation',
          `${type} was called after scope.cancel() and before the next await in that scope, in the workflow task that also opened another scope. Call it before scope.cancel(), or after waiting for an activity or a timer`,
          'cancellation_scopes',
        ),
      );
    }
    await this.#checkpoint(this.#routes as WorkflowTaskRoutes, before);
    return await this.#deliverScope(scope, boundary, null, true);
  }

  /** Keeps the steps from `at` on for the next task, which delivers in their place. */
  #holdFrom(at: number): 'none' {
    this.#deliveryHeld = true;
    for (const entry of this.#outbox.slice(at)) {
      entry.activation = this.#activation + 1;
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
    if (event === undefined || this.#outbox.length > 0 || !isOutsideOutcome(event)) {
      return null;
    }
    for (let index = this.#cursor + 1; index < this.#history.length; index++) {
      const later = this.#history[index] as HistoryEvent;
      if (DELIVERY_EVENTS.has(later.event_type)) {
        const boundary = this.#awaitedDelivery(later);
        return boundary !== null && this.#ends(boundary, event) ? later : null;
      }
      if (this.#isRecord(later)) {
        return null;
      }
    }
    return null;
  }

  /**
   * The scope whose requested cancellation is still undelivered where `event`,
   * an outcome no task has continued from, would end its wait. The request
   * came first, so the workflow sees the cancellation. Continuing instead
   * could lose it: Native may have offered only this task for the delivery.
   */
  #overtakenScope(event: HistoryEvent | undefined): { scope: ScopeState; boundary: Boundary } | null {
    if (event === undefined || this.#routes === undefined || this.#completion !== null || this.#outbox.length > 0 || !isOutsideOutcome(event)) {
      return null;
    }
    for (const scope of this.#scopes) {
      const boundary = this.#scopePending(scope) ? this.#boundary(scope, true) : null;
      if (boundary !== null && this.#ends(boundary, event)) {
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
    if (event === undefined || this.#routes === undefined || this.#completion !== null || this.#outbox.length > 0 || !isOutsideOutcome(event)) {
      return null;
    }
    const boundary = this.#heldRunBoundary(this.#cursor + 1) ?? this.#overtakenRunBoundary();
    return boundary !== null && this.#ends(boundary, event) ? this.#deliverRun(boundary, null) : null;
  }

  /**
   * The wait that still has to see the run's cancellation although its outcome
   * is next in history: the request came first, and no task has gone on from
   * the outcome. If the workflow took the outcome and had no further step, it
   * would never learn of the cancellation.
   *
   * Native refuses the delivery at a group or selection that holds a child or
   * a condition (durable-workflow/server#2049). There the workflow takes the
   * outcome, and its next step sees the cancellation.
   *
   * The same goes for a step that started after a scope had seen its
   * cancellation: that is a cleanup, in a shield or started by SDK 0.4.4 or
   * earlier, and what it achieved counts.
   */
  #overtakenRunBoundary(): Boundary | null {
    if (!this.#runCancellationWaits() || this.#history.slice(this.#cursor + 1).some((later) => this.#isRecord(later))) {
      return null;
    }
    const boundary = this.#boundary(this.rootScope, false);
    const deliverable = boundary?.combinator == null || boundaryOps(boundary).every((op) => op.kind === 'activity' || op.kind === 'timer');
    if (boundary === null || !deliverable) {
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
   *
   * `from` is the index of the first event to look at for a later step. SDK
   * 0.4.8 and earlier went on with the outcome, and a run that did keeps that
   * order: its history records a later step, or the delivery elsewhere.
   */
  #heldRunBoundary(from: number): Boundary | null {
    const boundary = this.#runCancellationWaits() ? this.#boundary(this.rootScope, false) : null;
    if (boundary === null || !boundaryOps(boundary).some((op) => op.fields['cancellation_policy'] === 'wait_cancellation_completed' && this.#askedToStop(op))) {
      return null;
    }
    const later = this.#history.slice(from).find((event) => this.#isRecord(event));
    if (later === undefined) {
      return boundary;
    }
    return later.event_type === 'CooperativeCancellationDelivered' && this.#boundaryMatches(later.payload, boundary, boundary.sequence ?? (later.payload['sequence'] as number)) ? boundary : null;
  }

  /** Whether history records that the run's cancellation asked the activity or child to stop. */
  #askedToStop(op: OpState): boolean {
    const requestId = this.#runRequest?.requestId;
    return this.#history.some(
      ({ event_type: type, payload }) =>
        payload['sequence'] === op.seq &&
        ((type === 'ActivityCancelled' && payload['workflow_command_id'] === requestId) || (type === 'ChildCancellationRequested' && payload['parent_request_id'] === requestId)),
    );
  }

  /** Whether `event`, just taken from history, fences the wait at which Native holds the run's delivery. */
  #fencedByHeldDelivery(event: HistoryEvent): boolean {
    const held = event.payload['cancellation_scope'] === undefined ? this.#heldRunBoundary(this.#cursor) : null;
    return held !== null && boundaryOps(held).some((op) => op.seq === event.payload['sequence']);
  }

  /** The boundary that `delivery` names, if the workflow waits there now with that cancellation pending. */
  #awaitedDelivery(delivery: HistoryEvent): Boundary | null {
    const { payload } = delivery;
    let boundary: Boundary | null = null;
    if (delivery.event_type === 'CooperativeCancellationDelivered') {
      boundary = this.#runCancellationWaits() ? this.#boundary(this.rootScope, false, payload['sequence']) : null;
    } else {
      const scope = this.#scopes.find((candidate) => candidate.id === payload['scope_id']);
      boundary = scope !== undefined && this.#scopePending(scope) ? this.#boundary(scope, true, payload['sequence']) : null;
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
      return this.#outbox.length === 0 ? this.#deliverRecordedScope(event) : this.#deliverRecordedUnsent(event);
    }
    if (event.event_type === 'CooperativeCancellationDelivered') {
      return this.#deliverRecordedRun(event);
    }
    return 'none';
  }

  /** Replays a recorded scope delivery, which must find the scope's pending cancellation waiting. */
  #deliverRecordedScope(event: HistoryEvent): 'none' | Promise<Delivery> {
    const scope = this.#scopes.find((candidate) => candidate.id === event.payload['scope_id']);
    const boundary = scope === undefined ? null : this.#boundary(scope, true, event.payload['sequence']);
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
    const waiting = scope !== undefined && this.#scopePending(scope) ? this.#unsentBoundary(this.#boundary(scope, true, event.payload['sequence'])) : null;
    return scope === undefined || waiting === null || waiting.at < 0 || waiting.before > 0 ? 'none' : this.#deliverScope(scope, waiting.boundary, event, true);
  }

  /** Replays a recorded run delivery, which must find the run's pending cancellation waiting. */
  #deliverRecordedRun(event: HistoryEvent): 'none' | Promise<Delivery> {
    const at = this.#runCancellationWaits() ? this.#runBoundary(event.payload['sequence']) : null;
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
      if (!this.#scopePending(scope)) {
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
    if (!unsent) {
      this.#admitBoundary(boundary, `scope ${scopeId}`);
    }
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
      this.#lookahead('CancellationScopeDelivered', (payload) => payload['scope_id'] === scopeId && payload['request_id'] === requestId) !== undefined;
    if (!delivered) {
      // A preparation history recorded without its delivery waits for a
      // child; delivering again reuses it.
      if (recorded !== null && this.#cursor + 1 < this.#history.length && this.#claimApplied) {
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
      if (recorded === null && !unsent && (await this.#readRecorded(uncertainOperations(scope, boundary, answer?.cancelled)))) {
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
    this.#push(
      { kind: 'route', route: 'cancellation-scopes/deliver', scope_id: scopeId, ...this.#boundaryFields(boundary, sequence) },
      sequence,
      (event) =>
        event.event_type === 'CancellationScopeDeliveryPrepared' && event.payload['scope_id'] === scopeId && this.#boundaryMatches(event.payload, boundary, sequence)
          ? null
          : `the workflow delivered the cancellation of scope ${scopeId} at sequence ${sequence}, where history records ${event.event_type}`,
    );
    const reason = new CancelledError(`cancellation scope ${scopeId} was cancelled`, scopeId, scope.reason);
    const deliver = (current: ScopeState): void => {
      current.delivered = true;
      for (const combinator of current.combinators) {
        if (!combinator.done) {
          combinator.done = true;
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
    return 'delivered';
  }

  /** Delivers the run's cancellation. `unsent` says that the outbox starts with the steps of `boundary`. */
  async #deliverRun(boundary: Boundary, recorded: HistoryEvent | null, unsent = false): Promise<Delivery> {
    const request = this.#runRequest as { requestId: string; reason: string | null; delivered: boolean; cause: 'cancellation' | 'timeout'; rootTimeout: boolean };
    if (!unsent) {
      this.#admitBoundary(boundary, 'the run');
    }
    const sequence = boundary.sequence ?? (recorded === null ? this.#peekSequence() : (recorded.payload['sequence'] as number));
    if (recorded !== null && !this.#boundaryMatches(recorded.payload, boundary, sequence)) {
      this.#nondeterministic(
        `the workflow would deliver the run's cancellation at a ${boundary.call_kind} await at sequence ${sequence}, where history records a ${String(recorded.payload['call_kind'])} boundary at sequence ${String(recorded.payload['sequence'])}`,
        typeof recorded.payload['sequence'] === 'number' ? recorded.payload['sequence'] : null,
        recorded.event_type,
      );
      return 'none';
    }
    if (recorded === null) {
      const routes = this.#routes;
      if (routes?.deliverRunCancellation === undefined) {
        throw new Error("delivering the run's cancellation needs workflow-task routes");
      }
      const uncertain = unsent || boundary.combinator === null ? [] : uncertainMembers(boundary.combinator);
      const answer = await routes.deliverRunCancellation({
        request_id: request.requestId,
        sequence,
        call_kind: boundary.call_kind,
        sequence_span: boundary.sequence_span,
        operation_sequence: boundary.operation_sequence,
        operation_sequence_span: boundary.operation_sequence_span,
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
    const unsentAt = this.#outbox.findIndex((entry) => !isSent(entry));
    const following = this.#outbox.splice(unsentAt < 0 ? this.#outbox.length : unsentAt);
    this.#push(
      { kind: 'route', route: 'deliver-cancellation', ...this.#boundaryFields(boundary, sequence) },
      sequence,
      (event) =>
        event.event_type === 'CooperativeCancellationDelivered' && this.#boundaryMatches(event.payload, boundary, sequence)
          ? null
          : `the workflow delivered the run's cancellation at sequence ${sequence}, where history records ${event.event_type}`,
    );
    this.#outbox.push(...following);
    request.delivered = true;
    const reason = new CancelledError(
      request.cause === 'timeout' ? "the workflow run's work deadline passed" : 'the workflow run was cancelled',
      'root',
      request.reason,
      request.cause,
    );
    if (request.rootTimeout) {
      this.#timeoutInterruption = reason;
    }
    this.#cancelAtBoundary(boundary, reason, unsent);
    this.rootScope.controller.abort(reason);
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
      this.#history.push(event);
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
    for (const op of members?.map((member) => member.op) ?? [boundary.op]) {
      if (op !== null && op.seq !== null && this.#ops.get(op.seq) === op) {
        this.#ops.delete(op.seq);
      }
    }
    if (combinator !== null && combinator.id !== null) {
      this.#selections.delete(combinator.id);
    }
    this.#outbox.splice(this.#outbox.findIndex((entry) => entry.sequence === boundary.sequence && !isSent(entry)), boundary.sequence_span);
    if (this.#outbox.every(isSent)) {
      this.#authored = last;
      this.#live = null;
    }
  }

  /** Cancels what the run's cancellation is delivered at: Native fences only the boundary; other calls keep running. */
  #cancelAtBoundary(boundary: Boundary, reason: CancelledError, unsent: boolean): void {
    if (boundary.combinator !== null) {
      boundary.combinator.done = true;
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
      if (op.condition.current !== null) {
        this.#openConditions.delete(op.condition.current.seq as number);
      }
      op.condition.done = true;
      op.condition.current = null;
    }
    settle(op.promise, false, reason);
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
    const produced = this.#outbox.filter((entry) => entry.auto !== true);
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
   * The steps this task sends. Native creates no task for a completion of
   * only side effects and version markers, which would strand the run, so
   * those wait for the next task's blocking or terminal command. Items of a
   * workflow stream go out at once, because someone is reading along.
   */
  #taskSteps(): Step[] {
    const entries = this.#outbox.filter((entry) => entry.activation === this.#activation && entry.checkpointed !== true);
    if (
      this.#completion === null &&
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
const PARENT_CLOSE_POLICIES: ReadonlySet<string> = new Set(['abandon', 'request_cancel', 'request_cancellation', 'terminate']);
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
  ['condition-check', 'open_condition_wait'],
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
  const { span } = combinator;
  return combinator.type === 'group'
    ? { call_kind: 'parallel', sequence: combinator.base, sequence_span: span, operation_sequence: null, operation_sequence_span: 1, op: null, combinator }
    : { call_kind: 'selection_handle', sequence: null, sequence_span: 1, operation_sequence: combinator.base, operation_sequence_span: span, op: null, combinator };
}

/** The calls that `boundary` waits for, those of nested groups included. */
function boundaryOps(boundary: Boundary): OpState[] {
  const of = (combinator: CombinatorState): OpState[] => combinator.members.flatMap((member) => (member.group !== null ? of(member.group) : member.op !== null ? [member.op] : []));
  return boundary.combinator === null ? (boundary.op === null ? [] : [boundary.op]) : of(boundary.combinator);
}

/** How the recorded scheduling of an op differs from the op in what its kind schedules, or null. */
function opKindMismatch(op: OpState, sequence: number, payload: Record<string, unknown>): string | null {
  switch (op.kind) {
    case 'activity':
      return activityMismatch(op, sequence, payload);
    case 'timer':
      return payload['delay_seconds'] === op.fields['delay_seconds']
        ? null
        : `the workflow started ${op.label}, where history records a ${String(payload['delay_seconds'])}-second timer`;
    case 'signal':
      return signalWaitMismatch(op, payload);
    case 'condition':
      return conditionWaitMismatch(op, payload);
    case 'child':
      return (payload['child_workflow_type'] ?? payload['workflow_type']) === op.fields['workflow_type']
        ? null
        : `the workflow started ${op.label}, where history records child workflow ${String(payload['child_workflow_type'] ?? payload['workflow_type'])}`;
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

/** How a recorded signal wait differs from the signal wait op, or null. */
function signalWaitMismatch(op: OpState, payload: Record<string, unknown>): string | null {
  if (payload['signal_name'] !== op.fields['signal_name']) {
    return `the workflow opened ${op.label}, where history records a wait for signal ${String(payload['signal_name'])}`;
  }
  return waitTimeoutMismatch(op, payload);
}

/**
 * The IDs of condition waits. A signal or an update that makes a wait true
 * moves `ctx.now()` on only for the waits recorded with the second form.
 */
const UNCLOCKED_CONDITION = 'ts:condition:v1:';
const CLOCKED_CONDITION = 'ts:condition:v2:';

/** A condition wait's ID without the rule it follows. */
function conditionOrdinal(occurrence: unknown): unknown {
  return typeof occurrence === 'string' && occurrence.startsWith(CLOCKED_CONDITION) ? UNCLOCKED_CONDITION + occurrence.slice(CLOCKED_CONDITION.length) : occurrence;
}

/** How a recorded condition wait differs from the condition wait op, or null. */
function conditionWaitMismatch(op: OpState, payload: Record<string, unknown>): string | null {
  for (const field of ['condition_key', 'condition_definition_fingerprint', 'condition_wait_occurrence_id']) {
    const same = field === 'condition_wait_occurrence_id' ? conditionOrdinal(payload[field]) === conditionOrdinal(op.fields[field]) : payload[field] === op.fields[field];
    if (!same) {
      return `the workflow opened ${op.label} with ${field} ${String(op.fields[field])}, where history records ${String(payload[field])}`;
    }
  }
  return op.reopen ? null : waitTimeoutMismatch(op, payload);
}

/** How a recorded wait's timeout differs from the op's, or null. */
function waitTimeoutMismatch(op: OpState, payload: Record<string, unknown>): string | null {
  if ((payload['timeout_seconds'] ?? null) !== (op.fields['timeout_seconds'] ?? null)) {
    return `the workflow opened ${op.label} with a ${String(op.fields['timeout_seconds'] ?? 'no')} second timeout, where history records ${String(payload['timeout_seconds'] ?? 'none')}`;
  }
  return null;
}

/**
 * The step and execution of each remote activity's recorded `ActivityFailed`,
 * by the `ActivityFailure` that settled its call. A failure that escapes the
 * workflow names its step on `fail_workflow`.
 */
const failedActivities = new WeakMap<ActivityFailure, { sequence: number; executionId: string }>();

/** How many `cause` links {@link failedActivityBoundary} follows. */
const MAX_CAUSE_DEPTH = 32;

/**
 * The recorded activity failure `error` is or wraps through its `cause`
 * chain, as a `fail_workflow` boundary. Native records the step on
 * `WorkflowFailed` only when that `ActivityFailed` is the run's last event,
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
 * `interrupted` marks the run's own timeout-cleanup interruption escaping
 * unchanged, which Native records as completed cleanup.
 */
function failWorkflowCommand(error: unknown, interrupted = false): Command {
  const classified = classifyFailure(error);
  const message = errorMessage(classified === null ? error : classified.failure);
  const type = error instanceof Error ? error.name : 'Error';
  const command: Command = { type: 'fail_workflow', message, exception_type: type };
  if (classified !== null) {
    command['exception_type'] = classified.failure.type;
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
  if (interrupted) {
    command['failure'] = { interruption: 'timeout_cleanup' };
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
      message: errorMessage(classified.failure),
      exception_type: classified.failure.type,
      non_retryable: classified.nonRetryable,
    };
  }
  return {
    type: 'fail_update',
    update_id: updateId,
    message: errorMessage(error),
    exception_type: error instanceof Error ? error.name : 'Error',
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
    throw new TypeError("ctx.child() parentClosePolicy is 'abandon', 'request_cancel', 'request_cancellation' or 'terminate'");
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
   * lease until the activity finishes. Use {@link WorkflowContext.activity}
   * for long work. A failure or timeout rejects with an
   * {@link ActivityFailure}.
   *
   * The options may not set a task queue, a schedule-to-start timeout or
   * cancellation policy `abandon`. With no timeout set, each attempt gets a
   * one-hour start-to-close timeout. A local activity cannot be called in a
   * cancellation scope or be a combinator member; those shapes are refused.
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
   * names wins, whether it succeeded or failed. The pair must be in
   * `server_capabilities.selection_member_pairs`, or the race is refused
   * before anything is sent.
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
   * An approval that ends a race has to be a signal. If an update makes the
   * condition in a race, a group or a cancellation scope true, the workflow
   * waits on ([server#2153](https://github.com/durable-workflow/server/issues/2153)).
   *
   * A cancellation request doesn't reach a workflow that waits for a condition
   * or a child workflow in `race`, `any` or `all`
   * ([server#2049](https://github.com/durable-workflow/server/issues/2049)).
   * For a race with a condition, put a scope around the race and the cleanup
   * in a shield:
   *
   * ```ts
   * try {
   *   await ctx.cancellationScope((scope) =>
   *     scope.race({ approved: scope.condition('approved', () => approved), tooLate: scope.sleep(172_800) }));
   * } catch (error) {
   *   if (error instanceof CancelledError) {
   *     await ctx.cancellationShield(() => ctx.activity(releaseOrder, orderId));
   *   }
   *   throw error;
   * }
   * ```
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
   * sequence. If the run itself is cancelled while the workflow waits in the
   * scope, the scope rejects with its own {@link CancelledError}, and the next
   * call outside it rejects with the run's, whose `scopeId` is `'root'`. Clean
   * up with {@link WorkflowContext.saga}, which holds the second one back, or
   * make the interrupted call again.
   *
   * ```ts
   * const enrichment = ctx.cancellationScope(async (scope) => {
   *   ctx.setSignalHandler(skip, () => scope.cancel('skipped by operator'));
   *   await scope.activity(enrich, orderId);
   * });
   * ```
   *
   * A scope can't open after a signal or condition wait or a local activity in
   * the same workflow task, and a child workflow inside a group can't belong to
   * one. The Server must advertise `cancellation_scopes`.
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
   * be sent in a cancellation scope, while the run cleans up after its
   * cancellation, or as a combinator member, and two signals are not
   * awaited at once with native `Promise.all`; await each one. Those shapes
   * are refused before anything is sent.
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
   * It can't be called in a cancellation scope, while the run cleans up after
   * its cancellation, or as a member of `ctx.all`, `ctx.race` and the like.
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
   * without calling `fn` again. `fn` must return its value synchronously.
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
   * move while the code runs. A condition that became true, a signal's handler,
   * a side effect, a local activity and a cancellation leave it unchanged. To
   * record the time after one of those, use `ctx.sideEffect(() => Date.now())`.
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
   * the cancelled scope's context. While `body` runs, a new cancellation of a
   * scope around the shield isn't held back. The Server's cleanup deadline
   * stays as it is.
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
    while (!run.streamPending(name)) {
      const cursor = run.streamCursor(name);
      run.setStreamWait(name, cursor);
      try {
        await this.#context.condition(`message-stream:${name}:${cursor}`, () => run.streamPending(name));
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
  readonly #core: RunCore;

  constructor(definition: WorkflowDefinition<readonly never[], unknown>, options: WorkflowRunOptions = {}) {
    // Any typed definition is accepted, as Worker's `workflows` option does.
    this.#core = new RunCore(definition as unknown as WorkflowDefinition<readonly unknown[], unknown>, options);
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
  activate(history: readonly HistoryEvent[], claim?: TaskClaim, routes?: WorkflowTaskRoutes, turns?: WorkflowTurns): Promise<ActivationResult> {
    return this.#core.activate(history, claim, routes, turns);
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

/** A Server that has every feature this SDK uses. */
export const EVERY_CAPABILITY: ServerCapabilities = {
  selection_member_pairs: [
    ['activity', 'timer'],
    ['child', 'signal'],
    ['child', 'condition'],
    ['group', 'signal'],
    ['group', 'condition'],
    ['signal', 'signal'],
    ['child', 'timer'],
    ['group', 'timer'],
    ['timer', 'condition'],
  ],
  memo_upserts: true,
  search_attribute_upserts: true,
  child_workflow_retry_policy: true,
  service_operations: true,
  service_operation_cancellation: true,
  local_activities: { supported: true },
  signal_external_workflow: true,
  workflow_stream_directives: true,
  continue_as_new_target_build: true,
  timeout_cleanup: true,
  condition_wait_occurrence_deadline: true,
  worker_sessions: true,
  cancellation_scopes: {
    supported: true,
    member_kinds: ['activity', 'timer', 'child_workflow', 'local_activity', 'signal_wait', 'condition_wait'],
    delivery_call_kinds: ['activity', 'local_activity', 'timer', 'condition', 'signal', 'child', 'parallel', 'selection_handle'],
  },
};

/**
 * Replays a complete history offline and disposes the run.
 *
 * ```ts
 * const { outcome, nondeterminism } = await replay(fulfil, await handle.history());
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
    // The question is whether the code fits the history, not what some Server can do.
    capabilities: EVERY_CAPABILITY,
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
    const result = await run.activate(recorded.events, undefined, undefined, turns === undefined ? undefined : { turns, readOnly: true });
    return { ...result, notCompared: [...run.notCompared] };
  } finally {
    run.dispose();
  }
}
