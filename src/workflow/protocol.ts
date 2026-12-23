// Worker protocol shapes the authoring core produces and the replay engine
// reads. Steps and history events use the vocabulary of the async-ordering
// corpus (durable-workflow/.github conformance/async-ordering).

/** One history event in the normalised replay form. */
export interface HistoryEvent {
  /** The event's 1-based position in the run's history. */
  sequence: number;
  /** The Server's event id. */
  id?: string;
  /** The event type, for example `ActivityCompleted`. */
  event_type: string;
  /** The event's fields. */
  payload: Record<string, unknown>;
  /** When Native recorded the event (ISO 8601). Condition reopen timeouts are measured with it. */
  recorded_at?: string | null;
}

/**
 * Why the Server leased this workflow task, from the poll response's resume
 * fields. A signal or update is applied at the end of the task's history, as
 * Native records its application when the task completes.
 */
export type TaskClaim =
  | {
      /** A signal is to be applied. */
      kind: 'signal';
      /** The signal's id (`workflow_signal_id`). */
      signalId: string;
    }
  | {
      /** An update is to be applied. */
      kind: 'update';
      /** The update's id (`workflow_update_id`). */
      updateId: string;
    }
  /** An update was applied while a condition wait was open; the wait may now be resolved. */
  | {
      /** An input arrived for an open condition wait. */
      kind: 'condition_input';
      /** The open condition wait's id (`condition_wait_id`). */
      conditionWaitId: string;
      /** The id of the history event that brought the input (`resume_source_id`). */
      resumeSourceId: string;
    };

/** A workflow-task completion command, exactly as the worker protocol defines it. */
export interface Command {
  /** The command type, for example `schedule_activity`. */
  type: string;
  [field: string]: unknown;
}

/** A step that sends one completion command. */
export interface CommandStep {
  /** Always `command`. */
  kind: 'command';
  /** The authored sequence the command takes, or null for one that takes none. */
  sequence: number | null;
  /** The command sent. */
  command: Command;
}

/** A step that opens a cancellation scope through the `cancellation-scopes/open` route. */
export interface OpenScopeStep {
  /** Always `route`. */
  kind: 'route';
  /** Always `cancellation-scopes/open`. */
  route: 'cancellation-scopes/open';
  /** The authored sequence the scope takes. */
  sequence: number;
  /** The scope id the Server assigned. */
  scope_id: string;
  /** The parent scope's id, or `root` for the workflow's root scope. */
  parent_scope_id: string;
  /** Whether the scope is shielded from its parent's cancellation. */
  shield_parent: boolean;
}

/** A step that delivers a scope cancellation at an await through the `cancellation-scopes/deliver` route. */
export interface DeliverScopeStep {
  /** Always `route`. */
  kind: 'route';
  /** Always `cancellation-scopes/deliver`. */
  route: 'cancellation-scopes/deliver';
  /** The sequence of the durable call the cancellation is delivered at. */
  sequence: number;
  /** The id of the cancelled scope. */
  scope_id: string;
  /** The kind of durable call the cancellation is delivered at, for example `activity` or `timer`. */
  call_kind: string;
  /** A `parallel` boundary's leaf count. Omitted when 1. */
  sequence_span?: number;
  /** A `selection_handle` boundary's first operation sequence. Omitted for other kinds. */
  operation_sequence?: number;
  /** A `selection_handle` boundary's operation count. Omitted when 1. */
  operation_sequence_span?: number;
}

/**
 * Commits the commands a task authored before a cancellation scope opens, so
 * the scope's opening takes the next sequence. Native records them as if the
 * task had completed with them; the completion then leaves them out.
 */
export interface CheckpointStep {
  /** Always `route`. */
  kind: 'route';
  /** Always `cancellation-scopes/checkpoint`. */
  route: 'cancellation-scopes/checkpoint';
  /** The checkpoint's idempotency id. */
  checkpoint_id: string;
  /** The sequence of the first command the checkpoint carries. */
  start_sequence: number;
  /** The commands the checkpoint carried, in sequence order. */
  commands: Array<{
    /** The command's authored sequence. */
    sequence: number;
    /** The command. */
    command: Command;
  }>;
}

/** Delivers the run's cooperative cancellation request at a root-scope await. */
export interface DeliverRunCancellationStep {
  /** Always `route`. */
  kind: 'route';
  /** Always `deliver-cancellation`. */
  route: 'deliver-cancellation';
  /** The sequence of the durable call the cancellation is delivered at. */
  sequence: number;
  /** The kind of durable call the cancellation is delivered at, for example `timer`. */
  call_kind: string;
  /** A `parallel` boundary's leaf count. Omitted when 1. */
  sequence_span?: number;
  /** A `selection_handle` boundary's first operation sequence. Omitted for other kinds. */
  operation_sequence?: number;
  /** A `selection_handle` boundary's operation count. Omitted when 1. */
  operation_sequence_span?: number;
}

/** One durable action a worker sends, in order. */
export type Step = CommandStep | OpenScopeStep | DeliverScopeStep | CheckpointStep | DeliverRunCancellationStep;

/** The Server's `cancellation_scopes` capability. */
export interface CancellationScopeCapability {
  /** Whether the Server supports cancellation scopes; scopes are refused unless this is `true`. */
  supported: boolean;
  /** The call kinds the Server admits inside a scope. */
  member_kinds?: readonly string[];
  /** The call kinds a scope cancellation can be delivered at; when present, delivery at any other kind is refused. */
  delivery_call_kinds?: readonly string[];
  /** Activity cancellation policies a scoped activity may use. */
  activity_cancellation_policies?: readonly string[];
  /** Child cancellation policies a scoped child may use. */
  child_cancellation_policies?: readonly string[];
}

/** The Server's `local_activities` capability, as the worker passes it to the engine. */
export interface LocalActivitiesCapability {
  /** Whether the Server records `record_local_activity` from this worker; local activities run only when this is `true`. */
  supported: boolean;
}

/** The parts of `server_capabilities` the authoring core reads. */
export interface ServerCapabilities {
  /**
   * The member pairs Native admits in a two-member selection. Without the
   * list, only the six pairs every Native release admits are used, as the Go
   * SDK does.
   */
  selection_member_pairs?: ReadonlyArray<readonly [string, string]>;
  /** Whether and how the Server supports cancellation scopes. */
  cancellation_scopes?: CancellationScopeCapability;
  /** Whether the Server applies `upsert_memo` (`workflow_memo_updates`). */
  memo_upserts?: boolean;
  /** Whether the Server applies `upsert_search_attributes` (`typed_search_attributes`). */
  search_attribute_upserts?: boolean;
  /** Whether the Server records local activities (`record_local_activity`). */
  local_activities?: LocalActivitiesCapability;
  /** Whether the Server delivers `signal_external_workflow` from workflow code. */
  signal_external_workflow?: boolean;
  /** Whether the Server applies the workflow stream directives of `record_side_effect`. */
  workflow_stream_directives?: boolean;
  /** Whether the Server takes `start_service_operation`, a call of a service operation. */
  service_operations?: boolean;
  /** Whether the Server delivers a run's cancellation while the workflow waits for a service operation. */
  service_operation_cancellation?: boolean;
  /** Whether the Server retries a failed child run under the `retry_policy` of `start_child_workflow` (`capabilities.child_workflow_retry_policy` of the cluster info). */
  child_workflow_retry_policy?: boolean;
  /**
   * Whether this worker's registration negotiated
   * `continue_as_new_target_build` (protocol 1.21), so `continue_as_new` may
   * carry a `target_build`.
   */
  continue_as_new_target_build?: boolean;
  /**
   * Whether the Server advertises deadline-triggered timeout cleanup
   * (`timeout_cleanup` version 1), so a child start may reserve
   * `timeout_cleanup_seconds`.
   */
  timeout_cleanup?: boolean;
  /** Whether a condition wait's first opening can fix the time it ends (`deadline_policy: 'occurrence'`). */
  condition_wait_occurrence_deadline?: boolean;
  /**
   * Whether this worker opted in to `workerSessions` and the Server supports
   * `worker_sessions`, so `schedule_activity` may carry `worker_session`.
   */
  worker_sessions?: boolean;
}

/**
 * The history budget figures a workflow task carries, as Native sends them.
 * Each one is optional; a missing or malformed figure falls back as
 * {@link WorkflowTaskRoutes.historyBudget} describes.
 */
export interface HistoryBudgetFigures {
  /** The run's history event count when the task began. */
  total_history_events?: unknown;
  /** The last history sequence the task carries. */
  last_history_sequence?: unknown;
  /** The Server's measure of the history's size in bytes. */
  history_size_bytes?: unknown;
  /** The activities, children and other work the run opened. */
  history_fan_out?: unknown;
  /** Whether the history reached a continue-as-new threshold. */
  continue_as_new_recommended?: unknown;
  /** `ok`, `approaching` or `continue_as_new_recommended`. */
  history_budget_pressure?: unknown;
  /** The measures behind the pressure: `event_count`, `size_bytes`, `fan_out`. */
  history_budget_pressure_dimensions?: unknown;
}

/** A local activity's retry policy, as `record_local_activity` carries it. */
export interface LocalActivityRetryPolicy {
  /** Attempts in all, including the first (at most 100). */
  max_attempts: number;
  /** Whole seconds to wait before each retry; the last entry repeats. */
  backoff_seconds?: number[];
  /** Failure types that are never retried. */
  non_retryable_error_types?: string[];
}

/** What the engine asks the worker to run for one local activity at the frontier. */
export interface LocalActivityRequest {
  /** The authored sequence the `record_local_activity` command takes. */
  sequence: number;
  /** The activity's wire name. */
  activity_type: string;
  /** The activity's arguments, as workflow code passed them. */
  arguments: unknown[];
  /** Seconds one attempt may run. */
  start_to_close_timeout?: number;
  /** Seconds the whole execution may take, retries and backoff included. */
  schedule_to_close_timeout?: number;
  /** Seconds an attempt may go without a heartbeat. */
  heartbeat_timeout?: number;
  /** How failed attempts are retried; one attempt when omitted. */
  retry_policy?: LocalActivityRetryPolicy;
}

/** One heartbeat a local attempt recorded. */
export interface LocalActivityHeartbeatReport {
  /** Milliseconds from the attempt's start. Never decreases within an attempt. */
  elapsed_ms: number;
  /** The heartbeat's progress object, if any. */
  details?: Record<string, unknown>;
}

/** One attempt of a local activity, in the order the worker ran them. */
export interface LocalActivityAttemptReport {
  /** The worker's id for the attempt, unique within the report. */
  attempt_id?: string;
  /** The one-based attempt number. */
  attempt_number: number;
  /** How the attempt ended. Only the last attempt may be `completed`. */
  outcome: 'completed' | 'failed' | 'timed_out';
  /** How long the attempt ran, in milliseconds. */
  duration_ms?: number;
  /** The failure message of a failed or timed-out attempt. */
  message?: string;
  /** The failure type of a failed or timed-out attempt. */
  exception_type?: string;
  /** Whether the failure was non-retryable. */
  non_retryable?: boolean;
  /** For a timed-out attempt: `start_to_close`, `schedule_to_close` or `heartbeat`. */
  timeout_kind?: string;
  /** For an attempt that was retried: `failure` or `timeout`. */
  retry_reason?: string;
  /** For an attempt that was retried: the backoff before the next attempt, in whole seconds. */
  backoff_seconds?: number;
  /** The heartbeats the attempt recorded. */
  heartbeats?: LocalActivityHeartbeatReport[];
}

/**
 * How a local activity ended: the `record_local_activity` fields after the
 * ones the engine sets. `result` and `failure_details` are payloads in the
 * form the run's `decodePayload` reads, as history records them.
 */
export interface LocalActivityReport {
  /** The last attempt's outcome. */
  outcome: 'completed' | 'failed' | 'timed_out';
  /** Every attempt, in order; the last one's outcome is `outcome`. */
  attempts: LocalActivityAttemptReport[];
  /** The result payload of a completed local activity. */
  result?: unknown;
  /** The failure message of a failed or timed-out local activity. */
  message?: string;
  /** The failure type of a failed or timed-out local activity. */
  exception_type?: string;
  /** Whether the failure was non-retryable. */
  non_retryable?: boolean;
  /** For a timed-out local activity, the timeout kind. */
  timeout_kind?: string;
  /** The encoded details of a failed local activity's `ApplicationFailure`. */
  failure_details?: unknown;
}

/**
 * Synchronous workflow-task routes. A real worker calls them over HTTP while
 * it holds the task. The engine calls them only for a step history has not
 * recorded yet.
 */
export interface WorkflowTaskRoutes {
  /** Opens a cancellation scope (`cancellation-scopes/open`) and returns the scope id the Server assigned. */
  openScope(request: {
    sequence: number;
    parent_scope_id: string;
    shield_parent: boolean;
  }): Promise<{
    /** The scope id the Server assigned. */
    scope_id: string;
  }> | {
    /** The scope id the Server assigned. */
    scope_id: string;
  };
  /**
   * Prepares and delivers a scope's cancellation at a boundary. Resolves
   * `{ delivered: false }` while Native waits for a child to close; the task
   * then ends with no steps and the next one delivers again.
   */
  deliverScope(request: {
    sequence: number;
    scope_id: string;
    request_id: string;
    call_kind: string;
    sequence_span: number;
    operation_sequence: number | null;
    operation_sequence_span: number;
  }): Promise<DeliveryAnswer | void> | DeliveryAnswer | void;
  /**
   * Runs a local activity's attempts in the worker's process and reports how
   * it ended. The engine records the report as `record_local_activity` and
   * settles the call with it. Without this route (query tasks, update
   * validation, offline replay) a local activity at the frontier stays
   * pending and nothing runs.
   */
  runLocalActivity?(request: LocalActivityRequest): Promise<LocalActivityReport>;
  /**
   * The history budget figures of the task being processed, which
   * `ctx.historyBudget()` records. Without them (offline replay, a Server
   * that sends none), the reading counts the history the run received and
   * leaves the other figures `null`.
   */
  historyBudget?(): HistoryBudgetFigures;
  /** Commits the commands authored before a scope opens. Needed only when a task authors steps before a scope. */
  checkpoint?(request: {
    checkpoint_id: string;
    start_sequence: number;
    commands: Command[];
  }): Promise<void> | void;
  /**
   * Delivers the run's cooperative cancellation at a root-scope await.
   * `{ delivered: false }` means Native released the task while it waits for
   * a child or an activity; the worker reports nothing for it.
   */
  deliverRunCancellation?(request: {
    request_id: string;
    sequence: number;
    call_kind: string;
    sequence_span: number;
    operation_sequence: number | null;
    operation_sequence_span: number;
  }): Promise<DeliveryAnswer> | DeliveryAnswer;
  /**
   * The events recorded after the first `known` ones, while this task held
   * its claim. The engine reads them after it delivered a cancellation beside
   * other open operations, whose outcomes may have been recorded first.
   * Without this route it assumes that there were none.
   */
  recordedSince?(known: number): Promise<HistoryEvent[]> | HistoryEvent[];
}

/** How the Server answered a cancellation delivery route. */
export interface DeliveryAnswer {
  /** False while Native holds the delivery, or when it released the task. */
  delivered: boolean;
  /** Sequences of the operations the delivery is known to have cancelled. */
  cancelled?: ReadonlySet<number>;
}

/** Fields that place a command in an all-group or a selection. */
export const FRAME_FIELDS = [
  'parallel_group_id',
  'parallel_group_kind',
  'parallel_group_mode',
  'parallel_group_base_sequence',
  'parallel_group_size',
  'parallel_group_index',
  'parallel_group_policy',
  'selection_member_key',
  'selection_member_index',
  'selection_member_base_sequence',
  'selection_member_size',
  'selection_member_kind',
  'parallel_group_path',
] as const;

/** Events that record a step this worker sent. Replay matches them against its own steps. */
export const RECORD_EVENTS: ReadonlySet<string> = new Set([
  'ActivityScheduled',
  'TimerScheduled',
  'CancellationScopeOpened',
  'ScopeCancellationRequested',
  'SelectionOperationCancelled',
  'CancellationScopeDeliveryPrepared',
  'CooperativeCancellationDelivered',
  'SignalWaitOpened',
  'ConditionWaitOpened',
  'ChildWorkflowScheduled',
  'SideEffectRecorded',
  'VersionMarkerRecorded',
  'SearchAttributesUpserted',
  'MemoUpserted',
  'ExternalSignalRequested',
  'ServiceCallStarted',
  'WorkflowCompleted',
  'WorkflowFailed',
  'WorkflowContinuedAsNew',
]);

/** Timers Native starts for a timed wait. They belong to the wait, not to a `start_timer` step. */
export const WAIT_TIMER_KINDS: ReadonlySet<string> = new Set(['condition_timeout', 'signal_timeout']);

/** Whether the event records a step this worker sent. */
export function isRecordEvent(event: HistoryEvent): boolean {
  if (event.event_type === 'TimerScheduled' && WAIT_TIMER_KINDS.has(String(event.payload['timer_kind']))) {
    return false;
  }
  if (event.event_type === 'WorkflowCancelled') {
    // After a delivered cooperative cancellation Native closes the run as
    // cancelled for the workflow's own terminal command, unless the cleanup
    // deadline passed first.
    const cleanup = event.payload['cancellation_cleanup'];
    return cleanup !== null && typeof cleanup === 'object' && (cleanup as Record<string, unknown>)['outcome'] !== 'deadline_expired';
  }
  if (event.event_type === 'WorkflowTimedOut') {
    // During timeout cleanup Native closes the run as timed out for the
    // workflow's own terminal command, and records that command's outcome.
    return timeoutCleanupOutcome(event) !== null;
  }
  if (event.event_type === 'ServiceCallStarted') {
    return !resumesAtAdmission(event);
  }
  return RECORD_EVENTS.has(event.event_type);
}

/** Whether a `ServiceCallStarted` is also the call's outcome: the caller asked only for its admission. */
export function resumesAtAdmission(event: HistoryEvent): boolean {
  const resumes = event.payload['workflow_resume_on_admission'];
  if (typeof resumes === 'boolean') {
    return resumes;
  }
  const lower = (field: string): string => String(event.payload[field] ?? '').toLowerCase();
  return lower('wait_for') === 'accepted' || lower('operation_mode') === 'async';
}

/**
 * The cleanup outcome a `WorkflowTimedOut` records for the workflow's own
 * terminal command during timeout cleanup (`completed` or `failed`), or
 * `null` when the Server timed the run out itself.
 */
export function timeoutCleanupOutcome(event: HistoryEvent): 'completed' | 'failed' | null {
  const cleanup = event.payload['timeout_cleanup'];
  const outcome = cleanup !== null && typeof cleanup === 'object' ? (cleanup as Record<string, unknown>)['outcome'] : undefined;
  return outcome === 'completed' || outcome === 'failed' ? outcome : null;
}

/** Commands that create no workflow task. A completion must carry a blocking or terminal command with them. */
export const NON_BLOCKING_COMMANDS: ReadonlySet<string> = new Set([
  'record_side_effect',
  'record_version_marker',
  'upsert_memo',
  'upsert_search_attributes',
]);

/** Events that settle a durable operation. */
export const WAKE_EVENTS: ReadonlySet<string> = new Set([
  'ActivityCompleted',
  'ActivityFailed',
  'ActivityTimedOut',
  'ActivityCancelled',
  'TimerFired',
  'TimerCancelled',
  'SelectionResolved',
  'SignalApplied',
  'ConditionWaitSatisfied',
  'UpdateApplied',
  'UpdateCompleted',
  'ChildRunCompleted',
  'ChildRunFailed',
  'ChildRunCancelled',
  'ChildRunTerminated',
  'SignalWaitCancelled',
  'ConditionWaitCancelled',
  'CancellationScopeRequested',
  'CooperativeCancellationRequested',
  'ExternalSignalDelivered',
  'ExternalSignalFailed',
  // The outcome of a call that asks only for its admission; otherwise a step's record.
  'ServiceCallStarted',
  'ServiceCallCompleted',
  'ServiceCallFailed',
  'ServiceCallCancelled',
]);

/** Events that carry no decision for the workflow. */
export const INFORMATION_EVENTS: ReadonlySet<string> = new Set([
  // A scope delivery records its fences and receipts; the workflow observes
  // the delivery itself, at the boundary its CancellationScopeDeliveryPrepared
  // names.
  'CancellationScopeDelivered',
  'CancellationScopeRequestConflicted',
  'ChildCancellationRequested',
  'ChildCancellationResolved',
  'ActivityCancellationAcknowledged',
  // Native records each activity attempt, heartbeat and retry; only the
  // activity's final outcome wakes the workflow.
  'ActivityStarted',
  'ActivityHeartbeatRecorded',
  'ActivityRetryScheduled',
  // A start with the id of this open run is recorded on it, returned with
  // signal-with-start or use-existing and refused otherwise; a repair
  // replaces the delivering task; a schedule records the fire that started
  // the run. None authors anything.
  'StartAccepted',
  'StartRejected',
  'RepairRequested',
  'ScheduleTriggered',
  // A signal or update is recorded when it arrives and applied when the
  // task that handles it completes; the application is what replay follows.
  'SignalReceived',
  'UpdateAccepted',
  // An update a validator rejected, or a message Native refused at
  // admission, is recorded and never delivered to workflow code.
  'UpdateRejected',
  'SignalRejected',
  'MessageCursorAdvanced',
  'ChildRunStarted',
  // Timeout cleanup records its start before the engine-owned cooperative
  // cancellation request, which is what the workflow observes.
  'WorkflowTimeoutCleanupStarted',
  // An audit of an activity outcome that was refused. It comes only with a
  // run imported from Workflow.
  'ActivityOutcomeRejected',
]);

/** What Native records while it closes a run by itself, before the event that closes it. */
export const CLOSING_EVENTS: ReadonlySet<string> = new Set([
  'CancelRequested',
  'TerminateRequested',
  'ActivityCancelled',
  'TimerCancelled',
  'SignalWaitCancelled',
  'ConditionWaitCancelled',
  'ChildCancellationRequested',
  'ParentCloseCancellationRequested',
  'ParentClosePolicyApplied',
  'ParentClosePolicyFailed',
]);

/**
 * Events that belong to steps other SDKs can author and this one can't. A run
 * that holds one was started by another SDK, and replay refuses it.
 */
export const FOREIGN_EVENTS: ReadonlySet<string> = new Set([
  'ChildWorkflowAwaited',
  'ConditionWaitTimedOut',
  'FailureHandled',
  'SdkBehaviorFlagsActivated',
  'SelectionCandidateReady',
  'ServiceOperationScheduled',
]);

/** The payload keys by which an event names a step, a scope or a wait of the workflow. */
const STEP_KEYS = [
  'sequence',
  'workflow_sequence',
  'operation_sequence',
  'turn_sequence',
  'activity_execution_id',
  'child_call_id',
  'condition_wait_id',
  'scope_id',
  'selection_group_id',
  'service_call_id',
  'signal_wait_id',
  'timer_id',
] as const;

/**
 * Whether replay may pass over an event of a type this SDK doesn't handle. An
 * event that names a step can change what the workflow does, so it can't.
 * Any other is news from outside, which the workflow has no way to observe.
 */
export function passesOver(event: HistoryEvent): boolean {
  return !FOREIGN_EVENTS.has(event.event_type) && STEP_KEYS.every((key) => (event.payload[key] ?? null) === null);
}

/** The events that close a run, whoever closed it. */
export const CLOSE_EVENTS: ReadonlySet<string> = new Set([
  'WorkflowCompleted',
  'WorkflowFailed',
  'WorkflowContinuedAsNew',
  'WorkflowCancelled',
  'WorkflowTerminated',
  'WorkflowTimedOut',
]);

/**
 * How many events of `history` the workflow could observe. Nothing after a
 * run's close is for its code, such as what the parent-close policy did. A run
 * that is terminated, cancelled at once, timed out or past its cleanup
 * deadline is closed by the Server, which cancels what is open first.
 */
export function observableEvents(history: readonly HistoryEvent[]): number {
  const close = history.findLastIndex((event) => CLOSE_EVENTS.has(event.event_type));
  if (close === -1) {
    return history.length;
  }
  if (isRecordEvent(history[close] as HistoryEvent)) {
    return close + 1;
  }
  let end = close;
  while (end > 0 && CLOSING_EVENTS.has((history[end - 1] as HistoryEvent).event_type)) {
    end--;
  }
  return end;
}

/** Events Native may record before `WorkflowStarted`. */
export const START_PREFIX_EVENTS: ReadonlySet<string> = new Set(['StartAccepted', 'ScheduleTriggered']);

const ORIGINAL_SELECTION_PAIRS: ReadonlyArray<readonly [string, string]> = [
  ['activity', 'timer'],
  ['child', 'signal'],
  ['child', 'condition'],
  ['group', 'signal'],
  ['group', 'condition'],
  ['signal', 'signal'],
];

/** The admitted selection pairs, in both orders, as `first+second` keys. */
export function admittedSelectionPairs(capabilities: ServerCapabilities): ReadonlySet<string> {
  const pairs = capabilities.selection_member_pairs ?? ORIGINAL_SELECTION_PAIRS;
  const admitted = new Set<string>();
  for (const pair of pairs) {
    if (Array.isArray(pair) && pair.length === 2 && typeof pair[0] === 'string' && typeof pair[1] === 'string') {
      admitted.add(`${pair[0]}+${pair[1]}`);
      admitted.add(`${pair[1]}+${pair[0]}`);
    }
  }
  return admitted;
}

/** A selection's `parallel_group_kind`: `signal` for two signals, otherwise `mixed`. */
export function selectionKind(first: string, second: string): string {
  return first === 'signal' && second === 'signal' ? 'signal' : 'mixed';
}

/** An all-group's `parallel_group_id` prefix for its member kind. */
export function groupPrefix(kind: string): string {
  switch (kind) {
    case 'activity':
      return 'parallel-activities';
    case 'timer':
      return 'parallel-timers';
    case 'child':
      return 'parallel-children';
    default:
      return 'parallel-calls';
  }
}
