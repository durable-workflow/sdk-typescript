// Worker protocol shapes the authoring core produces and the replay engine
// reads. Steps and history events use the vocabulary of the async-ordering
// corpus (durable-workflow/.github conformance/async-ordering).

/** One history event in the normalised replay form. */
export interface HistoryEvent {
  sequence: number;
  id?: string;
  event_type: string;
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
  | { kind: 'signal'; signalId: string }
  | { kind: 'update'; updateId: string }
  /** An update was applied while a condition wait was open; the wait may now be resolved. */
  | { kind: 'condition_input'; conditionWaitId: string; resumeSourceId: string };

/** A workflow-task completion command, exactly as the worker protocol defines it. */
export interface Command {
  type: string;
  [field: string]: unknown;
}

export interface CommandStep {
  kind: 'command';
  /** The authored sequence the command takes, or null for one that takes none. */
  sequence: number | null;
  command: Command;
}

export interface OpenScopeStep {
  kind: 'route';
  route: 'cancellation-scopes/open';
  sequence: number;
  scope_id: string;
  parent_scope_id: string;
  shield_parent: boolean;
}

export interface DeliverScopeStep {
  kind: 'route';
  route: 'cancellation-scopes/deliver';
  sequence: number;
  scope_id: string;
  call_kind: string;
}

/** One durable action a worker sends, in order. */
export type Step = CommandStep | OpenScopeStep | DeliverScopeStep;

export interface CancellationScopeCapability {
  supported: boolean;
  member_kinds?: readonly string[];
  delivery_call_kinds?: readonly string[];
}

/** The parts of `server_capabilities` the authoring core reads. */
export interface ServerCapabilities {
  /**
   * The member pairs Native admits in a two-member selection. Without the
   * list, only the six pairs every Native release admits are used, as the Go
   * SDK does.
   */
  selection_member_pairs?: ReadonlyArray<readonly [string, string]>;
  cancellation_scopes?: CancellationScopeCapability;
}

/**
 * Synchronous workflow-task routes. A real worker calls them over HTTP while
 * it holds the task. The engine calls them only for a step history has not
 * recorded yet.
 */
export interface WorkflowTaskRoutes {
  openScope(request: {
    sequence: number;
    parent_scope_id: string;
    shield_parent: boolean;
  }): Promise<{ scope_id: string }> | { scope_id: string };
  deliverScope(request: {
    sequence: number;
    scope_id: string;
    request_id: string;
    call_kind: string;
  }): Promise<void> | void;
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
  'SignalWaitOpened',
  'ConditionWaitOpened',
  'ChildWorkflowScheduled',
  'SideEffectRecorded',
  'VersionMarkerRecorded',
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
  return RECORD_EVENTS.has(event.event_type);
}

/** Commands that create no workflow task. A completion must carry a blocking or terminal command with them. */
export const NON_BLOCKING_COMMANDS: ReadonlySet<string> = new Set(['record_side_effect', 'record_version_marker']);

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
]);

/** Events that carry no decision for the workflow. */
export const INFORMATION_EVENTS: ReadonlySet<string> = new Set([
  'CancellationScopeRequested',
  'CancellationScopeDelivered',
  // Native records each activity attempt, heartbeat and retry; only the
  // activity's final outcome wakes the workflow.
  'ActivityStarted',
  'ActivityHeartbeatRecorded',
  'ActivityRetryScheduled',
  // A signal-with-start or use-existing start records the returned start on
  // the open run; a repair replaces the delivering task; a schedule records
  // the fire that started the run. None authors anything.
  'StartAccepted',
  'RepairRequested',
  'ScheduleTriggered',
  // A signal or update is recorded when it arrives and applied when the
  // task that handles it completes; the application is what replay follows.
  'SignalReceived',
  'UpdateAccepted',
  'MessageCursorAdvanced',
  'ChildRunStarted',
]);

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
