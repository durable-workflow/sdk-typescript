// Errors that workflow code observes, and the refusal record a workflow task
// reports when the authored shape cannot be sent.

/**
 * Why the SDK refused an authored shape. Every refusal happens before a
 * step is sent, and fails the workflow task rather than the workflow run.
 */
export type RefusalKind =
  /** A selection whose member pair Native does not admit (`selection_member_pairs`). */
  | 'unsupported_selection_shape'
  /** A combinator member that is not a durable promise or a member branch. */
  | 'unsupported_group_member'
  /** A member branch did not reach its durable call before the activation went quiet. */
  | 'group_member_not_ready'
  /** A member branch made a second durable call through its member context. */
  | 'group_member_extra_call'
  /** A durable promise passed to a combinator had already been sent, settled or claimed. */
  | 'group_member_already_started'
  /** A combinator member belongs to another cancellation scope. */
  | 'group_member_scope_mismatch'
  /** Workflow code waited on two durable operations at once outside an SDK combinator. */
  | 'ungrouped_concurrent_await'
  /** A durable call was made while no workflow task was being processed. */
  | 'operation_outside_activation'
  /** A durable call was made after the workflow completed or failed. */
  | 'operation_after_completion'
  /** A scope cancellation reached an await this SDK cannot deliver at. */
  | 'unsupported_delivery_boundary'
  /** The Server does not advertise a capability the shape needs. */
  | 'unsupported_capability'
  /** An operation this SDK does not implement. */
  | 'unsupported_operation'
  /** History holds an event type this SDK does not understand. */
  | 'unsupported_history_event'
  /** A signal or condition wait was opened while another one was open. */
  | 'concurrent_message_wait'
  /** An update handler did not settle before the workflow went quiet, or awaited a durable call. */
  | 'update_handler_not_settled'
  /** A side effect function returned a promise; it must return its value synchronously. */
  | 'side_effect_not_synchronous';

export interface Refusal {
  kind: RefusalKind;
  message: string;
  before_steps: true;
  capability?: string;
}

/** A typed authoring error: the workflow's shape cannot be expressed on the wire. */
export class WorkflowShapeError extends Error {
  readonly kind: RefusalKind;
  readonly capability: string | undefined;

  constructor(kind: RefusalKind, message: string, capability?: string) {
    super(message);
    this.name = 'WorkflowShapeError';
    this.kind = kind;
    this.capability = capability;
  }

  toRefusal(): Refusal {
    const refusal: Refusal = { kind: this.kind, message: this.message, before_steps: true };
    if (this.capability !== undefined) {
      refusal.capability = this.capability;
    }
    return refusal;
  }
}

/** Replay produced a step that differs from the one history recorded. */
export class NondeterminismError extends Error {
  readonly atSequence: number | null;
  readonly recordedEventType: string;

  constructor(message: string, atSequence: number | null, recordedEventType: string) {
    super(message);
    this.name = 'NondeterminismError';
    this.atSequence = atSequence;
    this.recordedEventType = recordedEventType;
  }
}

/** A durable operation was cancelled: a selection loser, a group sibling, or a scope member. */
export class CancelledError extends Error {
  readonly scopeId: string | null;
  readonly reason: string | null;

  constructor(message: string, scopeId: string | null = null, reason: string | null = null) {
    super(message);
    this.name = 'CancelledError';
    this.scopeId = scopeId;
    this.reason = reason;
  }
}

/** An activity failed or timed out. The message is the recorded failure message. */
export class ActivityFailure extends Error {
  readonly activityType: string;
  /** The recorded failure type (the activity's `ApplicationFailure` type or error name), if any. */
  readonly failureType: string | null;
  readonly nonRetryable: boolean;
  /** For a timeout, the recorded timeout kind (for example `start_to_close`). */
  readonly timeoutKind: string | null;

  constructor(
    message: string,
    activityType: string,
    details: { failureType?: string | null; nonRetryable?: boolean; timeoutKind?: string | null } = {},
  ) {
    super(message);
    this.name = 'ActivityFailure';
    this.activityType = activityType;
    this.failureType = details.failureType ?? null;
    this.nonRetryable = details.nonRetryable === true;
    this.timeoutKind = details.timeoutKind ?? null;
  }
}

/** A child workflow failed, was cancelled or was terminated. */
export class ChildWorkflowFailure extends Error {
  readonly workflowType: string;
  /** The recorded failure type (the child's `ApplicationFailure` type or error name), if any. */
  readonly failureType: string | null;
  readonly nonRetryable: boolean;
  /** `failed`, `cancelled` or `terminated`. */
  readonly closedReason: string;
  readonly childWorkflowId: string | null;
  readonly childRunId: string | null;

  constructor(
    message: string,
    workflowType: string,
    details: {
      failureType?: string | null;
      nonRetryable?: boolean;
      closedReason?: string;
      childWorkflowId?: string | null;
      childRunId?: string | null;
    } = {},
  ) {
    super(message);
    this.name = 'ChildWorkflowFailure';
    this.workflowType = workflowType;
    this.failureType = details.failureType ?? null;
    this.nonRetryable = details.nonRetryable === true;
    this.closedReason = details.closedReason ?? 'failed';
    this.childWorkflowId = details.childWorkflowId ?? null;
    this.childRunId = details.childRunId ?? null;
  }
}
