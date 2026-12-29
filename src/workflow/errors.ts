// Errors that workflow code observes, and the refusal record a workflow task
// reports when the authored shape cannot be sent.

import { CodecError } from '../codec/errors.ts';
import type { ActivityFailureCause } from '../failure.ts';
import type { HostFeature } from './protocol.ts';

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
  /** Workflow code goes on and on in a cancelled scope, where every call ends at once. */
  | 'cancelled_scope_loop'
  /** Workflow code waited on two durable operations at once outside an SDK combinator. */
  | 'ungrouped_concurrent_await'
  /** A durable call was made while no workflow task was being processed. */
  | 'operation_outside_activation'
  /** A durable call was made after the workflow completed or failed. */
  | 'operation_after_completion'
  /** A scope cancellation reached an await this SDK cannot deliver at. */
  /** The worker lacks an option that the shape needs, or the test environment doesn't have it. */
  | 'unsupported_capability'
  /** An operation this SDK does not implement. */
  | 'unsupported_operation'
  /** `ctx.now()` was read before any time was known. */
  | 'replay_clock_unavailable'
  /** History holds an event type this SDK does not understand. */
  | 'unsupported_history_event'
  /** An update handler did not settle before the workflow went quiet, or awaited a durable call. */
  | 'update_handler_not_settled'
  /** The workflow returned without ever awaiting a step it had just started. */
  | 'step_never_awaited'
  /** A side effect function returned a promise; it must return its value synchronously. */
  | 'side_effect_not_synchronous'
  /** Workflow code used `getVersion` and a staged `patched` with one change id. */
  | 'staged_patch_version_conflict'
  /** Workflow code reached a patch that is staged on the task queue, and the worker's `supportedPatchIds` lacks its id. */
  | 'staged_patch_undeclared'
  /** Workflow code waited for or handled a signal that is not declared in `defineWorkflow(..., { signals: [...] })`. */
  | 'undeclared_signal';

/** The refusal a workflow task reports with `outcome: 'refused'` and no steps. */
export interface Refusal {
  /** Why the shape was refused. */
  kind: RefusalKind;
  /** A human-readable explanation. */
  message: string;
  /** Always `true`: the refusal happened before any step was sent. */
  before_steps: true;
  /** For `unsupported_capability`, what the shape needs. */
  capability?: HostFeature;
}

/** A typed authoring error: the workflow's shape cannot be expressed on the wire. */
export class WorkflowShapeError extends Error {
  /** Why the shape was refused. */
  readonly kind: RefusalKind;
  /** What the shape needs and the run's host lacks, when that is the reason. */
  readonly capability: HostFeature | undefined;

  constructor(kind: RefusalKind, message: string, capability?: HostFeature) {
    super(message);
    this.name = 'WorkflowShapeError';
    this.kind = kind;
    this.capability = capability;
  }

  /** The {@link Refusal} record the workflow task reports for this error. */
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
  /** The history sequence number where replay diverged, when known. */
  readonly atSequence: number | null;
  /** The type of the recorded history event replay did not match. */
  readonly recordedEventType: string;

  constructor(message: string, atSequence: number | null, recordedEventType: string) {
    super(message);
    this.name = 'NondeterminismError';
    this.atSequence = atSequence;
    this.recordedEventType = recordedEventType;
  }
}

/**
 * History records a staged patch decision for a change id this worker or
 * replay does not declare, so it cannot tell which branch the run took. A
 * worker releases the task to one that lists the id in `supportedPatchIds`.
 */
export class UnsupportedWorkflowPatchError extends Error {
  /** The staged patch's change id. */
  readonly changeId: string;
  /** The recorded decision: 1 for the patched branch, -1 for the old one. */
  readonly recordedVersion: 1 | -1;

  constructor(changeId: string, recordedVersion: 1 | -1) {
    super(`history records staged patch ${JSON.stringify(changeId)}, which is not declared as supported`);
    this.name = 'UnsupportedWorkflowPatchError';
    this.changeId = changeId;
    this.recordedVersion = recordedVersion;
  }
}

/** Who cancelled a run, and why, as the Server recorded it with the request. */
export interface CancellationRequest {
  /** The ID that the Server gave the request. */
  readonly requestId: string;
  /** The reason that the caller named, or null. */
  readonly reason: string | null;
  /** The caller. Its fields depend on how the caller signed in; `type` is `system` for the Server's own requests. */
  readonly requester: {
    /** How the caller signed in, for example `auth:token`. */
    readonly type?: string;
    /** The caller's ID. */
    readonly id?: string;
    /** The caller's name for people. */
    readonly label?: string;
  };
  /** Where the request came from, for example `control_plane` for a client, or `system`. */
  readonly source: string;
  /** When the Server took the request. */
  readonly requestedAt: Date;
  /** When the Server closes the run, whether its cleanup is done or not. */
  readonly cleanupDeadlineAt: Date;
  /**
   * The first request and those that followed from it, ending with this run's own. There
   * is more than one entry if a cancelled parent workflow passed its cancellation on.
   */
  readonly lineage: readonly {
    /** The request's ID. */
    readonly requestId: string;
    /** The workflow that the request cancelled. */
    readonly workflowId: string;
    /** The run that the request cancelled. */
    readonly runId: string;
  }[];
}

/**
 * A durable operation was cancelled: a selection loser, a group sibling, or a scope member.
 *
 * It also ends the wait at which the run's cancellation, or its timeout cleanup,
 * arrives. Clean up and throw it again:
 *
 * ```ts
 * try {
 *   await ctx.sleep(86_400);
 * } catch (error) {
 *   if (error instanceof CancelledError && error.cancellationCause === 'timeout') {
 *     await ctx.activity(releaseHold, orderId);
 *   }
 *   throw error;
 * }
 * ```
 *
 * If the workflow ends with any other error, the run closes as cancelled with
 * the closed reason `cleanup_failed`, and its caller sees that error.
 */
export class CancelledError extends Error {
  /** The id of the cancellation scope that was cancelled, when a scope caused it. */
  readonly scopeId: string | null;
  /** The reason given when the scope was cancelled, if any. */
  readonly reason: string | null;
  /**
   * Why the run's cooperative cancellation was requested: `cancellation`
   * for a cancellation request, or `timeout` when the run's work deadline
   * passed and the Server started its timeout cleanup. A cancellation scope's
   * error has it too if the scope was cancelled with the run. `null` if only
   * the scope was.
   */
  readonly cancellationCause: 'cancellation' | 'timeout' | null;
  /** Who cancelled the run, and how long its cleanup may take. `null` where `cancellationCause` is. */
  readonly request: CancellationRequest | null;

  constructor(
    message: string,
    scopeId: string | null = null,
    reason: string | null = null,
    cancellationCause: 'cancellation' | 'timeout' | null = null,
    request: CancellationRequest | null = null,
  ) {
    super(message);
    this.name = 'CancelledError';
    this.scopeId = scopeId;
    this.reason = reason;
    this.cancellationCause = cancellationCause;
    this.request = request;
  }
}

/** An activity failed or timed out. The message is the recorded failure message. */
export class ActivityFailure extends Error {
  /** The activity's wire name. */
  readonly activityType: string;
  /** The recorded failure type (the activity's `ApplicationFailure` type or error name), if any. */
  readonly failureType: string | null;
  /** Whether the failure was recorded as non-retryable. */
  readonly nonRetryable: boolean;
  /** For a timeout, the recorded timeout kind (for example `start_to_close`). */
  readonly timeoutKind: string | null;
  /**
   * The failure's decoded `details` (an `ApplicationFailure`'s details, from
   * whichever SDK reported it), or `undefined` when none were recorded.
   */
  readonly details: unknown;
  /** The causes the activity reported with its failure, the immediate one first. Usually empty: see `FailureCause`. */
  readonly causes: readonly ActivityFailureCause[];

  constructor(
    message: string,
    activityType: string,
    details: { failureType?: string | null; nonRetryable?: boolean; timeoutKind?: string | null; details?: unknown; causes?: readonly ActivityFailureCause[] } = {},
  ) {
    super(message);
    this.name = 'ActivityFailure';
    this.activityType = activityType;
    this.failureType = details.failureType ?? null;
    this.nonRetryable = details.nonRetryable === true;
    this.timeoutKind = details.timeoutKind ?? null;
    this.details = details.details;
    this.causes = details.causes ?? [];
  }
}

/**
 * A recorded history payload that this run cannot decode, for example a
 * `LongValue` past ±(2^53−1) for a worker that decodes longs as numbers.
 * It is a {@link CodecError} with the codec's `code`; `eventType` and
 * `sequence` name the history event that carries the payload. The worker
 * fails the workflow task with reason `payload_type_mismatch` at that
 * sequence, and the Server retries the task, so a compatible worker resumes
 * the run. The message names the code and the event, never the payload.
 */
export class HistoryPayloadError extends CodecError {
  /** The type of the history event that carries the payload. */
  readonly eventType: string;
  /** The event's position in the run's history. */
  readonly sequence: number;

  constructor(eventType: string, sequence: number, cause: CodecError) {
    super(cause.code, `the ${eventType} payload at history sequence ${sequence} cannot be decoded`, '', cause);
    this.name = 'HistoryPayloadError';
    this.eventType = eventType;
    this.sequence = sequence;
  }
}

/** A child workflow failed, was cancelled or was terminated. */
export class ChildWorkflowFailure extends Error {
  /** The child's workflow type. */
  readonly workflowType: string;
  /** The recorded failure type (the child's `ApplicationFailure` type or error name), if any. */
  readonly failureType: string | null;
  /** Whether the child's failure was recorded as non-retryable. */
  readonly nonRetryable: boolean;
  /**
   * `failed`, `cancelled` or `terminated`. For a child that was cancelled, also
   * `cleanup_failed` or `cleanup_timed_out`: its cleanup threw an error, or took too long.
   */
  readonly closedReason: string;
  /** The child's workflow id, when history recorded it. */
  readonly childWorkflowId: string | null;
  /** The child run's id, when history recorded it. */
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

/**
 * A service operation called with `ctx.serviceOperation()` failed or was
 * cancelled, or the target namespace refused the call.
 */
export class ServiceOperationFailure extends Error {
  /** The endpoint, service and operation as the workflow named them. */
  readonly endpoint: string;
  /** The service's name. */
  readonly service: string;
  /** The operation's name. */
  readonly operation: string;
  /** The target namespace the workflow named, or null for its own. */
  readonly namespace: string | null;
  /**
   * What failed: the target's failure type, or the Server's reason, such as
   * `unknown_target` (no such operation), `ServiceCallTimedOut` (the
   * operation's deadline passed), `service_call_cancelled` or
   * `caller_namespace_denied`.
   */
  readonly failureType: string;
  /** `failed` or `cancelled`. */
  readonly closedReason: 'failed' | 'cancelled';
  /** The Server's outcome, such as `handler_failed`, `rejected_not_found` or `timed_out`. */
  readonly outcome: string | null;
  /** The call's id, for the target namespace's service-call routes. */
  readonly serviceCallId: string | null;

  constructor(
    message: string,
    call: { endpoint: string; service: string; operation: string; namespace?: string | null },
    details: { failureType?: string | null; closedReason?: 'failed' | 'cancelled'; outcome?: string | null; serviceCallId?: string | null } = {},
  ) {
    super(message);
    this.name = 'ServiceOperationFailure';
    this.endpoint = call.endpoint;
    this.service = call.service;
    this.operation = call.operation;
    this.namespace = call.namespace ?? null;
    this.closedReason = details.closedReason ?? 'failed';
    this.failureType = details.failureType ?? (this.closedReason === 'cancelled' ? 'service_call_cancelled' : 'service_operation_failed');
    this.outcome = details.outcome ?? null;
    this.serviceCallId = details.serviceCallId ?? null;
  }
}

/**
 * A saga compensation failed while the saga undid an earlier failure. It
 * keeps both: `initiatingFailure` is what `compensate()` was given (the
 * failure that started compensation), and `compensationFailure` (also the
 * error's `cause`) is what the compensation threw. The compensations
 * registered before the failed one did not run.
 */
export class SagaCompensationFailed extends Error {
  /** The failure passed to `saga.compensate()`, or thrown by the forward function of `saga.run()`. */
  readonly initiatingFailure: unknown;
  /** What the failed compensation threw, usually an {@link ActivityFailure}. */
  readonly compensationFailure: unknown;
  /** The failed compensation's name: its activity's wire name, or the name it was registered with. */
  readonly compensationName: string;
  /** The failed compensation's activity type, or `null` for a compensation registered as a function. */
  readonly compensationActivityType: string | null;
  /** The failed compensation's 1-based registration position. */
  readonly compensationRegistrationOrder: number;

  constructor(
    initiatingFailure: unknown,
    compensationFailure: unknown,
    compensation: { name: string; activityType: string | null; registrationOrder: number },
  ) {
    super(
      `saga compensation ${compensation.name} (registration ${compensation.registrationOrder}) failed: ${describe(compensationFailure)}; initiating failure: ${describe(initiatingFailure)}`,
      { cause: compensationFailure },
    );
    this.name = 'SagaCompensationFailed';
    this.initiatingFailure = initiatingFailure;
    this.compensationFailure = compensationFailure;
    this.compensationName = compensation.name;
    this.compensationActivityType = compensation.activityType;
    this.compensationRegistrationOrder = compensation.registrationOrder;
  }
}

function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
