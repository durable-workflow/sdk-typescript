// The control-plane client: start a workflow, then signal, query, update,
// describe, cancel, terminate and await it through a handle.
//
// It uses only the global `fetch` (through HttpTransport) and Web APIs, so it
// can be bundled for edge runtimes. Arguments are encoded and results decoded
// with the Avro codec; callers only see values. Results stored by reference
// are fetched and verified before they are decoded, and large inputs are
// stored by reference in a namespace with external storage.

import { CONSOLE_LOGGER, type Logger } from '../logger.ts';
import { randomUUID } from '../random.ts';
import { ExternalPayloads, type ExternalPayloadOptions, type PayloadSlot } from '../transport/external-payload.ts';
import { HttpTransport, type RequestOptions, segment, ServerError, TransportError, type TransportOptions } from '../transport/http.ts';
import { decodeArguments, encodeArguments, fromEnvelope, type LongDecoding } from '../transport/payload.ts';
import {
  createdSchedule,
  createScheduleBody,
  scheduleDescription,
  ScheduleHandle,
  type ScheduleListOptions,
  type ScheduleOptions,
  type SchedulePage,
  scheduleListQuery,
} from './schedules.ts';
import { Patience, RESULT_READ_TIMEOUT_MS, wait } from './away.ts';
import { MAX_TIMER_MS, WaitWatch } from './wait-watch.ts';
import { listStreams, type WorkflowStreamDescription, WorkflowStreamHandle } from './workflow-streams.ts';
import { type WorkflowListOptions, type WorkflowPage, workflowListQuery, workflowPage, type WorkflowSummary } from './workflows.ts';
import {
  type WorkerSessionDescription,
  workerSessionDescription,
  type WorkerSessionList,
  workerSessionList,
  type WorkerSessionQueryOptions,
} from './worker-sessions.ts';
import {
  type CreateNamespaceOptions,
  createNamespaceBody,
  externalStorageBody,
  type NamespaceDescription,
  namespaceDescription,
  type NamespaceExternalStorageOptions,
  namespaceList,
  type NamespaceRequestOptions,
  type UpdateNamespaceOptions,
  updateNamespaceBody,
} from './namespaces.ts';
import type { HistoryEvent } from '../workflow/protocol.ts';
import {
  type QueryReference,
  type SignalReference,
  type UpdateReference,
  type WorkflowDefinition,
  wireName,
  type RequiredArgs,
} from '../workflow/references.ts';

/** Options for {@link Client}: the transport options plus how results decode. */
export interface ClientOptions extends TransportOptions {
  /** How `LongValue`s in results decode (default `number`). */
  longs?: LongDecoding;
  /**
   * External payload storage. Results, query answers and update answers
   * stored by reference are always fetched and verified. Large inputs of
   * `start`, `signalWithStart`, signals, queries and updates are stored by
   * reference if the namespace has external storage. Keep the threshold the
   * same across retries of one keyed command.
   */
  externalPayloads?: ExternalPayloadOptions;
  /**
   * Where the client says that a run waits for a worker that isn't there. By
   * default it goes to the console, on standard error; `logger: {}` turns that
   * off.
   */
  logger?: Logger;
}

/**
 * What `start` does when the workflow id was used before: refuse (`fail`), or
 * return its run if that is still open (`use-existing`). An id whose run has
 * closed is refused either way.
 */
export type DuplicatePolicy = 'fail' | 'use-existing';

/** Options for {@link Client.start}. */
export interface StartWorkflowOptions<Args extends readonly unknown[]> {
  /** The workflow id. An id can be used once, also after its run has closed. */
  workflowId: string;
  /** The task queue whose workers run the workflow. */
  taskQueue: string;
  /** The workflow's arguments (default none). */
  args?: Args;
  /** Caps the whole execution, across continue-as-new runs, in seconds. */
  executionTimeoutSeconds?: number;
  /** Caps each run, in seconds. */
  runTimeoutSeconds?: number;
  /**
   * Reserves the last part of the execution or run timeout, in whole
   * seconds (1 to 86,400), for the workflow's own timeout cleanup. At the
   * work deadline the workflow code receives a `CancelledError` with
   * `cancellationCause: 'timeout'` and may clean up, for example run
   * compensations, until the hard deadline; the run then closes as timed
   * out either way. Needs `executionTimeoutSeconds` or `runTimeoutSeconds`,
   * each longer than the allowance, and a live worker on the task queue that
   * advertises timeout cleanup (TypeScript workers that run workflows do),
   * or the start is refused with {@link TimeoutCleanupNotSupportedError}.
   */
  timeoutCleanupSeconds?: number;
  /**
   * What to do when the workflow id was used before. The Server's default
   * for `start` is `fail`: the start is refused with a `ServerError` whose
   * reason is `instance_already_started`. For `signalWithStart` the default
   * is `use-existing`, so the open run takes the signal.
   */
  duplicatePolicy?: DuplicatePolicy;
  /** A caller-supplied business key recorded on the run (`business_key`). */
  businessKey?: string;
  /** Plain JSON values recorded with the run and shown in its description (`memo`). */
  memo?: Record<string, unknown>;
  /**
   * Indexed values for workflow listing (`search_attributes`). Each name must
   * be a search attribute registered in the namespace.
   */
  searchAttributes?: Record<string, unknown>;
  /** Aborts the start request. */
  signal?: AbortSignal;
}

/** What signal-with-start does when the workflow id's current run has closed. */
export type ClosedRunPolicy = 'reject' | 'start_new_run';

/** Options for {@link Client.signalWithStart}: a start plus the signal's intake fields. */
export interface SignalWithStartOptions<Args extends readonly unknown[], SignalArgs extends readonly unknown[]> extends StartWorkflowOptions<Args> {
  /** The signal's arguments (default none). */
  signalArgs?: SignalArgs;
  /** The signal's durable command key; resending the same key admits the signal once. A random key is used by default. */
  requestId?: string;
  /** Refuse (`reject`, the default) or start a new run (`start_new_run`) when the current run has closed. */
  closedRunPolicy?: ClosedRunPolicy;
}

/** What signal-with-start did. */
export interface SignalWithStartReceipt {
  /** `started_new`, or `returned_existing_active` when an open run took the signal. */
  readonly startOutcome: string | null;
  /** The signal's durable command id. */
  readonly commandId: string | null;
  /** The signal's request key. */
  readonly requestId: string | null;
  /** Whether the Server returned an earlier admission of the same request key. */
  readonly retained: boolean;
  /** The closed run a `start_new_run` replaced, when there was one. */
  readonly closedRunId: string | null;
}

/** A run's status as the Server reports it; other strings pass through unchanged. */
export type WorkflowStatus = 'pending' | 'running' | 'waiting' | 'completed' | 'failed' | 'cancelled' | 'terminated' | (string & {});

/** A run as describe reports it. `raw` holds the whole answer. */
export interface WorkflowDescription {
  /** The workflow id. */
  readonly workflowId: string;
  /** The described run's id. */
  readonly runId: string;
  /** The workflow type name. */
  readonly workflowType: string;
  /** The run's status. */
  readonly status: WorkflowStatus;
  /** Why the run closed, for example `continued` after continue-as-new; `null` while open or when not reported. */
  readonly closedReason: string | null;
  /** Whether the run has closed. */
  readonly isTerminal: boolean;
  /** The run's position in its continue-as-new chain, when reported. */
  readonly runNumber: number | null;
  /** The run this one continued from, when it was started by continue-as-new. */
  readonly continuedFromRunId: string | null;
  /** The run's task queue, when reported. */
  readonly taskQueue: string | null;
  /** When the run started (ISO 8601), when reported. */
  readonly startedAt: string | null;
  /** The Server's whole describe answer. */
  readonly raw: Record<string, unknown>;
}

/**
 * A start, or a signal-with-start, that reserved timeout cleanup time was
 * refused because no live worker on the task queue advertises timeout
 * cleanup (HTTP 422 `timeout_cleanup_not_supported`). Nothing was started,
 * so the same call can be sent again once such a worker runs.
 */
export class TimeoutCleanupNotSupportedError extends ServerError {
  /** The task queue without such a worker, from the Server's answer or else the one the start named. */
  readonly taskQueue: string;

  constructor(error: ServerError, taskQueue: string) {
    super(error.operation, error.status, error.reason, text(error.body?.['message']) ?? `no live worker on task queue ${taskQueue} advertises timeout cleanup`, error.body, error.retryAfterSeconds);
    this.name = 'TimeoutCleanupNotSupportedError';
    this.taskQueue = text(error.body?.['task_queue']) ?? taskQueue;
  }
}

/** Native's refusal of a start that reserves timeout cleanup time no worker can take. */
const TIMEOUT_CLEANUP_NOT_SUPPORTED = 'timeout_cleanup_not_supported';
/** The longest timeout cleanup allowance Native admits. */
const MAX_TIMEOUT_CLEANUP_SECONDS = 86_400;

/** Sends a start request, raising Native's timeout cleanup refusal as its own error. */
async function sendStart(transport: HttpTransport, operation: string, path: string, request: RequestOptions, taskQueue: string): Promise<Record<string, unknown>> {
  try {
    return await transport.request<Record<string, unknown>>(operation, path, request);
  } catch (error) {
    if (error instanceof ServerError && error.status === 422 && error.reason === TIMEOUT_CLEANUP_NOT_SUPPORTED) {
      throw new TimeoutCleanupNotSupportedError(error, taskQueue);
    }
    throw error;
  }
}

/** A workflow failed. `failureType` is the recorded exception type. */
export class WorkflowFailedError extends Error {
  /** The workflow id. */
  readonly workflowId: string;
  /** The id of the run that failed. */
  readonly runId: string;
  /** The recorded failure type (an `ApplicationFailure` type or error name), or `null` when none was recorded. */
  readonly failureType: string | null;
  /** Whether the failure was recorded as non-retryable. */
  readonly nonRetryable: boolean;
  /** The Server's raw `failure` object, when it sent one. */
  readonly failure: Record<string, unknown> | null;

  constructor(workflowId: string, runId: string, message: string, failure: Record<string, unknown> | null) {
    super(message);
    this.name = 'WorkflowFailedError';
    this.workflowId = workflowId;
    this.runId = runId;
    this.failure = failure;
    const type = failure?.['exception_type'] ?? (failure?.['exception'] as Record<string, unknown> | undefined)?.['type'];
    this.failureType = typeof type === 'string' ? type : null;
    this.nonRetryable = failure?.['non_retryable'] === true;
  }
}

/**
 * A workflow closed without a result: cancelled, terminated or timed out.
 * Native reports a timed-out run with status `failed` and closed reason
 * `timed_out`; `timeoutKind` then names the deadline that expired.
 *
 * A cancelled run whose cleanup threw an error has the closed reason
 * `cleanup_failed`, and `cleanupFailure` says what went wrong.
 */
export class WorkflowClosedError extends Error {
  /** The workflow id. */
  readonly workflowId: string;
  /** The id of the run that closed. */
  readonly runId: string;
  /** The run's final status as the Server reports it, for example `cancelled`, `terminated`, or `failed` for a timed-out run. */
  readonly status: string;
  /** Why the run closed, for example `cancelled` or `timed_out`, when the Server reported it. */
  readonly closedReason: string | null;
  /** For a timed-out run, the deadline that expired (`execution_timeout` or `run_timeout`), when the Server reported it. */
  readonly timeoutKind: string | null;
  /** The error that ended the cleanup of a cancelled run, or null. */
  readonly cleanupFailure: CleanupFailure | null;

  constructor(
    workflowId: string,
    runId: string,
    status: string,
    closedReason: string | null,
    message: string,
    timeoutKind: string | null = null,
    cleanupFailure: CleanupFailure | null = null,
  ) {
    super(message);
    this.name = 'WorkflowClosedError';
    this.workflowId = workflowId;
    this.runId = runId;
    this.status = status;
    this.closedReason = closedReason;
    this.timeoutKind = timeoutKind;
    this.cleanupFailure = cleanupFailure;
  }
}

/** The error that the cleanup of a cancelled run threw. */
export interface CleanupFailure {
  /** The error's type, for example `ActivityFailure`, when the Server knows it. */
  readonly type: string | null;
  /** The error's message. */
  readonly message: string;
}

/** What the Server says about a failed cleanup; null if there was none. */
function cleanupFailureOf(value: unknown): CleanupFailure | null {
  if (value === null || typeof value !== 'object') {
    return null;
  }
  const { type, message } = value as Record<string, unknown>;
  return { type: text(type), message: text(message) ?? '' };
}

/** @internal The sentence for a run that closed without a result. */
export function closedMessage(workflowId: string, status: string, closedReason: string | null, cleanup: CleanupFailure | null): string {
  const closed = `workflow ${workflowId} closed as ${status}${closedReason === null ? '' : ` (${closedReason})`}`;
  return cleanup === null ? closed : `${closed}: its cleanup failed: ${cleanup.type === null ? '' : `${cleanup.type}: `}${cleanup.message}`;
}

/**
 * The run was still open when the `timeoutMs` of {@link WorkflowHandle.result}
 * was over. The run goes on, and `result` can be called again.
 */
export class ResultTimeoutError extends Error {
  /** The workflow id. */
  readonly workflowId: string;
  /** The time that is over, in milliseconds. */
  readonly timeoutMs: number;
  /** Why no worker can take the run's next task, for example a mistyped task queue, or that the Server is away; null when nothing of that kind was seen. */
  readonly waitingFor: string | null;

  constructor(workflowId: string, timeoutMs: number, waitingFor: string | null) {
    const message = `workflow "${workflowId}" was still open after ${timeoutMs / 1000} seconds`;
    super(waitingFor === null ? message : `${message}: ${waitingFor}`);
    this.name = 'ResultTimeoutError';
    this.workflowId = workflowId;
    this.timeoutMs = timeoutMs;
    this.waitingFor = waitingFor;
  }
}

/** The run continued as new, and `result({ followContinueAsNew: false })` does not follow it. */
export class WorkflowContinuedAsNewError extends Error {
  /** The workflow id. */
  readonly workflowId: string;
  /** The id of the run that continued as new. */
  readonly runId: string;

  constructor(workflowId: string, runId: string) {
    super(`workflow ${workflowId} run ${runId} continued as new`);
    this.name = 'WorkflowContinuedAsNewError';
    this.workflowId = workflowId;
    this.runId = runId;
  }
}

/** An update was admitted but its handler failed, or the Server rejected it. */
export class WorkflowUpdateFailedError extends Error {
  /** The workflow id. */
  readonly workflowId: string;
  /** The run that got the update, when the Server named it. */
  readonly runId: string | null;
  /** The Server's update id, when it assigned one. */
  readonly updateId: string | null;
  /** The Server's rejection reason (for example `invalid_update_arguments`), when it sent one. */
  readonly reason: string | null;
  /** The type that the handler or the validator failed with (an `ApplicationFailure` type or error name), or `null` when the Server names none. */
  readonly failureType: string | null;

  /** `cause` is the Server's answer, a {@link ServerError}, when it refused the request itself. */
  constructor(
    workflowId: string,
    updateId: string | null,
    message: string,
    reason: string | null,
    options: { runId?: string | null; failureType?: string | null; cause?: unknown } = {},
  ) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'WorkflowUpdateFailedError';
    this.workflowId = workflowId;
    this.runId = options.runId ?? null;
    this.updateId = updateId;
    this.reason = reason;
    this.failureType = options.failureType ?? null;
  }
}

/** A query was refused: no handler for the name, or the handler threw. */
export class WorkflowQueryFailedError extends Error {
  /** The workflow id. */
  readonly workflowId: string;
  /** The query's wire name. */
  readonly queryName: string;
  /** `rejected_unknown_query` when no handler exists, `query_rejected` when the handler threw. */
  readonly reason: string;

  constructor(workflowId: string, queryName: string, reason: string, message: string) {
    super(message);
    this.name = 'WorkflowQueryFailedError';
    this.workflowId = workflowId;
    this.queryName = queryName;
    this.reason = reason;
  }
}

/** Options for {@link WorkflowHandle.result}. */
export interface ResultOptions {
  /** Aborts the wait. */
  signal?: AbortSignal;
  /**
   * How long to wait for the run to close, in milliseconds (default: without
   * end). Then `result` throws a {@link ResultTimeoutError}, which says so if
   * no worker can take the run's next task. The run goes on.
   */
  timeoutMs?: number;
  /** The longest pause between two reads of the open run (default 500 ms). The first pauses are shorter, from 50 ms. */
  pollIntervalMs?: number;
  /** Follow a continue-as-new chain to the final run (default true). */
  followContinueAsNew?: boolean;
}

/** Options for {@link WorkflowHandle.cancel}. */
export interface CancellationRequestOptions {
  /** How many seconds the run has for its cleanup, from the request on: 1 to 3,600 (default 600). Then the Server closes it as cancelled. */
  cleanupTimeoutSeconds?: number;
}

/** The Server's receipt for a cancellation. */
export interface CancellationRequestReceipt {
  /** The request's id, which the run's history records. Null if the run closed at once. */
  requestId: string | null;
  /** True when the run was cancelled before. The first request and its time limit stay. */
  duplicate: boolean;
  /**
   * True when the run closed at once, without a cleanup: no worker had begun
   * it, or it had more than 10,000 history events.
   */
  closed: boolean;
  /** When the cancellation was first requested (ISO 8601). */
  requestedAt: string | null;
  /** When the run's cleanup time is over (ISO 8601): the Server then closes the run. */
  cleanupDeadlineAt: string | null;
}

/** The Server's receipt for a signal. */
export interface SignalReceipt {
  /** The id of the recorded signal command, when the Server returned one. */
  readonly commandId: string | null;
  /** The run that received the signal, when the Server returned it. */
  readonly runId: string | null;
  /** The signal's request key, which a retry resends to admit the signal once. */
  readonly requestId: string | null;
  /** Whether the Server returned an earlier admission of the same request key instead of admitting the signal again. */
  readonly retained: boolean;
  /**
   * Whether the Server checked that the earlier admission was the same
   * signal: the same name, arguments and run target. It is `false` only for
   * a retained receipt recorded before the Server kept that digest.
   */
  readonly intentVerified: boolean;
}

/** What appending a message to a workflow's message stream did. */
export interface MessageAppendReceipt {
  /** Whether Native holds the message: a new message, or the same message again. */
  readonly accepted: boolean;
  /** Whether the message id was already appended with the same arguments, so nothing was delivered again. */
  readonly duplicate: boolean;
  /** `accepted` or `duplicate`. */
  readonly outcome: string | null;
  /** The stream's name. */
  readonly streamName: string;
  /** The message's id. */
  readonly messageId: string;
  /** The message's position in the stream, from 1. */
  readonly position: number | null;
  /** The position the workflow had consumed through when the message was appended. */
  readonly cursorPosition: number | null;
  /** The run the message was delivered to; `null` for a duplicate. */
  readonly runId: string | null;
}

/** Options for {@link WorkflowHandle.appendMessageWithOptions}. */
export interface AppendMessageOptions {
  /** Aborts the request. */
  signal?: AbortSignal;
}

/** A message id or stream name as Native admits it. */
const STREAM_IDENTIFIER = /^[A-Za-z0-9._:-]+$/;

/** Options for {@link WorkflowHandle.signalWithOptions}. */
export interface SignalOptions {
  /**
   * The signal's durable command key; a random one by default. Resending
   * the same key with the same signal, arguments and run target admits the
   * signal once and returns the original receipt (`retained: true`). The
   * same key with a different signal is refused with a `ServerError`
   * (status 409, reason `request_id_conflict`). Keys are per workflow id,
   * so a retry after the run continued as new still finds its receipt.
   */
  requestId?: string;
  /** Aborts the signal request. */
  signal?: AbortSignal;
}

/** Options for {@link WorkflowHandle.redrive}. */
export interface RedriveOptions {
  /**
   * A label the Server keeps on the redrive command: a non-blank,
   * well-formed string of at most 191 characters, checked before anything is
   * sent. None by default. A label an earlier redrive of the same workflow
   * used is refused with a `ServerError` (status 409, reason
   * `request_id_already_used`).
   */
  requestId?: string;
  /** Aborts the redrive request. */
  signal?: AbortSignal;
}

/** The Server's receipt for a redrive: the new run that continues the failed one. */
export interface RedriveReceipt<Result = unknown> {
  /** The workflow id. */
  readonly workflowId: string;
  /** The failed run that was redriven. */
  readonly sourceRunId: string;
  /** The new run. */
  readonly runId: string;
  /**
   * The step sequence where the new run continues: the failed activity's
   * step, which runs again. The new run reuses the recorded results of the
   * steps before it.
   */
  readonly resumeStepSequence: number;
  /**
   * The new run's first workflow task, or null when the run had already
   * been redriven and the Server returned that earlier redrive's run.
   */
  readonly taskId: string | null;
  /** A handle on the new run. */
  readonly handle: WorkflowHandle<Result>;
}

/** Options for {@link WorkflowHandle.repair}. */
export interface RepairOptions {
  /** Aborts the repair request. */
  signal?: AbortSignal;
}

/**
 * What a repair did: `repair_dispatched` when the Server recovered or
 * created the task the run's progress depended on and dispatched it,
 * `repair_not_needed` when the run already had the task it needed.
 */
export type RepairOutcome = 'repair_dispatched' | 'repair_not_needed';

/** The Server's receipt for an accepted repair. */
export interface RepairReceipt {
  /** The workflow id. */
  readonly workflowId: string;
  /** The run that was repaired: the workflow's current run. */
  readonly runId: string;
  /** The repair command's id in the run's command record. */
  readonly commandId: string;
  /** The repair command's sequence among the run's commands, when the Server returned it. */
  readonly commandSequence: number | null;
  /** What the repair did. */
  readonly outcome: RepairOutcome;
  /**
   * The Server's definition routing for the run's next workflow task (for
   * example whether a worker with the run's recorded definition fingerprint
   * is live), when it returned one.
   */
  readonly definitionRouting: Readonly<Record<string, unknown>> | null;
}

/** Options for {@link WorkflowHandle.update}. */
export interface UpdateOptions {
  /** An idempotency key; a random one by default. Resending the same key returns the original outcome. */
  requestId?: string;
  /** Aborts the update request and the outcome reads. */
  signal?: AbortSignal;
}

type Name<R> = R | string;

/** How long one update request or outcome read waits on the Server. */
const UPDATE_WAIT_SECONDS = 30;

function nameOf(kind: string, reference: { readonly name: string } | string): string {
  return wireName(kind, typeof reference === 'string' ? reference : reference?.name);
}

function text(value: unknown): string | null {
  return typeof value === 'string' && value !== '' ? value : null;
}

/** The start request fields shared by `start` and `signalWithStart`. */
function startFields(workflow: { readonly name: string } | string, options: StartWorkflowOptions<readonly unknown[]>): Record<string, unknown> {
  const body: Record<string, unknown> = {
    workflow_type: nameOf('workflow', workflow),
    task_queue: options.taskQueue,
    input: encodeArguments(options.args ?? []),
  };
  if (options.executionTimeoutSeconds !== undefined) {
    body['execution_timeout_seconds'] = options.executionTimeoutSeconds;
  }
  if (options.runTimeoutSeconds !== undefined) {
    body['run_timeout_seconds'] = options.runTimeoutSeconds;
  }
  const cleanup = options.timeoutCleanupSeconds;
  if (cleanup !== undefined) {
    if (!Number.isSafeInteger(cleanup) || cleanup < 1 || cleanup > MAX_TIMEOUT_CLEANUP_SECONDS) {
      throw new TypeError(`start option timeoutCleanupSeconds is a whole number of seconds from 1 to ${MAX_TIMEOUT_CLEANUP_SECONDS}`);
    }
    const timeouts = [options.executionTimeoutSeconds, options.runTimeoutSeconds].filter((value): value is number => value !== undefined);
    if (timeouts.length === 0 || timeouts.some((timeout) => cleanup >= timeout)) {
      throw new TypeError('start option timeoutCleanupSeconds needs executionTimeoutSeconds or runTimeoutSeconds, each longer than the allowance');
    }
    body['timeout_cleanup_seconds'] = cleanup;
  }
  if (options.duplicatePolicy !== undefined) {
    body['duplicate_policy'] = options.duplicatePolicy;
  }
  if (options.businessKey !== undefined) {
    body['business_key'] = options.businessKey;
  }
  for (const [field, value] of [
    ['memo', options.memo],
    ['search_attributes', options.searchAttributes],
  ] as const) {
    if (value !== undefined) {
      if (value === null || typeof value !== 'object' || Array.isArray(value)) {
        throw new TypeError(`start option ${field} is an object of named values`);
      }
      body[field] = value;
    }
  }
  return body;
}

/** A request id the Server deduplicates retries on, so it must not collide. */
function randomRequestId(): string {
  return `sdk-typescript-${randomUUID()}`;
}

/** The key prefix the Server keeps for signals that workflow code sends. */
const WORKFLOW_SIGNAL_KEY_PREFIX = 'workflow-signal:';
/** The key prefix the Server keeps for its bridge commands. */
const BRIDGE_KEY_PREFIX = 'dw-bridge:';

/**
 * Checks a caller's command key as the Server does, before anything is
 * sent: a non-blank, well-formed string of at most 255 code points that
 * does not start with a reserved prefix.
 */
function checkRequestId(kind: string, requestId: unknown): string {
  if (typeof requestId !== 'string' || requestId.trim() === '' || !requestId.isWellFormed() || [...requestId].length > 255) {
    throw new TypeError(`a ${kind} requestId is a non-blank, well-formed string of at most 255 characters`);
  }
  if (requestId.trimStart().slice(0, BRIDGE_KEY_PREFIX.length).toLowerCase() === BRIDGE_KEY_PREFIX) {
    throw new TypeError(`a ${kind} requestId must not start with the Server's reserved ${BRIDGE_KEY_PREFIX} prefix`);
  }
  if (kind !== 'update' && requestId.startsWith(WORKFLOW_SIGNAL_KEY_PREFIX)) {
    throw new TypeError(`a ${kind} requestId must not start with ${WORKFLOW_SIGNAL_KEY_PREFIX}, which the Server keeps for signals sent by workflow code`);
  }
  return requestId;
}

/** The longest redrive label Native accepts, in characters. */
const MAX_REDRIVE_REQUEST_ID = 191;

/** Checks a redrive label as Native does, before anything is sent. */
function checkRedriveRequestId(requestId: unknown): string {
  if (typeof requestId !== 'string' || requestId.trim() === '' || !requestId.isWellFormed() || [...requestId].length > MAX_REDRIVE_REQUEST_ID) {
    throw new TypeError(`a redrive requestId is a non-blank, well-formed string of at most ${MAX_REDRIVE_REQUEST_ID} characters`);
  }
  return requestId;
}

/** The path of one namespace under `/namespaces`. */
function namespacePath(name: string): string {
  return `/${segment(wireName('namespace', name))}`;
}

/**
 * A client for one Server and namespace.
 *
 * ```ts
 * const client = new Client({ endpoint: 'http://localhost:8080', token: process.env.DW_OPERATOR_TOKEN });
 * const handle = await client.start(fulfil, { workflowId: 'order-42', taskQueue: 'orders', args: ['order-42', 1999] });
 * console.log(await handle.result());
 * ```
 */
export class Client {
  /** The HTTP transport every request goes through. */
  readonly transport: HttpTransport;
  readonly #longs: LongDecoding;
  readonly #payloads: ExternalPayloads;
  /** Where the client reports what the application should know. */
  readonly logger: Logger;

  constructor(options: ClientOptions) {
    this.logger = options.logger ?? CONSOLE_LOGGER;
    this.transport = new HttpTransport(options);
    this.#longs = options.longs ?? 'number';
    this.#payloads = new ExternalPayloads(this.transport, options.externalPayloads ?? {});
  }

  /**
   * Replaces every external payload envelope inside `value`, in place, with
   * the inline envelope it stands for, after fetching the bytes from the
   * namespace and verifying their size and SHA-256. Use it on values read
   * outside the handle methods, such as a history from
   * {@link WorkflowHandle.history} before an offline `replay`. Returns
   * `value`; an envelope passed as `value` itself comes back replaced.
   * Throws {@link ExternalPayloadError} when a payload cannot be fetched or
   * does not match its reference.
   */
  async resolveExternalPayloads<T>(value: T): Promise<T> {
    return this.#payloads.resolve(value);
  }

  /**
   * Starts a workflow and returns a handle bound to the new (or reused) run.
   *
   * Pass a wire name instead of a definition for a workflow in another language.
   */
  async start<Args extends readonly unknown[], Result>(
    workflow: WorkflowDefinition<Args, Result> | string,
    options: StartWorkflowOptions<Args> & RequiredArgs<Args>,
  ): Promise<WorkflowHandle<Result>> {
    const body: Record<string, unknown> = { workflow_id: options.workflowId, ...startFields(workflow, options) };
    await this.offload(body, [{ holder: body, key: 'input' }]);
    const request: { plane: 'control'; body: unknown; signal?: AbortSignal } = { plane: 'control', body };
    if (options.signal !== undefined) {
      request.signal = options.signal;
    }
    const answer = await sendStart(this.transport, 'start workflow', '/workflows', request, options.taskQueue);
    const runId = text(answer['run_id']);
    if (runId === null || answer['workflow_id'] !== options.workflowId) {
      throw new ServerError('start workflow', 200, 'invalid_start_receipt', 'the start answer names another workflow or no run', answer, null);
    }
    return new WorkflowHandle<Result>(this, options.workflowId, runId, text(answer['outcome']));
  }

  /**
   * Starts the workflow, or reuses its open run, and admits one signal on
   * that run in one transaction, so the signal cannot be lost to a run that
   * closes between a start and a signal.
   */
  async signalWithStart<Args extends readonly unknown[], Result, SignalArgs extends readonly unknown[]>(
    workflow: WorkflowDefinition<Args, Result> | string,
    signal: Name<SignalReference<SignalArgs>>,
    options: SignalWithStartOptions<Args, SignalArgs> & RequiredArgs<Args>,
  ): Promise<{
    /** A handle bound to the run that took the signal. */
    handle: WorkflowHandle<Result>;
    /** What the Server did. */
    receipt: SignalWithStartReceipt;
  }> {
    const name = nameOf('signal', signal);
    const body: Record<string, unknown> = {
      ...startFields(workflow, options),
      signal_input: encodeArguments(options.signalArgs ?? []),
      request_id: options.requestId === undefined ? randomRequestId() : checkRequestId('signal', options.requestId),
    };
    if (options.closedRunPolicy !== undefined) {
      body['closed_run_policy'] = options.closedRunPolicy;
    }
    await this.offload(body, [
      { holder: body, key: 'input' },
      { holder: body, key: 'signal_input' },
    ]);
    const request: { plane: 'control'; body: unknown; signal?: AbortSignal } = { plane: 'control', body };
    if (options.signal !== undefined) {
      request.signal = options.signal;
    }
    const answer = await sendStart(this.transport, 'signal with start', `/workflows/${segment(options.workflowId)}/signal-with-start/${segment(name)}`, request, options.taskQueue);
    const runId = text(answer['run_id']);
    if (runId === null || answer['workflow_id'] !== options.workflowId) {
      throw new ServerError('signal with start', 200, 'invalid_signal_with_start_receipt', 'the answer names another workflow or no run', answer, null);
    }
    const outcome = text(answer['start_outcome']);
    return {
      handle: new WorkflowHandle<Result>(this, options.workflowId, runId, outcome),
      receipt: {
        startOutcome: outcome,
        commandId: text(answer['command_id']),
        requestId: text(answer['request_id']),
        retained: answer['retained'] === true,
        closedRunId: text(answer['closed_run_id']),
      },
    };
  }

  /** Creates a schedule that starts a workflow on a cron or interval spec. */
  async createSchedule(options: ScheduleOptions): Promise<ScheduleHandle> {
    const answer = await this.transport.request<Record<string, unknown>>('create schedule', '/schedules', { plane: 'control', body: createScheduleBody(options) });
    return createdSchedule(this.transport, options, answer);
  }

  /** A handle for an existing schedule. */
  scheduleHandle(scheduleId: string): ScheduleHandle {
    return new ScheduleHandle(this.transport, scheduleId);
  }

  /** Lists schedules, one page at a time. */
  async listSchedules(options: ScheduleListOptions = {}): Promise<SchedulePage> {
    const answer = await this.transport.request<Record<string, unknown>>('list schedules', '/schedules', { plane: 'control', query: scheduleListQuery(options) });
    const schedules = Array.isArray(answer['schedules']) ? (answer['schedules'] as unknown[]) : [];
    return {
      schedules: schedules.filter((entry): entry is Record<string, unknown> => entry !== null && typeof entry === 'object').map(scheduleDescription),
      nextPageToken: text(answer['next_page_token']),
    };
  }

  /**
   * Lists one page of the namespace's runs, newest first, with one request
   * (`GET /api/workflows`). Filter with a visibility `query` over run fields
   * and registered search attributes, a `workflowType` and a `status`. Pass
   * the page's `nextPageToken` back, with the same filters, for the next
   * page, or use {@link Client.workflows} to follow every page. Each run is
   * an entry, so a workflow that continued as new appears once per run. A
   * list is not a snapshot: runs that start or close between pages can move
   * between them.
   *
   * Options are checked before anything is sent. The Server refuses a
   * malformed query with a `ServerError` (status 422); an answer whose
   * entries, count or token do not hold together is a `ServerError` with
   * reason `invalid_workflow_list`.
   *
   * ```ts
   * const page = await client.listWorkflows({ query: 'WorkflowType = "orders.fulfil" AND OrderStage = "packed"' });
   * ```
   */
  async listWorkflows(options: WorkflowListOptions = {}): Promise<WorkflowPage> {
    const query = workflowListQuery(options);
    const request: { plane: 'control'; query: Record<string, string | number>; signal?: AbortSignal } = { plane: 'control', query };
    if (options.signal !== undefined) {
      request.signal = options.signal;
    }
    const answer = await this.transport.request<Record<string, unknown>>('list workflows', '/workflows', request);
    return workflowPage(answer, options);
  }

  /**
   * Every run the filters match, page by page, as an async iterable:
   * `for await (const run of client.workflows({ query }))`. It reads the
   * next page only when the loop reaches it, starting from
   * `options.nextPageToken` when one is given.
   */
  async *workflows(options: WorkflowListOptions = {}): AsyncGenerator<WorkflowSummary, void, undefined> {
    let page = await this.listWorkflows(options);
    for (;;) {
      yield* page.workflows;
      if (page.nextPageToken === null) {
        return;
      }
      page = await this.listWorkflows({ ...options, nextPageToken: page.nextPageToken });
    }
  }

  /**
   * Lists worker sessions in this namespace (`GET /api/worker-sessions`),
   * newest change first, together with aggregate status counts.
   */
  async workerSessions(options: WorkerSessionQueryOptions = {}): Promise<WorkerSessionList> {
    const request: { plane: 'control'; signal?: AbortSignal } = { plane: 'control' };
    if (options.signal !== undefined) {
      request.signal = options.signal;
    }
    const answer = await this.transport.request<Record<string, unknown>>('list worker sessions', '/worker-sessions', request);
    return workerSessionList('list worker sessions', answer);
  }

  /**
   * Reads the diagnostic snapshot of one worker session
   * (`GET /api/worker-sessions/{sessionId}`).
   */
  async workerSession(sessionId: string, options: WorkerSessionQueryOptions = {}): Promise<WorkerSessionDescription> {
    const id = wireName('worker session id', sessionId);
    const request: { plane: 'control'; signal?: AbortSignal } = { plane: 'control' };
    if (options.signal !== undefined) {
      request.signal = options.signal;
    }
    const answer = await this.transport.request<Record<string, unknown>>('describe worker session', `/worker-sessions/${segment(id)}`, request);
    return workerSessionDescription('describe worker session', answer['session']);
  }

  /** Lists the namespaces this client's credential can see (`GET /api/namespaces`). */
  async listNamespaces(options: NamespaceRequestOptions = {}): Promise<NamespaceDescription[]> {
    return namespaceList('list namespaces', await this.#namespaces('list namespaces', 'GET', '', options));
  }

  /** Reads one namespace's settings (`GET /api/namespaces/{name}`). An unknown name is a `ServerError` (404, `namespace_not_found`). */
  async describeNamespace(name: string, options: NamespaceRequestOptions = {}): Promise<NamespaceDescription> {
    return namespaceDescription('describe namespace', await this.#namespaces('describe namespace', 'GET', namespacePath(name), options));
  }

  /**
   * Creates a namespace (`POST /api/namespaces`). The Server stores the name
   * in lower case. A name in use is a `ServerError` (409,
   * `namespace_already_exists`). Creating, changing and deleting a namespace
   * need an administrator's credential.
   *
   * ```ts
   * await client.createNamespace('orders-prod', { retentionDays: 14, maxWorkflowRunTimeoutSeconds: 86_400 });
   * ```
   */
  async createNamespace(name: string, options: CreateNamespaceOptions = {}): Promise<NamespaceDescription> {
    return namespaceDescription('create namespace', await this.#namespaces('create namespace', 'POST', '', options, createNamespaceBody(name, options)));
  }

  /** Changes a namespace's settings (`PUT /api/namespaces/{name}`). Only the options given are sent. */
  async updateNamespace(name: string, options: UpdateNamespaceOptions): Promise<NamespaceDescription> {
    return namespaceDescription('update namespace', await this.#namespaces('update namespace', 'PUT', namespacePath(name), options, updateNamespaceBody(options)));
  }

  /**
   * Deletes a namespace with every workflow, schedule and setting in it
   * (`DELETE /api/namespaces/{name}`), and returns what was deleted. The
   * Server asks for no confirmation, deletes open runs too, and does not
   * exempt the `default` namespace. This cannot be undone.
   */
  async deleteNamespace(name: string, options: NamespaceRequestOptions = {}): Promise<NamespaceDescription> {
    return namespaceDescription('delete namespace', await this.#namespaces('delete namespace', 'DELETE', namespacePath(name), options));
  }

  /** Sets where the Server stores a namespace's large payloads (`PUT /api/namespaces/{name}/external-storage`). */
  async setNamespaceExternalStorage(name: string, options: NamespaceExternalStorageOptions): Promise<NamespaceDescription> {
    const operation = 'set namespace external storage';
    return namespaceDescription(operation, await this.#namespaces(operation, 'PUT', `${namespacePath(name)}/external-storage`, options, externalStorageBody(options)));
  }

  async #namespaces(
    operation: string,
    method: 'GET' | 'POST' | 'PUT' | 'DELETE',
    path: string,
    options: NamespaceRequestOptions,
    body?: Record<string, unknown>,
  ): Promise<unknown> {
    return this.transport.request(operation, `/namespaces${path}`, {
      method,
      plane: 'control',
      ...(body === undefined ? {} : { body }),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
  }

  /** A handle for an existing workflow. Without `runId` it targets the current run. */
  handle<Result = unknown>(workflowId: string, runId?: string): WorkflowHandle<Result> {
    return new WorkflowHandle<Result>(this, workflowId, runId ?? null, null);
  }

  /** @internal Decodes a result envelope with the client's long mode. */
  decode(value: unknown): unknown {
    return fromEnvelope(value, { longs: this.#longs });
  }

  /** @internal Fetches a result envelope stored by reference, then decodes it. */
  async read(value: unknown): Promise<unknown> {
    return this.decode(await this.#payloads.resolve(value));
  }

  /** @internal Stores the inputs in `slots` that the storage policy keeps by reference. */
  async offload(body: Record<string, unknown>, slots: readonly PayloadSlot[]): Promise<void> {
    await this.#payloads.offload(body, slots, 'request', { kind: 'client' });
  }

  /** @internal */
  decodeArguments(value: unknown): unknown[] {
    return decodeArguments(value, { longs: this.#longs });
  }
}

function describeAnswer(answer: Record<string, unknown>): WorkflowDescription {
  return Object.freeze({
    workflowId: String(answer['workflow_id'] ?? ''),
    runId: String(answer['run_id'] ?? ''),
    workflowType: String(answer['workflow_type'] ?? ''),
    status: String(answer['status'] ?? ''),
    closedReason: text(answer['closed_reason']),
    isTerminal: answer['is_terminal'] === true,
    runNumber: typeof answer['run_number'] === 'number' ? answer['run_number'] : null,
    continuedFromRunId: text(answer['continued_from_run_id']),
    taskQueue: text(answer['task_queue']),
    startedAt: text(answer['started_at']),
    raw: answer,
  });
}

/** A workflow, or one run of it. */
export class WorkflowHandle<Result = unknown> {
  /** The client the handle sends its requests through. */
  readonly client: Client;
  /** The workflow id. */
  readonly workflowId: string;
  /** The run this handle targets, or null for the current run. */
  readonly runId: string | null;
  /** The start outcome (`started_new`, `returned_existing_active`, …) when this handle came from `start`. */
  readonly startOutcome: string | null;

  constructor(client: Client, workflowId: string, runId: string | null, startOutcome: string | null) {
    if (typeof workflowId !== 'string' || workflowId === '') {
      throw new TypeError('a workflow handle needs a workflow id');
    }
    this.client = client;
    this.workflowId = workflowId;
    this.runId = runId;
    this.startOutcome = startOutcome;
  }

  #path(suffix = ''): string {
    const base = `/workflows/${segment(this.workflowId)}`;
    return this.runId === null ? `${base}${suffix}` : `${base}/runs/${segment(this.runId)}${suffix}`;
  }

  #request<T = Record<string, unknown>>(operation: string, path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
    const options: { plane: 'control'; body?: unknown; signal?: AbortSignal } = { plane: 'control' };
    if (body !== undefined) {
      options.body = body;
    }
    if (signal !== undefined) {
      options.signal = signal;
    }
    return this.client.transport.request<T>(operation, path, options);
  }

  /** Describes the targeted run (or the current run). */
  async describe(signal?: AbortSignal): Promise<WorkflowDescription> {
    return describeAnswer(await this.#request('describe workflow', this.#path(), undefined, signal));
  }

  /** One of the run's output streams, which workflow code writes with `ctx.appendWorkflowStream`. Sends no request. */
  workflowStream(name: string): WorkflowStreamHandle {
    return new WorkflowStreamHandle(this, name);
  }

  /** Lists the output streams of the run. Without a run ID in the handle, those of the current run. */
  async workflowStreams(signal?: AbortSignal): Promise<WorkflowStreamDescription[]> {
    return await listStreams(this.client, this.workflowId, this.runId ?? (await this.describe(signal)).runId, signal);
  }

  /**
   * Waits for the run to close and returns its decoded result. A failed run
   * throws `WorkflowFailedError`; a cancelled, terminated or timed-out run
   * throws `WorkflowClosedError`. A continue-as-new chain is followed to its
   * final run unless `followContinueAsNew` is false.
   *
   * A Server that is away for a while doesn't end the wait: the client logs a
   * warning and goes on asking until `timeoutMs` is over, or without a timeout
   * for 5 minutes. A refusal (401, 403, 404) ends it at once.
   */
  async result(options: ResultOptions = {}): Promise<Result> {
    const { timeoutMs, signal } = options;
    if (timeoutMs !== undefined && !(timeoutMs > 0 && timeoutMs <= MAX_TIMER_MS)) {
      throw new TypeError(`timeoutMs must be a number of milliseconds above 0 and up to ${MAX_TIMER_MS}`);
    }
    const watch = new WaitWatch(this.client, this.workflowId, this.runId, timeoutMs);
    if (timeoutMs === undefined) {
      const patience = new Patience(this.client.logger, this.workflowId, false, (ms) => wait(ms, signal));
      return this.#closedResult(options, patience).finally(() => watch.stop());
    }
    const expired = new AbortController();
    const timer = setTimeout(() => expired.abort(), timeoutMs);
    const either = signal === undefined ? expired.signal : AbortSignal.any([signal, expired.signal]);
    const patience = new Patience(this.client.logger, this.workflowId, true, (ms) => wait(ms, either));
    try {
      return await this.#closedResult({ ...options, signal: either }, patience);
    } catch (error) {
      const stopped = error === expired.signal.reason || (error instanceof TransportError && error.code === 'aborted');
      throw stopped && expired.signal.aborted && signal?.aborted !== true ? new ResultTimeoutError(this.workflowId, timeoutMs, patience.seen ?? watch.seen) : error;
    } finally {
      clearTimeout(timer);
      watch.stop();
    }
  }

  /** One read of a wait, which a silent Server doesn't hold up for good. */
  async #read(operation: string, path: string, signal: AbortSignal | undefined): Promise<Record<string, unknown>> {
    return await this.client.transport.request<Record<string, unknown>>(operation, path, {
      plane: 'control',
      timeoutMs: RESULT_READ_TIMEOUT_MS,
      ...(signal === undefined ? {} : { signal }),
    });
  }

  async #closedResult(options: ResultOptions, patience: Patience): Promise<Result> {
    const interval = options.pollIntervalMs ?? 500;
    let pause = Math.min(50, interval);
    let runId = this.runId;
    for (;;) {
      const path = runId === null ? `/workflows/${segment(this.workflowId)}` : `/workflows/${segment(this.workflowId)}/runs/${segment(runId)}`;
      const answer = await patience.ask(() => this.#read('read workflow result', path, options.signal));
      const description = describeAnswer(answer);
      if (!description.isTerminal) {
        await wait(pause, options.signal);
        pause = Math.min(pause * 1.5, interval);
        continue;
      }
      if (description.status === 'completed' && description.closedReason === 'continued') {
        runId = await this.#continuedRun(description, interval, options, patience);
        continue;
      }
      if (description.status === 'completed') {
        return (await patience.ask(() => this.client.read(answer['output_envelope'] ?? null))) as Result;
      }
      throw this.#closedError(description, answer);
    }
  }

  /**
   * The run a continued run continued as, or null (after one poll interval)
   * while the current run is still the continued one. Throws when the
   * options do not follow continue-as-new.
   */
  async #continuedRun(description: WorkflowDescription, interval: number, options: ResultOptions, patience: Patience): Promise<string | null> {
    if (options.followContinueAsNew === false) {
      throw new WorkflowContinuedAsNewError(this.workflowId, description.runId);
    }
    const current = describeAnswer(await patience.ask(() => this.#read('describe workflow', `/workflows/${segment(this.workflowId)}`, options.signal)));
    const runId = current.runId !== description.runId ? current.runId : null;
    if (runId === null) {
      await wait(interval, options.signal);
    }
    return runId;
  }

  /**
   * How one run ended: null while it's open, else the run it continued as,
   * and the error `result()` throws for a run that didn't complete.
   *
   * @internal
   */
  async runEnd(runId: string, options: ResultOptions, patience: Patience): Promise<{ next: string | null; error: Error | null } | null> {
    const answer = await patience.ask(() => this.#read('describe workflow', `/workflows/${segment(this.workflowId)}/runs/${segment(runId)}`, options.signal));
    const description = describeAnswer(answer);
    if (!description.isTerminal) {
      return null;
    }
    if (description.status !== 'completed') {
      return { next: null, error: this.#closedError(description, answer) };
    }
    let next: string | null = null;
    while (description.closedReason === 'continued' && options.followContinueAsNew !== false && next === null) {
      next = await this.#runAfter(description.runNumber ?? 0, options, patience);
      if (next === null) {
        await wait(500, options.signal);
      }
    }
    return { next, error: null };
  }

  /** The first run after run `number`: the one it continued as, not the current one, which may be many runs on. */
  async #runAfter(number: number, options: ResultOptions, patience: Patience): Promise<string | null> {
    let found: { number: number; runId: string | null } | null = null;
    // Newest first, because a reader is seldom many runs behind.
    for (let token: string | null = ''; token !== null && found?.number !== number + 1; ) {
      const path = `/workflows/${segment(this.workflowId)}/runs?order=desc&page_size=100${token === '' ? '' : `&next_page_token=${encodeURIComponent(token)}`}`;
      const page: Record<string, unknown> = await patience.ask(() => this.#read('list workflow runs', path, options.signal));
      const later = (Array.isArray(page['runs']) ? (page['runs'] as Record<string, unknown>[]) : []).filter((run) => Number(run['run_number']) > number);
      for (const run of later) {
        if (found === null || Number(run['run_number']) < found.number) {
          found = { number: Number(run['run_number']), runId: text(run['run_id']) };
        }
      }
      token = later.length === 0 ? null : text(page['next_page_token']);
    }
    return found?.runId ?? null;
  }

  /** The error for a run that closed other than completed: failed, timed out, cancelled or terminated. */
  #closedError(description: WorkflowDescription, answer: Record<string, unknown>): WorkflowClosedError | WorkflowFailedError {
    const failure = answer['failure'];
    const record = failure !== null && typeof failure === 'object' ? (failure as Record<string, unknown>) : null;
    if (description.status === 'failed' && description.closedReason === 'timed_out') {
      // Native closes a run whose deadline expired as failed, with the
      // timeout kind as the failure's reason.
      const kind = text(record?.['timeout_kind']) ?? text(record?.['reason']);
      return new WorkflowClosedError(
        this.workflowId,
        description.runId,
        description.status,
        description.closedReason,
        `workflow ${this.workflowId} timed out${kind === null ? '' : ` (${kind})`}`,
        kind,
      );
    }
    if (description.status === 'failed') {
      const message = text(record?.['message']) ?? text(answer['error']) ?? `workflow ${this.workflowId} failed`;
      return new WorkflowFailedError(this.workflowId, description.runId, message, record);
    }
    const { status, closedReason, runId } = description;
    const cleanup = cleanupFailureOf(answer['cleanup_failure']);
    return new WorkflowClosedError(this.workflowId, runId, status, closedReason, closedMessage(this.workflowId, status, closedReason, cleanup), null, cleanup);
  }

  /**
   * Sends a signal with its arguments, under a random request key the
   * receipt reports. To retry safely after an uncertain outcome, send the
   * signal with {@link WorkflowHandle.signalWithOptions} and your own key.
   */
  async signal<Args extends readonly unknown[]>(signal: Name<SignalReference<Args>>, ...args: Args): Promise<SignalReceipt> {
    return this.signalWithOptions(signal, args);
  }

  /**
   * Sends a signal under a request key: a random one, or `options.requestId`.
   * Resending the same key with the same signal, arguments and run target
   * admits the signal once, even after the run continued as new, and the
   * receipt reports `retained: true`. The key is checked before anything is
   * sent: a non-blank string of at most 255 characters that does not start
   * with `workflow-signal:` or `dw-bridge:`, which the Server keeps for
   * itself.
   */
  async signalWithOptions<Args extends readonly unknown[]>(signal: Name<SignalReference<Args>>, args: Args, options: SignalOptions = {}): Promise<SignalReceipt> {
    const name = nameOf('signal', signal);
    const requestId = options.requestId === undefined ? randomRequestId() : checkRequestId('signal', options.requestId);
    const body: Record<string, unknown> = { request_id: requestId, input: encodeArguments(args) };
    await this.client.offload(body, [{ holder: body, key: 'input' }]);
    const answer = await this.#request('signal workflow', this.#path(`/signal/${segment(name)}`), body, options.signal);
    return Object.freeze({
      commandId: text(answer['command_id']),
      runId: text(answer['run_id']),
      requestId: text(answer['request_id']) ?? requestId,
      retained: answer['retained'] === true,
      intentVerified: answer['retained'] !== true || answer['intent_verified'] === true,
    });
  }

  /**
   * Appends a message to the workflow's inbound message stream `stream`,
   * which workflow code reads with `ctx.messageStream(stream).receive()`.
   * Native assigns the message the stream's next position and delivers it
   * to the current run; appending the same `messageId` again with the same
   * arguments returns the original position (`duplicate: true`) and
   * delivers nothing, and with other arguments is a `ServerError` (409,
   * `message_identity_conflict`). Unconsumed messages carry over when the
   * run continues as new. The stream name is 1 to 128 and the message id 1
   * to 191 letters, digits, `.`, `_`, `:` or `-`, checked before sending.
   * Messages always target the workflow's current run. The arguments are
   * sent inline, never offloaded to external payload storage, which Native
   * does not resolve for message streams.
   */
  async appendMessage(stream: string, messageId: string, ...args: readonly unknown[]): Promise<MessageAppendReceipt> {
    return this.appendMessageWithOptions(stream, messageId, args);
  }

  /** {@link WorkflowHandle.appendMessage} with request options. */
  async appendMessageWithOptions(stream: string, messageId: string, args: readonly unknown[], options: AppendMessageOptions = {}): Promise<MessageAppendReceipt> {
    if (typeof stream !== 'string' || stream.length > 128 || !STREAM_IDENTIFIER.test(stream)) {
      throw new TypeError('a message stream name is 1 to 128 letters, digits, dots, underscores, colons or hyphens');
    }
    if (typeof messageId !== 'string' || messageId.length > 191 || !STREAM_IDENTIFIER.test(messageId)) {
      throw new TypeError('a message id is 1 to 191 letters, digits, dots, underscores, colons or hyphens');
    }
    // Native does not resolve a message's external payload reference (501
    // message_stream_external_payload_unavailable), so the input is inline.
    const body = { message_id: messageId, input: encodeArguments(args) };
    const answer = await this.#request('append message', `/workflows/${segment(this.workflowId)}/message-streams/${segment(stream)}/messages`, body, options.signal);
    const position = answer['position'];
    const cursor = answer['cursor_position'];
    return Object.freeze({
      accepted: answer['accepted'] === true,
      duplicate: answer['duplicate'] === true,
      outcome: text(answer['outcome']),
      streamName: text(answer['stream_name']) ?? stream,
      messageId: text(answer['message_id']) ?? messageId,
      position: typeof position === 'number' && Number.isSafeInteger(position) ? position : null,
      cursorPosition: typeof cursor === 'number' && Number.isSafeInteger(cursor) ? cursor : null,
      runId: text(answer['run_id']),
    });
  }

  /**
   * Runs a query on a worker and returns its decoded result.
   *
   * Without a handler for it, the query fails with a
   * {@link WorkflowQueryFailedError} whose reason is `rejected_unknown_query`.
   */
  async query<Args extends readonly unknown[], R>(query: Name<QueryReference<Args, R>>, ...args: Args): Promise<R> {
    const name = nameOf('query', query);
    const body: Record<string, unknown> = { input: encodeArguments(args) };
    await this.client.offload(body, [{ holder: body, key: 'input' }]);
    let answer: Record<string, unknown>;
    try {
      answer = await this.#request('query workflow', this.#path(`/query/${segment(name)}`), body);
    } catch (error) {
      if (error instanceof ServerError && (error.reason === 'query_rejected' || error.reason === 'rejected_unknown_query')) {
        throw new WorkflowQueryFailedError(this.workflowId, name, error.reason, error.body !== null ? text(error.body['message']) ?? error.message : error.message);
      }
      throw error;
    }
    return (await this.client.read(answer['result_envelope'] ?? null)) as R;
  }

  /**
   * Sends an update and waits for its outcome. The handler's result is
   * returned; a failed handler or a rejected update throws
   * `WorkflowUpdateFailedError`. Once the Server has accepted the update, the
   * wait goes on while the Server is away, for up to 5 minutes. A request that
   * gets no answer before that ends with its error: send it again with the
   * same `requestId`, and it counts once.
   *
   * Sending an update again under the same `requestId` returns the first
   * outcome:
   *
   * ```ts
   * const items = await handle.update(addItem, ['sku-1', 2], { requestId: 'add-sku-1' });
   * ```
   */
  async update<Args extends readonly unknown[], R>(
    update: Name<UpdateReference<Args, R>>,
    args: Args,
    options: UpdateOptions = {},
  ): Promise<R> {
    const name = nameOf('update', update);
    const requestId = options.requestId === undefined ? randomRequestId() : checkRequestId('update', options.requestId);
    const body: Record<string, unknown> = { request_id: requestId, input: encodeArguments(args), wait_for: 'completed', wait_timeout_seconds: UPDATE_WAIT_SECONDS };
    await this.client.offload(body, [{ holder: body, key: 'input' }]);
    let answer: Record<string, unknown>;
    try {
      answer = await this.#request('update workflow', this.#path(`/update/${segment(name)}`), body, options.signal);
    } catch (error) {
      throw this.#updateError(error);
    }
    const updateId = text(answer['update_id']);
    const patience = new Patience(this.client.logger, this.workflowId, false, (ms) => wait(ms, options.signal));
    for (;;) {
      const outcome = await this.#updateOutcome(answer);
      if (outcome.done) {
        return outcome.value as R;
      }
      if (updateId === null) {
        throw new WorkflowUpdateFailedError(this.workflowId, null, 'the Server accepted the update without an update id', null);
      }
      answer = await this.#readUpdate(updateId, options.signal, patience);
    }
  }

  /** Reads an update's outcome, waiting on the Server for up to UPDATE_WAIT_SECONDS. */
  async #readUpdate(updateId: string, signal: AbortSignal | undefined, patience: Patience): Promise<Record<string, unknown>> {
    const read: { plane: 'control'; query: Record<string, string | number>; timeoutMs: number; signal?: AbortSignal } = {
      plane: 'control',
      timeoutMs: RESULT_READ_TIMEOUT_MS + UPDATE_WAIT_SECONDS * 1_000,
      query: { wait_for: 'completed', wait_timeout_seconds: UPDATE_WAIT_SECONDS },
    };
    if (signal !== undefined) {
      read.signal = signal;
    }
    try {
      return await patience.ask(() => this.client.transport.request<Record<string, unknown>>('read workflow update', `/workflows/${segment(this.workflowId)}/updates/${segment(updateId)}`, read));
    } catch (error) {
      throw this.#updateError(error);
    }
  }

  /** A refusal that reports a failed or rejected update as `WorkflowUpdateFailedError`; any other error as is. */
  #updateError(error: unknown): unknown {
    if (error instanceof ServerError && error.body !== null && (error.body['update_status'] === 'rejected' || error.body['update_status'] === 'failed')) {
      return this.#updateFailure(error.body, error);
    }
    return error;
  }

  async #updateOutcome(answer: Record<string, unknown>): Promise<{ done: false } | { done: true; value: unknown }> {
    const status = answer['update_status'];
    if (status === 'completed') {
      return { done: true, value: await this.client.read(answer['result_envelope'] ?? null) };
    }
    if (status === 'failed' || status === 'rejected') {
      throw this.#updateFailure(answer);
    }
    return { done: false };
  }

  #updateFailure(answer: Record<string, unknown>, cause?: ServerError): WorkflowUpdateFailedError {
    const reason = text(answer['rejection_reason']) ?? text(answer['reason']);
    const message = text(answer['failure_message']) ?? text(answer['message']) ?? reason ?? 'the update failed';
    return new WorkflowUpdateFailedError(this.workflowId, text(answer['update_id']), message, reason, { runId: text(answer['run_id']) ?? this.runId, failureType: text(answer['failure_type']), cause });
  }

  /**
   * Cancels the run. The workflow gets a `CancelledError` at the call that it
   * waits in, can clean up, and then closes as cancelled. If the cleanup takes
   * longer than `cleanupTimeoutSeconds`, the Server closes the run. Use
   * {@link terminate} to close it at once. A run with more than 10,000 history
   * events closes at once here too, without a cleanup.
   */
  async cancel(reason?: string, options: CancellationRequestOptions = {}): Promise<CancellationRequestReceipt> {
    const body: Record<string, unknown> = {};
    if (reason !== undefined) {
      body['reason'] = reason;
    }
    if (options.cleanupTimeoutSeconds !== undefined) {
      if (!Number.isSafeInteger(options.cleanupTimeoutSeconds) || options.cleanupTimeoutSeconds < 1) {
        throw new TypeError('cleanupTimeoutSeconds is a whole, positive number of seconds');
      }
      body['cleanup_timeout_seconds'] = options.cleanupTimeoutSeconds;
    }
    const answer = await this.#request('cancel workflow', this.#path('/cancel'), body);
    const recorded = answer['cancellation_request'];
    const request = recorded !== null && typeof recorded === 'object' ? (recorded as Record<string, unknown>) : {};
    return {
      requestId: text(request['request_id']),
      duplicate: answer['duplicate'] === true,
      closed: answer['outcome'] === 'cancelled',
      requestedAt: text(request['requested_at']),
      cleanupDeadlineAt: text(request['cleanup_deadline_at']),
    };
  }

  /** Closes the run at once, without running workflow code. */
  async terminate(reason?: string): Promise<void> {
    await this.#request('terminate workflow', this.#path('/terminate'), reason === undefined ? {} : { reason });
  }

  /**
   * Continues the handle's failed run in a new run of the same workflow. The
   * new run replays the failed run's history up to the step that failed,
   * reusing its completed activity results, fired timers, side effects and
   * version markers, and then runs the failed activity again. The receipt
   * carries a handle on the new run.
   *
   * The handle needs a run id (`client.handle(id, runId)`, or the handle
   * `start` returned). Native compares workflow definitions by revision, so
   * the run must have started on workers that registered the workflow with a
   * `revision` (see `defineWorkflow`), and the live workers on its task queue
   * must still register that revision; otherwise it refuses with reason
   * `workflow_definition_unavailable_or_changed`. A run is redrivable from an
   * activity failure the workflow let escape, as is or wrapped through
   * `Error.cause`; a run that failed in workflow code is refused with
   * `unrecorded_failure_boundary`.
   *
   * Redriving a run that was already redriven returns its existing new run.
   * A run that did not fail is refused with `run_not_failed`, and a run
   * Native cannot redrive with another reason, for example
   * `service_redrive_history_not_qualified` when the failed run had applied
   * a signal or update or completed a child workflow before it failed. Each
   * refusal is a `ServerError` (status 409, or 404 with `run_not_found`). The
   * request is sent once and not retried.
   */
  async redrive(options: RedriveOptions = {}): Promise<RedriveReceipt<Result>> {
    const operation = 'redrive workflow run';
    const sourceRunId = this.runId;
    if (sourceRunId === null || sourceRunId === '') {
      throw new TypeError('redrive needs a handle on the failed run: pass its run id to client.handle(workflowId, runId)');
    }
    const body: Record<string, unknown> = {};
    if (options.requestId !== undefined) {
      body['request_id'] = checkRedriveRequestId(options.requestId);
    }
    const answer = await this.#request(operation, `/workflows/${segment(this.workflowId)}/runs/${segment(sourceRunId)}/redrive`, body, options.signal);
    const runId = text(answer['run_id']);
    const resume = answer['resume_step_sequence'];
    if (
      answer['workflow_id'] !== this.workflowId ||
      answer['continued_from_run_id'] !== sourceRunId ||
      runId === null ||
      runId === sourceRunId ||
      typeof resume !== 'number' ||
      !Number.isSafeInteger(resume) ||
      resume < 1 ||
      answer['command_status'] !== 'accepted' ||
      answer['outcome'] !== 'redriven'
    ) {
      throw new TransportError(operation, 'invalid_response', 'the redrive answer does not name a new run of the requested workflow and run');
    }
    return Object.freeze({
      workflowId: this.workflowId,
      sourceRunId,
      runId,
      resumeStepSequence: resume,
      taskId: text(answer['task_id']),
      handle: new WorkflowHandle<Result>(this.client, this.workflowId, runId, null),
    });
  }

  /**
   * Asks Native to repair the run. A run that is blocked after a replay
   * failure goes on by itself once the code is right, and repair makes the
   * Server try at once. It also recovers an open run whose
   * progress depends on a task that is missing, overdue or held by an expired
   * lease: Native returns that task to ready, or creates the
   * missing one, dispatches it, and records `RepairRequested` in the run's
   * history. A run that already has the task it needs is left alone, and the
   * receipt's outcome is `repair_not_needed`.
   *
   * Without a run id the handle repairs the workflow's current run. With one,
   * that run must still be the current run, or Native refuses with reason
   * `historical_run_command_rejected`. A closed run is refused with
   * `run_not_active` (Native records the refused command, and
   * `ServerError.body` carries its `command_id`), and an unknown workflow
   * with `instance_not_found` (status 404). The request is sent once and not
   * retried.
   */
  async repair(options: RepairOptions = {}): Promise<RepairReceipt> {
    const operation = 'repair workflow';
    const answer = await this.#request(operation, this.#path('/repair'), {}, options.signal);
    const runId = text(answer['run_id']);
    const commandId = text(answer['command_id']);
    const outcome = answer['outcome'];
    const sequence = answer['command_sequence'];
    const routing = answer['definition_routing'];
    if (
      answer['workflow_id'] !== this.workflowId ||
      runId === null ||
      (this.runId !== null && runId !== this.runId) ||
      commandId === null ||
      answer['command_status'] !== 'accepted' ||
      (outcome !== 'repair_dispatched' && outcome !== 'repair_not_needed')
    ) {
      throw new TransportError(operation, 'invalid_response', 'the repair answer is not an accepted repair of the requested run');
    }
    return Object.freeze({
      workflowId: this.workflowId,
      runId,
      commandId,
      commandSequence: typeof sequence === 'number' && Number.isSafeInteger(sequence) ? sequence : null,
      outcome,
      definitionRouting: routing !== null && typeof routing === 'object' && !Array.isArray(routing) ? Object.freeze({ ...(routing as Record<string, unknown>) }) : null,
    });
  }

  /** The run's whole history, page by page. Needs a run id; the current run's id is read first when the handle has none. */
  async history(signal?: AbortSignal): Promise<HistoryEvent[]> {
    const runId = this.runId ?? (await this.describe(signal)).runId;
    const events: HistoryEvent[] = [];
    let pageToken: string | null = null;
    do {
      const options: { plane: 'control'; query?: Record<string, string>; signal?: AbortSignal } = { plane: 'control' };
      if (pageToken !== null) {
        options.query = { next_page_token: pageToken };
      }
      if (signal !== undefined) {
        options.signal = signal;
      }
      const page: Record<string, unknown> = await this.client.transport.request(
        'read workflow history',
        `/workflows/${segment(this.workflowId)}/runs/${segment(runId)}/history`,
        options,
      );
      const batch = page['events'];
      if (Array.isArray(batch)) {
        // This route calls the time `timestamp`; a worker's history and an export call it `recorded_at`.
        events.push(...(batch as (HistoryEvent & { timestamp?: string })[]).map((event) => ({ ...event, recorded_at: event.recorded_at ?? event.timestamp ?? null })));
      }
      const next = text(page['next_page_token']);
      if (next !== null && next === pageToken) {
        throw new TransportError('read workflow history', 'invalid_response', 'the Server answered with the same page of the history twice');
      }
      pageToken = next;
    } while (pageToken !== null);
    return events;
  }
}
