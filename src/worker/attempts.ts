// How an activity attempt ends and whether it is retried: shared by the
// worker's local activities and the test environment.

import { encodeValue } from '../codec/encode.ts';
import { CodecError } from '../codec/errors.ts';
import { ApplicationFailure, type FailureReport, failureReport, messageOf, utf8Length } from '../failure.ts';
import { phpTrim } from '../php-trim.ts';
import { toEnvelope } from '../transport/payload.ts';
import type { ActivityContext, ActivityImplementation, HeartbeatOptions } from './activity.ts';
import type { WorkerContext } from './context.ts';
import { RejectionOwner } from './rejections.ts';
import { macrotask } from './sleep.ts';
import { reasonStack } from './thrown.ts';
import type { LocalActivityAttemptReport, LocalActivityHeartbeatReport, LocalActivityReport, LocalActivityRequest } from '../workflow/protocol.ts';

/** Native's limit on a local activity's encoded `failure_details`. */
const MAX_LOCAL_FAILURE_DETAILS_BYTES = 65_536;

/** Native's limit on the heartbeat reports of one `record_local_activity`. */
export const MAX_LOCAL_HEARTBEATS = 1000;

/** The backoff after attempt `number` (from one): the policy's entry, the last one repeating, or none. */
export function localBackoff(policy: { backoff_seconds?: readonly number[] } | undefined, number: number): number {
  const list = policy?.backoff_seconds ?? [];
  return list.length === 0 ? 0 : (list[Math.min(number, list.length) - 1] as number);
}

export type LocalAttempt =
  | { kind: 'completed'; result: unknown; heartbeats: LocalActivityHeartbeatReport[] }
  | { kind: 'failed'; failure: FailureReport; heartbeats: LocalActivityHeartbeatReport[] }
  | { kind: 'timed_out'; timeoutKind: string; heartbeats: LocalActivityHeartbeatReport[] };

export type Settled = { ok: true; value: unknown } | { ok: false; error: unknown };

/** Runs the activity on a later microtask and resolves with how it settled. Never rejects. */
export function settleActivity(run: () => unknown): Promise<Settled> {
  return new Promise<Settled>((resolve) => {
    Promise.resolve()
      .then(run)
      .then(
        (value) => {
          resolve({ ok: true, value });
        },
        (error: unknown) => {
          resolve({ ok: false, error });
        },
      );
  });
}

/**
 * How deeply a heartbeat's details nest: the details are one level, and so is
 * each array or object in them. It is the same in every SDK. The Server takes
 * JSON of 24 levels, and a local activity's details have 8 around them: body,
 * commands, command, attempts, attempt, heartbeats, heartbeat and its report.
 * So another level around them, such as a `continuation`, has to lower this.
 */
const MAX_DETAILS_LEVELS = 16;

function levels(value: unknown): number {
  return typeof value === 'object' && value !== null ? 1 + Object.values(value).reduce<number>((most, item) => Math.max(most, levels(item)), 0) : 0;
}

/** Whether JSON hands an encodable value back as something else. */
function changesInJson(value: unknown): boolean {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return typeof value === 'bigint';
  }
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype !== Object.prototype && prototype !== null;
}

/**
 * A copy of what a heartbeat reports. It goes to the Server as plain JSON, as
 * from the other SDKs, and the next attempt has to get back what was given
 * here. The activity fails for good otherwise, or if it is larger than `limit`
 * bytes: each attempt would report the same.
 */
export function heartbeatReport(progress: HeartbeatOptions, limit: number): Record<string, unknown> {
  const report: Record<string, unknown> = {};
  for (const key of ['message', 'current', 'total', 'unit', 'details'] as const) {
    if (progress[key] !== undefined) {
      report[key] = progress[key];
    }
  }
  try {
    encodeValue(report);
    if (levels(report['details']) > MAX_DETAILS_LEVELS) {
      throw new CodecError('unsupported_value_type', `nesting exceeds ${MAX_DETAILS_LEVELS} levels`, '.details');
    }
    // Its second argument could be what a `toJSON` made of the value.
    const json = JSON.stringify(report, function (this: Record<string, unknown>, key) {
      const value = this[key];
      if (changesInJson(value)) {
        throw new CodecError('unsupported_value_type', `the value at ${JSON.stringify(key)} is a ${typeof value === 'object' ? (value as object).constructor.name : typeof value}, which JSON would change`);
      }
      return value;
    });
    const bytes = utf8Length(json);
    if (bytes > limit) {
      throw heartbeatTooLarge(bytes, limit);
    }
    return JSON.parse(json) as Record<string, unknown>;
  } catch (error) {
    throw error instanceof CodecError ? ApplicationFailure.nonRetryable(`a heartbeat can't report this value: ${error.message}`, 'ActivityCodecError') : error;
  }
}

/** What `heartbeat()` throws for a report that the Server wouldn't take. */
export function heartbeatTooLarge(bytes: number, limit: number, what = 'a heartbeat'): ApplicationFailure {
  return ApplicationFailure.nonRetryable(`${what} of ${bytes} bytes is larger than the limit of ${limit}`, 'ActivityCodecError');
}

/** The failure of an activity whose result the Server wouldn't take. Another attempt would return the same. */
export function resultTooLarge(message: string): FailureReport {
  return { type: 'ActivityResultTooLarge', message, non_retryable: true };
}

/** Logs that an activity's failure is reported without its details. */
export function logLeftOutDetails({ logger }: Pick<WorkerContext, 'logger'>, activityType: string): (reason: Error) => void {
  return (reason) => logger.warn?.("the details of an activity's failure can't be sent; it is reported without them", { activityType, error: reason.message });
}

/** The attempt a settled local activity ends as: its encoded result, or a failure. A result may have `limit` bytes, as an ordinary activity's. */
export function settledLocalAttempt(settled: Settled, limit: number, overflow: boolean, heartbeats: LocalActivityHeartbeatReport[], leftOut?: (reason: Error) => void): LocalAttempt {
  if (overflow) {
    return { kind: 'failed', failure: { type: 'LocalActivityHeartbeatLimit', message: `local activity exceeded ${MAX_LOCAL_HEARTBEATS} heartbeat reports`, non_retryable: true }, heartbeats };
  }
  if (!settled.ok) {
    return { kind: 'failed', failure: failureReport(settled.error, 'TypeScriptActivityFailure', leftOut), heartbeats };
  }
  try {
    const result = toEnvelope(settled.value === undefined ? null : settled.value);
    const bytes = result.blob.length;
    if (bytes > limit) {
      return { kind: 'failed', failure: resultTooLarge(`the activity's encoded result of ${bytes} bytes is larger than the Server's limit of ${limit}`), heartbeats };
    }
    return { kind: 'completed', result, heartbeats };
  } catch (error) {
    if (error instanceof CodecError) {
      return { kind: 'failed', failure: { type: 'ActivityCodecError', message: error.message, non_retryable: true, kind: 'malformed_output' }, heartbeats };
    }
    throw error;
  }
}

/** How a failed or timed-out local attempt reports: its failure, trimmed type and message, retryability and timeout. */
export interface LocalFailure {
  failure: FailureReport;
  type: string;
  message: string;
  nonRetryable: boolean;
  timeoutKind: string | null;
}

/** The report of a failed or timed-out local attempt, trimmed as Native records it. */
export function localFailure(attempt: Exclude<LocalAttempt, { kind: 'completed' }>, policy: LocalActivityRequest['retry_policy']): LocalFailure {
  const failure: FailureReport =
    attempt.kind === 'failed'
      ? attempt.failure
      : { type: 'LocalActivityTimeout', message: `local activity exceeded its ${attempt.timeoutKind.replaceAll('_', '-')} timeout`, non_retryable: false };
  const type = phpTrim(failure.type) === '' ? 'TypeScriptActivityFailure' : phpTrim(failure.type);
  const message = phpTrim(messageOf(failure.message, type));
  const nonRetryable = failure.non_retryable || (policy?.non_retryable_error_types?.some((each) => phpTrim(each) === type) ?? false);
  const timeoutKind = attempt.kind === 'timed_out' ? attempt.timeoutKind : null;
  return { failure, type, message, nonRetryable, timeoutKind };
}

/** Writes a failed or timed-out attempt's outcome into its attempt report. */
export function recordLocalFailure(report: LocalActivityAttemptReport, failed: LocalFailure): void {
  report.outcome = failed.timeoutKind === null ? 'failed' : 'timed_out';
  report.message = failed.message;
  report.exception_type = failed.type;
  report.non_retryable = failed.nonRetryable;
  if (failed.timeoutKind !== null) {
    report.timeout_kind = failed.timeoutKind;
  }
}

/** Whether a failed attempt is retried: attempts remain, the failure is retryable, and the schedule-to-close timeout has not passed. */
export function localRetries(number: number, maxAttempts: number, failed: LocalFailure): boolean {
  return number < maxAttempts && !failed.nonRetryable && failed.timeoutKind !== 'schedule_to_close';
}

/** The report of a local activity whose last attempt failed or timed out. */
export function terminalLocalReport(outcome: LocalActivityReport['outcome'], attempts: LocalActivityAttemptReport[], failed: LocalFailure, leftOut?: (reason: Error) => void): LocalActivityReport {
  const terminal: LocalActivityReport = { outcome, attempts, message: failed.message, exception_type: failed.type, non_retryable: failed.nonRetryable };
  if (failed.timeoutKind !== null) {
    terminal.timeout_kind = failed.timeoutKind;
  } else if (failed.failure.details !== undefined) {
    const bytes = JSON.stringify(failed.failure.details).length;
    if (bytes <= MAX_LOCAL_FAILURE_DETAILS_BYTES) {
      terminal.failure_details = failed.failure.details;
    } else {
      leftOut?.(new Error(`${bytes} bytes are more than the ${MAX_LOCAL_FAILURE_DETAILS_BYTES} that a local activity's may have`));
    }
  }
  return terminal;
}

/**
 * Runs the function of an activity attempt. If it leaves a rejected promise
 * behind while it runs, the attempt fails with that error and its signal
 * aborts. Later rejections of the function are only logged until it settles.
 */
export async function runAttempt({ logger, rejections: scope }: Pick<WorkerContext, 'logger' | 'rejections'>, implementation: ActivityImplementation<readonly unknown[], unknown>, context: ActivityContext, args: readonly unknown[], controller: AbortController): Promise<unknown> {
  const rejections = scope();
  if (rejections === null) {
    return await implementation.run(context, ...args);
  }
  return await new Promise((resolve, reject) => {
    const { activityType, activityAttemptId, workflowId, runId } = context.info;
    const owner = new RejectionOwner((reason) => {
      logger.error?.('activity code left a promise that rejected and that nothing handles; the attempt fails', {
        activityType,
        activityAttemptId,
        workflowId,
        runId,
        error: reasonStack(reason),
      });
      reject(reason);
      // The failure is reported first: an aborted signal also means that a claim was lost.
      void macrotask().then(() => controller.abort(reason));
    });
    // What the function left behind in its last turn still belongs to it.
    const settle = async (report: () => void): Promise<void> => {
      await macrotask();
      owner.active = false;
      report();
    };
    rejections.run(owner, async () => await implementation.run(context, ...args)).then(
      (value) => settle(() => resolve(value)),
      (error: unknown) => settle(() => reject(error)),
    );
  });
}
