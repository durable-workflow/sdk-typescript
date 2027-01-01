// Portable failures. An activity or workflow that throws `ApplicationFailure`
// reports its `type`, `message`, `nonRetryable` flag and Avro-encoded
// `details`, the same failure object the Go, PHP, Python and Rust SDKs send.
// Any other thrown value is reported with its error name as the type.
//
// An `ApplicationFailure` may be wrapped, through the standard `Error.cause`
// chain, by ordinary errors and by other `ApplicationFailure`s. As the shared
// failure envelope fixture requires
// (https://github.com/durable-workflow/.github/blob/main/conformance/failures/failure-envelope-v1.json),
// the innermost `ApplicationFailure` gives the type, message and details,
// and the failure is non-retryable when any `ApplicationFailure` in the
// chain says so.
//
// `FailureCause`s below that failure are sent as its ordered causes, to a
// Server that takes them.

import { CodecError } from './codec/errors.ts';
import { type PayloadEnvelope, toEnvelope } from './transport/payload.ts';
import { wellFormed } from './workflow/snapshot.ts';

/** Options for the {@link ApplicationFailure} constructor. */
export interface ApplicationFailureOptions {
  /** A stable failure type, for example `PaymentDeclined`. Defaults to `ApplicationFailure`. */
  type?: string;
  /** When true the Server does not retry the activity. */
  nonRetryable?: boolean;
  /** Any Avro-encodable value. */
  details?: unknown;
  /** The underlying error, kept as the standard `Error.cause`. Only a {@link FailureCause} is sent to the Server. */
  cause?: unknown;
}

/** A failure with an explicit portable type, retry decision and details. */
export class ApplicationFailure extends Error {
  /** The portable failure type (default `ApplicationFailure`). */
  readonly type: string;
  /** Whether the Server must not retry (default `false`). */
  readonly nonRetryable: boolean;
  /** The Avro-encodable details sent with the failure, if any. */
  readonly details: unknown;

  constructor(message: string, options: ApplicationFailureOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'ApplicationFailure';
    this.type = options.type ?? 'ApplicationFailure';
    this.nonRetryable = options.nonRetryable === true;
    this.details = options.details;
  }

  /** A failure the Server must not retry. */
  static nonRetryable(message: string, type?: string, details?: unknown): ApplicationFailure {
    const options: ApplicationFailureOptions = { nonRetryable: true };
    if (type !== undefined) {
      options.type = type;
    }
    if (details !== undefined) {
      options.details = details;
    }
    return new ApplicationFailure(message, options);
  }
}

/** Why an activity failed, as a {@link FailureCause} reports it to workflows in every SDK. */
export interface ActivityFailureCause {
  /** A stable type, for example `ledger.storage_busy`. */
  readonly type: string;
  /** What happened. */
  readonly message: string;
}

/**
 * A cause of an {@link ApplicationFailure} that the workflow gets to see, in
 * `causes` of its `ActivityFailure`, the immediate cause first. Give it as the
 * failure's `cause`, and the next one as its own:
 *
 * ```ts
 * throw new ApplicationFailure('The ledger refused the entry', {
 *   type: 'ledger.refused',
 *   cause: new FailureCause('Storage is busy', { type: 'ledger.storage_busy' }),
 * });
 * ```
 *
 * It explains the failure and decides nothing: retries go by the
 * `ApplicationFailure` alone. The list ends at the first `cause` of another
 * kind. The Server takes causes with `DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`
 * and when every worker of the workflow's type reads them; otherwise the failure
 * is reported without. A local activity's causes aren't reported.
 */
export class FailureCause extends Error {
  /** The portable type of the cause. */
  readonly type: string;

  constructor(message: string, options: { type: string; cause?: unknown }) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'FailureCause';
    this.type = options.type;
  }
}

/** The failure object an activity task reports (`POST /worker/activity-tasks/{id}/fail`). */
export interface FailureReport {
  /** The portable failure type, for example `PaymentDeclined` or a thrown error's name. */
  type: string;
  /** The failure message, at most 4096 characters. */
  message: string;
  /** Whether the Server must not retry the activity. */
  non_retryable: boolean;
  /** The Avro-encoded `details` of an {@link ApplicationFailure}, when they encode. */
  details?: PayloadEnvelope;
  /** The {@link FailureCause}s of an {@link ApplicationFailure}, the immediate cause first. */
  causes?: readonly ActivityFailureCause[];
  /** A worker-side failure category, for example `decode_failure` or `malformed_output` for an `ActivityCodecError`. */
  kind?: string;
}

const MAX_MESSAGE_LENGTH = 4096;
const MAX_CAUSE_DEPTH = 32;

/** The classified failure found in a thrown value's `cause` chain. */
export interface ClassifiedFailure {
  /** The innermost {@link ApplicationFailure}: its type, message and details are reported. */
  failure: ApplicationFailure;
  /** True when any {@link ApplicationFailure} in the chain is non-retryable. */
  nonRetryable: boolean;
}

/**
 * Finds the classified failure in `error` and its `Error.cause` chain (at
 * most 32 levels, stopping at a cycle), or null when no layer is an
 * {@link ApplicationFailure}.
 */
export function classifyFailure(error: unknown): ClassifiedFailure | null {
  let innermost: ApplicationFailure | null = null;
  let nonRetryable = false;
  const seen = new Set<unknown>();
  let layer: unknown = error;
  for (let depth = 0; depth < MAX_CAUSE_DEPTH && layer !== null && typeof layer === 'object' && !seen.has(layer); depth++) {
    seen.add(layer);
    if (layer instanceof ApplicationFailure) {
      innermost = layer;
      nonRetryable ||= layer.nonRetryable;
    }
    layer = (layer as { cause?: unknown }).cause;
  }
  return innermost === null ? null : { failure: innermost, nonRetryable };
}

/** The limits of the causes a Server takes. */
export interface CauseLimits {
  max_causes: number;
  max_encoded_bytes: number;
  max_type_bytes: number;
  max_message_bytes: number;
}

/** The most version 1 of the list allows. */
export const CAUSE_LIMITS: Readonly<CauseLimits> = { max_causes: 8, max_encoded_bytes: 16_384, max_type_bytes: 128, max_message_bytes: 2_048 };

/** The limits a Server's `activity_failure_cause_chain` names, or null when it takes no causes. */
export function causeLimits(descriptor: unknown): CauseLimits | null {
  const named = (descriptor ?? {}) as Record<string, unknown>;
  const limits = { ...CAUSE_LIMITS };
  for (const field of Object.keys(limits) as (keyof CauseLimits)[]) {
    const limit = named[field];
    if (typeof limit !== 'number' || !Number.isSafeInteger(limit) || limit < 1) {
      return null;
    }
    limits[field] = Math.min(limit, limits[field]);
  }
  return named['version'] === 1 ? limits : null;
}

export const utf8Length = (value: string): number => new TextEncoder().encode(value).length;

/** Whether the Server takes `value`: some text without NUL or half a surrogate pair, and not too long. It is never cut or trimmed. */
function sendable(value: unknown, limit: number): boolean {
  return typeof value === 'string' && value.trim() !== '' && !/[\0\p{Surrogate}]/u.test(value) && utf8Length(value) <= limit;
}

/** The causes below the failure `error` reports, up to the first that doesn't fit `limits`. */
export function failureCauses(error: unknown, limits: CauseLimits): ActivityFailureCause[] {
  const causes: ActivityFailureCause[] = [];
  let cause = classifyFailure(error)?.failure.cause;
  while (cause instanceof FailureCause && causes.length < limits.max_causes) {
    const { type, message } = wellFormed({ type: cause.type, message: cause.message });
    if (!sendable(type, limits.max_type_bytes) || !sendable(message, limits.max_message_bytes) || utf8Length(JSON.stringify([...causes, { type, message }])) > limits.max_encoded_bytes) {
      break;
    }
    causes.push({ type, message });
    cause = cause.cause;
  }
  return causes;
}

/** An error's message, or a sentence with its type if there is none: the Server refuses a failure without a message. */
export function messageOf(message: string, type: string): string {
  return message.trim() !== '' ? message : `${type.trim() !== '' ? type : 'Error'} was thrown without a message.`;
}

function boundedMessage(message: string, type: string): string {
  const text = messageOf(message, type);
  return text.length > MAX_MESSAGE_LENGTH ? `${text.slice(0, MAX_MESSAGE_LENGTH - 1)}…` : text;
}

/** The report of an application failure, with its details when the codec accepts them. */
function applicationReport(classified: NonNullable<ReturnType<typeof classifyFailure>>, leftOut?: (reason: Error) => void): FailureReport {
  const { failure } = classified;
  const report: FailureReport = {
    ...wellFormed({ type: failure.type === '' ? 'ApplicationFailure' : failure.type, message: boundedMessage(failure.message, failure.type) }),
    non_retryable: classified.nonRetryable,
  };
  if (failure.details !== undefined) {
    try {
      report.details = toEnvelope(wellFormed(failure.details));
    } catch (codecError) {
      if (!(codecError instanceof CodecError)) {
        throw codecError;
      }
      // Details the codec refuses are left out; the failure itself still reports.
      leftOut?.(codecError);
    }
  }
  return report;
}

/** Builds the portable failure report for a thrown value. `leftOut` hears why its details aren't in it. */
export function failureReport(error: unknown, fallbackType = 'TypeScriptFailure', leftOut?: (reason: Error) => void): FailureReport {
  const classified = classifyFailure(error);
  if (classified !== null) {
    return applicationReport(classified, leftOut);
  }
  if (error instanceof Error) {
    const type = typeof error.name === 'string' && error.name !== '' ? error.name : fallbackType;
    return wellFormed({ type, message: boundedMessage(error.message, type), non_retryable: false });
  }
  return wellFormed({ type: fallbackType, message: boundedMessage(String(error), fallbackType), non_retryable: false });
}
