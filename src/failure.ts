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

import { CodecError } from './codec/errors.ts';
import { type PayloadEnvelope, toEnvelope } from './transport/payload.ts';

/** Options for the {@link ApplicationFailure} constructor. */
export interface ApplicationFailureOptions {
  /** A stable failure type, for example `PaymentDeclined`. Defaults to `ApplicationFailure`. */
  type?: string;
  /** When true the Server does not retry the activity. */
  nonRetryable?: boolean;
  /** Any Avro-encodable value. */
  details?: unknown;
  /** The underlying error, kept as the standard `Error.cause`; it is not sent to the Server. */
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

function boundedMessage(message: string, fallback: string): string {
  const trimmed = message.trim() === '' ? fallback : message;
  return trimmed.length > MAX_MESSAGE_LENGTH ? `${trimmed.slice(0, MAX_MESSAGE_LENGTH - 1)}…` : trimmed;
}

/** The report of an application failure, with its details when the codec accepts them. */
function applicationReport(classified: NonNullable<ReturnType<typeof classifyFailure>>): FailureReport {
  const { failure } = classified;
  const report: FailureReport = {
    type: failure.type === '' ? 'ApplicationFailure' : failure.type,
    message: boundedMessage(failure.message, failure.type),
    non_retryable: classified.nonRetryable,
  };
  if (failure.details !== undefined) {
    try {
      report.details = toEnvelope(failure.details);
    } catch (codecError) {
      if (!(codecError instanceof CodecError)) {
        throw codecError;
      }
      // Details the codec refuses are dropped; the failure itself still reports.
    }
  }
  return report;
}

/** Builds the portable failure report for a thrown value. */
export function failureReport(error: unknown, fallbackType = 'TypeScriptFailure'): FailureReport {
  const classified = classifyFailure(error);
  if (classified !== null) {
    return applicationReport(classified);
  }
  if (error instanceof Error) {
    const type = typeof error.name === 'string' && error.name !== '' ? error.name : fallbackType;
    return { type, message: boundedMessage(error.message, type), non_retryable: false };
  }
  return { type: fallbackType, message: boundedMessage(String(error), fallbackType), non_retryable: false };
}
