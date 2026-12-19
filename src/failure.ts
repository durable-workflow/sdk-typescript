// Portable failures. An activity or workflow that throws `ApplicationFailure`
// reports its `type`, `message`, `nonRetryable` flag and Avro-encoded
// `details`, the same failure object the Go, PHP, Python and Rust SDKs send.
// Any other thrown value is reported with its error name as the type.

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

function boundedMessage(message: string, fallback: string): string {
  const trimmed = message.trim() === '' ? fallback : message;
  return trimmed.length > MAX_MESSAGE_LENGTH ? `${trimmed.slice(0, MAX_MESSAGE_LENGTH - 1)}…` : trimmed;
}

/** Builds the portable failure report for a thrown value. */
export function failureReport(error: unknown, fallbackType = 'TypeScriptFailure'): FailureReport {
  if (error instanceof ApplicationFailure) {
    const report: FailureReport = {
      type: error.type === '' ? 'ApplicationFailure' : error.type,
      message: boundedMessage(error.message, error.type),
      non_retryable: error.nonRetryable,
    };
    if (error.details !== undefined) {
      try {
        report.details = toEnvelope(error.details);
      } catch (codecError) {
        if (!(codecError instanceof CodecError)) {
          throw codecError;
        }
        // Details the codec refuses are dropped; the failure itself still reports.
      }
    }
    return report;
  }
  if (error instanceof Error) {
    const type = typeof error.name === 'string' && error.name !== '' ? error.name : fallbackType;
    return { type, message: boundedMessage(error.message, type), non_retryable: false };
  }
  return { type: fallbackType, message: boundedMessage(String(error), fallbackType), non_retryable: false };
}
