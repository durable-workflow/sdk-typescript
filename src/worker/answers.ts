// What a failed request means for the worker: whether to send it again and
// when, and whether the registration is lost.

import { ExternalPayloadError } from '../transport/external-payload.ts';
import { ServerError, TransportError } from '../transport/http.ts';
import { tokenRefused } from './token-refusals.ts';

const MAX_BACKOFF_MS = 30_000;
const MAX_RETRY_AFTER_SECONDS = 60;
/** Reasons that name an outage rather than a refusal of the request. */
const OUTAGE_REASONS: ReadonlySet<string> = new Set(['request_refused', 'server_error', 'storage_unavailable', 'backend_unavailable']);

export function backoff(attempt: number, maxMs = MAX_BACKOFF_MS): number {
  const base = Math.min(maxMs, 250 * 2 ** Math.min(attempt, 10));
  // Jitter only spreads retries out; it identifies nothing and need not be unpredictable.
  return base / 2 + Math.random() * (base / 2); // NOSONAR: retry jitter, not a security value
}

/** Whether a request failure is worth retrying (network, 5xx, 429). */
export function retryable(error: unknown): boolean {
  if (error instanceof TransportError) {
    return error.code !== 'aborted';
  }
  if (error instanceof ServerError) {
    return error.status >= 500 || error.status === 429 || error.status === 408;
  }
  return false;
}

/**
 * Whether the same request can be sent again after this failure: the network
 * lost it, or the Server or a proxy before it was briefly unavailable. A 503
 * decides nothing about the request, whatever reason it names, unless it says
 * that it isn't `retryable`. Any other refusal that names its own reason is
 * final unless it says `retryable`.
 */
export function transient(error: unknown): boolean {
  if (error instanceof TransportError) {
    return error.code === 'request_failed';
  }
  if (error instanceof ExternalPayloadError) {
    // Without a cause, the namespace has no storage: trying again changes nothing.
    return error.retryable && error.cause !== undefined;
  }
  if (!(error instanceof ServerError) || (error.status < 500 && error.status !== 429 && error.status !== 408)) {
    return false;
  }
  const said = error.body?.['retryable'];
  return typeof said === 'boolean' ? said : error.status === 503 || OUTAGE_REASONS.has(error.reason);
}

/** The wait before the nth repeat: random, up to 250 ms doubling to 4 seconds, and at least what the Server asked for. The other SDKs share it. */
export function repeatDelay(failures: number, error: unknown): number {
  const ceiling = Math.min(4_000, 250 * 2 ** Math.min(failures - 1, 4));
  const asked = error instanceof ServerError || error instanceof ExternalPayloadError ? (error.retryAfterSeconds ?? 0) : 0;
  return Math.max(ceiling * Math.random(), Math.min(asked, MAX_RETRY_AFTER_SECONDS) * 1_000); // NOSONAR: retry jitter, not a security value
}

/** Whether a request about a claimed task is repeated after this failure. */
export const undecided = (error: unknown): boolean => transient(error) || tokenRefused(error);

/**
 * Whether the Server didn't decide about a request of a running or stopped
 * activity: the network lost it, the Server or a proxy before it failed, or
 * the token was refused.
 */
export function unanswered(error: unknown): boolean {
  return transient(error) || tokenRefused(error) || (error instanceof ServerError && (error.status >= 500 || error.status === 429 || error.status === 408));
}

/** Whether a report failed without the Server deciding about it. */
export function undelivered(error: unknown): boolean {
  return transient(error) || tokenRefused(error) || (error instanceof TransportError && error.code === 'aborted');
}

/** Whether a poll failure is a refusal that will not change: the protocol. For a refused token, {@link TokenRefusals} decides. */
export function permanentPollRefusal(error: unknown): boolean {
  return error instanceof ServerError && !retryable(error) && error.status !== 409 && error.status !== 404 && error.reason === 'unsupported_protocol_version';
}

/** Whether the Server itself refuses a registration, so that trying again changes nothing. A proxy's answer names no reason. */
export function registrationRefused(error: unknown): boolean {
  return error instanceof ServerError && !retryable(error) && !tokenRefused(error) && error.reason !== 'request_refused';
}

/**
 * Heartbeat refusals that mean this worker has to register again. Any other
 * 404, such as a proxy's while the Server is down, does not.
 */
export const REGISTRATION_LOST = new Set(['stale_worker_registration', 'lease_credential_mismatch', 'worker_not_registered', 'worker_registration_superseded']);

export function registrationLost(error: unknown): boolean {
  return error instanceof ServerError && REGISTRATION_LOST.has(error.reason);
}

/** Whether the Server has no record of this worker, for example because its database is empty. */
export function workerUnknown(error: unknown): boolean {
  return error instanceof ServerError && error.reason === 'worker_not_registered';
}

/** A capability block of the cluster info, or null when it is not an object. */
export function objectBlock(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' ? (value as Record<string, unknown>) : null;
}
