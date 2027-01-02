// The claims on the tasks that the worker was given: when each lease ends, and
// how a request about a task is sent until the Server answers it.

import type { Logger } from '../logger.ts';
import { TransportError } from '../transport/http.ts';
import { backoff, repeatDelay, undecided } from './answers.ts';
import { sleep } from './sleep.ts';
import { tokenRefused } from './token-refusals.ts';

/** How long a report is sent again when the claim names no lease expiry, and for a query or a validation, whose caller is waiting. */
const UNKNOWN_LEASE_MS = 60_000;
/** The least time a stopping worker keeps trying to deliver a report. */
const MIN_REPORT_DRAIN_MS = 5_000;
/** How long one request about a claimed task may take while the worker stops. */
const STOPPING_REQUEST_TIMEOUT_MS = 10_000;
/** The longest pause between two of those requests while the worker stops. */
const STOPPING_PAUSE_MS = 1_000;

/**
 * How long a request may take that got no answer `repeats` times: twice as
 * long each time. With the same time, a slow Server would never get to answer.
 */
export function longer(timeoutMs: number, repeats: number): number {
  return timeoutMs * 2 ** Math.min(repeats, 4);
}

/** Settles as `request` does, but rejects when `signal` aborts, also if the request takes no notice of it. */
async function unlessAborted<T>(operation: string, request: Promise<T>, signal: AbortSignal): Promise<T> {
  const ended = Promise.withResolvers<never>();
  const onAbort = (): void => ended.reject(new TransportError(operation, 'aborted', 'the request was given up', signal.reason));
  if (signal.aborted) {
    onAbort();
  } else {
    signal.addEventListener('abort', onAbort, { once: true });
  }
  try {
    return await Promise.race([request, ended.promise]);
  } finally {
    signal.removeEventListener('abort', onAbort);
  }
}

/** The worker that holds the claims. */
interface ClaimHost {
  readonly logger: Logger;
  /** The signal that stops the worker, while it runs. */
  readonly stopping: () => AbortSignal | undefined;
  /** When the shutdown grace period of a stopping worker is over. */
  readonly stopEnds: () => number;
}

/** The leases of the worker's tasks. */
export class Claims {
  readonly #host: ClaimHost;
  /** Each claimed task's lease, on the monotonic clock: from when it counts and how long it lasts. Heartbeats renew it. */
  readonly #leases = new WeakMap<object, { readonly from: number; readonly length: number }>();

  constructor(host: ClaimHost) {
    this.#host = host;
  }

  /**
   * Takes the lease in the answer to a request that was sent at `sentAt`. Its
   * length is the difference to the Server's time in the same answer: Servers
   * behind one address have clocks of their own, and so has this machine. If
   * the answer doesn't name that time, the lease is as long as the last one.
   * An answer that a later request has overtaken changes nothing.
   */
  hold(task: object, sentAt: number, expires: unknown, serverTime: unknown): void {
    const held = this.#leases.get(task);
    if (typeof expires !== 'string' || sentAt < (held?.from ?? sentAt)) {
      return;
    }
    const length = typeof serverTime === 'string' ? Date.parse(expires) - Date.parse(serverTime) : held?.length;
    if (length !== undefined && length > 0) {
      this.#leases.set(task, { from: sentAt, length });
    }
  }

  /**
   * Notes when the lease of a task a poll was given ends. It counts from the
   * answer: the poll can have waited for the task longer than the lease lasts.
   * A repeat that is late by the time the answer travelled does no harm,
   * because the Server refuses it.
   */
  leased<T extends { lease_expires_at?: string | null }>(task: T, receivedAt: number, answer: Record<string, unknown>): T {
    this.hold(task, receivedAt, task.lease_expires_at, answer['server_time']);
    return task;
  }

  /** When the lease of `task` ends, or undefined if the Server named no time. */
  lease(task: object): number | undefined {
    const held = this.#leases.get(task);
    return held === undefined ? undefined : held.from + held.length;
  }

  /** Until when requests about a claimed task are repeated. */
  ends(task: object): number {
    return this.lease(task) ?? performance.now() + UNKNOWN_LEASE_MS;
  }

  /**
   * Sends one request about a claimed task, and sends it again after a
   * transient failure until `ends`. A worker that is stopping gives up when
   * the shutdown grace period is over, but tries for 5 seconds at least, and
   * gives one request at most 10 seconds.
   * `send` gets the signal to pass on and how often it was sent before. Throws
   * the last failure.
   */
  async deliver<T>(
    operation: string,
    ends: number,
    fields: Record<string, unknown>,
    send: (signal: AbortSignal, repeats: number) => Promise<T>,
    repeatable: (error: unknown) => boolean = undecided,
  ): Promise<T> {
    const over = new AbortController();
    const stop = this.#host.stopping();
    const began = performance.now();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let attempt = new AbortController();
    let attemptTimer: ReturnType<typeof setTimeout> | undefined;
    const limitAttempt = (): void => {
      const current = attempt;
      attemptTimer = setTimeout(() => current.abort(), STOPPING_REQUEST_TIMEOUT_MS);
    };
    const onStop = (): void => {
      timer ??= setTimeout(
        () => {
          over.abort();
        },
        Math.max(began + MIN_REPORT_DRAIN_MS, this.#host.stopEnds()) - performance.now(),
      );
      limitAttempt();
    };
    if (stop?.aborted === true) {
      onStop();
    } else {
      stop?.addEventListener('abort', onStop, { once: true });
    }
    let last: unknown;
    try {
      for (let failures = 0; ; ) {
        try {
          const signal = AbortSignal.any([over.signal, attempt.signal]);
          return await unlessAborted(operation, send(signal, failures), signal);
        } catch (failure) {
          if (over.signal.aborted) {
            throw last ?? failure;
          }
          const error = attempt.signal.aborted ? new TransportError(operation, 'request_failed', `no answer within ${STOPPING_REQUEST_TIMEOUT_MS / 1000} s while the worker stops`) : failure;
          if (!repeatable(error)) {
            throw error;
          }
          last = error;
          failures++;
          const wanted = Math.round(tokenRefused(error) ? backoff(failures) : repeatDelay(failures, error));
          // A stopping worker has little time, and a longer pause could end after it.
          const delayMs = stop?.aborted === true ? Math.min(wanted, STOPPING_PAUSE_MS) : wanted;
          if (performance.now() + delayMs >= ends) {
            throw error;
          }
          if (failures === 1) {
            this.#host.logger.warn?.(`could not ${operation}; trying again while the claim lasts`, { ...fields, error: String(error) });
          }
          await sleep(delayMs, over.signal);
          if (over.signal.aborted) {
            throw error;
          }
          clearTimeout(attemptTimer);
          attempt = new AbortController();
          if (stop?.aborted === true) {
            limitAttempt();
          }
        }
      }
    } finally {
      clearTimeout(timer);
      clearTimeout(attemptTimer);
      stop?.removeEventListener('abort', onStop);
    }
  }
}
