// Keeps the leases of the worker sessions that this worker holds, and closes
// the sessions.

import { segment, ServerError } from '../transport/http.ts';
import { objectBlock } from './answers.ts';
import type { WorkerContext } from './context.ts';
import { type HeldWorkerSession, WORKER_SESSION_RENEWAL_CHECK_MS, type WorkerSessionManager } from './sessions.ts';
import { sleep } from './sleep.ts';
import { tokenRefused } from './token-refusals.ts';
import type { Registration } from './registration.ts';

/** How long a stopping worker waits for the answer when it closes a session or deregisters. */
export const GOODBYE_TIMEOUT_MS = 5_000;
/** The same after an outcome got lost: the Server doesn't answer, and the platform soon kills the process. */
export const GOODBYE_AFTER_LOSS_MS = 2_000;

/** The session has ended, which is no reason for a warning: it was closed, or its time is over. */
const SESSION_OVER: ReadonlySet<string> = new Set(['session_not_active', 'session_not_found']);

/** The worker sessions that this worker holds, and their leases. */
export class SessionLeases {
  readonly #worker: WorkerContext;
  readonly held: WorkerSessionManager;
  readonly #registration: () => Registration | null;
  /** Whether the worker couldn't report an outcome. */
  readonly #outcomesLost: () => boolean;

  constructor(worker: WorkerContext, held: WorkerSessionManager, registration: () => Registration | null, outcomesLost: () => boolean) {
    this.#worker = worker;
    this.held = held;
    this.#registration = registration;
    this.#outcomesLost = outcomesLost;
  }

  /** Renews the leases until `signal` aborts. */
  async renewUntil(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      await sleep(WORKER_SESSION_RENEWAL_CHECK_MS, signal);
      if (signal.aborted || this.#registration() === null) {
        return;
      }
      for (const held of this.held.due(performance.now())) {
        if (signal.aborted || this.#registration() === null) {
          return;
        }
        await this.#renew(held, signal);
      }
    }
  }

  async #renew(held: HeldWorkerSession, signal: AbortSignal): Promise<void> {
    const registration = this.#registration();
    if (registration === null) {
      return;
    }
    const startedAt = performance.now();
    const timeout = new AbortController();
    const budgetMs = Math.max(1_000, Math.floor((held.leaseSeconds * 1_000) / 4));
    const onStop = (): void => {
      timeout.abort();
    };
    signal.addEventListener('abort', onStop, { once: true });
    const timer = setTimeout(() => {
      timeout.abort();
    }, budgetMs);
    try {
      const answer = await this.#worker.transport.request<Record<string, unknown>>(
        'renew worker session',
        `/worker/sessions/${segment(held.id)}/heartbeat`,
        {
          plane: 'worker',
          body: {
            worker_id: this.#worker.workerId,
            lease_seconds: held.leaseSeconds,
            registration_token: registration.registrationToken,
          },
          signal: timeout.signal,
        },
      );
      const session = objectBlock(answer['session']);
      const valid =
        answer['admitted'] === true &&
        answer['outcome'] === 'heartbeat_recorded' &&
        session?.['session_id'] === held.id &&
        session?.['status'] === 'active' &&
        session?.['lease_owner'] === this.#worker.workerId;
      if (!valid) {
        this.held.drop(held);
        this.#worker.logger.warn?.('worker no longer holds worker session', { workerId: this.#worker.workerId, sessionId: held.id, reason: 'invalid_worker_session_receipt' });
        return;
      }
      held.renewedAtMs = startedAt;
    } catch (error) {
      if (signal.aborted) {
        return;
      }
      if (error instanceof ServerError && error.status >= 400 && error.status < 500 && error.status !== 429 && !tokenRefused(error)) {
        this.held.drop(held);
        if (!SESSION_OVER.has(error.reason ?? '')) {
          this.#worker.logger.warn?.('worker no longer holds worker session', { workerId: this.#worker.workerId, sessionId: held.id, status: error.status, reason: error.reason });
        }
        return;
      }
      this.#worker.logger.warn?.('worker session renewal failed', { workerId: this.#worker.workerId, sessionId: held.id, error: String(error) });
    } finally {
      clearTimeout(timer);
      signal.removeEventListener('abort', onStop);
    }
  }

  async close(held: HeldWorkerSession, reason: string): Promise<void> {
    const registration = this.#registration();
    if (registration === null) {
      this.held.drop(held);
      return;
    }
    const timeout = new AbortController();
    const timer = setTimeout(() => {
      timeout.abort();
    }, this.#outcomesLost() ? GOODBYE_AFTER_LOSS_MS : GOODBYE_TIMEOUT_MS);
    try {
      const answer = await this.#worker.transport.request<Record<string, unknown>>('close worker session', `/worker/sessions/${segment(held.id)}`, {
        plane: 'worker',
        method: 'DELETE',
        body: {
          worker_id: this.#worker.workerId,
          reason,
          registration_token: registration.registrationToken,
        },
        signal: timeout.signal,
      });
      const session = objectBlock(answer['session']);
      const outcome = answer['outcome'];
      if (answer['admitted'] !== true || (outcome !== 'closed' && outcome !== 'already_closed') || session?.['session_id'] !== held.id) {
        this.#worker.logger.warn?.('worker session close returned an unexpected receipt', { workerId: this.#worker.workerId, sessionId: held.id });
      }
    } catch (error) {
      this.#worker.logger.warn?.('could not close worker session', { workerId: this.#worker.workerId, sessionId: held.id, error: String(error) });
    } finally {
      clearTimeout(timer);
      this.held.drop(held);
    }
  }

  async closeAll(): Promise<void> {
    for (const held of this.held.all()) {
      await this.close(held, 'worker_shutdown');
    }
  }
}
