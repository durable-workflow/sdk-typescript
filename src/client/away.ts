// A client that waits for a run goes on waiting while the Server is away: the
// run goes on too. The five SDKs share the rule
// (https://github.com/durable-workflow/.github/issues/928).

import type { Logger } from '../logger.ts';
import { ServerError, TransportError } from '../transport/http.ts';
import { ExternalPayloadError } from '../transport/external-payload.ts';

/** How long one read may take. A Server that takes longer counts as away. */
export const RESULT_READ_TIMEOUT_MS = 30_000;
/** How long the Server may be away when the caller set no timeout. */
const LONGEST_AWAY_MS = 5 * 60_000;
const AWAY_STATUSES: ReadonlySet<number> = new Set([429, 502, 503, 504]);
const MAX_RETRY_AFTER_SECONDS = 60;

/** Whether the read got no answer, or one that a later read can change. */
function away(error: unknown): boolean {
  if (error instanceof ExternalPayloadError) {
    // Without a cause, the namespace has no storage: trying again changes nothing.
    return error.retryable && error.cause !== undefined;
  }
  return error instanceof ServerError ? AWAY_STATUSES.has(error.status) : error instanceof TransportError && error.code === 'request_failed';
}

const seconds = (ms: number): string => (Math.round(ms / 1000) === 1 ? '1 second' : `${Math.round(ms / 1000)} seconds`);

export function wait(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted === true) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', aborted);
      resolve();
    }, ms);
    function aborted(): void {
      clearTimeout(timer);
      reject(signal?.reason);
    }
    signal?.addEventListener('abort', aborted, { once: true });
  });
}

/** The reads of one wait for a result or a stream. */
export class Patience {
  readonly #logger: Logger;
  readonly #workflowId: string;
  readonly #longestMs: number;
  readonly #wait: (ms: number) => Promise<void>;
  /** When the Server last answered, while it is away. */
  #since: number | null = null;

  /** `limited` says that the caller ends the wait. */
  constructor(logger: Logger, workflowId: string, limited: boolean, wait: (ms: number) => Promise<void>) {
    this.#logger = logger;
    this.#workflowId = workflowId;
    this.#longestMs = limited ? Number.POSITIVE_INFINITY : LONGEST_AWAY_MS;
    this.#wait = wait;
  }

  /** How long the Server has been away, for an error, or null. */
  get seen(): string | null {
    return this.#since === null ? null : `the Server has given no answer for ${seconds(performance.now() - this.#since)}`;
  }

  /** Repeats `read` with growing waits until the Server answers it. */
  async ask<T>(read: () => Promise<T>): Promise<T> {
    const started = performance.now();
    for (let failures = 0; ; failures++) {
      try {
        const answer = await read();
        if (this.#since !== null) {
          this.#logger.info?.(`the Server answers again; waiting for workflow "${this.#workflowId}" goes on`);
          this.#since = null;
        }
        return answer;
      } catch (error) {
        if (!away(error)) {
          throw error;
        }
        const asked = error instanceof ServerError ? Math.min(error.retryAfterSeconds ?? 0, MAX_RETRY_AFTER_SECONDS) * 1_000 : 0;
        const pause = Math.max(asked, Math.min(4_000, 250 * 2 ** Math.min(failures, 4)) * (0.5 + Math.random() / 2)); // NOSONAR: retry jitter, not a security value
        this.#since ??= started;
        if (performance.now() - this.#since + pause >= this.#longestMs) {
          (error as Error).message += `; ${this.seen ?? ''}`;
          throw error;
        }
        if (failures === 0) {
          this.#logger.warn?.(`the Server gives no answer; waiting for workflow "${this.#workflowId}" goes on`, { error: String(error) });
        }
        await this.#wait(pause);
      }
    }
  }
}
