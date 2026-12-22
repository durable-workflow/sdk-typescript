/**
 * How long the Server has refused the worker's token, for each kind of request.
 *
 * A proxy fault or a token that changes on the Server must not end every worker
 * at once, and a worker whose token no longer works must not look alive for
 * good. So a running worker keeps trying, and stops when one kind of request
 * has been refused for the limit. A kind is a route without its IDs, such as
 * `poll workflow tasks`. Only an answer to the same kind starts its time again:
 * otherwise working polls would hide refused heartbeats.
 */
import { ServerError } from '../transport/http.ts';

/** Whether the Server or a proxy before it refused the token. */
export function tokenRefused(error: unknown): boolean {
  return error instanceof ServerError && (error.status === 401 || error.status === 403);
}

export class TokenRefusals {
  readonly #limitSeconds: number;
  readonly #first: (error: ServerError) => void;
  readonly #over: (error: ServerError) => void;
  /** When each kind of request that is refused now was first refused. */
  readonly #since = new Map<string, number>();

  /** `first` hears of the first refusal of each kind, and `over` of one after the limit. */
  constructor(limitSeconds: number, first: (error: ServerError) => void, over: (error: ServerError) => void) {
    this.#limitSeconds = limitSeconds;
    this.#first = first;
    this.#over = over;
  }

  /** Notes an answer to one kind of request: its status, and the refusal if it was one. */
  note(operation: string, status: number, refusal: ServerError | null): void {
    if (refusal === null || !tokenRefused(refusal)) {
      // An unavailable Server or proxy says nothing about the token.
      if (status < 500) {
        this.#since.delete(operation);
      }
      return;
    }
    const now = performance.now();
    const since = this.#since.get(operation);
    if (since === undefined) {
      this.#since.set(operation, now);
      this.#first(refusal);
    }
    if (now - (since ?? now) >= this.#limitSeconds * 1_000) {
      const message = `the Server has refused the worker's token for this kind of request for ${this.#limitSeconds} seconds, so the worker stops. Last answer: ${refusal.message}`;
      this.#over(new ServerError(operation, refusal.status, refusal.reason, message, refusal.body, null));
    }
  }
}
