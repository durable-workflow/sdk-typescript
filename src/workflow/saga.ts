// The saga helper: compensations registered as a workflow goes, run in
// reverse order when it fails. It adds nothing to the protocol; each
// compensation is an ordinary durable call, recorded and replayed like any
// other, as in the Go, PHP, Python and Rust SDKs.

import type { WorkflowContext } from './engine.ts';
import { SagaCompensationFailed, WorkflowShapeError } from './errors.ts';
import { type ActivityReference, wireName } from './references.ts';

interface Compensation {
  readonly name: string;
  readonly activityType: string | null;
  readonly run: (ctx: WorkflowContext) => unknown;
}

/** Runs `body` with the run's cancellation held back from the calls it makes. */
type Shield = (body: () => Promise<void>) => Promise<void>;

const sagaToken = Symbol('saga');

/**
 * Compensations for the steps of a workflow, from {@link WorkflowContext.saga}.
 * Register a compensation after its forward step succeeds; when a later step
 * fails, `compensate()` (or `run()`) runs them in reverse registration order,
 * one at a time, and stops at the first that fails with a
 * {@link SagaCompensationFailed} that keeps both failures.
 *
 * Compensations run under a cancellation shield. They are made in the
 * workflow's root scope, outside any cancellation scope the saga was created
 * in, so cancelling that scope does not cancel them; and while they run, the
 * run's own cooperative cancellation is not delivered at their awaits. A run
 * whose cancellation was delivered at a forward step still compensates: its
 * calls are cleanup, which the Server accepts until the cleanup deadline. A
 * cancellation requested while the saga compensates is delivered at the next
 * await after the compensations, if the workflow makes one.
 *
 * The saga is workflow memory, rebuilt by replaying the workflow code; it
 * records nothing of its own. Keep it local to the workflow function.
 */
export class Saga {
  readonly #context: WorkflowContext;
  readonly #shield: Shield;
  readonly #compensations: Compensation[] = [];
  #compensating = false;
  #compensated = false;
  #failure: SagaCompensationFailed | null = null;

  /** @internal Create a saga with {@link WorkflowContext.saga}. */
  constructor(token: symbol, context: WorkflowContext, shield: Shield) {
    if (token !== sagaToken) {
      throw new TypeError('create a saga with ctx.saga()');
    }
    this.#context = context;
    this.#shield = shield;
  }

  /**
   * Registers a compensation: the activity, called with `args` and the
   * reference's options (see `withActivityOptions`), or a named function
   * that receives the root workflow context and makes its own durable
   * calls, such as a child workflow. Registration order starts at 1.
   * Throws once compensation has started.
   */
  addCompensation<Args extends readonly unknown[]>(activity: ActivityReference<Args, unknown>, ...args: Args): this;
  addCompensation(name: string, compensation: (ctx: WorkflowContext) => PromiseLike<unknown> | unknown): this;
  addCompensation(target: ActivityReference<readonly unknown[], unknown> | string, ...rest: unknown[]): this {
    if (this.#compensating || this.#compensated || this.#failure !== null) {
      throw new TypeError('a saga cannot register a compensation after compensation has started');
    }
    if (typeof target === 'string') {
      const name = wireName('saga compensation', target);
      const compensation = rest[0];
      if (typeof compensation !== 'function' || rest.length !== 1) {
        throw new TypeError('saga.addCompensation(name, compensation) takes a function as the compensation');
      }
      this.#compensations.push({ name, activityType: null, run: compensation as (ctx: WorkflowContext) => unknown });
      return this;
    }
    if (target === null || typeof target !== 'object' || target.kind !== 'activity') {
      throw new TypeError('saga.addCompensation() takes a reference from defineActivity(name) and its arguments, or a name and a function');
    }
    const args = [...rest];
    this.#compensations.push({ name: target.name, activityType: target.name, run: (ctx) => ctx.activity(target, ...args) });
    return this;
  }

  /**
   * Runs the registered compensations in reverse registration order, one at
   * a time, and resolves when all have succeeded; the caller then rethrows
   * `initiatingFailure` or returns a result. The first compensation that
   * throws stops the rest, and the promise rejects with a
   * {@link SagaCompensationFailed} holding `initiatingFailure` and that
   * compensation's failure.
   *
   * Compensations run once: a later call resolves again after a success,
   * and rejects with the same error after a failure. Calling it from a
   * compensation throws.
   */
  async compensate(initiatingFailure: unknown): Promise<void> {
    if (this.#failure !== null) {
      throw this.#failure;
    }
    if (this.#compensated) {
      return;
    }
    if (this.#compensating) {
      throw new TypeError('a saga cannot start compensating again from one of its compensations');
    }
    this.#compensating = true;
    try {
      await this.#shield(async () => {
        for (let index = this.#compensations.length - 1; index >= 0; index--) {
          const compensation = this.#compensations[index] as Compensation;
          try {
            await compensation.run(this.#context);
          } catch (error) {
            if (error instanceof WorkflowShapeError) {
              throw error;
            }
            this.#failure = new SagaCompensationFailed(initiatingFailure, error, {
              name: compensation.name,
              activityType: compensation.activityType,
              registrationOrder: index + 1,
            });
            throw this.#failure;
          }
        }
      });
      this.#compensated = true;
    } finally {
      this.#compensating = false;
    }
  }

  /**
   * Runs `forward` with this saga and returns its result. When `forward`
   * throws, including a `CancelledError` from the run's cancellation, the
   * saga compensates and the promise rejects with that failure, or with a
   * {@link SagaCompensationFailed} when a compensation fails.
   */
  async run<T>(forward: (saga: Saga) => PromiseLike<T> | T): Promise<T> {
    try {
      return await forward(this);
    } catch (error) {
      if (error instanceof WorkflowShapeError) {
        throw error;
      }
      await this.compensate(error);
      throw error;
    }
  }
}

/** @internal Creates a saga for {@link WorkflowContext.saga}. */
export function newSaga(context: WorkflowContext, shield: Shield): Saga {
  return new Saga(sagaToken, context, shield);
}
