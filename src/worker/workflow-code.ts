// Runs workflow code so that a rejected promise that it leaves behind fails
// its run, and not the process.

import { SDK_VERSION } from '../version.ts';
import type { WorkflowRun } from '../workflow/engine.ts';
import type { WorkerContext } from './context.ts';
import { RejectionOwner } from './rejections.ts';
import { macrotask } from './sleep.ts';
import { describeReason, reasonStack } from './thrown.ts';

/** Workflow code left a rejected promise behind that nothing handles. */
export class UnhandledWorkflowRejection extends Error {
  readonly reason: unknown;

  constructor(reason: unknown) {
    super(`workflow code left a promise that rejected and that nothing handles: ${describeReason(reason)}`);
    this.name = 'UnhandledWorkflowRejection';
    this.reason = reason;
  }
}

/** Runs the code of a worker's workflows. */
export class WorkflowCode {
  readonly #worker: WorkerContext;
  /** Event types already logged as passed over. */
  readonly #passedOver = new Set<string>();
  /** The owner of the promises that each run's workflow code creates, and the first one it left behind. */
  readonly #runOwners = new WeakMap<WorkflowRun, { owner: RejectionOwner; left: UnhandledWorkflowRejection | null }>();

  constructor(worker: WorkerContext) {
    this.#worker = worker;
  }

  /**
   * Runs `body`, which runs workflow code of `run`, and throws if that code
   * left a rejected promise behind. Node.js reports it once the microtask
   * queue is empty. An activation ends later than that; `turn` waits for it
   * after code that runs at once, such as a query handler.
   */
  async run<T>(run: WorkflowRun, workflow: { workflowType: string; workflowId?: string; runId?: string }, body: () => T | Promise<T>, turn = false): Promise<T> {
    const rejections = this.#worker.rejections();
    if (rejections === null) {
      return await body();
    }
    let state = this.#runOwners.get(run);
    if (state === undefined) {
      const created: { owner: RejectionOwner; left: UnhandledWorkflowRejection | null } = {
        left: null,
        owner: new RejectionOwner((reason) => {
          created.left ??= new UnhandledWorkflowRejection(reason);
          this.#worker.logger.error?.('workflow code left a promise that rejected and that nothing handles', { ...workflow, error: reasonStack(reason) });
        }),
      };
      state = created;
      this.#runOwners.set(run, state);
    }
    const { owner } = state;
    const value = await rejections.run(owner, body);
    if (turn) {
      await macrotask();
    }
    if (state.left !== null) {
      throw state.left;
    }
    return value;
  }

  /** Logs once per type that replay passed over an event this SDK doesn't know. */
  reportPassedOver(run: WorkflowRun): void {
    for (const type of run.passedOver) {
      if (!this.#passedOver.has(type)) {
        this.#passedOver.add(type);
        this.#worker.logger.warn?.('replay passed over a history event that this SDK does not know; it names no step of the workflow', { eventType: type, sdkVersion: SDK_VERSION });
      }
    }
  }
}
