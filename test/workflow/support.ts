// Test support: a scripted stand-in for the Server that records each step as
// the history event Native writes for it, so a test can drive a workflow
// through several tasks without hand-writing frames.

import { type ActivationResult, type Step, type WorkflowDefinition, WorkflowRun, type WorkflowRunOptions } from '../../src/index.ts';
import { OutdatedRunError } from '../../src/workflow/engine.ts';
import { ServerHistory } from '../../src/testing/server-history.ts';
import { stubRoutes } from '../corpus/harness.ts';

export { decodeTestEnvelopes, MESSAGE_STREAM_SIGNAL } from '../../src/testing/server-history.ts';

export class History extends ServerHistory {
  /** What happens on the Server while the next task runs, before its steps are recorded. */
  meanwhile?: (history: History) => unknown;

  override record(steps: readonly Step[]): this {
    this.meanwhile?.(this);
    delete this.meanwhile;
    return super.record(steps);
  }
}

export function options(extra: WorkflowRunOptions = {}): WorkflowRunOptions {
  return { routes: stubRoutes(), ...extra };
}

/**
 * Drives a workflow through tasks. Each script entry appends what happens
 * before the next task; the steps of the previous task are recorded first.
 * `prepare` runs before the first task. A `history` with `whole` also has the
 * events a Server adds by itself. Returns every task's result.
 */
export async function drive(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  script: ReadonlyArray<(history: History, result: ActivationResult) => unknown>,
  runOptions: WorkflowRunOptions = options(),
  mode: 'warm' | 'cold' = 'warm',
  prepare: (history: History) => unknown = () => undefined,
  history = new History(),
): Promise<{ results: ActivationResult[]; history: History }> {
  prepare(history);
  const results: ActivationResult[] = [];
  let run = new WorkflowRun(definition, runOptions);
  try {
    let result = await run.activate(history.events, history.handOut());
    results.push(result);
    for (const entry of script) {
      history.record(result.steps);
      entry(history, result);
      if (mode === 'cold' || run.closed) {
        run.dispose();
        run = new WorkflowRun(definition, runOptions);
      }
      const start = history.handOut();
      try {
        result = await run.activate(history.events, start);
      } catch (error) {
        if (!(error instanceof OutdatedRunError)) {
          throw error;
        }
        // As a worker does: the run went on without a record, and replays its history.
        run.dispose();
        run = new WorkflowRun(definition, runOptions);
        result = await run.activate(history.events, start);
      }
      results.push(result);
    }
    history.record(result.steps);
  } finally {
    run.dispose();
  }
  return { results, history };
}
