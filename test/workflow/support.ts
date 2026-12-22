// Test support: a scripted stand-in for the Server that records each step as
// the history event Native writes for it, so a test can drive a workflow
// through several tasks without hand-writing frames.

import { type ActivationResult, type Step, type TaskClaim, type WorkflowDefinition, WorkflowRun, type WorkflowRunOptions } from '../../src/index.ts';
import { ServerHistory } from '../../src/testing/server-history.ts';
import { capabilities, stubRoutes } from '../corpus/harness.ts';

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
  return { capabilities: capabilities(), routes: stubRoutes(), ...extra };
}

/**
 * Drives a workflow through tasks. Each script entry appends the events the
 * Server writes before the next task; the steps of the previous task are
 * recorded first. Returns every task's result.
 */
function asClaim(value: unknown): TaskClaim | undefined {
  if (value !== null && typeof value === 'object' && 'kind' in value) {
    const kind = (value as { kind: unknown }).kind;
    if (kind === 'signal' || kind === 'update' || kind === 'condition_input') {
      return value as TaskClaim;
    }
  }
  return undefined;
}

/**
 * Drives a workflow through tasks. A script entry may return the claim of the
 * next task (`history.signal(...)`, `history.update(...)`). `prepare` runs
 * before the first task.
 */
export async function drive(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  script: ReadonlyArray<(history: History, result: ActivationResult) => unknown>,
  runOptions: WorkflowRunOptions = options(),
  mode: 'warm' | 'cold' = 'warm',
  prepare: (history: History) => unknown = () => undefined,
): Promise<{ results: ActivationResult[]; history: History }> {
  const history = new History();
  prepare(history);
  const results: ActivationResult[] = [];
  let run = new WorkflowRun(definition, runOptions);
  try {
    let result = await run.activate(history.events);
    results.push(result);
    for (const entry of script) {
      history.record(result.steps);
      const claim = asClaim(entry(history, result));
      if (mode === 'cold') {
        run.dispose();
        run = new WorkflowRun(definition, runOptions);
      }
      result = await run.activate(history.events, claim);
      history.claimed(claim);
      results.push(result);
    }
    history.record(result.steps);
  } finally {
    run.dispose();
  }
  return { results, history };
}
