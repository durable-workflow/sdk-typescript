/**
 * Tests without a Server: {@link WorkflowTestEnvironment} runs workflows with
 * mocked activities and a clock that skips waits.
 *
 * Offline replay for tests and deploy checks: run a workflow definition
 * against a recorded history, with no Server and no worker, and inspect the
 * steps it would send or the nondeterminism it reports.
 *
 * ```ts
 * import { replay } from '@durable-workflow/sdk/testing';
 * ```
 *
 * @module \@durable-workflow/sdk/testing
 */

export {
  type ActivationResult,
  type ChaosOptions,
  type HistoryExport,
  type MacrotaskScheduler,
  type NondeterminismReport,
  replay,
  type ReplayOptions,
  type ReplayResult,
  WorkflowRun,
  type WorkflowRunOptions,
} from '../workflow/engine.ts';
export { HistoryPayloadError, NondeterminismError, type Refusal, type RefusalKind } from '../workflow/errors.ts';
export type { HistoryEvent, Step } from '../workflow/protocol.ts';
export type { ArgumentDifference, ChangedArguments } from '../workflow/argument-comparison.ts';
export { RunCache } from '../workflow/cache.ts';
export {
  type MockActivityOptions,
  type TestStartOptions,
  WorkflowTestEnvironment,
  type WorkflowTestEnvironmentOptions,
  WorkflowTestHandle,
} from './environment.ts';
