/**
 * Workflow authoring: define workflows, activities, signals, queries and
 * updates with explicit wire names, and write workflow code against
 * {@link WorkflowContext}, the replay engine and its deterministic
 * combinators.
 *
 * ```ts
 * import { defineActivity, defineWorkflow } from '@durable-workflow/sdk/workflow';
 * ```
 *
 * @module \@durable-workflow/sdk/workflow
 */
export { DurablePromise } from './durable-promise.ts';
export {
  type ActivationResult,
  type AllOptions,
  type CancellationScopeOptions,
  type ChaosOptions,
  type ChildWorkflowOptions,
  type ConditionOptions,
  type ContinueAsNewOptions,
  DEFAULT_VERSION,
  type MacrotaskScheduler,
  type Member,
  MemberContext,
  type NondeterminismReport,
  replay,
  ScopeContext,
  SelectionHandle,
  type SelectionResult,
  WorkflowContext,
  WorkflowRun,
  type WorkflowRunOptions,
} from './engine.ts';
export {
  ActivityFailure,
  CancelledError,
  ChildWorkflowFailure,
  NondeterminismError,
  type Refusal,
  type RefusalKind,
  WorkflowShapeError,
} from './errors.ts';
export type {
  CancellationScopeCapability,
  Command,
  CommandStep,
  DeliverScopeStep,
  HistoryEvent,
  OpenScopeStep,
  ServerCapabilities,
  Step,
  TaskClaim,
  WorkflowTaskRoutes,
} from './protocol.ts';
export {
  type ActivityReference,
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  type QueryReference,
  type SignalReference,
  type UpdateReference,
  type WorkflowDefinition,
  type WorkflowFunction,
  type WorkflowMessages,
} from './references.ts';
export { RunCache } from './cache.ts';
