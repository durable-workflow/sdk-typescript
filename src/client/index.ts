/**
 * The control-plane client: start workflows, then signal, query, update,
 * describe, cancel, terminate and await them through a {@link WorkflowHandle}.
 *
 * This entry loads the transport, the codec and the workflow reference
 * helpers, but not the worker or the replay engine, so it bundles for
 * browsers and Edge runtimes.
 *
 * ```ts
 * import { Client } from '@durable-workflow/sdk/client';
 * ```
 *
 * @module \@durable-workflow/sdk/client
 */
export {
  Client,
  type ClientOptions,
  type DuplicatePolicy,
  type ResultOptions,
  type CancellationRequestOptions,
  type CancellationRequestReceipt,
  type SignalReceipt,
  type StartWorkflowOptions,
  type UpdateOptions,
  WorkflowClosedError,
  WorkflowContinuedAsNewError,
  type WorkflowDescription,
  WorkflowFailedError,
  WorkflowHandle,
  WorkflowQueryFailedError,
  type WorkflowStatus,
  WorkflowUpdateFailedError,
} from './client.ts';
