/**
 * The control-plane client: start workflows (or signal-with-start them),
 * then signal, query, update, describe, cancel, terminate and await them
 * through a {@link WorkflowHandle}; list workflows with a visibility query;
 * and manage schedules and namespaces.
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
  type AppendMessageOptions,
  Client,
  type CleanupFailure,
  type ClientOptions,
  type MessageAppendReceipt,
  type DuplicatePolicy,
  type ResultOptions,
  ResultTimeoutError,
  type CancellationRequestOptions,
  type CancellationRequestReceipt,
  type ClosedRunPolicy,
  type RedriveOptions,
  type RedriveReceipt,
  type RepairOptions,
  type RepairOutcome,
  type RepairReceipt,
  type SignalWithStartOptions,
  type SignalWithStartReceipt,
  type SignalOptions,
  type SignalReceipt,
  type StartWorkflowOptions,
  TimeoutCleanupNotSupportedError,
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
export {
  type ScheduleAction,
  type ScheduleBackfillResult,
  type ScheduleDescription,
  ScheduleHandle,
  type ScheduleHistoryEvent,
  type ScheduleHistoryOptions,
  type ScheduleHistoryPage,
  type ScheduleInterval,
  type ScheduleListOptions,
  type ScheduleOptions,
  type ScheduleOverlapPolicy,
  type SchedulePage,
  type ScheduleSpec,
  type ScheduleStatus,
  type ScheduleTriggerResult,
  type ScheduleUpdate,
} from './schedules.ts';
export {
  type WorkflowListOptions,
  type WorkflowListStatus,
  type WorkflowPage,
  type WorkflowStatusBucket,
  type WorkflowSummary,
} from './workflows.ts';
export {
  type WorkerSessionDescription,
  type WorkerSessionHolder,
  type WorkerSessionList,
  type WorkerSessionMetrics,
  type WorkerSessionQueryOptions,
  type WorkerSessionStatus,
} from './worker-sessions.ts';
export {
  type CreateNamespaceOptions,
  type NamespaceDescription,
  type NamespaceExternalStorageOptions,
  type NamespaceRequestOptions,
  type NamespaceTimeouts,
  type UpdateNamespaceOptions,
} from './namespaces.ts';
export {
  type ExternalPayloadEnvelope,
  ExternalPayloadError,
  type ExternalPayloadErrorCode,
  type ExternalPayloadOptions,
  type ExternalPayloadReference,
} from '../transport/external-payload.ts';
export type { Logger } from '../logger.ts';
export {
  type WorkflowStreamAppendItem,
  type WorkflowStreamAppendResult,
  type WorkflowStreamDescription,
  WorkflowStreamFailedError,
  WorkflowStreamHandle,
  type WorkflowStreamItem,
  type WorkflowStreamItemsOptions,
  type WorkflowStreamPage,
  type WorkflowStreamReadOptions,
} from './workflow-streams.ts';
export type { WorkflowStreamAppendOptions, WorkflowStreamCloseOptions, WorkflowStreamItemInput } from '../streams.ts';
