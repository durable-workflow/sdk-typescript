/**
 * The TypeScript client and worker SDK for Durable Workflow. The root entry
 * re-exports every subpath (workflow authoring and replay, the worker, the
 * control-plane client and offline replay) and adds the bounded Avro payload
 * codec and the HTTP transport.
 *
 * Source files use erasable TypeScript syntax only, so Node.js 22.18+ and 24+
 * run them directly with type stripping.
 *
 * ```ts
 * import { Client, Worker, defineWorkflow, encodePayload } from '@durable-workflow/sdk';
 * ```
 *
 * @module \@durable-workflow/sdk
 */

/** The protocol versions the SDK speaks. */
export const protocol = {
  /** The worker protocol the authoring core targets. */
  workerProtocolVersion: '1.20',
} as const;

export * from './codec/index.ts';
export * from './workflow/index.ts';
export * from './transport/index.ts';
export * from './worker/index.ts';
export * from './client/index.ts';
export { type ActivityFailureCause, ApplicationFailure, type ApplicationFailureOptions, FailureCause, type FailureReport, failureReport } from './failure.ts';
export { SDK_IDENTITY, SDK_VERSION } from './version.ts';
