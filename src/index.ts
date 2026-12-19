// @durable-workflow/sdk: the TypeScript client and worker SDK for Durable
// Workflow. It holds the workflow authoring core and replay engine, the
// worker, the control-plane client and the bounded Avro Value codec. Source
// files use erasable TypeScript syntax only, so Node 22.18+ and 24+ run them
// directly with type stripping.

export const protocol = {
  /** The worker protocol the authoring core targets. */
  workerProtocolVersion: '1.20',
} as const;

export * from './codec/index.ts';
export * from './workflow/index.ts';
export * from './transport/index.ts';
export * from './worker/index.ts';
export * from './client/index.ts';
export { ApplicationFailure, type ApplicationFailureOptions, type FailureReport, failureReport } from './failure.ts';
