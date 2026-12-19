// @durable-workflow/sdk: approved prototype. Nothing is published yet.
//
// Phase 1 of https://github.com/durable-workflow/.github/issues/763 adds the
// workflow authoring core, the replay engine and the bounded Avro Value codec.
// Source files use erasable TypeScript syntax only, so Node 22.18+ and 24+
// run them directly with type stripping.

export const protocol = {
  /** The worker protocol the authoring core targets. */
  workerProtocolVersion: '1.20',
} as const;

export * from './codec/index.ts';
export * from './workflow/index.ts';
