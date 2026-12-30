// What the parts of a worker share.

import type { Logger } from '../logger.ts';
import type { ExternalPayloads } from '../transport/external-payload.ts';
import type { HttpTransport } from '../transport/http.ts';
import type { LongDecoding } from '../transport/payload.ts';
import type { WorkflowDefinition } from '../workflow/references.ts';
import type { ActivityImplementation } from './activity.ts';
import type { Claims } from './claims.ts';
import type { RejectionScope } from './rejections.ts';

/** How long a request that only needs a short answer may take: a worker heartbeat, or a lease renewal. */
export const HEARTBEAT_TIMEOUT_MS = 10_000;
/** How long any other request may take, except a poll. */
export const REQUEST_TIMEOUT_MS = 30_000;
/** How long a payload transfer is tried again before the task fails. */
export const PAYLOAD_RETRY_MS = 30_000;

/** The worker, as its parts see it. */
export interface WorkerContext {
  readonly workerId: string;
  readonly taskQueue: string;
  readonly transport: HttpTransport;
  readonly logger: Logger;
  readonly longs: LongDecoding;
  readonly payloads: ExternalPayloads;
  readonly claims: Claims;
  readonly workflows: ReadonlyMap<string, WorkflowDefinition<readonly unknown[], unknown>>;
  readonly activities: ReadonlyMap<string, ActivityImplementation<readonly unknown[], unknown>>;
  /** The token of the current registration. Throws without one. */
  token(): string;
  /** The signal that stops the worker, while it runs. */
  stopping(): AbortSignal | undefined;
  /** Aborts when a stopping worker's activities have had their grace period, with what stops them as its reason. */
  graceOver(): AbortSignal;
  /** Takes the rejections that workflow and activity code leaves behind, while the worker runs. */
  rejections(): RejectionScope | null;
}

/** Why the Server doesn't take `payload`, or null. A policy that can't be read is asked for again, like a storage that can't be reached. */
export function payloadRefused({ claims, payloads }: WorkerContext, payload: unknown): Promise<string | null> {
  return claims.deliver('read the payload limits', performance.now() + PAYLOAD_RETRY_MS, {}, () => payloads.refusal(payload));
}

/** Replaces the external payloads in the named task fields with the inline envelopes they stand for. */
export async function resolvePayloads<T extends object>({ claims, payloads }: WorkerContext, task: T, fields: readonly (keyof T & string)[]): Promise<void> {
  for (const field of fields) {
    if (task[field] !== undefined && task[field] !== null) {
      task[field] = await claims.deliver('read an external payload', performance.now() + PAYLOAD_RETRY_MS, {}, () => payloads.resolve(task[field]));
    }
  }
}
