// Integration-test support: a real Native Server, reached at DW_SERVER_URL
// with DW_SERVER_TOKEN. Without DW_SERVER_URL every integration test skips.

import { Client, HttpTransport, segment, ServerError, Worker, type WorkerOptions } from '../../src/index.ts';

export const serverUrl = process.env['DW_SERVER_URL'];
export const serverToken = process.env['DW_SERVER_TOKEN'] ?? 'dev-token';
export const skip = serverUrl === undefined || serverUrl === '' ? 'DW_SERVER_URL is not set' : false;

/**
 * With DW_STAGED_PATCHES=1, every worker opts in to staged patches, so the
 * whole suite runs at worker protocol 1.24. The Server needs
 * DW_WORKFLOW_TURN_ENROLLMENT=true.
 */
export const stagedPatches = process.env['DW_STAGED_PATCHES'] === '1';

let counter = 0;

/** A name unique to this process, for task queues and workflow ids. */
export function unique(prefix: string): string {
  counter++;
  return `${prefix}-${process.pid}-${Date.now().toString(36)}-${counter}`;
}

export function control(): HttpTransport {
  return new HttpTransport({ endpoint: serverUrl as string, token: serverToken });
}

/** Runs a worker for the duration of `body`, then shuts it down and waits for it. */
export async function withWorker<T>(options: Omit<WorkerOptions, 'endpoint' | 'token'>, body: (worker: Worker) => Promise<T>): Promise<T> {
  const worker = new Worker({
    endpoint: serverUrl as string,
    token: serverToken,
    pollTimeoutSeconds: 5,
    activityShutdownGraceMs: 1000,
    ...(stagedPatches ? { supportedPatchIds: [] } : {}),
    ...options,
  });
  const controller = new AbortController();
  const running = worker.run({ signal: controller.signal });
  let failure: unknown;
  running.catch((error: unknown) => {
    failure = error;
  });
  try {
    const result = await body(worker);
    if (failure !== undefined) {
      throw failure;
    }
    return result;
  } finally {
    controller.abort();
    await running.catch(() => undefined);
  }
}

/** A logger that keeps the workflow tasks that failed. A failed task is tried again, so the run's result doesn't show it. */
export function failedTasks(): { failed: string[]; logger: NonNullable<WorkerOptions['logger']> } {
  const failed: string[] = [];
  const keep = (message: string, fields?: unknown): void => {
    if (message === 'workflow task failed') {
      failed.push(JSON.stringify(fields));
    }
  };
  return { failed, logger: { debug() {}, info() {}, warn: keep, error: keep } };
}

export interface RecordedEvent {
  sequence: number;
  event_type: string;
  payload: Record<string, unknown>;
  timestamp?: string;
}

/** The run's history through the control plane. */
export async function history(workflowId: string, runId: string): Promise<RecordedEvent[]> {
  const answer = await control().request<Record<string, unknown>>('history', `/workflows/${segment(workflowId)}/runs/${segment(runId)}/history`, { plane: 'control' });
  return (answer['events'] ?? answer['history_events'] ?? []) as RecordedEvent[];
}

export function eventTypes(events: readonly RecordedEvent[]): string[] {
  return events.map((event) => event.event_type);
}

/** Polls until `check` returns a value other than undefined. */
export async function eventually<T>(check: () => Promise<T | undefined>, timeoutMs = 30_000, intervalMs = 200): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value !== undefined) {
      return value;
    }
    if (Date.now() > deadline) {
      throw new Error('timed out waiting for the Server');
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
}

/**
 * Waits until a worker polls `taskQueue`. A run started before its worker
 * registered records no command contract, and Native then delivers a
 * signal to it only while a signal or condition wait is open
 * (durable-workflow/server#1947).
 */
export async function registered(taskQueue: string): Promise<void> {
  await eventually(async () => {
    const answer = await control().request<Record<string, unknown>>('describe task queue', `/task-queues/${segment(taskQueue)}`, { plane: 'control' });
    return Array.isArray(answer['pollers']) && answer['pollers'].length > 0 ? true : undefined;
  });
}

export function client(): Client {
  return new Client({ endpoint: serverUrl as string, token: serverToken });
}

/** Starts a workflow through the client; returns its run id. */
export async function start(workflowId: string, workflowType: string, taskQueue: string, args: readonly unknown[]): Promise<string> {
  const handle = await client().start(workflowType, { workflowId, taskQueue, args });
  return handle.runId as string;
}

/** Waits until the workflow closes and returns its raw describe answer. */
export async function closed(workflowId: string, timeoutMs = 30_000): Promise<Record<string, unknown>> {
  return eventually(async () => {
    const description = await client().handle(workflowId).describe();
    return description.isTerminal ? description.raw : undefined;
  }, timeoutMs);
}

/**
 * Whether the Server enrolls runs in workflow turns. Discovery advertises
 * staged patches either way; only staging one tells. A test environment that
 * sets DW_WORKFLOW_TURN_ENROLLMENT=true must have a Server that does.
 */
export async function enrollsTurns(): Promise<boolean> {
  try {
    await control().request('stage patch', `/task-queues/${segment(unique('ts-it-enrollment'))}/staged-workflow-patches`, {
      plane: 'control',
      body: { change_id: 'enrollment-probe' },
    });
    return true;
  } catch (error) {
    if (error instanceof ServerError && error.reason === 'workflow_turn_enrollment_disabled' && process.env['DW_WORKFLOW_TURN_ENROLLMENT'] !== 'true') {
      return false;
    }
    throw error;
  }
}
