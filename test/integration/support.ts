// Integration-test support: a real Native Server, reached at DW_SERVER_URL
// with DW_SERVER_TOKEN. Without DW_SERVER_URL every integration test skips.

import { HttpTransport, segment, Worker, type WorkerOptions } from '../../src/index.ts';

export const serverUrl = process.env['DW_SERVER_URL'];
export const serverToken = process.env['DW_SERVER_TOKEN'] ?? 'dev-token';
export const skip = serverUrl === undefined || serverUrl === '' ? 'DW_SERVER_URL is not set' : false;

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
  const worker = new Worker({ endpoint: serverUrl as string, token: serverToken, pollTimeoutSeconds: 5, activityShutdownGraceMs: 1000, ...options });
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

export interface RecordedEvent {
  sequence: number;
  event_type: string;
  payload: Record<string, unknown>;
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

/** Starts a workflow through the control plane; returns its run id. */
export async function start(workflowId: string, workflowType: string, taskQueue: string, args: readonly unknown[]): Promise<string> {
  const { encodeArguments } = await import('../../src/index.ts');
  const answer = await control().request<Record<string, unknown>>('start', '/workflows', {
    plane: 'control',
    body: { workflow_id: workflowId, workflow_type: workflowType, task_queue: taskQueue, input: encodeArguments(args) },
  });
  return String(answer['run_id']);
}

/** Waits until the workflow closes and returns its describe answer. */
export async function closed(workflowId: string, timeoutMs = 30_000): Promise<Record<string, unknown>> {
  return eventually(async () => {
    const answer = await control().request<Record<string, unknown>>('describe', `/workflows/${segment(workflowId)}`, { plane: 'control' });
    return answer['is_terminal'] === true ? answer : undefined;
  }, timeoutMs);
}
