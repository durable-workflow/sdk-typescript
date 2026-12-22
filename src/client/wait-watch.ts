// Tells somebody who waits for a run's result that no worker can take the
// run's next task. A mistyped workflow type, activity type or task queue
// otherwise looks like a slow run.
//
// It is a hint: when one of its two requests fails or a field is missing, it
// says nothing. All SDKs follow the same rule and use the same texts.

import type { Logger } from '../logger.ts';
import { type RequestOptions, segment } from '../transport/http.ts';

/** When the client asks, counted from the start of the wait. */
const ASKS_AFTER_MS = [5_000, 30_000];
const REQUEST_TIMEOUT_MS = 5_000;
const MOST_NAMES = 10;

/** The longest delay that `setTimeout` takes. */
export const MAX_TIMER_MS = 2 ** 31 - 1;

/** What the watch needs from the client. */
interface Asks {
  readonly transport: { request<T>(operation: string, path: string, options: RequestOptions): Promise<T> };
  readonly logger: Logger;
}

type Fields = Record<string, unknown>;

const fields = (value: unknown): Fields => (value !== null && typeof value === 'object' ? (value as Fields) : {});
const list = (value: unknown): unknown[] => (Array.isArray(value) ? value : []);
const quoted = (name: unknown): string => `"${String(name)}"`;

/** Asks the Server during one wait for a result. */
export class WaitWatch {
  /** Why no worker could take the run's next task when the client last asked, or null. */
  seen: string | null = null;
  readonly #client: Asks;
  readonly #workflowId: string;
  readonly #runId: string | null;
  readonly #timers: ReturnType<typeof setTimeout>[];
  readonly #stop = new AbortController();

  constructor(client: Asks, workflowId: string, runId: string | null, timeoutMs?: number) {
    this.#client = client;
    this.#workflowId = workflowId;
    this.#runId = runId;
    const end = timeoutMs === undefined ? Number.POSITIVE_INFINITY : timeoutMs - Math.min(timeoutMs / 5, 1_000);
    this.#timers = ASKS_AFTER_MS.filter((ms) => ms < end).map((ms) => setTimeout(() => void this.#ask(true), ms));
    if (timeoutMs !== undefined) {
      this.#timers.push(setTimeout(() => void this.#ask(false), end));
    }
  }

  /** The wait is over. */
  stop(): void {
    for (const timer of this.#timers) {
      clearTimeout(timer);
    }
    this.#stop.abort();
  }

  async #ask(warn: boolean): Promise<void> {
    try {
      this.seen = await this.#look();
      if (warn && this.seen !== null && !this.#stop.signal.aborted) {
        this.#client.logger.warn?.(`workflow ${quoted(this.#workflowId)} waits: ${this.seen}`);
      }
    } catch {
      // Without an answer there is nothing to say.
    }
  }

  async #look(): Promise<string | null> {
    const id = segment(this.#workflowId);
    const run = await this.#read(this.#runId === null ? `/workflows/${id}` : `/workflows/${id}/runs/${segment(this.#runId)}`);
    const queue = run['task_queue'];
    if (typeof queue !== 'string' || queue === '' || run['is_terminal'] === true) {
      return null;
    }
    const answer = await this.#read(`/task-queues/${segment(queue)}`);
    const reason = run['wait_reason'];
    const reasonWords = new Set(typeof reason === 'string' ? reason.split(/\s+/) : []);
    for (const { task_kind: kind, type, reason: missing } of list(fields(fields(answer['stats'])['type_coverage'])['by_type']).map(fields)) {
      const isTask = kind === 'workflow' && run['wait_kind'] === 'workflow-task' && type === run['workflow_type'];
      const isActivity = kind === 'activity' && typeof type === 'string' && reasonWords.has(type);
      if (!isTask && !isActivity) {
        continue;
      }
      if (missing === 'no_active_pollers') {
        return `no worker polls the task queue ${quoted(queue)} yet`;
      }
      if (missing === 'unsupported_type') {
        return `no worker on the task queue ${quoted(queue)} runs the ${kind} type ${quoted(type)} yet; its workers run ${known(answer['pollers'], isTask ? 'workflow' : 'activity')}`;
      }
    }
    return null;
  }

  #read(path: string): Promise<Fields> {
    return this.#client.transport.request<Fields>('look for a worker', path, { plane: 'control', signal: this.#stop.signal, timeoutMs: REQUEST_TIMEOUT_MS });
  }
}

/** The types that the queue's workers run, or that they run none. */
function known(pollers: unknown, kind: 'workflow' | 'activity'): string {
  const active = list(pollers).map(fields).filter((poller) => poller['status'] === 'active');
  const names = [...new Set(active.flatMap((poller) => list(poller[`supported_${kind}_types`])).map(String))].sort((a, b) => (a < b ? -1 : 1));
  if (names.length === 0) {
    return kind === 'workflow' ? 'no workflows' : 'no activities';
  }
  const shown = names.slice(0, MOST_NAMES).map(quoted).join(', ');
  const more = names.length - MOST_NAMES;
  return more > 0 ? `${shown} and ${more} more` : shown;
}
