// A scripted stand-in for the Server's worker plane, served through a fake
// `fetch`. Tests queue workflow and activity tasks; polls take them in order
// and otherwise wait briefly (or until aborted) and answer with no task.

export interface Received {
  path: string;
  body: Record<string, unknown>;
}

type Handler = (body: Record<string, unknown>, path: string) => { status: number; body: unknown } | undefined;

export class FakeServer {
  readonly received: Received[] = [];
  readonly workflowTasks: Record<string, unknown>[] = [];
  readonly activityTasks: Record<string, unknown>[] = [];
  readonly validationTasks: Record<string, unknown>[] = [];
  readonly handlers = new Map<string, Handler>();
  token = 'a'.repeat(32);
  capabilities: Record<string, unknown> = {
    selection_member_pairs: [
      ['activity', 'timer'],
      ['signal', 'signal'],
    ],
  };
  #waiters: Array<() => void> = [];

  readonly fetch = async (url: string, init: RequestInit): Promise<Response> => {
    const path = new URL(url).pathname.replace(/^\/api/, '');
    const body = typeof init.body === 'string' ? (JSON.parse(init.body) as Record<string, unknown>) : {};
    this.received.push({ path, body });
    const custom = [...this.handlers.entries()].find(([pattern]) => path.endsWith(pattern));
    const answer = custom?.[1](body, path);
    if (answer !== undefined) {
      return new Response(JSON.stringify(answer.body), { status: answer.status });
    }
    if (/^\/worker\/workflow-tasks\/[^/]+\/heartbeat$/.test(path)) {
      return this.#json({ renewed: true, lease_expires_at: new Date(Date.now() + 60_000).toISOString(), task_status: 'leased' });
    }
    if (path === '/worker/register') {
      return this.#json({ worker_id: body['worker_id'], registration_token: this.token, heartbeat_interval_seconds: 1, server_capabilities: this.capabilities });
    }
    if (path === '/worker/workflow-tasks/poll' || path === '/worker/activity-tasks/poll' || path === '/worker/update-validation-tasks/poll') {
      const queue = path.includes('workflow') ? this.workflowTasks : path.includes('activity') ? this.activityTasks : this.validationTasks;
      const task = queue.shift() ?? (await this.#wait(init.signal, queue));
      return this.#json({ task: task ?? null, poll_status: task === undefined ? 'empty' : 'leased', server_capabilities: this.capabilities });
    }
    return this.#json({ outcome: 'ok', recorded: true });
  };

  /** Requests whose path ends with `suffix`. */
  calls(suffix: string): Received[] {
    return this.received.filter((call) => call.path.endsWith(suffix));
  }

  /** Wakes waiting polls after a task was queued. */
  wake(): void {
    const waiters = this.#waiters;
    this.#waiters = [];
    for (const waiter of waiters) {
      waiter();
    }
  }

  /** Resolves once a request ending with `suffix` has arrived `count` times. */
  async until(suffix: string, count = 1, timeoutMs = 3000): Promise<Received[]> {
    const deadline = Date.now() + timeoutMs;
    while (this.calls(suffix).length < count) {
      if (Date.now() > deadline) {
        throw new Error(`timed out waiting for ${count} × ${suffix}; saw ${this.received.map((call) => call.path).join(', ')}`);
      }
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    return this.calls(suffix);
  }

  #wait(signal: AbortSignal | null | undefined, queue: Record<string, unknown>[]): Promise<Record<string, unknown> | undefined> {
    return new Promise((resolve) => {
      const done = (): void => {
        clearTimeout(timer);
        signal?.removeEventListener('abort', aborted);
        resolve(queue.shift());
      };
      const aborted = (): void => {
        clearTimeout(timer);
        resolve(undefined);
      };
      const timer = setTimeout(done, 25);
      this.#waiters.push(done);
      signal?.addEventListener('abort', aborted, { once: true });
    });
  }

  #json(body: unknown): Response {
    return new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } });
  }
}

export function workflowTask(fields: { run: string; type: string; events: Array<[string, Record<string, unknown>]>; arguments?: unknown; attempt?: number }): Record<string, unknown> {
  return {
    task_id: `wt-${fields.run}-${fields.events.length}`,
    workflow_id: `wf-${fields.run}`,
    run_id: fields.run,
    workflow_type: fields.type,
    workflow_task_attempt: fields.attempt ?? 1,
    lease_owner: 'worker-1',
    arguments: fields.arguments,
    history_events: fields.events.map(([event_type, payload], index) => ({ sequence: index + 1, event_type, payload })),
    next_history_page_token: null,
  };
}

export function activityTask(fields: { id: string; type: string; arguments?: unknown }): Record<string, unknown> {
  return {
    task_id: `at-${fields.id}`,
    workflow_id: 'wf-1',
    run_id: 'run-1',
    workflow_type: 'test.workflow',
    activity_type: fields.type,
    activity_execution_id: `ax-${fields.id}`,
    activity_attempt_id: `aa-${fields.id}`,
    attempt_number: 1,
    lease_owner: 'worker-1',
    arguments: fields.arguments,
  };
}
