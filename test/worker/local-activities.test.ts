// Local activities in the worker, against the scripted fake Server: the
// capability it declares, the attempts it runs during the workflow task, the
// record_local_activity it sends, and the claims it abandons.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ActivityFailure,
  type ActivityInfo,
  ActivityStopped,
  ApplicationFailure,
  defineActivity,
  defineWorkflow,
  encodeArguments,
  implementActivity,
  toEnvelope,
  Worker,
  type WorkerOptions,
  type WorkflowContext,
  withActivityOptions,
} from '../../src/index.ts';
import { FakeServer, workflowTask } from './fake-server.ts';

const charge = defineActivity<[string], string>('test.charge');

function worker(server: FakeServer, options: Partial<WorkerOptions>): Worker {
  return new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', workerId: 'worker-1', fetch: server.fetch, ...options });
}

async function running(subject: Worker, body: () => Promise<void>): Promise<void> {
  const controller = new AbortController();
  const done = subject.run({ signal: controller.signal });
  try {
    await body();
  } finally {
    controller.abort();
    await done;
  }
}

function startTask(run: string, type: string, args: unknown[] = []): Record<string, unknown> {
  return workflowTask({ run, type, arguments: encodeArguments(args), events: [['WorkflowStarted', {}]] });
}

function commandsOf(body: Record<string, unknown> | undefined): Array<Record<string, unknown>> {
  return (body?.['commands'] ?? []) as Array<Record<string, unknown>>;
}

describe('local activity registration', () => {
  test('a workflow worker declares local_activities in its capabilities and manifest', async () => {
    const server = new FakeServer();
    const definition = defineWorkflow('test.local.noop', async () => null);
    await running(worker(server, { workflows: [definition] }), async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok((registration?.body['capabilities'] as string[]).includes('local_activities'));
      assert.deepEqual((registration?.body['capability_manifest'] as Record<string, unknown>)['local_activities'], { supported: true, minimum_protocol_version: '1.18' });
    });
  });

  test('an activity-only worker declares it unsupported', async () => {
    const server = new FakeServer();
    await running(worker(server, { activities: [implementActivity(charge, async (_ctx, _name) => 'x')] }), async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok(!(registration?.body['capabilities'] as string[]).includes('local_activities'));
      assert.deepEqual((registration?.body['capability_manifest'] as Record<string, unknown>)['local_activities'], { supported: false, minimum_protocol_version: '1.18' });
    });
  });
});

describe('local activities in workflow tasks', () => {
  test('has finished local activities recorded in between when they grow too large for one completion', async () => {
    const server = new FakeServer();
    server.handlers.set('/cancellation-scopes/checkpoint', (body) => ({
      status: 200,
      body: { checkpointed: true, next_sequence: Number(body['start_sequence']) + (body['commands'] as unknown[]).length },
    }));
    const ran: string[] = [];
    // Encoded, a result has 0.93 MB: two are below the 2 MB of one request, three aren't.
    const implementation = implementActivity(charge, async (_ctx, name) => {
      ran.push(name);
      return 'x'.repeat(700_000);
    });
    const definition = defineWorkflow('test.local.many', async (ctx) => {
      for (const name of ['a', 'b', 'c', 'd', 'e', 'f', 'g']) {
        await ctx.localActivity(charge, name);
      }
      return 'done';
    });
    server.workflowTasks.push(startTask('r1', 'test.local.many'));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      const [completion] = await server.until('/complete');
      const checkpoints = server.calls('/cancellation-scopes/checkpoint');
      assert.deepEqual(checkpoints.map(({ body }) => [body['start_sequence'], commandsOf(body).length]), [[1, 3], [4, 3]]);
      assert.deepEqual(commandsOf(completion?.body).map(({ type }) => type), ['record_local_activity', 'complete_workflow']);
      assert.deepEqual(ran, ['a', 'b', 'c', 'd', 'e', 'f', 'g']);
    });
  });

  test('keeps 1,000 heartbeats of all attempts, the last of them up to date', async () => {
    const server = new FakeServer();
    const retried = withActivityOptions(charge, { retryPolicy: { maxAttempts: 2, backoffSeconds: [0] } });
    const definition = defineWorkflow('test.local.progress', async (ctx) => ctx.localActivity(retried, 'x'));
    const implementation = implementActivity(charge, async (ctx, _name) => {
      for (let current = 1; current <= 1_200; current++) {
        await ctx.heartbeat({ current });
      }
      if (ctx.info.attemptNumber === 1) {
        throw new Error('once more');
      }
      return 'done';
    });
    server.workflowTasks.push(startTask('r1', 'test.local.progress'));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      const [completion] = await server.until('/complete');
      const [record] = commandsOf(completion?.body);
      assert.equal(record?.['outcome'], 'completed');
      const [first, second] = (record?.['attempts'] as Array<{ heartbeats: Array<{ details: { current: number } }> }>).map(({ heartbeats }) => heartbeats.map(({ details }) => details.current));
      assert.deepEqual(first, [...Array.from({ length: 999 }, (_, index) => index + 1), 1_200]);
      assert.deepEqual(second, []);
    });
  });

  test('runs the attempt in the task, renews the lease and sends record_local_activity with the result', async () => {
    const server = new FakeServer();
    let seen: ActivityInfo | undefined;
    const definition = defineWorkflow('test.local.charge', async (ctx, name: string) => {
      const receipt = await ctx.localActivity(charge, name);
      return { receipt };
    });
    const implementation = implementActivity(charge, async (ctx, name) => {
      seen = ctx.info;
      await ctx.heartbeat({ current: 1, total: 2 });
      return `charged ${name}`;
    });
    server.workflowTasks.push(startTask('r1', 'test.local.charge', ['ada']));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      const [completion] = await server.until('/complete');
      const [record, complete] = commandsOf(completion?.body);
      assert.equal(record?.['type'], 'record_local_activity');
      assert.equal(record?.['activity_type'], 'test.charge');
      assert.deepEqual(record?.['arguments'], encodeArguments(['ada']));
      assert.equal(record?.['outcome'], 'completed');
      assert.deepEqual(record?.['result'], toEnvelope('charged ada'));
      assert.equal(record?.['start_to_close_timeout'], 3600);
      const attempts = record?.['attempts'] as Array<Record<string, unknown>>;
      assert.equal(attempts.length, 1);
      assert.match(String(attempts[0]?.['attempt_id']), /^[0-9a-f]{64}$/);
      assert.equal(attempts[0]?.['attempt_number'], 1);
      assert.equal(attempts[0]?.['outcome'], 'completed');
      assert.equal(typeof attempts[0]?.['duration_ms'], 'number');
      const beats = attempts[0]?.['heartbeats'] as Array<Record<string, unknown>>;
      assert.equal(beats.length, 1);
      assert.deepEqual(beats[0]?.['details'], { current: 1, total: 2 });
      assert.deepEqual(complete, { type: 'complete_workflow', result: toEnvelope({ receipt: 'charged ada' }) });
      assert.equal(seen?.local, true);
      assert.equal(seen?.taskId, 'wt-r1-1');
      assert.equal(seen?.activityAttemptId, attempts[0]?.['attempt_id']);
      assert.equal(seen?.activityExecutionId, 'local:r1:1');
      const renewals = server.calls('/worker/workflow-tasks/wt-r1-1/heartbeat');
      assert.equal(renewals.length, 1, 'the lease is renewed before the attempt');
      assert.equal(renewals[0]?.body['lease_owner'], 'worker-1');
      assert.equal(renewals[0]?.body['workflow_task_attempt'], 1);
      assert.equal(renewals[0]?.body['registration_token'], server.token);
    });
  });

  test('retries a failing attempt with the policy backoff and reports every attempt', async () => {
    const server = new FakeServer();
    let calls = 0;
    const retried = withActivityOptions(charge, { retryPolicy: { maxAttempts: 3, backoffSeconds: [0] } });
    const definition = defineWorkflow('test.local.retry', async (ctx) => ctx.localActivity(retried, 'x'));
    const implementation = implementActivity(charge, async (ctx, _name) => {
      calls++;
      assert.equal(ctx.info.attemptNumber, calls);
      if (calls < 3) {
        throw new Error(`boom ${calls}`);
      }
      return 'third time';
    });
    server.workflowTasks.push(startTask('r2', 'test.local.retry'));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      const [completion] = await server.until('/complete');
      const [record] = commandsOf(completion?.body);
      assert.deepEqual(record?.['retry_policy'], { max_attempts: 3, backoff_seconds: [0] });
      const attempts = (record?.['attempts'] as Array<Record<string, unknown>>).map(({ attempt_id: id, duration_ms: duration, ...rest }) => {
        assert.equal(typeof id, 'string');
        assert.equal(typeof duration, 'number');
        return rest;
      });
      assert.deepEqual(attempts, [
        { attempt_number: 1, outcome: 'failed', message: 'boom 1', exception_type: 'Error', non_retryable: false, retry_reason: 'failure', backoff_seconds: 0, heartbeats: [] },
        { attempt_number: 2, outcome: 'failed', message: 'boom 2', exception_type: 'Error', non_retryable: false, retry_reason: 'failure', backoff_seconds: 0, heartbeats: [] },
        { attempt_number: 3, outcome: 'completed', heartbeats: [] },
      ]);
      const ids = (record?.['attempts'] as Array<Record<string, unknown>>).map((attempt) => attempt['attempt_id']);
      assert.equal(new Set(ids).size, 3);
      assert.deepEqual(record?.['result'], toEnvelope('third time'));
    });
  });

  test('a non-retryable failure stops the retries and carries its details; the workflow sees an ActivityFailure', async () => {
    const server = new FakeServer();
    let calls = 0;
    const retried = withActivityOptions(charge, { retryPolicy: { maxAttempts: 5, nonRetryableErrorTypes: ['Declined'] } });
    const definition = defineWorkflow('test.local.declined', async (ctx) => {
      try {
        return await ctx.localActivity(retried, 'x');
      } catch (error) {
        assert.ok(error instanceof ActivityFailure);
        return { type: error.failureType, message: error.message, nonRetryable: error.nonRetryable };
      }
    });
    const implementation = implementActivity(charge, async (_ctx, _name) => {
      calls++;
      throw new ApplicationFailure('card declined  ', { type: 'Declined', details: { code: 51 } });
    });
    server.workflowTasks.push(startTask('r3', 'test.local.declined'));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      const [completion] = await server.until('/complete');
      const [record, complete] = commandsOf(completion?.body);
      assert.equal(calls, 1, 'a type listed as non-retryable is not retried');
      assert.equal(record?.['outcome'], 'failed');
      assert.equal(record?.['message'], 'card declined');
      assert.equal(record?.['exception_type'], 'Declined');
      assert.equal(record?.['non_retryable'], true);
      assert.deepEqual(record?.['failure_details'], toEnvelope({ code: 51 }));
      assert.deepEqual(complete?.['result'], toEnvelope({ type: 'Declined', message: 'card declined', nonRetryable: true }));
    });
  });

  // It holds up the timer of its own time limit, so that fires only after it has returned.
  const block = (ms: number): void => {
    const until = performance.now() + ms;
    while (performance.now() < until);
  };
  for (const [name, limits, body, expected] of [
    ['returns after its limit', { startToCloseTimeout: 1 }, () => block(1100), 'start_to_close'],
    ['throws after its limit', { startToCloseTimeout: 1 }, () => { block(1100); throw new Error('too late'); }, 'start_to_close'],
    ['returns after the limit of all attempts', { scheduleToCloseTimeout: 1 }, () => block(1100), 'schedule_to_close'],
    ['sends no heartbeat in time', { heartbeatTimeout: 1 }, () => block(1100), 'heartbeat'],
    ['sends its heartbeats in time', { heartbeatTimeout: 1 }, (beat: () => void) => { block(700); beat(); block(700); }, null],
    ['returns within its limit', { startToCloseTimeout: 1 }, () => block(300), null],
  ] as const) {
    test(`a local activity that blocks the event loop and ${name} ${expected === null ? 'completes' : 'has timed out'}`, async () => {
      const server = new FakeServer();
      const definition = defineWorkflow('test.local.blocks', async (ctx) => {
        try {
          return await ctx.localActivity(withActivityOptions(charge, { ...limits, retryPolicy: { maxAttempts: 1 } }), 'order-1');
        } catch (error) {
          return error instanceof ActivityFailure ? error.timeoutKind : null;
        }
      });
      const blocking = implementActivity(charge, async (ctx) => {
        body(() => void ctx.heartbeat());
        return 'charged';
      });
      await running(worker(server, { workflows: [definition], activities: [blocking] }), async () => {
        server.workflowTasks.push(startTask('run-1', 'test.local.blocks'));
        const [complete] = await server.until('/complete');
        const [record, last] = commandsOf(complete?.body);
        assert.equal(record?.['outcome'], expected === null ? 'completed' : 'timed_out');
        assert.equal(record?.['timeout_kind'] ?? null, expected);
        assert.deepEqual(last?.['result'], toEnvelope(expected ?? 'charged'));
      });
    });
  }

  // The worker's loop sees that the first one has returned only after the second one has blocked.
  test('a local activity that returns in time completes, although another one then blocks the event loop past its limit', async () => {
    const server = new FakeServer();
    const definition = defineWorkflow<[string], string>('test.local.beside', async (ctx, order) =>
      ctx.localActivity(withActivityOptions(charge, { startToCloseTimeout: 1, retryPolicy: { maxAttempts: 1 } }), order));
    let started = 0;
    let open = (): void => undefined;
    const both = new Promise<void>((resolve) => {
      open = resolve;
    });
    const beside = implementActivity(charge, async (_ctx, order) => {
      if (++started === 2) {
        open();
      }
      await both;
      if (order === 'slow') {
        await undefined;
        block(1100);
      }
      return order;
    });
    await running(worker(server, { workflows: [definition], activities: [beside] }), async () => {
      server.workflowTasks.push(startTask('run-1', 'test.local.beside', ['quick']), startTask('run-2', 'test.local.beside', ['slow']));
      const completes = await server.until('/complete', 2);
      assert.deepEqual(completes.map(({ body }) => commandsOf(body)[0]?.['outcome']).sort(), ['completed', 'timed_out']);
      const quick = completes.find(({ body }) => commandsOf(body)[0]?.['outcome'] === 'completed');
      assert.deepEqual(commandsOf(quick?.body).at(-1)?.['result'], toEnvelope('quick'));
    });
  });

  test('an attempt past its start-to-close timeout is stopped and reported timed out', async () => {
    const server = new FakeServer();
    let reason: unknown;
    const bounded = withActivityOptions(charge, { startToCloseTimeout: 1 });
    const definition = defineWorkflow('test.local.timeout', async (ctx) => {
      try {
        return await ctx.localActivity(bounded, 'x');
      } catch (error) {
        assert.ok(error instanceof ActivityFailure);
        return error.timeoutKind;
      }
    });
    const implementation = implementActivity(charge, (ctx, _name) =>
      new Promise<string>((_resolve, reject) => {
        ctx.signal.addEventListener('abort', () => {
          reason = ctx.signal.reason;
          reject(new Error('stopped'));
        });
      }),
    );
    server.workflowTasks.push(startTask('r4', 'test.local.timeout'));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      const [completion] = await server.until('/complete', 1, 5000);
      const [record, complete] = commandsOf(completion?.body);
      assert.equal(record?.['outcome'], 'timed_out');
      assert.equal(record?.['timeout_kind'], 'start_to_close');
      assert.equal(record?.['exception_type'], 'LocalActivityTimeout');
      assert.equal((record?.['attempts'] as Array<Record<string, unknown>>)[0]?.['timeout_kind'], 'start_to_close');
      assert.ok(reason instanceof ActivityStopped && reason.reason === 'timed_out');
      assert.deepEqual(complete?.['result'], toEnvelope('start_to_close'));
    });
  });

  test('timeouts of a year, longer than a JavaScript timer can wait, leave the activity alone', async () => {
    const server = new FakeServer();
    const year = 31_536_000;
    const bounded = withActivityOptions(charge, { startToCloseTimeout: year, scheduleToCloseTimeout: year, heartbeatTimeout: year });
    const definition = defineWorkflow('test.local.year', async (ctx) => ctx.localActivity(bounded, 'x'));
    const implementation = implementActivity(charge, async (ctx, _name) => {
      await new Promise((resolve) => setTimeout(resolve, 50));
      return ctx.signal.aborted ? 'stopped' : 'done';
    });
    server.workflowTasks.push(startTask('r5', 'test.local.year'));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      const [completion] = await server.until('/complete');
      const [record] = commandsOf(completion?.body);
      assert.deepEqual([record?.['outcome'], record?.['result']], ['completed', toEnvelope('done')]);
    });
  });

  test('an activity this worker does not register fails the workflow task, so a fixed deployment resumes the run', async () => {
    const server = new FakeServer();
    const definition = defineWorkflow('test.local.missing', async (ctx) => ctx.localActivity(charge, 'x'));
    server.workflowTasks.push(startTask('r5', 'test.local.missing'));
    await running(worker(server, { workflows: [definition] }), async () => {
      const [failure] = await server.until('/fail');
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'WorkflowTaskFailure');
      assert.match(String(report['message']), /not registered on this worker/);
      assert.equal(report['reason'], 'workflow_task_failure');
      assert.equal(server.calls('/complete').length, 0);
    });
  });

  test('a refused lease renewal abandons the claim: nothing runs and nothing is reported', async () => {
    const server = new FakeServer();
    let calls = 0;
    server.handlers.set('/heartbeat', (_body, path) =>
      path.startsWith('/worker/workflow-tasks/') ? { status: 409, body: { reason: 'lease_expired', message: 'the lease expired' } } : undefined,
    );
    const definition = defineWorkflow('test.local.lost', async (ctx) => ctx.localActivity(charge, 'x'));
    server.workflowTasks.push(startTask('r7', 'test.local.lost'));
    await running(worker(server, { workflows: [definition], activities: [implementActivity(charge, async (_ctx, _name) => String(++calls))] }), async () => {
      await server.until('/worker/workflow-tasks/wt-r7-1/heartbeat');
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.equal(calls, 0);
      assert.equal(server.calls('/complete').length, 0);
      assert.equal(server.calls('/fail').length, 0);
    });
  });

  for (const [what, limit, outcome] of [
    ['the end', undefined, 'completed'],
    ['the time limit', 2, 'timed_out'],
  ] as const) {
    test(`${what} of an activity doesn't wait for the answer to a renewal`, async () => {
      const server = new FakeServer();
      let renewals = 0;
      let answer = (): void => undefined;
      const answered = new Promise<void>((resolve) => {
        answer = resolve;
      });
      const fetch: typeof server.fetch = async (url, init) => {
        const response = await server.fetch(url, init);
        if (/workflow-tasks\/[^/]+\/heartbeat$/.test(url) && ++renewals === 2) {
          await answered;
        }
        return response;
      };
      let stopped = false;
      const implementation = implementActivity(charge, async ({ signal }, name) => {
        signal.addEventListener('abort', () => {
          stopped = true;
        });
        await new Promise((resolve) => setTimeout(resolve, limit === undefined ? 1_300 : 5_000).unref());
        return name;
      });
      const limited = withActivityOptions(charge, { ...(limit === undefined ? {} : { startToCloseTimeout: limit }), retryPolicy: { maxAttempts: 1 } });
      const definition = defineWorkflow('test.local.slow', async (ctx) => ctx.localActivity(limited, 'x').then(undefined, () => 'too late'));
      server.workflowTasks.push(startTask('r7w', 'test.local.slow'));
      await running(worker(server, { fetch, workflows: [definition], activities: [implementation] }), async () => {
        const [completion] = await server.until('/complete');
        assert.equal(renewals, 2);
        assert.equal(commandsOf(completion?.body)[0]?.['outcome'], outcome);
        assert.equal(stopped, limit !== undefined);
        answer();
      });
    });
  }

  test('many short activities share a renewal', async () => {
    const server = new FakeServer();
    const definition = defineWorkflow('test.local.short', async (ctx) => {
      for (let index = 0; index < 100; index++) {
        await ctx.localActivity(charge, 'x');
      }
    });
    server.workflowTasks.push(startTask('r7s', 'test.local.short'));
    const started = performance.now();
    await running(worker(server, { workflows: [definition], activities: [implementActivity(charge, async (_ctx, name) => name)] }), async () => {
      const [completion] = await server.until('/complete');
      const renewals = server.calls('/worker/workflow-tasks/wt-r7s-1/heartbeat').length;
      assert.equal(commandsOf(completion?.body).length, 101);
      assert.ok(renewals >= 1 && renewals <= 1 + (performance.now() - started) / 1_000, `${renewals} renewals`);
    });
  });

  test('no activity starts on a claim that a long one lost, although its lease was renewed just before', async () => {
    const server = new FakeServer();
    let calls = 0;
    let lost = false;
    let renewed = (): void => undefined;
    server.handlers.set('/heartbeat', (_body, path) => {
      if (!path.startsWith('/worker/workflow-tasks/')) {
        return undefined;
      }
      renewed();
      return lost ? { status: 409, body: { reason: 'lease_owner_mismatch', message: 'another worker has the task' } } : undefined;
    });
    const definition = defineWorkflow('test.local.long', async (ctx) => {
      await ctx.localActivity(charge, 'a');
      await ctx.localActivity(charge, 'b');
    });
    const implementation = implementActivity(charge, async (_ctx, name) => {
      calls++;
      await new Promise<void>((resolve) => {
        renewed = resolve;
      });
      // A timer can fire a little early, so this makes sure that the activity took more than a second.
      await new Promise((resolve) => setTimeout(resolve, 50));
      lost = true;
      return name;
    });
    server.workflowTasks.push(startTask('r7l', 'test.local.long'));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      await server.until('/worker/workflow-tasks/wt-r7l-1/heartbeat', 3);
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.equal(calls, 1);
      assert.equal(server.calls('/complete').length, 0);
    });
  });

  test('a worker that stood still until its lease had ended asks again before it starts anything', async () => {
    const server = new FakeServer();
    let calls = 0;
    let renewals = 0;
    server.handlers.set('/heartbeat', (_body, path) => {
      if (!path.startsWith('/worker/workflow-tasks/')) {
        return undefined;
      }
      const now = Date.now();
      return ++renewals === 1
        ? { status: 200, body: { renewed: true, lease_expires_at: new Date(now + 300).toISOString(), server_time: new Date(now).toISOString() } }
        : { status: 409, body: { reason: 'lease_owner_mismatch', message: 'another worker has the task' } };
    });
    // The process stands still right after the Server's answer.
    const fetch: typeof server.fetch = async (url, init) => {
      const answer = await server.fetch(url, init);
      if (/workflow-tasks\/[^/]+\/heartbeat$/.test(url) && renewals === 1) {
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 500);
      }
      return answer;
    };
    const definition = defineWorkflow('test.local.frozen', async (ctx) => ctx.localActivity(charge, 'x'));
    server.workflowTasks.push(startTask('r7f', 'test.local.frozen'));
    await running(worker(server, { fetch, workflows: [definition], activities: [implementActivity(charge, async (_ctx, _name) => String(++calls))] }), async () => {
      await server.until('/worker/workflow-tasks/wt-r7f-1/heartbeat', 2);
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.equal(calls, 0);
      assert.equal(server.calls('/complete').length, 0);
    });
  });

  describe('a run that is cancelled during the task', () => {
    /** Runs the workflow's first task. The renewal after the first `calls` of the activity carries the cancellation. Returns what the worker sent. */
    const cancelledAfter = async (name: string, calls: number, body: (ctx: WorkflowContext) => PromiseLike<unknown>, run: (signal: AbortSignal, name: string) => Promise<string>) => {
      const server = new FakeServer();
      let started = 0;
      server.handlers.set('/heartbeat', (_body, path) =>
        path.startsWith('/worker/workflow-tasks/')
          ? {
              status: 200,
              body: { renewed: true, lease_expires_at: new Date(Date.now() + 60_000).toISOString(), ...(started >= calls ? { cancellation_request: { request_id: 'cancel-1' } } : {}) },
            }
          : undefined,
      );
      const implementation = implementActivity(charge, (ctx, value) => {
        started++;
        return run(ctx.signal, value);
      });
      const type = `test.local.cancelled.${name}`;
      server.workflowTasks.push(startTask(name, type));
      await running(worker(server, { workflows: [defineWorkflow(type, async (ctx) => body(ctx))], activities: [implementation] }), async () => {
        while (server.calls('/complete').length + server.calls('/fail').length === 0) {
          await new Promise((resolve) => setTimeout(resolve, 5));
        }
      });
      const commands = server.calls('/complete').flatMap((call) => call.body['commands'] as Record<string, unknown>[]);
      return { started, commands: commands.map((command) => [command['type'], command['outcome']].filter((part) => part !== undefined).join(' ')), failed: server.calls('/fail').length, renewals: server.calls(`/worker/workflow-tasks/wt-${name}-1/heartbeat`).length };
    };
    const stopped = (signal: AbortSignal, error: () => unknown): Promise<string> =>
      new Promise((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(error()));
      });
    const twice = async (ctx: WorkflowContext): Promise<unknown> => {
      await ctx.localActivity(charge, 'a');
      return ctx.localActivity(charge, 'b');
    };

    test('an activity that ends by itself keeps its outcome, and the task ends there', async () => {
      const body = async (ctx: WorkflowContext): Promise<void> => {
        await ctx.localActivity(charge, 'a');
        await ctx.sleep(60);
      };
      const { renewals: _, ...sent } = await cancelledAfter('ends', 1, body, async (signal, value) => {
        await new Promise((resolve) => signal.addEventListener('abort', resolve));
        assert.ok(signal.reason instanceof ActivityStopped && signal.reason.reason === 'cancelled');
        return value;
      });
      assert.deepEqual(sent, { started: 1, commands: ['record_local_activity completed'], failed: 0 });
    });

    test('an activity that fails for another reason keeps its failure', async () => {
      const { renewals: _, ...sent } = await cancelledAfter('fails', 1, (ctx) => ctx.localActivity(charge, 'a'), (signal) => stopped(signal, () => new Error('card declined')));
      assert.deepEqual(sent, { started: 1, commands: ['record_local_activity failed'], failed: 0 });
    });

    const reasons: Record<string, (signal: AbortSignal) => unknown> = {
      'the reason of its signal': (signal) => signal.reason,
      'an error that names it as its cause': (signal) => new Error('stopped', { cause: signal.reason }),
      'an AbortError': () => new DOMException('stopped', 'AbortError'),
    };
    for (const [index, [name, reason]] of Object.entries(reasons).entries()) {
      test(`an activity that stops with ${name} has no outcome, and the task is given back`, async () => {
        const { renewals: _, ...sent } = await cancelledAfter(`stops-${index}`, 1, (ctx) => ctx.localActivity(charge, 'a'), (signal) => stopped(signal, () => reason(signal)));
        assert.deepEqual(sent, { started: 1, commands: [], failed: 1 });
      });
    }

    test('the next activity does not start, and the task sends the outcomes it has', async () => {
      const { renewals: _, ...sent } = await cancelledAfter('next', 1, twice, async (_signal, value) => {
        await new Promise((resolve) => setTimeout(resolve, 1_100));
        return value;
      });
      assert.deepEqual(sent, { started: 1, commands: ['record_local_activity completed'], failed: 0 });
    });

    test('one that starts within a second of the last renewal still runs, and its outcome is sent', async () => {
      const { renewals, ...sent } = await cancelledAfter('soon', 1, twice, async (_signal, value) => value);
      assert.deepEqual(sent, { started: 2, commands: ['record_local_activity completed', 'record_local_activity completed', 'complete_workflow'], failed: 0 });
      assert.equal(renewals, 1);
    });

    test('the next activity does not start after a checkpoint, however short the time since the last renewal', async () => {
      const server = new FakeServer();
      const ran: string[] = [];
      let cancelled = false;
      server.handlers.set('/heartbeat', (_body, path) =>
        path.startsWith('/worker/workflow-tasks/')
          ? {
              status: 200,
              body: { renewed: true, lease_expires_at: new Date(Date.now() + 60_000).toISOString(), ...(cancelled ? { cancellation_request: { request_id: 'cancel-1' } } : {}) },
            }
          : undefined,
      );
      server.handlers.set('/cancellation-scopes/checkpoint', (body) => {
        cancelled = true;
        return { status: 200, body: { checkpointed: true, next_sequence: Number(body['start_sequence']) + commandsOf(body).length } };
      });
      const definition = defineWorkflow('test.local.checkpoint', async (ctx) => {
        for (const name of ['a', 'b', 'c']) {
          await ctx.localActivity(charge, name);
        }
      });
      const implementation = implementActivity(charge, async (_ctx, name) => {
        ran.push(name);
        return name.repeat(1_500_000);
      });
      server.workflowTasks.push(startTask('r7c', 'test.local.checkpoint'));
      await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
        await server.until('/fail'); // nothing is left to record, so the worker gives the task back
      });
      assert.equal(server.calls('/cancellation-scopes/checkpoint').length, 1);
      assert.deepEqual(ran, ['a', 'b']);
      assert.equal(server.calls('/complete').length, 0);
    });

    test('an activity that stops leaves the outcomes before it', async () => {
      const { renewals: _, ...sent } = await cancelledAfter('second', 2, twice, (signal, value) => (value === 'a' ? Promise.resolve(value) : stopped(signal, () => signal.reason)));
      assert.deepEqual(sent, { started: 2, commands: ['record_local_activity completed'], failed: 0 });
    });

    test('side effects before the activity are sent too', async () => {
      const body = async (ctx: WorkflowContext): Promise<unknown> => {
        await ctx.sideEffect(() => 1);
        return ctx.localActivity(charge, 'a');
      };
      const { renewals: _, ...sent } = await cancelledAfter('side-effect', 0, body, async (_signal, value) => value);
      assert.deepEqual(sent, { started: 0, commands: ['record_side_effect'], failed: 0 });
    });

    test('an activity in a shield goes on, and so do the renewals of its lease', async () => {
      const { renewals, ...sent } = await cancelledAfter('shielded', 1, (ctx) => ctx.cancellationShield(() => ctx.localActivity(charge, 'a')), async (signal, value) => {
        await new Promise((resolve) => setTimeout(resolve, 3_500));
        assert.equal(signal.aborted, false);
        return value;
      });
      assert.deepEqual(sent, { started: 1, commands: ['record_local_activity completed'], failed: 0 });
      // One before the start, and one each second.
      assert.ok(renewals >= 4, `${renewals} renewals`);
    });

    test('there is no further attempt', async () => {
      const body = (ctx: WorkflowContext) => ctx.localActivity(withActivityOptions(charge, { retryPolicy: { maxAttempts: 5, backoffSeconds: [60] } }), 'a');
      const { renewals: _, ...sent } = await cancelledAfter('retry', 1, body, () => Promise.reject(new Error('busy')));
      assert.deepEqual(sent, { started: 1, commands: [], failed: 1 });
    });
  });

  test('shutdown gives a running local attempt the grace period, then stops it and reports nothing', async () => {
    const server = new FakeServer();
    let reason: unknown;
    let started = false;
    const definition = defineWorkflow('test.local.shutdown', async (ctx) => ctx.localActivity(charge, 'x'));
    const implementation = implementActivity(charge, (ctx, _name) =>
      new Promise<string>((_resolve, reject) => {
        started = true;
        ctx.signal.addEventListener('abort', () => {
          reason = ctx.signal.reason;
          reject(new Error('stopped'));
        });
      }),
    );
    server.workflowTasks.push(startTask('r9', 'test.local.shutdown'));
    const subject = worker(server, { workflows: [definition], activities: [implementation], activityShutdownGraceMs: 50 });
    const controller = new AbortController();
    const done = subject.run({ signal: controller.signal });
    await server.until('/worker/workflow-tasks/wt-r9-1/heartbeat');
    while (!started) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    controller.abort();
    await done;
    assert.ok(reason instanceof ActivityStopped && reason.reason === 'worker_shutdown');
    assert.equal(server.calls('/complete').length, 0);
    assert.equal(server.calls('/fail').length, 0);
  });

  test('no attempt starts once the grace period is over', async () => {
    const server = new FakeServer();
    let started = false;
    const definition = defineWorkflow('test.local.late', async (ctx) => ctx.localActivity(charge, 'x'));
    const implementation = implementActivity(charge, async () => {
      started = true;
      return 'x';
    });
    const controller = new AbortController();
    const answerLate: typeof server.fetch = async (input, init) => {
      const response = await server.fetch(input, init);
      if (input.endsWith('/wt-r10-1/heartbeat')) {
        controller.abort();
        await new Promise((resolve) => setTimeout(resolve, 100)); // longer than the grace period
      }
      return response;
    };
    server.workflowTasks.push(startTask('r10', 'test.local.late'));
    await worker(server, { workflows: [definition], activities: [implementation], activityShutdownGraceMs: 20, fetch: answerLate }).run({ signal: controller.signal });
    assert.equal(started, false);
    assert.equal(server.calls('/complete').length, 0);
  });
});
