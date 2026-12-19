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
  withActivityOptions,
} from '../../src/index.ts';
import { FakeServer, workflowTask } from './fake-server.ts';

const charge = defineActivity<[string], string>('test.charge');

const LOCAL_CAPABILITY = { supported: true, version: 1, command_type: 'record_local_activity' };

function localServer(): FakeServer {
  const server = new FakeServer();
  server.capabilities = { ...server.capabilities, local_activities: LOCAL_CAPABILITY };
  return server;
}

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
    const server = localServer();
    const definition = defineWorkflow('test.local.noop', async () => null);
    await running(worker(server, { workflows: [definition] }), async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok((registration?.body['capabilities'] as string[]).includes('local_activities'));
      assert.deepEqual((registration?.body['capability_manifest'] as Record<string, unknown>)['local_activities'], { supported: true, minimum_protocol_version: '1.18' });
    });
  });

  test('an activity-only worker declares it unsupported', async () => {
    const server = localServer();
    await running(worker(server, { activities: [implementActivity(charge, async (_ctx, _name) => 'x')] }), async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok(!(registration?.body['capabilities'] as string[]).includes('local_activities'));
      assert.deepEqual((registration?.body['capability_manifest'] as Record<string, unknown>)['local_activities'], { supported: false, minimum_protocol_version: '1.18' });
    });
  });
});

describe('local activities in workflow tasks', () => {
  test('runs the attempt in the task, renews the lease and sends record_local_activity with the result', async () => {
    const server = localServer();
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
      assert.ok(renewals.length >= 2, 'the lease is renewed before the attempt and before the report');
      assert.equal(renewals[0]?.body['lease_owner'], 'worker-1');
      assert.equal(renewals[0]?.body['workflow_task_attempt'], 1);
      assert.equal(renewals[0]?.body['registration_token'], server.token);
    });
  });

  test('retries a failing attempt with the policy backoff and reports every attempt', async () => {
    const server = localServer();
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
    const server = localServer();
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

  test('an attempt past its start-to-close timeout is stopped and reported timed out', async () => {
    const server = localServer();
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

  test('an activity this worker does not register fails the workflow task, so a fixed deployment resumes the run', async () => {
    const server = localServer();
    const definition = defineWorkflow('test.local.missing', async (ctx) => ctx.localActivity(charge, 'x'));
    server.workflowTasks.push(startTask('r5', 'test.local.missing'));
    await running(worker(server, { workflows: [definition] }), async () => {
      const [failure] = await server.until('/fail');
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'WorkflowTaskFailure');
      assert.match(String(report['message']), /not registered on this worker/);
      assert.equal(server.calls('/complete').length, 0);
    });
  });

  test('a Server without the capability gets a refusal, and nothing runs', async () => {
    const server = new FakeServer();
    let calls = 0;
    const definition = defineWorkflow('test.local.nocap', async (ctx) => ctx.localActivity(charge, 'x'));
    server.workflowTasks.push(startTask('r6', 'test.local.nocap'));
    await running(worker(server, { workflows: [definition], activities: [implementActivity(charge, async (_ctx, _name) => String(++calls))] }), async () => {
      const [failure] = await server.until('/fail');
      assert.equal((failure?.body['failure'] as Record<string, unknown>)['type'], 'WorkflowRefusal:unsupported_capability');
      assert.equal(calls, 0);
    });
  });

  test('a refused lease renewal abandons the claim: nothing runs and nothing is reported', async () => {
    const server = localServer();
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

  test("a run cancellation that arrives during the attempt stops it and abandons the claim, as Go does", async () => {
    const server = localServer();
    let renewals = 0;
    let reason: unknown;
    server.handlers.set('/heartbeat', (_body, path) => {
      if (!path.startsWith('/worker/workflow-tasks/')) {
        return undefined;
      }
      renewals++;
      const body: Record<string, unknown> = { renewed: true, lease_expires_at: new Date(Date.now() + 60_000).toISOString() };
      if (renewals > 1) {
        body['cancellation_request'] = { request_id: 'cancel-1' };
      }
      return { status: 200, body };
    });
    const definition = defineWorkflow('test.local.cancelled', async (ctx) => ctx.localActivity(charge, 'x'));
    const implementation = implementActivity(charge, (ctx, _name) =>
      new Promise<string>((_resolve, reject) => {
        ctx.signal.addEventListener('abort', () => {
          reason = ctx.signal.reason;
          reject(new Error('stopped'));
        });
      }),
    );
    server.workflowTasks.push(startTask('r8', 'test.local.cancelled'));
    await running(worker(server, { workflows: [definition], activities: [implementation] }), async () => {
      await server.until('/worker/workflow-tasks/wt-r8-1/heartbeat', 2, 5000);
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.ok(reason instanceof ActivityStopped && reason.reason === 'lease_lost');
      assert.equal(server.calls('/complete').length, 0);
      assert.equal(server.calls('/fail').length, 0);
    });
  });

  test('shutdown gives a running local attempt the grace period, then stops it and reports nothing', async () => {
    const server = localServer();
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
});
