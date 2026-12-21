// Heartbeat resume and the capabilities the worker reads from the cluster
// info before it registers: `activity_heartbeat_resume`, declared when the
// Server advertises it, and the checkpoint each retry's claim carries; and
// the top-level `child_workflow_retry_policy`, which the engine needs to
// send a child's retry policy.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ActivityHeartbeatCheckpoint,
  ActivityHeartbeatResumeUnavailable,
  type ActivityContext,
  defineActivity,
  defineWorkflow,
  encodeArguments,
  fromEnvelope,
  implementActivity,
  Worker,
  type WorkerOptions,
} from '../../src/index.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

const resume = defineActivity<[], string>('test.resume');

function clusterInfo(server: FakeServer, info: Record<string, unknown>): void {
  server.handlers.set('/cluster/info', () => ({ status: 200, body: info }));
}

const advertised = { worker_protocol: { version: '1.20', server_capabilities: { activity_heartbeat_resume: { supported: true, version: 1 } } } };

/** What the activity saw of its checkpoint, by task id. */
function observing(seen: Map<string, unknown>) {
  return implementActivity(resume, (ctx: ActivityContext) => {
    try {
      const checkpoint = ctx.lastHeartbeatCheckpoint();
      if (checkpoint === null) {
        seen.set(ctx.info.taskId, null);
      } else {
        const details = checkpoint.details() as Record<string, unknown>;
        details['mutated'] = true;
        seen.set(ctx.info.taskId, { details: checkpoint.details(), acknowledgedAt: checkpoint.acknowledgedAt, version: checkpoint.contractVersion, instance: checkpoint instanceof ActivityHeartbeatCheckpoint });
      }
    } catch (error) {
      seen.set(ctx.info.taskId, error instanceof ActivityHeartbeatResumeUnavailable ? 'unavailable' : String(error));
    }
    return 'ok';
  });
}

function worker(server: FakeServer, options: Partial<WorkerOptions> = {}): Worker {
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

function claim(id: string, fields: Record<string, unknown>): Record<string, unknown> {
  return { ...activityTask({ id, type: resume.name, arguments: encodeArguments([]) }), namespace: 'default', task_queue: 'q', ...fields };
}

describe('activity heartbeat resume', () => {
  test('the worker declares activity_heartbeat_resume only when the Server advertises it and the worker runs activities', async () => {
    const cases: Array<[Record<string, unknown>, Partial<WorkerOptions>, boolean]> = [
      [advertised, { activities: [observing(new Map())] }, true],
      [{ worker_protocol: { server_capabilities: { activity_heartbeat_resume: { supported: true, version: 2 } } } }, { activities: [observing(new Map())] }, false],
      [{}, { activities: [observing(new Map())] }, false],
      [advertised, { workflows: [defineWorkflow('test.only', async () => 'ok')] }, false],
    ];
    for (const [info, options, declared] of cases) {
      const server = new FakeServer();
      clusterInfo(server, info);
      await running(worker(server, options), async () => {
        const [registration] = await server.until('/worker/register');
        assert.equal((registration?.body['capabilities'] as string[]).includes('activity_heartbeat_resume'), declared, JSON.stringify(info));
      });
    }
  });

  test("a retry reads the checkpoint its claim carries; a first attempt reads null", async () => {
    const seen = new Map<string, unknown>();
    const server = new FakeServer();
    clusterInfo(server, advertised);
    server.activityTasks.push(
      claim('first', { attempt_number: 1, last_heartbeat_details: null, last_heartbeat_at: null }),
      claim('retry', { attempt_number: 2, last_heartbeat_details: { row: 3, cursor: 'c-3' }, last_heartbeat_at: '2026-12-20T10:00:00.123456Z' }),
      claim('older', { attempt_number: 2 }),
    );
    await running(worker(server, { activities: [observing(seen)] }), async () => {
      await server.until('/activity-tasks/at-first/complete');
      await server.until('/activity-tasks/at-retry/complete');
      const [older] = await server.until('/activity-tasks/at-older/complete');
      assert.equal(fromEnvelope(older?.body['result']), 'ok');
    });
    assert.equal(seen.get('at-first'), null);
    // Each read is a fresh copy, so a change to one does not reach the next.
    assert.deepEqual(seen.get('at-retry'), { details: { row: 3, cursor: 'c-3' }, acknowledgedAt: '2026-12-20T10:00:00.123456Z', version: 1, instance: true });
    // A claim without the fields carries no checkpoint information.
    assert.equal(seen.get('at-older'), 'unavailable');
  });

  test('without the declaration the claim is not read', async () => {
    const seen = new Map<string, unknown>();
    const server = new FakeServer();
    server.activityTasks.push(claim('r', { attempt_number: 2, last_heartbeat_details: { row: 1 }, last_heartbeat_at: '2026-12-20T10:00:00Z' }));
    await running(worker(server, { activities: [observing(seen)] }), async () => {
      await server.until('/activity-tasks/at-r/complete');
    });
    assert.equal(seen.get('at-r'), 'unavailable');
  });

  test('an inconsistent checkpoint refuses the attempt before it runs, and reports nothing', async () => {
    const seen = new Map<string, unknown>();
    const errors: string[] = [];
    const server = new FakeServer();
    clusterInfo(server, advertised);
    server.activityTasks.push(
      claim('first-with-details', { attempt_number: 1, last_heartbeat_details: { row: 1 }, last_heartbeat_at: '2026-12-20T10:00:00Z' }),
      claim('one-field', { attempt_number: 2, last_heartbeat_details: { row: 1 } }),
      claim('bad-time', { attempt_number: 2, last_heartbeat_details: { row: 1 }, last_heartbeat_at: 'yesterday' }),
      claim('scalar', { attempt_number: 2, last_heartbeat_details: 7, last_heartbeat_at: '2026-12-20T10:00:00Z' }),
      claim('half-null', { attempt_number: 2, last_heartbeat_details: null, last_heartbeat_at: '2026-12-20T10:00:00Z' }),
      claim('other-namespace', { attempt_number: 2, namespace: 'billing', last_heartbeat_details: null, last_heartbeat_at: null }),
      claim('other-queue', { attempt_number: 2, task_queue: 'elsewhere', last_heartbeat_details: null, last_heartbeat_at: null }),
      claim('fine', { attempt_number: 2, last_heartbeat_details: null, last_heartbeat_at: null }),
    );
    const logger = { error: (message: string) => errors.push(message) };
    await running(worker(server, { activities: [observing(seen)], logger }), async () => {
      await server.until('/activity-tasks/at-fine/complete');
    });
    assert.deepEqual([...seen.keys()], ['at-fine']);
    assert.equal(errors.length, 7);
    assert.ok(errors.every((message) => message === 'activity claim has an inconsistent heartbeat checkpoint; the attempt is not run'));
    assert.deepEqual(
      server.received.filter((call) => /\/activity-tasks\/at-(?!fine)/.test(call.path)).map((call) => call.path),
      [],
    );
  });
});

describe('child_workflow_retry_policy from the cluster info', () => {
  const child = defineWorkflow('test.retried-child', async () => 'ok');
  const parent = defineWorkflow('test.retrying-parent', async (ctx) => ctx.child(child, { retryPolicy: { maxAttempts: 2 } }));

  test('a child retry policy is sent when the cluster info advertises it', async () => {
    const server = new FakeServer();
    clusterInfo(server, { capabilities: { child_workflow_retry_policy: true } });
    server.workflowTasks.push(workflowTask({ run: 'r1', type: parent.name, arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }));
    await running(worker(server, { workflows: [parent, child] }), async () => {
      const [completion] = await server.until('/complete');
      const [command] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(command?.['type'], 'start_child_workflow');
      assert.deepEqual(command?.['retry_policy'], { max_attempts: 2 });
    });
  });

  test('and refused before anything is sent when it does not, or the cluster info cannot be read', async () => {
    for (const answer of [{ status: 200, body: { capabilities: { child_workflow_retry_policy: false } } }, { status: 404, body: { reason: 'not_found' } }]) {
      const server = new FakeServer();
      server.handlers.set('/cluster/info', () => answer);
      server.workflowTasks.push(workflowTask({ run: 'r2', type: parent.name, arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }));
      await running(worker(server, { workflows: [parent, child] }), async () => {
        const [failure] = await server.until('/fail');
        assert.equal((failure?.body['failure'] as Record<string, unknown>)['type'], 'WorkflowRefusal:unsupported_capability');
      });
    }
  });
});
