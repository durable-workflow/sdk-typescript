// A worker is told to stop while it runs a task, and the Server has just
// given one of its open polls another one (sdk-typescript#240).

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineQuery, defineUpdate, defineWorkflow, encodeArguments, implementActivity, Worker, type WorkerOptions } from '../../src/index.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

const long = defineActivity<[], string>('test.long');
const quick = defineActivity<[], string>('test.quick');
const state = defineQuery<[], string>('state');
const change = defineUpdate<[], string>('change');
const flow = defineWorkflow(
  'test.flow',
  async (ctx) => {
    ctx.setQueryHandler(state, () => 'open');
    ctx.setUpdateHandler(change, () => 'changed', { validator: () => undefined });
    return await ctx.activity(quick);
  },
  { queries: [state], updates: [change], updateValidators: [change] },
);
const run = { workflow_id: 'wf-1', run_id: 'one', workflow_type: 'test.flow', lease_owner: 'worker-1', workflow_arguments: encodeArguments([]), history_events: [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }] };

const POLLS = ['/worker/workflow-tasks/poll', '/worker/query-tasks/poll', '/worker/update-validation-tasks/poll', '/worker/activity-tasks/poll'];

interface Stopping {
  server: FakeServer;
  stop: () => void;
  /** Ends the activity that runs when the worker is told to stop. */
  finish: () => void;
  done: Promise<void>;
  starts: { quick: number; long: AbortSignal[] };
}

/** A worker whose polls all stay open, with one activity that runs, unless `idle`. */
async function working(options: Partial<WorkerOptions> & { idle?: boolean } = {}): Promise<Stopping> {
  const { idle = false, ...rest } = options;
  const server = new FakeServer();
  server.pollMs = 20_000;
  let finish: () => void = () => undefined;
  const finished = new Promise<string>((resolve) => {
    finish = () => resolve('done');
  });
  const starts: Stopping['starts'] = { quick: 0, long: [] };
  if (!idle) {
    server.activityTasks.push(activityTask({ id: 'long', type: 'test.long', arguments: encodeArguments([]) }));
  }
  const worker = new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'q',
    workerId: 'worker-1',
    fetch: server.fetch,
    workflows: [flow],
    activities: [
      implementActivity(long, async (context) => {
        starts.long.push(context.signal);
        return await finished;
      }),
      implementActivity(quick, async () => {
        starts.quick++;
        return 'done';
      }),
    ],
    logger: {},
    ...rest,
  });
  const controller = new AbortController();
  const done = worker.run({ signal: controller.signal });
  for (const poll of POLLS) {
    await server.until(poll, poll.includes('activity') && !idle ? 2 : 1);
  }
  return { server, stop: () => controller.abort(), finish, done, starts };
}

const polls = (server: FakeServer): number => POLLS.reduce((sum, poll) => sum + server.calls(poll).length, 0);
const signedOff = (server: FakeServer): boolean => server.calls('/deregister').length > 0;

describe('A worker that stops while it runs an activity', () => {
  test('reports that it is alive and takes no new work until the activity has ended, and then signs off', async () => {
    const { server, stop, finish, done } = await working();
    stop();
    const before = server.calls('/worker/heartbeat').length;
    const after = (await server.until('/worker/heartbeat', before + 2, 5_000)).slice(before);
    for (const { body } of after) {
      assert.deepEqual(body['task_slots'], { workflow_available: 0, activity_available: 0, session_available: 0 });
      assert.equal(body['available_worker_session_slots'], 0);
    }
    assert.equal(signedOff(server), false);
    finish();
    await done;
    const sent = server.calls('/worker/heartbeat').length;
    assert.equal(signedOff(server), true);
    await new Promise((resolve) => setTimeout(resolve, 1_200));
    assert.equal(server.calls('/worker/heartbeat').length, sent, 'and nothing after it');
  });

  test('does not register again when the Server no longer knows it', async () => {
    const { server, stop, finish, done } = await working();
    stop();
    server.handlers.set('/worker/heartbeat', () => ({ status: 404, body: { reason: 'worker_not_registered' } }));
    await server.until('/worker/heartbeat', server.calls('/worker/heartbeat').length + 1, 5_000);
    finish();
    await done;
    assert.equal(server.calls('/worker/register').length, 1);
    assert.equal(server.calls('/at-long/complete').length, 1);
  });

  const tasks: Array<[name: string, give: (server: FakeServer) => void, answer: string]> = [
    ['a workflow task', (server) => server.workflowTasks.push(workflowTask({ run: 'one', type: 'test.flow', events: [['WorkflowStarted', {}]] })), '/wt-one-1/complete'],
    ['a query', (server) => server.queryTasks.push({ ...run, query_task_id: 'qt-1', query_task_attempt: 1, query_name: 'state', query_arguments: encodeArguments([]) }), '/qt-1/complete'],
    [
      "an update's check",
      (server) => server.validationTasks.push({ ...run, task_kind: 'update_validation', update_validation_task_id: 'v-1', update_id: 'v-1', update_validation_attempt: 1, update_name: 'change', update_arguments: encodeArguments([]) }),
      '/v-1/approve',
    ],
    ['an activity', (server) => server.activityTasks.push(activityTask({ id: 'quick', type: 'test.quick', arguments: encodeArguments([]) })), '/at-quick/complete'],
  ];
  for (const [name, give, answer] of tasks) {
    test(`does ${name} that is on its way, and starts no new poll`, async () => {
      const { server, stop, finish, done } = await working();
      const before = polls(server);
      stop();
      await new Promise((resolve) => setTimeout(resolve, 20));
      give(server);
      server.wake();
      await server.until(answer, 1, 1000);
      assert.equal(signedOff(server), false, 'the first activity still runs');
      finish();
      await done;
      assert.equal(polls(server), before);
      assert.equal(server.calls('/at-long/complete').length, 1);
      assert.equal(signedOff(server), true);
    });
  }

  test('gives back an activity that the Server only reserved', async () => {
    const { server, stop, finish, done, starts } = await working();
    stop();
    server.activityTasks.push({ ...activityTask({ id: 'quick', type: 'test.quick', arguments: encodeArguments([]) }), admission_required: true, lease_expires_at: new Date(Date.now() + 60_000).toISOString() });
    server.wake();
    await server.until('/at-quick/release', 1, 1000);
    assert.equal(signedOff(server), false);
    finish();
    await done;
    assert.equal(starts.quick, 0);
    assert.equal(server.calls('/at-quick/admit').length, 0);
  });

  test('closes its polls and signs off as soon as the activity has ended', async () => {
    const { server, stop, finish, done } = await working();
    stop();
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(signedOff(server), false);
    const ended = performance.now();
    finish();
    await done;
    assert.ok(performance.now() - ended < 1000, 'it waits for no poll');
    const paths = server.received.map(({ path }) => path);
    assert.ok(paths.indexOf('/worker/activity-tasks/at-long/complete') < paths.findIndex((path) => path.endsWith('/deregister')));
  });

  test('stops an activity that came late at the end of the same grace period', async () => {
    const { server, stop, finish, done, starts } = await working({ activityShutdownGraceMs: 150 });
    stop();
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.deepEqual(starts.long.map(({ aborted }) => aborted), [true]);
    server.activityTasks.push(activityTask({ id: 'late', type: 'test.long', arguments: encodeArguments([]) }));
    server.wake();
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.deepEqual(starts.long.map(({ aborted }) => aborted), [true, true]);
    finish();
    await done;
  });
});

test('An idle worker closes its polls and signs off at once', async () => {
  const { server, stop, done } = await working({ idle: true });
  const before = polls(server);
  const stopped = performance.now();
  stop();
  await done;
  assert.ok(performance.now() - stopped < 1000);
  assert.equal(polls(server), before);
  assert.equal(signedOff(server), true);
});
