// A task that fails after a local activity has run has the Server record the
// activity first. Otherwise each new try would run it again.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, encodeArguments, implementActivity, Worker, type WorkflowContext } from '../../src/index.ts';
import { FakeServer, workflowTask } from './fake-server.ts';

const charge = defineActivity<[], string>('test.charge');
const send = defineActivity<[unknown], void>('test.send');
const undeclared = defineSignal<[]>('test.undeclared');

const cases: Record<string, { reason: string; run: (ctx: WorkflowContext) => unknown }> = {
  'a wait for a signal that the workflow does not declare': { reason: 'undeclared_signal', run: (ctx) => ctx.waitForSignal(undeclared) },
  'a step that nothing awaits': { reason: 'step_never_awaited', run: (ctx) => void ctx.sleep(600) },
  'an argument that no payload can hold': { reason: 'unsupported_value_type', run: (ctx) => ctx.activity(send, () => 1) },
  'a rejected promise left behind': {
    reason: 'unhandled_rejection',
    run: (ctx) => {
      void Promise.reject(new Error('left behind'));
      return ctx.sleep(600);
    },
  },
};

describe('A local activity is recorded before its task fails', () => {
  for (const [name, { reason, run }] of Object.entries(cases)) {
    for (const answer of ['recorded', 'refused'] as const) {
      test(`because of ${name}${answer === 'refused' ? ', and the task still fails if the Server refuses the record' : ''}`, async () => {
        const flow = defineWorkflow('test.flow', async (ctx) => {
          await ctx.localActivity(charge);
          await run(ctx);
        });
        const server = new FakeServer();
        server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
        server.handlers.set('/cancellation-scopes/checkpoint', () =>
          answer === 'recorded' ? { status: 200, body: { checkpointed: true, next_sequence: 2 } } : { status: 409, body: { reason: 'run_deadline_expired' } },
        );
        server.workflowTasks.push({
          ...workflowTask({ run: 'r1', type: 'test.flow', arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }),
          lease_expires_at: new Date(Date.now() + 60_000).toISOString(),
        });
        // The test runner listens for unhandled rejections and would fail the test.
        const listeners = process.listeners('unhandledRejection');
        process.removeAllListeners('unhandledRejection');
        const controller = new AbortController();
        const done = new Worker({
          endpoint: 'http://server',
          token: 'secret',
          taskQueue: 'q',
          fetch: server.fetch,
          logger: {},
          workflows: [flow],
          activities: [implementActivity(charge, async () => 'charged')],
        }).run({ signal: controller.signal });
        try {
          await server.until('/fail', 1, 6_000);
        } finally {
          controller.abort();
          await done;
          for (const listener of listeners) {
            process.on('unhandledRejection', listener);
          }
        }
        const paths = server.received.map(({ path }) => path).filter((path) => /\/(checkpoint|complete|fail)$/.test(path));
        assert.deepEqual(paths.map((path) => path.split('/').at(-1)), ['checkpoint', 'fail']);
        const [checkpoint] = server.calls('/cancellation-scopes/checkpoint');
        assert.equal(checkpoint?.body['start_sequence'], 1);
        assert.deepEqual((checkpoint?.body['commands'] as Array<Record<string, unknown>>).map((command) => [command['type'], command['outcome']]), [['record_local_activity', 'completed']]);
        assert.equal((server.calls('/fail')[0]?.body['failure'] as Record<string, unknown>)['reason'], reason);
      });
    }
  }

  test('or stays with the worker if a step before it can not be sent, so the next try does not run it again', async () => {
    let charged = 0;
    const flow = defineWorkflow('test.flow', async (ctx) => {
      const unsendable = ctx.activity(send, () => 1);
      await ctx.localActivity(charge);
      await unsendable;
    });
    const server = new FakeServer();
    server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
    const controller = new AbortController();
    const activities = [implementActivity(charge, async () => `charged ${(charged += 1)}`)];
    const done = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', fetch: server.fetch, logger: {}, workflows: [flow], activities }).run({ signal: controller.signal });
    try {
      for (const attempt of [1, 2, 3]) {
        server.workflowTasks.push({
          ...workflowTask({ run: 'r1', type: 'test.flow', arguments: encodeArguments([]), events: [['WorkflowStarted', {}]], attempt }),
          lease_expires_at: new Date(Date.now() + 60_000).toISOString(),
        });
        await server.until('/fail', attempt, 6_000);
      }
    } finally {
      controller.abort();
      await done;
    }
    assert.equal(charged, 1);
  });
});
