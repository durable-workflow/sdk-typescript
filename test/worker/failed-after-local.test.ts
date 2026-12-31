// A task that fails after a local activity has run has the Server record the
// activity first. Otherwise each new try would run it again.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, encodeArguments, implementActivity, Worker, type WorkflowContext } from '../../src/index.ts';
import { ExternalStorage } from '../transport/external-storage.ts';
import { FakeServer, workflowTask } from './fake-server.ts';

const charge = defineActivity<[], string>('test.charge');
const send = defineActivity<[unknown], void>('test.send');
const undeclared = defineSignal<[]>('test.undeclared');

const cases: Record<string, { reason: string; run: (ctx: WorkflowContext) => unknown }> = {
  'a wait for a signal that the workflow does not declare': { reason: 'undeclared_signal', run: (ctx) => ctx.waitForSignal(undeclared) },
  'a step that nothing awaits': { reason: 'step_never_awaited', run: (ctx) => void ctx.sleep(600) },
  'an argument that no payload can hold': { reason: 'payload_encode_failed', run: (ctx) => ctx.activity(send, () => 1) },
  'an argument that is too large for the Server': { reason: 'payload_encode_failed', run: (ctx) => ctx.activity(send, 'x'.repeat(2_000_000)) },
  'a stream item that no payload can hold, whose error the workflow catches': {
    reason: 'payload_encode_failed',
    run: (ctx) => {
      try {
        ctx.appendWorkflowStream('output', [{ payload: () => 1 }]);
      } catch {
        // The step must not get lost.
      }
    },
  },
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
});

/**
 * Hands out a task for each of `runs`, the next one when the last has failed,
 * and then waits with `until`. Returns how often the activity ran.
 */
async function charges(run: (ctx: WorkflowContext) => Promise<unknown>, { runs, until, storage, result = 'charged' }: { runs: readonly string[]; until: (server: FakeServer) => Promise<unknown>; storage?: ExternalStorage; result?: string }): Promise<number> {
  let charged = 0;
  const flow = defineWorkflow('test.flow', run);
  const server = new FakeServer();
  server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
  server.handlers.set('/cancellation-scopes/checkpoint', () => ({ status: 200, body: { checkpointed: true, next_sequence: 2 } }));
  const activities = [
    implementActivity(charge, async () => {
      charged += 1;
      return result;
    }),
  ];
  const fetch = storage?.wrap(server.fetch) ?? server.fetch;
  const controller = new AbortController();
  const done = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', fetch, logger: {}, workflows: [flow], activities }).run({ signal: controller.signal });
  try {
    for (const [index, id] of runs.entries()) {
      server.workflowTasks.push({
        ...workflowTask({ run: id, type: 'test.flow', arguments: encodeArguments([]), events: [['WorkflowStarted', {}]], attempt: index + 1 }),
        lease_expires_at: new Date(Date.now() + 60_000).toISOString(),
      });
      if (index < runs.length - 1) {
        await server.until('/fail', index + 1, 6_000);
      }
    }
    await until(server);
    return charged;
  } finally {
    controller.abort();
    await done;
  }
}

test('A local activity does not run if a step before it can not be sent', async () => {
  const run = async (ctx: WorkflowContext): Promise<void> => {
    const unsendable = ctx.activity(send, () => 1);
    await ctx.localActivity(charge);
    await unsendable;
  };
  const failed = async (server: FakeServer): Promise<void> => {
    const [failure] = await server.until('/fail', 3, 6_000);
    assert.equal((failure?.body['failure'] as Record<string, unknown>)['reason'], 'payload_encode_failed');
  };
  assert.equal(await charges(run, { runs: ['r1', 'r1', 'r1'], until: failed }), 0);
});

test('A local activity runs once if the external storage refuses the value of a step before it for a while', async () => {
  const storage = new ExternalStorage();
  storage.maxPayloadBytes = 5000;
  storage.uploadRefusals = Array.from({ length: 2 }, () => ({ status: 409, body: { reason: 'external_payload_storage_disabled', retryable: false } }));
  const run = async (ctx: WorkflowContext): Promise<string> => {
    await ctx.sideEffect(() => 'y'.repeat(5000));
    return ctx.localActivity(charge);
  };
  const completed = async (server: FakeServer): Promise<void> => {
    const [completion] = await server.until('/complete', 1, 6_000);
    assert.deepEqual((completion?.body['commands'] as Array<Record<string, unknown>>).map(({ type }) => type), ['record_local_activity', 'complete_workflow']);
    assert.deepEqual((server.calls('/cancellation-scopes/checkpoint')[0]?.body['commands'] as Array<Record<string, unknown>>).map(({ type }) => type), ['record_side_effect']);
  };
  assert.equal(await charges(run, { runs: ['r1', 'r1', 'r1'], until: completed, storage }), 1);
});

describe('While the external storage is away, a value over its threshold goes inline', () => {
  const text = 'y'.repeat(5000);
  const runs: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
    'in a step before a local activity': async (ctx) => {
      await ctx.sideEffect(() => text);
      await ctx.localActivity(charge);
    },
    'as its result': (ctx) => ctx.localActivity(charge),
    'in a step after it': async (ctx) => {
      await ctx.localActivity(charge);
      await ctx.activity(send, text);
    },
    "as the workflow's result": async (ctx) => {
      await ctx.localActivity(charge);
      return text;
    },
  };
  for (const [name, run] of Object.entries(runs)) {
    test(name, async () => {
      const storage = new ExternalStorage();
      storage.uploadRefusals = Array.from({ length: 10 }, () => ({ status: 503, body: { reason: 'external_payload_storage_unavailable', retryable: true } }));
      const until = async (server: FakeServer): Promise<void> => {
        const [completion] = await server.until('/complete', 1, 6_000);
        assert.ok(JSON.stringify(completion?.body['commands']).length > 6_000);
        assert.equal(server.calls('/fail').length, 0);
      };
      assert.equal(await charges(run, { runs: ['r1'], until, storage, result: name === 'as its result' ? text : 'charged' }), 1);
      assert.equal(storage.uploads.length, 1);
    });
  }
});

describe('The worker keeps the outcome of a local activity', () => {
  test('only until the Server has recorded it', async () => {
    const run = async (ctx: WorkflowContext): Promise<void> => {
      await ctx.localActivity(charge);
      await ctx.waitForSignal(undeclared);
    };
    // The second task's history doesn't have the record, so the activity runs again.
    assert.equal(await charges(run, { runs: ['r1', 'r1'], until: (server) => server.until('/fail', 2, 6_000) }), 2);
  });

  test('for the last 100 runs', async () => {
    const storage = new ExternalStorage();
    storage.maxPayloadBytes = 5000;
    storage.uploadRefusals = Array.from({ length: 1_000 }, () => ({ status: 409, body: { reason: 'external_payload_storage_disabled', retryable: false } }));
    const run = (ctx: WorkflowContext): Promise<string> => ctx.localActivity(charge);
    const others = Array.from({ length: 99 }, (_, index) => `other-${index}`);
    const count = (runs: readonly string[]): Promise<number> => charges(run, { runs, until: (server) => server.until('/fail', runs.length, 6_000), storage, result: 'y'.repeat(5000) });
    assert.equal(await count(['r1', ...others, 'r1']), 100);
    assert.equal(await count(['r1', ...others, 'one more', 'r1']), 102);
  });
});

for (const { name, refused, answer, steps, requests } of [
  {
    name: 'a refused checkpoint, which is not sent again',
    refused: '/cancellation-scopes/checkpoint',
    answer: { status: 422, body: { reason: 'validation_failed' } },
    steps: (ctx: WorkflowContext) => ctx.cancellationScope((scope) => scope.sleep(1)),
    requests: ['checkpoint', 'fail'],
  },
  {
    name: 'a refused completion',
    refused: '/complete',
    answer: { status: 409, body: { reason: 'completion_budget_exceeded' } },
    steps: (ctx: WorkflowContext) => ctx.sleep(1),
    requests: ['complete', 'fail'],
  },
  {
    name: 'a completion that was too large to be read, so its local activity is recorded',
    refused: '/complete',
    answer: { status: 413, body: { reason: 'payload_too_large' } },
    steps: (ctx: WorkflowContext) => ctx.sleep(1),
    requests: ['complete', 'checkpoint', 'fail'],
  },
]) {
  test(`After ${name}, the worker reports the task once and does not mind if the Server has taken it back`, async () => {
    const flow = defineWorkflow('test.flow', async (ctx) => {
      await ctx.localActivity(charge);
      await steps(ctx);
    });
    const server = new FakeServer();
    server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
    server.handlers.set('/cancellation-scopes/checkpoint', () => ({ status: 200, body: { checkpointed: true, next_sequence: 2 } }));
    server.handlers.set(refused, () => answer);
    server.handlers.set('/fail', () => ({ status: 409, body: { reason: 'workflow_task_attempt_mismatch' } }));
    server.workflowTasks.push({
      ...workflowTask({ run: 'r1', type: 'test.flow', arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }),
      lease_expires_at: new Date(Date.now() + 60_000).toISOString(),
    });
    const logged: string[] = [];
    const keep = (message: string): void => void logged.push(message);
    const controller = new AbortController();
    const done = new Worker({
      endpoint: 'http://server',
      token: 'secret',
      taskQueue: 'q',
      fetch: server.fetch,
      logger: { warn: keep, error: keep },
      workflows: [flow],
      activities: [implementActivity(charge, async () => 'charged')],
    }).run({ signal: controller.signal });
    try {
      await server.until('/fail', 1, 6_000);
      await new Promise((resolve) => setTimeout(resolve, 50));
    } finally {
      controller.abort();
      await done;
    }
    const paths = server.received.map(({ path }) => path).filter((path) => /\/(checkpoint|complete|fail)$/.test(path));
    assert.deepEqual(paths.map((path) => path.split('/').at(-1)), requests);
    assert.deepEqual(logged, ['workflow task failed']);
  });
}
