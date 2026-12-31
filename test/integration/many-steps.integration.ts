// More steps in one workflow task than the Server records at once: a completion
// or a checkpoint may write 5,000 events by default.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventually, failedTasks, skip, unique, withWorker } from './support.ts';

const count = defineActivity<[], string>('it.many.count');

test('a local activity does not run behind more steps than the Server records at once', { skip, timeout: 60_000 }, async () => {
  const taskQueue = unique('many');
  let steps = 5_100;
  let ran = 0;
  const flow = defineWorkflow('it.many.before', async (ctx) => {
    for (let index = 0; index < steps; index++) {
      await ctx.sideEffect(() => index);
    }
    return await ctx.localActivity(count);
  });
  const { failed, logger } = failedTasks();
  const options = { taskQueue, workflows: [flow], activities: [implementActivity(count, async () => String(++ran))], logger, stickyCacheSize: 0 };
  const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
  await withWorker(options, () => eventually(async () => (failed.length > 1 ? true : undefined)));
  assert.equal(ran, 0);
  assert.match(failed[0] as string, /history_transaction_limit_exceeded/);
  steps = 10;
  await withWorker(options, async () => {
    assert.equal(await handle.result({ timeoutMs: 20_000 }), '1');
  });
});

test('a local activity sends more heartbeats than the Server records at once', { skip, timeout: 60_000 }, async () => {
  const taskQueue = unique('many');
  let ran = 0;
  const flow = defineWorkflow('it.many.heartbeats', async (ctx) => await ctx.localActivity(count));
  const progress = implementActivity(count, async (ctx) => {
    ran++;
    for (let current = 1; current <= 5_100; current++) {
      await ctx.heartbeat({ current });
    }
    return 'done';
  });
  const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
  await withWorker({ taskQueue, workflows: [flow], activities: [progress] }, async () => {
    assert.equal(await handle.result({ timeoutMs: 30_000 }), 'done');
  });
  assert.equal(ran, 1);
});

test('a task runs more local activities than the Server records at once', { skip, timeout: 90_000 }, async () => {
  const taskQueue = unique('many');
  let ran = 0;
  const flow = defineWorkflow('it.many.local', async (ctx) => {
    for (let index = 0; index < 2_000; index++) {
      await ctx.localActivity(count);
    }
  });
  const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
  await withWorker({ taskQueue, workflows: [flow], activities: [implementActivity(count, async () => String(++ran))] }, async () => {
    await handle.result({ timeoutMs: 80_000 });
  });
  assert.equal(ran, 2_000);
});

for (const [name, times, bytes, says] of [
  ['many', 5_100, 1, /5000/],
  ['large', 17, 1_500_000, /33554432/],
] as const) {
  test(`too ${name} steps in one task fail the task, and corrected code goes on behind the local activity`, { skip, timeout: 60_000 }, async () => {
    const taskQueue = unique('many');
    let steps: number = times;
    let ran = 0;
    const flow = defineWorkflow('it.many.behind', async (ctx) => {
      const first = await ctx.localActivity(count);
      for (let index = 0; index < steps; index++) {
        await ctx.sideEffect(() => 'x'.repeat(bytes));
      }
      return first;
    });
    const { failed, logger } = failedTasks();
    const options = { taskQueue, workflows: [flow], activities: [implementActivity(count, async () => String(++ran))], logger, stickyCacheSize: 0 };
    const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
    await withWorker(options, () => eventually(async () => (failed.length > 1 ? true : undefined)));
    assert.match(failed.join(), says);
    steps = 10;
    await withWorker(options, async () => {
      assert.equal(await handle.result({ timeoutMs: 20_000 }), '1');
    });
    assert.equal(ran, 1);
  });
}
