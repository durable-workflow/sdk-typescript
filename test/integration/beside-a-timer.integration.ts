// Local activities while an older timer is still open. The Server hands out no
// other task until the timer fires, so everything has to be recorded in this one.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity, type WorkflowContext } from '../../src/index.ts';
import { client, eventually, failedTasks, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[], string>('it.beside.step');
const make = defineActivity<[size: number], string>('it.beside.make');
let ran = 0;
const activities = [
  implementActivity(step, async () => 'done'),
  implementActivity(make, async (_ctx, size) => {
    ran++;
    return 'x'.repeat(size);
  }),
];

/** Leaves a timer of 600 seconds open. */
const leaveTimer = async (ctx: WorkflowContext): Promise<void> => {
  assert.equal((await ctx.race({ step: ctx.activity(step), late: ctx.sleep(600) })).key, 'step');
};
const results = defineWorkflow('it.beside.results', async (ctx) => {
  await leaveTimer(ctx);
  let sum = 0;
  for (let index = 0; index < 3; index++) {
    sum += (await ctx.localActivity(make, 1_500_000)).length;
  }
  return sum;
});
const unsendable = defineWorkflow('it.beside.unsendable', async (ctx) => {
  await leaveTimer(ctx);
  await ctx.localActivity(make, 10);
  await ctx.sideEffect(() => 'x'.repeat(3_000_000));
});

test('large results of local activities are recorded while an older timer is open', { skip, timeout: 60_000 }, async () => {
  const taskQueue = unique('beside');
  ran = 0;
  const handle = await client().start(results, { workflowId: taskQueue, taskQueue });
  await withWorker({ taskQueue, workflows: [results], activities }, async () => {
    assert.equal(await handle.result({ timeoutMs: 40_000 }), 4_500_000);
  });
  assert.equal(ran, 3);
});

test('a step that is too large fails the task while an older timer is open', { skip, timeout: 60_000 }, async () => {
  const taskQueue = unique('beside');
  ran = 0;
  const handle = await client().start(unsendable, { workflowId: taskQueue, taskQueue });
  const { failed, logger } = failedTasks();
  await withWorker({ taskQueue, workflows: [unsendable], activities, logger, stickyCacheSize: 0 }, () => eventually(async () => (failed.length > 1 ? true : undefined)));
  assert.match(failed[0] as string, /"reason":"payload_encode_failed"/);
  assert.match(failed[0] as string, /4000020 bytes is larger than the Server's limit of 2097152/);
  await handle.cancel();
  assert.equal(ran, 1);
});
