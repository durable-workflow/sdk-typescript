// A race is decided while the worker is away, and its loser ends before a
// worker takes the task. The Server then records nothing for the loser's
// cancellation, and the run must go on.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { defineActivity, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventTypes, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const pause = defineActivity<[ms: number], number>('late-loser.pause', { startToCloseTimeout: 30 });
const activities = [
  implementActivity(pause, async (_ctx, ms) => {
    await new Promise((resolve) => setTimeout(resolve, ms));
    return ms;
  }),
];
const race = defineWorkflow('late-loser.race', async (ctx) => {
  const selection = ctx.race({ work: ctx.activity(pause, 1000), limit: ctx.sleep(3) });
  const winner = await selection;
  await selection.cancelLosers();
  await ctx.activity(pause, 10);
  await ctx.sleep(1);
  return winner.key;
});

describe('a loser that ends before the task that cancels it', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`the run goes on, sticky cache ${stickyCacheSize}`, { timeout: 90_000 }, async () => {
      const taskQueue = unique('late-loser');
      await withWorker({ taskQueue, activities }, async () => {
        const handle = await withWorker({ taskQueue, workflows: [race], stickyCacheSize }, async () => {
          await registered(taskQueue);
          const started = await client().start(race, { workflowId: taskQueue, taskQueue });
          await eventually(async () => (eventTypes(await history(taskQueue, String(started.runId))).includes('ActivityStarted') ? true : undefined));
          return started;
        });
        await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('TimerFired') ? true : undefined));
        await withWorker({ taskQueue, workflows: [race], stickyCacheSize }, async () => {
          assert.equal(await handle.result({ timeoutMs: 45_000 }), 'work');
        });
        const types = eventTypes(await history(taskQueue, String(handle.runId)));
        assert.ok(types.indexOf('SelectionResolved') < types.indexOf('TimerFired'));
        assert.ok(!types.includes('SelectionOperationCancelled'));
      });
    });
  }
});
