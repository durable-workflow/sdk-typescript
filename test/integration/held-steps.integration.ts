// A step behind a scope that can't open yet joins a race. The Server gets it once.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

const work = defineActivity<[], string>('it.held-steps.work');

const flow = defineWorkflow('it.held-steps', async (ctx) => {
  const [first, second] = [ctx.sleep(1), ctx.sleep(1)];
  second.ignore();
  await first;
  const scope = ctx.cancellationScope(async (inner) => void inner.sleep(1).ignore());
  const step = ctx.activity(work);
  step.ignore();
  await second;
  const { key } = await ctx.race({ step, limit: ctx.sleep(60) });
  await scope;
  return key;
});

describe('a step behind a scope', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`runs once if it then joins a race, with a cache of ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('held-steps');
      let runs = 0;
      const worker = { taskQueue, workflows: [flow], activities: [implementActivity(work, async () => `run ${(runs += 1)}`)], stickyCacheSize };
      const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
      const seen = (type: string) => async (): Promise<true | undefined> => (eventTypes(await history(taskQueue, handle.runId as string)).filter((each) => each === type).length === 2 ? true : undefined);
      await withWorker(worker, () => eventually(seen('TimerScheduled')));
      // Both timers end without a worker, so one task has both.
      await eventually(seen('TimerFired'));
      const result = await withWorker(worker, () => handle.result({ timeoutMs: 20_000 }));
      assert.deepEqual([result, runs], ['step', 1]);
    });
  }
});
