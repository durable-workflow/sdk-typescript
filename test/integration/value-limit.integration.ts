// A value with more items than a worker reads back is refused where it is
// sent. Once in history, it would keep the run from ever going on.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity, type WorkflowContext } from '../../src/index.ts';
import { client, eventTypes, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

const TOO_MANY = 1_100_000;
const nulls = (count: number): null[] => new Array<null>(count).fill(null);

const size = defineActivity<[items: null[]], number>('it.value-limit.size');
const make = defineActivity<[count: number], null[]>('it.value-limit.make', { retryPolicy: { maxAttempts: 1 } });
const activities = [implementActivity(size, (_ctx, items) => items.length), implementActivity(make, (_ctx, count) => nulls(count))];

const steps = {
  'an argument': (ctx: WorkflowContext, count: number) => ctx.activity(size, nulls(count)),
  'a side effect': async (ctx: WorkflowContext, count: number) => (await ctx.sideEffect(() => nulls(count))).length,
};

describe('a value with too many items', { skip }, () => {
  for (const [name, step] of Object.entries(steps)) {
    test(`in ${name} fails the task, and the run goes on with corrected code`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('value-limit');
      const { failed, logger } = failedTasks();
      const flow = (count: number) => defineWorkflow('it.value-limit', (ctx) => step(ctx, count));
      const handle = await withWorker({ taskQueue, workflows: [flow(TOO_MANY)], activities, logger }, async () => {
        const started = await client().start(flow(1), { workflowId: taskQueue, taskQueue });
        await eventually(async () => (failed.length > 0 ? true : undefined));
        return started;
      });
      assert.match(failed[0] as string, /avro_value_limit_exceeded/);
      assert.deepEqual(eventTypes(await history(taskQueue, handle.runId as string)), ['StartAccepted', 'WorkflowStarted']);
      await withWorker({ taskQueue, workflows: [flow(1)], activities }, async () => {
        assert.equal(await handle.result({ timeoutMs: 30_000 }), 1);
      });
    });
  }

  test('as the result of an activity fails the activity', { timeout: 60_000 }, async () => {
    const taskQueue = unique('value-limit');
    const flow = defineWorkflow('it.value-limit.result', async (ctx) => {
      try {
        return (await ctx.activity(make, TOO_MANY)).length;
      } catch (error) {
        return String(error);
      }
    });
    await withWorker({ taskQueue, workflows: [flow], activities }, async () => {
      const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
      assert.match(String(await handle.result({ timeoutMs: 30_000 })), /avro_value_limit_exceeded/);
    });
  });
});
