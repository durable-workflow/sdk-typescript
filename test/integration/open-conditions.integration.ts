// Conditions that stay open next to short activities while signals arrive
// (sdk-typescript#175), with and without the cache of open runs.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, implementActivity, type WorkflowContext } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { client, skip, unique, withWorker } from './support.ts';

const pay = defineSignal<[]>('it.open.pay');
const step = defineActivity<[], string>('it.open.step');

async function steps(ctx: WorkflowContext): Promise<void> {
  for (let i = 0; i < 10; i++) {
    await ctx.activity(step);
  }
}

/** Counts payments next to other steps, then waits until `body` is done with them. */
const counted = (name: string, body: (ctx: WorkflowContext, paid: () => number) => Promise<void>) =>
  defineWorkflow(
    name,
    async (ctx) => {
      let paid = 0;
      ctx.setSignalHandler(pay, () => {
        paid += 1;
      });
      await body(ctx, () => paid);
      return 'done';
    },
    { signals: [pay] },
  );

const shapes = [
  counted('it.open.one', async (ctx, paid) => {
    const all = ctx.condition('all', () => paid() >= 15);
    await steps(ctx);
    await all;
  }),
  counted('it.open.two', async (ctx, paid) => {
    const all = ctx.condition('all', () => paid() >= 15);
    const some = ctx.condition('some', () => paid() >= 5);
    await steps(ctx);
    await some;
    await all;
  }),
  counted('it.open.end', async (ctx, paid) => {
    void ctx.condition('never', () => paid() >= 1_000);
    await steps(ctx);
  }),
];

describe('open conditions against a real Native Server', { skip }, () => {
  for (const stickyCacheSize of [0, 100]) {
    test(`signals during short activities, cache ${stickyCacheSize}`, { timeout: 90_000 }, async () => {
      const taskQueue = unique('ts-it-open');
      await withWorker({ taskQueue, workflows: shapes, activities: [implementActivity(step, async () => 'ok')], stickyCacheSize }, async () => {
        await Promise.all(
          shapes.map(async (workflow) => {
            const handle = await client().start(workflow, { workflowId: unique('open'), taskQueue });
            for (let i = 0; i < 16; i++) {
              // The workflow may have ended already.
              await handle.signal(pay).catch(() => undefined);
            }
            assert.equal(await handle.result({ timeoutMs: 60_000 }), 'done', workflow.name);
            assert.equal((await replay(workflow, await handle.history())).outcome, 'completed', workflow.name);
          }),
        );
      });
    });
  }
});
