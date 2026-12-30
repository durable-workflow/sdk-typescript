// A task ends a condition of a race and runs a local activity, before or after
// that. Meanwhile the other member of the race ends. The Server refused the task
// then, whose activity had run already, and the next task ran it a second time.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventTypes, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

const charge = defineActivity<[], string>('it.confirmed.charge');
const go = defineSignal<[]>('it.confirmed.go');
const on = defineSignal<[]>('it.confirmed.on');
const finish = defineSignal<[]>('it.confirmed.finish');

const child = defineWorkflow('it.confirmed.child', async (ctx) => void (await ctx.waitForSignal(finish)), { signals: [finish] });

const flow = defineWorkflow(
  'it.confirmed.flow',
  async (ctx, order: string, childId: string, effect: string) => {
    let gone = false;
    ctx.setSignalHandler(go, () => {
      gone = true;
    });
    const first = order === 'time limit' ? null : ctx.race({ child: ctx.child(child, { workflowId: childId }), gone: ctx.condition('gone', () => gone) });
    const charging = async (): Promise<string> => (effect === 'side effect' ? await ctx.sideEffect(() => 'charged').then(async (value) => `${await ctx.localActivity(charge)}` && value) : await ctx.localActivity(charge));
    if (order === 'local first') {
      first?.ignore();
      await ctx.waitForSignal(on);
      const charged = await charging();
      gone = true;
      return `${(await first)?.key}, ${charged}`;
    }
    const key = first === null ? ((await ctx.condition('gone', () => gone, { timeout: 5 })) ? 'gone' : 'late') : (await first).key;
    return `${key}, ${await charging()}`;
  },
  { signals: [go, on] },
);

describe('a local activity in the task that ends a condition', { skip }, () => {
  for (const [order, ended, effect, winner] of [
    ['child', 'ChildRunCompleted', 'local activity', 'gone'],
    ['child', 'ChildRunCompleted', 'side effect', 'gone'],
    ['time limit', 'TimerFired', 'local activity', 'gone'],
    ['local first', 'ChildRunCompleted', 'local activity', 'child'],
  ] as const) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${order}, ${effect}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('confirmed');
        const childId = `${taskQueue}-child`;
        const { failed, logger } = failedTasks();
        let runId = '';
        let charged = 0;
        const types = async (): Promise<string[]> => eventTypes(await history(taskQueue, runId));
        const activities = [
          implementActivity(charge, async () => {
            charged += 1;
            if (order !== 'time limit' && charged === 1) {
              await client().handle(childId).signal(finish);
              await eventually(async () => ((await types()).includes(ended) ? true : undefined));
            } else if (charged === 1) {
              await new Promise((resolve) => setTimeout(resolve, 7_000));
            }
            return 'charged';
          }),
        ];
        await withWorker({ taskQueue, workflows: [flow, child], activities, stickyCacheSize, logger }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [order, childId, effect] });
          runId = String(handle.runId);
          await eventually(async () => ((await types()).includes('ConditionWaitOpened') ? true : undefined));
          await handle.signal(order === 'local first' ? on : go);
          const result = await handle.result({ timeoutMs: 40_000 }).catch(String);
          const told = `${failed.join(' ')} ${(await types()).join(' ')}`;
          assert.deepEqual([result, charged], [`${winner}, charged`, 1], told);
        });
      });
    }
  }
});
