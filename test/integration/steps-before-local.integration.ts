// A task ends a condition of a race, takes another step before or after that,
// and runs a local activity. Meanwhile the other member of the race ends. The
// Server refused the task then, whose activity had run already, and the next
// task ran it a second time.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineServiceOperation, defineSignal, defineWorkflow, implementActivity, type ScopeContext } from '../../src/index.ts';
import { client, eventTypes, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

const charge = defineActivity<[], string>('it.behind.charge');
const quick = defineActivity<[], string>('it.behind.quick');
const go = defineSignal<[]>('it.behind.go');
const note = defineSignal<[]>('it.behind.note');
const finish = defineSignal<[]>('it.behind.finish');
const missing = defineServiceOperation<[], never>('it-behind', 'nothing', 'missing');

const child = defineWorkflow('it.behind.child', async (ctx) => void (await ctx.waitForSignal(finish)), { signals: [finish] });

const flow = defineWorkflow(
  'it.behind.flow',
  async (ctx, step: string, inHandler: boolean) => {
    let gone = false;
    ctx.setSignalHandler(go, () => {
      if (inHandler) {
        take();
      }
      gone = true;
    });
    let other: ScopeContext | undefined;
    await ctx.cancellationScope(async (scope) => {
      other = scope;
      scope.sleep(600).ignore();
    });
    const earlier = ctx.race({ quick: ctx.activity(quick), limit: ctx.sleep(600) });
    await earlier;
    const take = (): void => {
      if (step === 'scope.cancel') {
        other?.cancel('enough');
      } else if (step === 'cancelLosers') {
        earlier.cancelLosers().ignore();
      } else if (step === 'signalExternalWorkflow') {
        ctx.signalExternalWorkflow(`${ctx.workflowId}-nobody`, note).ignore();
      } else if (step === 'startServiceOperation') {
        ctx.startServiceOperation(missing).ignore();
      }
    };
    const { key } = await ctx.race({ child: ctx.child(child, { workflowId: `${ctx.workflowId}-child` }), gone: ctx.condition('gone', () => gone) });
    if (!inHandler) {
      take();
    }
    return `${key}, ${await ctx.localActivity(charge)}`;
  },
  { signals: [go] },
);

describe('a local activity behind the end of a condition and another step', { skip }, () => {
  for (const step of ['none', 'scope.cancel', 'cancelLosers', 'signalExternalWorkflow', 'startServiceOperation']) {
    for (const [inHandler, stickyCacheSize] of [
      [false, 100],
      [false, 0],
      [true, 100],
      [true, 0],
    ] as const) {
      test(`${step} ${inHandler ? 'before' : 'behind'} the condition's end, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('behind');
        const { failed, logger } = failedTasks();
        let runId = '';
        let charged = 0;
        const types = async (): Promise<string[]> => eventTypes(await history(taskQueue, runId));
        const activities = [
          implementActivity(quick, async () => 'quick'),
          implementActivity(charge, async () => {
            charged += 1;
            if (charged === 1) {
              await client().handle(`${taskQueue}-child`).signal(finish);
              await eventually(async () => ((await types()).includes('ChildRunCompleted') ? true : undefined));
            }
            return 'charged';
          }),
        ];
        await withWorker({ taskQueue, workflows: [flow, child], activities, stickyCacheSize, logger }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [step, inHandler] });
          runId = String(handle.runId);
          await eventually(async () => ((await types()).includes('ChildRunStarted') ? true : undefined), 10_000).catch(async (error) => assert.fail(`${error} ${failed.join(' ')} ${(await types()).join(' ')}`));
          await handle.signal(go);
          const result = await handle.result({ timeoutMs: 40_000 }).catch(String);
          assert.deepEqual([result, charged], ['gone, charged', 1], `${failed.join(' ')} ${(await types()).join(' ')}`);
        });
      });
    }
  }
});
