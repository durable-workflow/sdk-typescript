// cancelLosers() can't cancel a losing child workflow, and its message says to
// run the race in a cancellation scope and to cancel the scope. The Server then
// cancels the child when the workflow goes on with another step.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { defineActivity, defineSignal, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventTypes, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[], string>('losing-child.step', { startToCloseTimeout: 30 });
const activities = [implementActivity(step, async () => 'done')];
const go = defineSignal<[]>('losing-child.go');
const child = defineWorkflow('losing-child.child', async (ctx) => {
  await ctx.sleep(600);
});

describe('a losing child in a cancelled scope', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`is cancelled, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('losing-child');
      const parent = defineWorkflow(
        'losing-child.parent',
        async (ctx) => {
          const key = await ctx.cancellationScope(async (scope) => {
            const won = await scope.race({ work: scope.child(child, { workflowId: `${taskQueue}-child` }), go: scope.waitForSignal(go) });
            scope.cancel('not needed');
            return won.key;
          });
          await ctx.activity(step);
          return key;
        },
        { signals: [go] },
      );
      await withWorker({ taskQueue, activities, workflows: [parent, child], stickyCacheSize }, async () => {
        await registered(taskQueue);
        const handle = await client().start(parent, { workflowId: taskQueue, taskQueue });
        const childRun = await eventually(async () => {
          const events = await history(taskQueue, String(handle.runId));
          return events.find(({ event_type: type }) => type === 'ChildRunStarted')?.payload['child_workflow_run_id'] as string | undefined;
        });
        await handle.signal(go);
        assert.equal(await handle.result({ timeoutMs: 30_000 }), 'go');
        await eventually(async () => (eventTypes(await history(`${taskQueue}-child`, childRun)).includes('WorkflowCancelled') ? true : undefined));
      });
    });
  }
});
