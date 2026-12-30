// A task that fails after a local activity has run doesn't run it again.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, implementActivity, type WorkflowContext } from '../../src/index.ts';
import { client, eventually, failedTasks, skip, unique, withWorker } from './support.ts';

const charge = defineActivity<[], string>('it.failed-after-local.charge');
const go = defineSignal<[]>('it.failed-after-local.go');
const send = defineActivity<[unknown], void>('it.failed-after-local.send');

const faults: Record<string, (ctx: WorkflowContext) => unknown> = {
  'a wait for a signal that the workflow does not declare': (ctx) => ctx.waitForSignal(go),
  'a step that nothing awaits': (ctx) => void ctx.sleep(600),
  'an argument that no payload can hold': (ctx) => ctx.activity(send, () => 1),
};

describe('a task that fails after a local activity', { skip }, () => {
  for (const [name, fault] of Object.entries(faults)) {
    test(`because of ${name} runs it once, and a corrected worker goes on`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('failed-after-local');
      const flow = (rest: (ctx: WorkflowContext) => unknown) =>
        defineWorkflow('it.failed-after-local', async (ctx) => {
          const charged = await ctx.localActivity(charge);
          await rest(ctx);
          return charged;
        });
      let charged = 0;
      const activities = [implementActivity(charge, async () => `charged ${(charged += 1)}`)];
      const { failed, logger } = failedTasks();
      const broken = flow(fault);
      const handle = await withWorker({ taskQueue, workflows: [broken], activities, logger }, async () => {
        const started = await client().start(broken, { workflowId: taskQueue, taskQueue });
        await eventually(async () => (failed.length >= 2 ? true : undefined));
        return started;
      });
      const result = await withWorker({ taskQueue, workflows: [flow(() => undefined)], activities }, () => handle.result({ timeoutMs: 40_000 }));
      assert.deepEqual([result, charged], ['charged 1', 1]);
    });
  }
});
