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

  // The failing task reads both messages, and only the first one belongs to what's recorded.
  for (const next of [false, true]) {
    test(`leaves a message that it read after it to ${next ? 'the run after a continue-as-new' : 'the corrected workflow'}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('failed-after-local');
      const read = async (ctx: WorkflowContext): Promise<unknown> => (await ctx.messageStream('orders').receive(1))[0]?.args[0];
      const flow = (corrected: boolean) =>
        defineWorkflow('it.failed-after-local.messages', async (ctx, first: unknown): Promise<unknown> => {
          if (first !== null) {
            return [first, await read(ctx)];
          }
          const one = await read(ctx);
          await ctx.localActivity(charge);
          if (corrected && next) {
            return ctx.continueAsNew([one]);
          }
          const two = await read(ctx);
          if (!corrected) {
            await ctx.waitForSignal(go);
          }
          return [one, two];
        });
      let charged = 0;
      const activities = [implementActivity(charge, async () => `charged ${(charged += 1)}`)];
      const { failed, logger } = failedTasks();
      const handle = await client().start(flow(false), { workflowId: taskQueue, taskQueue, args: [null] });
      await handle.appendMessage('orders', 'order-1', 'one');
      await handle.appendMessage('orders', 'order-2', 'two');
      await withWorker({ taskQueue, workflows: [flow(false)], activities, logger }, () => eventually(async () => (failed.length >= 2 ? true : undefined)));
      const result = await withWorker({ taskQueue, workflows: [flow(true)], activities }, () => handle.result({ timeoutMs: 40_000 }));
      assert.deepEqual([result, charged], [['one', 'two'], 1]);
    });
  }
});
