// A step without `await`, on a real Server (https://github.com/durable-workflow/sdk-typescript/issues/187).
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { implementActivity } from '../../src/worker/index.ts';
import { ApplicationFailure, defineActivity, defineWorkflow } from '../../src/workflow/index.ts';
import { client, skip, unique, withWorker } from './support.ts';

const charge = defineActivity<[string], string>('forgotten.charge', { startToCloseTimeout: 30 });

describe('a step without await', { skip }, () => {
  test('the run stays open, and completes once the code is corrected', { timeout: 90_000 }, async () => {
    const taskQueue = unique('ts-it-forgotten');
    const activities = [implementActivity(charge, async (_ctx, order) => `charged ${order}`)];
    const messages: string[] = [];
    const logger = { warn: (message: string, fields?: unknown) => messages.push(`${message} ${JSON.stringify(fields)}`) };
    const wrong = defineWorkflow('forgotten.order', async (ctx, order: string) => {
      ctx.activity(charge, order);
      return 'done';
    });
    const handle = await client().start(wrong, { workflowId: unique('forgotten'), taskQueue, args: ['7'] });
    await withWorker({ taskQueue, workflows: [wrong], activities, logger }, async () => {
      while (!messages.some((message) => message.includes('step_never_awaited'))) {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    });
    assert.match(messages.join('\n'), /without awaiting activity forgotten\.charge.*forgotten-await\.integration\.ts:\d+/);
    assert.notEqual((await handle.describe()).status, 'completed');
    const right = defineWorkflow('forgotten.order', async (ctx, order: string) => {
      await ctx.activity(charge, order);
      return 'done';
    });
    await withWorker({ taskQueue, workflows: [right], activities }, async () => {
      assert.equal(await handle.result({ timeoutMs: 60_000 }), 'done');
    });
    assert.ok((await handle.history()).some((event) => event.event_type === 'ActivityCompleted'));
  });

  test('a failure that nobody awaited gets a line in the log, and the workflow completes', { timeout: 60_000 }, async () => {
    const taskQueue = unique('ts-it-forgotten');
    const bad = defineActivity<[], string>('forgotten.bad', { startToCloseTimeout: 30, retryPolicy: { maxAttempts: 1 } });
    const messages: string[] = [];
    const forgets = defineWorkflow('forgotten.failure', async (ctx) => {
      ctx.activity(bad);
      const quiet = ctx.activity(bad);
      quiet.ignore();
      ctx.logger.info(`started ${quiet}`);
      await ctx.sleep(3);
      return 'done';
    });
    const activities = [implementActivity(bad, async () => Promise.reject(new Error('declined')))];
    await withWorker({ taskQueue, workflows: [forgets], activities, logger: { warn: (message: string) => messages.push(message) } }, async () => {
      const handle = await client().start(forgets, { workflowId: unique('forgotten'), taskQueue });
      assert.equal(await handle.result({ timeoutMs: 30_000 }), 'done');
    });
    const lines = messages.filter((message) => message.includes('without awaiting'));
    assert.equal(lines.length, 1);
    assert.match(String(lines[0]), /activity forgotten\.bad \(called at .*forgotten-await\.integration\.ts:\d+:\d+\)*, which had failed: declined/);
  });

  test('a step that never started does not hide why the workflow failed', { timeout: 60_000 }, async () => {
    const taskQueue = unique('ts-it-forgotten');
    const invalid = defineWorkflow('forgotten.invalid', async (ctx) => {
      const receipt = ctx.activity(charge, '9');
      if (taskQueue !== '') {
        throw new ApplicationFailure('no such order');
      }
      return await receipt;
    });
    await withWorker({ taskQueue, workflows: [invalid], activities: [implementActivity(charge, async () => 'charged')] }, async () => {
      const handle = await client().start(invalid, { workflowId: unique('forgotten'), taskQueue });
      await assert.rejects(handle.result({ timeoutMs: 30_000 }), /no such order/);
    });
  });
});
