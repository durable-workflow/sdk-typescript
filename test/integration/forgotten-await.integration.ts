// A step without `await`, on a real Server (https://github.com/durable-workflow/sdk-typescript/issues/187).
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { implementActivity } from '../../src/worker/index.ts';
import { defineActivity, defineWorkflow } from '../../src/workflow/index.ts';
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
});
