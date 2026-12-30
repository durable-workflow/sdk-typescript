// A scope's delivery waits for a child to stop, and meanwhile the workflow gets
// an update. The Server takes no task back without the answer to its update, so
// the task that has both waits for the child itself. It was given back, the
// Server refused that, and nobody had the task until its lease ended.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineUpdate, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventTypes, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

const cleanup = defineActivity<[], string>('it.owed-answer.cleanup');
const add = defineUpdate<[], number>('it.owed-answer.add');
const stop = defineSignal<[]>('it.owed-answer.stop');

const child = defineWorkflow('it.owed-answer.child', async (ctx) => {
  try {
    await ctx.sleep(600);
  } catch (error) {
    await ctx.cancellationShield(() => ctx.activity(cleanup));
    throw error;
  }
});

const flow = defineWorkflow(
  'it.owed-answer.flow',
  async (ctx) => {
    let added = 0;
    ctx.setUpdateHandler(add, () => ++added);
    return ctx
      .cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('enough'));
        await scope.child(child, { cancellationPolicy: 'wait_cancellation_completed' });
      })
      .catch((error: unknown) => (error as Error).name);
  },
  { signals: [stop], updates: [add] },
);

describe('an update while a scope waits for its child to stop', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`sticky cache ${stickyCacheSize}`, { timeout: 90_000 }, async () => {
      const taskQueue = unique('owed-answer');
      const { failed, logger } = failedTasks();
      const refused: string[] = [];
      const send: typeof fetch = async (input, init) => {
        const response = await fetch(input, init);
        if (response.status === 409 && String(input).endsWith('/fail')) {
          refused.push(await response.clone().text());
        }
        return response;
      };
      const activities = [
        implementActivity(cleanup, async () => {
          await new Promise((resolve) => setTimeout(resolve, 4_000));
          return 'clean';
        }),
      ];
      await withWorker({ taskQueue, workflows: [flow, child], activities, stickyCacheSize, fetch: send, logger }, async () => {
        const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
        const types = async (): Promise<string[]> => eventTypes(await history(taskQueue, String(handle.runId)));
        const seen = async (type: string): Promise<unknown> => eventually(async () => ((await types()).includes(type) ? true : undefined));
        await seen('ChildRunStarted');
        await handle.signal(stop);
        await seen('CancellationScopeDeliveryPrepared');
        const answer = await handle.update(add, []).catch(String);
        const ended = await handle.result({ timeoutMs: 75_000 }).catch(String);
        const told = `${refused[0]} ${failed[0]} ${(await types()).join(' ')}`;
        assert.deepEqual([answer, ended, refused], [1, 'CancelledError', []], told);
      });
    });
  }
});
