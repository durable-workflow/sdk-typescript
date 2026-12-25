// A workflow opens and cancels one scope after the other. Each opens in a task
// of its own, and each task has to answer the updates that it got.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineUpdate, defineWorkflow, type ScopeContext } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { client, eventually, eventTypes, failedTasks, history, registered, skip, unique, withWorker } from './support.ts';

const add = defineUpdate<[number], number>('between.add');
const unknown = defineUpdate<[], void>('between.unknown');
const go = defineSignal<[]>('between.go');
const SCOPES = 15; // the history stays below 100 events, one page

const flow = defineWorkflow(
  'between.flow',
  async (ctx): Promise<number[]> => {
    let total = 0;
    ctx.setUpdateHandler(add, (amount) => (total += amount));
    await ctx.waitForSignal(go);
    const seen: number[] = [];
    let last: ScopeContext | undefined;
    for (let count = 0; count < SCOPES; count++) {
      await ctx.cancellationScope(async (scope) => {
        last = scope;
      });
      seen.push(total);
      last?.cancel('enough');
    }
    await ctx.sleep(3); // for the updates that come with the last scope
    return [seen.length, total];
  },
  { signals: [go], updates: [add, unknown] },
);

describe('updates while a workflow opens one scope after the other', { skip, concurrency: 4 }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`each gets its answer, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('between');
      const { failed, logger } = failedTasks();
      await withWorker({ taskQueue, workflows: [flow], stickyCacheSize, logger }, async () => {
        await registered(taskQueue);
        const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
        const events = async (): ReturnType<typeof history> => history(taskQueue, (await handle.describe()).runId as string);
        await eventually(async () => (eventTypes(await events()).includes('SignalWaitOpened') ? true : undefined));
        await handle.signal(go);
        await eventually(async () => (eventTypes(await events()).includes('CancellationScopeOpened') ? true : undefined));
        const answers = await Promise.allSettled(Array.from({ length: 5 }, async (_, index) => {
          await new Promise((resolve) => setTimeout(resolve, index * 50));
          return index % 4 === 3 ? handle.update(unknown, []) : handle.update(add, [1]);
        }));
        const [scopes, total] = (await handle.result({ timeoutMs: 30_000 })) as number[];
        assert.equal(scopes, SCOPES);
        assert.equal(total, answers.filter(({ status }) => status === 'fulfilled').length);
        assert.ok((total as number) > 0, JSON.stringify(answers));
        assert.deepEqual(failed, []);
        const recorded = await events();
        const replayed = await replay(flow, recorded.map((event) => ({ ...event, recorded_at: event.timestamp })) as never);
        assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      });
    });
  }
});
