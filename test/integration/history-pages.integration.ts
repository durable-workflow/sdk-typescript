// Queries and update validators on a run whose history is longer than one
// page. Each needs all of the run's recorded values for the right answer.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineQuery, defineSignal, defineUpdate, defineWorkflow, WorkflowUpdateFailedError } from '../../src/index.ts';
import { client, eventually, registered, skip, unique, withWorker } from './support.ts';

const VALUES = 600;
const close = defineSignal<[]>('it.pages.close');
const total = defineQuery<[], number>('it.pages.total');
const confirm = defineUpdate<[number], string>('it.pages.confirm');

const flow = defineWorkflow(
  'it.pages.flow',
  async (ctx) => {
    let sum = 0;
    ctx.setQueryHandler(total, () => sum);
    ctx.setUpdateHandler(confirm, () => 'confirmed', {
      validator: (expected) => {
        if (expected !== sum) {
          throw new Error(`the total is ${sum}`);
        }
      },
    });
    for (let index = 0; index < VALUES; index++) {
      sum += await ctx.sideEffect(() => Math.floor(Math.random() * 1_000_000));
    }
    await ctx.waitForSignal(close);
    return sum;
  },
  { signals: [close], queries: [total], updates: [confirm], updateValidators: [confirm] },
);

describe('A history longer than one page', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`reaches a query and a validator whole, sticky cache ${stickyCacheSize}`, { timeout: 120_000 }, async (t) => {
      const taskQueue = unique('ts-it-pages');
      const pages: Record<string, number> = {};
      const counting: typeof fetch = async (input, init) => {
        const kind = /\/worker\/([^/]+)\/[^/]+\/history$/.exec(String(input))?.[1];
        if (kind !== undefined) {
          pages[kind] = (pages[kind] ?? 0) + 1;
        }
        return fetch(input, init);
      };
      await withWorker({ taskQueue, workflows: [flow], stickyCacheSize, fetch: counting }, async () => {
        await registered(taskQueue);
        const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
        const events = await eventually(async () => {
          const recorded = await handle.history();
          return recorded.filter((event) => event.event_type === 'SideEffectRecorded').length === VALUES ? recorded : undefined;
        });
        assert.ok(events.length > VALUES);
        const sum = await handle.query(total);
        await assert.rejects(handle.update(confirm, [sum + 1]), (error: unknown) => error instanceof WorkflowUpdateFailedError && error.message.includes(`the total is ${sum}`));
        assert.equal(await handle.update(confirm, [sum]), 'confirmed');
        assert.equal(await handle.query(total), sum);
        await handle.signal(close);
        assert.equal(await handle.result({ timeoutMs: 60_000 }), sum);
      });
      t.diagnostic(`pages read after the first: ${JSON.stringify(pages)}`);
    });
  }
});
