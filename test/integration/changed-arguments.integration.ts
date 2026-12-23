// `changedArguments: 'block'`: the Server holds a run whose activity gets other
// arguments than the recorded ones, and a repair frees it once the code is right.

import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, implementActivity, replay } from '../../src/index.ts';
import { client, skip, unique, withWorker } from './support.ts';

const charge = defineActivity<[{ amount: number | undefined }], string>('it.changed.charge');
const go = defineSignal<[]>('it.changed.go');

/** The workflow, which reads the amount from the given field. */
const order = (field: 'amount' | 'total') =>
  defineWorkflow(
    'it.changed.order',
    async (ctx, input: { amount: number; total?: number }) => {
      const receipt = await ctx.activity(charge, { amount: input[field] });
      await ctx.waitForSignal(go);
      return receipt;
    },
    { signals: [go] },
  );

describe('changed arguments against a real Native Server', { skip }, () => {
  test('block holds the run until the code is right and the run is repaired', { timeout: 60_000 }, async () => {
    const taskQueue = unique('ts-it-changed');
    const activities = [implementActivity(charge, async (_ctx, { amount }) => `charged ${String(amount)}`)];
    const run = await withWorker({ taskQueue, workflows: [order('amount')], activities }, async () => {
      const handle = await client().start(order('amount'), { workflowId: unique('changed'), taskQueue, args: [{ amount: 42 }] });
      while (!(await handle.history()).some((event) => event.event_type === 'SignalWaitOpened')) {
        await sleep(100);
      }
      return handle;
    });
    const tested = await replay(order('total'), await run.history());
    assert.match(tested.outcome === 'nondeterminism' ? tested.nondeterminism.message : tested.outcome, /\[0\]\.amount: 42 -> null/);

    const warnings: string[] = [];
    const logger = { warn: (message: string, fields?: Record<string, unknown>) => warnings.push(`${message} ${JSON.stringify(fields)}`) };
    await withWorker({ taskQueue, workflows: [order('total')], activities, changedArguments: 'block', logger }, async () => {
      await run.signal(go);
      while (warnings.length === 0) {
        await sleep(100);
      }
      await sleep(2_000);
    });
    assert.equal(warnings.length, 1, 'the Server gives out the task only once');
    assert.match(warnings[0] as string, /arguments of activity .*it\.changed\.charge.* differ from the recorded ones at \[0\]\.amount/);
    assert.equal((await run.describe()).status, 'waiting');

    await withWorker({ taskQueue, workflows: [order('amount')], activities, changedArguments: 'block' }, async () => {
      await run.repair();
      assert.equal(await run.result({ timeoutMs: 20_000 }), 'charged 42');
    });
  });
});
