// Values that a workflow changes, after it received them or handed them over.
// With the cache off, the run is replayed from history at every task, so a
// changed value in history or a value handed out twice gives another result.

import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineUpdate, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, skip, unique, withWorker } from './support.ts';

type Items = { items: string[] };

const echo = defineActivity<[Items], Items>('it.values.echo');
const more = defineSignal<[Items]>('it.values.more');
const add = defineUpdate<[Items], Items>('it.values.add');

const child = defineWorkflow('it.values.child', async (_ctx, value: Items) => value);
const parent = defineWorkflow(
  'it.values.parent',
  async (ctx, input: Items, times: number): Promise<Record<string, string>> => {
    const seen: Record<string, string> = {};
    // Notes what the value holds, and changes it.
    const take = (name: string, value: Items): Items => {
      seen[name] = value.items.join();
      value.items.push('changed');
      return value;
    };
    let updated: Items | undefined;
    ctx.setUpdateHandler(add, (value) => {
      updated = value;
      return value;
    });
    if (times > 0) {
      take('input', input);
      ctx.upsertMemo({ note: input });
      input.items.push('late');
      const effect = take('sideEffect', await ctx.sideEffect(() => ({ items: ['book'] })));
      const local = ctx.localActivity(echo, effect);
      effect.items.push('late');
      take('local', await local);
      const activity = ctx.activity(echo, effect);
      effect.items.push('later');
      take('activity', await activity);
      const kid = ctx.child(child, { args: [effect] });
      effect.items.push('latest');
      take('child', await kid);
      take('signal', (await ctx.waitForSignal(more))[0]);
      await ctx.condition('updated', () => updated !== undefined);
      take('update', updated as Items);
      await ctx.sleep(1);
      seen['afterwards'] = [effect, updated as Items].map((value) => value.items.join()).join(' ');
      const next = { items: [JSON.stringify(seen)] };
      const goesOn = ctx.continueAsNew([next, times - 1]);
      next.items.push('late');
      return await goesOn;
    }
    return { ...(JSON.parse(input.items[0] as string) as Record<string, string>), left: String(input.items.length) };
  },
  { signals: [more], updates: [add] },
);

describe('changed values against a real Native Server', { skip }, () => {
  for (const stickyCacheSize of [0, 100]) {
    test(`history holds what was handed over, and each value arrives as it was sent (cache ${stickyCacheSize})`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('ts-it-values');
      const activities = [implementActivity(echo, async (_ctx, value) => value)];
      await withWorker({ taskQueue, workflows: [parent, child], activities, stickyCacheSize, changedArguments: 'block' }, async () => {
        const handle = await client().start(parent, { workflowId: unique('values'), taskQueue, args: [{ items: ['a'] }, 1] });
        await handle.signal(more, { items: ['s'] });
        while (!(await handle.history()).some((event) => event.event_type === 'ActivityScheduled')) {
          await sleep(100); // the Server takes updates once the first task has ended
        }
        assert.deepEqual(await handle.update(add, [{ items: ['u'] }]), { items: ['u'] });
        assert.deepEqual(await handle.result({ timeoutMs: 40_000 }), {
          input: 'a',
          sideEffect: 'book',
          local: 'book,changed',
          activity: 'book,changed,late',
          child: 'book,changed,late,later',
          signal: 's',
          update: 'u',
          afterwards: 'book,changed,late,later,latest u,changed',
          left: '1',
        });
      });
    });
  }
});
