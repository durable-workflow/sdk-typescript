// A race whose condition has its own time limit, after a signal that leaves the
// condition false (sdk-typescript#196). The run stood still.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { client, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

const vote = defineSignal<[]>('it.limit.vote');

/** Waits for `needed` votes, at most 10 seconds. */
const approval = defineWorkflow(
  'it.limit.race',
  async (ctx, needed: number, grouped: boolean) => {
    let votes = 0;
    ctx.setSignalHandler(vote, () => {
      votes += 1;
    });
    const approved = ctx.condition('approved', () => votes >= needed, { timeout: 10 });
    if (grouped) {
      return String((await ctx.all([ctx.sleep(1), approved]))[1]);
    }
    const race = await ctx.race({ late: ctx.sleep(60), approved });
    return `${race.key} ${String(race.value)}`;
  },
  { signals: [vote] },
);

describe('a limited condition beside other waits, against a real Native Server', { skip }, () => {
  for (const stickyCacheSize of [0, 100]) {
    test(`a signal leaves it false, cache ${stickyCacheSize}`, { timeout: 90_000 }, async () => {
      const taskQueue = unique('ts-it-limit');
      await withWorker({ taskQueue, workflows: [approval], stickyCacheSize }, async () => {
        const run = async (needed: number, grouped: boolean): Promise<string> => {
          const handle = await client().start(approval, { workflowId: unique('limit'), taskQueue, args: [needed, grouped] });
          const events = () => history(handle.workflowId, handle.runId as string);
          await eventually(async () => (eventTypes(await events()).includes('ConditionWaitOpened') ? true : undefined));
          for (let sent = 1; sent <= 2; sent++) {
            await new Promise((resolve) => setTimeout(resolve, 3_000));
            await handle.signal(vote);
          }
          const result = String(await handle.result({ timeoutMs: 40_000 }));
          const recorded = await handle.history();
          if (needed > 2) {
            const at = (type: string) => Date.parse(String(recorded.find((event) => event.event_type === type)?.recorded_at));
            const seconds = (at('WorkflowCompleted') - at('ConditionWaitOpened')) / 1000;
            assert.ok(seconds >= 9 && seconds < 15, `the limit of 10 seconds ended after ${seconds}`);
          }
          assert.equal((await replay(approval, await handle.history())).outcome, 'completed');
          return result;
        };
        assert.deepEqual(await Promise.all([run(9, false), run(2, false), run(9, true), run(2, true)]), ['approved false', 'approved true', 'false', 'true']);
      });
    });
  }
});
