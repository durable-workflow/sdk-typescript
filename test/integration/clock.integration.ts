// `ctx.now()` against a real Native Server: workflow tasks, queries and a
// redriven run read the times the Server recorded, and each replay the same.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ApplicationFailure, defineActivity, defineQuery, defineWorkflow, fromEnvelope, implementActivity, replay, WorkflowFailedError } from '../../src/index.ts';
import { client, registered, skip, unique, withWorker } from './support.ts';

const work = defineActivity<[string], string>('clock.work', { startToCloseTimeout: 10 });
const readings = defineQuery<[], string[]>('readings');

const longest = (replays: string[][]): string[] => replays.reduce((found, seen) => (seen.length > found.length ? seen : found), []);

describe('ctx.now() against a real Native Server', { skip }, () => {
  for (const stickyCacheSize of [0, 100]) {
    test(`tasks, queries and a redrive read the recorded times (sticky cache ${stickyCacheSize})`, async () => {
      const taskQueue = unique('ts-it-clock');
      const replays: string[][] = [];
      let fixed = false;
      const timed = defineWorkflow(
        'clock.timed',
        async (ctx, waits: boolean) => {
          const seen: string[] = [];
          replays.push(seen);
          const read = (): void => void seen.push(ctx.now().toISOString());
          ctx.setQueryHandler(readings, () => [...seen, ctx.now().toISOString()]);
          read();
          await ctx.activity(work, 'first');
          read();
          await ctx.sleep(1);
          read();
          if (waits) {
            await ctx.all([ctx.activity(work, 'second'), ctx.sleep(1)]);
            read();
            await ctx.race({ slow: ctx.sleep(30), fast: ctx.activity(work, 'third') });
            read();
            await ctx.condition('never', () => false, { timeout: 1 });
            read();
          }
          await ctx.activity(work, 'last');
          read();
          return seen;
        },
        { queries: [readings], revision: 'r1' },
      );
      const activities = [
        implementActivity(work, async (_ctx, name) => {
          if (name === 'last' && !fixed) {
            throw ApplicationFailure.nonRetryable('not yet', 'NotYet');
          }
          return name;
        }),
      ];
      await withWorker({ taskQueue, workflows: [timed], activities, stickyCacheSize }, async () => {
        await registered(taskQueue);
        const workflowId = unique('clock');
        const source = await client().start(timed, { workflowId, taskQueue, args: [true] });
        await assert.rejects(source.result({ signal: AbortSignal.timeout(60_000) }), WorkflowFailedError);
        const seen = longest(replays);
        const events = await source.history();
        const at = (type: string, nth: number): string => new Date(String(events.filter((event) => event.event_type === type)[nth]?.recorded_at)).toISOString();
        const { startedAt } = await source.describe();
        assert.deepEqual(seen, [
          new Date(String(startedAt)).toISOString(),
          at('ActivityCompleted', 0),
          at('TimerFired', 0),
          [at('ActivityCompleted', 1), at('TimerFired', 1)].sort().at(-1),
          at('SelectionResolved', 0),
          at('TimerFired', 2),
        ]);
        for (const replayed of replays) {
          assert.deepEqual(replayed, seen.slice(0, replayed.length));
        }
        // A replay of the fetched history reads them too.
        const replayed = replays.length;
        await replay(timed, events, { input: [true], startedAt, decodePayload: (payload) => fromEnvelope(payload) });
        assert.equal(replays.length, replayed + 1);
        assert.deepEqual(replays.at(-1), seen);
        // The body ended with the failure, which a query sees too.
        assert.deepEqual(await source.query(readings), [...seen, at('ActivityFailed', 0)]);

        // A redriven run starts at the original run's time and keeps the times of what it reuses.
        replays.length = 0;
        const failed = await client().start(timed, { workflowId: unique('clock-redrive'), taskQueue, args: [false] });
        await assert.rejects(failed.result({ signal: AbortSignal.timeout(60_000) }), WorkflowFailedError);
        const before = longest(replays);
        assert.equal(before.length, 3);
        fixed = true;
        const { handle } = await failed.redrive();
        const after = (await handle.result({ signal: AbortSignal.timeout(60_000) })) as string[];
        assert.deepEqual(after.slice(0, 3), before);
        assert.ok(String(after[3]) > String(before[2]));
      });
    });
  }
});
