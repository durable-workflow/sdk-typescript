// `ctx.now()` against a real Native Server: workflow tasks, queries and a
// redriven run read the times the Server recorded, and each replay the same.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';

import { ApplicationFailure, defineActivity, defineQuery, defineSignal, defineWorkflow, fromEnvelope, implementActivity, replay, WorkflowClosedError, WorkflowFailedError } from '../../src/index.ts';
import { client, eventually, registered, skip, unique, withWorker } from './support.ts';

const work = defineActivity<[string], string>('clock.work', { startToCloseTimeout: 10 });
const readings = defineQuery<[], string[]>('readings');

const longest = (replays: string[][]): string[] => replays.reduce((found, seen) => (seen.length > found.length ? seen : found), []);

/** The later of two ISO 8601 times. */
const latest = (left: string, right: string): string => (left > right ? left : right);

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
          latest(at('ActivityCompleted', 1), at('TimerFired', 1)),
          at('SelectionResolved', 0),
          at('TimerFired', 2),
        ]);
        for (const replayed of replays) {
          assert.deepEqual(replayed, seen.slice(0, replayed.length));
        }
        // A replay of the fetched history reads them too.
        const replayed = replays.length;
        await replay(timed, events);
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

  for (const stickyCacheSize of [0, 100]) {
    test(`a signal moves the time to when it arrived, and a race to when it was decided (sticky cache ${stickyCacheSize})`, async () => {
      const taskQueue = unique('ts-it-clock-signal');
      const replays: string[][] = [];
      const seen = (): string[] => longest(replays);
      const approved = defineSignal<[string]>('clock.approved');
      const refused = defineSignal<[string]>('clock.refused');
      const flow = defineWorkflow(
        'clock.signals',
        async (ctx) => {
          const reads: string[] = [];
          replays.push(reads);
          const read = (what: string): void => void reads.push(`${what} ${ctx.now().toISOString()}`);
          await ctx.activity(work, 'first');
          read('activity');
          await ctx.waitForSignal(approved);
          read('wait');
          const second = ctx.activity(work, 'second');
          await ctx.waitForSignal(approved);
          await second;
          read('both');
          await ctx.race({ approved: ctx.waitForSignal(approved), refused: ctx.waitForSignal(refused) });
          read('race');
          await ctx.activity(work, 'slow');
          read('activity');
          await ctx.waitForSignal(approved);
          read('early');
          await ctx.race({ approved: ctx.waitForSignal(approved), refused: ctx.waitForSignal(refused) });
          read('early race');
          await ctx.sleep(1);
          read('timer');
          return reads;
        },
        { signals: [approved, refused] },
      );
      const activities = [implementActivity(work, async (_ctx, name) => (await sleep(name === 'slow' ? 1500 : 0), name))];
      await withWorker({ taskQueue, workflows: [flow], activities, stickyCacheSize }, async () => {
        const handle = await client().start(flow, { workflowId: unique('clock'), taskQueue });
        const until = async (done: () => boolean | Promise<boolean>): Promise<void> => {
          while (!(await done())) {
            await sleep(50);
          }
        };
        for (const count of [1, 2, 3]) {
          await until(() => seen().length >= count);
          await sleep(300);
          await handle.signal(approved, `${count}`);
        }
        // Two signals arrive while the slow activity runs.
        await until(async () => (await handle.history()).filter((event) => event.event_type === 'ActivityStarted').length === 3);
        await handle.signal(approved, '4');
        await handle.signal(approved, '5');
        const reads = (await handle.result({ timeoutMs: 40_000 })) as string[];
        const events = await handle.history();
        const at = (type: string): string[] => events.filter((event) => event.event_type === type).map((event) => new Date(String(event.recorded_at)).toISOString());
        const [signals, results] = [at('SignalReceived'), at('ActivityCompleted')];
        assert.deepEqual(reads.map((entry) => entry.split(' ').at(-1)), [
          results[0],
          signals[0],
          latest(String(signals[1]), String(results[1])),
          at('SelectionResolved')[0],
          results[2],
          results[2],
          results[2],
          at('TimerFired').at(-1),
        ]);
        for (const replayed of replays) {
          assert.deepEqual(replayed, reads.slice(0, replayed.length));
        }
        await replay(flow, events);
        assert.deepEqual(replays.at(-1), reads);
      });
    });
  }

  for (const wait of ['local activity', 'scope', 'run']) {
    test(`an activity that nobody has awaited leaves the time, also if it ends while the task runs (${wait})`, async () => {
      const taskQueue = unique('ts-it-clock-beside');
      const stop = defineSignal<[]>('clock.stop');
      const flow = defineWorkflow(
        'clock.beside',
        async (ctx) => {
          ctx.activity(work, 'beside').ignore();
          await ctx.waitForSignal(stop).catch(() => undefined);
          if (wait === 'local activity') {
            await ctx.localActivity(work, 'local');
          } else if (wait === 'scope') {
            await ctx.cancellationScope(async (scope) => {
              const waiting = scope.sleep(600);
              scope.cancel('stop');
              await waiting;
            }).catch(() => undefined);
          }
          await ctx.activity(work, ctx.now().toISOString());
          return null;
        },
        { signals: [stop] },
      );
      let finish = (): void => undefined;
      const finished = new Promise<void>((resolve) => {
        finish = resolve;
      });
      const handle = await client().start(flow, { workflowId: unique('clock-beside'), taskQueue });
      const times = async (type: string): Promise<string[]> => (await handle.history()).filter((event) => event.event_type === type).map((event) => new Date(String(event.recorded_at)).toISOString());
      // The task goes on once the Server has the activity's result.
      const ending = async (): Promise<void> => {
        finish();
        await eventually(async () => ((await times('ActivityCompleted')).length > 0 ? true : undefined));
      };
      const activities = [implementActivity(work, async (_ctx, name) => (await (name === 'beside' ? finished : name === 'local' ? ending() : undefined), name))];
      const delivering: typeof fetch = async (input, init) => {
        if (/\/(cancellation-scopes\/prepare|deliver-cancellation)$/.test(String(input))) {
          await ending();
        }
        return await fetch(input, init);
      };
      await withWorker({ taskQueue, workflows: [flow], activities, fetch: delivering }, async () => {
        await eventually(async () => ((await times('ActivityStarted')).length > 0 ? true : undefined));
        await (wait === 'run' ? handle.cancel('stop') : handle.signal(stop));
        await handle.result({ signal: AbortSignal.timeout(60_000) }).catch((error: unknown) => assert.ok(error instanceof WorkflowClosedError, String(error)));
      });
      const events = await handle.history();
      const { startedAt } = await handle.describe();
      const read = events.filter((event) => event.event_type === 'ActivityScheduled').at(-1)?.payload['activity'] as { arguments: unknown };
      const before = wait === 'run' ? new Date(String(startedAt)).toISOString() : (await times('SignalReceived'))[0];
      assert.deepEqual(fromEnvelope(read.arguments), [before]);
      const replayed = await replay(flow, events, { startedAt });
      assert.notEqual(replayed.outcome, 'nondeterminism', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    });
  }
});
