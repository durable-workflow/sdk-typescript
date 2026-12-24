// Workflows whose runs began with SDK 0.6.2 on Server 3.76.0 and went on with
// this SDK on a build of Server 3.77.1. runs.json has what the Servers recorded.
// Both go when runs from 0.6.2 no longer matter.

import { CancelledError, defineActivity, defineSignal, defineWorkflow, type WorkflowContext, type WorkflowDefinition } from '../../../../src/index.ts';

export const vote = defineSignal<[amount: number]>('vote');
/** Sent once, before the upgrade. */
export const approve = defineSignal('approve');
const given = defineSignal<[value: number]>('a');
const act = defineActivity<[value: number | string], unknown>('act');
export const work = defineActivity<[name: string], string>('it.upgrade.work');

function voting(name: string, run: (ctx: WorkflowContext, reached: (votes: number) => () => boolean) => Promise<unknown>): WorkflowDefinition<readonly unknown[], unknown> {
  return defineWorkflow(
    `it.upgrade.${name}`,
    async (ctx) => {
      let votes = 0;
      ctx.setSignalHandler(vote, (amount) => {
        votes += amount;
      });
      return await run(ctx, (needed) => () => votes >= needed);
    },
    { signals: [vote, approve] },
  ) as unknown as WorkflowDefinition<readonly unknown[], unknown>;
}

/** Each run gets one vote before the upgrade, and two after it. */
export const upgraded: Record<string, WorkflowDefinition<readonly unknown[], unknown>> = {
  'a condition': voting('condition', async (ctx, reached) => {
    await ctx.condition('three', reached(3));
    return await ctx.activity(work, 'after');
  }),
  'a condition with a time limit': voting('time-limit', async (ctx, reached) => [
    await ctx.condition('three', reached(3), { timeout: 600 }),
    await ctx.activity(work, 'after'),
  ]),
  'a race of a condition and a timer': voting('race', async (ctx, reached) => {
    const race = await ctx.race({ approved: ctx.condition('three', reached(3)), late: ctx.sleep(600) });
    race.cancelLosers();
    return [race.key, await ctx.activity(work, 'after')];
  }),
  'a condition beside an activity': voting('beside', async (ctx, reached) => {
    const open = ctx.condition('three', reached(3));
    const one = await ctx.activity(work, 'one');
    return [one, await open, await ctx.activity(work, 'after')];
  }),
  'all of two conditions in a scope': voting('scope', async (ctx, reached) =>
    await ctx.cancellationScope(async () => {
      await ctx.all([ctx.condition('two', reached(2)), ctx.condition('three', reached(3))]);
      return await ctx.activity(work, 'after');
    }),
  ),
  'conditions that are true at once, then one that is not': voting('true-at-once', async (ctx, reached) => {
    await ctx.condition('none', reached(0));
    const race = await ctx.race({ now: ctx.condition('now', reached(0)), late: ctx.sleep(600) });
    const all = await ctx.all([ctx.condition('a', reached(0)), ctx.condition('b', reached(0))]);
    const noted = await ctx.sideEffect(() => 'noted');
    await ctx.condition('three', reached(3));
    return [race.key, all, noted, await ctx.activity(work, 'after')];
  }),
  'a condition that became true before the upgrade': voting('earlier', async (ctx, reached) => {
    await ctx.condition('one', reached(1));
    const one = await ctx.activity(work, 'one');
    const race = await ctx.race({ approved: ctx.condition('three', reached(3)), late: ctx.sleep(600) });
    return [one, race.key];
  }),
  // Server 3.76.0 recorded the scope before the vote that led to it.
  'a scope after a condition': voting('condition-then-scope', async (ctx, reached) => {
    await ctx.condition('one', reached(1));
    return await ctx.cancellationScope(async () => [await ctx.condition('three', reached(3)), await ctx.activity(work, 'after')]);
  }),
  'a scope after a signal': voting('signal-then-scope', async (ctx, reached) => {
    await ctx.waitForSignal(approve);
    return await ctx.cancellationScope(async () => [await ctx.condition('two', reached(2)), await ctx.activity(work, 'after')]);
  }),
  // SDK 0.6.2 sent these waits although a signal was there: it had gone to the wait that the scope gave up.
  'waits for a signal whose first wait was given up': defineWorkflow(
    'wait-one',
    async (ctx) => {
      try {
        await ctx.cancellationScope(async (scope) => {
          scope.cancel('x');
          await scope.waitForSignal(given);
        });
      } catch (error) {
        if (!(error instanceof CancelledError)) {
          throw error;
        }
      }
      await ctx.activity(act, 1);
      const got = [(await ctx.waitForSignal(given))[0], (await ctx.waitForSignal(given))[0]];
      await ctx.activity(act, got.join());
      await ctx.sleep(24);
      return JSON.stringify(got);
    },
    { signals: [given] },
  ) as unknown as WorkflowDefinition<readonly unknown[], unknown>,
};
