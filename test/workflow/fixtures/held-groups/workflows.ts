// The workflows of the histories in sdk-0.4.2.json. SDK 0.4.2 and earlier
// finished a group at once, with one value, when its first member was a
// condition that already held. group-settling.test.ts replays the histories.

import { defineActivity, defineSignal, defineWorkflow, type WorkflowContext, type WorkflowDefinition } from '../../../../src/index.ts';

export const step = defineActivity<[], string>('held.step');
export const stop = defineSignal<[]>('held.go');

type State = { signals: number };
const holds = (ctx: WorkflowContext, key = 'held') => ctx.condition(key, () => true);

const bodies: Record<string, (ctx: WorkflowContext, state: State) => Promise<unknown>> = {
  'held.all.wait-then-timer': async (ctx, state) => {
    const values = await ctx.all([holds(ctx), ctx.condition('go', () => state.signals > 0)]);
    await ctx.sleep(3600);
    return values.length;
  },
  'held.all.activity-then-activity': async (ctx) => {
    const values = await ctx.all([holds(ctx), ctx.activity(step)]);
    await ctx.activity(step);
    await ctx.sleep(3600);
    return values.length;
  },
  'held.all-settled.timer-then-activity': async (ctx) => {
    const values = await ctx.allSettled([holds(ctx), ctx.sleep(3600)]);
    await ctx.activity(step);
    await ctx.sleep(3600);
    return values.length;
  },
  'held.all.every-member-then-branch': async (ctx) => {
    const values = await ctx.all([holds(ctx), holds(ctx, 'other')]);
    if (values.length === 2) {
      await ctx.activity(step);
    }
    await ctx.sleep(3600);
    return values.length;
  },
  'held.all.every-member-then-timer': async (ctx) => {
    const values = await ctx.all([holds(ctx), holds(ctx, 'other')]);
    await ctx.sleep(3600);
    return values.length;
  },
  'held.all.earlier-timer': async (ctx) => {
    const timer = ctx.sleep(3600);
    const values = await ctx.all([holds(ctx), ctx.activity(step)]);
    await timer;
    return values.length;
  },
  'held.all.middle': async (ctx) => {
    const values = await ctx.all([ctx.activity(step), holds(ctx), ctx.sleep(1)]);
    await ctx.sleep(3600);
    return values.length;
  },
  'held.all.last': async (ctx) => {
    const values = await ctx.all([ctx.activity(step), holds(ctx)]);
    await ctx.sleep(3600);
    return values.length;
  },
  'held.all-settled.last': async (ctx) => {
    const values = await ctx.allSettled([ctx.activity(step), holds(ctx)]);
    await ctx.sleep(3600);
    return values.length;
  },
  'held.race.first': async (ctx) => {
    const won = await ctx.race({ held: holds(ctx), timer: ctx.sleep(60) });
    await ctx.activity(step);
    await ctx.sleep(3600);
    return won.key;
  },
  'held.race.last': async (ctx) => {
    const won = await ctx.race({ timer: ctx.sleep(60), held: holds(ctx) });
    await ctx.activity(step);
    await ctx.sleep(3600);
    return won.key;
  },
};

export const heldGroups = new Map(
  Object.entries(bodies).map(([name, body]): [string, WorkflowDefinition<readonly unknown[], unknown>] => [
    name,
    defineWorkflow(
      name,
      async (ctx) => {
        const state = { signals: 0 };
        ctx.setSignalHandler(stop, () => {
          state.signals++;
        });
        return body(ctx, state);
      },
      { signals: [stop] },
    ) as WorkflowDefinition<readonly unknown[], unknown>,
  ]),
);
