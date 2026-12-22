// The workflows of the histories in sdk-*.json. Each run was cancelled before
// its first workflow task, or, for the `next` ones, between two steps.
// cancelled-first.test.ts replays the histories.

import { defineActivity, defineSignal, defineWorkflow, type WorkflowContext, type WorkflowDefinition } from '../../../../src/index.ts';

export const step = defineActivity<[], string>('woken.step');
export const stop = defineSignal<[]>('woken.stop');
export const poke = defineSignal<[]>('woken.poke');
export const child = defineWorkflow('cancelled.child', async (ctx) => {
  await ctx.sleep(600);
  return 'child';
});

const waits: Record<string, (ctx: WorkflowContext) => PromiseLike<unknown>> = {
  activity: (ctx) => ctx.activity(step),
  timer: (ctx) => ctx.sleep(600),
  child: (ctx) => ctx.child(child),
  condition: (ctx) => ctx.condition('open', () => false),
  'timed-condition': (ctx) => ctx.condition('open', () => false, { timeout: 600 }),
  signal: (ctx) => ctx.waitForSignal(poke),
  group: (ctx) => ctx.all([ctx.activity(step), ctx.sleep(600), ctx.sleep(700)]),
  children: (ctx) => ctx.all([ctx.child(child), ctx.child(child)]),
  race: (ctx) => ctx.race({ work: ctx.activity(step), timeout: ctx.sleep(600) }),
  'side-effect': async (ctx) => {
    await ctx.sideEffect(() => 1);
    await ctx.condition('open', () => false);
  },
};

export const cancelledFirst = new Map<string, WorkflowDefinition<readonly unknown[], unknown>>();
for (const place of ['first', 'next']) {
  for (const [name, wait] of Object.entries(waits)) {
    const type = `cancelled.${place}.${name}`;
    cancelledFirst.set(
      type,
      defineWorkflow(
        type,
        async (ctx) => {
          try {
            if (place === 'next') {
              await ctx.sleep(4);
            }
            await wait(ctx);
          } catch (error) {
            await ctx.sleep(1);
            await ctx.sleep(1);
            throw error;
          }
          return 'finished';
        },
        { signals: [stop, poke] },
      ) as WorkflowDefinition<readonly unknown[], unknown>,
    );
  }
}
