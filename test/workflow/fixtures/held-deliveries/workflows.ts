// The workflows whose histories `sdk-*.json` holds. A run waits for an
// activity or a child with the policy `wait_cancellation_completed` and is
// cancelled.

import { CancelledError, defineActivity, defineWorkflow, withActivityOptions, type WorkflowContext } from '../../../../src/index.ts';

export const clean = defineActivity<[], string>('held.clean');
export const slow = withActivityOptions(defineActivity<[], string>('held.slow'), { cancellationPolicy: 'wait_cancellation_completed' });

export const child = defineWorkflow('held.child', async (ctx) => {
  await ctx.sleep(600);
});

const waits: Record<string, (ctx: WorkflowContext) => PromiseLike<unknown>> = {
  activity: (ctx) => ctx.activity(slow),
  child: (ctx) => ctx.child(child, { cancellationPolicy: 'wait_cancellation_completed' }),
  group: (ctx) => ctx.all([ctx.activity(slow), ctx.sleep(600), ctx.activity(slow)]),
  race: (ctx) => ctx.race({ work: ctx.activity(slow), timeout: ctx.sleep(600) }),
};

export const held = defineWorkflow('held.flow', async (ctx, kind: string, cleanUp: string) => {
  const wait = waits[kind] as (ctx: WorkflowContext) => PromiseLike<unknown>;
  if (cleanUp === 'saga') {
    return await ctx.saga().run(async (saga) => {
      saga.addCompensation(clean);
      return await wait(ctx);
    });
  }
  try {
    return await wait(ctx);
  } catch (error) {
    if (error instanceof CancelledError && error.scopeId === 'root') {
      await ctx.activity(clean);
    }
    throw error;
  }
});
