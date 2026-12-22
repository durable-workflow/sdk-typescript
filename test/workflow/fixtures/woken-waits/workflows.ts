// The workflows of the histories in sdk-0.4.3*.json. A signal wakes a
// condition wait that still doesn't hold, so the wait opens again at a later
// sequence, and then the scope or the run is cancelled.
// woken-waits.test.ts replays the histories.

import { defineActivity, defineSignal, defineWorkflow, type WorkflowDefinition, type WorkflowContext, type ScopeContext } from '../../../../src/index.ts';

export const step = defineActivity<[], string>('woken.step');
/** Cancels the scope. */
export const stop = defineSignal<[]>('woken.stop');
/** Wakes the wait and changes nothing. */
export const poke = defineSignal<[]>('woken.poke');

const waits: Record<string, (scope: ScopeContext | WorkflowContext) => PromiseLike<unknown>> = {
  plain: (scope) => scope.condition('open', () => false),
  timeout: (scope) => scope.condition('open', () => false, { timeout: 600 }),
  'after-held': async (scope) => {
    await scope.condition('held', () => true);
    await scope.condition('open', () => false);
  },
};

const definitions: Array<[string, WorkflowDefinition<readonly unknown[], unknown>]> = [];
for (const [name, wait] of Object.entries(waits)) {
  const scoped = `woken.scope.${name}`;
  const whole = `woken.run.${name}`;
  definitions.push(
    [
      scoped,
      defineWorkflow(
        scoped,
        async (ctx) => {
          ctx.setSignalHandler(poke, () => undefined);
          const inScope = await ctx.cancellationScope(async (scope) => {
            ctx.setSignalHandler(stop, () => scope.cancel('stop'));
            return await Promise.resolve(wait(scope)).then(
              () => 'finished',
              (error: unknown) => (error as Error).name,
            );
          });
          return { inScope, after: await ctx.activity(step) };
        },
        { signals: [stop, poke] },
      ) as WorkflowDefinition<readonly unknown[], unknown>,
    ],
    [
      whole,
      defineWorkflow(
        whole,
        async (ctx) => {
          ctx.setSignalHandler(poke, () => undefined);
          try {
            await wait(ctx);
          } catch (error) {
            // Keeps the run open after the delivery.
            await ctx.sleep(8);
            throw error;
          }
          return 'finished';
        },
        { signals: [stop, poke] },
      ) as WorkflowDefinition<readonly unknown[], unknown>,
    ],
  );
}

export const wokenWaits = new Map(definitions);
