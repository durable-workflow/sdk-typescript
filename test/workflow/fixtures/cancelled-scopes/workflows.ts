// The workflows of the histories in sdk-0.4.3.json. Each cancels a scope and
// then makes calls in it. In SDK 0.4.3 and earlier, a group or a selection
// there blocked the run. group-settling.test.ts replays the histories.

import { defineActivity, defineSignal, defineWorkflow, type ScopeContext, type WorkflowDefinition } from '../../../../src/index.ts';

export const step = defineActivity<[], string>('cancelled.step');
export const stop = defineSignal<[]>('cancelled.stop');

const bodies: Record<string, (scope: ScopeContext) => PromiseLike<unknown>> = {
  'cancelled.nothing': async () => 'nothing',
  'cancelled.one-call': async (scope) => scope.activity(step),
  'cancelled.calls-in-a-row': async (scope) => {
    await scope.activity(step).catch(() => undefined);
    await scope.condition('held', () => true);
    await scope.sleep(5);
  },
  'cancelled.nested-scope': async (scope) => scope.cancellationScope(async (inner) => inner.activity(step)),
  'cancelled.held-group': async (scope) => scope.all([scope.condition('held', () => true), scope.condition('other', () => true)]),
  'cancelled.empty-group': async (scope) => scope.all([]),
  'cancelled.all': async (scope) => scope.all([scope.activity(step), scope.sleep(5)]),
  'cancelled.all-branches': async (scope) => scope.all([(m) => m.activity(step), (m) => m.sleep(5)]),
  'cancelled.all-settled': async (scope) => scope.allSettled([scope.condition('held', () => true), scope.activity(step)]).then((settled) => settled.map((entry) => entry.status)),
  'cancelled.race': async (scope) => scope.race({ work: scope.activity(step), timer: scope.sleep(5) }),
  'cancelled.any': async (scope) => scope.any({ work: scope.activity(step), timer: scope.sleep(5) }),
};

export const cancelledScopes = new Map(
  Object.entries(bodies).map(([name, body]): [string, WorkflowDefinition<readonly unknown[], unknown>] => [
    name,
    defineWorkflow(
      name,
      async (ctx) => {
        const inScope = await ctx.cancellationScope(async (scope) => {
          ctx.setSignalHandler(stop, () => scope.cancel('stop'));
          // A group that is waiting when the scope is cancelled.
          await scope.all([scope.sleep(600), scope.sleep(601)]).catch(() => undefined);
          return await Promise.resolve(body(scope)).then(
            (value) => ({ value: value ?? null }),
            (error: unknown) => ({ error: (error as Error).name }),
          );
        });
        return { inScope, after: await ctx.activity(step) };
      },
      { signals: [stop] },
    ) as WorkflowDefinition<readonly unknown[], unknown>,
  ]),
);
