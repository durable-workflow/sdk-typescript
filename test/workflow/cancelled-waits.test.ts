// Where a cancellation is delivered when the workflow has passed a condition
// that already held, which records nothing, and when a signal has woken a
// condition wait that still doesn't hold, which opens the wait again.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { drive } from './support.ts';

const step = defineActivity<[], string>('test.step');
const stop = defineSignal<[]>('test.stop');
const poke = defineSignal<[]>('test.poke');
const never = defineSignal<[]>('test.never');
const child = defineWorkflow('test.child', async () => 'child');

type Context = ScopeContext | WorkflowContext;

const waits: Record<string, (context: Context) => PromiseLike<unknown>> = {
  timer: (context) => context.sleep(600),
  activity: (context) => context.activity(step),
  child: (context) => context.child(child),
  signal: (context) => context.waitForSignal(never),
  condition: (context) => context.condition('open', () => false),
  'timed condition': (context) => context.condition('open', () => false, { timeout: 600 }),
};

function cancelled(place: 'run' | 'scope', held: number, wait: (context: Context) => PromiseLike<unknown>) {
  const body = async (context: Context): Promise<unknown> => {
    for (let index = 0; index < held; index++) {
      await context.condition(`held-${index}`, () => true);
    }
    return Promise.resolve(wait(context)).then(
      () => 'finished',
      (error: unknown) => (error as Error).name,
    );
  };
  return defineWorkflow(
    'test.cancelled-waits',
    async (ctx) => {
      ctx.setSignalHandler(poke, () => undefined);
      if (place === 'run') {
        const ended = await body(ctx);
        await ctx.sleep(1);
        return ended;
      }
      return ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('stop'));
        return body(scope);
      });
    },
    { signals: [stop, poke, never] },
  );
}

for (const mode of ['warm', 'cold'] as const) {
  describe(`a cancellation at a wait (${mode})`, () => {
    for (const [kind, wait] of Object.entries(waits)) {
      for (const held of [0, 1, 2]) {
        for (const pokes of [0, 2]) {
          const reopens = kind.includes('condition');
          const name = `${kind} after ${held} held conditions and ${pokes} other signals`;
          const script = Array.from({ length: pokes }, () => (h: { signal(name: string): unknown }) => h.signal('test.poke'));

          test(`run: ${name}`, async () => {
            const { results, history } = await drive(cancelled('run', held, wait), [...script, (h) => h.requestRunCancellation()], undefined, mode);
            const delivery = results.at(-1)?.steps.find((entry) => entry.kind === 'route');
            const expected = reopens ? 1 + pokes : 1;
            assert.equal((delivery as { sequence?: number } | undefined)?.sequence, expected, JSON.stringify(results.at(-1)));
            assert.equal(history.events.find((event) => event.event_type === 'CooperativeCancellationDelivered')?.payload['sequence'], expected);
          });

          test(`scope: ${name}`, async () => {
            // Handling the signal that cancels the scope wakes a condition wait too.
            const { results } = await drive(cancelled('scope', held, wait), [...script, (h) => h.signal('test.stop'), () => undefined], undefined, mode);
            const last = results.at(-1);
            assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'CancelledError');
            const delivery = results.flatMap((result) => result.steps).find((entry) => entry.kind === 'route' && entry.route === 'cancellation-scopes/deliver');
            // Sequence 1 opens the scope. The request takes a sequence before the last opening.
            assert.equal((delivery as { sequence?: number } | undefined)?.sequence, reopens ? 2 + pokes + 2 : 2);
          });
        }
      }
    }
  });
}
