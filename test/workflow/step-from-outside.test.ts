// A workflow starts a step, opens a cancellation scope and awaits the step in
// it. The scope's cancellation arrives at that await at once. The step goes on,
// and a later await gives its own end.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, type WorkflowContext } from '../../src/index.ts';
import { drive, type History } from './support.ts';

const slow = defineActivity<[], string>('test.slow');
const stop = defineSignal<[]>('test.stop');

interface Form {
  /** Starts the step in the run. */
  readonly start: (ctx: WorkflowContext) => PromiseLike<unknown>;
  /** The step's sequences. */
  readonly steps: readonly [first: number, span: number];
  readonly end: (history: History) => unknown;
  readonly value: unknown;
}

const forms: Record<string, Form> = {
  activity: { start: (ctx) => ctx.activity(slow), steps: [1, 1], end: (h) => h.complete(1, 'done'), value: 'done' },
  timer: { start: (ctx) => ctx.sleep(600), steps: [1, 1], end: (h) => h.fire(1), value: undefined },
  'a condition with a time limit': { start: (ctx) => ctx.condition('never', () => false, { timeout: 600 }), steps: [1, 1], end: (h) => h.conditionTimeout(1), value: false },
  'a group': { start: (ctx) => ctx.all([ctx.activity(slow)]), steps: [1, 1], end: (h) => h.complete(1, 'done'), value: ['done'] },
};

const definition = (start: Form['start'], inside: (ctx: WorkflowContext, wait: () => Promise<void>) => Promise<unknown>) =>
  defineWorkflow(
    'test.step-from-outside',
    async (ctx) => {
      const said: unknown[] = [];
      const step = start(ctx);
      const wait = async () => {
        try {
          said.push((await step) ?? 'slept');
        } catch (error) {
          said.push((error as Error).name);
        }
      };
      await inside(ctx, wait);
      await wait();
      return said;
    },
    { signals: [stop] },
  );

const inCancelledScope = (ctx: WorkflowContext, wait: () => Promise<void>) =>
  ctx.cancellationScope(async (scope) => {
    ctx.setSignalHandler(stop, () => scope.cancel('stop'));
    await wait();
  });

for (const mode of ['warm', 'cold'] as const) {
  describe(`a step from outside in a cancelled scope (${mode})`, () => {
    for (const [name, { start, steps: [first, span], end, value }] of Object.entries(forms)) {
      const given = [value === undefined ? 'slept' : value];
      test(`${name}: the cancellation arrives at once, and the step goes on`, async () => {
        const { results } = await drive(definition(start, inCancelledScope), [(h) => h.signal('test.stop', []), () => undefined, end], undefined, mode);
        const delivery = results.flatMap(({ steps }) => steps).find((step) => step.kind === 'route' && step.route === 'cancellation-scopes/deliver');
        assert.deepEqual(delivery, { kind: 'route', route: 'cancellation-scopes/deliver', scope_id: 'scope-1', sequence: 4, call_kind: 'selection_handle', operation_sequence: first, operation_sequence_span: span });
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['CancelledError', ...given]);
      });

      test(`${name}: it ends before the delivery, and a later await gives that`, async () => {
        const { results } = await drive(definition(start, inCancelledScope), [(h) => h.signal('test.stop', []), end], undefined, mode);
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['CancelledError', ...given]);
      });
    }

    test('a scope in it that is shielded holds the cancellation back', async () => {
      const inside = (ctx: WorkflowContext, wait: () => Promise<void>) =>
        ctx.cancellationScope(async (scope) => {
          ctx.setSignalHandler(stop, () => scope.cancel('stop'));
          await scope.cancellationScope(wait, { shieldParent: true });
        });
      const { results } = await drive(definition((ctx) => ctx.activity(slow), inside), [(h) => h.signal('test.stop', []), () => undefined, (h) => h.complete(1, 'done')], undefined, mode);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['done', 'done']);
    });

    test('each of two awaits in the scope gets the cancellation', async () => {
      const inside = (ctx: WorkflowContext, wait: () => Promise<void>) => inCancelledScope(ctx, async () => void (await Promise.all([wait(), wait()])));
      const { results } = await drive(definition((ctx) => ctx.activity(slow), inside), [(h) => h.signal('test.stop', []), () => undefined, (h) => h.complete(1, 'done')], undefined, mode);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['CancelledError', 'CancelledError', 'done']);
    });

    test('a scope never waits for two steps from outside: the task is refused', async () => {
      const two = defineWorkflow('test.two-from-outside', async (ctx) => {
        const [first, second] = [ctx.activity(slow), ctx.activity(slow)];
        await ctx.cancellationScope(async () => void (await Promise.allSettled([first, second])));
      });
      const { results } = await drive(two, [], undefined, mode);
      const last = results.at(-1);
      assert.equal(last?.outcome === 'refused' ? last.refusal?.kind : last, 'ungrouped_concurrent_await');
    });

    test('code beside the scope keeps an await that it began first', async () => {
      const beside = defineWorkflow(
        'test.beside',
        async (ctx) => {
          const step = ctx.activity(slow);
          const own = step.then((value) => value);
          const scope = ctx.cancellationScope(async (inner) => {
            ctx.setSignalHandler(stop, () => inner.cancel('stop'));
            await step;
          });
          const ends = await Promise.allSettled([own, scope]);
          return ends.map((end) => (end.status === 'fulfilled' ? end.value : (end.reason as Error).name));
        },
        { signals: [stop] },
      );
      const { results } = await drive(beside, [(h) => h.signal('test.stop', []), () => undefined, (h) => h.complete(1, 'done')], undefined, mode);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['done', 'CancelledError']);
    });

    test('code beside the scope keeps its own await', async () => {
      const inside = async (ctx: WorkflowContext, wait: () => Promise<void>) => Promise.all([wait(), inCancelledScope(ctx, wait)]);
      const { results } = await drive(definition((ctx) => ctx.activity(slow), inside), [(h) => h.signal('test.stop', []), () => undefined, (h) => h.complete(1, 'done')], undefined, mode);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['CancelledError', 'done', 'done']);
    });
  });
}
