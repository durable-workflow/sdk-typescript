// A workflow starts a step, opens a cancellation scope and awaits the step in
// it. The scope's cancellation arrives at that await at once. The step goes on,
// and a later await gives its own end.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, type DurablePromise, type WorkflowContext } from '../../src/index.ts';
import { drive, History } from './support.ts';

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

const nameOf = (error: unknown): string => (error as Error).name;
const endOf = (end: PromiseSettledResult<unknown>): unknown => (end.status === 'fulfilled' ? end.value : nameOf(end.reason));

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

    for (const [name, beside, expected] of [
      ['an await after the scope gives the end of the step', async (step, scope) => [await scope().then(String, nameOf), await step.then(String, nameOf)], ['CancelledError', 'done']],
      [
        'an await that began before the scope gives it too',
        (step, scope) => {
          const own = step.then(String, nameOf);
          return Promise.all([scope().then(String, nameOf), own]);
        },
        ['CancelledError', 'done'],
      ],
      // `Promise.all` begins its awaits after the scope has opened, in either order.
      ['Promise.allSettled([step, scope]) gives the cancellation for both', async (step, scope) => (await Promise.allSettled([step, scope()])).map(endOf), ['CancelledError', 'CancelledError']],
      ['Promise.all([step, scope]) gives the cancellation', (step, scope) => Promise.all([step, scope()]).then(String, nameOf), 'CancelledError'],
    ] as ReadonlyArray<[string, (step: DurablePromise<string>, scope: () => DurablePromise<void>) => Promise<unknown>, unknown]>) {
      test(`beside the scope: ${name}`, async () => {
        const workflow = defineWorkflow(
          'test.beside',
          async (ctx) => {
            const step = ctx.activity(slow);
            const scope = () =>
              ctx.cancellationScope(async (inner) => {
                ctx.setSignalHandler(stop, () => inner.cancel('stop'));
                await step;
              });
            return await beside(step, scope);
          },
          { signals: [stop] },
        );
        const { results } = await drive(workflow, [(h) => h.signal('test.stop', []), () => undefined, (h) => h.complete(1, 'done')], undefined, mode);
        const last = results.findLast(({ outcome }) => outcome === 'completed');
        assert.deepEqual(last?.outcome === 'completed' ? last.result : results, expected);
      });
    }

    test('the run is cancelled just before the delivery, and history fits afterwards', async () => {
      const history = new History();
      history.onDelivery = (scope) => void (scope !== null && history.requestRunCancellation());
      const { results } = await drive(definition((ctx) => ctx.activity(slow), inCancelledScope), [(h) => h.signal('test.stop', []), () => undefined], undefined, mode, undefined, history);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['CancelledError', 'CancelledError']);
    });

    test('code beside the scope keeps its own await', async () => {
      const inside = async (ctx: WorkflowContext, wait: () => Promise<void>) => Promise.all([wait(), inCancelledScope(ctx, wait)]);
      const { results } = await drive(definition((ctx) => ctx.activity(slow), inside), [(h) => h.signal('test.stop', []), () => undefined, (h) => h.complete(1, 'done')], undefined, mode);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['CancelledError', 'done', 'done']);
    });
  });
}
