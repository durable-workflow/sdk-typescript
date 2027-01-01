// The run's cancellation is delivered at one wait. Every other step of the run
// that was open then goes on, but each await of it gives the cancellation, in
// the cleanup too. A step that had ended keeps its end.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, type WorkflowContext } from '../../src/index.ts';
import { drive, type History } from './support.ts';

const slow = defineActivity<[], string>('test.slow');
const quick = defineActivity<[], string>('test.quick');
const go = defineSignal<[]>('test.go');

const ended = async (step: PromiseLike<unknown>): Promise<string> => {
  try {
    return String(await step);
  } catch (error) {
    return error instanceof CancelledError ? 'cancelled' : 'failed';
  }
};
const activities = ({ events }: History, type: string): number[] =>
  events.filter(({ event_type: kind, payload }) => kind === 'ActivityScheduled' && payload['activity_type'] === type).map(({ payload }) => payload['sequence'] as number);
const complete = (type: string) => (h: History) => h.complete(activities(h, type).at(-1) as number, 'done');

/** Starts a step and loses it out of sight; then the run is cancelled at the sleep, and two cleanups ask for the step. */
const workflow = (begin: (ctx: WorkflowContext) => Promise<{ step: PromiseLike<unknown> }>) =>
  defineWorkflow(
    'test.run-cancelled',
    async (ctx) => {
      const { step } = await begin(ctx);
      const said = [`sleep ${await ended(ctx.sleep(600))}`];
      said.push(`first ${await ended(step)}`);
      await ctx.cancellationScope(
        async (shielded) => {
          said.push(`shielded ${await ended(step)}`, `cleanup ${await shielded.activity(quick)}`, `again ${await ended(step)}`);
        },
        { shieldParent: true },
      );
      return said;
    },
    { signals: [go] },
  );

const started = workflow(async (ctx) => {
  const step = ctx.activity(slow);
  step.ignore();
  return { step };
});
const lost = workflow(async (ctx) => {
  const step = ctx.activity(slow);
  await ctx.race({ timer: ctx.sleep(1), step });
  return { step };
});
const decide = (h: History) => {
  const timer = h.events.find(({ event_type: kind }) => kind === 'TimerScheduled')?.payload['sequence'] as number;
  h.fire(timer).resolve(timer);
};
const cancel = (h: History) => h.requestRunCancellation();

for (const mode of ['warm', 'cold'] as const) {
  describe(`a step that was open when the run's cancellation was delivered (${mode})`, () => {
    for (const [name, definition, first] of [
      ['a step', started, []],
      ['the loser of a race', lost, [decide]],
    ] as const) {
      for (const [when, later] of [
        ['is still open', [complete('test.quick')]],
        ['ends during the cleanup', [(h: History) => (complete('test.slow')(h), complete('test.quick')(h))]],
      ] as const) {
        test(`${name} gives the cancellation at every await; it ${when}`, async () => {
          const { results } = await drive(definition, [...first, cancel, ...later], undefined, mode);
          const last = results.at(-1);
          assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['sleep cancelled', 'first cancelled', 'shielded cancelled', 'cleanup done', 'again cancelled']);
        });
      }

      test(`${name} that had ended before keeps its end`, async () => {
        const { results } = await drive(definition, [...first, complete('test.slow'), cancel, complete('test.quick')], undefined, mode);
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['sleep cancelled', 'first done', 'shielded done', 'cleanup done', 'again done']);
      });
    }

    test('a group and a child workflow give the cancellation too', async () => {
      const definition = defineWorkflow('test.run-cancelled-group', async (ctx) => {
        const group = ctx.all([ctx.activity(slow), ctx.activity(slow)]);
        const child = ctx.child('test.child');
        group.ignore();
        child.ignore();
        return [await ended(ctx.sleep(600)), await ended(group), await ctx.activity(quick), await ended(child), await ended(group)];
      });
      const { results } = await drive(definition, [cancel, complete('test.quick')], undefined, mode);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['cancelled', 'cancelled', 'done', 'cancelled', 'cancelled']);
    });
  });
}
