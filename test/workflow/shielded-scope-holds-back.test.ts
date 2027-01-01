// A scope with `shieldParent` holds back what is cancelled around it, also
// while its body awaits a step that was started outside. The step goes on and
// gives its own end, and the cancellation arrives after the scope.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { drive, type History } from './support.ts';

const slow = defineActivity<[], string>('test.slow');
const quick = defineActivity<[], string>('test.quick');
const stop = defineSignal<[]>('test.stop');

const forms: Record<string, (ctx: WorkflowContext | ScopeContext) => Promise<{ step: PromiseLike<unknown> }>> = {
  'a step': async (ctx) => {
    const step = ctx.activity(slow);
    step.ignore();
    return { step };
  },
  'the loser of a race': async (ctx) => {
    const step = ctx.activity(slow);
    await ctx.race({ timer: ctx.sleep(1), step });
    return { step };
  },
};

/** A shielded scope that awaits the step, and another step after it. */
const awaits = async (ctx: WorkflowContext | ScopeContext, { step }: { step: PromiseLike<unknown> }, said: string[], waits: boolean): Promise<void> => {
  await ctx.cancellationScope(
    async (shielded) => {
      if (waits) {
        await shielded.sleep(3); // nothing awaits the step yet, and still it isn't stopped
      }
      said.push(`step ${String(await step)}`);
      said.push(`cleanup ${await shielded.activity(quick)}`);
    },
    { shieldParent: true },
  );
  await ctx.sleep(600);
  said.push('went on');
};

const sequenceOf = ({ events }: History, kind: string, type?: string): number =>
  events.find(({ event_type, payload }) => event_type === kind && (type === undefined || payload['activity_type'] === type))?.payload['sequence'] as number;
const complete = (type: string) => (h: History) => h.complete(sequenceOf(h, 'ActivityScheduled', type), 'done');
const delivered = ({ events }: History, kind: string): number => events.findIndex(({ event_type: type }) => type === kind);

for (const mode of ['warm', 'cold'] as const) {
  describe(`a shielded scope awaits a step from outside (${mode})`, () => {
    for (const [form, begin] of Object.entries(forms)) for (const waits of [false, true]) {
      const name = waits ? `${form}, after a wait` : form;
      const then = waits ? [(h: History) => h.fire(h.events.findLast(({ event_type: type }) => type === 'TimerScheduled')?.payload['sequence'] as number)] : [];
      const first = form === 'a step' ? [] : [(h: History) => h.fire(sequenceOf(h, 'TimerScheduled')).resolve(sequenceOf(h, 'TimerScheduled'))];

      test(`${name}: the cancellation of the run comes after it`, async () => {
        const definition = defineWorkflow('test.held-from-run', async (ctx) => {
          const said: string[] = [];
          try {
            await awaits(ctx, await begin(ctx), said, waits);
          } catch (error) {
            assert.ok(error instanceof CancelledError);
            said.push('cancelled');
          }
          return said;
        });
        const { results, history } = await drive(definition, [...first, (h) => h.requestRunCancellation(), ...then, complete('test.slow'), complete('test.quick')], undefined, mode);
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['step done', 'cleanup done', 'cancelled']);
        assert.ok(delivered(history, 'CooperativeCancellationDelivered') > history.events.findLastIndex(({ event_type: type }) => type === 'ActivityCompleted'));
      });

      test(`${name}: the cancellation of the scope around it comes after it`, async () => {
        const definition = defineWorkflow(
          'test.held-from-scope',
          async (ctx) => {
            const said: string[] = [];
            await ctx
              .cancellationScope(async (outer) => {
                ctx.setSignalHandler(stop, () => outer.cancel('stop'));
                await awaits(outer, await begin(outer), said, waits);
              })
              .catch(() => said.push('cancelled'));
            return said;
          },
          { signals: [stop] },
        );
        const { results, history } = await drive(definition, [...first, (h) => h.signal('test.stop', []), ...then, complete('test.slow'), complete('test.quick')], undefined, mode);
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['step done', 'cleanup done', 'cancelled']);
        assert.ok(delivered(history, 'CancellationScopeDelivered') > history.events.findLastIndex(({ event_type: type }) => type === 'ActivityCompleted'));
      });
    }
  });
}
