// A task delivers the cancellation of a scope at a step that is still running,
// and at the same moment another step ends that the workflow waits for. History
// has that end before the delivery, so the workflow goes on from it first. What
// it then starts in the cancelled scope is never sent: the Server admits no
// step to a scope whose cancellation was delivered.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { drive, History } from './support.ts';

const work = defineActivity<[string], string>('test.work');

describe('a step starts in a scope whose cancellation was delivered just before', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const what of ['a step', 'a group', 'a scope'] as const) {
      test(`${what} (${mode})`, async () => {
        const definition = defineWorkflow('test.step-behind-delivery', async (ctx) => {
          const seen: string[] = [];
          const note = async (name: string, step: PromiseLike<unknown>): Promise<void> => {
            seen.push(`${name} ${String(await Promise.resolve(step).catch((error: Error) => error.name))}`);
          };
          await ctx
            .cancellationScope(async (outer) => {
              outer.activity(work, 'left').ignore();
              await outer.sleep(1);
              outer.cancel('enough');
              await outer.cancellationScope(async (inner) => note('kept', inner.activity(work, 'kept')), { shieldParent: true });
              await note(
                'behind',
                what === 'a step'
                  ? outer.activity(work, 'behind')
                  : what === 'a group'
                    ? outer.all([outer.activity(work, 'behind'), outer.activity(work, 'behind')])
                    : outer.cancellationScope(async (inner) => inner.activity(work, 'behind')),
              );
            })
            .catch(() => undefined);
          await note('after', ctx.activity(work, 'after'));
          return seen.join(', ');
        });
        const history = new History({ whole: true });
        history.onDelivery = (_, sequence) => {
          const kept = history.events.findLast(({ event_type: type }) => type === 'ActivityScheduled');
          assert.notEqual(kept?.payload['sequence'], sequence);
          history.complete(kept?.payload['sequence'] as number, 'done');
        };
        const finish = (h: History): unknown => h.complete(h.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number, 'done');
        const { results } = await drive(definition, [(h) => h.fire(3), () => undefined, finish], undefined, mode, undefined, history);
        const last = results.at(-1);
        assert.ok(history.events.some(({ event_type: type }) => type === 'CancellationScopeDelivered'));
        assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), 'kept done, behind CancelledError, after done');
        const sent = history.events.filter(({ event_type: type }) => type === 'ActivityScheduled').length;
        assert.equal(sent, 3, 'left, kept and after');
        assert.equal((await replay(definition, history.events)).outcome, 'completed');
      });
    }
  }
});
