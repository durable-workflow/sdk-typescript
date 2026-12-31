// A scope's cancellation was delivered in place of a step that the workflow was
// about to send, so history has the delivery under that step's number. If new
// code makes another step there, a replay must say so: the Server would refuse
// the steps that follow, and the run would stand still.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { defineActivity, defineWorkflow } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { drive, History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');

for (const [change, extra] of [
  ['in front of the wait', true],
  ['nowhere', false],
] as const) {
  test(`a step that new code adds ${change}`, async () => {
    let added = false;
    const definition = defineWorkflow('test.changed', async (ctx) => {
      const end = await ctx
        .cancellationScope(async (scope) => {
          scope.cancel('enough');
          await ctx.cancellationShield(() => ctx.sleep(1));
          if (added) {
            scope.activity(work, 'added').ignore();
          }
          return await scope.activity(work, 'late');
        })
        .catch((error: unknown) => (error as Error).name);
      return [end, await ctx.activity(work, 'after')];
    });
    const { results, history } = await drive(definition, [() => undefined, (h) => h.fire(3), () => undefined], options(), 'warm', undefined, new History({ whole: true }));
    assert.equal(results.at(-1)?.outcome, 'open');
    added = extra;
    // Also where the delivery is the last thing that history has: no later event gives the change away.
    const delivered = history.events.findLastIndex(({ event_type: type }) => type === 'CancellationScopeDelivered') + 1;
    for (const known of [history.events, history.events.slice(0, delivered)]) {
      const again = await replay(definition, known);
      assert.equal(again.outcome, extra ? 'nondeterminism' : 'open', JSON.stringify(again));
    }
  });
}
