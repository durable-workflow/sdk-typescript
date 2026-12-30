// A race is decided, and the task cancels its loser. The loser ends by itself
// before the Server has the task's steps, so history has nothing for that
// cancellation. The same task then delivers a scope's cancellation and reads
// history again: the missing event is no change of the workflow's code.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { defineActivity, defineWorkflow, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { History, options } from './support.ts';

const slow = defineActivity<[], string>('test.slow');
const meanwhile = defineActivity<[], string>('test.meanwhile');

const definition = defineWorkflow('test.loser-ended', async (ctx) => {
  const seen: string[] = [];
  await ctx
    .cancellationScope(async (scope) => {
      const race = ctx.race({ slow: ctx.activity(slow), limit: ctx.sleep(1) });
      scope.cancel('enough');
      seen.push(String((await race).key));
      race.cancelLosers().ignore();
      seen.push(await ctx.localActivity(meanwhile));
      await scope.sleep(600);
    })
    .catch((error: unknown) => seen.push((error as Error).name));
  return seen;
});

for (const ends of [true, false]) {
  test(`the loser ${ends ? 'ends by itself' : 'still runs'} when its cancellation arrives`, async () => {
    const history = new History({ whole: true });
    const recorded = (type: string): number => history.events.find(({ event_type }) => event_type === type)?.payload['sequence'] as number;
    const routes: WorkflowTaskRoutes = {
      ...stubRoutes(),
      openScope: (request) => {
        history.record([{ kind: 'route', route: 'cancellation-scopes/open', scope_id: 'scope-1', ...request }]);
        return { scope_id: 'scope-1' };
      },
      checkpoint: ({ start_sequence, commands }) => {
        let next = start_sequence;
        const steps = commands.map((command) => ({ sequence: command.type === 'cancel_selection_operation' ? null : next++, command }));
        history.record([{ kind: 'route', route: 'cancellation-scopes/checkpoint', start_sequence, commands: steps }]);
      },
      deliverScope: ({ sequence, scope_id, call_kind }) => {
        history.record([{ kind: 'route', route: 'cancellation-scopes/deliver', scope_id, sequence, call_kind }]);
      },
      recordedSince: (known) => history.events.slice(known),
      runLocalActivity: async () => {
        if (ends) {
          history.complete(recorded('ActivityScheduled'), 'slow');
        }
        return { outcome: 'completed', result: 'meanwhile', attempts: [{ attempt_id: 'a', attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }] };
      },
    };
    const run = new WorkflowRun(definition, options());
    try {
      history.record((await run.activate(history.events.slice(), history.handOut(), routes)).steps.filter(({ kind }) => kind !== 'route'));
      history.fire(recorded('TimerScheduled')).resolve(recorded('TimerScheduled'));
      const result = await run.activate(history.events.slice(), history.handOut(), routes);
      assert.equal(result.outcome, 'completed', JSON.stringify(result));
      assert.deepEqual(result.outcome === 'completed' && result.result, ['limit', 'meanwhile', 'CancelledError']);
      assert.equal(history.events.some(({ event_type: type }) => type === 'SelectionOperationCancelled'), !ends);
      assert.equal((await replay(definition, history.events)).outcome, 'completed');
    } finally {
      run.dispose();
    }
  });
}
