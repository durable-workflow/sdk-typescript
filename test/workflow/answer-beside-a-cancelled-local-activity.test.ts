// A task brings an update, and the workflow calls a local activity in it. The
// answer stands behind the call then, and it isn't a step that follows. If the
// task also brings the run's cancellation, that takes the place of the local
// activity, which doesn't run.
//
// The SDK takes no local activity in a scope, in a group or beside another one,
// so the cancellation of a scope never takes its place. A query has no effect on the task. What a
// signal's handler starts waits behind the local activity like every step.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineUpdate, defineWorkflow, replay, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { drive, type History, options } from './support.ts';

const near = defineActivity<[], string>('test.near');
const clean = defineActivity<[], string>('test.clean');
const note = defineUpdate<[], string>('test.note');
const refused = defineUpdate<[], string>('test.refused');
const begin = defineSignal<[]>('test.begin');

/** The commands that the tasks sent, in a checkpoint or at their end. */
function sent(results: readonly ActivationResult[]): Array<Record<string, unknown>> {
  return results.flatMap(({ steps }) =>
    steps.flatMap((step) => {
      if (step.kind === 'command') {
        return [step.command];
      }
      return step.route === 'cancellation-scopes/checkpoint' ? (step.commands as Array<{ command: Record<string, unknown> }>).map(({ command }) => command) : [];
    }),
  );
}

const failureType = (result: ActivationResult): string | null | undefined => ('failure' in result ? result.failure.type : undefined);

async function check(mode: 'warm' | 'cold', call: (ctx: WorkflowContext) => Promise<unknown>, arrives: (history: History) => void, cleanup: 'activity' | 'scope' = 'activity') {
  let ran = 0;
  const definition = defineWorkflow(
    'test.answers',
    async (ctx) => {
      ctx.setUpdateHandler(note, () => 'noted');
      ctx.setUpdateHandler(refused, () => {
        throw new Error('no');
      });
      ctx.setSignalHandler(begin, () => {
        ctx.activity(near).ignore();
      });
      try {
        await call(ctx);
      } catch (error) {
        if (!(error instanceof CancelledError)) {
          throw error;
        }
        await (cleanup === 'scope' ? ctx.cancellationScope(async () => ctx.activity(clean), { shieldParent: true }) : ctx.activity(clean));
        throw error;
      }
    },
    { updates: [note, refused], signals: [begin] },
  ) as unknown as WorkflowDefinition<readonly unknown[], unknown>;
  const routes = {
    runLocalActivity: async () => {
      ran++;
      return { outcome: 'completed' as const, result: 'near', attempts: [{ attempt_id: 'a1', attempt_number: 1, outcome: 'completed' as const, duration_ms: 1, heartbeats: [] }] };
    },
  };
  const open = (history: History): number | undefined => history.events.findLast(({ event_type }) => event_type === 'ActivityScheduled')?.payload['sequence'] as number | undefined;
  const { results, history } = await drive(definition, [(h) => (open(h) === undefined ? undefined : h.complete(open(h) as number, 'clean'))], options({ routes }), mode, arrives);
  const again = await replay(definition, history.events);
  assert.deepEqual(again.steps, [], JSON.stringify(again));
  const commands = sent(results);
  assert.deepEqual(commands.filter(({ type, outcome }) => type === 'record_local_activity' && outcome === undefined), []);
  return { ran, commands, last: results.at(-1) as ActivationResult, history };
}

const answers = (commands: ReadonlyArray<Record<string, unknown>>): unknown[] => commands.map(({ type }) => type).filter((type) => type === 'complete_update' || type === 'fail_update');

for (const mode of ['warm', 'cold'] as const) {
  describe(`an answer behind the call of a local activity (${mode})`, () => {
    for (const [what, updates, expected] of [
      ['an update', ['test.note'], ['complete_update']],
      ['an update that fails', ['test.refused'], ['fail_update']],
      ['two updates', ['test.note', 'test.refused'], ['complete_update', 'fail_update']],
    ] as const) {
      const arrive = (history: History): void => {
        for (const update of updates) {
          history.update(update);
        }
      };
      for (const cleanup of ['activity', 'scope'] as const) {
        test(`${what} and the run's cancellation, and then a cleanup in ${cleanup === 'scope' ? 'a scope' : 'the run'}`, async () => {
          const { ran, commands, last, history } = await check(mode, (ctx) => ctx.localActivity(near), (h) => {
            arrive(h);
            h.requestRunCancellation('stop');
          }, cleanup);
          assert.equal(ran, 0);
          assert.deepEqual(answers(commands), expected);
          assert.equal(failureType(last), 'CancelledError', JSON.stringify(last));
          assert.ok(history.events.some(({ event_type, payload }) => event_type === 'CooperativeCancellationDelivered' && payload['sequence'] === 1));
        });
      }

      test(`${what} and no cancellation: the activity runs once`, async () => {
        const { ran, commands, last } = await check(mode, (ctx) => ctx.localActivity(near), arrive);
        assert.equal(ran, 1);
        assert.deepEqual(answers(commands), expected);
        assert.equal(last.outcome, 'completed', JSON.stringify(last));
      });
    }

    test("a signal whose handler starts an activity, an update and the run's cancellation", async () => {
      const { ran, commands } = await check(mode, (ctx) => ctx.localActivity(near), (h) => {
        h.signal('test.begin');
        h.update('test.note');
        h.requestRunCancellation('stop');
      });
      assert.equal(ran, 0);
      assert.deepEqual(answers(commands), ['complete_update']);
    });

    test("an update and the cancellation of a scope at an activity in it", async () => {
      const { commands, last } = await check(mode, (ctx) => ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(begin, () => scope.cancel('stop'));
        await scope.activity(near);
      }).catch(() => 'left'), (h) => {
        h.update('test.note');
        h.signal('test.begin');
      });
      assert.deepEqual(answers(commands), ['complete_update']);
      assert.equal(last.outcome, 'completed', JSON.stringify(last));
    });
  });
}
