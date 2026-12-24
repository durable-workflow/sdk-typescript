// Conditions that are true when the workflow reaches them, or become true in
// the task that opens them, beside other steps of that task.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, type Step, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { drive, History, options } from './support.ts';

const go = defineSignal('go');
const work = defineActivity<[], string>('test.work');

function counting(run: (ctx: WorkflowContext, count: () => number) => Promise<unknown>): WorkflowDefinition<readonly unknown[], unknown> {
  return defineWorkflow(
    'test.true-conditions',
    async (ctx) => {
      let count = 0;
      ctx.setSignalHandler(go, () => {
        count++;
      });
      return await run(ctx, () => count);
    },
    { signals: [go] },
  ) as unknown as WorkflowDefinition<readonly unknown[], unknown>;
}

const names = (steps: readonly Step[] = []): string[] =>
  steps.flatMap((step) => (step.kind === 'command' ? [step.command.type] : step.route === 'cancellation-scopes/checkpoint' ? [step.route, ...step.commands.map(({ command }) => command.type)] : [step.route]));
const recorded = (history: History): string[] => history.events.map((event) => event.event_type);

for (const mode of ['warm', 'cold'] as const) {
  describe(`true conditions beside other steps (${mode})`, () => {
    test('each is opened and named before the next step', async () => {
      const { results, history } = await drive(
        counting(async (ctx) => {
          await ctx.condition('first', () => true);
          await ctx.condition('second', () => true);
          return await ctx.activity(work);
        }),
        [(h) => h.complete(3, 'done')],
        options(),
        mode,
      );
      assert.deepEqual(names(results[0]?.steps), ['open_condition_wait', 'resolve_condition_wait', 'open_condition_wait', 'resolve_condition_wait', 'schedule_activity']);
      assert.equal(results[1]?.outcome === 'completed' ? results[1].result : results[1]?.outcome, 'done');
      assert.equal(recorded(history).at(-1), 'WorkflowCompleted');
    });

    test('a race that is won in the task that starts it cancels a loser whose ID only the Server knows', async () => {
      const { results, history } = await drive(
        counting(async (ctx) => {
          let reached = false;
          await ctx.activity(work);
          const race = ctx.race({ late: ctx.sleep(60), reached: ctx.condition('reached', () => reached) });
          await ctx.condition('now', () => true);
          reached = true;
          const won = await race;
          won.cancelLosers();
          return [won.key, await ctx.activity(work)];
        }),
        [(h) => h.complete(1, 'before'), (h) => h.complete(5, 'done')],
        options(),
        mode,
        undefined,
        new History({ whole: true }),
      );
      const steps = results[1]?.steps ?? [];
      assert.deepEqual(names(steps), ['start_timer', 'open_condition_wait', 'open_condition_wait', 'resolve_condition_wait', 'resolve_condition_wait', 'cancel_selection_operation', 'schedule_activity']);
      const cancel = steps.flatMap((step) => (step.kind === 'command' && step.command.type === 'cancel_selection_operation' ? [step.command] : []))[0];
      assert.equal(cancel?.['member_base_sequence'], 2);
      assert.equal('operation_identity' in (cancel ?? {}), false);
      const receipt = history.events.find((event) => event.event_type === 'SelectionOperationCancelled')?.payload;
      assert.equal(typeof receipt?.['operation_identity'], 'string');
      assert.deepEqual(results[2]?.outcome === 'completed' ? results[2].result : results[2], ['reached', 'done']);
    });

    test('a scope opens after one while another condition stays open', async () => {
      const { results } = await drive(
        counting(async (ctx, count) => {
          await ctx.condition('now', () => true);
          const later = ctx.condition('later', () => count() > 0);
          await ctx.condition('soon', () => true);
          const inside = await ctx.cancellationScope(async () => await ctx.activity(work));
          return [inside, await later];
        }),
        [(h) => h.complete(5, 'inside'), (h) => h.signal('go')],
        options(),
        mode,
      );
      assert.deepEqual(names(results[0]?.steps), [
        'cancellation-scopes/checkpoint',
        'open_condition_wait',
        'resolve_condition_wait',
        'open_condition_wait',
        'open_condition_wait',
        'resolve_condition_wait',
        'cancellation-scopes/open',
        'schedule_activity',
      ]);
      assert.deepEqual(results[2]?.outcome === 'completed' ? results[2].result : results[2], ['inside', true]);
    });

    test('a signal that arrives after the cancellation request goes to a later wait', async () => {
      const { results } = await drive(
        defineWorkflow(
          'test.overtaken',
          async (ctx) => {
            try {
              await ctx.waitForSignal(go);
              return 'signalled';
            } catch (error) {
              assert.ok(error instanceof CancelledError);
              return await ctx.cancellationShield(async () => {
                await ctx.waitForSignal(go);
                return 'cancelled, then signalled';
              });
            }
          },
          { signals: [go] },
        ) as unknown as WorkflowDefinition<readonly unknown[], unknown>,
        [
          (h) => {
            h.requestRunCancellation();
            h.signal('go');
          },
        ],
        options(),
        mode,
      );
      assert.equal(names(results[1]?.steps)[0], 'deliver-cancellation');
      assert.equal(results[1]?.outcome === 'completed' ? results[1].result : JSON.stringify(results[1]), 'cancelled, then signalled');
    });
  });
}
