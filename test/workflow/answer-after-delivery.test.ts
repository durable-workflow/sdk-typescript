// A task that got an update delivers a cancellation, and the Server takes the
// task back before it ends, for example because the run was cancelled in
// between. History then has the update and the delivery, and no answer. The next
// attempt has to answer the update, or the Server refuses it each time (#216).

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineUpdate, defineWorkflow, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, options } from './support.ts';

const add = defineUpdate<[number], number>('add');
const never = defineSignal('never');
const tidy = defineActivity<[number], string>('tidy');

const inScope = (scopeWait: (ctx: WorkflowContext) => PromiseLike<unknown>) =>
  defineWorkflow(
    'test.answer',
    async (ctx) => {
      let total = 0;
      ctx.setUpdateHandler(add, (value) => (total += value));
      try {
        await ctx.cancellationScope(async (scope) => {
          scope.cancel('given up');
          await scopeWait(scope);
        });
      } catch (error) {
        if (!(error instanceof CancelledError)) {
          throw error;
        }
      }
      return ctx.cancellationShield(() => ctx.activity(tidy, total));
    },
    { signals: [never], updates: [add] },
  );

describe('a task that is offered again after it delivered a cancellation', () => {
  for (const [name, wait] of [
    ['a signal wait', (ctx: WorkflowContext) => ctx.waitForSignal(never)],
    ['a timer', (ctx: WorkflowContext) => ctx.sleep(600)],
    ['a condition', (ctx: WorkflowContext) => ctx.condition('never', () => false)],
  ] as const) {
    for (const cancelled of [false, true]) {
      test(`answers its update: ${name} in a scope${cancelled ? ', and the run is cancelled meanwhile' : ''}`, async () => {
        const definition = inScope(wait);
        const { history } = await drive(definition, []);
        history.update('add', [5]);
        const start = history.handOut();
        const scopeId = history.events.find((event) => event.event_type === 'CancellationScopeOpened')?.payload['scope_id'] as string;
        const run = new WorkflowRun(definition as never, options());
        const first = await run.activate(structuredClone(history.events), start, stubRoutes());
        run.dispose();
        assert.ok(first.steps.some((step) => step.kind === 'command' && step.command['type'] === 'complete_update'), JSON.stringify(first.steps));
        // The Server has the delivery of this attempt, and nothing else.
        history.record(first.steps.filter((step) => step.kind === 'route' && step.route === 'cancellation-scopes/deliver'));
        if (cancelled) {
          history.requestRunCancellation('stop');
        }
        assert.ok(history.events.some((event) => event.event_type === 'CancellationScopeDelivered' && event.payload['scope_id'] === scopeId), history.events.map((event) => event.event_type).join(' '));
        const again = new WorkflowRun(definition as never, options());
        const second = await again.activate(structuredClone(history.events), undefined, stubRoutes());
        again.dispose();
        assert.deepEqual(
          second.steps.flatMap((step) => (step.kind === 'command' ? [step.command['type'], step.command['type'] === 'complete_update' ? step.command['result'] : null] : [])),
          ['complete_update', 5, 'schedule_activity', null],
          JSON.stringify(second),
        );
      });
    }
  }
});
