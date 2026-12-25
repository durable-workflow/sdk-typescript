// A scope is cancelled while a child workflow in it takes time to stop, and
// workflow code then calls a next step in the scope. The Server prepares the
// delivery in the place of that step, and admits no new step to the scope until
// the delivery is made. A task that sends the step is refused as a whole.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineWorkflow, type ScopeContext, type WorkflowContext, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const step = defineActivity<[string], string>('test.step');
const abandoned = defineActivity<[string], string>('test.step', { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 60 });
const child = defineWorkflow('test.child', async () => 'child');

/** The next step after `scope.cancel()`. Each comes behind another scope, so the task that calls it also delivers. */
const nextSteps: Record<string, (ctx: WorkflowContext, scope: ScopeContext) => PromiseLike<unknown>> = {
  activity: (_ctx, scope) => scope.cancellationScope(async (inner) => inner.activity(step, 'late')),
  'abandoned activity': (_ctx, scope) => scope.cancellationScope(async (inner) => inner.activity(abandoned, 'late')),
  timer: (_ctx, scope) => scope.cancellationScope(async (inner) => inner.sleep(600)),
  child: (_ctx, scope) => scope.cancellationScope(async (inner) => inner.child(child)),
  group: (_ctx, scope) => scope.cancellationScope(async (inner) => inner.all([inner.activity(step, 'late'), inner.sleep(600)])),
};

describe('a scope whose delivery waits for a child', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, next] of Object.entries(nextSteps)) {
      test(`${name}, ${mode}: the next step isn't sent`, async () => {
        const definition = defineWorkflow('test.held', async (ctx) => {
          const seen: string[] = [];
          await ctx
            .cancellationScope(async (scope) => {
              void scope.child(child, { cancellationPolicy: 'wait_cancellation_completed' }).ignore();
              await scope.sleep(1);
              scope.cancel('enough');
              await next(ctx, scope);
            })
            .catch((error: unknown) => seen.push(error instanceof CancelledError ? 'cancelled' : String(error)));
          return [...seen, await ctx.activity(step, 'after')];
        });
        const history = new History({ whole: true });
        let waits = true;
        let asked: Parameters<NonNullable<WorkflowTaskRoutes['deliverScope']>>[0] | null = null;
        /** What the Server recorded when the delivery had to wait: behind the scope that the task opened before. */
        const prepared = (h: History): void => {
          if (asked !== null) {
            h.prepareDelivery(asked.scope_id, asked);
          }
          asked = null;
        };
        const routes: WorkflowTaskRoutes = {
          ...stubRoutes(),
          lateScopeDelivery: true,
          deliverScope: (request) => {
            asked = waits ? request : null;
            if (!waits) {
              history.meanwhile = (h) => h.deliverPrepared(request.scope_id);
            }
            return { delivered: !waits };
          },
        };
        const { results } = await drive(
          definition,
          [
            (h) => h.fire(3),
            prepared,
            // Something else gives the run a task while the child still stops.
            prepared,
            (h) => {
              prepared(h);
              waits = false;
              h.add('ChildRunCancelled', { sequence: 2 });
            },
            (h) => h.complete(h.events.findLast((event) => event.event_type === 'ActivityScheduled')?.payload['sequence'] as number, 'done'),
          ],
          options({ routes }),
          mode,
          undefined,
          history,
        );
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : JSON.stringify(results), ['cancelled', 'done']);
        const started = history.events.filter(({ event_type: type }) => /Scheduled$/.test(type)).map(({ payload }) => payload['sequence']);
        assert.equal(started.length, 3, `the child, the timer and the step after the scope: ${JSON.stringify(started)}`);
        assert.equal((await replay(definition, history.events)).outcome, 'completed');
      });
    }
  }
});
