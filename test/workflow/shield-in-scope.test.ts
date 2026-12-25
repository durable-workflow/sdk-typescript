// A shield that began in a cancellation scope holds the scope's cancellation
// back, also for the steps that are made through the scope. That takes a
// Server that delivers the cancellation after the scope's cleanup time.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineWorkflow, type ScopeContext, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

const work = defineActivity<[string], string>('work');
const go = defineSignal('go');
const kid = defineWorkflow('kid', async () => 'kid');
const routes = (late: boolean) => options({ routes: { ...stubRoutes(), lateScopeDelivery: late } });

type Wait = { start: (scope: ScopeContext) => PromiseLike<unknown>; end: (history: History) => unknown };
const waits: Record<string, Wait> = {
  'an activity': { start: (scope) => scope.activity(work, 'refund'), end: (history) => history.complete(3, 'refunded') },
  'a timer': { start: (scope) => scope.sleep(5), end: (history) => history.fire(3) },
  'a child workflow': { start: (scope) => scope.child(kid), end: (history) => history.childCompleted(3, 'kid') },
  'a signal': { start: (scope) => scope.waitForSignal(go), end: (history) => history.signal('go') },
  'a group': { start: (scope) => scope.all([scope.activity(work, '1'), scope.activity(work, '2')]), end: (history) => history.complete(3, '1').complete(4, '2') },
};

/** The scope is cancelled by its own request, or only with the run. */
const flow = (wait: Wait, own: boolean) =>
  defineWorkflow(
    'test.shield-in-scope',
    async (ctx: WorkflowContext) => {
      const seen: string[] = [];
      await ctx
        .cancellationScope(async (scope) => {
          if (own) {
            scope.cancel('no longer wanted');
          } else {
            await ctx.sideEffect(() => null);
          }
          await ctx.cancellationShield(async () => {
            await wait.start(scope);
            seen.push('shielded');
          });
          await scope.activity(work, 'next');
          seen.push('went on');
        })
        .catch((error: unknown) => seen.push(error instanceof CancelledError ? 'cancelled' : String(error)));
      return seen;
    },
    { signals: [go] },
  );

const resultOf = (result: ActivationResult | undefined): unknown => (result?.outcome === 'completed' ? result.result : result);

describe('A shield in a scope that is cancelled', () => {
  for (const [name, wait] of Object.entries(waits)) {
    for (const mode of ['warm', 'cold'] as const) {
      for (const own of [true, false]) {
        test(`${name} made through the scope ends, and then ${own ? 'its own request' : "the run's cancellation"} arrives, ${mode}`, async () => {
          const definition = flow(wait, own);
          const cancelled = (history: History): void => {
            if (!own) {
              history.requestRunCancellation('stop').propagateScopeRequest('scope-1', 'root');
            }
          };
          const { results, history } = await drive(definition, [cancelled, (h) => void wait.end(h)], routes(true), mode);
          assert.equal(results[1]?.outcome, 'open', JSON.stringify(results[1]));
          const events = history.events;
          const delivered = events.findIndex(({ event_type }) => event_type === 'CancellationScopeDelivered');
          const last = results.at(-1);
          if (own) {
            assert.deepEqual(resultOf(last), ['shielded', 'cancelled']);
          }
          assert.ok(delivered > 0, 'the cancellation was delivered');
          assert.equal(events.filter(({ event_type, payload }) => event_type === 'ActivityScheduled' && JSON.stringify(payload).includes('next')).length, 0);
          // Whatever the Server can do, a replay follows history.
          for (const late of [true, false]) {
            const run = new WorkflowRun(definition, routes(late));
            const replayed = await run.activate(events);
            run.dispose();
            assert.equal(replayed.outcome, last?.outcome, JSON.stringify(replayed));
            assert.deepEqual(own ? resultOf(replayed) : null, own ? resultOf(last) : null);
          }
        });
      }

      test(`${name} is cancelled in the shield on a Server that takes no late delivery, and such a run goes on, ${mode}`, async () => {
        const definition = flow(wait, true);
        const { results, history } = await drive(definition, [() => undefined], routes(false), mode);
        assert.deepEqual(resultOf(results.at(-1)), ['cancelled']);
        const run = new WorkflowRun(definition, routes(true));
        const replayed = await run.activate(history.events);
        run.dispose();
        assert.deepEqual(resultOf(replayed), ['cancelled']);
      });
    }
  }
});
