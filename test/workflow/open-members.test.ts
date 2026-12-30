// What still runs of a race or a group that has ended stands for itself: a group
// of children that lost its race, or a step whose group has failed. A
// cancellation is delivered at it, so that the Server stops it.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, replay, type WorkflowContext } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

const step = defineActivity<[string], string>('test.step', { retryPolicy: { maxAttempts: 1 } });
const go = defineSignal<[]>('test.go');
const child = defineWorkflow('test.child', async () => 'child');

/** What the workflow does in the scope or the run, and the signal ends the race or, if it is still open, the wait beside it. */
const shapes = {
  'lost, and not awaited': async (ctx: WorkflowContext, cancel: () => void) => {
    await ctx.race({ work: ctx.all([ctx.child(child), ctx.child(child)]), go: ctx.waitForSignal(go) });
    cancel();
  },
  'lost, and awaited': async (ctx: WorkflowContext, cancel: () => void) => {
    const work = ctx.all([ctx.child(child), ctx.child(child)]);
    await ctx.race({ work, go: ctx.waitForSignal(go) });
    cancel();
    await work;
  },
  'in an open race that is not awaited': async (ctx: WorkflowContext, cancel: () => void) => {
    ctx.race({ work: ctx.all([ctx.child(child), ctx.child(child)]), time: ctx.sleep(600) }).ignore();
    await ctx.waitForSignal(go);
    cancel();
  },
};

describe('a group of children in a race', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, shape] of Object.entries(shapes)) {
      test(`${name}, is cancelled with its scope (${mode})`, async () => {
        const definition = defineWorkflow(
          'test.open-members',
          async (ctx) => {
            await ctx.cancellationScope((scope) => shape(scope as unknown as WorkflowContext, () => scope.cancel('stop'))).catch(() => undefined);
            await ctx.activity(step, 'next');
          },
          { signals: [go] },
        );
        const { history } = await drive(definition, [(h) => h.signal('test.go', []), () => undefined], options({ routes: stubRoutes() }), mode);
        const deliveries = history.events.filter(({ event_type: type }) => type === 'CancellationScopeDelivered');
        assert.deepEqual(deliveries.map(({ payload }) => [payload['call_kind'], payload['sequence'], payload['sequence_span']]), [['parallel', 2, 2]], JSON.stringify(history.events));
        assert.equal((await replay(definition, history.events)).outcome, 'open');
      });
    }

    test(`lost, and awaited, is cancelled with the run (${mode})`, async () => {
      const definition = defineWorkflow('test.open-members', (ctx) => shapes['lost, and awaited'](ctx, () => undefined), { signals: [go] });
      const { results, history } = await drive(definition, [(h) => h.signal('test.go', []), (h) => h.requestRunCancellation('stop')], options({ routes: stubRoutes() }), mode);
      const deliveries = history.events.filter(({ event_type: type }) => type === 'CooperativeCancellationDelivered');
      assert.deepEqual(deliveries.map(({ payload }) => [payload['call_kind'], payload['sequence'], payload['sequence_span']]), [['parallel', 1, 2]], JSON.stringify(history.events));
      assert.equal(results.at(-1)?.outcome, 'failed', JSON.stringify(results));
      assert.equal((await replay(definition, history.events)).outcome, 'failed');
    });

    for (const where of ['run', 'scope'] as const) {
      test(`in an open race, ends with the cancellation of the ${where} (${mode})`, async () => {
        const definition = defineWorkflow('test.open-members', async (ctx) => {
          const work = async (at: WorkflowContext, cancel: () => void) => {
            const children = at.all([at.child(child), at.child(child)]);
            const race = at.race({ work: children, time: at.sleep(600) });
            cancel();
            await race.catch(() => undefined);
            await children;
          };
          await (where === 'run' ? work(ctx, () => undefined) : ctx.cancellationScope((scope) => work(scope as unknown as WorkflowContext, () => ctx.setSignalHandler(go, () => scope.cancel('stop')))));
        }, { signals: [go] });
        const { results, history } = await drive(definition, [(h) => (where === 'run' ? h.requestRunCancellation('stop') : h.signal('test.go', [])), () => undefined], options({ routes: stubRoutes() }), mode);
        const last = results.at(-1);
        assert.match(last?.outcome === 'failed' ? last.failure.message : JSON.stringify(results), /^(the workflow run|cancellation scope .*) was cancelled/);
        assert.equal((await replay(definition, history.events)).outcome, 'failed');
      });
    }
  }
});

describe('a step whose group has failed', () => {
  const groups = {
    activities: { group: (ctx: WorkflowContext) => [ctx.activity(step, 'a'), ctx.activity(step, 'b')] as const, fail: (h: History) => h.fail(2, 'no'), kind: 'activity' },
    children: { group: (ctx: WorkflowContext) => [ctx.child(child), ctx.child(child)] as const, fail: (h: History) => h.add('ChildRunFailed', { sequence: 2, message: 'no' }), kind: 'child' },
  };
  for (const [name, { group, fail, kind }] of Object.entries(groups)) {
    for (const awaited of [false, true]) {
      for (const mode of ['warm', 'cold'] as const) {
        test(`${name}, ${awaited ? 'awaited' : 'not awaited'}, is cancelled with its scope (${mode})`, async () => {
          const definition = defineWorkflow('test.open-members', async (ctx) => {
            await ctx.cancellationScope(async (scope) => {
              const members = group(scope as unknown as WorkflowContext);
              await scope.all(members as unknown as Parameters<typeof scope.all>[0]).catch(() => undefined);
              scope.cancel('stop');
              if (awaited) {
                await members[1];
              }
            }).catch(() => undefined);
            await ctx.activity(step, 'next');
          });
          const { history } = await drive(definition, [fail, () => undefined], options({ routes: stubRoutes() }), mode);
          const deliveries = history.events.filter(({ event_type: type }) => type === 'CancellationScopeDelivered');
          assert.deepEqual(deliveries.map(({ payload }) => [payload['call_kind'], payload['sequence']]), [[kind, 3]], JSON.stringify(history.events));
          assert.equal((await replay(definition, history.events)).outcome, 'open');
        });
      }
    }
  }
});
