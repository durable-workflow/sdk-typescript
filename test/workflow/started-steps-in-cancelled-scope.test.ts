// A scope is cancelled while its steps run and the workflow waits somewhere
// else. The engine delivers the cancellation at the first of these steps, so
// that the Server stops them, and the workflow goes on where it is.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, type ScopeContext, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const step = defineActivity<[string], string>('test.step');
const abandoned = defineActivity<[string], string>('test.step', { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 60 });
const child = defineWorkflow('test.child', async () => 'child');
const stop = defineSignal<[]>('test.stop');

const started: Record<string, { start: (scope: ScopeContext) => PromiseLike<unknown>[]; at: string; span?: number }> = {
  'an activity': { start: (scope) => [scope.activity(step, 'a')], at: 'activity' },
  'a timer': { start: (scope) => [scope.sleep(600)], at: 'timer' },
  'a child': { start: (scope) => [scope.child(child)], at: 'child' },
  'a group': { start: (scope) => [scope.all([scope.activity(step, 'a'), scope.activity(step, 'b')])], at: 'parallel', span: 2 },
  'a race': { start: (scope) => [scope.race({ work: scope.activity(step, 'a'), limit: scope.sleep(600) })], at: 'activity' },
  'an activity behind an abandoned one': {
    start: (scope) => [scope.activity(abandoned, 'a'), scope.activity(step, 'b')],
    at: 'activity',
  },
};

describe('a scope cancelled while the workflow waits outside of it', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const by of ['the workflow', 'a signal'] as const) {
      for (const [name, { start, at, span }] of Object.entries(started)) {
        test(`${name}, cancelled by ${by}, ${mode}`, async () => {
          const definition = defineWorkflow(
            'test.started',
            async (ctx) => {
              let scope: ScopeContext | undefined;
              ctx.setSignalHandler(stop, () => scope?.cancel('enough'));
              await ctx.cancellationScope(async (inner) => {
                scope = inner;
                for (const item of start(inner)) {
                  void (item as ReturnType<ScopeContext['sleep']>).ignore();
                }
                await ctx.sleep(1);
                if (by === 'the workflow') {
                  inner.cancel('enough');
                }
              });
              return await ctx.activity(step, 'after');
            },
            { signals: [stop] },
          );
          const asked: Parameters<NonNullable<WorkflowTaskRoutes['deliverScope']>>[0][] = [];
          const routes: WorkflowTaskRoutes = {
            ...stubRoutes(),
            deliverScope: (request) => {
              asked.push(request);
              return { delivered: true };
            },
          };
          const timer = (h: History): number => h.events.findLast(({ event_type: type, payload }) => type === 'TimerScheduled' && payload['delay_seconds'] === 1)?.payload['sequence'] as number;
          const { results, history } = await drive(
            definition,
            [
              (h) => h.fire(timer(h)),
              (h) => (by === 'a signal' ? h.signal('test.stop') : undefined),
              () => undefined,
              () => undefined,
              (h) => h.complete(h.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number, 'done'),
            ],
            options({ routes }),
            mode,
          );
          const last = results.at(-1);
          assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), 'done');
          assert.deepEqual(asked.map(({ sequence, call_kind, sequence_span }) => [sequence, call_kind, sequence_span ?? 1]), [[2, at, span ?? 1]]);
          assert.equal((await replay(definition, history.events)).outcome, 'completed');
        });
      }
    }
  }

  test('a scope with abandoned steps only has nothing to stop', async () => {
    const definition = defineWorkflow('test.abandoned', async (ctx) => {
      await ctx.cancellationScope(async (scope) => {
        void scope.child(child, { cancellationPolicy: 'abandon' }).ignore();
        await ctx.sleep(1);
        scope.cancel('enough');
      });
      return await ctx.activity(step, 'after');
    });
    let asked = 0;
    const routes: WorkflowTaskRoutes = { ...stubRoutes(), deliverScope: () => ({ delivered: ++asked > 0 }) };
    const { results } = await drive(definition, [(h) => h.fire(3), (h) => h.complete(5, 'done')], options({ routes }));
    assert.equal(results.at(-1)?.outcome, 'completed');
    assert.equal(asked, 0);
  });

  for (const mode of ['warm', 'cold'] as const) {
    test(`a child that takes its time to stop doesn't hold the workflow up, ${mode}`, async () => {
      const definition = defineWorkflow('test.slow-child', async (ctx) => {
        await ctx.cancellationScope(async (scope) => {
          void scope.child(child, { cancellationPolicy: 'wait_cancellation_completed' }).ignore();
          await ctx.sleep(1);
          scope.cancel('enough');
        });
        return [await ctx.activity(step, 'first'), await ctx.activity(step, 'second')];
      });
      const history = new History({ whole: true });
      let stopped = false;
      const asked: number[] = [];
      const routes: WorkflowTaskRoutes = {
        ...stubRoutes(),
        deliverScope: (request) => {
          asked.push(request.sequence);
          history.meanwhile = (h) => (stopped ? h.deliverPrepared(request.scope_id) : h.prepareDelivery(request.scope_id, request));
          return { delivered: stopped };
        },
      };
      const latest = (h: History): number => h.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number;
      const { results } = await drive(
        definition,
        [
          (h) => h.fire(3),
          () => undefined,
          (h) => h.complete(latest(h), 'one'),
          (h) => {
            stopped = true;
            h.add('ChildRunCancelled', { sequence: 2 });
          },
          (h) => h.complete(latest(h), 'two'),
        ],
        options({ routes }),
        mode,
        undefined,
        history,
      );
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : JSON.stringify(results), ['one', 'two']);
      assert.ok(asked.length > 1 && asked.every((sequence) => sequence === 2), JSON.stringify(asked));
      assert.ok(history.events.some(({ event_type: type }) => type === 'CancellationScopeDelivered'));
      assert.equal((await replay(definition, history.events)).outcome, 'completed');
    });
  }
});
