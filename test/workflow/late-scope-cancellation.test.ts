// A step in a scope finishes after the scope's cancellation was requested and
// before a task delivers it. Native may offer only one task for both, so the
// workflow has to see the cancellation in that task.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, type ScopeContext, WorkflowRun } from '../../src/index.ts';
import { capabilities, stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const step = defineActivity<[], string>('test.step');
const after = defineActivity<[], string>('test.after');
const stop = defineSignal<[]>('test.stop');
const child = defineWorkflow('test.child', async () => 'child');

/** Each step, and how it finishes. Sequence 1 opens the scope, so the step takes 2 and 3. */
const steps: Record<string, { run: (scope: ScopeContext) => PromiseLike<unknown>; finish: (history: History) => void }> = {
  activity: {
    run: (scope) => scope.activity(step),
    finish: (h) => h.add('ActivityCompleted', { sequence: 2, result: 'done' }),
  },
  timer: { run: (scope) => scope.sleep(5), finish: (h) => h.add('TimerFired', { sequence: 2 }) },
  child: { run: (scope) => scope.child(child), finish: (h) => h.childCompleted(2, 'child') },
  selection: {
    run: (scope) => scope.race({ work: scope.activity(step), timeout: scope.sleep(600) }),
    finish: (h) => h.add('ActivityCompleted', { sequence: 2, result: 'done' }).resolve(2),
  },
  'failed group': {
    run: (scope) => scope.all([scope.activity(step), scope.sleep(600)]).catch(() => 'failed'),
    finish: (h) => h.add('ActivityFailed', { sequence: 2, message: 'no', exception_type: 'No', non_retryable: true }),
  },
};

function workflow(run: (scope: ScopeContext) => PromiseLike<unknown>) {
  return defineWorkflow(
    'test.late-cancellation',
    async (ctx) => {
      try {
        return await ctx.cancellationScope(async (scope) => {
          ctx.setSignalHandler(stop, () => scope.cancel('stop'));
          await run(scope);
          await scope.activity(after);
          return 'finished';
        });
      } catch (error) {
        return (error as Error).name;
      }
    },
    { signals: [stop] },
  );
}

const scheduled = (history: History): unknown[] =>
  history.events.filter((event) => event.event_type === 'ActivityScheduled').map((event) => event.payload['activity_type']);

describe('A step that finishes between the request and the delivery of its scope', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, { run, finish }] of Object.entries(steps)) {
      test(`${name}, ${mode}: the workflow sees the cancellation, and the next step never starts`, async () => {
        const definition = workflow(run);
        const { results, history } = await drive(
          definition,
          [
            (h) => h.signal('test.stop'),
            (h) => {
              finish(h);
            },
          ],
          undefined,
          mode,
        );
        const last = results.at(-1);
        assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'CancelledError');
        const delivery = last?.steps[0];
        assert.ok(delivery?.kind === 'route' && delivery.route === 'cancellation-scopes/deliver', JSON.stringify(last));
        assert.equal(delivery.operation_sequence ?? delivery.sequence, 2);
        assert.ok(!scheduled(history).includes('test.after'));

        const replayed = new WorkflowRun(definition, options());
        try {
          const again = await replayed.activate(history.events);
          assert.deepEqual([again.outcome, again.steps], ['completed', []], JSON.stringify(again));
        } finally {
          replayed.dispose();
        }
      });

      test(`${name}, ${mode}: a run that already went on is cancelled at its next step`, async () => {
        const definition = workflow(run);
        let next = 0;
        const { results } = await drive(
          definition,
          [
            (h) => h.signal('test.stop'),
            (h) => {
              finish(h);
              // SDK 0.4.7 and earlier scheduled the next step here.
              next = Math.max(...h.events.map((event) => Number(event.payload['sequence'] ?? 0))) + 1;
              h.record([{ kind: 'command', sequence: next, command: { type: 'schedule_activity', activity_type: 'test.after', cancellation_scope_id: 'scope-1' } }]);
            },
          ],
          undefined,
          mode,
        );
        const last = results.at(-1);
        assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'CancelledError');
        const delivery = last?.steps[0];
        assert.ok(delivery?.kind === 'route' && delivery.route === 'cancellation-scopes/deliver', JSON.stringify(last));
        assert.equal(delivery.sequence, next);
      });
    }
  }

  test('a step that finished before the request keeps its result', async () => {
    const { run, finish } = steps['child'] as (typeof steps)[string];
    const { results } = await drive(workflow(run), [
      (h) => {
        finish(h);
        return h.signal('test.stop');
      },
    ]);
    const started = results.at(-1)?.steps.map((entry) => (entry.kind === 'command' ? entry.command.type : entry.route));
    assert.deepEqual(started, ['schedule_activity', 'request_scope_cancellation'], JSON.stringify(results.at(-1)));
  });
});

describe('A refused task that has opened a scope', () => {
  const refused = defineWorkflow('test.refused', async (ctx) => {
    await ctx.cancellationScope(async (scope) => {
      await scope.sideEffect(() => 1);
      void ctx.signalExternalWorkflow('other', stop);
      await scope.cancellationScope(async (inner) => inner.activity(step));
    });
  });

  test('is refused again on its next attempt, not nondeterministic', async () => {
    const opened: unknown[] = [];
    const attempt = async (history: History['events']) => {
      const routes = stubRoutes();
      const run = new WorkflowRun(refused, options({ capabilities: { ...capabilities(), signal_external_workflow: true }, routes: { ...routes, openScope: (request) => (opened.push(request.sequence), routes.openScope(request)) } }));
      try {
        return await run.activate(history);
      } finally {
        run.dispose();
      }
    };
    const history = new History();
    const first = await attempt(history.events);
    assert.ok(first.outcome === 'refused' && /opened after signal_external_workflow/.test(first.refusal.message), JSON.stringify(first));
    assert.deepEqual(opened, [1]);

    history.record([{ kind: 'route', route: 'cancellation-scopes/open', sequence: 1, scope_id: 'scope-1', parent_scope_id: 'root', shield_parent: false }]);
    const second = await attempt(history.events);
    assert.equal(second.outcome, 'refused', JSON.stringify(second));

    // A recorded step that this workflow doesn't make is still one.
    history.add('TimerScheduled', { sequence: 2, delay_seconds: 1 });
    assert.equal((await attempt(history.events)).outcome, 'nondeterminism');
  });
});
