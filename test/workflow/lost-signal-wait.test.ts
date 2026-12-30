// Two waits for the same signal race. The Server records the second signal on
// the wait that lost, which ends it. A cancellation that the workflow doesn't
// wait for is delivered at a step that still runs, and that wait is none.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { type ActivationResult, defineActivity, defineSignal, defineWorkflow, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { History, options } from './support.ts';

const work = defineActivity<[], string>('test.work');
const go = defineSignal<[]>('test.go');
const on = defineSignal<[]>('test.on');

for (const mode of ['warm', 'cold'] as const) {
  test(`a scope's cancellation is not delivered at a lost signal wait that has ended (${mode})`, async () => {
    const definition = defineWorkflow(
      'test.lost-signal-wait',
      async (ctx) =>
        ctx.cancellationScope(async (scope) => {
          await scope.race({ a: scope.waitForSignal(go), b: scope.waitForSignal(go) });
          await scope.waitForSignal(on);
          scope.cancel('enough');
          const kept = await scope.cancellationScope((inner) => inner.activity(work), { shieldParent: true });
          return `${kept}, ${await scope.sleep(600).then(String, (error: unknown) => (error as Error).name)}`;
        }),
      { signals: [go, on] },
    );
    const history = new History({ whole: true });
    const delivered: number[] = [];
    let scopes = 0;
    const routes: WorkflowTaskRoutes = {
      ...stubRoutes(),
      openScope: (request) => {
        const scope_id = `scope-${++scopes}`;
        history.record([{ kind: 'route', route: 'cancellation-scopes/open', scope_id, ...request }]);
        return { scope_id };
      },
      checkpoint: ({ start_sequence, commands }) => {
        history.record([{ kind: 'route', route: 'cancellation-scopes/checkpoint', start_sequence, commands: commands.map((command, index) => ({ sequence: start_sequence + index, command })) }]);
      },
      deliverScope: ({ sequence, scope_id, call_kind }) => {
        delivered.push(sequence);
        history.record([{ kind: 'route', route: 'cancellation-scopes/deliver', scope_id, sequence, call_kind }]);
      },
      recordedSince: (known) => history.events.slice(known),
    };
    const results: ActivationResult[] = [];
    let run = new WorkflowRun(definition, options());
    try {
      for (const signal of [null, go, go, on, null, 'done'] as const) {
        if (signal === 'done') {
          history.complete(history.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number, 'kept');
        } else if (signal !== null) {
          history.signal(signal.name);
        }
        if (mode === 'cold') {
          run.dispose();
          run = new WorkflowRun(definition, options());
        }
        const task = history.handOut();
        const result = await run.activate(history.events.slice(), task, routes);
        results.push(result);
        history.record(result.steps.filter(({ kind }) => kind !== 'route'));
      }
    } finally {
      run.dispose();
    }
    const last = results.at(-1);
    assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), 'kept, CancelledError');
    const ended = history.events.filter(({ event_type: type }) => type === 'SignalApplied').map(({ payload }) => payload['sequence']);
    assert.deepEqual(delivered.filter((sequence) => ended.includes(sequence)), []);
    assert.equal((await replay(definition, history.events)).outcome, 'completed');
  });
}
