// Two waits for the same signal race. The Server records the second signal on
// the wait that lost, which ends it. A cancellation that the workflow doesn't
// wait for is delivered at a step that still runs, and that wait is none.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { drive, History } from './support.ts';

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
    history.onDelivery = (_, sequence) => delivered.push(sequence);
    const finish = (h: History): unknown => h.complete(h.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number, 'kept');
    const { results } = await drive(definition, [(h) => h.signal(go.name), (h) => h.signal(go.name), (h) => h.signal(on.name), () => undefined, finish], undefined, mode, undefined, history);
    const last = results.at(-1);
    assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), 'kept, CancelledError');
    const ended = history.events.filter(({ event_type: type }) => type === 'SignalApplied').map(({ payload }) => payload['sequence']);
    assert.deepEqual(delivered.filter((sequence) => ended.includes(sequence)), []);
    assert.equal((await replay(definition, history.events)).outcome, 'completed');
  });
}
