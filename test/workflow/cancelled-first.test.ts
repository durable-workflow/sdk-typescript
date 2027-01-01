// A run's cancellation that is pending when the workflow reaches its next
// step: before the first task, or between two steps. Native refuses most
// steps of a run that hasn't observed its cancellation, so the delivery takes
// the step's place.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, type HistoryEvent, replay, type WorkflowContext } from '../../src/index.ts';
import { drive, options } from './support.ts';

const step = defineActivity<[], string>('test.step');
const cleanup = defineActivity<[number], string>('test.cleanup');
const never = defineSignal<[]>('test.never');
const poke = defineSignal<[]>('test.poke');
const child = defineWorkflow('test.child', async () => 'child');

type Wait = (ctx: WorkflowContext) => PromiseLike<unknown>;
type Boundary = { call_kind: string; sequence_span?: number };

const waits: Record<string, [Wait, Boundary]> = {
  activity: [(ctx) => ctx.activity(step), { call_kind: 'activity' }],
  timer: [(ctx) => ctx.sleep(600), { call_kind: 'timer' }],
  child: [(ctx) => ctx.child(child), { call_kind: 'child' }],
  condition: [(ctx) => ctx.condition('open', () => false), { call_kind: 'condition' }],
  'timed condition': [(ctx) => ctx.condition('open', () => false, { timeout: 600 }), { call_kind: 'condition' }],
  'signal wait': [(ctx) => ctx.waitForSignal(never), { call_kind: 'signal' }],
  'group of three': [(ctx) => ctx.all([ctx.activity(step), ctx.sleep(600), ctx.sleep(700)]), { call_kind: 'parallel', sequence_span: 3 }],
  'group of children': [(ctx) => ctx.all([ctx.child(child), ctx.child(child)]), { call_kind: 'parallel', sequence_span: 2 }],
  'group with a condition': [(ctx) => ctx.all([ctx.sleep(600), ctx.condition('open', () => false)]), { call_kind: 'parallel', sequence_span: 2 }],
  allSettled: [(ctx) => ctx.allSettled([ctx.activity(step), ctx.activity(step)]), { call_kind: 'parallel', sequence_span: 2 }],
  race: [(ctx) => ctx.race({ work: ctx.activity(step), timeout: ctx.sleep(600) }), { call_kind: 'parallel', sequence_span: 2 }],
  'race without any time': [
    (ctx) => ctx.race({ slept: ctx.sleep(600), paid: ctx.condition('paid', () => false, { timeout: 0 }) }),
    { call_kind: 'condition' },
  ],
  any: [(ctx) => ctx.any({ work: ctx.activity(step), timeout: ctx.sleep(600) }), { call_kind: 'parallel', sequence_span: 2 }],
};

function workflow(wait: Wait, before: Wait = async () => undefined) {
  return defineWorkflow(
    'test.cancelled-first',
    async (ctx) => {
      ctx.setSignalHandler(poke, () => undefined);
      try {
        await before(ctx);
        await wait(ctx);
      } catch (error) {
        await ctx.activity(cleanup, 1);
        await ctx.activity(cleanup, 2);
        throw error;
      }
      return 'finished';
    },
    { signals: [never, poke] },
  );
}

const names = (steps: ReadonlyArray<{ kind: string; route?: string; command?: { type: string } }>): Array<string | undefined> =>
  steps.map((entry) => (entry.kind === 'route' ? entry.route : entry.command?.type));

for (const mode of ['warm', 'cold'] as const) {
  describe(`a cancellation that is pending at the next step (${mode})`, () => {
    for (const [kind, [wait, boundary]] of Object.entries(waits)) {
      test(`${kind}: before the first task`, async () => {
        const { results, history } = await drive(
          workflow(wait),
          [(h) => h.complete(2, 'ok'), (h) => h.complete(3, 'ok')],
          undefined,
          mode,
          (h) => h.requestRunCancellation(),
        );
        assert.deepEqual(results[0]?.steps[0], { kind: 'route', route: 'deliver-cancellation', sequence: 1, ...boundary });
        assert.deepEqual(names(results[0]?.steps ?? []), ['deliver-cancellation', 'schedule_activity']);
        assert.equal(results[2]?.outcome === 'failed' ? results[2].failure.type : JSON.stringify(results[2]), 'CancelledError');
        // The delivery counts as one step, whatever its span.
        const cleanups = history.events.filter((event) => event.event_type === 'ActivityScheduled');
        assert.deepEqual(cleanups.map((event) => [event.payload['activity_type'], event.payload['sequence']]), [['test.cleanup', 2], ['test.cleanup', 3]]);
      });

      test(`${kind}: between two steps`, async () => {
        const { results } = await drive(
          workflow(wait, (ctx) => ctx.sleep(5)),
          [(h) => h.fire(1).requestRunCancellation(), (h) => h.complete(3, 'ok'), (h) => h.complete(4, 'ok')],
          undefined,
          mode,
        );
        assert.deepEqual(results[1]?.steps[0], { kind: 'route', route: 'deliver-cancellation', sequence: 2, ...boundary });
        assert.equal(results[3]?.outcome === 'failed' ? results[3].failure.type : JSON.stringify(results[3]), 'CancelledError');
      });

      test(`${kind}: after a side effect in the same task`, async () => {
        let ran = 0;
        const { results } = await drive(
          workflow(wait, (ctx) => ctx.sideEffect(() => ++ran)),
          [(h) => h.complete(3, 'ok'), (h) => h.complete(4, 'ok')],
          undefined,
          mode,
          (h) => h.requestRunCancellation(),
        );
        // The side effect goes first, in a checkpoint.
        assert.deepEqual(names(results[0]?.steps ?? []), ['cancellation-scopes/checkpoint', 'deliver-cancellation', 'schedule_activity']);
        assert.deepEqual(results[0]?.steps[1], { kind: 'route', route: 'deliver-cancellation', sequence: 2, ...boundary });
        assert.equal(results[2]?.outcome === 'failed' ? results[2].failure.type : JSON.stringify(results[2]), 'CancelledError');
        assert.equal(ran, 1);
      });
    }

    // The Server records a condition that is true at once, so the next wait observes the cancellation.
    for (const [kind, [wait, boundary]] of Object.entries({ activity: waits['activity'], timer: waits['timer'], 'group of three': waits['group of three'] } as Record<string, [Wait, Boundary]>)) {
      test(`${kind}: after a condition that is true at once`, async () => {
        const { results } = await drive(
          workflow(wait, (ctx) => ctx.condition('true', () => true)),
          [(h) => h.complete(3, 'ok'), (h) => h.complete(4, 'ok')],
          undefined,
          mode,
          (h) => h.requestRunCancellation(),
        );
        assert.deepEqual(names(results[0]?.steps ?? []), ['cancellation-scopes/checkpoint', 'deliver-cancellation', 'schedule_activity']);
        assert.deepEqual(results[0]?.steps[1], { kind: 'route', route: 'deliver-cancellation', sequence: 2, ...boundary });
        assert.equal(results[2]?.outcome === 'failed' ? results[2].failure.type : JSON.stringify(results[2]), 'CancelledError');
      });
    }

    test('steps the workflow does not wait on are sent before the delivery', async () => {
      const { results } = await drive(
        workflow(async (ctx) => {
          const work = ctx.activity(step);
          await ctx.sleep(600);
          await work;
        }),
        [],
        undefined,
        mode,
        (h) => h.requestRunCancellation(),
      );
      assert.deepEqual(names(results[0]?.steps ?? []), ['cancellation-scopes/checkpoint', 'deliver-cancellation', 'schedule_activity']);
      assert.equal((results[0]?.steps[1] as { sequence: number }).sequence, 2);
    });

    test('a side effect from an earlier task does not hold back a delivery at an open wait', async () => {
      const definition = defineWorkflow(
        'test.side-effect-before-delivery',
        async (ctx) => {
          ctx.setSignalHandler(poke, async () => {
            await ctx.sideEffect(() => 'noted');
          });
          await ctx.sleep(600).then(undefined, () => ctx.activity(cleanup, 1));
          return 'cleaned up';
        },
        { signals: [poke] },
      );
      const { results } = await drive(
        definition,
        [(h) => h.signal('test.poke'), (h) => h.requestRunCancellation(), (h) => h.complete(3, 'ok')],
        undefined,
        mode,
      );
      assert.deepEqual(names(results[1]?.steps ?? []), ['record_side_effect']);
      assert.deepEqual(names(results[2]?.steps ?? []), ['deliver-cancellation', 'schedule_activity']);
      assert.equal((results[2]?.steps[0] as { sequence: number }).sequence, 1);
      assert.equal(results[3]?.outcome === 'completed' ? results[3].result : JSON.stringify(results[3]), 'cleaned up');
    });
  });
}

test('a read-only replay leaves a pending cancellation undelivered', async () => {
  const { history } = await drive(workflow((ctx) => ctx.sleep(600)), [], options(), 'cold');
  for (const events of [history.events.slice(0, 1), history.events]) {
    const pending = [...events, { sequence: events.length + 1, id: 'request', event_type: 'CooperativeCancellationRequested', payload: { workflow_command_id: 'request-1', reason: null } }];
    const result = await replay(workflow((ctx) => ctx.sleep(600)), pending as HistoryEvent[]);
    assert.equal(result.outcome, 'open', JSON.stringify(result));
  }
});
