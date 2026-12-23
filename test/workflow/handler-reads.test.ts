// A signal or update counts from its place in history: a step that the workflow
// chose before keeps its arguments, whatever a handler has changed since.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineUpdate, defineWorkflow, replay, type WorkflowDefinition } from '../../src/index.ts';
import { drive, type History } from './support.ts';

const step = defineActivity<[string], string>('test.step');
const cancel = defineSignal<[string]>('cancel');
const change = defineUpdate<[string], string>('change');

const order = defineWorkflow('test.reads', async (ctx) => {
  const seen: string[] = [];
  ctx.setSignalHandler(cancel, (value) => { seen.push(value); });
  ctx.setUpdateHandler(change, (value) => { seen.push(value); return value; });
  await ctx.activity(step, 'charge');
  const before = seen.length;
  await ctx.activity(step, before > 0 ? 'refund' : 'ship');
  return [before, seen.length];
}, { signals: [cancel], updates: [change] }) as unknown as WorkflowDefinition<readonly unknown[], unknown>;

type Turn = (history: History) => unknown;
const done = (sequence: number): Turn => (history) => { history.complete(sequence, 'ok'); };
const signal: Turn = (history) => history.signal('cancel', ['stop']);
const update: Turn = (history) => history.update('change', ['stop']);

/** The signal arrives before the activity ends, and its task runs after the activity's. */
function overtaken(): Turn[] {
  let claim: unknown;
  return [
    (history) => { claim = signal(history); history.complete(1, 'ok'); },
    () => claim,
    done(2),
  ];
}

const cases: Array<[name: string, turns: () => Turn[], chosen: string, seen: [number, number]]> = [
  ['a signal after the next step', () => [done(1), signal, done(2)], 'ship', [0, 1]],
  ['a signal before the decision', () => [signal, done(1), done(2)], 'refund', [1, 1]],
  ['a signal received before the activity ended and applied after it', overtaken, 'ship', [0, 1]],
  ['an update after the next step', () => [done(1), update, done(2)], 'ship', [0, 1]],
  ['an update before the decision', () => [update, done(1), done(2)], 'refund', [1, 1]],
];

/** Returns the list itself, which a handler can still change. */
const returnsList = defineWorkflow('test.returns-list', async (ctx) => {
  const seen: string[] = [];
  ctx.setSignalHandler(cancel, (value) => { seen.push(value); });
  await ctx.activity(step, 'charge');
  return seen;
}, { signals: [cancel] }) as unknown as WorkflowDefinition<readonly unknown[], unknown>;

test('a returned object is the result as it was when the workflow returned it', async () => {
  for (const mode of ['warm', 'cold'] as const) {
    const { results, history } = await drive(returnsList, [(history) => { const claim = signal(history); history.complete(1, 'ok'); return claim; }], undefined, mode);
    const last = results.at(-1);
    const result = last?.outcome === 'completed' ? last.result : last;
    assert.deepEqual(result, []);
    assert.ok(history.events.some((event) => event.event_type === 'SignalApplied'));
    const again = await replay(returnsList, history.events, { decodePayload: (payload) => payload });
    assert.deepEqual(again.outcome === 'completed' ? again.result : again, result);
  }
});

describe('what a handler changes counts from its place in history', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, turns, chosen, seen] of cases) {
      test(`${name} (${mode})`, async () => {
        const { results, history } = await drive(order, turns(), undefined, mode);
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : last, seen);
        const steps = results.flatMap((result) => result.steps).flatMap((sent) => (sent.kind === 'command' && sent.command.type === 'schedule_activity' ? [(sent.command['arguments'] as unknown[])[0]] : []));
        assert.deepEqual(steps, ['charge', chosen]);
        const again = await replay(order, history.events, { decodePayload: (payload) => payload });
        assert.deepEqual(again.outcome === 'completed' ? again.result : again, seen);
      });
    }
  }
});
