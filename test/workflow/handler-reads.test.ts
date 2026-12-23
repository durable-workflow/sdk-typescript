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

/** The signal arrives while no worker runs, and the activity ends before the next task. */
function together(): Turn[] {
  return [(history) => { signal(history); history.complete(1, 'ok'); }, done(2)];
}

const cases: Array<[name: string, turns: () => Turn[], chosen: string, seen: [number, number]]> = [
  ['a signal after the next step', () => [done(1), signal, done(2)], 'ship', [0, 1]],
  ['a signal before the decision', () => [signal, done(1), done(2)], 'refund', [1, 1]],
  ['a signal and the end of the activity in one task', together, 'refund', [1, 1]],
  ['an update after the next step', () => [done(1), update, done(2)], 'ship', [0, 1]],
  ['an update before the decision', () => [update, done(1), done(2)], 'refund', [1, 1]],
];

test('a wait goes on after the handlers of its task, in either order', async () => {
  const go = defineSignal<[]>('go');
  const waits = defineWorkflow('test.wait-reads', async (ctx) => {
    const seen: string[] = [];
    ctx.setSignalHandler(cancel, (value) => { seen.push(value); });
    await ctx.waitForSignal(go);
    return seen;
  }, { signals: [cancel, go] }) as unknown as WorkflowDefinition<readonly unknown[], unknown>;
  const together: Turn = (history) => { history.signal('go'); };
  for (const turn of [[together, signal], [signal, together]]) {
    const { results, history } = await drive(waits, [(server) => { turn.forEach((send) => send(server)); }]);
    const last = results.at(-1);
    assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['stop']);
    const again = await replay(waits, history.events, { decodePayload: (payload) => payload });
    assert.deepEqual(again.outcome === 'completed' ? again.result : again, ['stop']);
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
