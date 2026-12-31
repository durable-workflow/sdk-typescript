// The Server rejects a signal that the workflow couldn't read, and lists the
// events that went with it. Replay goes on as if they hadn't come.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, type HistoryEvent, type WorkflowDefinition, WorkflowRun } from '../../src/index.ts';
import { drive, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const a = defineSignal<[unknown]>('withdrawn.a');
const b = defineSignal<[unknown]>('withdrawn.b');
const signals = [a, b];

const flows = {
  'a wait': defineWorkflow('test.withdrawn-wait', async (ctx) => ctx.waitForSignal(a), { signals }),
  'a wait with a time limit': defineWorkflow('test.withdrawn-timed', async (ctx) => ctx.waitForSignal(a, { timeout: 60 }), { signals }),
  'a race': defineWorkflow('test.withdrawn-race', async (ctx) => {
    const { key, value } = await ctx.race({ a: ctx.waitForSignal(a), b: ctx.waitForSignal(b) });
    return [key, value];
  }, { signals }),
  'a handler': defineWorkflow(
    'test.withdrawn-handler',
    async (ctx) => {
      const got: unknown[] = [];
      ctx.setSignalHandler(a, (value) => void got.push(value));
      await ctx.waitForSignal(b);
      return got;
    },
    { signals },
  ),
} as unknown as Record<string, Definition>;

const ofSignal = new Set(['SignalReceived', 'SignalApplied', 'TimerCancelled', 'SelectionResolved']);

/** The history with more events behind it, which get new sequences. */
function after(events: readonly HistoryEvent[], more: ReadonlyArray<Omit<HistoryEvent, 'sequence'>>): HistoryEvent[] {
  return [...events, ...more.map((event, index) => ({ ...event, sequence: events.length + index + 1 }) as HistoryEvent)];
}

describe('A signal that the Server has taken back', () => {
  for (const [name, flow] of Object.entries(flows)) {
    for (const mode of ['cold', 'warm'] as const) {
      test(`leaves ${name} as it was, ${mode}`, async () => {
        const { history } = await drive(flow, []);
        const open = [...history.events];
        history.signal(a.name, ['bad']);
        history.handOut();
        const bad = history.events.slice(open.length);
        const withdrawn = bad.filter(({ event_type: type }) => ofSignal.has(type)).map(({ sequence }) => sequence);
        const rejected = after(history.events, [{ event_type: 'SignalRejected', payload: { signal_name: a.name, rejection_reason: 'invalid_signal_arguments', withdrawn_history_sequences: withdrawn } }]);

        // The same signals come without the bad one, and then behind it.
        const plain = await drive(flow, []);
        for (const signal of name === 'a wait' || name === 'a wait with a time limit' ? [a] : [b]) {
          plain.history.signal(signal.name, ['good']);
        }
        plain.history.handOut();
        const expected = await new WorkflowRun(flow, options()).activate(plain.history.events);
        const good = plain.history.events.slice(open.length).map(({ sequence: _, ...event }) => ({ ...event, payload: JSON.parse(JSON.stringify(event.payload).replaceAll('signal-1', 'signal-2')) as Record<string, unknown> }));

        const run = new WorkflowRun(flow, options());
        if (mode === 'warm') {
          await run.activate(open);
        }
        const result = await run.activate(after(rejected, good));
        assert.equal(result.outcome, 'completed');
        assert.deepEqual(result, expected);
      });
    }
  }

  test('makes a kept run replay from the start, if that one has taken the signal', async () => {
    const flow = flows['a handler'] as Definition;
    const { history } = await drive(flow, []);
    history.signal(a.name, ['bad']);
    history.handOut();
    const run = new WorkflowRun(flow, options());
    await run.activate(history.events);
    const withdrawn = history.events.filter(({ event_type: type }) => ofSignal.has(type)).map(({ sequence }) => sequence);
    await assert.rejects(run.activate(after(history.events, [{ event_type: 'SignalRejected', payload: { withdrawn_history_sequences: withdrawn } }])), /changed from SignalReceived to SignalRejected/);
  });
});
