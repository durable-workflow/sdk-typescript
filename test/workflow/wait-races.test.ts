// Messages applied in the activation that first opens a wait
// (sdk-typescript#22 and #23), replayed from the histories Native records.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay, toEnvelope, type WorkflowDefinition } from '../../src/index.ts';

const go = defineSignal<[string]>('go');
const command = { id: 'c1', sequence: 2, message_sequence: 1, type: 'signal', target_name: 'go' };

function prefix(): HistoryEvent[] {
  return [
    { sequence: 1, event_type: 'StartAccepted', payload: {} },
    { sequence: 2, event_type: 'WorkflowStarted', payload: {} },
    { sequence: 3, event_type: 'SignalReceived', payload: { workflow_command_id: 'c1', signal_id: 's1', signal_name: 'go', arguments: toEnvelope(['ada']), command } },
    { sequence: 4, event_type: 'TimerScheduled', payload: { timer_id: 't1', sequence: 1, delay_seconds: 5 } },
    { sequence: 5, event_type: 'TimerFired', payload: { timer_id: 't1', sequence: 1 } },
    { sequence: 6, event_type: 'MessageCursorAdvanced', payload: { stream_key: 'x', previous_position: 0, new_position: 1 } },
    {
      sequence: 7,
      event_type: 'SignalApplied',
      payload: { workflow_command_id: 'c1', signal_id: 's1', signal_name: 'go', signal_wait_id: 'signal-command:c1', value: toEnvelope('ada'), command },
    },
  ] as HistoryEvent[];
}

async function run(definition: unknown, events: HistoryEvent[]) {
  return replay(definition as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
}

describe('messages applied in the activation that first opens a wait', () => {
  test('a signal applied while a condition first opens sends one condition wait (#22)', async () => {
    const flow = defineWorkflow(
      'min',
      async (ctx) => {
        let started = '';
        const other = false;
        ctx.setSignalHandler(go, (who) => {
          started = who;
        });
        await ctx.sleep(5);
        await ctx.condition('ready', () => started !== '' && other, { timeout: 120 });
        return started;
      },
      { signals: [go] },
    );
    const result = await run(flow, prefix());
    assert.deepEqual(
      result.steps.map((step) => (step.kind === 'command' ? step.command['type'] : step.kind)),
      ['open_condition_wait'],
    );
  });

  test('a condition the applied signal makes true is not sent at all', async () => {
    const flow = defineWorkflow(
      'min',
      async (ctx) => {
        let started = '';
        ctx.setSignalHandler(go, (who) => {
          started = who;
        });
        await ctx.sleep(5);
        await ctx.condition('ready', () => started !== '', { timeout: 120 });
        return started;
      },
      { signals: [go] },
    );
    const result = await run(flow, prefix());
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
  });

  test('a wait that takes the buffered signal identity receives the signal (#23)', async () => {
    const flow = defineWorkflow(
      'min',
      async (ctx) => {
        await ctx.sleep(5);
        const [who] = await ctx.waitForSignal(go);
        return who;
      },
      { signals: [go] },
    );
    const events = [
      ...prefix(),
      { sequence: 8, event_type: 'SignalWaitOpened', payload: { signal_name: 'go', signal_wait_id: 'signal-command:c1', sequence: 2 } },
    ] as HistoryEvent[];
    const result = await run(flow, events);
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
    assert.deepEqual(
      result.steps.map((step) => (step.kind === 'command' ? step.command : step.kind)),
      [{ type: 'complete_workflow', result: 'ada' }],
    );
  });
});
