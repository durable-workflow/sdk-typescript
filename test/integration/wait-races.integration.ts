// A signal that arrives before workflow code reaches its wait, applied by
// Native in the completion that opens the wait (sdk-typescript#22, #23).

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay, type WorkflowDefinition } from '../../src/index.ts';
import { client, registered, skip, unique, withWorker } from './support.ts';

const go = defineSignal<[string]>('it.races.go');
const more = defineSignal<[]>('it.races.more');

const early = defineWorkflow(
  'it.races.early-wait',
  async (ctx) => {
    await ctx.sleep(2);
    const [who] = await ctx.waitForSignal(go);
    return who;
  },
  { signals: [go] },
);

const earlyCondition = defineWorkflow(
  'it.races.early-condition',
  async (ctx) => {
    let who = '';
    let extra = false;
    ctx.setSignalHandler(go, (name) => {
      who = name;
    });
    ctx.setSignalHandler(more, () => {
      extra = true;
    });
    await ctx.sleep(2);
    const met = await ctx.condition('both', () => who !== '' && extra, { timeout: 300 });
    return { who, met };
  },
  { signals: [go, more] },
);

async function replayed(definition: unknown, events: HistoryEvent[]): Promise<void> {
  const result = await replay(definition as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
  assert.equal(result.outcome, 'completed', JSON.stringify(result));
  assert.deepEqual(result.steps, []);
}

describe('signals that arrive before their wait, against a real Native Server', { skip }, () => {
  test('signal-with-start during a timer: the later wait takes the signal', async () => {
    const taskQueue = unique('ts-it-races');
    await withWorker({ taskQueue, workflows: [early] }, async () => {
      await registered(taskQueue);
      const { handle } = await client().signalWithStart(early, go, { workflowId: unique('early'), taskQueue, signalArgs: ['ada'] });
      assert.equal(await handle.result({ signal: AbortSignal.timeout(60_000) }), 'ada');
      await replayed(early, (await handle.history()) as unknown as HistoryEvent[]);
    });
  });

  test('a signal applied as the condition first opens leaves one wait, which the next signal wakes', async () => {
    const taskQueue = unique('ts-it-races');
    await withWorker({ taskQueue, workflows: [earlyCondition] }, async () => {
      await registered(taskQueue);
      const { handle } = await client().signalWithStart(earlyCondition, go, { workflowId: unique('early-condition'), taskQueue, signalArgs: ['ada'] });
      const deadline = Date.now() + 30_000;
      for (;;) {
        const events = (await handle.history()) as unknown as HistoryEvent[];
        if (events.some((event) => event.event_type === 'ConditionWaitOpened')) {
          assert.equal(events.filter((event) => event.event_type === 'ConditionWaitOpened').length, 1);
          break;
        }
        assert.ok(Date.now() < deadline, 'the condition wait opened');
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
      await handle.signal(more);
      assert.deepEqual(await handle.result({ signal: AbortSignal.timeout(60_000) }), { who: 'ada', met: true });
      await replayed(earlyCondition, (await handle.history()) as unknown as HistoryEvent[]);
    });
  });
});
