// Runs that began with SDK 0.6.2 on Server 3.76.0 and went on after the
// upgrade, as real Servers recorded them.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay } from '../../src/index.ts';
import { upgraded } from './fixtures/upgrade/workflows.ts';

interface Recorded {
  runs: Record<string, { recorded_by_0_6_2: number; result: unknown; history: HistoryEvent[] }>;
}
const { runs } = JSON.parse(readFileSync(new URL('./fixtures/upgrade/runs.json', import.meta.url), 'utf8')) as Recorded;
const decodePayload = (payload: unknown): unknown => fromEnvelope(payload);

describe('runs that began with SDK 0.6.2 on Server 3.76.0', () => {
  for (const [name, definition] of Object.entries(upgraded)) {
    const { recorded_by_0_6_2: before, result, history } = runs[name] as Recorded['runs'][string];

    test(`${name}: replays to the recorded result`, async () => {
      const replayed = await replay(definition, history, { decodePayload });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
      assert.deepEqual((replayed as { result: unknown }).result, result);
    });

    test(`${name}: replays from every point of its history`, async () => {
      for (let length = 2; length < history.length; length++) {
        const from = history.findLastIndex((event, index) => index < length && event.event_type === 'CancellationScopeOpened');
        if (history[from + 1]?.event_type === 'MessageCursorAdvanced' && length < from + 3) {
          continue; // The task was still running: its worker had opened the scope, and the vote wasn't recorded.
        }
        const replayed = await replay(definition, history.slice(0, length), { decodePayload });
        const at = `${length} events: ${JSON.stringify(replayed)}`;
        assert.ok(replayed.outcome === 'open' || replayed.outcome === 'completed', at);
        if (replayed.outcome === 'completed') {
          assert.deepEqual(replayed.result, result, at);
        }
      }
    });

    test(`${name}: waits after the upgrade`, async () => {
      const replayed = await replay(definition, history.slice(0, before), { decodePayload });
      assert.deepEqual(replayed.steps, []);
    });
  }

  test('a scope after a signal: goes on if the worker died after it opened the scope', async () => {
    const { history } = runs['a scope after a signal'] as Recorded['runs'][string];
    const opened = history.findIndex((event) => event.event_type === 'CancellationScopeOpened');
    const { value: _, ...payload } = history.find((event) => event.event_type === 'SignalApplied')?.payload ?? {};
    // The task comes again, and Server 3.77.0 applies the signal when it hands the task out.
    const again = [...history.slice(0, opened + 1), { ...history[opened + 2], sequence: opened + 2, payload }, { ...history[opened + 1], sequence: opened + 3 }] as HistoryEvent[];
    assert.deepEqual(again.slice(-2).map((event) => event.event_type), ['SignalApplied', 'MessageCursorAdvanced']);
    const replayed = await replay(upgraded['a scope after a signal'] as (typeof upgraded)[string], again, { decodePayload });
    assert.equal(replayed.outcome, 'open', JSON.stringify(replayed));
    assert.deepEqual(replayed.steps.map((step) => (step.kind === 'command' ? step.command.type : step.route)), ['open_condition_wait']);
  });

  test('the history that all SDKs share: a scope before the signal that led to it', async () => {
    // From conformance/continued-runs in https://github.com/durable-workflow/.github.
    const shared = JSON.parse(readFileSync(new URL('./fixtures/upgrade/scope-after-signal.json', import.meta.url), 'utf8')) as { history_events: Array<HistoryEvent & { type: string }> };
    const history = shared.history_events.map((event) => ({ ...event, event_type: event.type }));
    const go = defineSignal('go');
    const definition = defineWorkflow(
      'shared.scope-after-signal',
      async (ctx) => {
        await ctx.waitForSignal(go);
        await ctx.cancellationScope((scope) => scope.sleep(5));
        return 'done';
      },
      { signals: [go] },
    );
    assert.equal(history.length, 9);
    const waiting = await replay(definition, history.slice(0, 8), { decodePayload });
    assert.equal(waiting.outcome, 'open', JSON.stringify(waiting));
    assert.deepEqual(waiting.steps, []);
    const ended = await replay(definition, history, { decodePayload });
    assert.equal(ended.outcome === 'completed' ? ended.result : ended.outcome, 'done');
  });
});
