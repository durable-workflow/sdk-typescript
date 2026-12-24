// Runs that began with SDK 0.6.2 on Server 3.76.0 and went on after the
// upgrade, as real Servers recorded them.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay } from '../../src/index.ts';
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

describe('what SDK 0.6.2 recorded beside a step that is awaited later', () => {
  const go = defineSignal<[string]>('go');
  const more = defineSignal('more');
  const work = defineActivity<[string], string>('test.work');
  const events = (list: Array<[type: string, payload: Record<string, unknown>]>): HistoryEvent[] =>
    [['WorkflowStarted', {}] as const, ...list].map(([event_type, payload], index) => ({ sequence: index + 1, event_type, payload }));
  const signal = (id: number, name: string): Array<[string, Record<string, unknown>]> => [
    ['SignalReceived', { signal_id: `signal-${id}`, signal_name: name, signal_wait_id: `signal-command:signal-${id}`, arguments: [`${name} ${id}`], command: { message_sequence: id } }],
    ['MessageCursorAdvanced', { stream_key: 'instance:test', previous_position: id - 1, new_position: id }],
    ['SignalApplied', { signal_id: `signal-${id}`, signal_name: name, signal_wait_id: `signal-command:signal-${id}`, value: `${name} ${id}` }],
  ];
  const condition = (sequence: number): [string, Record<string, unknown>] => [
    'ConditionWaitOpened',
    { sequence, condition_wait_id: `condition-${sequence}`, condition_key: 'enough', condition_definition_fingerprint: 'revision:v1:1', condition_wait_occurrence_id: 'ts:condition:v1:1' },
  ];
  const satisfied = (sequence: number, by: number): [string, Record<string, unknown>] => ['ConditionWaitSatisfied', { sequence, condition_wait_id: `condition-${sequence}`, workflow_signal_id: `signal-${by}` }];

  test('a condition, and a signal wait that opened although its signal had just arrived', async () => {
    const definition = defineWorkflow(
      'test.enough',
      async (ctx) => {
        const enough = ctx.condition('enough', () => false);
        await ctx.child('test.child');
        const first = await ctx.waitForSignal(go);
        const noted = await ctx.sideEffect(() => 'noted');
        const second = await ctx.waitForSignal(go);
        await ctx.sideEffect(() => [first, noted, second]);
        await enough;
      },
      { signals: [go] },
    );
    const [arrived, ...applied] = signal(1, 'go');
    const history = events([
      condition(1),
      ['ChildWorkflowScheduled', { sequence: 2, child_workflow_type: 'test.child' }],
      arrived as [string, Record<string, unknown>],
      ['ChildRunCompleted', { sequence: 2, output: 'c' }],
      ...applied,
      satisfied(1, 1),
      condition(3),
      ...signal(2, 'go'),
      satisfied(3, 2),
      ['SideEffectRecorded', { sequence: 4, result: 'noted' }],
      ['SignalWaitOpened', { sequence: 5, signal_name: 'go', signal_wait_id: 'wait-5' }],
      condition(6),
    ]);
    const replayed = await replay(definition, history);
    assert.equal(replayed.outcome, 'open', JSON.stringify(replayed));
  });

  test('a wait in a scope that the same task opened: taken with its signal, or sent', async () => {
    const definition = defineWorkflow(
      'test.scope-wait',
      async (ctx) => {
        await ctx.sleep(1);
        const [value] = await ctx.cancellationScope((scope) => scope.waitForSignal(go));
        await ctx.activity(work, value);
      },
      { signals: [go] },
    );
    const [arrived, ...applied] = signal(1, 'go');
    const before: Array<[string, Record<string, unknown>]> = [
      ['TimerScheduled', { sequence: 1, delay_seconds: 1 }],
      arrived as [string, Record<string, unknown>],
      ['TimerFired', { sequence: 1 }],
      ['CancellationScopeOpened', { sequence: 2, scope_id: 'scope-2', parent_scope_id: 'root', shield_parent: false }],
      ...applied,
    ];
    for (const next of [
      ['ActivityScheduled', { sequence: 3, activity_type: 'test.work' }],
      ['SignalWaitOpened', { sequence: 3, signal_name: 'go', signal_wait_id: 'wait-3', cancellation_scope_id: 'scope-2' }],
    ] as Array<[string, Record<string, unknown>]>) {
      const replayed = await replay(definition, events([...before, next]));
      assert.equal(replayed.outcome, 'open', JSON.stringify(replayed));
    }
  });

  test('a race that a signal decided before it was sent, and a condition that was true at once', async () => {
    const definition = defineWorkflow(
      'test.race',
      async (ctx) => {
        let count = 0;
        ctx.setSignalHandler(more, () => {
          count++;
        });
        await ctx.activity(work, 'first');
        const race = ctx.race({ child: ctx.child('test.child'), two: ctx.condition('two', () => count >= 2) });
        await ctx.condition('one', () => count >= 1, { timeout: 5 });
        return [(await race).key, await ctx.activity(work, 'last')];
      },
      { signals: [more] },
    );
    const activity = (sequence: number): [string, Record<string, unknown>] => ['ActivityScheduled', { sequence, activity_type: 'test.work' }];
    const history = events([activity(1), ...signal(1, 'more'), ['ActivityCompleted', { sequence: 1, activity_type: 'test.work', result: 'r1' }], ...signal(2, 'more'), activity(2)]);
    const waiting = await replay(definition, history);
    assert.equal(waiting.outcome, 'open', JSON.stringify(waiting));
    assert.deepEqual(waiting.steps, []);
    const ended = await replay(definition, [...history, { sequence: history.length + 1, event_type: 'ActivityCompleted', payload: { sequence: 2, activity_type: 'test.work', result: 'r2' } }]);
    assert.deepEqual(ended.outcome === 'completed' ? ended.result : ended, ['two', 'r2']);
  });
});
