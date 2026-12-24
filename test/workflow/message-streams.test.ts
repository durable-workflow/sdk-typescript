// Inbound message streams in workflow code, driven through the scripted
// Server, which delivers messages as Native's reserved signal, and replayed
// from the full history.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  type CommandStep,
  defineSignal,
  defineWorkflow,
  type HistoryEvent,
  type MessageStreamMessage,
  replay,
  type WorkflowDefinition,
  WorkflowRun,
} from '../../src/index.ts';
import { decodeTestEnvelopes, drive, History, MESSAGE_STREAM_SIGNAL, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;
type Row = [type: string, payload: Record<string, unknown>];

const runOptions = () => options({ decodePayload: decodeTestEnvelopes });

function commands(result: ActivationResult | undefined): CommandStep['command'][] {
  return (result?.steps ?? []).filter((step): step is CommandStep => step.kind === 'command').map((step) => step.command);
}

function outcome(result: ActivationResult | undefined): unknown {
  const close = commands(result).find((command) => command.type === 'complete_workflow');
  return close?.['result'];
}

function summary(messages: readonly MessageStreamMessage[]): unknown[] {
  return messages.map((message) => [message.position, message.messageId, [...message.args]]);
}

async function replaysClean(definition: Definition, history: History, input: unknown[] = []): Promise<unknown> {
  const replayed = await replay(definition, history.events, { input, decodePayload: decodeTestEnvelopes });
  assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
  assert.deepEqual(replayed.steps, []);
  return (replayed as { result: unknown }).result;
}

const receiveThree = defineWorkflow('test.streams.three', async (ctx) => {
  const stream = ctx.messageStream('orders');
  const received: MessageStreamMessage[] = [];
  while (received.length < 3) {
    received.push(...(await stream.receive(3)));
  }
  return summary(received);
}) as unknown as Definition;

describe('message streams', () => {
  for (const mode of ['warm', 'cold'] as const) {
    test(`messages are received once each in position order, ${mode}`, async () => {
      const { results, history } = await drive(
        receiveThree,
        [(h) => h.message('orders', 'a', 1, ['first', 1]), (h) => h.message('orders', 'b', 2, ['second']), (h) => h.message('orders', 'c', 3)],
        runOptions(),
        mode,
      );
      assert.deepEqual(commands(results[0]), [
        {
          type: 'open_condition_wait',
          condition_key: 'message-stream:orders:0',
          condition_definition_fingerprint: commands(results[0])[0]?.['condition_definition_fingerprint'],
        },
      ]);
      assert.equal(commands(results[1])[1]?.['condition_key'], 'message-stream:orders:1');
      assert.equal(commands(results[2])[1]?.['condition_key'], 'message-stream:orders:2');
      const expected = [
        [1, 'a', ['first', 1]],
        [2, 'b', ['second']],
        [3, 'c', []],
      ];
      assert.deepEqual(outcome(results[3]), expected);
      assert.deepEqual(await replaysClean(receiveThree, history), expected);
    });
  }

  test('the run reports each stream cursor and the wait a receive holds', async () => {
    const history = new History();
    const run = new WorkflowRun(receiveThree, runOptions());
    try {
      let result = await run.activate(history.events);
      assert.deepEqual(run.messageStreamProgress(), { cursors: [], waits: [{ stream_name: 'orders', after_position: 0 }] });
      history.record(result.steps);
      history.message('orders', 'a', 1);
      result = await run.activate(history.events, history.handOut());
      assert.deepEqual(run.messageStreamProgress(), {
        cursors: [{ stream_name: 'orders', through_position: 1 }],
        waits: [{ stream_name: 'orders', after_position: 1 }],
      });
      history.record(result.steps);
    } finally {
      run.dispose();
    }
  });

  test('messages applied while the workflow is busy are received as one batch', async () => {
    const definition = defineWorkflow('test.streams.batch', async (ctx) => {
      await ctx.sleep(10);
      const batch = await ctx.messageStream('orders').receive(2);
      const rest = await ctx.messageStream('orders').receive(5);
      return [summary(batch), summary(rest)];
    }) as unknown as Definition;
    const { results, history } = await drive(
      definition,
      [(h) => h.message('orders', 'a', 1), (h) => h.message('orders', 'b', 2), (h) => h.message('orders', 'c', 3), (h) => h.fire(1)],
      runOptions(),
    );
    const expected = [
      [
        [1, 'a', []],
        [2, 'b', []],
      ],
      [[3, 'c', []]],
    ];
    assert.deepEqual(outcome(results[4]), expected);
    assert.deepEqual(await replaysClean(definition, history), expected);
  });

  test('a repeated message id or position, and a position the cursor passed, are dropped', async () => {
    const definition = defineWorkflow('test.streams.dedup', async (ctx) => {
      const stream = ctx.messageStream('orders');
      const first = await stream.receiveOne();
      await ctx.sleep(10);
      return summary([first, ...(await stream.receive(10))]);
    }) as unknown as Definition;
    const { results, history } = await drive(
      definition,
      [
        (h) => h.message('orders', 'a', 1),
        (h) => h.message('orders', 'a', 1),
        (h) => h.message('orders', 'b', 2),
        (h) => h.message('orders', 'b', 2),
        (h) => h.message('orders', 'other', 2),
        (h) => h.message('orders', 'c', 3),
        (h) => h.fire(2),
      ],
      runOptions(),
    );
    const expected = [
      [1, 'a', []],
      [2, 'b', []],
      [3, 'c', []],
    ];
    assert.deepEqual(outcome(results.at(-1)), expected);
    assert.deepEqual(await replaysClean(definition, history), expected);
  });

  test("a continued run's cursor checkpoint sets where receives start", async () => {
    const definition = defineWorkflow('test.streams.checkpoint', async (ctx) => summary(await ctx.messageStream('orders').receive(5))) as unknown as Definition;
    const history = new History();
    history.streamCheckpoint('orders', 2);
    const run = new WorkflowRun(definition, runOptions());
    try {
      const first = await run.activate(history.events, history.handOut());
      assert.equal(commands(first)[0]?.['condition_key'], 'message-stream:orders:2');
      assert.deepEqual(run.messageStreamProgress(), {
        cursors: [{ stream_name: 'orders', through_position: 2 }],
        waits: [{ stream_name: 'orders', after_position: 2 }],
      });
      history.record(first.steps);
      history.message('orders', 'old', 2);
      history.message('orders', 'next', 3);
      const second = await run.activate(history.events, history.handOut());
      history.record(second.steps);
      assert.deepEqual(outcome(second), [[3, 'next', []]]);
    } finally {
      run.dispose();
    }
    assert.deepEqual(await replaysClean(definition, history), [[3, 'next', []]]);
  });

  test('a message that no task has applied stays unread behind a race that a signal decides', async () => {
    const go = defineSignal('go');
    const stop = defineSignal('stop');
    const more = defineSignal('more');
    const definition = defineWorkflow(
      'test.streams.behind-race',
      async (ctx) => {
        ctx.setSignalHandler(more, () => {});
        await ctx.race({ go: ctx.waitForSignal(go), stop: ctx.waitForSignal(stop) });
        const stream = ctx.messageStream('orders');
        return [(await stream.receiveOne()).messageId, (await stream.receiveOne()).messageId];
      },
      { signals: [go, stop, more] },
    ) as unknown as Definition;
    const race = new History();
    const first = new WorkflowRun(definition, runOptions());
    race.record((await first.activate(race.events)).steps);
    first.dispose();
    // The Server leaves a stream message alone until a condition is open.
    const received = (id: number, name: string, args: unknown): Row => ['SignalReceived', { signal_id: `signal-${id}`, signal_name: name, arguments: args, command: { message_sequence: id } }];
    const message = (id: number, position: number, messageId: string): Row =>
      received(id, MESSAGE_STREAM_SIGNAL, [
        { schema: 'durable-workflow.v2.message-stream.message', stream_name: 'orders', message_id: messageId, position, payload_envelope: { codec: 'test', blob: [] } },
      ]);
    const applied = (id: number, name: string, wait: Record<string, unknown> = {}): Row => ['SignalApplied', { signal_id: `signal-${id}`, signal_name: name, ...wait }];
    const cursor = (previous: number, next: number): Row => ['MessageCursorAdvanced', { stream_key: 'instance:test', previous_position: previous, new_position: next }];
    const wait = race.events.find((event) => event.event_type === 'SignalWaitOpened')?.payload as Record<string, unknown>;
    const rows: Row[] = [
      message(1, 1, 'first'),
      received(2, 'more', []),
      applied(2, 'more'),
      cursor(0, 2),
      message(3, 2, 'second'),
      received(4, 'go', []),
      applied(4, 'go', wait),
      ['SelectionResolved', { selection_group_id: wait['parallel_group_id'], member_index: 0, member_key: 'go', outcome: 'resolved' }],
      cursor(2, 4),
    ];
    const history = [...race.events];
    for (const [event_type, payload] of rows) {
      history.push({ sequence: history.length + 1, event_type, payload });
    }
    const replayed = await replay(definition, history, { decodePayload: decodeTestEnvelopes });
    assert.equal(replayed.outcome, 'open', JSON.stringify(replayed));
    assert.deepEqual((replayed.steps as CommandStep[]).map(({ command }) => [command.type, command['condition_key']]), [['open_condition_wait', 'message-stream:orders:0']]);
  });

  describe('a wait of SDK 0.6.2 for a message that the cursor of Server 3.76.0 had passed', () => {
    const go = defineSignal('go');
    const message = { schema: 'durable-workflow.v2.message-stream.message', stream_name: 'orders', message_id: 'm1', position: 1, payload_envelope: { codec: 'test', blob: [] } };
    const events = (...rows: Row[]): HistoryEvent[] => [['WorkflowStarted', {}] as Row, ...rows].map(([event_type, payload], index) => ({ sequence: index + 1, event_type, payload }));
    const arrived: Row[] = [
      ['SignalReceived', { signal_id: 'signal-1', signal_name: MESSAGE_STREAM_SIGNAL, arguments: [message], command: { message_sequence: 1 } }],
      ['SignalReceived', { signal_id: 'signal-2', signal_name: 'go', signal_wait_id: 'wait-1', arguments: [], command: { message_sequence: 2 } }],
    ];
    const cursor: Row = ['MessageCursorAdvanced', { stream_key: 'instance:test', previous_position: 0, new_position: 2 }];
    const opened = (sequence: number, after: number): Row => [
      'ConditionWaitOpened',
      { sequence, condition_key: `message-stream:orders:${after}`, condition_definition_fingerprint: 'revision:v1:1', condition_wait_id: `wait-${sequence}`, condition_wait_occurrence_id: `ts:condition:v1:${sequence}` },
    ];
    const sent = async (definition: unknown, history: HistoryEvent[]): Promise<unknown[]> => {
      const replayed = await replay(definition as Definition, history, { decodePayload: decodeTestEnvelopes });
      assert.equal(replayed.outcome, 'open', JSON.stringify(replayed));
      return (replayed.steps as CommandStep[]).map(({ command }) => command.type);
    };

    test('the wait ends with the next task', async () => {
      const definition = defineWorkflow(
        'test.streams.passed',
        async (ctx) => {
          await ctx.waitForSignal(go);
          await ctx.messageStream('orders').receiveOne();
          await ctx.sleep(5);
        },
        { signals: [go] },
      );
      const rows: Row[] = [['SignalWaitOpened', { sequence: 1, signal_name: 'go', signal_wait_id: 'wait-1' }], ...arrived, cursor, ['SignalApplied', { signal_id: 'signal-2', signal_name: 'go', sequence: 1, signal_wait_id: 'wait-1', value: [] }]];
      assert.deepEqual(await sent(definition, events(...rows)), ['start_timer']);
      assert.deepEqual(await sent(definition, events(...rows, opened(2, 0))), ['resolve_condition_wait', 'start_timer']);
    });

    test('its own task went on to the next wait', async () => {
      const definition = defineWorkflow(
        'test.streams.passed-twice',
        async (ctx) => {
          ctx.setSignalHandler(go, () => {});
          await ctx.sleep(1);
          await ctx.messageStream('orders').receiveOne();
          await ctx.messageStream('orders').receiveOne();
        },
        { signals: [go] },
      );
      const rows: Row[] = [['TimerScheduled', { sequence: 1, delay_seconds: 1 }], ...arrived, ['TimerFired', { sequence: 1 }], cursor, ['SignalApplied', { signal_id: 'signal-2', signal_name: 'go', value: [] }], opened(2, 0), opened(3, 1)];
      assert.deepEqual(await sent(definition, events(...rows)), []);
    });
  });

  test('streams are independent, and the reserved signal never reaches a signal handler', async () => {
    let handled = 0;
    const definition = defineWorkflow('test.streams.two', async (ctx) => {
      ctx.setSignalHandler(defineSignal<[]>(MESSAGE_STREAM_SIGNAL), () => {
        handled++;
      });
      const left = await ctx.messageStream('left').receiveOne();
      const right = await ctx.messageStream('right').receiveOne();
      return [left.messageId, right.messageId];
    }) as unknown as Definition;
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(definition, [(h) => h.message('right', 'r', 1), (h) => h.message('left', 'l', 1)], runOptions(), mode);
      // The run holds the right message while it waits on the left stream.
      assert.deepEqual(commands(results[1]), []);
      assert.deepEqual(outcome(results[2]), ['l', 'r']);
      assert.deepEqual(await replaysClean(definition, history), ['l', 'r']);
    }
    assert.equal(handled, 0);
  });

  test('a receive is not a combinator member: concurrent receives are refused like other ungrouped waits', async () => {
    const definition = defineWorkflow('test.streams.concurrent', async (ctx) => {
      await Promise.all([ctx.messageStream('left').receiveOne(), ctx.messageStream('right').receiveOne()]);
    }) as unknown as Definition;
    const { results } = await drive(definition, [], runOptions());
    assert.equal(results[0]?.outcome, 'refused');
    assert.equal((results[0] as { refusal?: { kind: string } }).refusal?.kind, 'ungrouped_concurrent_await');
  });

  test('a delivery that is not a message or a checkpoint is ignored', async () => {
    const { results } = await drive(
      receiveThree,
      [
        (h) => h.signal(MESSAGE_STREAM_SIGNAL, [{ schema: 'something.else', stream_name: 'orders' }]),
        (h) => h.signal(MESSAGE_STREAM_SIGNAL, [{ schema: 'durable-workflow.v2.message-stream.message', stream_name: 'orders', message_id: 'x', position: 0, payload_envelope: { codec: 'test', blob: [] } }]),
        (h) => h.signal(MESSAGE_STREAM_SIGNAL, []),
      ],
      runOptions(),
    );
    for (const result of results.slice(1)) {
      assert.equal(outcome(result), undefined);
    }
  });

  test('stream names and batch sizes are checked', async () => {
    const definition = defineWorkflow('test.streams.invalid', async (ctx) => {
      const failures: string[] = [];
      for (const name of ['', 'a b', 'x'.repeat(129), 'ü']) {
        try {
          ctx.messageStream(name);
        } catch (error) {
          failures.push(`${(error as Error).name}`);
        }
      }
      for (const size of [0, 101, 1.5]) {
        await ctx
          .messageStream('ok')
          .receive(size)
          .catch((error: Error) => failures.push(error.name));
      }
      ctx.messageStream('a.b_c:d-1');
      ctx.messageStream('x'.repeat(128));
      return failures;
    }) as unknown as Definition;
    const { results } = await drive(definition, [], runOptions());
    assert.deepEqual(outcome(results[0]), Array(7).fill('TypeError'));
  });
});
