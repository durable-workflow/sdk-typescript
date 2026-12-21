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
  type MessageStreamMessage,
  replay,
  type WorkflowDefinition,
  WorkflowRun,
} from '../../src/index.ts';
import { decodeTestEnvelopes, drive, History, MESSAGE_STREAM_SIGNAL, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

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
          condition_wait_occurrence_id: commands(results[0])[0]?.['condition_wait_occurrence_id'],
        },
      ]);
      assert.equal(commands(results[1])[0]?.['condition_key'], 'message-stream:orders:1');
      assert.equal(commands(results[2])[0]?.['condition_key'], 'message-stream:orders:2');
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
      const claim = history.message('orders', 'a', 1);
      result = await run.activate(history.events, claim);
      history.claimed(claim);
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
      const first = await run.activate(history.events);
      assert.equal(commands(first)[0]?.['condition_key'], 'message-stream:orders:2');
      assert.deepEqual(run.messageStreamProgress(), {
        cursors: [{ stream_name: 'orders', through_position: 2 }],
        waits: [{ stream_name: 'orders', after_position: 2 }],
      });
      history.record(first.steps);
      history.message('orders', 'old', 2);
      const claim = history.message('orders', 'next', 3);
      const second = await run.activate(history.events, claim);
      history.claimed(claim);
      history.record(second.steps);
      assert.deepEqual(outcome(second), [[3, 'next', []]]);
    } finally {
      run.dispose();
    }
    assert.deepEqual(await replaysClean(definition, history), [[3, 'next', []]]);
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
      // Native satisfies the left wait on the right message too; the run
      // holds that message and waits on the left stream again.
      assert.equal(commands(results[1])[0]?.['condition_key'], 'message-stream:left:0');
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
