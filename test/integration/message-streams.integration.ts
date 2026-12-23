// Inbound message streams against a real Native Server: messages a client
// appends reach workflow code once each, in position order, across a
// duplicate append, a replaced worker and continue-as-new. With
// DW_REPLAY_FIXTURE_DIR set, the recorded histories are written there as the
// replay fixtures test/workflow/fixtures/replay/message-streams.json and
// message-streams-continue.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { defineWorkflow, fromEnvelope, type HistoryEvent, replay, ServerError, type WorkflowDefinition } from '../../src/index.ts';
import { streamConsumer } from '../workflow/fixtures/replay/workflows.ts';
import { client, eventTypes, eventually, history, registered, skip, unique, withWorker } from './support.ts';

type Received = { position: number; messageId: string; args: unknown[] };

async function writeFixture(file: string, fixture: Record<string, unknown>): Promise<void> {
  const directory = process.env['DW_REPLAY_FIXTURE_DIR'];
  if (directory === undefined || directory === '') {
    return;
  }
  const cluster = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
  const description = `${String(fixture['description'])} Recorded on Native ${String(cluster['version'])}.`;
  writeFileSync(join(directory, file), `${JSON.stringify({ ...fixture, description }, null, 2)}\n`);
}

const decodePayload = (payload: unknown): unknown => fromEnvelope(payload);
const definition = streamConsumer as unknown as WorkflowDefinition<readonly unknown[], unknown>;

/** Waits until the stream's consumed position reaches `position`, as an append's receipt reports it. */
async function consumedThrough(workflowId: string, position: number): Promise<void> {
  await eventually(async () => {
    const events = (await client().handle(workflowId).history()) as unknown as HistoryEvent[];
    return events.some(
      (event) => event.event_type === 'MessageCursorAdvanced' && event.payload['stream_key'] === 'orders' && Number(event.payload['new_position']) >= position,
    )
      ? true
      : undefined;
  });
}

describe('message streams against a real Native Server', { skip }, () => {
  test('appended messages are received once each, in position order, and a repeated message id delivers nothing', async () => {
    const taskQueue = unique('ts-it-streams');
    await withWorker({ taskQueue, workflows: [streamConsumer], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const handle = await client().start(streamConsumer, { workflowId: unique('streams'), taskQueue, args: [4, 0, []] });
      const first = await handle.appendMessage('orders', 'order-1', { sku: 'a' }, 1);
      assert.deepEqual([first.accepted, first.duplicate, first.outcome, first.position, first.streamName, first.messageId], [true, false, 'accepted', 1, 'orders', 'order-1']);
      assert.equal(first.runId, handle.runId);
      await consumedThrough(handle.workflowId, 1);
      const again = await handle.appendMessage('orders', 'order-1', { sku: 'a' }, 1);
      assert.deepEqual([again.accepted, again.duplicate, again.outcome, again.position, again.cursorPosition, again.runId], [true, true, 'duplicate', 1, 1, null]);
      await assert.rejects(handle.appendMessage('orders', 'order-1', { sku: 'b' }), (error: unknown) => {
        assert.ok(error instanceof ServerError, String(error));
        assert.equal(error.status, 409);
        assert.equal(error.reason, 'message_identity_conflict');
        return true;
      });
      for (const [index, id] of ['order-2', 'order-3', 'order-4'].entries()) {
        const receipt = await handle.appendMessage('orders', id, { sku: id }, index + 2);
        assert.equal(receipt.position, index + 2);
      }
      const result = (await handle.result({ signal: AbortSignal.timeout(60_000) })) as Received[];
      assert.deepEqual(
        result.map((message) => [message.position, message.messageId, message.args]),
        [
          [1, 'order-1', [{ sku: 'a' }, 1]],
          [2, 'order-2', [{ sku: 'order-2' }, 2]],
          [3, 'order-3', [{ sku: 'order-3' }, 3]],
          [4, 'order-4', [{ sku: 'order-4' }, 4]],
        ],
      );
      const events = (await history(handle.workflowId, handle.runId as string)) as unknown as HistoryEvent[];
      const cursors = events.filter((event) => event.event_type === 'MessageCursorAdvanced' && event.payload['stream_key'] === 'orders');
      assert.deepEqual(cursors.at(-1)?.payload['new_position'], 4, eventTypes(events as never).join(','));

      const replayed = await replay(definition, events, { input: [4, 0, []], decodePayload });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
      assert.deepEqual((replayed as { result: unknown }).result, result);
      await writeFixture('message-streams.json', {
        description: `${streamConsumer.name} receiving four messages of stream orders, one appended twice, with a cold replay for every task.`,
        workflow_type: streamConsumer.name,
        workflow_id: handle.workflowId,
        runs: [{ run_id: handle.runId, input: [4, 0, []], outcome: 'completed', history: events }],
        result,
      });
    });
  });

  test('messages that arrive while the workflow is busy are received after it, in order', async () => {
    const taskQueue = unique('ts-it-streams-busy');
    const busy = defineWorkflow('it.streams.busy', async (ctx) => {
      const stream = ctx.messageStream('orders');
      const ids = (await stream.receive(1)).map((message) => message.messageId);
      await ctx.sleep(2);
      while (ids.length < 4) {
        for (const message of await stream.receive(10)) {
          ids.push(message.messageId);
        }
      }
      return ids;
    });
    await withWorker({ taskQueue, workflows: [busy] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(busy, { workflowId: unique('streams-busy'), taskQueue });
      await handle.appendMessage('orders', 'm1');
      await consumedThrough(handle.workflowId, 1);
      for (const id of ['m2', 'm3', 'm4']) {
        await handle.appendMessage('orders', id);
      }
      assert.deepEqual(await handle.result({ signal: AbortSignal.timeout(60_000) }), ['m1', 'm2', 'm3', 'm4']);
      const events = (await history(handle.workflowId, handle.runId as string)) as unknown as HistoryEvent[];
      const replayed = await replay(busy as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    });
  });

  test('a replacement worker resumes the stream from history without receiving a message twice', async () => {
    const taskQueue = unique('ts-it-streams-replace');
    const workflowId = unique('streams-replace');
    let runId: string | null = null;
    await withWorker({ taskQueue, workflows: [streamConsumer] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(streamConsumer, { workflowId, taskQueue, args: [4, 0, []] });
      runId = handle.runId;
      await handle.appendMessage('orders', 'r1', 1);
      await handle.appendMessage('orders', 'r2', 2);
      await consumedThrough(workflowId, 2);
    });
    const handle = client().handle(workflowId);
    await handle.appendMessage('orders', 'r3', 3);
    await handle.appendMessage('orders', 'r2', 2);
    await handle.appendMessage('orders', 'r4', 4);
    await withWorker({ taskQueue, workflows: [streamConsumer] }, async () => {
      const result = (await handle.result({ signal: AbortSignal.timeout(60_000) })) as Received[];
      assert.deepEqual(
        result.map((message) => message.messageId),
        ['r1', 'r2', 'r3', 'r4'],
      );
    });
    const events = (await history(workflowId, runId as unknown as string)) as unknown as HistoryEvent[];
    const replayed = await replay(definition, events, { input: [4, 0, []], decodePayload });
    assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
  });

  test('continue-as-new keeps the consumed position and the unconsumed messages', async () => {
    const taskQueue = unique('ts-it-streams-continue');
    await withWorker({ taskQueue, workflows: [streamConsumer], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const handle = await client().start(streamConsumer, { workflowId: unique('streams-continue'), taskQueue, args: [6, 2, []] });
      const firstRun = handle.runId as string;
      const current = client().handle(handle.workflowId);
      for (const id of ['c1', 'c2', 'c3', 'c4', 'c5']) {
        await handle.appendMessage('orders', id, id);
      }
      await eventually(async () => {
        const description = await current.describe();
        return description.runId !== firstRun ? true : undefined;
      });
      const later = await handle.appendMessage('orders', 'c6', 'c6');
      assert.equal(later.position, 6);
      const result = (await current.result({ signal: AbortSignal.timeout(60_000) })) as Received[];
      assert.deepEqual(
        result.map((message) => [message.position, message.messageId]),
        [
          [1, 'c1'],
          [2, 'c2'],
          [3, 'c3'],
          [4, 'c4'],
          [5, 'c5'],
          [6, 'c6'],
        ],
      );
      const secondRun = (await current.describe()).runId as string;
      const first = (await history(handle.workflowId, firstRun)) as unknown as HistoryEvent[];
      const second = (await history(handle.workflowId, secondRun)) as unknown as HistoryEvent[];
      assert.ok(first.some((event) => event.event_type === 'WorkflowContinuedAsNew'), eventTypes(first as never).join(','));
      const opened = second.find((event) => event.event_type === 'ConditionWaitOpened');
      assert.match(String(opened?.payload['condition_key']), /^message-stream:orders:[2-5]$/);
      // The first run received what had arrived by its second message.
      const carried = result.slice(0, Number(String(opened?.payload['condition_key']).split(':')[2]));
      const firstReplay = await replay(definition, first, { input: [6, 2, []], decodePayload });
      assert.equal(firstReplay.outcome, 'continued', JSON.stringify(firstReplay));
      const secondReplay = await replay(definition, second, { input: [6, 0, carried], decodePayload });
      assert.equal(secondReplay.outcome, 'completed', JSON.stringify(secondReplay));
      assert.deepEqual((secondReplay as { result: unknown }).result, result);
      await writeFixture('message-streams-continue.json', {
        description: `Two runs of ${streamConsumer.name}: the first receives two messages of stream orders and continues as new, and the second receives the rest from the carried cursor.`,
        workflow_type: streamConsumer.name,
        workflow_id: handle.workflowId,
        runs: [
          { run_id: firstRun, input: [6, 2, []], outcome: 'continued', history: first },
          { run_id: secondRun, input: [6, 0, carried], outcome: 'completed', history: second },
        ],
        result,
      });
    });
  });

  test('appending to an unknown workflow is a 404', async () => {
    await assert.rejects(client().handle(unique('streams-missing')).appendMessage('orders', 'x'), (error: unknown) => {
      assert.ok(error instanceof ServerError, String(error));
      assert.equal(error.status, 404);
      return true;
    });
  });
});
