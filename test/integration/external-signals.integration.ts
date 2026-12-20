// Signals from workflow code and keyed client signals against a real Native
// Server. A cold worker (sticky cache 0) replays the sender on every task.
// With DW_REPLAY_FIXTURE_DIR set, the sender's history is written there as
// the replay fixture test/workflow/fixtures/replay/external-signals.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay, ServerError, type WorkflowDefinition } from '../../src/index.ts';
import { ping, receiver, sender } from '../workflow/fixtures/replay/workflows.ts';
import { client, eventTypes, history, registered, skip, unique, withWorker } from './support.ts';

const add = defineSignal<[string]>('it.keyed.add');

const collector = defineWorkflow(
  'it.keyed.collector',
  async (ctx, wanted: number) => {
    const items: string[] = [];
    while (items.length < wanted) {
      const [item] = await ctx.waitForSignal(add);
      items.push(item);
    }
    return items;
  },
  { signals: [add] },
);

describe('signals from workflow code and keyed client signals against a real Native Server', { skip }, () => {
  test('a workflow signals another workflow, a missing one and itself, and replays without sending again', async () => {
    const taskQueue = unique('ts-it-external');
    const records: Array<[string, unknown]> = [];
    const logger = {
      info: (message: string, fields?: Record<string, unknown>) => {
        if (fields?.['workflowType'] === sender.name) {
          records.push([message, fields['outcome']]);
        }
      },
    };
    await withWorker({ taskQueue, workflows: [sender, receiver], stickyCacheSize: 0, logger }, async () => {
      await registered(taskQueue);
      const target = await client().start(receiver, { workflowId: unique('external-target'), taskQueue });
      const senderId = unique('external-sender');
      const handle = await client().start(sender, { workflowId: senderId, taskQueue, args: [target.workflowId] });
      const result = await handle.result({ signal: AbortSignal.timeout(60_000) });
      assert.equal(await target.result({ signal: AbortSignal.timeout(30_000) }), 'from-sender');

      assert.equal(result.delivered.delivered, true);
      assert.equal(result.delivered.outcome, 'delivered');
      assert.equal(result.delivered.targetWorkflowId, target.workflowId);
      assert.equal(result.delivered.targetRunId, target.runId);
      assert.equal(result.delivered.signalName, ping.name);
      assert.equal(typeof result.delivered.targetCommandId, 'string');
      assert.equal(result.delivered.retained, false);
      assert.match(String(result.delivered.requestId), /^workflow-signal:/);
      assert.deepEqual([result.missing.delivered, result.missing.outcome, result.missing.reason], [false, 'target_not_found', 'instance_not_found']);
      assert.deepEqual([result.self.delivered, result.self.outcome, result.self.reason], [false, 'rejected', 'self_target']);
      assert.deepEqual(records, [
        ['delivered', 'delivered'],
        ['missing', 'target_not_found'],
        ['self', 'rejected'],
      ]);

      // The target took the signal once, as an ordinary signal.
      const targetEvents = await history(target.workflowId, target.runId as string);
      assert.equal(eventTypes(targetEvents).filter((type) => type === 'SignalReceived').length, 1);
      // The sender recorded each signal and its outcome, once.
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      assert.equal(types.filter((type) => type === 'ExternalSignalRequested').length, 3, types.join(','));
      assert.equal(types.filter((type) => type === 'ExternalSignalDelivered').length, 1);
      assert.equal(types.filter((type) => type === 'ExternalSignalFailed').length, 2);

      const offline: string[] = [];
      const replayed = await replay(sender as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, {
        input: [target.workflowId],
        decodePayload: (payload) => fromEnvelope(payload),
        logger: { info: (message) => offline.push(message) },
      });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
      assert.deepEqual(offline, []);
      assert.deepEqual((replayed as { result: unknown }).result, result);

      const directory = process.env['DW_REPLAY_FIXTURE_DIR'];
      if (directory !== undefined && directory !== '') {
        const cluster = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
        writeFileSync(
          join(directory, 'external-signals.json'),
          `${JSON.stringify(
            {
              description: `${sender.name} recorded on Native ${String(cluster['version'])}: a delivered signal, a missing target and a signal to itself.`,
              workflow_type: sender.name,
              workflow_id: senderId,
              runs: [{ run_id: handle.runId, input: [target.workflowId], outcome: 'completed', history: events }],
              result,
            },
            null,
            2,
          )}\n`,
        );
      }
    });
  });

  test('a client signal resent with its request key is admitted once', async () => {
    const taskQueue = unique('ts-it-keyed');
    await withWorker({ taskQueue, workflows: [collector] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(collector, { workflowId: unique('keyed'), taskQueue, args: [2] });
      const key = unique('approve');
      const first = await handle.signalWithOptions(add, ['a'], { requestId: key });
      assert.equal(first.requestId, key);
      assert.equal(first.retained, false);
      const retry = await handle.signalWithOptions(add, ['a'], { requestId: key });
      assert.equal(retry.retained, true);
      assert.equal(retry.intentVerified, true);
      assert.equal(retry.commandId, first.commandId);
      await assert.rejects(handle.signalWithOptions(add, ['z'], { requestId: key }), (error: unknown) => {
        assert.ok(error instanceof ServerError, String(error));
        assert.equal(error.status, 409);
        assert.equal(error.reason, 'request_id_conflict');
        return true;
      });
      const plain = await handle.signal(add, 'b');
      assert.match(String(plain.requestId), /^sdk-typescript-/);
      assert.deepEqual(await handle.result({ signal: AbortSignal.timeout(30_000) }), ['a', 'b']);
      const types = eventTypes(await history(handle.workflowId, handle.runId as string));
      assert.equal(types.filter((type) => type === 'SignalReceived').length, 2, types.join(','));
    });
  });
});
