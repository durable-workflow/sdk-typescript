// Child workflow retry policies against a real Native Server. A cold
// worker (sticky cache 0) replays the parent on every task. With
// DW_REPLAY_FIXTURE_DIR set, the parent's history is written there as the
// replay fixture test/workflow/fixtures/replay/child-retries.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { fromEnvelope, type HistoryEvent, implementActivity, replay, type WorkflowDefinition } from '../../src/index.ts';
import { childAttempt, flakyChild, retryingParent } from '../workflow/fixtures/replay/workflows.ts';
import { client, history, registered, skip, unique, withWorker } from './support.ts';

const calls = new Map<string, number>();
const attempt = implementActivity(childAttempt, (_ctx, key) => {
  const count = (calls.get(key) ?? 0) + 1;
  calls.set(key, count);
  return count;
});

async function clusterCapabilities(): Promise<Record<string, unknown>> {
  const info = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
  return (info['capabilities'] ?? {}) as Record<string, unknown>;
}

describe('child workflow retry policies against a real Native Server', { skip }, () => {
  test('a retried child succeeds, exhausts its attempts, or stops at a non-retryable failure, and the parent replays', async (t) => {
    if ((await clusterCapabilities())['child_workflow_retry_policy'] !== true) {
      t.skip('the Server does not advertise child_workflow_retry_policy');
      return;
    }
    const taskQueue = unique('ts-it-child-retry');
    await withWorker({ taskQueue, workflows: [retryingParent, flakyChild], activities: [attempt], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const parentId = unique('child-retry');
      const handle = await client().start(retryingParent, { workflowId: parentId, taskQueue });
      const result = await handle.result({ signal: AbortSignal.timeout(90_000) });

      assert.equal(result.recovered.attempt, 2);
      assert.equal(result.exhausted?.['failureType'], 'Flaky');
      assert.equal(result.exhausted?.['message'], 'run 2 failed');
      assert.equal(result.exhausted?.['childWorkflowId'], `${parentId}-always`);
      assert.equal(result.fatal?.['failureType'], 'FatalError');
      assert.equal(result.fatal?.['message'], 'fatal on run 1');
      assert.equal(result.flagged?.['failureType'], 'Stopped');
      assert.equal(result.flagged?.['nonRetryable'], true);
      assert.equal(result.flagged?.['message'], 'stopped on run 1');

      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      // One start per child, a started run per attempt, and one outcome each.
      assert.equal(types.filter((type) => type === 'ChildWorkflowScheduled').length, 4, types.join(','));
      assert.equal(types.filter((type) => type === 'ChildRunStarted').length, 6, types.join(','));
      assert.equal(types.filter((type) => type === 'ChildRunCompleted').length, 1, types.join(','));
      assert.equal(types.filter((type) => type === 'ChildRunFailed').length, 3, types.join(','));
      const scheduled = events.find((event) => event.event_type === 'ChildWorkflowScheduled');
      assert.deepEqual((scheduled?.payload['retry_policy'] as Record<string, unknown>)['max_attempts'], 3);
      // The retry is a new run of the same child workflow id, which the parent's outcome names.
      const runs = events.filter((event) => event.event_type === 'ChildRunStarted' && event.payload['sequence'] === scheduled?.payload['sequence']);
      assert.equal(runs.length, 2);
      assert.notEqual(runs[0]?.payload['child_workflow_run_id'], runs[1]?.payload['child_workflow_run_id']);
      assert.equal(result.recovered.runId, runs[1]?.payload['child_workflow_run_id']);
      const childHistory = await history(`${parentId}-once`, result.recovered.runId);
      assert.ok(childHistory.some((event) => event.event_type === 'WorkflowCompleted'));

      const replayed = await replay(retryingParent as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, {
        input: [],
        decodePayload: (payload) => fromEnvelope(payload),
      });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
      assert.deepEqual((replayed as { result: unknown }).result, result);

      const directory = process.env['DW_REPLAY_FIXTURE_DIR'];
      if (directory !== undefined && directory !== '') {
        const cluster = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
        writeFileSync(
          join(directory, 'child-retries.json'),
          `${JSON.stringify(
            {
              description: `${retryingParent.name} recorded on Native ${String(cluster['version'])}: a child retried to success, one that exhausts its attempts, and two non-retryable failures.`,
              workflow_type: retryingParent.name,
              workflow_id: parentId,
              runs: [{ run_id: handle.runId, input: [], outcome: 'completed', history: events }],
              result,
            },
            null,
            2,
          )}\n`,
        );
      }
    });
  });
});
