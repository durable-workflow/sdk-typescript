// Workflow identity and the replay-aware logger against a real Native
// Server: a cold worker (sticky cache 0) replays every task from the start,
// so only the logger's replay check keeps each record to one line. With
// DW_REPLAY_FIXTURE_DIR set, the run histories are written there as the
// replay fixture test/workflow/fixtures/replay/identity-continue-as-new.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { fromEnvelope, type HistoryEvent, implementActivity, replay, ServerError, type WorkflowDefinition } from '../../src/index.ts';
import { chain, echo } from '../workflow/fixtures/replay/workflows.ts';
import { client, registered, skip, unique, withWorker } from './support.ts';

describe('workflow identity and the replay-aware logger against a real Native Server', { skip }, () => {
  test('identity is stable across replays and continue-as-new, and each record is written once', async () => {
    const taskQueue = unique('ts-it-identity');
    const records: Array<{ message: string; fields: Record<string, unknown> }> = [];
    const logger = {
      info: (message: string, fields?: Record<string, unknown>) => {
        if (fields?.['workflowType'] === chain.name) {
          records.push({ message, fields });
        }
      },
    };
    const workflowId = unique('identity');
    await withWorker({ taskQueue, workflows: [chain], activities: [implementActivity(echo, (_ctx, round) => round * 10)], stickyCacheSize: 0, logger }, async () => {
      await registered(taskQueue);
      const handle = await client().start(chain, { workflowId, taskQueue, args: [1] });
      const result = await handle.result({ signal: AbortSignal.timeout(60_000) });
      const current = await client().handle(workflowId).describe();
      assert.notEqual(current.runId, handle.runId, 'the workflow continued as new');
      assert.deepEqual(result, { workflowId, runId: current.runId, round: 2 });

      // Two runs, each with a cold replay of every task: one record per line.
      assert.deepEqual(
        records.map((record) => [record.message, record.fields['runId']]),
        [
          ['round', handle.runId],
          ['echoed', handle.runId],
          ['round', current.runId],
          ['echoed', current.runId],
        ],
      );
      assert.ok(records.every((record) => record.fields['workflowId'] === workflowId));

      // Offline, identity comes from each run's WorkflowStarted, and a
      // finished history logs nothing.
      const runs = [handle.runId as string, current.runId];
      const histories: HistoryEvent[][] = [];
      for (const runId of runs) {
        histories.push((await client().handle(workflowId, runId).history()) as unknown as HistoryEvent[]);
      }
      const replayed: unknown[] = [];
      for (const [index, events] of histories.entries()) {
        const offline: string[] = [];
        const outcome = await replay(chain as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, {
          input: [index + 1],
          decodePayload: (payload) => fromEnvelope(payload),
          logger: { info: (message) => offline.push(message) },
        });
        assert.equal(outcome.outcome, index === 0 ? 'continued' : 'completed', JSON.stringify(outcome));
        assert.deepEqual(outcome.steps, []);
        assert.deepEqual(offline, []);
        replayed.push(outcome.outcome === 'completed' ? outcome.result : null);
      }
      assert.deepEqual(replayed[1], result);

      const directory = process.env['DW_REPLAY_FIXTURE_DIR'];
      if (directory !== undefined && directory !== '') {
        const cluster = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
        writeFileSync(
          join(directory, 'identity-continue-as-new.json'),
          `${JSON.stringify(
            {
              description: `Two runs of ${chain.name} recorded on Native ${String(cluster['version'])}: round 1 continues as new into round 2, which returns its identity.`,
              workflow_type: chain.name,
              workflow_id: workflowId,
              runs: runs.map((runId, index) => ({ run_id: runId, input: [index + 1], outcome: index === 0 ? 'continued' : 'completed', history: histories[index] })),
              result,
            },
            null,
            2,
          )}\n`,
        );
      }
    });
  });

  test('a second start of an open workflow id is refused by default', async () => {
    const taskQueue = unique('ts-it-identity-duplicate');
    const workflowId = unique('duplicate');
    const first = await client().start(chain, { workflowId, taskQueue, args: [1] });
    assert.equal(first.startOutcome, 'started_new');
    await assert.rejects(client().start(chain, { workflowId, taskQueue, args: [1] }), (error: unknown) => {
      assert.ok(error instanceof ServerError, String(error));
      assert.equal(error.status, 409);
      assert.equal(error.reason, 'instance_already_started');
      return true;
    });
    const reused = await client().start(chain, { workflowId, taskQueue, args: [1], duplicatePolicy: 'use-existing' });
    assert.equal(reused.runId, first.runId);
    assert.equal(reused.startOutcome, 'returned_existing_active');
    await first.terminate('test cleanup');
  });
});
