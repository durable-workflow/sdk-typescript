// Heartbeat resume against a real Native Server: an activity heartbeats a
// checkpoint, fails, and its retry resumes from the checkpoint its claim
// carries. A local activity has no checkpoint information.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ActivityHeartbeatCheckpoint,
  ActivityHeartbeatResumeUnavailable,
  defineActivity,
  defineWorkflow,
  implementActivity,
} from '../../src/index.ts';
import { client, history, registered, skip, unique, withWorker } from './support.ts';

const batch = defineActivity<[number], { resumedFrom: number | null; acknowledgedAt: string | null; attempt: number; firstAttempt: string }>('it.heartbeat-resume.batch', {
  retryPolicy: { maxAttempts: 2, backoffSeconds: [1] },
  startToCloseTimeout: 30,
});
const localProbe = defineActivity<[], string>('it.heartbeat-resume.local');

const batchWorkflow = defineWorkflow('it.heartbeat-resume.workflow', async (ctx, rows: number) => {
  const remote = await ctx.activity(batch, rows);
  const local = await ctx.localActivity(localProbe);
  return { remote, local };
});

const firstAttempts: Array<ActivityHeartbeatCheckpoint | null | 'unavailable'> = [];

const batchImplementation = implementActivity(batch, async (ctx, rows) => {
  const checkpoint = ctx.lastHeartbeatCheckpoint();
  if (ctx.info.attemptNumber === 1) {
    firstAttempts.push(checkpoint);
    // Process half the rows, checkpointing each one, then fail.
    for (let row = 1; row <= rows / 2; row++) {
      await ctx.heartbeat({ message: `row ${row}`, details: { row, cursor: `c-${row}` } });
    }
    // A liveness-only heartbeat does not replace the checkpoint.
    await ctx.heartbeat({ message: 'still here' });
    throw new Error('the batch connection dropped');
  }
  const details = checkpoint?.details() as { row: number; cursor: string } | undefined;
  return {
    resumedFrom: details?.row ?? null,
    acknowledgedAt: checkpoint?.acknowledgedAt ?? null,
    attempt: ctx.info.attemptNumber,
    firstAttempt: String(firstAttempts[firstAttempts.length - 1]),
  };
});

const localImplementation = implementActivity(localProbe, (ctx) => {
  try {
    ctx.lastHeartbeatCheckpoint();
    return 'available';
  } catch (error) {
    return error instanceof ActivityHeartbeatResumeUnavailable ? 'unavailable' : String(error);
  }
});

describe('heartbeat resume against a real Native Server', { skip }, () => {
  test('a retry resumes from the checkpoint the failed attempt heartbeated', async (t) => {
    const info = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
    const advertised = ((info['worker_protocol'] as Record<string, unknown>)['server_capabilities'] as Record<string, unknown>)['activity_heartbeat_resume'];
    if ((advertised as Record<string, unknown> | undefined)?.['supported'] !== true) {
      t.skip('the Server does not advertise activity_heartbeat_resume');
      return;
    }
    const taskQueue = unique('ts-it-heartbeat-resume');
    await withWorker({ taskQueue, workflows: [batchWorkflow], activities: [batchImplementation, localImplementation] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(batchWorkflow, { workflowId: unique('heartbeat-resume'), taskQueue, args: [6] });
      const result = await handle.result({ signal: AbortSignal.timeout(60_000) });
      assert.equal(result.remote.attempt, 2);
      assert.equal(result.remote.resumedFrom, 3);
      assert.equal(result.remote.firstAttempt, 'null');
      assert.match(String(result.remote.acknowledgedAt), /^\d{4}-\d{2}-\d{2}T/);
      assert.equal(result.local, 'unavailable');
      const events = await history(handle.workflowId, handle.runId as string);
      const beats = events.filter((event) => event.event_type === 'ActivityHeartbeatRecorded');
      assert.ok(beats.length >= 4, `history records the heartbeats: ${beats.length}`);
      // The checkpoint is the last heartbeat with details, at the time Native recorded it.
      const checkpointed = beats.filter((event) => (event.payload['progress'] as Record<string, unknown> | undefined)?.['details'] !== undefined);
      const last = checkpointed[checkpointed.length - 1];
      assert.deepEqual((last?.payload['progress'] as Record<string, unknown>)['details'], { row: 3, cursor: 'c-3' });
      assert.equal(last?.payload['heartbeat_at'], result.remote.acknowledgedAt);
    });
  });
});
