// The Server refuses a step, and a local activity stands behind it in the same
// task. The activity ran before the Server had seen the step, and once more with
// each worker that took the task over (durable-workflow/.github#1089).

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventually, registered, skip, unique, withWorker } from './support.ts';

const note = defineActivity<[string], string>('it.refused-step.note');

/** The workflow with a stage of its own: the second worker has the corrected code. */
const withStage = (stage: string) =>
  defineWorkflow('it.refused-step.flow', async (ctx) => {
    await ctx.localActivity(note, 'before');
    await ctx.upsertSearchAttributes({ Stage: stage });
    return ctx.localActivity(note, 'after');
  });

describe('a local activity behind a step that the Server refuses', { skip }, () => {
  test('runs once, with the corrected code', { timeout: 60_000 }, async () => {
    const taskQueue = unique('refused-step');
    const ran: string[] = [];
    const activities = [
      implementActivity(note, async (_ctx, what) => {
        ran.push(what);
        return what;
      }),
    ];
    const tooLong = withStage('é'.repeat(1025));
    const handle = await withWorker({ taskQueue, workflows: [tooLong], activities }, async () => {
      await registered(taskQueue);
      const started = await client().start(tooLong, { workflowId: taskQueue, taskQueue });
      const attention = await eventually(async () => {
        const seen = (await started.describe()).raw['task_attention'] as { consecutive?: number; message: string; next_try_at?: string } | null;
        return seen !== null && (seen?.consecutive ?? 0) >= 2 ? seen : undefined;
      });
      assert.match(attention.message, /Search attribute \[Stage\]/);
      assert.ok(attention.next_try_at);
      assert.deepEqual(ran, ['before']);
      return started;
    });
    await withWorker({ taskQueue, workflows: [withStage('new')], activities }, async () => {
      assert.equal(await handle.result({ signal: AbortSignal.timeout(30_000) }), 'after');
    });
    assert.deepEqual(ran, ['before', 'after']);
  });
});
