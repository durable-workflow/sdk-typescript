import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ActivityStopped,
  ApplicationFailure,
  defineActivity,
  defineWorkflow,
  implementActivity,
  WorkflowClosedError,
  WorkflowFailedError,
} from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { client, eventually, skip, unique, withWorker } from './support.ts';

const add = defineActivity<[number, number], number>('it.client.add');
const stall = defineActivity<[], string>('it.client.stall');

const sum = defineWorkflow('it.client.sum', async (ctx, a: number, b: number) => ({ total: await ctx.activity(add, a, b) }));
const refuse = defineWorkflow('it.client.refuse', async (_ctx, reason: string) => {
  throw new ApplicationFailure(reason, { type: 'Refused', nonRetryable: true });
});
const sleeper = defineWorkflow('it.client.sleeper', async (ctx) => {
  await ctx.sleep(3600);
});
const slowCleanup = defineWorkflow('it.client.slow-cleanup', async (ctx) => {
  try {
    await ctx.sleep(3600);
  } finally {
    await ctx.cancellationScope((scope) => scope.sleep(3600), { shieldParent: true });
  }
});
const staller = defineWorkflow('it.client.staller', async (ctx) => ctx.activity(stall));

describe('client against a real Native Server', { skip }, () => {
  test('start, result, describe and history', async () => {
    const taskQueue = unique('ts-it-client');
    await withWorker({ taskQueue, workflows: [sum], activities: [implementActivity(add, (_ctx, a, b) => a + b)] }, async () => {
      const handle = await client().start(sum, { workflowId: unique('sum'), taskQueue, args: [2, 40] });
      assert.equal(handle.startOutcome, 'started_new');
      assert.deepEqual(await handle.result(), { total: 42 });
      const description = await handle.describe();
      assert.equal(description.status, 'completed');
      assert.equal(description.workflowType, 'it.client.sum');
      const events = await handle.history();
      assert.deepEqual(
        events.map((event) => event.event_type).filter((type) => type !== 'ActivityStarted'),
        ['StartAccepted', 'WorkflowStarted', 'ActivityScheduled', 'ActivityCompleted', 'WorkflowCompleted'],
      );
    });
  });

  test('a history of several pages is complete, and replays', async () => {
    const taskQueue = unique('ts-it-client-long');
    const long = defineWorkflow('it.client.long', async (ctx) => {
      let sum = 0;
      for (let i = 0; i < 250; i++) sum += await ctx.sideEffect(() => i);
      return sum;
    });
    await withWorker({ taskQueue, workflows: [long] }, async () => {
      const handle = await client().start(long, { workflowId: unique('long'), taskQueue });
      assert.equal(await handle.result(), 31_125);
      const events = await handle.history();
      assert.equal(events.filter((event) => event.event_type === 'SideEffectRecorded').length, 250);
      assert.equal(new Set(events.map((event) => event.sequence)).size, events.length);
      assert.equal((await replay(long, events)).outcome, 'completed');
    });
  });

  test('a failed workflow rejects result() with its portable type', async () => {
    const taskQueue = unique('ts-it-client-fail');
    await withWorker({ taskQueue, workflows: [refuse] }, async () => {
      const handle = await client().start(refuse, { workflowId: unique('refuse'), taskQueue, args: ['over limit'] });
      await assert.rejects(handle.result(), (error: unknown) => {
        assert.ok(error instanceof WorkflowFailedError, String(error));
        assert.equal(error.message, 'over limit');
        assert.equal(error.failureType, 'Refused');
        assert.equal(error.nonRetryable, true);
        return true;
      });
    });
  });

  test('cancel closes a waiting run as cancelled; terminate closes it as terminated', async () => {
    const taskQueue = unique('ts-it-client-cancel');
    await withWorker({ taskQueue, workflows: [sleeper] }, async () => {
      const cancelled = await client().start(sleeper, { workflowId: unique('cancel'), taskQueue });
      await eventually(async () => ((await cancelled.history()).some((event) => event.event_type === 'TimerScheduled') ? true : undefined));
      const receipt = await cancelled.cancel('no longer needed', { cleanupTimeoutSeconds: 60 });
      assert.deepEqual([receipt.closed, receipt.duplicate], [false, false]);
      assert.equal(Date.parse(receipt.cleanupDeadlineAt ?? '') - Date.parse(receipt.requestedAt ?? ''), 60_000);
      await assert.rejects(cancelled.result(), (error: unknown) => error instanceof WorkflowClosedError && error.status === 'cancelled');

      const terminated = await client().start(sleeper, { workflowId: unique('terminate'), taskQueue });
      await eventually(async () => ((await terminated.history()).some((event) => event.event_type === 'TimerScheduled') ? true : undefined));
      await terminated.terminate('stop');
      await assert.rejects(terminated.result(), (error: unknown) => error instanceof WorkflowClosedError && error.status === 'terminated');
    });
  });

  test('a run that no worker has begun closes at once', async () => {
    const handle = await client().start(sleeper, { workflowId: unique('nobody'), taskQueue: unique('ts-it-client-nobody') });
    const receipt = await handle.cancel('no longer needed');
    assert.deepEqual([receipt.closed, receipt.duplicate, receipt.cleanupDeadlineAt], [true, false, null]);
    assert.equal((await handle.describe()).status, 'cancelled');
  });

  test('the Server closes a run whose cleanup takes too long', async () => {
    const taskQueue = unique('ts-it-client-slow-cleanup');
    await withWorker({ taskQueue, workflows: [slowCleanup] }, async () => {
      const handle = await client().start(slowCleanup, { workflowId: unique('slow-cleanup'), taskQueue });
      await eventually(async () => ((await handle.history()).some((event) => event.event_type === 'TimerScheduled') ? true : undefined));
      await handle.cancel('stop', { cleanupTimeoutSeconds: 2 });
      await assert.rejects(handle.result(), (error: unknown) => error instanceof WorkflowClosedError && error.status === 'cancelled' && error.closedReason === 'cleanup_timed_out');
    });
  });

  test('cancelling a run aborts a heartbeating activity with reason cancelled', async () => {
    const taskQueue = unique('ts-it-client-act-cancel');
    let reason: unknown;
    let started!: () => void;
    const running = new Promise<void>((resolve) => {
      started = resolve;
    });
    const implementation = implementActivity(stall, async (ctx) => {
      started();
      while (!ctx.signal.aborted) {
        await ctx.heartbeat();
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      reason = ctx.signal.reason;
      throw ctx.signal.reason;
    });
    await withWorker({ taskQueue, workflows: [staller], activities: [implementation] }, async () => {
      const handle = await client().start(staller, { workflowId: unique('stall'), taskQueue });
      await running;
      await handle.cancel();
      await assert.rejects(handle.result(), WorkflowClosedError);
      await eventually(async () => (reason === undefined ? undefined : true), 10_000);
    });
    assert.ok(reason instanceof ActivityStopped);
    assert.equal(reason.reason, 'cancelled');
  });
});
