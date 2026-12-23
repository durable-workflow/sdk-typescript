// Signals and updates that arrive while no worker runs: one task applies them
// all, in their order, before the workflow goes on.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';

import { ApplicationFailure, defineActivity, defineSignal, defineUpdate, defineWorkflow, fromEnvelope, type HistoryEvent, implementActivity, replay, type WorkflowDefinition } from '../../src/index.ts';
import { client, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[string], string>('it.messages.step');
const activities = [implementActivity(step, async (_ctx, name) => name)];
const put = defineSignal<[string]>('it.messages.put');
const cancel = defineSignal<[]>('it.messages.cancel');
const add = defineUpdate<[number], number>('it.messages.add');

const failing = (sum: number): number => {
  if (sum < 0) {
    throw new ApplicationFailure('not negative', { type: 'Negative', nonRetryable: true });
  }
  return sum;
};

const basket = defineWorkflow(
  'it.messages.basket',
  async (ctx) => {
    const items: string[] = [];
    let sum = 0;
    ctx.setSignalHandler(put, (item) => void items.push(item));
    ctx.setUpdateHandler(add, (by) => (sum += failing(by)));
    await ctx.activity(step, 'first');
    await ctx.condition('ten', () => sum >= 10);
    const last = await ctx.activity(step, items.join('+'));
    return { items, sum, last };
  },
  { signals: [put], updates: [add] },
);

const order = defineWorkflow(
  'it.messages.order',
  async (ctx) => {
    let cancelled = false;
    ctx.setSignalHandler(cancel, () => {
      cancelled = true;
    });
    await ctx.sleep(2);
    return cancelled ? 'cancelled' : await ctx.activity(step, 'shipped');
  },
  { signals: [cancel] },
);

const decided = defineWorkflow('it.messages.decided', async (ctx) => {
  const { key } = await ctx.race({ late: ctx.sleep(600), open: ctx.condition('open', () => true) });
  return [key, await ctx.activity(step, 'next')];
});

const later = defineWorkflow(
  'it.messages.later',
  async (ctx) => {
    let ready = false;
    ctx.setSignalHandler(cancel, () => {
      ready = true;
    });
    const { key } = await ctx.race({ ready: ctx.condition('ready', () => ready), late: ctx.sleep(600) });
    return [key, await ctx.activity(step, 'next')];
  },
  { signals: [cancel] },
);

async function replayHere(definition: unknown, handle: { history(): Promise<unknown> }): Promise<void> {
  const events = (await handle.history()) as readonly HistoryEvent[];
  const result = await replay(definition as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
  assert.equal(result.outcome, 'completed', JSON.stringify(result));
  assert.deepEqual(result.steps, []);
}

/** A basket whose worker stopped after the first task. */
async function begun(taskQueue: string) {
  const handle = await client().start(basket, { workflowId: taskQueue, taskQueue });
  await withWorker({ taskQueue, workflows: [basket], activities: [] }, async () => {
    await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('ActivityScheduled') ? true : undefined));
  });
  return handle;
}

describe('messages against a real Native Server', { skip }, () => {
  test('signals and updates that waited for a worker are answered in one task, each caller by its own', { timeout: 60_000 }, async () => {
    const taskQueue = unique('messages');
    const handle = await begun(taskQueue);
    await handle.signal(put, 'a');
    const answers = [handle.update(add, [4]), handle.update(add, [-1]), handle.update(add, [6])].map((answer) =>
      answer.then(
        (value) => value,
        (error: Error) => error.message,
      ),
    );
    await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).filter((type) => type === 'UpdateAccepted').length === 3 ? true : undefined));
    await handle.signal(put, 'b');
    await withWorker({ taskQueue, workflows: [basket], activities }, async () => {
      const values = await Promise.all(answers);
      assert.equal(values.filter((value) => /not negative/.test(String(value))).length, 1, JSON.stringify(values));
      assert.equal(values.filter((value) => value === 10).length, 1, JSON.stringify(values));
      assert.deepEqual(await handle.result(), { items: ['a', 'b'], sum: 10, last: 'a+b' });
    });
    await replayHere(basket, handle);
  });

  test('a signal that arrived while no worker ran is read after the timer that fired meanwhile', { timeout: 60_000 }, async () => {
    const taskQueue = unique('messages-order');
    const handle = await client().start(order, { workflowId: taskQueue, taskQueue });
    await withWorker({ taskQueue, workflows: [order], activities }, async () => {
      await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('TimerScheduled') ? true : undefined));
    });
    await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('TimerFired') ? true : undefined));
    await handle.signal(cancel);
    await withWorker({ taskQueue, workflows: [order], activities }, async () => {
      assert.equal(await handle.result(), 'cancelled');
    });
    await replayHere(order, handle);
  });

  test('a race whose condition is already true starts nothing else', { timeout: 60_000 }, async () => {
    const taskQueue = unique('messages-decided');
    await withWorker({ taskQueue, workflows: [decided], activities }, async () => {
      const handle = await client().start(decided, { workflowId: taskQueue, taskQueue });
      assert.deepEqual(await handle.result(), ['open', 'next']);
      const types = eventTypes(await history(taskQueue, String(handle.runId)));
      assert.ok(!types.includes('TimerScheduled'), types.join(' '));
      await replayHere(decided, handle);
    });
  });

  test('the workflow goes on in the task that found the condition of a race true', { timeout: 60_000 }, async () => {
    const taskQueue = unique('messages-later');
    await withWorker({ taskQueue, workflows: [later], activities }, async () => {
      const handle = await client().start(later, { workflowId: taskQueue, taskQueue });
      await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('ConditionWaitOpened') ? true : undefined));
      await handle.signal(cancel);
      assert.deepEqual(await handle.result(), ['ready', 'next']);
      const events = await history(taskQueue, String(handle.runId));
      const types = eventTypes(events);
      const between = types.slice(types.indexOf('ConditionWaitSatisfied') + 1, types.lastIndexOf('ActivityScheduled'));
      assert.deepEqual(between.filter((type) => !/^(SelectionResolved|TimerCancelled|SelectionOperationCancelled)$/.test(type)), []);
      await replayHere(later, handle);
    });
  });

  test('a worker that dies in such a task loses no answer and applies nothing twice', { timeout: 90_000 }, async () => {
    const taskQueue = unique('messages-dies');
    const handle = await begun(taskQueue);
    await handle.signal(put, 'a');
    const answer = handle.update(add, [10]);
    await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('UpdateAccepted') ? true : undefined));
    let dropped = 0;
    // Nothing that this worker says about its first two tasks arrives.
    const dies: typeof fetch = async (input, init) => {
      if (/\/workflow-tasks\/[^/]+\/(complete|fail)$/.test(new URL(String(input)).pathname) && dropped < 2) {
        dropped++;
        return new Response('{"reason":"lost"}', { status: 409, headers: { 'content-type': 'application/json' } });
      }
      return await fetch(input, init);
    };
    await withWorker({ taskQueue, workflows: [basket], activities, fetch: dies }, async () => {
      await eventually(async () => (dropped > 0 ? true : undefined), 30_000);
    });
    await sleep(100);
    await withWorker({ taskQueue, workflows: [basket], activities }, async () => {
      assert.equal(await answer, 10);
      assert.deepEqual(await handle.result(), { items: ['a'], sum: 10, last: 'a' });
    });
    const types = eventTypes(await history(taskQueue, String(handle.runId)));
    assert.deepEqual(['SignalApplied', 'UpdateApplied', 'UpdateCompleted'].map((type) => types.filter((each) => each === type).length), [1, 1, 1]);
    await replayHere(basket, handle);
  });
});
