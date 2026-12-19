// Signals, conditions, queries, updates, children, side effects, versions and
// continue-as-new against a real Native Server. Each run's recorded history
// is then replayed offline, cold, to show the worker sent exactly what replay
// produces.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ApplicationFailure,
  ChildWorkflowFailure,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  replay,
  type WorkflowDefinition,
  WorkflowUpdateFailedError,
} from '../../src/index.ts';
import { client, eventually, skip, unique, withWorker } from './support.ts';

const approve = defineSignal<[string]>('it.approve');
const add = defineSignal<[number]>('it.add');
const status = defineQuery<[], string>('it.status');
const addItem = defineUpdate<[string], number>('it.add-item');
const finish = defineUpdate<[], string>('it.finish');

const order = defineWorkflow(
  'it.features.order',
  async (ctx, orderId: string) => {
    const items: string[] = [];
    let finished = false;
    let state = 'collecting';
    ctx.setQueryHandler(status, () => `${state}:${items.length}`);
    ctx.setUpdateHandler(addItem, (sku) => {
      if (sku === '') {
        throw new ApplicationFailure('a sku is required', { type: 'InvalidSku', nonRetryable: true });
      }
      items.push(sku);
      return items.length;
    });
    ctx.setUpdateHandler(finish, () => {
      finished = true;
      return 'finishing';
    });
    const closed = await ctx.condition('order.finished', () => finished, { timeout: 300 });
    state = 'awaiting-approval';
    const [approver] = await ctx.waitForSignal(approve);
    state = 'approved';
    return { orderId, items, approver, closed };
  },
  { signals: [approve], queries: [status], updates: [addItem, finish] },
);

const counter = defineWorkflow(
  'it.features.counter',
  async (ctx, target: number) => {
    let total = 0;
    ctx.setSignalHandler(add, (amount) => {
      total += amount;
    });
    const reached = await ctx.condition('total.reached', () => total >= target, { timeout: 120 });
    const timedOut = await ctx.condition('never', () => false, { timeout: 1 });
    return { total, reached, timedOut };
  },
  { signals: [add] },
);

const doubler = defineWorkflow('it.features.doubler', async (ctx, value: number) => {
  if (value < 0) {
    throw new ApplicationFailure('the value is negative', { type: 'Negative', nonRetryable: true });
  }
  await ctx.sleep(1);
  return value * 2;
});

const parent = defineWorkflow('it.features.parent', async (ctx, round: number) => {
  const token = await ctx.sideEffect(() => `token-${round}`);
  const patched = await ctx.patched('double-with-child');
  const doubled = await ctx.child(doubler, { args: [round] });
  let failure = '';
  try {
    await ctx.child(doubler, { args: [-1] });
  } catch (error) {
    failure = error instanceof ChildWorkflowFailure ? `${String(error.failureType)}:${error.message}` : String(error);
  }
  const pair = await ctx.all([(m) => m.child(doubler, { args: [10] }), (m) => m.child(doubler, { args: [20] })]);
  if (round < 2) {
    return ctx.continueAsNew([round + 1]);
  }
  return { round, token, patched, doubled, failure, pair };
});

async function replayRecorded<Args extends readonly unknown[], Result>(
  definition: WorkflowDefinition<Args, Result>,
  events: readonly HistoryEvent[],
  input: unknown[],
): Promise<string> {
  const result = await replay(definition as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { input, decodePayload: (payload) => fromEnvelope(payload) });
  assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
  assert.notEqual(result.outcome, 'refused', JSON.stringify(result));
  assert.deepEqual(result.steps, [], 'replaying the recorded history sends nothing new');
  return result.outcome;
}

describe('workflow features against a real Native Server', { skip }, () => {
  test('queries, updates (including a failed one), an update-driven condition and a signal wait', async () => {
    const taskQueue = unique('ts-it-order');
    await withWorker({ taskQueue, workflows: [order] }, async () => {
      const handle = await client().start(order, { workflowId: unique('order'), taskQueue, args: ['order-1'] });
      assert.equal(await eventually(async () => (await handle.query(status).catch(() => undefined))), 'collecting:0');
      assert.equal(await handle.update(addItem, ['sku-a']), 1);
      await assert.rejects(handle.update(addItem, ['']), (error: unknown) => {
        assert.ok(error instanceof WorkflowUpdateFailedError, String(error));
        assert.equal(error.message, 'a sku is required');
        return true;
      });
      assert.equal(await handle.update(addItem, ['sku-b']), 2);
      assert.equal(await handle.query(status), 'collecting:2');
      assert.equal(await handle.update(finish, []), 'finishing');
      assert.equal(await eventually(async () => ((await handle.query(status)) === 'awaiting-approval:2' ? true : undefined)), true);
      await handle.signal(approve, 'carol');
      assert.deepEqual(await handle.result(), { orderId: 'order-1', items: ['sku-a', 'sku-b'], approver: 'carol', closed: true });
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      for (const type of ['UpdateApplied', 'UpdateCompleted', 'ConditionWaitSatisfied', 'SignalWaitOpened', 'SignalApplied', 'WorkflowCompleted']) {
        assert.ok(types.includes(type), `history records ${type}`);
      }
      assert.equal(await replayRecorded(order, events, ['order-1']), 'completed');
    });
  });

  test('a signal handler, a false wake that reopens the condition, and a condition timeout', async () => {
    const taskQueue = unique('ts-it-counter');
    await withWorker({ taskQueue, workflows: [counter] }, async () => {
      const handle = await client().start(counter, { workflowId: unique('counter'), taskQueue, args: [5] });
      const opened = async (count: number) =>
        eventually(async () =>
          (await handle.history()).filter((event) => event.event_type === 'ConditionWaitOpened').length >= count ? true : undefined,
        );
      await opened(1);
      await handle.signal(add, 2);
      await opened(2);
      await handle.signal(add, 3);
      assert.deepEqual(await handle.result(), { total: 5, reached: true, timedOut: false });
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const reopened = events.filter((event) => event.event_type === 'ConditionWaitOpened');
      assert.equal(reopened.length, 3, 'the first wait, its reopening and the timed wait');
      assert.equal(reopened[1]?.payload['condition_wait_occurrence_id'], reopened[0]?.payload['condition_wait_occurrence_id']);
      assert.ok(Number(reopened[1]?.payload['timeout_seconds']) <= 120);
      assert.equal(await replayRecorded(counter, events, [5]), 'completed');
    });
  });

  test('a side effect, a version marker, children (one failing, two in a group) and continue-as-new', async () => {
    const taskQueue = unique('ts-it-parent');
    await withWorker({ taskQueue, workflows: [parent, doubler] }, async () => {
      const workflowId = unique('parent');
      const handle = await client().start(parent, { workflowId, taskQueue, args: [1] });
      const first = await eventually(async () => {
        const description = await client().handle(workflowId, handle.runId as string).describe();
        return description.isTerminal ? description : undefined;
      }, 60_000);
      assert.equal(first.closedReason, 'continued');
      assert.deepEqual(await handle.result(), {
        round: 2,
        token: 'token-2',
        patched: true,
        doubled: 4,
        failure: 'Negative:the value is negative',
        pair: [20, 40],
      });
      const firstEvents = (await client().handle(workflowId, handle.runId as string).history()) as unknown as HistoryEvent[];
      const types = firstEvents.map((event) => event.event_type);
      for (const type of ['SideEffectRecorded', 'VersionMarkerRecorded', 'ChildWorkflowScheduled', 'ChildRunCompleted', 'ChildRunFailed', 'WorkflowContinuedAsNew']) {
        assert.ok(types.includes(type), `history records ${type}`);
      }
      assert.equal(await replayRecorded(parent, firstEvents, [1]), 'continued');
      const current = await client().handle(workflowId).describe();
      const secondEvents = (await client().handle(workflowId, current.runId as string).history()) as unknown as HistoryEvent[];
      assert.equal(secondEvents[0]?.event_type, 'WorkflowStarted');
      assert.equal(await replayRecorded(parent, secondEvents, [2]), 'completed');
    });
  });
});
