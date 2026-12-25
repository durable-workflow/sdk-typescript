// A run goes on when its workflow's code has other options for a step that is
// already in history: replay compares the type and the order of the steps, and
// the recorded options apply.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay, type WorkflowContext, WorkflowRun, withActivityOptions } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const decodePayload = (payload: unknown): unknown => fromEnvelope(payload);
const work = defineActivity<[number], string>('work');
const child = defineWorkflow('child', async () => 'child');
const go = defineSignal<[]>('go');
const other = defineSignal<[]>('other');
type Body = (ctx: WorkflowContext) => PromiseLike<unknown>;
const flow = (body: Body) => defineWorkflow('flow', async (ctx) => body(ctx), { signals: [go, other] });

test('the history that all SDKs share: other options for every step', async () => {
  // From conformance/continued-runs in https://github.com/durable-workflow/.github.
  const shared = JSON.parse(readFileSync(new URL('./fixtures/shared/changed-options.json', import.meta.url), 'utf8')) as { history_events: Array<HistoryEvent & { type: string }> };
  const history = shared.history_events.map((event) => ({ ...event, event_type: event.type }));
  const activity = withActivityOptions(defineActivity<[{ n: number }], string>('shared.changed-options-activity'), {
    taskQueue: 'another-queue',
    startToCloseTimeout: 31,
    scheduleToCloseTimeout: 120,
    retryPolicy: { maxAttempts: 5, backoffSeconds: [1] },
    cancellationPolicy: 'abandon',
  });
  const definition = defineWorkflow('shared.changed-options', async (ctx) => {
    await ctx.activity(activity, { n: 1 });
    await ctx.child('shared.changed-options-child', { args: [{ n: 2 }], taskQueue: 'another-queue', runTimeoutSeconds: 300, parentClosePolicy: 'abandon', cancellationPolicy: 'abandon' });
    await ctx.sleep(3600);
    await ctx.cancellationScope((scope) => scope.sleep(3600));
    return 'done';
  });
  assert.equal(history.length, 14);
  for (const length of [3, 6, 9, 12]) {
    const waiting = await replay(definition, history.slice(0, length), { decodePayload });
    assert.equal(waiting.outcome, 'open', JSON.stringify(waiting));
    assert.deepEqual(waiting.steps, []);
  }
  const ended = await replay(definition, history, { decodePayload });
  assert.equal(ended.outcome === 'completed' ? ended.result : JSON.stringify(ended), 'done');
});

test('a child whose recorded policy request_cancel is gone goes on with request_cancellation', async () => {
  const shared = readFileSync(new URL('./fixtures/shared/changed-options.json', import.meta.url), 'utf8').replaceAll('"parent_close_policy": "terminate"', '"parent_close_policy": "request_cancel"');
  assert.match(shared, /"request_cancel"/);
  const history = (JSON.parse(shared) as { history_events: Array<HistoryEvent & { type: string }> }).history_events.map((event) => ({ ...event, event_type: event.type }));
  const definition = defineWorkflow('shared.changed-options', async (ctx) => {
    await ctx.activity(defineActivity<[{ n: number }], string>('shared.changed-options-activity'), { n: 1 });
    await ctx.child('shared.changed-options-child', { args: [{ n: 2 }], parentClosePolicy: 'request_cancellation' });
    await ctx.sleep(3600);
    await ctx.cancellationScope((scope) => scope.sleep(3600));
    return 'done';
  });
  const ended = await replay(definition, history, { decodePayload });
  assert.equal(ended.outcome === 'completed' ? ended.result : JSON.stringify(ended), 'done');
});

describe('a step that is in history', () => {
  /** Records `before`'s first task, and replays it with `after`. */
  const replayed = async (before: Body, after: Body) => {
    const { history } = await drive(flow(before), [], options({ routes: stubRoutes() }), 'warm', undefined, new History({ whole: true }));
    return replay(flow(after), history.events);
  };
  const never = () => false;

  const same: Record<string, [Body, Body]> = {
    'a condition with another time limit': [(ctx) => ctx.condition('c', never, { timeout: 60 }), (ctx) => ctx.condition('c', never, { timeout: 90 })],
    'a condition that now has a time limit': [(ctx) => ctx.condition('c', never), (ctx) => ctx.condition('c', never, { timeout: 90 })],
    'a condition that no longer has a time limit': [(ctx) => ctx.condition('c', never, { timeout: 60 }), (ctx) => ctx.condition('c', never)],
    'a group whose failure now cancels the other members': [(ctx) => ctx.all([ctx.sleep(5), ctx.sleep(6)]), (ctx) => ctx.all([ctx.sleep(5), ctx.sleep(6)], { onFailure: 'cancel_remaining' })],
    'a race with other durations': [(ctx) => ctx.race({ a: ctx.sleep(5), b: ctx.activity(work, 1) }), (ctx) => ctx.race({ a: ctx.sleep(50), b: ctx.activity(work, 1) })],
    'a child with another cancellation policy': [(ctx) => ctx.child(child, { cancellationPolicy: 'abandon' }), (ctx) => ctx.child(child)],
    'a scope that is now shielded': [(ctx) => ctx.cancellationScope((scope) => scope.sleep(5)), (ctx) => ctx.cancellationScope((scope) => scope.sleep(5), { shieldParent: true })],
  };
  for (const [name, [before, after]] of Object.entries(same)) {
    test(`${name}: goes on`, async () => {
      const result = await replayed(before, after);
      assert.equal(result.outcome, 'open', JSON.stringify(result));
      assert.deepEqual(result.steps, []);
    });
  }

  const differs: Record<string, [Body, Body]> = {
    'a child with another workflow ID': [(ctx) => ctx.child(child, { workflowId: 'one' }), (ctx) => ctx.child(child, { workflowId: 'two' })],
    'a wait for another signal': [(ctx) => ctx.waitForSignal(go), (ctx) => ctx.waitForSignal(other)],
    'another condition': [(ctx) => ctx.condition('c', never), (ctx) => ctx.condition('d', never)],
    'a group that now waits for all members': [(ctx) => ctx.all([ctx.sleep(5), ctx.sleep(6)]), (ctx) => ctx.allSettled([ctx.sleep(5), ctx.sleep(6)])],
    'a timer that is now an activity': [(ctx) => ctx.sleep(5), (ctx) => ctx.activity(work, 1)],
    'a timer that is no longer in a scope': [(ctx) => ctx.cancellationScope((scope) => scope.sleep(5)), (ctx) => ctx.cancellationScope(() => ctx.sleep(5))],
  };
  for (const [name, [before, after]] of Object.entries(differs)) {
    test(`${name}: doesn't match`, async () => {
      const result = await replayed(before, after);
      assert.equal(result.outcome, 'nondeterminism', JSON.stringify(result));
    });
  }

  test('a recorded shield holds, whatever the code says now', async () => {
    const body = (shieldParent: boolean): Body => (ctx) =>
      ctx.cancellationScope((scope) => {
        ctx.setSignalHandler(go, () => {
          scope.cancel('stop');
        });
        return scope.cancellationScope((shield) => shield.sleep(5), { shieldParent });
      });
    const stub = () => options({ routes: stubRoutes() });
    const { history } = await drive(flow(body(true)), [(events) => events.signal('go')], stub(), 'warm', undefined, new History({ whole: true }));
    assert.equal(history.events.at(-1)?.event_type, 'ScopeCancellationRequested');
    const steps = async (shieldParent: boolean) => {
      const run = new WorkflowRun(flow(body(shieldParent)), stub());
      const result = await run.activate(history.events);
      run.dispose();
      assert.equal(result.outcome, 'open', JSON.stringify(result));
      return result.steps;
    };
    assert.deepEqual(await steps(true), []);
    assert.deepEqual(await steps(false), []);
  });
});
