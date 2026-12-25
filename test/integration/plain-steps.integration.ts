// `Promise.all` and its relatives over plain steps, and a cancellation while
// the workflow awaits them (sdk-typescript#206, server#2215).

import assert from 'node:assert/strict';
import { before, describe, test } from 'node:test';

import { ApplicationFailure, defineActivity, defineSignal, defineWorkflow, fromEnvelope, implementActivity, replay, withActivityOptions, type WorkflowContext } from '../../src/index.ts';
import { client, control, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

const quick = defineActivity<[string], string>('plain.quick');
const long = defineActivity<[], string>('plain.long', { startToCloseTimeout: 120 });
/** The Server delivers the cancellation only when this activity has stopped. */
const stopsFirst = withActivityOptions(long, { cancellationPolicy: 'wait_cancellation_completed' });
const go = defineSignal<[]>('plain.go');
const child = defineWorkflow('plain.child', async (ctx) => ctx.sleep(120));

let supported = false;
before(async () => {
  if (skip === false) {
    const info = await control().request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
    supported = /"cancellation_awaited_steps":true/.test(JSON.stringify(info));
  }
});

interface Shape {
  run: (ctx: WorkflowContext) => PromiseLike<unknown>;
  /** What history has when the cancellation comes. */
  after: Record<string, number>;
  /** What the cancellation records, beside the delivery. */
  ends: Record<string, number>;
}

const waiting: Record<string, Shape> = {
  'two activities': { run: (ctx) => Promise.all([ctx.activity(long), ctx.activity(long)]), after: { ActivityStarted: 2 }, ends: { ActivityCancelled: 2 } },
  'an activity, a timer, a signal and a child': {
    run: (ctx) => Promise.all([ctx.activity(long), ctx.sleep(120), ctx.waitForSignal(go), ctx.child(child, { cancellationPolicy: 'try_cancel' })]),
    after: { ActivityStarted: 1, ChildRunStarted: 1, SignalWaitOpened: 1 },
    ends: { ActivityCancelled: 1, TimerCancelled: 1, ChildRunCancelled: 1 },
  },
  'a step that has ended and one that is open': {
    run: (ctx) => Promise.all([ctx.activity(quick, 'a'), ctx.activity(long)]),
    after: { ActivityStarted: 2, ActivityCompleted: 1 },
    ends: { ActivityCancelled: 1 },
  },
  'branches with steps of their own': {
    run: (ctx) =>
      Promise.all(
        ['a', 'b'].map(async (name) => {
          await ctx.activity(quick, name);
          await ctx.activity(long);
        }),
      ),
    after: { ActivityStarted: 4, ActivityCompleted: 2 },
    ends: { ActivityCancelled: 2 },
  },
  'Promise.race': { run: (ctx) => Promise.race([ctx.activity(long), ctx.sleep(120)]), after: { ActivityStarted: 1 }, ends: { ActivityCancelled: 1, TimerCancelled: 1 } },
  'an activity that has to stop first, and a timer': {
    run: (ctx) => Promise.all([ctx.activity(stopsFirst), ctx.sleep(120)]),
    after: { ActivityStarted: 1 },
    ends: { ActivityCancelled: 1, TimerCancelled: 1 },
  },
  'a timer, a signal and an activity that has to stop first': {
    run: (ctx) => Promise.race([ctx.sleep(120), ctx.waitForSignal(go), ctx.activity(stopsFirst)]),
    after: { ActivityStarted: 1, SignalWaitOpened: 1 },
    ends: { ActivityCancelled: 1, TimerCancelled: 1 },
  },
  'two activities that have to stop first': {
    run: (ctx) => Promise.all([ctx.activity(stopsFirst), ctx.activity(stopsFirst)]),
    after: { ActivityStarted: 2 },
    ends: { ActivityCancelled: 2 },
  },
  'a group beside a step': {
    run: (ctx) => Promise.all([ctx.all([ctx.activity(long), ctx.sleep(120)]), ctx.activity(long)]),
    after: { ActivityStarted: 2 },
    ends: { ActivityCancelled: 2, TimerCancelled: 1 },
  },
};

const cancelled = defineWorkflow(
  'plain.cancelled',
  async (ctx, name: string): Promise<void> => {
    try {
      await (waiting[name] as Shape).run(ctx);
    } finally {
      await Promise.all([ctx.activity(quick, 'cleanup 1'), ctx.activity(quick, 'cleanup 2')]);
    }
  },
  { signals: [go] },
);

const order = defineWorkflow('plain.order', async (ctx): Promise<unknown> => {
  const all = await Promise.all([ctx.activity(quick, 'a'), ctx.sleep(1).then(() => 'slept'), ctx.activity(quick, 'b')]);
  const settled = await Promise.allSettled(['c', 'fail'].map((name) => ctx.activity(quick, name)));
  const any = await Promise.any([ctx.activity(quick, 'fail'), ctx.activity(quick, 'd')]);
  return [all, settled.map(({ status }) => status), any];
});

const activities = [
  implementActivity(quick, async (_context, name) => {
    if (name === 'fail') {
      throw new ApplicationFailure('no', { nonRetryable: true });
    }
    return name;
  }),
  implementActivity(long, async (context) => {
    while (!context.signal.aborted) {
      await context.heartbeat();
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    return 'stopped';
  }),
];
const count = (types: readonly string[], type: string): number => types.filter((found) => found === type).length;

describe('plain steps that are awaited together', { skip, concurrency: 4 }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`Promise.all, allSettled and any, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async (t) => {
      if (!supported) {
        t.skip('the Server cancels only one awaited step at a time');
        return;
      }
      const taskQueue = unique('plain');
      await withWorker({ taskQueue, workflows: [order], activities, stickyCacheSize }, async () => {
        const handle = await client().start(order, { workflowId: taskQueue, taskQueue });
        assert.deepEqual(await handle.result({ timeoutMs: 45_000 }), [['a', 'slept', 'b'], ['fulfilled', 'rejected'], 'd']);
      });
    });

    for (const [name, shape] of Object.entries(waiting)) {
      test(`a cancelled run ends ${name}, sticky cache ${stickyCacheSize}`, { timeout: 90_000 }, async (t) => {
        if (!supported) {
          t.skip('the Server cancels only one awaited step at a time');
          return;
        }
        const taskQueue = unique('plain');
        await withWorker({ taskQueue, workflows: [cancelled, child], activities, stickyCacheSize }, async () => {
          const handle = await client().start(cancelled, { workflowId: taskQueue, taskQueue, args: [name] });
          const events = () => history(taskQueue, String(handle.runId));
          await eventually(async () => {
            const types = eventTypes(await events());
            return Object.entries(shape.after).every(([type, times]) => count(types, type) >= times) || undefined;
          });
          await new Promise((resolve) => setTimeout(resolve, 300));
          await handle.cancel('stop');
          const closed = await eventually(async () => {
            const described = await handle.describe();
            return described.isTerminal ? described : undefined;
          }).catch(async () => assert.fail(`the run is still open: ${eventTypes(await events()).join()}`));
          assert.equal(closed.status, 'cancelled');
          const recorded = await events();
          const types = eventTypes(recorded);
          assert.deepEqual(Object.fromEntries(Object.keys(shape.ends).map((type) => [type, count(types, type)])), shape.ends, types.join());
          assert.equal(count(types, 'CooperativeCancellationDelivered'), 1);
          const cleanup = types.slice(types.indexOf('CooperativeCancellationDelivered'));
          assert.equal(count(cleanup, 'ActivityCompleted'), 2, 'the cleanup ran');
          const again = await replay(cancelled, recorded as never, { decodePayload: (payload) => fromEnvelope(payload) });
          assert.notEqual(again.outcome, 'open', JSON.stringify(again));
        });
      });
    }
  }
});
