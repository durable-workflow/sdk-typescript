import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ActivityStopped, ApplicationFailure, defineActivity, defineWorkflow, implementActivity } from '../../src/index.ts';
import { closed, eventTypes, history, skip, start, unique, withWorker } from './support.ts';

const greet = defineActivity<[string], string>('it.greet');
const decline = defineActivity<[], never>('it.decline');
const progress = defineActivity<[number], number>('it.progress');

const activities = [
  implementActivity(greet, async (_ctx, name) => `hello ${name}`),
  implementActivity(decline, () => {
    throw ApplicationFailure.nonRetryable('card declined', 'PaymentDeclined');
  }),
  implementActivity(progress, async (ctx, steps) => {
    for (let step = 1; step <= steps; step++) {
      await ctx.heartbeat({ message: `step ${step}`, current: step, total: steps });
    }
    return steps;
  }),
];

const tour = defineWorkflow('it.tour', async (ctx, name: string) => {
  const first = await ctx.activity(greet, name);
  const [left, right] = await ctx.all([ctx.activity(greet, 'left'), (m) => m.activity(greet, 'right')]);
  await ctx.sleep(1);
  let failure = '';
  try {
    await ctx.activity(decline);
  } catch (error) {
    const recorded = error as { name: string; failureType: string | null; nonRetryable: boolean; message: string };
    failure = `${recorded.name}/${String(recorded.failureType)}/${recorded.message}/${String(recorded.nonRetryable)}`;
  }
  const race = await ctx.race({ work: ctx.activity(greet, 'race'), timeout: ctx.sleep(60) });
  const settled = await ctx.allSettled([ctx.activity(decline), ctx.activity(progress, 3)]);
  return {
    first,
    left,
    right,
    failure,
    winner: race.key,
    settled: settled.map((result) => result.status),
  };
});

const failing = defineWorkflow('it.failing', async (ctx) => {
  await ctx.activity(decline);
});

describe('worker against a real Native Server', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`activities, groups, timers, failures and a race end to end (sticky cache ${stickyCacheSize})`, async () => {
      const taskQueue = unique('ts-it-tour');
      const workflowId = unique('tour');
      await withWorker({ taskQueue, workflows: [tour], activities, stickyCacheSize }, async () => {
        const runId = await start(workflowId, 'it.tour', taskQueue, ['ada']);
        const run = await closed(workflowId);
        assert.equal(run['status'], 'completed');
        assert.deepEqual(run['output'], {
          first: 'hello ada',
          left: 'hello left',
          right: 'hello right',
          failure: 'ActivityFailure/PaymentDeclined/card declined/true',
          winner: 'work',
          settled: ['rejected', 'fulfilled'],
        });
        const events = eventTypes(await history(workflowId, runId));
        assert.ok(events.includes('SelectionResolved'));
        assert.ok(events.includes('ActivityHeartbeatRecorded'));
        assert.equal(events.at(-1), 'WorkflowCompleted');
      });
    });
  }

  test('an uncaught failure fails the workflow with its portable type', async () => {
    const taskQueue = unique('ts-it-fail');
    const workflowId = unique('failing');
    await withWorker({ taskQueue, workflows: [failing], activities }, async () => {
      const runId = await start(workflowId, 'it.failing', taskQueue, []);
      const run = await closed(workflowId);
      assert.equal(run['status'], 'failed');
      const events = await history(workflowId, runId);
      const failed = events.at(-1);
      assert.equal(failed?.event_type, 'WorkflowFailed');
      assert.match(JSON.stringify(failed?.payload), /card declined/);
    });
  });

  test('shutdown aborts a running activity with worker_shutdown after the grace period', async () => {
    const taskQueue = unique('ts-it-shutdown');
    const wait = defineActivity<[], string>('it.wait');
    let stopped: unknown;
    let began!: () => void;
    const running = new Promise<void>((resolve) => {
      began = resolve;
    });
    const waiter = defineWorkflow('it.waiter', async (ctx) => ctx.activity(wait));
    const workflowId = unique('waiter');
    await withWorker(
      {
        taskQueue,
        workflows: [waiter],
        activities: [
          implementActivity(wait, (ctx) => {
            began();
            return new Promise<string>((_resolve, reject) => {
              ctx.signal.addEventListener('abort', () => {
                stopped = ctx.signal.reason;
                reject(ctx.signal.reason);
              });
            });
          }),
        ],
        activityShutdownGraceMs: 50,
      },
      async () => {
        await start(workflowId, 'it.waiter', taskQueue, []);
        await running;
      },
    );
    assert.ok(stopped instanceof ActivityStopped);
    assert.equal(stopped.reason, 'worker_shutdown');
  });
});
