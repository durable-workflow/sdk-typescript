// A member of a group or selection has failed, and the workflow still waits for
// the others. The run or the scope is cancelled then, and every open member
// stops at once.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ApplicationFailure, CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { client, eventually, eventTypes, failedTasks, history, registered, skip, unique, withWorker } from './support.ts';

const failing = defineActivity<[], string>('after.failing', { retryPolicy: { maxAttempts: 1 } });
const slow = defineActivity<[string], string>('after.slow', { heartbeatTimeout: 30 });
const clean = defineActivity<[], string>('after.clean');
const stop = defineSignal<[]>('after.stop');
const never = defineSignal<[]>('after.never');

const broken = defineWorkflow('after.broken', async () => {
  throw ApplicationFailure.nonRetryable('broken', 'Broken');
});

const waiting = defineWorkflow('after.waiting', async (ctx) => ctx.sleep(600));

const waits: Record<string, (ctx: WorkflowContext | ScopeContext) => PromiseLike<unknown>> = {
  'any: failed activity, timer': (ctx) => ctx.any({ failed: ctx.activity(failing), open: ctx.sleep(600) }),
  'allSettled: failed, activity, timer': (ctx) => ctx.allSettled([ctx.activity(failing), ctx.activity(slow, 'a'), ctx.sleep(600)]),
  'allSettled: activity, failed': (ctx) => ctx.allSettled([ctx.activity(slow, 'a'), ctx.activity(failing)]),
  'allSettled: failed, two activities': (ctx) => ctx.allSettled([ctx.activity(failing), ctx.activity(slow, 'a'), ctx.activity(slow, 'b')]),
};

/** A child workflow in a group or selection can't be in a scope. */
const rootOnly: typeof waits = {
  'any: failed child, condition': (ctx) => ctx.any({ failed: ctx.child(broken), open: ctx.condition('never', () => false) }),
  'any: condition, failed child': (ctx) => ctx.any({ open: ctx.condition('never', () => false), failed: ctx.child(broken) }),
  'any: failed group, signal': (ctx) => ctx.any({ failed: ctx.all([ctx.child(broken), ctx.child(waiting)]), open: ctx.waitForSignal(never) }),
  'any: signal, failed group': (ctx) => ctx.any({ open: ctx.waitForSignal(never), failed: ctx.all([ctx.child(waiting), ctx.child(broken)]) }),
  'allSettled: failed child, activity': (ctx) => ctx.allSettled([ctx.child(broken), ctx.activity(slow, 'a')]),
};

const flow = defineWorkflow(
  'after.flow',
  async (ctx, wait: string, whom: string): Promise<string> => {
    let scope: ScopeContext | undefined;
    ctx.setSignalHandler(stop, () => scope?.cancel('enough'));
    const work = { ...waits, ...rootOnly }[wait] as (typeof waits)[string];
    try {
      await (whom === 'run' ? work(ctx) : ctx.cancellationScope((inner) => work((scope = inner))));
      return 'not cancelled';
    } catch (error) {
      assert.ok(error instanceof CancelledError, String(error));
      const cleaned = await ctx.activity(clean);
      if (whom === 'run') {
        throw error;
      }
      return cleaned;
    }
  },
  { signals: [stop, never] },
);

describe('a cancellation after a member has failed', { skip, concurrency: 8 }, () => {
  for (const wait of [...Object.keys(waits), ...Object.keys(rootOnly)]) {
    for (const whom of wait in rootOnly ? ['run'] : ['run', 'scope']) {
      for (const stickyCacheSize of [100, 0]) {
        test(`${wait}, the ${whom} is cancelled, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
          const taskQueue = unique('after');
          const running = new Set<string>();
          let cleaned = 0;
          const activities = [
            implementActivity(failing, async () => {
              throw ApplicationFailure.nonRetryable('no', 'No');
            }),
            implementActivity(slow, async (ctx, name) => {
              running.add(name);
              while (!ctx.signal.aborted) {
                await ctx.heartbeat().catch(() => undefined);
                await new Promise((resolve) => setTimeout(resolve, 200));
              }
              running.delete(name);
              throw ctx.signal.reason;
            }),
            implementActivity(clean, async () => `cleaned ${++cleaned}`),
          ];
          const { failed, logger } = failedTasks();
          await withWorker({ taskQueue, workflows: [flow, broken, waiting], activities, stickyCacheSize, logger }, async () => {
            await registered(taskQueue);
            const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [wait, whom] });
            const events = async (): ReturnType<typeof history> => history(taskQueue, (await handle.describe()).runId as string);
            await eventually(async () => (eventTypes(await events()).some((type) => type === 'ActivityFailed' || type === 'ChildRunFailed') ? true : undefined));
            await new Promise((resolve) => setTimeout(resolve, 500));
            await (whom === 'run' ? handle.cancel('enough') : handle.signal(stop));
            const end = await handle.result({ timeoutMs: 25_000 }).catch((error: unknown) => error);
            const recorded = await events();
            assert.equal(whom === 'run' ? (end as Error).name : end, whom === 'run' ? 'WorkflowClosedError' : 'cleaned 1', `${String(end)}: ${eventTypes(recorded).join(' ')}`);
            assert.equal(cleaned, 1);
            const slows = recorded.filter(({ event_type, payload }) => event_type === 'ActivityScheduled' && payload['activity_type'] === 'after.slow').map(({ payload }) => payload['sequence']);
            const cleanup = recorded.findIndex(({ event_type, payload }) => event_type === 'ActivityScheduled' && payload['activity_type'] === 'after.clean');
            const stopped = recorded.slice(0, cleanup).filter(({ event_type }) => event_type === 'ActivityCancelled').map(({ payload }) => payload['sequence']);
            assert.deepEqual(stopped, slows, eventTypes(recorded).join(' '));
            assert.deepEqual(failed, []);
            const replayed = await replay(flow, recorded.map((event) => ({ ...event, recorded_at: event.timestamp })) as never);
            assert.equal(replayed.outcome, whom === 'run' ? 'failed' : 'completed', JSON.stringify(replayed));
            await eventually(async () => (running.size === 0 ? true : undefined), 5_000);
          });
        });
      }
    }
  }
});
