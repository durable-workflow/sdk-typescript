// A run is cancelled, or reaches its time limit, and history has to say how its
// cleanup went. The Server goes by the marker that the SDK sends: "completed"
// only if the workflow ends with the run's own interruption.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, fromEnvelope, implementActivity, type HistoryEvent, replay, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { client, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const refund = defineActivity<[], string>('it.interruption.refund');
type Cleanup = 'finishes' | 'throws' | 'gives up' | 'runs out of time';
const cleanups: Record<Cleanup, (ctx: WorkflowContext) => Promise<unknown>> = {
  finishes: async (ctx) => ctx.activity(refund),
  throws: async () => {
    throw new Error('refund failed');
  },
  'gives up': async (ctx) =>
    ctx.cancellationScope(async (scope) => {
      scope.cancel('the refund takes too long');
      await scope.sleep(600);
    }),
  'runs out of time': async (ctx) => ctx.sleep(600),
};
const flow = defineWorkflow('it.interruption.flow', async (ctx, inScope: boolean, cleanup: Cleanup) => {
  try {
    await (inScope ? ctx.cancellationScope((outer) => outer.cancellationScope((scope) => scope.sleep(600))) : ctx.sleep(600));
  } catch (interruption) {
    await ctx.cancellationShield(() => cleanups[cleanup](ctx));
    throw interruption;
  }
});
const parent = defineWorkflow('it.interruption.parent', async (ctx, inScope: boolean, cleanup: Cleanup) =>
  ctx.child(flow, { args: [inScope, cleanup], workflowId: `${ctx.workflowId}-child`, cancellationPolicy: 'wait_cancellation_completed' }),
);

/** The history of the run once it's closed. */
const closedHistory = async (workflowId: string): Promise<HistoryEvent[]> => {
  const { runId } = await client().handle(workflowId).describe();
  return eventually(async () => {
    const events = (await history(workflowId, String(runId))) as unknown as HistoryEvent[];
    return /^Workflow(Cancelled|TimedOut|Failed|Completed|Terminated)$/.test(events.at(-1)?.event_type ?? '') ? events : undefined;
  }, 60_000);
};

const expected: Record<Cleanup, [cancelled: string, timeLimit: string]> = {
  finishes: ['completed', 'completed'],
  throws: ['failed', 'failed'],
  'gives up': ['failed', 'failed'],
  'runs out of time': ['deadline_expired', 'expired'],
};

describe('how the cleanup of an interrupted run went', { skip, concurrency: 24 }, () => {
  for (const inScope of [false, true]) {
    for (const cleanup of Object.keys(expected) as Cleanup[]) {
      for (const [index, how] of (['cancelled', 'time limit', 'cancelled through its parent'] as const).entries()) {
        test(`${how}, ${inScope ? 'in a scope' : 'outside a scope'}, the cleanup ${cleanup}`, { timeout: 90_000 }, async () => {
          const taskQueue = unique('interruption');
          await withWorker({ taskQueue, workflows: [flow, parent], activities: [implementActivity(refund, async () => 'refunded')] }, async () => {
            await registered(taskQueue);
            const options = { workflowId: taskQueue, taskQueue, args: [inScope, cleanup] as [boolean, Cleanup] };
            let run = taskQueue;
            if (how === 'time limit') {
              await client().start(flow, { ...options, executionTimeoutSeconds: 12, timeoutCleanupSeconds: 9 });
            } else {
              const handle = await client().start(how === 'cancelled' ? flow : parent, options);
              run = how === 'cancelled' ? run : `${taskQueue}-child`;
              await eventually(async () => {
                const { runId } = await client().handle(run).describe().catch(() => ({ runId: null }));
                const events = runId === null ? [] : await history(run, String(runId));
                return events.some((event) => event.event_type === 'TimerScheduled') || undefined;
              });
              await handle.cancel('sold out', { cleanupTimeoutSeconds: cleanup === 'runs out of time' ? 5 : 40 });
            }
            const events = await closedHistory(run);
            const last = events.at(-1) as HistoryEvent;
            assert.equal(last.event_type, how === 'time limit' ? 'WorkflowTimedOut' : 'WorkflowCancelled');
            const { outcome } = last.payload[how === 'time limit' ? 'timeout_cleanup' : 'cancellation_cleanup'] as { outcome: string };
            assert.equal(outcome, expected[cleanup][index === 1 ? 1 : 0], JSON.stringify(last.payload));
            const replayed = await replay(flow as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { input: [inScope, cleanup], decodePayload: (payload) => fromEnvelope(payload) });
            assert.equal(replayed.outcome, cleanup === 'runs out of time' ? 'open' : 'failed', JSON.stringify(replayed));
          });
        });
      }
    }
  }
});
