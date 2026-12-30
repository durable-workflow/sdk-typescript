// A workflow cancels a scope and ends while a child of the scope still runs.
// The child has to be cancelled too, however fast the workflow ends.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, fromEnvelope, type HistoryEvent, implementActivity, replay, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { client, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const after = defineActivity<[], string>('it.end.after');
const sleeper = defineWorkflow('it.end.sleeper', async (ctx) => ctx.sleep(600));

const ends: Record<string, { status: string; run: (ctx: WorkflowContext, again: () => PromiseLike<never>) => Promise<string>; held?: boolean; waits?: boolean; branch?: boolean }> = {
  'returns right away': { status: 'completed', run: async () => 'ended' },
  'fails right away': {
    status: 'failed',
    run: async () => {
      throw new Error('ended');
    },
  },
  'continues as new right away': { status: 'completed', run: async (_ctx, again) => await again() },
  'returns behind a step that ended before the next task': { status: 'completed', held: true, run: async (ctx) => ctx.activity(after) },
  'returns right away, and the scope waits until the child has stopped': { status: 'completed', waits: true, run: async () => 'ended' },
  'returns right away, and a branch that nobody awaits would go on': { status: 'completed', branch: true, run: async () => 'ended' },
};

const flow = defineWorkflow('it.end.flow', async (ctx, how: string, childId: string, again = false): Promise<string> => {
  const end = ends[how] as (typeof ends)[string];
  if (again) {
    return 'ended';
  }
  // In an object, so that leaving the scope doesn't wait for the child.
  const { scope, open } = await ctx.cancellationScope(async (at) => ({
    scope: at,
    open: { child: at.child(sleeper, { workflowId: childId, cancellationPolicy: end.waits === true ? 'wait_cancellation_completed' : 'try_cancel' }) },
  }));
  open.child.ignore();
  await ctx.sleep(1);
  if (end.branch === true) {
    void open.child.catch(() => ctx.activity(after));
  }
  scope.cancel('stop');
  return end.run(ctx, () => ctx.continueAsNew([how, childId, true]) as PromiseLike<never>);
});

describe('a workflow that ends behind the cancellation of a scope', { skip, concurrency: 6 }, () => {
  for (const [how, { status, held = false }] of Object.entries(ends)) {
    test(`${how}: the child of the scope is cancelled`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('end');
      const childId = unique('end-child');
      let steps = 0;
      const done = implementActivity(after, async () => {
        steps += 1;
        return 'ended';
      });
      // With `held`, the worker asks for its next task only when the step has ended.
      let gate: Promise<unknown> = Promise.resolve();
      const ended = async (): Promise<true | undefined> => ((await history(taskQueue, String(runId))).some(({ event_type }) => event_type === 'ActivityCompleted') ? true : undefined);
      let runId: string | null = null;
      const slow: typeof fetch = async (input, init) => {
        if (String(input).endsWith('/workflow-tasks/poll')) {
          await gate;
        } else if (held && String(init?.body).includes('"schedule_activity"')) {
          gate = eventually(ended);
        }
        return fetch(input, init);
      };
      await withWorker({ taskQueue, workflows: [flow, sleeper], activities: [done], fetch: slow, maxConcurrentWorkflowTasks: 1 }, async () => {
        await registered(taskQueue);
        const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [how, childId] });
        runId = handle.runId;
        const result = handle.result({ timeoutMs: 30_000 });
        await (status === 'failed' ? assert.rejects(result) : result.then((value) => assert.equal(value, 'ended')));
        const recorded = (await history(taskQueue, String(runId))) as unknown as HistoryEvent[];
        const types = recorded.map(({ event_type }) => event_type).join(' ');
        const child = await eventually(async () => {
          const current = await client().handle(childId).describe();
          return current.isTerminal ? current : undefined;
        }).catch(() => undefined);
        assert.equal(child?.status, 'cancelled', types);
        assert.equal(steps, held ? 1 : 0, types);
        assert.equal(recorded.filter(({ event_type }) => event_type === 'CancellationScopeDeliveryPrepared').length, 1, types);
        const replayed = await replay(flow as unknown as WorkflowDefinition<readonly unknown[], unknown>, recorded, { decodePayload: (payload) => fromEnvelope(payload) });
        assert.equal(replayed.outcome, how.startsWith('continues') ? 'continued' : status, JSON.stringify(replayed));
      });
    });
  }
});
