// A run is cancelled while the workflow waits in a cancellation scope. The
// workflow sees the scope's cancellation and then the run's own, and has its
// whole cleanup long before the cleanup time ends.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, type ScopeContext, withActivityOptions } from '../../src/index.ts';
import { client, eventTypes, history, skip, unique, withWorker } from './support.ts';

const cleanup = defineActivity<[], string>('it.in-scope.cleanup');
const go = defineSignal<[]>('it.in-scope.go');
const child = defineWorkflow('it.in-scope.child', async () => 'child');
/** `idle` is a task queue without a worker. */
const waits: Record<string, (scope: ScopeContext, idle: string) => PromiseLike<unknown>> = {
  activity: (scope, idle) => scope.activity(withActivityOptions(cleanup, { taskQueue: idle })),
  timer: (scope) => scope.sleep(600),
  signal: (scope) => scope.waitForSignal(go),
  condition: (scope) => scope.condition('never', () => false),
  child: (scope, idle) => scope.child(child, { taskQueue: idle }),
  group: (scope) => scope.all([scope.sleep(600), scope.sleep(601)]),
  selection: (scope, idle) => scope.race({ work: scope.activity(withActivityOptions(cleanup, { taskQueue: idle })), timeout: scope.sleep(600) }),
};

const flow = defineWorkflow(
  'it.in-scope.flow',
  async (ctx, kind: string, idle: string, saga: boolean) => {
    const work = async (): Promise<void> => {
      await ctx.cancellationScope((outer) => outer.cancellationScope((scope) => (waits[kind] as (typeof waits)[string])(scope, idle)));
    };
    if (saga) {
      await ctx.saga().run(async (compensations) => {
        compensations.addCompensation(cleanup);
        await work();
      });
      return;
    }
    try {
      await work();
    } catch (error) {
      await ctx.activity(cleanup).catch((second: unknown) => {
        assert.ok(second instanceof CancelledError && second.scopeId === 'root');
        return ctx.activity(cleanup);
      });
      throw error;
    }
  },
  { signals: [go] },
);

describe('a run that is cancelled while it waits in a cancellation scope', { skip }, () => {
  for (const kind of Object.keys(waits)) {
    for (const [when, saga] of [
      ['the wait is open', false],
      ['the task that begins the wait runs', false],
      ['the task that begins the wait runs', true],
    ] as const) {
      test(`has its cleanup${saga ? ' in a saga' : ''}: ${kind}, ${when}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('in-scope');
        const running = when.startsWith('the task');
        const cancel = () => client().handle(taskQueue).requestCancellation('stop', { cleanupTimeoutSeconds: 40 });
        let cleanups = 0;
        let completions = 0;
        let begun: () => void = () => undefined;
        const waiting = new Promise<void>((resolve) => {
          begun = resolve;
        });
        const fetching: typeof fetch = async (input, init) => {
          const completes = /\/workflow-tasks\/[^/]+\/complete$/.test(String(input));
          if (completes && running && completions === 0) {
            await cancel();
          }
          const answer = await fetch(input, init);
          if (completes) {
            completions += 1;
            begun();
          }
          return answer;
        };
        const activities = [
          implementActivity(cleanup, async () => {
            cleanups += 1;
            return 'clean';
          }),
        ];
        await withWorker({ taskQueue, workflows: [flow], activities, fetch: fetching }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind, `${taskQueue}-idle`, saga] });
          if (!running) {
            await waiting;
            await cancel();
          }
          const from = performance.now();
          await assert.rejects(handle.result());
          assert.ok(performance.now() - from < 30_000, 'the cleanup had to wait for its deadline or a lease');
          const types = eventTypes(await history(taskQueue, String(handle.runId)));
          assert.equal(types.at(-1), 'WorkflowCancelled');
          assert.ok(types.includes('CancellationScopeDelivered'));
          assert.equal(types.includes('CooperativeCancellationDelivered'), !saga);
          assert.equal(cleanups, 1);
        });
      });
    }
  }
});
