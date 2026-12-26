// A run is cancelled while the workflow waits in a cancellation scope. The
// scope's error brings the run's own cancellation out with it, so the workflow
// has its whole cleanup, with or without a shield, long before the cleanup
// time ends.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, implementActivity, type ScopeContext, withActivityOptions } from '../../src/index.ts';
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
  async (ctx, kind: string, idle: string, cleanUp: 'plain' | 'saga' | 'shield') => {
    const work = async (): Promise<void> => {
      await ctx.cancellationScope((outer) => outer.cancellationScope((scope) => (waits[kind] as (typeof waits)[string])(scope, idle)));
    };
    if (cleanUp === 'saga') {
      await ctx.saga().run(async (compensations) => {
        compensations.addCompensation(cleanup);
        await work();
      });
      return;
    }
    try {
      await work();
    } catch (error) {
      await (cleanUp === 'shield' ? ctx.cancellationShield(() => ctx.activity(cleanup)) : ctx.activity(cleanup));
      throw error;
    }
  },
  { signals: [go] },
);

describe('a run that is cancelled while it waits in a cancellation scope', { skip }, () => {
  for (const kind of Object.keys(waits)) {
    for (const [when, cleanUp] of [
      ['the wait is open', 'plain'],
      ['the wait is open', 'shield'],
      ['the task that begins the wait runs', 'plain'],
      ['the task that begins the wait runs', 'saga'],
      ['the task that begins the wait runs', 'shield'],
    ] as const) {
      test(`has its cleanup, ${cleanUp}: ${kind}, ${when}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('in-scope');
        const running = when.startsWith('the task');
        const cancel = () => client().handle(taskQueue).cancel('stop', { cleanupTimeoutSeconds: 40 });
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
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind, `${taskQueue}-idle`, cleanUp] });
          if (!running) {
            await waiting;
            await cancel();
          }
          const from = performance.now();
          await assert.rejects(handle.result());
          assert.ok(performance.now() - from < 30_000, 'the cleanup had to wait for its deadline or a lease');
          const events = await history(taskQueue, String(handle.runId));
          const types = eventTypes(events);
          assert.equal(types.at(-1), 'WorkflowCancelled');
          assert.ok(types.includes('CancellationScopeDelivered'));
          const delivered = events.filter(({ event_type }) => event_type === 'CooperativeCancellationDelivered');
          assert.deepEqual(delivered.map(({ payload }) => payload['call_kind']), ['cancellation_scope']);
          assert.equal(cleanups, 1);
        });
      });
    }
  }
});
