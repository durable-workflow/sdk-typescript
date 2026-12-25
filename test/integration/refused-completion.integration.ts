// A run is cancelled while a worker runs its workflow task. If the task ends in
// a wait, the Server refuses its completion. The worker has to give the task
// back, so that the cancellation is delivered before the cleanup time ends.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, type WorkflowContext, withActivityOptions } from '../../src/index.ts';
import { client, eventTypes, history, skip, unique, withWorker } from './support.ts';

const cleanup = defineActivity<[], string>('it.refused.cleanup');
const go = defineSignal<[]>('it.refused.go');
const child = defineWorkflow('it.refused.child', async () => 'child');
const waits: Record<string, (ctx: WorkflowContext, taskQueue: string) => PromiseLike<unknown>> = {
  signal: (ctx) => ctx.waitForSignal(go),
  condition: (ctx) => ctx.condition('never', () => false),
  child: (ctx, taskQueue) => ctx.child(child, { taskQueue }),
  group: (ctx) => ctx.all([ctx.sleep(600), ctx.sleep(601)]),
  selection: (ctx, taskQueue) => ctx.race({ work: ctx.activity(withActivityOptions(cleanup, { taskQueue })), timeout: ctx.sleep(600) }),
};

const flow = defineWorkflow(
  'it.refused.flow',
  async (ctx, kind: string, taskQueue: string) => {
    try {
      await (waits[kind] as (typeof waits)[string])(ctx, `${taskQueue}-none`);
    } catch (error) {
      if (error instanceof CancelledError) {
        await ctx.activity(withActivityOptions(cleanup, { taskQueue }));
      }
      throw error;
    }
  },
  { signals: [go] },
);

describe('a signal that arrives while the last task of a run runs', { skip }, () => {
  for (const kind of ['cancels a scope', 'starts an activity']) {
    test(`doesn't stop the run if its handler ${kind}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('late-signal');
      const work = defineActivity<[], string>('it.refused.work');
      const late = defineWorkflow(
        'it.refused.late',
        async (ctx: WorkflowContext) => {
          const result = await ctx.cancellationScope(async (scope) => {
            ctx.setSignalHandler(go, () => {
              if (kind === 'cancels a scope') {
                scope.cancel('stop');
              } else {
                void ctx.activity(work);
              }
            });
            return await scope.activity(work);
          });
          await ctx.sideEffect(() => 1);
          return result;
        },
        { signals: [go] },
      );
      let sent = false;
      // The signal is accepted when the last task is about to report.
      const fetching: typeof fetch = async (input, init) => {
        if (!sent && /\/workflow-tasks\/[^/]+\/complete$/.test(String(input)) && String(init?.body).includes('complete_workflow')) {
          sent = true;
          await client().handle(taskQueue).signal(go);
        }
        return await fetch(input, init);
      };
      await withWorker({ taskQueue, workflows: [late], activities: [implementActivity(work, async () => 'done')], fetch: fetching }, async () => {
        const handle = await client().start(late, { workflowId: taskQueue, taskQueue });
        assert.equal(await handle.result({ timeoutMs: 30_000 }), 'done');
        assert.ok(sent);
        assert.ok(eventTypes(await history(taskQueue, String(handle.runId))).includes('SignalApplied'));
      });
    });
  }
});

describe('a run that is cancelled while its workflow task runs', { skip }, () => {
  for (const kind of Object.keys(waits)) {
    test(`has its whole cleanup when the task ends in a wait: ${kind}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('refused');
      let cleanups = 0;
      let answers: number[] = [];
      // Holds the first completion until the cancellation is recorded.
      const fetching: typeof fetch = async (input, init) => {
        const completes = /\/workflow-tasks\/[^/]+\/complete$/.test(String(input));
        if (completes && answers.length === 0) {
          await client().handle(taskQueue).cancel('stop', { cleanupTimeoutSeconds: 20 });
        }
        const answer = await fetch(input, init);
        if (completes) {
          answers = [...answers, answer.status];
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
        const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind, taskQueue] });
        await assert.rejects(handle.result());
        const types = eventTypes(await history(taskQueue, String(handle.runId)));
        // Server 3.75.0 takes the task back itself. Before, it refused the completion.
        assert.ok(answers[0] === 422 || answers[0] === 409, `the first completion was answered with ${answers[0]}`);
        assert.equal(types.at(-1), 'WorkflowCancelled');
        assert.ok(types.includes('CooperativeCancellationDelivered'));
        assert.equal(cleanups, 1);
      });
    });
  }
});
