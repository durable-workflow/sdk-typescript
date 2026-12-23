// The run is cancelled while a worker holds a workflow task that ends without
// a command. The worker can't have seen the request, so another task follows.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, type WorkflowContext, type WorkflowHandle } from '../../src/index.ts';
import { client, eventTypes, history, skip, unique, withWorker } from './support.ts';

const clean = defineActivity<[], string>('it.busy.clean');
const nudge = defineSignal<[]>('nudge');
const go = defineSignal<[]>('go');
const waits: Record<string, (ctx: WorkflowContext) => PromiseLike<unknown>> = {
  'a condition': (ctx) => ctx.condition('never', () => false),
  'a timer': (ctx) => ctx.sleep(600),
  'a signal': (ctx) => ctx.waitForSignal(go),
  'a race': (ctx) => ctx.race({ never: ctx.condition('never', () => false), late: ctx.sleep(600) }),
  'a group': (ctx) => ctx.all([ctx.condition('never', () => false), ctx.sleep(600)]),
  'a scope': (ctx) => ctx.cancellationScope((scope) => scope.sleep(600)),
};
const flow = defineWorkflow(
  'it.busy.flow',
  async (ctx, kind: string) => {
    ctx.setSignalHandler(nudge, () => undefined);
    try {
      return await (waits[kind] as (typeof waits)[string])(ctx);
    } catch (error) {
      if (error instanceof CancelledError) {
        await ctx.cancellationShield(() => ctx.activity(clean));
      }
      throw error;
    }
  },
  { signals: [nudge, go] },
);

describe('a run cancelled while a worker holds its workflow task', { skip }, () => {
  for (const kind of Object.keys(waits)) {
    test(`${kind}: the cleanup runs at once`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('busy');
      let cancel: WorkflowHandle | undefined;
      let cleanups = 0;
      const fetchAfterCancel: typeof fetch = async (input, init) => {
        if (cancel !== undefined && /\/workflow-tasks\/[^/]+\/(complete|fail)$/.test(String(input))) {
          const handle = cancel;
          cancel = undefined;
          await handle.requestCancellation('stop', { cleanupTimeoutSeconds: 30 });
        }
        return fetch(input, init);
      };
      const activities = [
        implementActivity(clean, async () => {
          cleanups += 1;
          return 'clean';
        }),
      ];
      await withWorker({ taskQueue, workflows: [flow], activities, fetch: fetchAfterCancel }, async () => {
        const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind] });
        await new Promise((resolve) => setTimeout(resolve, 1500));
        cancel = handle;
        await handle.signal(nudge);
        const from = performance.now();
        await assert.rejects(handle.result());
        const types = eventTypes(await history(taskQueue, String(handle.runId)));
        assert.equal(cancel, undefined, 'the signal had no task');
        assert.equal(cleanups, 1, types.join(' '));
        assert.ok(performance.now() - from < 15_000, 'the cancellation had to wait for the deadline');
      });
    });
  }
});
