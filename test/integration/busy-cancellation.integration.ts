// The run is cancelled while a worker holds its workflow task, so the worker
// can't have seen the request. If the task ends without a command, another task
// follows. If the workflow went on in it, the next step is cancelled.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, type WorkflowContext, type WorkflowHandle } from '../../src/index.ts';
import { client, eventTypes, history, skip, unique, withWorker } from './support.ts';

const clean = defineActivity<[at: string], string>('it.busy.clean');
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
/** Waits that the signal ends. */
const decided: Record<string, (ctx: WorkflowContext, nudged: () => boolean) => PromiseLike<unknown>> = {
  'a condition': (ctx, nudged) => ctx.condition('nudged', nudged),
  'a race': (ctx, nudged) => ctx.race({ nudged: ctx.condition('nudged', nudged), late: ctx.sleep(600) }),
  'a group': (ctx, nudged) => ctx.all([ctx.condition('one', nudged), ctx.condition('two', nudged)]),
};
const goesOn = defineWorkflow(
  'it.busy.goes-on',
  async (ctx, kind: string) => {
    let nudged = false;
    let at = 'the wait';
    ctx.setSignalHandler(nudge, () => {
      nudged = true;
    });
    try {
      await (decided[kind] as (typeof decided)[string])(ctx, () => nudged);
      at = 'the next step';
      await ctx.sleep(600);
    } catch (error) {
      await ctx.activity(clean, at);
      throw error;
    }
  },
  { signals: [nudge] },
);
const flow = defineWorkflow(
  'it.busy.flow',
  async (ctx, kind: string) => {
    ctx.setSignalHandler(nudge, () => undefined);
    try {
      return await (waits[kind] as (typeof waits)[string])(ctx);
    } catch (error) {
      if (error instanceof CancelledError) {
        await ctx.cancellationShield(() => ctx.activity(clean, 'the wait'));
      }
      throw error;
    }
  },
  { signals: [nudge, go] },
);

/** Starts `definition`, cancels the run in the signal's task, and returns where its cleanups say the cancellation arrived. */
async function cancelledInTask(definition: typeof flow | typeof goesOn, kind: string, worker: { stickyCacheSize?: number } = {}): Promise<string[]> {
  const taskQueue = unique('busy');
  const cleanups: string[] = [];
  let cancel: WorkflowHandle | undefined;
  const fetchAfterCancel: typeof fetch = async (input, init) => {
    if (cancel !== undefined && /\/workflow-tasks\/[^/]+\/(complete|fail)$/.test(String(input))) {
      const handle = cancel;
      cancel = undefined;
      await handle.requestCancellation('stop', { cleanupTimeoutSeconds: 30 });
    }
    return fetch(input, init);
  };
  const activities = [
    implementActivity(clean, async (_ctx, at) => {
      cleanups.push(at);
      return 'clean';
    }),
  ];
  await withWorker({ taskQueue, workflows: [definition], activities, fetch: fetchAfterCancel, ...worker }, async () => {
    const handle = await client().start(definition, { workflowId: taskQueue, taskQueue, args: [kind] });
    await new Promise((resolve) => setTimeout(resolve, 1500));
    cancel = handle;
    await handle.signal(nudge);
    const from = performance.now();
    await assert.rejects(handle.result());
    assert.equal(cancel, undefined, 'the signal had no task');
    assert.ok(performance.now() - from < 15_000, 'the cancellation had to wait for the deadline');
    assert.equal(eventTypes(await history(taskQueue, String(handle.runId))).at(-1), 'WorkflowCancelled');
  });
  return cleanups;
}

describe('a run cancelled while a worker holds its workflow task', { skip }, () => {
  for (const kind of Object.keys(waits)) {
    test(`${kind} that stays open: the cleanup runs at once`, { timeout: 60_000 }, async () => {
      assert.deepEqual(await cancelledInTask(flow, kind), ['the wait']);
    });
  }
  for (const kind of Object.keys(decided)) {
    for (const cache of [true, false]) {
      test(`${kind} that ends in this task${cache ? '' : ', replayed in every task'}: the next step is cancelled`, { timeout: 60_000 }, async () => {
        assert.deepEqual(await cancelledInTask(goesOn, kind, cache ? {} : { stickyCacheSize: 0 }), ['the next step']);
      });
    }
  }
});
