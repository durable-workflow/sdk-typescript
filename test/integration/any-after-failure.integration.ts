// The first member of `ctx.any()` to end has failed. The workflow waits for the
// other one, so what that one waits for has to reach it.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ApplicationFailure, defineSignal, defineWorkflow, type ScopeContext, type SelectionResult, type WorkflowContext } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { client, eventually, eventTypes, failedTasks, history, registered, skip, unique, withWorker } from './support.ts';

const go = defineSignal<[string]>('any.go');

const broken = defineWorkflow('any.broken', async () => {
  throw ApplicationFailure.nonRetryable('broken', 'Broken');
});

type Ctx = WorkflowContext | ScopeContext;

const selections: Record<string, (ctx: Ctx, arrived: () => boolean) => PromiseLike<SelectionResult>> = {
  'child, signal': (ctx) => ctx.any({ failed: ctx.child(broken), open: ctx.waitForSignal(go) }),
  'signal, child': (ctx) => ctx.any({ open: ctx.waitForSignal(go), failed: ctx.child(broken) }),
  'group, signal': (ctx) => ctx.any({ failed: ctx.all([ctx.child(broken), ctx.child(broken)]), open: ctx.waitForSignal(go) }),
  'child, condition': (ctx, arrived) => ctx.any({ failed: ctx.child(broken), open: ctx.condition('arrived', arrived) }),
  'condition, child': (ctx, arrived) => ctx.any({ open: ctx.condition('arrived', arrived), failed: ctx.child(broken) }),
  'child, condition with a time limit': (ctx, arrived) => ctx.any({ failed: ctx.child(broken), open: ctx.condition('arrived', arrived, { timeout: 60 }) }),
};

const flow = defineWorkflow('any.flow', async (ctx, name: string): Promise<unknown[]> => {
  let arrived = false;
  if (name.includes('condition')) {
    ctx.setSignalHandler(go, () => {
      arrived = true;
    });
  }
  const won = await (selections[name] as (typeof selections)[string])(ctx, () => arrived);
  return [won.key, won.value];
}, { signals: [go] });

describe('any() goes on with the member that is still open', { skip, concurrency: 8 }, () => {
  for (const name of Object.keys(selections)) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${name}, sticky cache ${stickyCacheSize}`, { timeout: 30_000 }, async () => {
        const taskQueue = unique('any');
        const { failed, logger } = failedTasks();
        await withWorker({ taskQueue, workflows: [flow, broken], stickyCacheSize, logger }, async () => {
          await registered(taskQueue);
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [name] });
          const events = async (): ReturnType<typeof history> => history(taskQueue, (await handle.describe()).runId as string);
          await eventually(async () => (eventTypes(await events()).includes('SelectionResolved') ? true : undefined));
          await new Promise((resolve) => setTimeout(resolve, 500));
          await handle.signal(go, 'now');
          const expected = ['open', name.includes('condition') ? true : ['now']];
          assert.deepEqual(await handle.result({ timeoutMs: 15_000 }), expected);
          assert.deepEqual(failed, []);
          const recorded = await events();
          const replayed = await replay(flow, recorded.map((event) => ({ ...event, recorded_at: event.timestamp })) as never);
          assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
        });
      });
    }
  }
});
