// The run is cancelled while the workflow waits for an activity or a child
// with the policy `wait_cancellation_completed`. Native holds the delivery
// until it has stopped, and the workflow then sees the run's cancellation at
// that wait: once, so a plain cleanup runs.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineWorkflow, implementActivity, type ScopeContext, withActivityOptions, type WorkflowContext } from '../../src/index.ts';
import { client, eventTypes, history, skip, unique, withWorker } from './support.ts';

const clean = defineActivity<[], string>('it.held.clean');
const quick = defineActivity<[], string>('it.held.quick');
const unaware = withActivityOptions(defineActivity<[ending: string], string>('it.held.unaware'), { cancellationPolicy: 'wait_cancellation_completed', retryPolicy: { maxAttempts: 1 } });
const slow = withActivityOptions(defineActivity<[], string>('it.held.slow'), { cancellationPolicy: 'wait_cancellation_completed' });

const child = defineWorkflow('it.held.child', async (ctx, ending: string) => {
  try {
    await ctx.sleep(600);
  } catch (error) {
    await ctx.sleep(1);
    if (ending === 'fails') {
      throw new Error('broke while it cleaned up');
    }
    if (ending === 'cancelled') {
      throw error;
    }
  }
  return 'returned';
});
const waited = (ctx: Pick<WorkflowContext, 'child'>, ending = 'cancelled') => ctx.child(child, { args: [ending], cancellationPolicy: 'wait_cancellation_completed' });

const waits: Record<string, (ctx: WorkflowContext) => PromiseLike<unknown>> = {
  'an activity': (ctx) => ctx.activity(slow),
  'an activity that returns before it notices': (ctx) => ctx.activity(unaware, 'returns'),
  'an activity that fails before it notices': (ctx) => ctx.activity(unaware, 'fails'),
  'a child': (ctx) => waited(ctx),
  'a child that returns a result': (ctx) => waited(ctx, 'returns'),
  'a child that fails': (ctx) => waited(ctx, 'fails'),
  'all: activity, activity and a finished one': (ctx) => ctx.all([ctx.activity(slow), ctx.activity(quick), ctx.activity(slow)]),
  'allSettled: activity, activity and timer': (ctx) => ctx.allSettled([ctx.activity(slow), ctx.activity(slow), ctx.sleep(600)]),
  'all: child and activity': (ctx) => ctx.all([waited(ctx), ctx.activity(quick)]),
  'all: two children': (ctx) => ctx.all([waited(ctx), waited(ctx, 'returns')]),
  'race: child and timer': (ctx) => ctx.race({ work: waited(ctx), timeout: ctx.sleep(600) }),
  'any: child and condition': (ctx) => ctx.any({ work: waited(ctx), never: ctx.condition('never', () => false) }),
  'race: activity and timer': (ctx) => ctx.race({ work: ctx.activity(slow), timeout: ctx.sleep(600) }),
};

const flow = defineWorkflow('it.held.flow', async (ctx, kind: string) => {
  try {
    return await (waits[kind] as (typeof waits)[string])(ctx);
  } catch (error) {
    if (error instanceof CancelledError && error.scopeId === 'root') {
      await ctx.activity(clean);
    }
    throw error;
  }
});

describe('a run cancelled while it waits for work that has to stop first', { skip }, () => {
  for (const kind of Object.keys(waits)) {
    for (const cache of [true, false]) {
      test(`${kind}${cache ? '' : ', replayed in every task'}: the cleanup runs once`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('held');
        let cleanups = 0;
        const activities = [
          implementActivity(clean, async () => {
            cleanups += 1;
            return 'clean';
          }),
          implementActivity(quick, async () => 'quick'),
          implementActivity(unaware, async (_ctx, ending) => {
            await new Promise((resolve) => setTimeout(resolve, 4000));
            if (ending === 'fails') {
              throw new Error('it broke');
            }
            return 'done';
          }),
          implementActivity(slow, async (ctx) => {
            for (;;) {
              await new Promise((resolve) => setTimeout(resolve, 100));
              await ctx.heartbeat();
              ctx.signal.throwIfAborted();
            }
          }),
        ];
        await withWorker({ taskQueue, workflows: [flow, child], activities, ...(cache ? {} : { stickyCacheSize: 0 }) }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind] });
          await new Promise((resolve) => setTimeout(resolve, 1500));
          await handle.cancel('stop', { cleanupTimeoutSeconds: 40 });
          const from = performance.now();
          await assert.rejects(handle.result());
          assert.ok(performance.now() - from < 30_000, 'the cleanup had to wait for its deadline or a lease');
          const types = eventTypes(await history(taskQueue, String(handle.runId)));
          assert.equal(types.at(-1), 'WorkflowCancelled', types.join(' '));
          assert.equal(types.filter((type) => type === 'CooperativeCancellationDelivered').length, 1, types.join(' '));
          assert.equal(cleanups, 1, types.join(' '));
        });
      });
    }
  }
});

/** The next step after `scope.cancel()`, called in a task that also opens a scope or runs behind a shield. */
const nextSteps: Record<string, (ctx: WorkflowContext, scope: ScopeContext) => Promise<unknown>> = {
  'an activity': (_ctx, scope) => scope.cancellationScope(async (inner) => inner.activity(quick)),
  'a timer': (_ctx, scope) => scope.cancellationScope(async (inner) => inner.sleep(600)),
  'a child': (_ctx, scope) => scope.cancellationScope(async (inner) => inner.child(child, { args: ['returns'] })),
  'an activity behind a shield': async (ctx, scope) => {
    await ctx.cancellationShield(async () => {
      await ctx.activity(clean);
    });
    return scope.activity(quick);
  },
};

const inScope = defineWorkflow('it.held.scope', async (ctx, kind: string) => {
  try {
    await ctx.cancellationScope(async (scope) => {
      void waited(scope).ignore();
      await scope.sleep(1);
      scope.cancel('enough');
      await (nextSteps[kind] as (typeof nextSteps)[string])(ctx, scope);
    });
  } catch (error) {
    return [(error as Error).name, await ctx.activity(quick)];
  }
  return 'went on';
});

describe('a scope is cancelled while a child in it has to stop first, and the workflow calls a next step', { skip }, () => {
  for (const kind of Object.keys(nextSteps)) {
    for (const cache of [true, false]) {
      test(`${kind}${cache ? '' : ', replayed in every task'}: the step isn't sent, and no task fails`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('held-scope');
        const failed: unknown[] = [];
        const logger = { warn: (message: string, fields?: unknown) => failed.push([message, fields]), error: (message: string, fields?: unknown) => failed.push([message, fields]) };
        const activities = [implementActivity(clean, async () => 'clean'), implementActivity(quick, async () => 'quick')];
        await withWorker({ taskQueue, workflows: [inScope, child], activities, logger, ...(cache ? {} : { stickyCacheSize: 0 }) }, async () => {
          const handle = await client().start(inScope, { workflowId: taskQueue, taskQueue, args: [kind] });
          assert.deepEqual(await handle.result({ timeoutMs: 40_000 }), ['CancelledError', 'quick']);
        });
        assert.deepEqual(failed, []);
      });
    }
  }
});
