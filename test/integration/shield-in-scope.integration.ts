// A shield that began in a cancellation scope holds the scope's cancellation
// back, also for a step that is made through the scope, and for longer than
// the scope's cleanup time. The cancellation arrives after the shield.

import assert from 'node:assert/strict';
import { before, describe, type TestContext, test } from 'node:test';

import {
  CancelledError,
  defineActivity,
  defineSignal,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  implementActivity,
  replay,
  type ScopeContext,
  type WorkflowContext,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { client, control, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[string], string>('it.shield-in-scope.step', { retryPolicy: { maxAttempts: 1 } });
const stop = defineSignal<[]>('it.shield-in-scope.stop');
const go = defineSignal<[]>('it.shield-in-scope.go');
const child = defineWorkflow('it.shield-in-scope.child', async (ctx) => {
  await ctx.sleep(4);
  return 'child';
});

/** Waits that end about four seconds after they begin; the cleanup time is two. */
const waits: Record<string, (scope: ScopeContext, arrived: () => boolean, ctx: WorkflowContext) => PromiseLike<unknown>> = {
  'a step outside the scope': (_scope, _arrived, ctx) => ctx.activity(step, 'slow'),
  activity: (scope) => scope.activity(step, 'slow'),
  timer: (scope) => scope.sleep(4),
  child: (scope) => scope.child(child),
  condition: (scope, arrived) => scope.condition('go', arrived),
  group: (scope) => scope.all([scope.activity(step, 'slow'), scope.sleep(1)]),
  selection: (scope) => scope.race({ work: scope.activity(step, 'slow'), timeout: scope.sleep(600) }),
};

const flow = defineWorkflow(
  'it.shield-in-scope.flow',
  async (ctx, wait: string) => {
    const seen: string[] = [];
    let arrived = false;
    ctx.setSignalHandler(go, () => {
      arrived = true;
    });
    try {
      await ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('stop', { cleanupTimeoutSeconds: 2 }));
        await ctx.cancellationShield(async () => {
          await (waits[wait] as (typeof waits)[string])(scope, () => arrived, ctx);
          seen.push('waited');
          seen.push(await ctx.activity(step, 'shielded'));
        });
        await scope.activity(step, 'after the shield');
        seen.push('not cancelled');
      });
    } catch (error) {
      if (!(error instanceof CancelledError)) {
        throw error;
      }
      seen.push(error.scopeId === null || error.scopeId === 'root' ? 'run cancelled' : 'scope cancelled');
      seen.push(await ctx.cancellationShield(() => ctx.activity(step, 'cleaned')));
      await ctx.sleep(1);
    }
    return seen;
  },
  { signals: [stop, go] },
);
const expected = ['waited', 'shielded', 'scope cancelled', 'cleaned'];

let late = false;

before(async () => {
  if (skip === false) {
    late = /"late_delivery":true/.test(JSON.stringify(await control().request('cluster info', '/cluster/info', { plane: 'control' })));
  }
});

describe('a shield in a scope that is cancelled', { skip, concurrency: 6 }, () => {
  async function held(t: TestContext, wait: string, by: 'its own request' | 'the run', stickyCacheSize: number): Promise<void> {
    if (!late) {
      t.skip('the Server takes no scope delivery after the cleanup time');
      return;
    }
    const taskQueue = unique('ts-it-shield-in-scope');
    const ran: string[] = [];
    const activities = [
      implementActivity(step, async (_context, label) => {
        if (label === 'slow') {
          await new Promise((resolve) => setTimeout(resolve, 4_000));
        }
        ran.push(label);
        return label;
      }),
    ];
    await withWorker({ taskQueue, workflows: [flow, child], activities, stickyCacheSize }, async () => {
      await registered(taskQueue);
      const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [wait] });
      const recorded = async () => (await history(taskQueue, String(handle.runId))) as unknown as HistoryEvent[];
      const has = (types: RegExp): Promise<true> => eventually(async () => ((await recorded()).some(({ event_type }) => types.test(event_type)) ? true : undefined));
      await has(/^(ActivityScheduled|TimerScheduled|ChildWorkflowScheduled|ConditionWaitOpened)$/);
      if (by === 'the run') {
        await handle.cancel('stop', { cleanupTimeoutSeconds: 60 });
      } else {
        await handle.signal(stop);
      }
      await has(/^CancellationScopeRequested$/);
      if (wait === 'condition') {
        await new Promise((resolve) => setTimeout(resolve, 3_500));
        await handle.signal(go);
      }
      const result = handle.result({ signal: AbortSignal.timeout(50_000) });
      await (by === 'the run' ? assert.rejects(result, /cancel/i) : result.then((seen) => assert.deepEqual(seen, expected)));
      assert.deepEqual(ran.filter((label) => label !== 'slow'), ['shielded', 'cleaned']);
      const events = await recorded();
      assert.equal(events.some(({ event_type }) => event_type === 'CancellationScopeDelivered'), true);
      const replayed = await replay(flow as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
      assert.equal(replayed.outcome, by === 'the run' ? 'failed' : 'completed', JSON.stringify(replayed));
    });
  }

  for (const stickyCacheSize of [100, 0]) {
    for (const by of ['its own request', 'the run'] as const) {
      for (const wait of Object.keys(waits)) {
        test(`${wait}: ends, and then ${by} cancels the scope (${stickyCacheSize === 0 ? 'cold' : 'warm'})`, { timeout: 90_000 }, (t) => held(t, wait, by, stickyCacheSize));
      }
    }
  }
});
