// A scope that is opened inside `ctx.cancellationShield()` isn't cancelled with
// the run. Everything in the shield finishes, and the run's cancellation
// arrives after it.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, type ScopeContext } from '../../src/index.ts';
import { client, eventually, history, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[string], string>('it.shielded.step');
const go = defineSignal<[]>('it.shielded.go');
const stop = defineSignal<[]>('it.shielded.stop');
const child = defineWorkflow('it.shielded.child', async (ctx) => {
  await ctx.sleep(3);
  return 'child';
});
/** Waits that end about three seconds after they begin. */
const waits: Record<string, (scope: ScopeContext, arrived: () => boolean) => PromiseLike<unknown>> = {
  activity: (scope) => scope.activity(step, 'slow'),
  timer: (scope) => scope.sleep(3),
  child: (scope) => scope.child(child),
  condition: (scope, arrived) => scope.condition('go', arrived),
  group: (scope) => scope.all([scope.activity(step, 'slow'), scope.sleep(1)]),
  selection: (scope) => scope.race({ work: scope.activity(step, 'slow'), timeout: scope.sleep(600) }),
};

const flow = defineWorkflow(
  'it.shielded.flow',
  async (ctx, kind: string) => {
    let arrived = false;
    let stopped = false;
    ctx.setSignalHandler(go, () => {
      arrived = true;
    });
    const seen: string[] = [];
    try {
      await ctx.cancellationShield(async () => {
        await ctx.cancellationScope(async (scope) => {
          ctx.setSignalHandler(stop, () => {
            stopped = true;
            scope.cancel('enough');
          });
          await (kind === 'stopped' ? scope.sleep(600) : (waits[kind] as (typeof waits)[string])(scope, () => arrived));
          await scope.activity(step, 'in the scope');
        }).catch((error: unknown) => {
          if (!stopped) {
            throw error;
          }
        });
        await ctx.activity(step, 'in the shield');
      });
      await ctx.activity(step, 'after');
    } catch (error) {
      seen.push(error instanceof CancelledError ? String(error.scopeId) : String(error));
      await ctx.activity(step, `cleanup after ${seen.join()}`);
      throw error;
    }
  },
  { signals: [go, stop] },
);

describe('a scope inside a cancellation shield', { skip }, () => {
  for (const kind of [...Object.keys(waits), 'stopped']) {
    test(kind === 'stopped' ? 'can be cancelled by itself' : `is not cancelled with the run: ${kind}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('shielded');
      const ran: string[] = [];
      const activities = [
        implementActivity(step, async (_context, label) => {
          if (label === 'slow') {
            await new Promise((resolve) => setTimeout(resolve, 3000));
          }
          ran.push(label);
          return label;
        }),
      ];
      await withWorker({ taskQueue, workflows: [flow, child], activities }, async () => {
        const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind] });
        const events = () => history(taskQueue, String(handle.runId));
        await eventually(async () => ((await events()).some(({ event_type }) => /^(ActivityScheduled|TimerScheduled|ChildWorkflowScheduled|ConditionWaitOpened)$/.test(event_type)) ? true : undefined));
        if (kind !== 'stopped') {
          // Native refuses `scope.cancel()` in a run that is being cancelled (server#2073).
          await handle.requestCancellation('stop', { cleanupTimeoutSeconds: 40 });
        }
        if (kind === 'condition' || kind === 'stopped') {
          await handle.signal(kind === 'stopped' ? stop : go);
        }
        await (kind === 'stopped' ? handle.result() : assert.rejects(handle.result()));
        const recorded = await events();
        assert.equal(recorded.at(-1)?.event_type, kind === 'stopped' ? 'WorkflowCompleted' : 'WorkflowCancelled');
        assert.deepEqual(
          ran.filter((label) => label !== 'slow'),
          kind === 'stopped' ? ['in the shield', 'after'] : ['in the scope', 'in the shield', 'cleanup after root'],
        );
        assert.equal(recorded.find(({ event_type }) => event_type === 'CancellationScopeOpened')?.payload['shield_parent'], true);
        assert.equal(recorded.filter(({ event_type }) => event_type === 'CancellationScopeRequested').length, kind === 'stopped' ? 1 : 0);
      });
    });
  }
});
