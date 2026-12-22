// A shielded step that starts in a scope after the scope's cancellation was
// delivered, for example a refund. It runs outside the scope, exactly once.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, type ScopeContext } from '../../src/index.ts';
import { client, eventually, history, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[string], string>('it.shielded-step.step');
const stop = defineSignal<[]>('it.shielded-step.stop');
const child = defineWorkflow('it.shielded-step.child', async () => 'child');
const steps: Record<string, (scope: ScopeContext) => PromiseLike<unknown>> = {
  activity: (scope) => scope.activity(step, 'refund'),
  timer: (scope) => scope.sleep(1),
  child: (scope) => scope.child(child),
  condition: (scope) => scope.condition('later', () => false, { timeout: 1 }),
  group: (scope) => scope.all([scope.activity(step, 'refund'), scope.activity(step, 'mail')]),
  selection: (scope) => scope.race({ work: scope.activity(step, 'refund'), timeout: scope.sleep(600) }),
  scope: (scope) => scope.cancellationScope((inner) => inner.activity(step, 'refund')),
};

const flow = defineWorkflow(
  'it.shielded-step.flow',
  async (ctx, kind: string) => {
    let ran = false;
    await ctx
      .cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => {
          scope.cancel('enough');
        });
        try {
          await scope.sleep(600);
        } catch (error) {
          await ctx.cancellationShield(() => (steps[kind] as (typeof steps)[string])(scope));
          ran = true;
          throw error;
        }
      })
      .catch((error: unknown) => {
        if (!(error instanceof CancelledError)) {
          throw error;
        }
      });
    await ctx.activity(step, ran ? 'after the step' : 'no step');
    return ran;
  },
  { signals: [stop] },
);

describe('a shielded step in a scope that is already cancelled', { skip }, () => {
  // While a run is cancelled, Server 3.74.0 accepts only some steps (server#2073).
  for (const [by, kinds] of [['scope', Object.keys(steps)], ['run', ['activity', 'timer']]] as const) {
    for (const kind of kinds) {
      test(`runs once, outside the scope: ${kind}, the ${by} is cancelled`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('shielded-step');
        const calls: string[] = [];
        const activity = implementActivity(step, (_context, label) => {
          calls.push(label);
          return label;
        });
        await withWorker({ taskQueue, workflows: [flow, child], activities: [activity] }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind] });
          const events = () => history(taskQueue, String(handle.runId));
          await eventually(async () => ((await events()).some((event) => event.event_type === 'TimerScheduled') ? true : undefined));
          await (by === 'run' ? handle.requestCancellation('stop') : handle.signal(stop));
          const status = await eventually(async () => {
            const now = (await handle.describe()).status;
            return ['completed', 'cancelled', 'failed'].includes(now) ? now : undefined;
          }, 40_000);
          assert.equal(status, by === 'run' ? 'cancelled' : 'completed');
          if (kind !== 'timer' && kind !== 'child' && kind !== 'condition') {
            assert.equal(calls.filter((label) => label === 'refund').length, 1);
          }
          // The run's own cancellation arrives at the first step after the shield.
          assert.deepEqual(calls.filter((label) => label === 'after the step' || label === 'no step'), by === 'run' ? [] : ['after the step']);
        });
      });
    }
  }
});
