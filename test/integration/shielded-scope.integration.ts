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

/** `outer` is in the shield and cancels itself; `inner` is nested in it, with or without a shield between them. */
const nested = defineWorkflow(
  'it.shielded.nested',
  async (ctx, between: boolean) =>
    await ctx.cancellationShield(() =>
      ctx
        .cancellationScope(async (outer) => {
          ctx.setSignalHandler(stop, () => {
            outer.cancel('enough');
          });
          const open = async () => {
            try {
              return await outer.cancellationScope((inner) => inner.sleep(between ? 3 : 600).then(() => 'finished'));
            } catch (error) {
              return error instanceof CancelledError ? 'cancelled' : String(error);
            }
          };
          return await (between ? ctx.cancellationShield(open) : open());
        })
        .catch((error: unknown) => (error instanceof CancelledError ? 'cancelled' : String(error))),
    ),
  { signals: [stop] },
);

describe('a scope inside a cancellation shield', { skip }, () => {
  for (const between of [false, true]) {
    test(`passes its own cancellation on to a scope nested in it${between ? ', unless a shield is between them' : ''}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('shielded-nested');
      await withWorker({ taskQueue, workflows: [nested] }, async () => {
        const handle = await client().start(nested, { workflowId: taskQueue, taskQueue, args: [between] });
        const events = () => history(taskQueue, String(handle.runId));
        await eventually(async () => ((await events()).some(({ event_type }) => event_type === 'TimerScheduled') ? true : undefined));
        await handle.signal(stop);
        assert.equal(await handle.result(), between ? 'finished' : 'cancelled');
        const recorded = await events();
        assert.deepEqual(
          recorded.filter(({ event_type }) => event_type === 'CancellationScopeOpened').map(({ payload }) => payload['shield_parent']),
          [true, between],
        );
      });
    });
  }

  for (const [kind, cancelled] of [...Object.keys(waits).map((wait) => [wait, true] as const), ['stopped', false], ['stopped', true]] as const) {
    test(kind === 'stopped' ? `can be cancelled by itself${cancelled ? ' in a run that is being cancelled' : ''}` : `is not cancelled with the run: ${kind}`, { timeout: 60_000 }, async () => {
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
        if (cancelled) {
          await handle.cancel('stop', { cleanupTimeoutSeconds: 40 });
        }
        if (kind === 'condition' || kind === 'stopped') {
          await handle.signal(kind === 'stopped' ? stop : go);
        }
        await (cancelled ? assert.rejects(handle.result()) : handle.result());
        const recorded = await events();
        assert.equal(recorded.at(-1)?.event_type, cancelled ? 'WorkflowCancelled' : 'WorkflowCompleted');
        assert.deepEqual(
          ran.filter((label) => label !== 'slow'),
          [...(kind === 'stopped' ? [] : ['in the scope']), 'in the shield', cancelled ? 'cleanup after root' : 'after'],
        );
        assert.equal(recorded.find(({ event_type }) => event_type === 'CancellationScopeOpened')?.payload['shield_parent'], true);
        assert.equal(recorded.filter(({ event_type }) => event_type === 'CancellationScopeRequested').length, kind === 'stopped' ? 1 : 0);
      });
    });
  }
});
