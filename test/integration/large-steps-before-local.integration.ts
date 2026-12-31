// The worker has steps of more than 2 MB recorded before a local activity
// runs. Here, one of them cancels or starts something.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { DEFAULT_VERSION, defineActivity, defineServiceOperation, defineSignal, defineWorkflow, implementActivity, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { client, failedTasks, skip, unique, withWorker } from './support.ts';

const count = defineActivity<[], string>('it.pile.count');
const quick = defineActivity<[], string>('it.pile.quick');
const slow = defineActivity<[], string>('it.pile.slow');
const note = defineSignal<[]>('it.pile.note');
const missing = defineServiceOperation<[], never>('it-pile', 'nothing', 'missing');
const child = defineWorkflow('it.pile.child', async (ctx) => void (await ctx.sleep(600)));

interface Open {
  readonly timer: ScopeContext;
  readonly activity: ScopeContext;
  readonly child: ScopeContext;
  readonly race: { cancelLosers(): { ignore(): void } };
}
const steps: Record<string, (ctx: WorkflowContext, open: Open) => void> = {
  none: () => {},
  'cancel a scope with a timer': (_, open) => open.timer.cancel('enough'),
  'cancel a scope with an activity': (_, open) => open.activity.cancel('enough'),
  'cancel a scope with a child': (_, open) => open.child.cancel('enough'),
  'cancel two scopes': (_, open) => {
    open.timer.cancel('enough');
    open.activity.cancel('enough');
  },
  'cancel losers': (_, open) => open.race.cancelLosers().ignore(),
  'start an activity': (ctx) => ctx.activity(quick).ignore(),
  'start a child': (ctx) => ctx.child(child).ignore(),
  'start a timer': (ctx) => ctx.sleep(600).ignore(),
  'signal another workflow': (ctx) => ctx.signalExternalWorkflow(`${ctx.workflowId}-nobody`, note).ignore(),
  'start a service operation': (ctx) => ctx.startServiceOperation(missing).ignore(),
  'set a memo': (ctx) => ctx.upsertMemo({ note: 'x' }),
  'check a version': (ctx) => void ctx.getVersion('it-pile', DEFAULT_VERSION, 1),
  'append to a stream': (ctx) => void ctx.appendWorkflowStream('pile', [{ payload: 'a' }]),
};

const flow = defineWorkflow('it.pile.flow', async (ctx, step: string) => {
  const opened = async (start: (scope: ScopeContext) => { ignore(): void }): Promise<ScopeContext> => {
    let kept: ScopeContext | undefined;
    await ctx.cancellationScope(async (scope) => {
      kept = scope;
      start(scope).ignore();
    });
    return kept as ScopeContext;
  };
  const timer = await opened((scope) => scope.sleep(600));
  const activity = await opened((scope) => scope.activity(slow));
  const inner = await opened((scope) => scope.child(child));
  const race = ctx.race({ quick: ctx.activity(quick), limit: ctx.sleep(600) });
  await race;
  (steps[step] as (typeof steps)[string])(ctx, { timer, activity, child: inner, race });
  await ctx.sideEffect(() => 'x'.repeat(1_400_000));
  await ctx.sideEffect(() => 'x'.repeat(1_400_000));
  await ctx.localActivity(count);
  await ctx.localActivity(count);
  return 'done';
});

describe('large steps before a local activity', { skip }, () => {
  for (const step of Object.keys(steps)) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${step}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('pile');
        const { failed, logger } = failedTasks();
        let counted = 0;
        const activities = [
          implementActivity(quick, async () => 'quick'),
          implementActivity(slow, async (ctx) => {
            for (let beat = 0; beat < 60 && !ctx.signal.aborted; beat++) {
              await new Promise((resolve) => setTimeout(resolve, 200));
              await ctx.heartbeat();
            }
            return 'slow';
          }),
          implementActivity(count, async () => String(++counted)),
        ];
        await withWorker({ taskQueue, workflows: [flow, child], activities, stickyCacheSize, logger, activityShutdownGraceMs: 0 }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [step] });
          const result = await handle.result({ timeoutMs: 15_000 }).catch(String);
          assert.deepEqual([result, counted, failed], ['done', 2, []]);
        });
      });
    }
  }
});
