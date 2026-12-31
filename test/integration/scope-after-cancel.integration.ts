// A workflow cancels a scope and opens another one without an await in
// between. The Server can't do both in one task, so the scope opens in the
// next one, whichever wait follows.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineServiceOperation, defineSignal, defineWorkflow, implementActivity, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { client, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[string], string>('it.reopen.step');
const go = defineSignal<[]>('it.reopen.go');
const missing = defineServiceOperation<[], never>('it-reopen', 'nothing', 'missing');
const child = defineWorkflow('it.reopen.child', async (ctx) => {
  await ctx.sleep(1);
  return 'child';
});
const waits: Record<string, (scope: ScopeContext, arrived: () => boolean) => PromiseLike<unknown>> = {
  activity: (scope) => scope.activity(step, 'in the scope'),
  timer: (scope) => scope.sleep(1),
  child: (scope) => scope.child(child),
  condition: (scope, arrived) => scope.condition('go', arrived),
  group: (scope) => scope.all([scope.activity(step, 'in the scope'), scope.sleep(1)]),
  selection: (scope) => scope.race({ work: scope.activity(step, 'in the scope'), timeout: scope.sleep(600) }),
  'side effect first': async (scope) => {
    await scope.sideEffect(() => 1);
    await scope.activity(step, 'in the scope');
  },
};

/** `after`: the new scope follows the cancelled one and finishes. `inside`: it is in it, and is cancelled at its first wait. */
const flow = defineWorkflow(
  'it.reopen.flow',
  async (ctx, where: 'after' | 'inside', kind: string) => {
    let arrived = false;
    ctx.setSignalHandler(go, () => {
      arrived = true;
    });
    const wait = async (scope: ScopeContext) => {
      await (waits[kind] as (typeof waits)[string])(scope, () => arrived);
      return 'finished';
    };
    let result: string;
    if (where === 'after') {
      let first: ScopeContext | undefined;
      await ctx.cancellationScope(async (scope) => {
        first = scope;
        await scope.activity(step, 'first');
      });
      first?.cancel('not needed any more');
      result = await ctx.cancellationScope(wait);
    } else {
      result = await ctx
        .cancellationScope((outer) => {
          outer.cancel('stop');
          return outer.cancellationScope(wait);
        })
        .catch((error: unknown) => (error instanceof CancelledError ? 'cancelled' : String(error)));
    }
    await ctx.activity(step, 'last');
    return result;
  },
  { signals: [go] },
);

describe('a scope opened right after scope.cancel()', { skip }, () => {
  for (const where of ['after', 'inside'] as const) {
    for (const kind of Object.keys(waits)) {
      test(`${where} the cancelled scope: ${kind}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('reopen');
        const ran: string[] = [];
        const activities = [
          implementActivity(step, async (_context, label) => {
            ran.push(label);
            return label;
          }),
        ];
        await withWorker({ taskQueue, workflows: [flow, child], activities }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [where, kind] });
          const events = () => history(taskQueue, String(handle.runId));
          if (kind === 'condition' && where === 'after') {
            await eventually(async () => ((await events()).some(({ event_type }) => event_type === 'ConditionWaitOpened') ? true : undefined));
            await handle.signal(go);
          }
          assert.equal(await handle.result(), where === 'after' ? 'finished' : 'cancelled');
          assert.equal(ran.at(-1), 'last');
          // A cancelled wait never reaches the Server, so its activity doesn't start.
          assert.equal(ran.includes('in the scope'), where === 'after' && /activity|group|selection|side/.test(kind));
          const recorded = await events();
          const at = (type: string, nth: number) => recorded.map(({ event_type }, index) => (event_type === type ? index : -1)).filter((index) => index >= 0)[nth] ?? -1;
          assert.ok(at('CancellationScopeRequested', 0) >= 0 && at('CancellationScopeRequested', 0) < at('CancellationScopeOpened', 1));
        });
      });
    }
  }
});

// The task that opens the second scope has to deliver the first one's
// cancellation too, because the Server offers no other task for that. Before
// Server 3.82.0 it couldn't send what stands in between.
const between: Record<string, (ctx: WorkflowContext, inner: ScopeContext, race: { cancelLosers(): { ignore(): void } }) => void> = {
  'scope.cancel()': (_, inner) => inner.cancel('this one too'),
  'cancelLosers()': (_, __, race) => race.cancelLosers().ignore(),
  'signalExternalWorkflow()': (ctx) => ctx.signalExternalWorkflow(`${ctx.workflowId}-nobody`, go).ignore(),
  'startServiceOperation()': (ctx) => ctx.startServiceOperation(missing).ignore(),
};
const twice = defineWorkflow('it.reopen.twice', async (ctx, what: string) => {
  const race = ctx.race({ work: ctx.activity(step, 'work'), late: ctx.sleep(600) });
  await race;
  const outcome = await ctx
    .cancellationScope(async (outer) => {
      outer.cancel('enough');
      await ctx.cancellationScope(async (inner) => between[what]?.(ctx, inner, race));
      return await outer.activity(step, 'next');
    })
    .catch((error: unknown) => (error instanceof CancelledError ? 'cancelled' : String(error)));
  return `${outcome}, ${await ctx.activity(step, 'cleanup')}`;
});

describe('a second scope in a cancelled one, and a step in it before the first one waits again', { skip }, () => {
  for (const what of Object.keys(between)) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${what}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('twice');
        const ran: string[] = [];
        const { failed, logger } = failedTasks();
        const activities = [implementActivity(step, async (_, label) => (ran.push(label), label))];
        await withWorker({ taskQueue, workflows: [twice], activities, stickyCacheSize, logger }, async () => {
          const handle = await client().start(twice, { workflowId: taskQueue, taskQueue, args: [what] });
          assert.equal(await handle.result({ timeoutMs: 40_000 }), 'cancelled, cleanup');
          assert.deepEqual(ran, ['work', 'cleanup']);
          assert.deepEqual(failed, []);
        });
      });
    }
  }
});
