// cancelLosers() can't cancel a losing child workflow, and its message says to
// run the race in a cancellation scope and to cancel the scope. The Server then
// cancels the child, or each child of a losing group, when the workflow goes on
// with another step.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { type DurablePromise, defineActivity, defineSignal, defineWorkflow, implementActivity, type WorkflowContext } from '../../src/index.ts';
import { client, eventTypes, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[], string>('losing-child.step', { startToCloseTimeout: 30 });
const activities = [implementActivity(step, async () => 'done')];
const go = defineSignal<[]>('losing-child.go');
const child = defineWorkflow('losing-child.child', async (ctx) => {
  await ctx.sleep(600);
});

/** Starts the children in `ids` as one member of a race that the signal wins, and stops the loser. */
const forms = {
  'a child, not awaited': { size: 1, awaited: false, run: false },
  'a group, not awaited': { size: 2, awaited: false, run: false },
  'a group, awaited': { size: 2, awaited: true, run: false },
  'a group, awaited, and the run is cancelled': { size: 2, awaited: true, run: true },
};

describe('a losing child in a cancelled scope', { skip }, () => {
  for (const [name, { size, awaited, run }] of Object.entries(forms)) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${name}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('losing-child');
        const ids = Array.from({ length: size }, (_, index) => `${taskQueue}-child-${index}`);
        const race = async (scope: WorkflowContext) => {
          const members = ids.map((workflowId) => scope.child(child, { workflowId }));
          const loser = (size === 1 ? members[0] : scope.all(members)) as DurablePromise<unknown>;
          const { key } = await scope.race({ work: loser, go: scope.waitForSignal(go) });
          return { key, loser };
        };
        const parent = defineWorkflow(
          'losing-child.parent',
          async (ctx) => {
            if (run) {
              await (await race(ctx)).loser;
            }
            const won = await ctx.cancellationScope(async (scope) => {
              const { key, loser } = await race(scope as unknown as WorkflowContext);
              scope.cancel('not needed');
              if (awaited) {
                await loser.catch(() => undefined);
              }
              return key;
            });
            await ctx.activity(step);
            return won;
          },
          { signals: [go] },
        );
        await withWorker({ taskQueue, activities, workflows: [parent, child], stickyCacheSize }, async () => {
          await registered(taskQueue);
          const handle = await client().start(parent, { workflowId: taskQueue, taskQueue });
          const childRuns = await eventually(async () => {
            const started = (await history(taskQueue, String(handle.runId))).filter(({ event_type: type }) => type === 'ChildRunStarted');
            return started.length === size ? started.map(({ payload }) => payload['child_workflow_run_id'] as string) : undefined;
          });
          await handle.signal(go);
          if (run) {
            await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('SelectionResolved') ? true : undefined));
            await handle.cancel('stop');
            await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('WorkflowCancelled') ? true : undefined));
          } else {
            assert.equal(await handle.result({ timeoutMs: 30_000 }), 'go');
          }
          for (const [index, runId] of childRuns.entries()) {
            // The order of the children in history isn't their order in the group.
            await eventually(async () => {
              const events = await Promise.all(ids.map((id) => history(id, runId).catch(() => [])));
              return events.some((each) => eventTypes(each).includes('WorkflowCancelled')) ? true : undefined;
            }).catch(() => assert.fail(`child ${index} runs on`));
          }
        });
      });
    }
  }
});

describe('a step whose group has failed, in a cancelled scope', { skip }, () => {
  for (const awaited of [false, true]) {
    test(`an activity, ${awaited ? 'awaited' : 'not awaited'}, is stopped`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('losing-child');
      const fails = defineActivity<[], string>('losing-child.fails', { startToCloseTimeout: 30, retryPolicy: { maxAttempts: 1 } });
      const runs = defineActivity<[], string>('losing-child.runs', { startToCloseTimeout: 120, heartbeatTimeout: 30 });
      let stopped = false;
      const parent = defineWorkflow('losing-child.failed-group', async (ctx) => {
        await ctx
          .cancellationScope(async (scope) => {
            const open = scope.activity(runs);
            await scope.all([scope.activity(fails), open]).catch(() => undefined);
            scope.cancel('not needed');
            if (awaited) {
              await open;
            }
          })
          .catch(() => undefined);
        return await ctx.activity(step);
      });
      const work = [
        ...activities,
        implementActivity(fails, async () => await Promise.reject(new Error('no'))),
        implementActivity(runs, async (context) => {
          await new Promise<void>((resolve) => context.signal.addEventListener('abort', () => resolve(), { once: true }));
          stopped = true;
          return 'stopped';
        }),
      ];
      await withWorker({ taskQueue, activities: work, workflows: [parent] }, async () => {
        await registered(taskQueue);
        const handle = await client().start(parent, { workflowId: taskQueue, taskQueue });
        assert.equal(await handle.result({ timeoutMs: 30_000 }), 'done');
        await eventually(async () => (stopped ? true : undefined));
      });
    });
  }
});
