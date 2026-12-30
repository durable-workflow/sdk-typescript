// A cleanup in `scope.cancellationScope(..., { shieldParent: true })` runs also
// if the cancellation of the scope around it has arrived already. It got that
// cancellation again before, and nothing in it ran. No shielded cleanup is stopped
// by a cancellation of the run that comes while it runs.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity, type ScopeContext } from '../../src/index.ts';
import { client, eventTypes, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

const cleanup = defineActivity<[string], string>('it.late-cleanup.cleanup');

const flow = defineWorkflow(
  'it.late-cleanup.flow',
  async (ctx, by: string, cleans: string) => {
    const said: string[] = [];
    // A scope takes no local activity.
    const clean = async (scope?: ScopeContext): Promise<void> => {
      const both = async (step: (name: string) => PromiseLike<string>): Promise<void> => void said.push(await step('one'), await step('two'));
      await (cleans === 'local'
        ? ctx.cancellationShield(() => both((name) => ctx.localActivity(cleanup, name)))
        : scope === undefined
          ? ctx.cancellationShield(() => both((name) => ctx.activity(cleanup, name)))
          : scope.cancellationScope((shield) => both((name) => shield.activity(cleanup, name)), { shieldParent: true }));
    };
    if (by === 'nothing') {
      await clean();
      return said.join(', ');
    }
    await ctx
      .cancellationScope((outer) =>
        outer.cancellationScope(async (scope) => {
          if (by === 'code') {
            scope.cancel('stop');
          }
          try {
            await scope.sleep(600);
          } catch (error) {
            await clean(scope);
            throw error;
          }
        }),
      )
      .catch((error: unknown) => said.push((error as Error).name));
    return said.join(', ');
  },
);

describe('a cleanup in a shield', { skip }, () => {
  for (const [name, by, meanwhile, ends] of [
    ['in a scope that code cancelled', 'code', false, 'one, two, CancelledError'],
    ['in a scope that code cancelled, and the run is cancelled meanwhile', 'code', true, 'one, two, CancelledError'],
    ['in a scope that the run cancelled', 'the run', false, 'WorkflowClosedError'],
    ['in no scope, and the run is cancelled meanwhile', 'nothing', true, 'one, two'],
  ] as const) {
    for (const cleans of ['activity', 'local'] as const) {
      for (const stickyCacheSize of [100, 0]) {
        test(`${name}, ${cleans}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
          const taskQueue = unique('late-cleanup');
          const { failed, logger } = failedTasks();
          const done: string[] = [];
          let runId = '';
          const events = async (): ReturnType<typeof history> => history(taskQueue, runId);
          const seen = async (type: string): Promise<unknown> => eventually(async () => (eventTypes(await events()).includes(type) ? true : undefined));
          const cancel = async (): Promise<unknown> => client().handle(taskQueue).cancel('stop', { cleanupTimeoutSeconds: 30 });
          const activities = [
            implementActivity(cleanup, async (activity, step) => {
              if (meanwhile && step === 'one') {
                await cancel();
                // Long enough for the worker to hear of it.
                await new Promise((resolve) => setTimeout(resolve, 4_000));
              }
              done.push(activity.signal.aborted ? `${step} stopped` : step);
              return step;
            }),
          ];
          await withWorker({ taskQueue, workflows: [flow], activities, stickyCacheSize, logger }, async () => {
            const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [by, cleans] });
            runId = String(handle.runId);
            if (by === 'the run') {
              await seen('TimerScheduled');
              await cancel();
            }
            const result = await handle.result({ timeoutMs: 40_000 }).catch((error: Error) => error.name);
            const told = `${failed.join(' ')} ${eventTypes(await events()).join(' ')}`;
            assert.deepEqual([result, done, failed], [ends, ['one', 'two'], []], told);
          });
        });
      }
    }
  }
});
