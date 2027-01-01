// A workflow opens a scope in a scope that it has just cancelled, and a step
// of the cancelled scope ends before the next task. That task delivers the
// cancellation. The Server opens no scope in one whose cancellation was
// delivered, so the run stood still when the worker asked for it all the same.
// With `shieldParent`, the inner scope opens and holds the cancellation back,
// so the step gives its own end there.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

const quick = defineActivity<[what: string], string>('it.delivered.quick');

describe('a scope opens in a cancelled scope whose step ends before the next task', { skip }, () => {
  for (const [shieldParent, expected] of [
    [false, 'step CancelledError, inner CancelledError, after done'],
    [true, 'step done, inner done, after done'],
  ] as const) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${shieldParent ? 'with' : 'without'} shieldParent, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('delivered');
        const held = defineActivity<[], string>('it.delivered.held', { startToCloseTimeout: 30 });
        let release = (): void => {};
        const released = new Promise<void>((resolve) => {
          release = resolve;
        });
        const flow = defineWorkflow('it.delivered.flow', async (ctx) => {
          const seen: string[] = [];
          const note = async (what: string, step: PromiseLike<unknown>): Promise<void> => {
            seen.push(`${what} ${String(await Promise.resolve(step).catch((error: Error) => error.name))}`);
          };
          await ctx
            .cancellationScope(async (outer) => {
              const step = outer.activity(held);
              step.ignore();
              await outer.sleep(1);
              outer.cancel('enough');
              await outer.cancellationScope(
                async (inner) => {
                  await note('step', step);
                  await note('inner', inner.activity(quick, 'inner'));
                },
                { shieldParent },
              );
            })
            .catch(() => undefined);
          await note('after', ctx.activity(quick, 'after'));
          return seen.join(', ');
        });
        let runId = '';
        let requested = false;
        /** Once the workflow has cancelled the scope, the worker asks for no task until the step has ended. */
        const send: typeof fetch = async (input, init) => {
          if (requested && String(input).endsWith('/workflow-tasks/poll')) {
            release();
            await eventually(async () => (eventTypes(await history(taskQueue, runId)).includes('ActivityCompleted') ? true : undefined));
          }
          const response = await fetch(input, init);
          requested ||= String(init?.body ?? '').includes('request_scope_cancellation');
          return response;
        };
        const activities = [
          implementActivity(quick, async () => 'done'),
          implementActivity(held, async () => {
            await released;
            return 'done';
          }),
        ];
        await withWorker({ taskQueue, workflows: [flow], activities, stickyCacheSize, maxConcurrentWorkflowTasks: 1, fetch: send }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
          runId = String(handle.runId);
          const result = await handle.result({ timeoutMs: 40_000 }).catch(async (error: unknown) => assert.fail(`${String(error)}: ${eventTypes(await history(taskQueue, runId)).join(' ')}`));
          const types = eventTypes(await history(taskQueue, runId));
          assert.equal(result, expected, types.join(' '));
          if (!shieldParent) {
            assert.ok(types.indexOf('ActivityCompleted') < types.indexOf('CancellationScopeDelivered'), types.join(' '));
          }
        });
      });
    }
  }
});
