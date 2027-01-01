// A cancelled scope waits for a shielded scope in it, which holds the
// cancellation back until its own step has ended. So history has that end before
// the delivery. The workflow goes on and starts another step in the cancelled
// scope. The Server admits none there any more, and the run stood still when the
// worker sent it all the same.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';

import { defineActivity, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventTypes, history, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[what: string], string>('it.behind.step');
const never = defineActivity<[], string>('it.behind.never', { taskQueue: 'it.behind.nobody', scheduleToCloseTimeout: 60 });
const held = defineActivity<[], string>('it.behind.held');

describe('a step starts in a scope whose cancellation was delivered just before', { skip }, () => {
  for (const what of ['a step', 'a group'] as const) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${what}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('behind');
        const flow = defineWorkflow('it.behind.flow', async (ctx) => {
          const seen: string[] = [];
          const note = async (name: string, work: PromiseLike<unknown>): Promise<void> => {
            seen.push(`${name} ${String(await Promise.resolve(work).catch((error: Error) => error.name))}`);
          };
          await ctx
            .cancellationScope(async (outer) => {
              outer.activity(never).ignore();
              await outer.sleep(1);
              outer.cancel('enough');
              await outer.cancellationScope(async (inner) => note('kept', inner.activity(held)), { shieldParent: true });
              await note('behind', what === 'a step' ? outer.activity(step, 'behind') : outer.all([outer.activity(step, 'behind'), outer.activity(step, 'behind')]));
            })
            .catch(() => undefined);
          await note('after', ctx.activity(step, 'after'));
          return seen.join(', ');
        });
        const ran: string[] = [];
        const activities = [
          implementActivity(step, async (_ctx, name) => {
            ran.push(name);
            return 'done';
          }),
          implementActivity(held, async () => {
            await sleep(1_000);
            return 'done';
          }),
        ];
        await withWorker({ taskQueue, workflows: [flow], activities, stickyCacheSize }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
          const runId = String(handle.runId);
          const result = await handle.result({ timeoutMs: 40_000 }).catch(async (error: unknown) => assert.fail(`${String(error)}: ${eventTypes(await history(taskQueue, runId)).join(' ')}`));
          const types = eventTypes(await history(taskQueue, runId));
          assert.equal(result, 'kept done, behind CancelledError, after done', types.join(' '));
          assert.ok(types.indexOf('ActivityCompleted') < types.indexOf('CancellationScopeDeliveryPrepared'), types.join(' '));
          assert.deepEqual(ran, ['after']);
        });
      });
    }
  }
});
