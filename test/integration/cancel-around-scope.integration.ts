// The forms of test/workflow/around-scope.ts on a real Server: a run is
// cancelled while the workflow waits in a cancellation scope, and its cleanup
// is outside, without a shield.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { implementActivity } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { child, clean, flow, forms, slow } from '../workflow/around-scope.ts';
import { client, eventually, eventTypes, failedTasks, history, registered, skip, unique, withWorker } from './support.ts';

describe('a cleanup around a scope runs when the run is cancelled', { skip, concurrency: 8 }, () => {
  for (const [name, form] of Object.entries(forms)) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${name}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('around');
        const cleaned: string[] = [];
        const activities = [
          implementActivity(slow, async (ctx) => {
            while (!ctx.signal.aborted) {
              await ctx.heartbeat().catch(() => undefined);
              await new Promise((resolve) => setTimeout(resolve, 200));
            }
            throw ctx.signal.reason;
          }),
          implementActivity(clean, async (_ctx, what) => {
            cleaned.push(what);
            return what;
          }),
        ];
        const { failed, logger } = failedTasks();
        await withWorker({ taskQueue, workflows: [flow, child], activities, stickyCacheSize, logger }, async () => {
          await registered(taskQueue);
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [name] });
          const events = async (): ReturnType<typeof history> => history(taskQueue, (await handle.describe()).runId as string);
          await eventually(async () => (eventTypes(await events()).includes(form.after) ? true : undefined));
          await handle.cancel('stop');
          const end = await handle.result({ timeoutMs: 30_000 }).catch((error: unknown) => error as { closedReason?: string });
          const recorded = await events();
          const all = eventTypes(recorded).join(' ');
          assert.equal((end as { closedReason?: string } | undefined)?.closedReason, form.closed ?? 'cancelled', `${String(end)}: ${all}`);
          assert.deepEqual(cleaned, form.cleaned, all);
          assert.deepEqual(recorded.filter(({ event_type }) => event_type === 'CooperativeCancellationDelivered').map(({ payload }) => payload['call_kind']), [form.delivered], all);
          assert.deepEqual(failed, []);
          const replayed = await replay(flow, recorded.map((event) => ({ ...event, recorded_at: event.timestamp })) as never);
          assert.ok(['completed', 'failed'].includes(replayed.outcome), JSON.stringify(replayed));
        });
      });
    }
  }
});
