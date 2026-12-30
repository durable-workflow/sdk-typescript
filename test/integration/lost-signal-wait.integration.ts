// Two waits for the same signal race. The first signal decides the race, and
// the Server applies the second one to the wait that lost, so that wait has
// ended. The code then cancels the scope and goes on in a shield, and the SDK
// looks for a step to deliver the cancellation at. It took the ended wait, and
// the Server refused that on every attempt.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, implementActivity } from '../../src/index.ts';
import { client, eventTypes, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[string], string>('it.lost-wait.step');
const go = defineSignal<[string]>('it.lost-wait.go');
const on = defineSignal<[]>('it.lost-wait.on');

const flow = defineWorkflow(
  'it.lost-wait.flow',
  async (ctx, how: string) =>
    ctx.cancellationScope(async (scope) => {
      const waits = { a: scope.waitForSignal(go), b: scope.waitForSignal(go) };
      const { key } = await scope.race(waits);
      await scope.waitForSignal(on);
      if (how === 'taken') {
        await scope.waitForSignal(go);
      }
      scope.cancel('enough');
      const kept = await scope.cancellationScope((inner) => inner.activity(step, 'kept'), { shieldParent: true });
      const last = how === 'awaited' ? waits[key === 'a' ? 'b' : 'a'] : scope.sleep(600);
      return `${kept}, ${await last.then(String, (error: unknown) => (error as Error).name)}`;
    }),
  { signals: [go, on] },
);

describe('a cancellation after a signal went to a wait that had lost its race', { skip }, () => {
  for (const [how, result] of [
    ['left', 'kept, CancelledError'],
    ['taken', 'kept, CancelledError'],
    ['awaited', 'kept, two'],
  ] as const) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${how}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('lost-wait');
        const { failed, logger } = failedTasks();
        const refused: string[] = [];
        const send: typeof fetch = async (input, init) => {
          const response = await fetch(input, init);
          if (response.status === 409) {
            refused.push(`${String(input).split('/').slice(-2).join('/')}: ${await response.clone().text()}`);
          }
          return response;
        };
        await withWorker({ taskQueue, workflows: [flow], activities: [implementActivity(step, async (_ctx, name) => name)], stickyCacheSize, fetch: send, logger }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [how] });
          const types = async (): Promise<string[]> => eventTypes(await history(taskQueue, String(handle.runId)));
          const seen = async (type: string, count: number): Promise<unknown> => eventually(async () => ((await types()).filter((one) => one === type).length >= count ? true : undefined));
          await seen('SignalWaitOpened', 2);
          await handle.signal(go, 'one');
          await seen('SignalWaitOpened', 3);
          await handle.signal(go, 'two');
          await seen('SignalApplied', 2);
          await handle.signal(on);
          const ended = await handle.result({ timeoutMs: 30_000 }).catch(String);
          const told = `${refused.length} refused: ${refused[0]} ${failed[0]} ${(await types()).join(' ')}`;
          assert.equal(ended, result, told);
          assert.deepEqual([refused, failed], [[], []], told);
        });
      });
    }
  }
});
