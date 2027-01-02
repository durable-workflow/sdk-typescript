// A step makes a condition true, and the condition's time limit is over before the workflow's worker is back. History
// has the step first, so the condition was true in time.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, implementActivity, withActivityOptions } from '../../src/index.ts';
import { client, eventually, failedTasks, history, skip, unique, withWorker, type RecordedEvent } from './support.ts';

const work = defineActivity<[], string>('it.in-time.work');
const more = defineActivity<[], string>('it.in-time.more');
const forms = ['a timer', 'an activity', 'one of two activities'];
const go = defineSignal<unknown[]>('it.in-time.go');
const inTime = defineWorkflow('it.in-time', async (ctx, form: string, queue: string) => {
  let [flag, messages] = [false, 0];
  ctx.setSignalHandler(go, () => { messages += 1; });
  const sets = form === 'a timer' ? ctx.sleep(2) : ctx.activity(withActivityOptions(work, { taskQueue: queue }));
  void sets.then(() => (flag = true));
  const second = form === 'one of two activities' ? [ctx.activity(withActivityOptions(more, { taskQueue: queue }))] : [];
  return [(await ctx.all([sets, ...second, ctx.condition('flag', () => flag, { timeout: 4 })])).at(-1), messages];
}, { signals: [go] });

describe('a condition that a step makes true before its time limit, while no worker has the workflow', { skip }, () => {
  for (const form of forms) {
    test(`${form}: the workflow gets true`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('in-time');
      const activities = [
        implementActivity(work, async () => {
          await new Promise((resolve) => setTimeout(resolve, 2_000));
          return 'done';
        }),
        implementActivity(more, () => 'more'),
      ];
      const recorded = async (): Promise<RecordedEvent[]> => await history(taskQueue, String(handle.runId));
      const at = (events: RecordedEvent[], type: string, sequence: number): number =>
        events.findIndex(({ event_type, payload }) => event_type === type && payload['sequence'] === sequence);
      const handle = await client().start(inTime, { workflowId: taskQueue, taskQueue, args: [form, `${taskQueue}-work`] });
      await withWorker({ taskQueue: `${taskQueue}-work`, activities }, async () => {
        await withWorker({ taskQueue, workflows: [inTime] }, async () => {
          await eventually(async () => ((await recorded()).some(({ event_type }) => event_type === 'ConditionWaitOpened') ? true : undefined));
        });
        const condition = form === 'one of two activities' ? 3 : 2;
        const events = await eventually(async () => {
          const now = await recorded();
          return at(now, 'TimerFired', condition) < 0 ? undefined : now;
        });
        const set = at(events, form === 'a timer' ? 'TimerFired' : 'ActivityCompleted', 1);
        await handle.signal(go); // It comes after the limit, and the workflow gets it all the same.
        assert.ok(set > 0 && set < at(events, 'TimerFired', condition), 'the step comes first in history');
      });
      const { failed, logger } = failedTasks();
      // Nothing is kept of the first worker, so this is the replay of the whole history too.
      await withWorker({ taskQueue, workflows: [inTime], logger }, async () => {
        assert.deepEqual(await handle.result({ signal: AbortSignal.timeout(20_000) }), [true, 1]);
      });
      assert.deepEqual(failed, []);
    });
  }
});
