// The run is cancelled while no worker serves it, and the work the workflow
// waits for ends before one does. The request came first, so the workflow sees
// the cancellation at that wait: there may be no later step to see it at.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, withActivityOptions, type WorkflowContext } from '../../src/index.ts';
import { client, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

const clean = defineActivity<[at: string], string>('it.overtaken.clean');
const work = (taskQueue: string) => withActivityOptions(defineActivity<[], string>('it.overtaken.work'), { taskQueue });
const log = defineActivity('it.overtaken.log');
const arrive = defineSignal<[]>('arrive');
const note = defineSignal('note');
const child = defineWorkflow('it.overtaken.child', async (ctx) => {
  await ctx.sleep(3);
  return 'child';
});

interface Wait {
  run: (ctx: WorkflowContext, elsewhere: string) => PromiseLike<unknown>;
  /** The event that ends the wait. */
  ends: string;
  /** A signal follows, and its handler starts a step. */
  signal?: true;
  /** The workflow has another step after the wait. */
  goesOn?: true;
}
const waits: Record<string, Wait> = {
  'an activity': { run: (ctx, elsewhere) => ctx.activity(work(elsewhere)), ends: 'ActivityCompleted' },
  'a timer': { run: (ctx) => ctx.sleep(4), ends: 'TimerFired' },
  'a child': { run: (ctx, taskQueue) => ctx.child(child, { taskQueue, cancellationPolicy: 'abandon' }), ends: 'ChildRunCompleted' },
  'a signal': { run: (ctx) => ctx.waitForSignal(arrive), ends: 'SignalReceived' },
  'all: activity and timer': { run: (ctx, elsewhere) => ctx.all([ctx.activity(work(elsewhere)), ctx.sleep(4)]), ends: 'TimerFired' },
  'race: activity and timer': { run: (ctx, elsewhere) => ctx.race({ work: ctx.activity(work(elsewhere)), timeout: ctx.sleep(600) }), ends: 'SelectionResolved' },
  'race: child and timer': { run: (ctx, taskQueue) => ctx.race({ work: ctx.child(child, { taskQueue }), timeout: ctx.sleep(600) }), ends: 'SelectionResolved' },
  'a timer, then a signal': { run: (ctx) => ctx.sleep(4), ends: 'TimerFired', signal: true },
  'a signal, then another': { run: (ctx) => ctx.waitForSignal(arrive), ends: 'SignalReceived', signal: true },
  'a timer, then a signal, with a further step': { run: (ctx) => ctx.sleep(4), ends: 'TimerFired', signal: true, goesOn: true },
};

const flow = defineWorkflow(
  'it.overtaken.flow',
  async (ctx, kind: string, elsewhere: string) => {
    const wait = waits[kind] as Wait;
    ctx.setSignalHandler(note, () => ctx.activity(log).ignore());
    let at = 'the wait';
    try {
      await wait.run(ctx, elsewhere);
      at = 'the next step';
      if (wait.goesOn) {
        await ctx.activity(log);
      }
      return 'finished';
    } catch (error) {
      if (error instanceof CancelledError && error.scopeId === 'root') {
        await ctx.activity(clean, at);
      }
      throw error;
    }
  },
  { signals: [arrive, note] },
);

describe('work that ends after the run was cancelled and before the cancellation is delivered', { skip }, () => {
  for (const [kind, wait] of Object.entries(waits)) {
    test(`${kind}: the cleanup runs once`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('overtaken');
      const elsewhere = `${taskQueue}-work`;
      const cleanups: string[] = [];
      let release = (): void => {};
      const released = new Promise<void>((resolve) => {
        release = resolve;
      });
      const activities = [
        implementActivity(clean, async (_ctx, at) => {
          cleanups.push(at);
          return 'clean';
        }),
        implementActivity(log, () => undefined),
      ];
      const elsewhereActivities = [
        implementActivity(work(elsewhere), async () => {
          await released;
          return 'done';
        }),
      ];
      await withWorker({ taskQueue: elsewhere, workflows: [child], activities: elsewhereActivities }, async () => {
        const handle = client().handle(taskQueue);
        let runId = '';
        const types = async (): Promise<string[]> => eventTypes(await history(taskQueue, runId));
        await withWorker({ taskQueue, workflows: [flow], activities, stickyCacheSize: 0 }, async () => {
          runId = String((await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind, elsewhere] })).runId);
          await eventually(async () => ((await types()).some((type) => /^(ActivityStarted|ChildRunStarted|TimerScheduled|SignalWaitOpened)$/.test(type)) ? true : undefined), 20_000);
        });
        await handle.cancel('stop', { cleanupTimeoutSeconds: 40 });
        release();
        if (wait.ends === 'SignalReceived') {
          await handle.signal(arrive);
        }
        await eventually(async () => ((await types()).includes(wait.ends) ? true : undefined), 20_000);
        if (wait.signal) {
          await handle.signal(note);
        }
        await withWorker({ taskQueue, workflows: [flow], activities, stickyCacheSize: 0 }, async () => {
          await assert.rejects(handle.result({ signal: AbortSignal.timeout(30_000) }));
          const all = await types();
          assert.equal(all.at(-1), 'WorkflowCancelled', all.join(' '));
          assert.deepEqual(cleanups, ['the wait'], all.join(' '));
          assert.equal(all.filter((type) => type === 'CooperativeCancellationDelivered').length, 1, all.join(' '));
        });
      });
    });
  }
});
