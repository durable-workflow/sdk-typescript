// Values that are larger than the Server takes, on a Server without external
// payload storage. None may stop the run or make an activity run again.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ActivityFailure, ApplicationFailure, defineActivity, defineSignal, defineUpdate, defineWorkflow, implementActivity, type WorkflowContext } from '../../src/index.ts';
import { client, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

/** Its payload has 4 MB, twice the limit. */
const LARGE = 3_000_000;
const text = (size: number): string => 'x'.repeat(size);
let size = LARGE;
let ran = 0;

const make = defineActivity<[], string>('it.large.make');
const count = defineActivity<[], number>('it.large.count');
const measure = defineActivity<[string], number>('it.large.measure');
const beat = defineActivity<[times: number, size: number], string>('it.large.beat');
const fail = defineActivity<[], string>('it.large.fail');
const ask = defineUpdate<[], string>('it.large.ask');
const go = defineSignal<[]>('it.large.go');
const tell = defineSignal<[string]>('it.large.tell');
const child = defineWorkflow('it.large.child', async (_ctx, value: string) => value.length);

const activities = [
  implementActivity(make, async () => {
    ran++;
    return text(size);
  }),
  implementActivity(count, async () => ++ran),
  implementActivity(measure, async (_ctx, value) => value.length),
  implementActivity(beat, async (ctx, times, bytes) => {
    ran++;
    for (let index = 0; index < times; index++) {
      await ctx.heartbeat({ details: { text: text(bytes) } });
    }
    return 'beaten';
  }),
  implementActivity(fail, async () => {
    ran++;
    throw new ApplicationFailure('broken', { type: 'Broken', nonRetryable: true, details: { text: text(size) } });
  }),
];

/** What an activity fails with, once. */
const failures: Record<string, readonly [type: string, run: (ctx: WorkflowContext) => PromiseLike<unknown>]> = {
  'the result of an activity': ['ActivityResultTooLarge', (ctx) => ctx.activity(make)],
  'the result of a local activity': ['ActivityResultTooLarge', (ctx) => ctx.localActivity(make)],
  "the details of an activity's failure": ['Broken', (ctx) => ctx.activity(fail)],
  "the details of a local activity's failure": ['Broken', (ctx) => ctx.localActivity(fail)],
  'a heartbeat of an activity': ['ActivityCodecError', (ctx) => ctx.activity(beat, 1, LARGE)],
  'a heartbeat of a local activity': ['ActivityCodecError', (ctx) => ctx.localActivity(beat, 1, LARGE)],
  'the heartbeats of a local activity together': ['ActivityCodecError', (ctx) => ctx.localActivity(beat, 20, 1_000_000)],
};

/** What only the workflow's code can correct. */
const steps: Record<string, (ctx: WorkflowContext) => PromiseLike<unknown> | null> = {
  'the arguments of an activity': (ctx) => ctx.activity(measure, text(size)),
  'the arguments of a child': (ctx) => ctx.child(child, { args: [text(size)] }),
  'a signal to another run': (ctx) => ctx.signalExternalWorkflow(`${ctx.workflowId}-listener`, tell, text(size)),
  'a side effect': (ctx) => ctx.sideEffect(() => text(size)),
  "the workflow's result": () => null,
};

const failing = defineWorkflow('it.large.failing', async (ctx, name: string) => {
  try {
    await (failures[name] as (typeof failures)[string])[1](ctx);
    return 'no failure';
  } catch (error) {
    return error instanceof ActivityFailure ? [error.failureType, error.nonRetryable] : String(error);
  }
});
const correctable = defineWorkflow('it.large.correctable', async (ctx, name: string) => {
  await ctx.localActivity(count);
  await (steps[name] as (typeof steps)[string])(ctx);
  return name === "the workflow's result" ? text(size) : 'done';
});
const listener = defineWorkflow('it.large.listener', async (ctx) => {
  await ctx.waitForSignal(tell);
}, { signals: [tell] });
const answering = defineWorkflow('it.large.answering', async (ctx) => {
  let asked = 0;
  ctx.setUpdateHandler(ask, () => {
    asked++;
    return text(size);
  });
  await ctx.waitForSignal(go);
  return asked;
}, { signals: [go], updates: [ask] });
const workflows = [failing, correctable, listener, answering, child];

describe('a value that is too large for the Server', { skip }, () => {
  for (const [name, [type]] of Object.entries(failures)) {
    test(`${name} fails the activity once`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('large');
      [ran, size] = [0, LARGE];
      await withWorker({ taskQueue, workflows, activities }, async () => {
        const handle = await client().start(failing, { workflowId: taskQueue, taskQueue, args: [name] });
        assert.deepEqual(await handle.result({ timeoutMs: 30_000 }), [type, true]);
        assert.equal(ran, 1);
      });
    });
  }

  for (const name of Object.keys(steps)) {
    test(`${name} fails only the task`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('large');
      [ran, size] = [0, LARGE];
      const refusals: string[] = [];
      const logger = { warn: (message: string, fields?: object) => void (message === 'workflow task failed' && refusals.push(JSON.stringify(fields))) };
      await withWorker({ taskQueue, workflows, activities, logger }, async () => {
        await client().start(listener, { workflowId: `${taskQueue}-listener`, taskQueue });
        const handle = await client().start(correctable, { workflowId: taskQueue, taskQueue, args: [name] });
        while (refusals.length < 2) {
          await new Promise((resolve) => setTimeout(resolve, 50));
        }
        assert.ok(!eventTypes(await history(taskQueue, String(handle.runId))).includes('WorkflowFailed'));
        size = 10;
        assert.equal(await handle.result({ timeoutMs: 30_000 }), name === "the workflow's result" ? text(10) : 'done');
        assert.equal(ran, 1);
      });
    });
  }

  test('the answer to an update fails the update, and the run goes on', { timeout: 60_000 }, async () => {
    const taskQueue = unique('large');
    size = LARGE;
    await withWorker({ taskQueue, workflows, activities, stickyCacheSize: 0 }, async () => {
      const handle = await client().start(answering, { workflowId: taskQueue, taskQueue });
      await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).includes('SignalWaitOpened') ? true : undefined));
      await assert.rejects(handle.update(ask, []), /the update's answer is too large: 4\d{6} bytes are more than the Server's limit of 2097152/);
      size = 10;
      assert.equal(await handle.update(ask, []), text(10));
      await handle.signal(go);
      assert.equal(await handle.result({ timeoutMs: 30_000 }), 2);
    });
  });
});
