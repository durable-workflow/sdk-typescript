// Values that are larger than the Server takes, on a Server without external
// payload storage. None may stop the run or make an activity run again.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ActivityFailure, ApplicationFailure, defineActivity, defineQuery, defineSignal, defineUpdate, defineWorkflow, implementActivity, toEnvelope, type WorkflowContext } from '../../src/index.ts';
import { client, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

/** Its payload has 4 MB, twice the limit. */
const LARGE = 3_000_000;
const text = (size: number): string => 'x'.repeat(size);
let size = LARGE;
let ran = 0;
/** The lengths of what `weigh` got. */
const weighed: number[] = [];

const make = defineActivity<[], string>('it.large.make');
const count = defineActivity<[], number>('it.large.count');
const measure = defineActivity<[string], number>('it.large.measure');
const weigh = defineActivity<[string], number>('it.large.weigh');
const beat = defineActivity<[times: number, size: number], string>('it.large.beat');
const fail = defineActivity<[], string>('it.large.fail');
const ask = defineUpdate<[], string>('it.large.ask');
const show = defineQuery<[], string>('it.large.show');
const go = defineSignal<[]>('it.large.go');
const tell = defineSignal<[string]>('it.large.tell');
const child = defineWorkflow('it.large.child', async (_ctx, value: string) => value.length);

const piling = defineWorkflow('it.large.piling', async (ctx) => {
  let sum = 0;
  for (let index = 0; index < 20; index++) {
    sum += (await ctx.activity(make)).length;
  }
  return sum;
});

const activities = [
  implementActivity(make, async () => {
    ran++;
    return text(size);
  }),
  implementActivity(count, async () => ++ran),
  implementActivity(measure, async (_ctx, value) => value.length),
  implementActivity(weigh, async (_ctx, value) => {
    weighed.push(value.length);
    return value.length;
  }),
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
  'the arguments of a local activity': async (ctx) => {
    await ctx.localActivity(weigh, text(size));
  },
  'the arguments of a child': (ctx) => ctx.child(child, { args: [text(size)] }),
  'a signal to another run': (ctx) => ctx.signalExternalWorkflow(`${ctx.workflowId}-listener`, tell, text(size)),
  'a side effect': (ctx) => ctx.sideEffect(() => text(size)),
  'an item of a stream': async (ctx) => ctx.appendWorkflowStream('large', [{ payload: text(size) }]),
  "the workflow's result": () => null,
};

/** What fits only if the worker has finished local activities recorded in between. */
const together: Record<string, readonly [runs: number, run: (ctx: WorkflowContext) => Promise<void>]> = {
  '20 results of local activities': [20, async (ctx) => {
    for (let index = 0; index < 20; index++) {
      await ctx.localActivity(make);
    }
  }],
  'the heartbeats of four local activities': [4, async (ctx) => {
    for (let index = 0; index < 4; index++) {
      await ctx.localActivity(beat, 11, 1_400_000);
    }
  }],
  'two results before a cancellation scope': [2, async (ctx) => {
    await ctx.localActivity(make);
    await ctx.localActivity(make);
    await ctx.cancellationScope((scope) => scope.activity(measure, 'a'));
  }],
};

const many = defineWorkflow('it.large.many', async (ctx, name: string) => {
  await (together[name] as (typeof together)[string])[1](ctx);
  await ctx.sleep(1);
  return 'done';
});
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
const ahead = defineWorkflow('it.large.ahead', async (ctx, name: string) => {
  const step = (steps[name] as (typeof steps)[string])(ctx);
  await ctx.localActivity(count);
  await step;
  return 'done';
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
  await ctx.localActivity(count);
  await ctx.waitForSignal(go);
  return asked;
}, { signals: [go], updates: [ask] });
const showing = defineWorkflow('it.large.showing', async (ctx) => {
  ctx.setQueryHandler(show, () => text(size));
}, { queries: [show] });
const workflows = [showing, many, failing, correctable, ahead, listener, answering, piling, child];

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
        assert.deepEqual(weighed, []);
        size = 10;
        assert.equal(await handle.result({ timeoutMs: 30_000 }), name === "the workflow's result" ? text(10) : 'done');
        assert.equal(ran, 1);
        assert.deepEqual(weighed.splice(0), name === 'the arguments of a local activity' ? [10] : []);
      });
    });
  }

  for (const [name, [runs]] of Object.entries(together)) {
    test(`${name} fit into one task`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('large');
      // Each result has 1.87 MB encoded, a little less than the limit.
      [ran, size] = [0, 1_400_000];
      await withWorker({ taskQueue, workflows, activities, stickyCacheSize: 0 }, async () => {
        const handle = await client().start(many, { workflowId: taskQueue, taskQueue, args: [name] });
        assert.equal(await handle.result({ timeoutMs: 40_000 }), 'done');
        assert.equal(ran, runs);
      });
    });
  }

  for (const name of ['a side effect', 'an item of a stream', 'the arguments of an activity', 'the arguments of a child']) {
    test(`${name} fails the task before a local activity after it runs`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('large');
      [ran, size] = [0, LARGE];
      const refusals: string[] = [];
      const logger = { warn: (message: string, fields?: object) => void (message === 'workflow task failed' && refusals.push(JSON.stringify(fields))) };
      const handle = await client().start(ahead, { workflowId: taskQueue, taskQueue, args: [name] });
      await withWorker({ taskQueue, workflows, activities, logger }, () => eventually(async () => (refusals.length > 0 ? true : undefined)));
      assert.match(refusals[0] as string, /larger than the Server's limit of 2097152/);
      size = 10;
      // Another worker doesn't know what ran in the first one.
      await withWorker({ taskQueue, workflows, activities }, async () => {
        assert.equal(await handle.result({ timeoutMs: 40_000 }), 'done');
        assert.equal(ran, 1);
      });
    });
  }

  test('an answer to an update of more than 262,144 encoded bytes fails the update, and the run goes on', { timeout: 60_000 }, async () => {
    const taskQueue = unique('large');
    ran = 0;
    const options = { taskQueue, workflows, activities, stickyCacheSize: 0 };
    const handle = await client().start(answering, { workflowId: taskQueue, taskQueue });
    const waits = async (count: number) => ((await opened()) === count ? true : undefined);
    const opened = async () => eventTypes(await history(taskQueue, String(handle.runId))).filter((type) => type === 'SignalWaitOpened').length;
    await withWorker(options, async () => {
      await eventually(() => waits(1));
      size = 196_594;
      assert.equal(toEnvelope(text(size)).blob.length, 262_144);
      assert.equal(await handle.update(ask, []), text(size));
    });
    // The next task runs a local activity, too: both arrive while no worker runs.
    size++;
    await handle.signal(go);
    const answer = assert.rejects(handle.update(ask, []), /the update's encoded answer of 262148 bytes is larger than the Server's limit of 262144/);
    await eventually(async () => (eventTypes(await history(taskQueue, String(handle.runId))).filter((type) => type === 'UpdateAccepted').length === 2 ? true : undefined));
    await withWorker(options, async () => {
      await answer;
      size = 10;
      assert.equal(await handle.update(ask, []), text(10));
      await handle.signal(go);
      assert.equal(await handle.result({ timeoutMs: 30_000 }), 3);
      assert.equal(ran, 1);
    });
  });

  test('an answer to a query of more than 262,144 encoded bytes fails the query', { timeout: 60_000 }, async () => {
    const taskQueue = unique('large');
    const handle = await client().start(showing, { workflowId: taskQueue, taskQueue });
    await withWorker({ taskQueue, workflows, activities }, async () => {
      await handle.result({ timeoutMs: 30_000 });
      size = 196_594;
      assert.equal(await handle.query(show), text(size));
      size++;
      await assert.rejects(handle.query(show), /the query's encoded answer of 262148 bytes is larger than the Server's limit of 262144/);
    });
  });

  for (const stickyCacheSize of [0, 100]) {
    test(`a run goes on when its history has more than 32 MB, ${stickyCacheSize === 0 ? 'without' : 'with'} the cache`, { timeout: 90_000 }, async () => {
      const taskQueue = unique('large');
      size = 1_400_000;
      ran = 0;
      const handle = await client().start(piling, { workflowId: taskQueue, taskQueue });
      await withWorker({ taskQueue, workflows, activities, stickyCacheSize }, async () => {
        assert.equal(await handle.result({ timeoutMs: 80_000 }), 20 * size);
        assert.equal(ran, 20);
      });
    });
  }
});
