import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import {
  ApplicationFailure,
  defineActivity,
  defineQuery,
  defineServiceOperation,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  implementActivity,
  WorkflowFailedError,
} from '../../src/index.ts';
import { NondeterminismError, WorkflowTestEnvironment } from '../../src/testing/index.ts';
import { type CaseResult, cases, comparable, playHere } from './cases.ts';

const DAY = 24 * 60 * 60;
const greet = defineActivity<[name: string], string>('greet');
const add = defineSignal<[number]>('add');
const total = defineQuery<[], number>('total');
const raise = defineUpdate<[number], number>('raise');

// Recorded by test/integration/test-environment.integration.ts, which also compares the two directly.
const server = JSON.parse(readFileSync(new URL('server-results.json', import.meta.url), 'utf8')) as Record<string, CaseResult>;

describe('the test environment does what a Server did', () => {
  for (const entry of cases) {
    test(entry.name, async () => {
      assert.deepEqual(comparable(await playHere(entry)), comparable(server[entry.name] as CaseResult));
    });
  }
});

describe('time', () => {
  test('a wait of days takes no time, and the clock shows it', async () => {
    const env = new WorkflowTestEnvironment({ startTime: new Date('2026-03-01T00:00:00Z') });
    const handle = await env.start(defineWorkflow('waits', async (ctx) => {
      await ctx.sleep(30 * DAY);
      return 'done';
    }));
    const before = performance.now();
    assert.equal(await handle.result(), 'done');
    assert.ok(performance.now() - before < 1000);
    assert.equal(env.now().toISOString(), '2026-03-31T00:00:00.000Z');
  });

  test('sleep() runs what comes due and nothing later', async () => {
    const env = new WorkflowTestEnvironment();
    const reminded: string[] = [];
    env.mockActivity(greet, (_ctx, name) => {
      reminded.push(`${name} at ${(env.now().getTime() - start) / 1000}`);
      return name;
    });
    const start = env.now().getTime();
    await env.start(defineWorkflow('reminders', async (ctx) => {
      for (const name of ['first', 'second', 'third']) {
        await ctx.sleep(DAY);
        await ctx.activity(greet, name);
      }
    }));
    await env.sleep(2.5 * DAY);
    assert.deepEqual(reminded, [`first at ${DAY}`, `second at ${2 * DAY}`]);
  });

  test('a mocked activity can take time, and its retries wait', async () => {
    const env = new WorkflowTestEnvironment();
    let attempts = 0;
    env.mockActivity('charge', () => {
      attempts++;
      throw new Error('declined');
    }, { takesSeconds: 10 });
    const charge = defineActivity<[], string>('charge', { retryPolicy: { maxAttempts: 3, backoffSeconds: [5, 60] } });
    const start = env.now().getTime();
    const handle = await env.start(defineWorkflow('pays', async (ctx) => ctx.activity(charge)));
    await assert.rejects(handle.result(), (error: unknown) => error instanceof WorkflowFailedError && /declined/.test(error.message));
    assert.equal(attempts, 3);
    assert.equal(env.now().getTime() - start, (10 + 5 + 10 + 60 + 10) * 1000);
  });

  test('the schedule-to-close timeout covers all attempts', async () => {
    const env = new WorkflowTestEnvironment();
    env.mockActivity('charge', () => {
      throw new Error('declined');
    });
    const charge = defineActivity<[], string>('charge', { scheduleToCloseTimeout: 30, retryPolicy: { maxAttempts: 10, backoffSeconds: [20] } });
    const handle = await env.start(defineWorkflow('pays', async (ctx) => {
      try {
        return await ctx.activity(charge);
      } catch (error) {
        return (error as { timeoutKind?: string }).timeoutKind;
      }
    }));
    assert.equal(await handle.result(), 'schedule_to_close');
  });

  test('an activity whose function takes real time is waited for', async () => {
    const env = new WorkflowTestEnvironment({ activities: [implementActivity(greet, (_ctx, name) => new Promise((resolve) => setTimeout(() => resolve(`hello ${name}`), 30)))] });
    const handle = await env.start(defineWorkflow('greets', async (ctx) => {
      const race = ctx.race({ work: ctx.activity(greet, 'ada'), limit: ctx.sleep(1) });
      return (await race).key;
    }));
    assert.equal(await handle.result(), 'work');
  });
});

describe('messages', () => {
  const counter = defineWorkflow('counter', async (ctx) => {
    let sum = 0;
    ctx.setSignalHandler(add, (by) => { sum += by; });
    ctx.setQueryHandler(total, () => sum);
    ctx.setUpdateHandler(raise, (by) => (sum += by));
    await ctx.condition('ten', () => sum >= 10);
    return sum;
  }, { signals: [add], queries: [total], updates: [raise] });

  test('references are typed, and calls may overlap', async () => {
    const env = new WorkflowTestEnvironment();
    const handle = await env.start(counter);
    const result = handle.result();
    await Promise.all([handle.signal(add, 1), handle.signal(add, 2)]);
    assert.equal(await handle.update(raise, [3]), 6);
    assert.equal(await handle.query(total), 6);
    await handle.signal(add, 4);
    assert.equal(await result, 10);
    assert.equal(await handle.query(total), 10, 'a closed run answers queries');
    await assert.rejects(handle.signal(add, 1), /it is closed \(completed\)/);
  });

  test('a run that waits for a message says for which', async () => {
    const env = new WorkflowTestEnvironment();
    const handle = await env.start(counter, { workflowId: 'order-7' });
    await assert.rejects(handle.result(), /workflow "order-7" waits for the condition "ten", and nothing else is left to run/);
    await handle.signal(add, 10);
    assert.equal(await handle.result(), 10, 'the environment is still usable');
    const waits = await env.start(defineWorkflow('waits', async (ctx) => ctx.waitForSignal(add), { signals: [add] }));
    await assert.rejects(waits.result(), /waits for the signal "add"/);
    await assert.rejects(waits.signal('added' as never), /declares no signal "added"/);
  });

  test('a workflow signals another one', async () => {
    const env = new WorkflowTestEnvironment();
    const receiver = await env.start(counter, { workflowId: 'counter-1' });
    const sender = await env.start(defineWorkflow('sender', async (ctx) => ctx.signalExternalWorkflow('counter-1', add, 12)));
    assert.equal((await sender.result()).delivered, true);
    assert.equal(await receiver.result(), 12);
  });
});

describe('mocks', () => {
  const finish = defineSignal<[string]>('finish');
  const child = defineWorkflow('child', async (ctx, name: string) => {
    const [suffix] = await ctx.waitForSignal(finish);
    return name + suffix;
  }, { signals: [finish] });
  const parent = defineWorkflow('parent', async (ctx) => ctx.child(child, { workflowId: 'child-1', args: ['a'] }));

  test('a child runs, and the test reaches it by its id', async () => {
    const env = new WorkflowTestEnvironment({ workflows: [child] });
    const handle = await env.start(parent);
    await env.handle('child-1').signal(finish, 'b');
    assert.equal(await handle.result(), 'ab');
    assert.throws(() => env.handle('child-2'), /no workflow with the id "child-2"/);
  });

  test('a mocked child takes its place, and can fail', async () => {
    const env = new WorkflowTestEnvironment().mockChildWorkflow(child, (name) => `mocked ${name}`);
    assert.equal(await (await env.start(parent)).result(), 'mocked a');
    env.mockChildWorkflow(child, () => {
      throw new ApplicationFailure('no', { type: 'Refused' });
    });
    await assert.rejects((await env.start(parent)).result(), /no/);
  });

  test('a service operation is mocked', async () => {
    const quote = defineServiceOperation<[string], number>('shop', 'prices', 'quote');
    const asks = defineWorkflow('asks', async (ctx) => ctx.serviceOperation(quote, { args: ['book'] }));
    const env = new WorkflowTestEnvironment().mockServiceOperation(quote, (item) => item.length);
    assert.equal(await (await env.start(asks)).result(), 4);
  });

  test('what is missing is named', async () => {
    const env = new WorkflowTestEnvironment();
    await assert.rejects(env.start(defineWorkflow('greets', async (ctx) => ctx.activity(greet, 'ada'))), /calls the activity "greet", which the test environment does not have/);
    await assert.rejects(new WorkflowTestEnvironment().start(parent), /starts the child workflow "child", which the test environment does not have/);
  });

  test('a retry sees the heartbeat of the attempt before', async () => {
    const env = new WorkflowTestEnvironment();
    const seen: unknown[] = [];
    env.mockActivity('import', async (ctx) => {
      seen.push(ctx.lastHeartbeatCheckpoint()?.details() ?? null);
      await ctx.heartbeat({ details: { row: ctx.info.attemptNumber * 100 } });
      if (ctx.info.attemptNumber < 3) {
        throw new Error('lost');
      }
      return null;
    });
    const load = defineActivity<[], null>('import', { retryPolicy: { maxAttempts: 3 } });
    await (await env.start(defineWorkflow('imports', async (ctx) => ctx.activity(load)))).result();
    assert.deepEqual(seen, [null, { row: 100 }, { row: 200 }]);
  });
});

describe('mistakes show up in the test', () => {
  test('code that is not deterministic', async () => {
    let runs = 0;
    const env = new WorkflowTestEnvironment().mockActivity(greet, () => 'x').mockActivity('other', () => 'y');
    const unstable = defineWorkflow('unstable', async (ctx) => {
      runs++;
      await ctx.activity(runs % 2 === 1 ? greet : defineActivity<[string], string>('other'), 'ada');
      await ctx.sleep(1);
    });
    await assert.rejects(async () => (await env.start(unstable)).result(), (error: unknown) => error instanceof NondeterminismError);
  });

  test('a value the wire cannot carry', async () => {
    const env = new WorkflowTestEnvironment().mockActivity(greet, () => (() => 1) as never);
    await assert.rejects((await env.start(defineWorkflow('greets', async (ctx) => ctx.activity(greet, 'ada')))).result(), WorkflowFailedError);
  });

  test('a wait outside history, and what the environment does not have', async () => {
    const env = new WorkflowTestEnvironment();
    const waits = await env.start(defineWorkflow('waits', async () => new Promise<void>((resolve) => setTimeout(resolve, 5))));
    await assert.rejects(waits.result(), /no durable call settles, such as one from setTimeout\(\)/);
    await assert.rejects(env.start(defineWorkflow('streams', async (ctx) => ctx.closeWorkflowStream('log'))), /the test environment does not have this, so test it against a Server/);
    const reads = await new WorkflowTestEnvironment().start(defineWorkflow('reads', async (ctx) => ctx.messageStream('mail').receive()));
    await assert.rejects(reads.result(), /waits for the message stream "mail", which the test environment does not have/);
  });

  test('wrong options', async () => {
    assert.throws(() => new WorkflowTestEnvironment({ startTime: new Date('never') }), /startTime/);
    const env = new WorkflowTestEnvironment();
    assert.throws(() => env.mockActivity(greet, () => 'x', { takesSeconds: -1 }), /takesSeconds/);
    await assert.rejects(env.sleep(-1), /seconds/);
    await env.start(defineWorkflow('one', async () => 1), { workflowId: 'a' });
    await assert.rejects(env.start(defineWorkflow('one', async () => 1), { workflowId: 'a' }), /was used in this environment already/);
  });
});
