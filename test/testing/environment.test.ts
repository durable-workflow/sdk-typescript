import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import {
  ApplicationFailure,
  defineActivity,
  defineQuery,
  defineServiceOperation,
  ServiceOperationFailure,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  implementActivity,
  type WorkflowContext,
  WorkflowFailedError,
  WorkflowUpdateFailedError,
} from '../../src/index.ts';
import { NondeterminismError, replay, WorkflowTestEnvironment } from '../../src/testing/index.ts';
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

  test('an activity without a policy is tried until it succeeds, with growing waits', async () => {
    const env = new WorkflowTestEnvironment();
    const at: number[] = [];
    const start = env.now().getTime();
    env.mockActivity(greet, () => {
      at.push((env.now().getTime() - start) / 1000);
      if (at.length < 10) {
        throw new Error('not yet');
      }
      return 'hello';
    });
    const handle = await env.start(defineWorkflow('greets', async (ctx) => ctx.activity(greet, 'ada')));
    assert.equal(await handle.result(), 'hello');
    assert.deepEqual(at, [0, 1, 3, 7, 15, 31, 63, 127, 227, 327]);
  });

  test('an activity that never succeeds fails the test, unless something else can end the wait', async () => {
    const env = new WorkflowTestEnvironment();
    env.mockActivity(greet, () => {
      throw new Error('no answer');
    });
    const handle = await env.start(defineWorkflow('greets', async (ctx) => ctx.activity(greet, 'ada')));
    await assert.rejects(handle.result(), /^Error: activity "greet" failed 100 times in a row: no answer\. Without retryPolicy\.maxAttempts it is tried until it succeeds\./);
    const limited = await env.start(defineWorkflow('greets-within', async (ctx) => (await ctx.race({ greeted: ctx.activity(greet, 'ada'), limit: ctx.sleep(3 * DAY) })).key));
    assert.equal(await limited.result(), 'limit');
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

  test('a failed update says which type its handler or its validator failed with', async () => {
    const env = new WorkflowTestEnvironment();
    const handle = await env.start(defineWorkflow('strict', async (ctx) => {
      ctx.setUpdateHandler(raise, (by) => {
        throw by === 1 ? new ApplicationFailure('no', { type: 'Refused' }) : new RangeError('no');
      }, { validator: (by) => {
        if (by < 0) {
          throw new ApplicationFailure('no', { type: 'Negative' });
        }
      } });
      return ctx.waitForSignal(add);
    }, { signals: [add], updates: [raise], updateValidators: [raise] }));
    for (const [by, type] of [[1, 'Refused'], [2, 'RangeError'], [-1, 'Negative']] as const) {
      await assert.rejects(handle.update(raise, [by]), (error: unknown) => error instanceof WorkflowUpdateFailedError && error.message === 'no' && error.failureType === type);
    }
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

  test('a signal ends a condition of a race, and a local activity runs behind it', async () => {
    const env = new WorkflowTestEnvironment();
    env.mockActivity(greet, (_, name) => `hello ${name}`);
    const handle = await env.start(defineWorkflow('raced', async (ctx) => {
      let sum = 0;
      ctx.setSignalHandler(add, (by) => { sum += by; });
      const { key } = await ctx.race({ added: ctx.condition('added', () => sum > 0), late: ctx.sleep(DAY) });
      return [key, await ctx.localActivity(greet, 'ada'), await ctx.activity(greet, 'bob')];
    }, { signals: [add] }));
    await handle.signal(add, 1);
    assert.deepEqual(await handle.result(), ['added', 'hello ada', 'hello bob']);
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

  test('a service operation fails as its mock says', async () => {
    const quote = defineServiceOperation<[string], number>('shop', 'prices', 'quote', { namespace: 'shop' });
    const asks = defineWorkflow('asks', async (ctx) => {
      try {
        return await ctx.serviceOperation(quote, { args: ['book'] });
      } catch (error) {
        assert.ok(error instanceof ServiceOperationFailure);
        return [error.message, error.failureType, error.closedReason, error.outcome, error.namespace];
      }
    });
    const call = { endpoint: 'shop', service: 'prices', operation: 'quote' };
    const result = async (error: Error): Promise<unknown> => (await new WorkflowTestEnvironment().mockServiceOperation(quote, () => Promise.reject(error)).start(asks)).result();
    assert.deepEqual(await result(new ServiceOperationFailure('too late', call, { failureType: 'ServiceCallTimedOut', outcome: 'timed_out' })), ['too late', 'ServiceCallTimedOut', 'failed', 'timed_out', 'shop']);
    assert.deepEqual(await result(new ServiceOperationFailure('stopped', call, { closedReason: 'cancelled' })), ['stopped', 'service_call_cancelled', 'cancelled', null, 'shop']);
    assert.deepEqual(await result(new ApplicationFailure('no stock', { type: 'NoStock' })), ['no stock', 'NoStock', 'failed', null, 'shop']);
  });

  test('replay() needs only the history, of the environment and of the client', async () => {
    const buy = defineActivity<[string], { id: string }>('buy');
    const shop = defineWorkflow('shop', async (ctx, item: string) => {
      const at = ctx.now().getTime();
      const { id } = await ctx.activity(buy, item);
      return [item, id, ctx.now().getTime() - at];
    });
    const env = new WorkflowTestEnvironment({ workflows: [shop] }).mockActivity(buy, (_ctx, item) => ({ id: `${item}-1` }));
    const handle = await env.start(shop, { args: ['book'] });
    const value = await handle.result();
    const replayed = await replay(shop, handle.history());
    assert.equal(replayed.outcome, 'completed');
    assert.deepEqual(value, ['book', 'book-1', 0]);
    // Without the start of the run, ctx.now() has no time. That isn't a change of the code.
    const unknown = handle.history().map((event) => ({ ...event, payload: { ...event.payload, command: undefined } }));
    const refused = await replay(shop, unknown, { input: ['book'] });
    assert.equal(refused.outcome === 'refused' ? refused.refusal.kind : refused.outcome, 'replay_clock_unavailable');
    assert.equal((await replay(shop, unknown, { input: ['book'], startedAt: new Date() })).outcome, 'completed');
    const elsewhere = handle.history().map((event) => ({ ...event, payload: { ...event.payload, command: { type: 'start', payload: { codec: 'avro', external_payload: {} } } } }));
    await assert.rejects(replay(shop, elsewhere), /pass it as the option `input`/);
    const other = defineWorkflow('shop', async (ctx, item: string) => [item, await ctx.activity(buy, 'other')]);
    assert.equal((await replay(other, handle.history())).outcome, 'nondeterminism');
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

  test('a heartbeat with a value that a Server would not get fails the activity for good', async () => {
    for (const local of [false, true]) {
      let ran = 0;
      const env = new WorkflowTestEnvironment().mockActivity('import', async (ctx) => {
        ran += 1;
        await ctx.heartbeat({ details: { at: new Date(0) } });
      });
      const load = defineActivity<[], void>('import');
      const flow = defineWorkflow('imports', (ctx) => (local ? ctx.localActivity(load) : ctx.activity(load)).catch((error: unknown) => (error as { failureType?: string }).failureType));
      assert.equal(await (await env.start(flow)).result(), 'ActivityCodecError');
      assert.equal(ran, 1);
    }
  });
});

describe('cancellation and timeouts', () => {
  const kinds = (events: ReadonlyArray<{ event_type: string }>): string[] => events.map((event) => event.event_type);

  test('an activity that only ends when it is aborted times out', async () => {
    const hangs = defineActivity<[], string>('hangs', { startToCloseTimeout: 1, retryPolicy: { maxAttempts: 1 } });
    const env = new WorkflowTestEnvironment().mockActivity(hangs, (ctx) => new Promise((_resolve, reject) => {
      ctx.signal.addEventListener('abort', () => {
        reject(ctx.signal.reason as Error);
      });
    }));
    const flow = defineWorkflow('hangs', async (ctx) => ctx.activity(hangs).catch((error: unknown) => (error as { timeoutKind?: string }).timeoutKind));
    assert.equal(await (await env.start(flow)).result(), 'start_to_close');
  });

  test('sleep() goes past the timeout of a function that hangs, without waiting for it', async () => {
    const hangs = defineActivity<[], string>('hangs', { startToCloseTimeout: 3600, retryPolicy: { maxAttempts: 1 } });
    const env = new WorkflowTestEnvironment().mockActivity(hangs, () => new Promise<never>(() => undefined));
    const handle = await env.start(defineWorkflow('hangs', async (ctx) => ctx.activity(hangs)));
    await env.sleep(3601);
    await assert.rejects(handle.result(), WorkflowFailedError);
  });

  test('a signal during a cancellation that waits for a child', async () => {
    const stop = defineSignal<[]>('stop');
    const child = defineWorkflow('child', async (ctx) => {
      try {
        await ctx.sleep(600);
      } finally {
        await ctx.cancellationShield(async () => {
          await ctx.sleep(5);
        });
      }
    });
    const parent = defineWorkflow('parent', async (ctx) => {
      ctx.setSignalHandler(stop, () => undefined);
      await ctx.child(child, { cancellationPolicy: 'wait_cancellation_completed' });
    }, { signals: [stop] });
    const env = new WorkflowTestEnvironment({ workflows: [child] });
    const handle = await env.start(parent);
    await handle.cancel('enough');
    await handle.signal(stop);
    await assert.rejects(handle.result(), /cancel/i);
  });

  test('an activity with the policy `abandon` runs to its end after the cancelled run has closed', async () => {
    let release: () => void = () => undefined;
    let stopped = false;
    const env = new WorkflowTestEnvironment({
      activities: [
        implementActivity(defineActivity<[], string>('kept'), (ctx) => new Promise<string>((resolve) => {
          release = () => {
            stopped = ctx.signal.aborted;
            resolve('done');
          };
        })),
      ],
    });
    const kept = defineActivity<[], string>('kept', { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 60 });
    const handle = await env.start(defineWorkflow('test.kept', async (ctx) => ctx.activity(kept)));
    await handle.cancel('stop');
    await assert.rejects(handle.result(), { name: 'WorkflowClosedError' });
    release();
    await env.sleep(1);
    assert.equal(stopped, false);
    assert.deepEqual((await handle.history()).slice(-2).map((event) => event.event_type), ['WorkflowCancelled', 'ActivityCompleted']);
  });

  test('a cancelled service operation ends as cancelled, and its mock comes too late', async () => {
    const charge = defineServiceOperation<[], string>('billing', 'invoices', 'charge');
    let finish: (value: string) => void = () => undefined;
    const env = new WorkflowTestEnvironment().mockServiceOperation(charge, () => new Promise((resolve) => {
      finish = resolve;
    }));
    const handle = await env.start(defineWorkflow('pays', async (ctx) => ctx.serviceOperation(charge)));
    await handle.cancel();
    finish('paid');
    await assert.rejects(handle.result(), /cancel/i);
    assert.deepEqual(kinds(handle.history()).filter((kind) => kind.startsWith('ServiceCall')), ['ServiceCallStarted', 'ServiceCallCancelled']);
  });

  test('the schedule-to-close timeout covers all attempts of a local activity', async () => {
    const flaky = defineActivity<[], string>('flaky', { scheduleToCloseTimeout: 10, retryPolicy: { maxAttempts: 5, backoffSeconds: [4] } });
    let attempts = 0;
    const env = new WorkflowTestEnvironment().mockActivity(flaky, () => {
      attempts++;
      throw new Error('busy');
    }, { takesSeconds: 3 });
    const start = env.now().getTime();
    const flow = defineWorkflow('local', async (ctx) => ctx.localActivity(flaky).catch((error: unknown) => (error as { timeoutKind?: string }).timeoutKind));
    assert.equal(await (await env.start(flow)).result(), 'schedule_to_close');
    assert.deepEqual([attempts, env.now().getTime() - start], [2, 10_000]);
  });

  test('a condition that wins a race is recorded as its winner, once', async () => {
    const go = defineSignal<[]>('go');
    const flow = defineWorkflow('races', async (ctx) => {
      let on = false;
      ctx.setSignalHandler(go, () => {
        on = true;
      });
      const { key, value } = await ctx.race({ met: ctx.condition('on', () => on, { timeout: 5 }), late: ctx.sleep(20) });
      await ctx.sleep(30);
      return { key, value };
    }, { signals: [go] });
    for (const signalled of [true, false]) {
      const handle = await new WorkflowTestEnvironment().start(flow);
      if (signalled) {
        await handle.signal(go);
      }
      assert.deepEqual(await handle.result(), { key: 'met', value: signalled });
      const events = kinds(handle.history());
      const won = events.indexOf('SelectionResolved');
      assert.equal(events[won - 1], signalled ? 'ConditionWaitSatisfied' : 'TimerFired');
      assert.equal(events.filter((event) => event === 'SelectionResolved').length, 1);
    }
  });
});

test('signals that arrive while the workflow ends are applied first', async () => {
  const env = new WorkflowTestEnvironment().mockActivity(greet, async () => sent);
  const paid = defineSignal<[]>('paid');
  let finish = (_greeting: string): void => undefined;
  const sent = new Promise<string>((resolve) => {
    finish = resolve;
  });
  const handle = await env.start(
    defineWorkflow(
      'ends',
      async (ctx) => {
        let payments = 0;
        ctx.setSignalHandler(paid, () => {
          payments++;
        });
        void ctx.condition('never', () => payments >= 100);
        await ctx.activity(greet, 'ada');
        return 'done';
      },
      { signals: [paid] },
    ),
  );
  const signals = [handle.signal(paid), handle.signal(paid), handle.signal(paid)];
  finish('x');
  await Promise.all(signals);
  assert.equal(await handle.result(), 'done');
  const types = (await handle.history()).map((event) => event.event_type);
  assert.equal(types.filter((type) => type === 'SignalApplied').length, 3);
  assert.equal(types.at(-1), 'WorkflowCompleted');
});

describe('mistakes show up in the test', () => {
  // https://github.com/durable-workflow/.github/issues/959
  describe('a missing await', () => {
    const greets = async (run: (ctx: WorkflowContext) => unknown): Promise<{ result: unknown; ran: number; types: string[] }> => {
      let ran = 0;
      const env = new WorkflowTestEnvironment().mockActivity(greet, () => String(++ran));
      const handle = await env.start(defineWorkflow('greets', async (ctx) => run(ctx)));
      return { result: await handle.result(), ran, types: (await handle.history()).map((event) => event.event_type) };
    };

    for (const [what, run, label] of [
      ['on the only step', (ctx) => void ctx.activity(greet, 'ada'), 'activity greet'],
      ['on the last step', async (ctx) => (await ctx.activity(greet, 'ada'), ctx.activity(greet, 'bob'), 'done'), 'activity greet'],
      ['on a timer', (ctx) => void ctx.sleep(3), 'a 3-second timer'],
      ['on a group', (ctx) => void ctx.all([ctx.activity(greet, 'ada'), ctx.activity(greet, 'bob')]), 'activity greet'],
      ['in a scope', (ctx) => ctx.cancellationShield(async () => void ctx.activity(greet, 'ada')), 'activity greet'],
    ] as Array<[string, (ctx: WorkflowContext) => unknown, string]>) {
      test(`${what} is an error that names the line`, async () => {
        await assert.rejects(greets(run), (error: Error) => {
          assert.match(error.message, new RegExp(`^the workflow ended without awaiting ${label}, so it would never run \\(called at .*environment\\.test\\.ts:\\d+:\\d+\\)+\\. Add the missing`));
          return true;
        });
      });
    }

    test('is no error for a wait, or once the promise was used', async () => {
      const { result, types } = await greets((ctx) => {
        void ctx.condition('never', () => false);
        void ctx.activity(greet, 'ada').catch(() => {});
        return 'done';
      });
      assert.equal(result, 'done');
      assert.deepEqual(types.slice(-2), ['ActivityCancelled', 'WorkflowCompleted']);
    });
  });

  test('an activity that runs when its workflow ends is cancelled', async () => {
    const env = new WorkflowTestEnvironment().mockActivity(greet, (ctx, name) => (name === 'slow' ? new Promise((_, reject) => ctx.signal.addEventListener('abort', () => reject(ctx.signal.reason))) : name));
    const handle = await env.start(defineWorkflow('leaves', async (ctx) => {
      void ctx.activity(greet, 'slow');
      return ctx.activity(greet, 'ada');
    }));
    assert.equal(await handle.result(), 'ada');
    const types = (await handle.history()).map((event) => event.event_type);
    assert.deepEqual(types.slice(-3), ['ActivityCompleted', 'ActivityCancelled', 'WorkflowCompleted']);
  });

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
    const waits = await env.start(defineWorkflow('waits', async () => new Promise<void>((resolve) => setTimeout(resolve, 500))));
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
