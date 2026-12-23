// A command holds the values that it was given, also if the workflow changes
// the objects before the task ends. A changed side effect would otherwise be
// recorded with the change, and get it again on every cold replay.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { avroDouble, defineActivity, defineSignal, defineWorkflow, encodeValue, fromEnvelope, type HistoryEvent, replay, type ReplayOptions, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { EVERY_CAPABILITY } from '../../src/workflow/engine.ts';
import { snapshot } from '../../src/workflow/snapshot.ts';
import { options } from './support.ts';

interface Box {
  n: number;
}

const act = defineActivity<[Box], number>('snap.act');
const paid = defineSignal<[Box]>('snap.paid');

describe('a value that the workflow changes after the call', () => {
  const commands = async (body: (ctx: WorkflowContext) => Promise<unknown>): Promise<Record<string, unknown>[]> => {
    const run = new WorkflowRun(defineWorkflow('snap', body), options({ capabilities: EVERY_CAPABILITY }));
    const { steps } = await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }] as unknown as HistoryEvent[]);
    run.dispose();
    return steps.flatMap((entry) => (entry.kind === 'command' ? [entry.command] : []));
  };

  test('is recorded as the side effect returned it', async () => {
    const sent = await commands(async (ctx) => {
      const box = await ctx.sideEffect(() => ({ n: 1, inner: [{ n: 1 }] }));
      box.n++;
      (box.inner[0] as Box).n++;
      await ctx.sleep(1);
      return box;
    });
    assert.deepEqual(sent.map(({ type, result }) => [type, result]), [['record_side_effect', { n: 1, inner: [{ n: 1 }] }], ['start_timer', undefined]]);
  });

  test('is sent as each kind of step got it', async () => {
    const calls: [string, string, (ctx: WorkflowContext, box: Box) => unknown][] = [
      ['schedule_activity', 'arguments', (ctx, box) => ctx.activity(act, box)],
      ['start_child_workflow', 'arguments', (ctx, box) => ctx.child('kid', { args: [box] })],
      ['signal_external_workflow', 'arguments', (ctx, box) => ctx.signalExternalWorkflow('other', paid, box)],
      ['upsert_memo', 'entries', (ctx, box) => ctx.upsertMemo({ box })],
    ];
    for (const [type, field, call] of calls) {
      const sent = await commands(async (ctx) => {
        const box = { n: 1 };
        const step = call(ctx, box);
        box.n = 2;
        await step;
        await ctx.sleep(1);
      });
      assert.deepEqual(sent.find((command) => command['type'] === type)?.[field], type === 'upsert_memo' ? { box: { n: 1 } } : [{ n: 1 }], type);
    }
  });
});

test('a workflow that changes its input and what it receives leaves the history and the input of the caller alone', async () => {
  const change = defineWorkflow('snap', async (ctx, box: Box) => {
    box.n++;
    const got = (await ctx.activity(act, box)) as unknown as Box;
    got.n++;
    return [box.n, got.n];
  });
  const input = [{ n: 1 }] as const;
  const events = [
    { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
    { sequence: 2, event_type: 'ActivityScheduled', payload: { sequence: 1, activity_type: 'snap.act', activity_execution_id: 'a' } },
    { sequence: 3, event_type: 'ActivityCompleted', payload: { sequence: 1, activity_execution_id: 'a', result: { n: 10 } } },
  ] as unknown as HistoryEvent[];
  for (const round of [1, 2]) {
    const result = await replay(change, events, { input });
    assert.deepEqual(result.outcome === 'completed' && result.result, [2, 11], `round ${round}`);
  }
});

describe('runs of 0.5.8, whose history holds the values as they were at the end of the task', () => {
  const old = JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'changed-values', 'sdk-0.5.8.json'), 'utf8')) as Record<'argument' | 'sideEffect', HistoryEvent[]>;
  const work = defineActivity<[{ v: number }], number>('u.act');
  const other = defineActivity('u.other');
  const run = async (body: (ctx: WorkflowContext) => Promise<unknown>, history: HistoryEvent[], extra: ReplayOptions = {}): Promise<unknown> => {
    const result = await replay(defineWorkflow('u', body), history, extra);
    return result.outcome === 'nondeterminism' ? result.nondeterminism.message : result.outcome;
  };

  const argument = async (ctx: WorkflowContext): Promise<void> => {
    const value = { v: 1 };
    const started = ctx.activity(work, value);
    value.v = 2;
    await started;
    await ctx.sleep(6);
  };
  const count = async (ctx: WorkflowContext, change: boolean): Promise<void> => {
    const state = await ctx.sideEffect(() => ({ n: 1 }));
    if (change) {
      state.n++;
    }
    await (state.n === 2 ? ctx.activity(work, { v: 7 }) : ctx.activity(other));
    await ctx.sleep(6);
  };

  test('a changed argument is reported by replay() and accepted by name', async () => {
    assert.match(String(await run(argument, old.argument)), /differ from the recorded ones/);
    assert.equal(await run(argument, old.argument, { acceptChangedArguments: ['u.act'] }), 'open');
  });

  test('a worker goes on with a changed argument unless it is told to block', async () => {
    const replayed = new WorkflowRun(defineWorkflow('u', argument), options({ capabilities: EVERY_CAPABILITY, decodePayload: (payload) => fromEnvelope(payload) }));
    const { outcome } = await replayed.activate(old.argument);
    replayed.dispose();
    assert.equal(outcome, 'open');
  });

  test('a result that the workflow still changes in its last task replays as it was recorded', async () => {
    const body = async (ctx: WorkflowContext): Promise<unknown> => {
      const state = { done: 0, closed: false };
      const job = ctx.activity(work, { v: 1 });
      void job.then(async () => {
        for (let turn = 0; turn < 4; turn++) {
          await null;
        }
        state.closed = true;
      });
      state.done = await job;
      return state;
    };
    const events = [
      { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, event_type: 'ActivityScheduled', payload: { sequence: 1, activity_type: 'u.act', activity_execution_id: 'a' } },
      { sequence: 3, event_type: 'ActivityCompleted', payload: { sequence: 1, activity_execution_id: 'a', result: 7 } },
      { sequence: 4, event_type: 'WorkflowCompleted', payload: { output: { done: 7, closed: true } } },
    ] as unknown as HistoryEvent[];
    assert.equal(await run(body, events), 'completed');
  });

  test('a changed side effect gets the change twice, and ctx.patched() keeps it out of the old run', async () => {
    assert.match(String(await run((ctx) => count(ctx, true), old.sideEffect)), /scheduled activity u\.other, where history records activity u\.act/);
    assert.equal(await run(async (ctx) => count(ctx, await ctx.patched('count-once')), old.sideEffect), 'open');
  });
});

describe('snapshot()', () => {
  test("leaves what the codec refuses, so that it says why", async () => {
    class Rows extends Array<number> {}
    const rows = Rows.from([1, 2]);
    const unreadable = new Proxy(new Map([['a', 1]]), {});
    for (const [value, why] of [[rows, /a Rows instance is not a payload value/], [unreadable, /could not be read/]] as const) {
      assert.equal(snapshot(value as object), value);
      assert.throws(() => encodeValue(snapshot(value as object)), why);
      // The run ends, and the worker reports the codec's error.
      const result = await replay(defineWorkflow('odd', async () => value), [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }] as unknown as HistoryEvent[]);
      assert.equal(result.outcome === 'completed' && result.result, value);
    }
  });

  test('copies what the codec takes, and the copy encodes to the same bytes', () => {
    const bytes = Uint8Array.of(1, 2);
    const value = { b: [1, null, [avroDouble(7)]], bytes, buffer: Buffer.from('x'), map: new Map([['k', { n: 1n }]]), bare: Object.assign(Object.create(null) as object, { x: '' }), ['__proto__']: 1 };
    const copy = snapshot(value);
    assert.deepEqual(encodeValue(copy), encodeValue(value));
    bytes[0] = 9;
    (value.b[2] as unknown[]).push(1);
    (value.map.get('k') as { n: bigint }).n = 2n;
    assert.deepEqual([copy.bytes[0], (copy.b[2] as unknown[]).length, copy.map.get('k')], [1, 1, { n: 1n }]);
  });

  test('leaves the refusal of every other value to the codec', () => {
    const cycle: unknown[] = [];
    cycle.push(cycle, cycle);
    let deep: unknown = 1;
    for (let level = 0; level < 100_000; level++) {
      deep = [deep];
    }
    const accessor = Object.defineProperty({}, 'x', { enumerable: true, get: () => assert.fail('read a getter') });
    for (const value of [cycle, deep, accessor, [1, , 2], new Date(0), { a: undefined }, { [Symbol('s')]: 1 }, () => 1, Object.assign([1], { extra: 1 }), new Map([[1, 2]]), new (class Box {})()]) {
      const refusal = (subject: unknown): string => {
        try {
          encodeValue(subject);
        } catch (error) {
          return String(error);
        }
        return assert.fail('was encoded');
      };
      assert.equal(refusal(snapshot(value)), refusal(value));
    }
  });
});
