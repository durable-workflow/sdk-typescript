// A condition that stays open next to other steps while signals arrive
// (sdk-typescript#175). With each signal the Server closes only the latest
// open condition wait, and it holds the workflow's end back while signals wait
// to be applied. The recorded histories are runs that SDK 0.5.7 left stuck.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  defineActivity,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  type WorkflowContext,
  type WorkflowDefinition,
  WorkflowRun,
} from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const go = defineSignal<[]>('go');
const note = defineActivity<[number], unknown>('c.note');

/** A workflow whose signal handler counts; `body` reads the count with `n()`. */
function counting(body: (ctx: WorkflowContext, n: () => number) => Promise<unknown>, name = 'test.open-conditions'): Definition {
  return defineWorkflow(
    name,
    async (ctx) => {
      let count = 0;
      ctx.setSignalHandler(go, () => {
        count += 1;
      });
      return await body(ctx, () => count);
    },
    { signals: [go] },
  ) as Definition;
}

/** Each command with its sequence, and the condition's key. */
function sent(result: ActivationResult | undefined): string[] {
  return (result?.steps ?? []).flatMap((step) => (step.kind === 'command' ? [`${step.command.type} ${String(step.command['condition_key'] ?? step.sequence ?? '')}`.trim()] : []));
}

/** Replays every prefix of the history; none may differ from the workflow. */
async function replayable(definition: Definition, events: readonly HistoryEvent[], extra: Parameters<typeof options>[0] = {}): Promise<ActivationResult> {
  let last: ActivationResult | undefined;
  for (let end = events.findIndex((event) => event.event_type === 'WorkflowStarted') + 1; end <= events.length; end++) {
    const run = new WorkflowRun(definition, options({ routes: stubRoutes(), ...extra }));
    try {
      last = await run.activate(events.slice(0, end));
    } finally {
      run.dispose();
    }
    assert.ok(last.outcome === 'open' || last.outcome === 'completed', `after event ${end}: ${JSON.stringify(last)}`);
  }
  return last as ActivationResult;
}

const signal = (h: History) => h.signal('go');

/** The activity ends while the task of a signal runs, so history has the end first. */
const signalDuring = (sequence: number) => (h: History) => {
  h.meanwhile = (server) => server.complete(sequence, 'done');
  return h.signal('go');
};

for (const mode of ['warm', 'cold'] as const) {
  describe(`open conditions next to other steps (${mode})`, () => {
    test('of two false conditions only the one that the Server closed opens again', async () => {
      const definition = counting(async (ctx, n) => {
        const many = ctx.condition('many', () => n() >= 4);
        const some = ctx.condition('some', () => n() >= 2);
        await some;
        await many;
        return n();
      });
      const { results, history } = await drive(definition, [signal, signal, signal, signal], options(), mode);
      assert.deepEqual(results.map(sent), [
        ['open_condition_wait many', 'open_condition_wait some'],
        ['open_condition_wait some'],
        [],
        ['open_condition_wait many'],
        ['complete_workflow'],
      ]);
      await replayable(definition, history.events);
    });

    test('a condition that lost its race is still open on the Server', async () => {
      const definition = counting(async (ctx, n) => {
        const many = ctx.condition('many', () => n() >= 2);
        const race = await ctx.race({ kid: ctx.child('kid'), lost: ctx.condition('lost', () => n() >= 9) });
        await many;
        return race.key;
      });
      const { results, history } = await drive(definition, [(h) => h.childCompleted(2, 1).resolve(2), signal, signal], options(), mode);
      assert.deepEqual(results.map(sent), [
        ['open_condition_wait many', 'start_child_workflow 2', 'open_condition_wait lost'],
        [],
        [],
        ['complete_workflow'],
      ]);
      await replayable(definition, history.events);
    });

    test('the conditions of ctx.all() open again together', async () => {
      const definition = counting(async (ctx, n) => {
        const many = ctx.condition('many', () => n() >= 3);
        await ctx.all([ctx.condition('a', () => n() >= 2), ctx.condition('b', () => n() >= 2)]);
        await many;
        return n();
      });
      const { results, history } = await drive(definition, [signal, signal, signal], options(), mode);
      assert.deepEqual(results.map(sent), [
        ['open_condition_wait many', 'open_condition_wait a', 'open_condition_wait b'],
        ['open_condition_wait a', 'open_condition_wait b'],
        [],
        ['complete_workflow'],
      ]);
      await replayable(definition, history.events);
    });

    test('a condition with a timeout that is not closed keeps its timer', async () => {
      const definition = counting(async (ctx, n) => {
        const early = ctx.condition('early', () => n() >= 9, { timeout: 30 });
        const some = ctx.condition('some', () => n() >= 1);
        await some;
        return await early;
      });
      const { results, history } = await drive(definition, [(h) => h.advance(40).signal('go'), (h) => h.conditionTimeout(1)], options(), mode);
      assert.deepEqual(results.slice(1).map(sent), [[], ['complete_workflow']]);
      assert.equal(results[2]?.outcome === 'completed' ? results[2].result : null, false);
      await replayable(definition, history.events);
    });
  });
}

// A warm run can't take a history in this order: the worker replays such a run from its start.
test('an activity ends while a signal finds the condition false', async () => {
  const definition = counting(async (ctx, n) => {
    const many = ctx.condition('many', () => n() >= 3);
    await ctx.activity(note, 1);
    await ctx.activity(note, 2);
    await many;
    return n();
  });
  const { results, history } = await drive(definition, [signalDuring(2), () => undefined, signalDuring(4), () => undefined, signal], options(), 'cold');
  assert.deepEqual(results.map(sent), [
    ['open_condition_wait many', 'schedule_activity 2'],
    ['open_condition_wait many'],
    ['schedule_activity 4'],
    ['open_condition_wait many'],
    [],
    ['complete_workflow'],
  ]);
  await replayable(definition, history.events);
});

describe('a condition that is open when the workflow ends', () => {
  const definition = counting(async (ctx, n) => {
    void ctx.condition('never', () => n() >= 9);
    return await ctx.activity(note, 1);
  });

  test('does not open again while the Server holds the end back', async () => {
    const { history } = await drive(definition, [], options());
    const first = history.signal('go');
    const second = history.signal('go');
    history.complete(2, 'done');
    // The Server applies the first signal and drops the completion, because another signal waits.
    history.claimed(first).record([]);
    const run = new WorkflowRun(definition, options());
    try {
      assert.deepEqual(sent(await run.activate(history.events, second)), ['complete_workflow']);
    } finally {
      run.dispose();
    }
  });
});

describe('runs that SDK 0.5.7 left stuck', () => {
  const steps = async (ctx: WorkflowContext, count: number) => {
    for (let i = 0; i < count; i++) {
      await ctx.activity(note, 5);
    }
  };
  const workflows: Record<string, Definition> = {
    two: counting(async (ctx, n) => {
      const many = ctx.condition('many', () => n() >= 20);
      const some = ctx.condition('some', () => n() >= 10);
      await steps(ctx, 12);
      await some;
      await many;
      return true;
    }, 'c.two'),
    ends: counting(async (ctx, n) => {
      void ctx.condition('never', () => n() >= 999);
      await steps(ctx, 8);
      return true;
    }, 'c.ends'),
  };
  const recorded = JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'open-conditions', 'sdk-0.5.7.json'), 'utf8')) as { name: string; history: HistoryEvent[] }[];
  for (const { name, history } of recorded) {
    test(`${name} replays from every event to its end`, async () => {
      const result = await replayable(workflows[name] as Definition, history, { decodePayload: (payload) => fromEnvelope(payload) });
      assert.equal(result.outcome === 'completed' ? result.result : null, true);
    });
  }
});

test('an update does not close a condition', async () => {
  const add = defineUpdate<[], number>('add');
  const definition = defineWorkflow(
    'test.update-conditions',
    async (ctx) => {
      let count = 0;
      ctx.setUpdateHandler(add, () => ++count);
      const two = ctx.condition('two', () => count >= 2);
      const one = ctx.condition('one', () => count >= 1);
      await one;
      await two;
      return count;
    },
    { updates: [add] },
  ) as Definition;
  const { results } = await drive(definition, [(h) => h.update('add')], options());
  assert.deepEqual(results.map(sent), [['open_condition_wait two', 'open_condition_wait one'], ['complete_update 3']]);
});
