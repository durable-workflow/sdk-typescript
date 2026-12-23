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

// sdk-typescript#196: a signal ends the wait of a condition in a race. If the
// condition is still false, the worker opens it again. The Server refused the
// remaining time, so the run stood still.
describe('a race with a limited condition, after a signal that leaves it false', () => {
  const approval = (count: number): Definition =>
    counting(async (ctx, n) => {
      const race = await ctx.race({ late: ctx.sleep(60), approved: ctx.condition('approved', () => n() >= count, { timeout: 12 }) });
      return [race.key, race.value];
    });
  const newer = options({ capabilities: { ...options().capabilities, condition_wait_occurrence_deadline: true } });
  /** SDK 0.6.1 and earlier, or a Server without the capability, left the deadline open. */
  const older = options();
  const outcome = (result: ActivationResult | undefined): unknown => (result?.outcome === 'completed' ? result.result : result?.outcome);

  const opened = (result: ActivationResult | undefined): unknown[] =>
    (result?.steps ?? []).flatMap((step) =>
      step.kind === 'command' && step.command.type === 'open_condition_wait'
        ? [[step.command['timeout_seconds'], step.command['deadline_policy'], step.command['condition_wait_timeout_budget_seconds']]]
        : [],
    );

  for (const mode of ['warm', 'cold'] as const) {
    test(`it keeps the end of its first opening (${mode})`, async () => {
      const definition = approval(9);
      const { results, history } = await drive(
        definition,
        [(server) => server.advance(6).signal('go'), (server) => server.advance(4).signal('go'), (server) => server.advance(2).conditionTimeout(4)],
        newer,
        mode,
      );
      assert.deepEqual(results.map(opened), [[[12, 'occurrence', 12]], [[6, 'occurrence', 12]], [[2, 'occurrence', 12]], []]);
      assert.equal(results.at(-1)?.outcome, 'completed');
      assert.deepEqual(outcome(results.at(-1)), ['approved', false]);
      await replayable(definition, history.events);
    });

    test(`a later signal makes it true (${mode})`, async () => {
      const definition = approval(2);
      const { results, history } = await drive(definition, [(server) => server.advance(6).signal('go'), (server) => server.advance(4).signal('go')], newer, mode);
      assert.deepEqual(outcome(results.at(-1)), ['approved', true]);
      await replayable(definition, history.events);
    });

    test(`a run that an older release began goes on, and its limit starts again (${mode})`, async () => {
      const definition = approval(9);
      const before = await drive(definition, [(server) => server.advance(6).signal('go')], older, mode);
      assert.deepEqual(before.results.map(opened), [[[12, undefined, undefined]], [[12, undefined, undefined]]]);
      // The first opening is in history without a fixed end. A release that could fix it doesn't.
      const begun = before.history.events.slice(0, before.history.events.findIndex((event) => event.event_type === 'SignalReceived') + 1);
      const claim = { kind: 'signal' as const, signalId: String(begun.at(-1)?.payload['signal_id']) };
      const run = new WorkflowRun(definition, newer);
      assert.deepEqual(opened(await run.activate(begun, claim)), [[12, undefined, undefined]]);
      run.dispose();
      await replayable(definition, before.history.events);
    });

    test(`the first signal after the original end ends such a run (${mode})`, async () => {
      const definition = approval(9);
      const { results, history } = await drive(definition, [(server) => server.advance(6).signal('go'), (server) => server.advance(7).signal('go')], older, mode);
      assert.deepEqual(outcome(results.at(-1)), ['approved', false]);
      await replayable(definition, history.events);
    });
  }

  test('a limited condition in ctx.all() keeps its end too', async () => {
    const definition = counting(async (ctx, n) => await ctx.all([ctx.activity(note, 1), ctx.condition('approved', () => n() >= 9, { timeout: 12 })]));
    const { results, history } = await drive(definition, [(server) => server.advance(6).signal('go')], newer);
    assert.deepEqual(results.map(opened), [[[12, 'occurrence', 12]], [[6, 'occurrence', 12]]]);
    await replayable(definition, history.events);
  });

  test('a condition on its own is opened as before', async () => {
    const definition = counting(async (ctx, n) => await ctx.condition('approved', () => n() >= 9, { timeout: 12 }));
    const { results } = await drive(definition, [(server) => server.advance(6).signal('go')], newer);
    assert.deepEqual(results.map(opened), [[[12, undefined, undefined]], [[6, undefined, undefined]]]);
  });
});
