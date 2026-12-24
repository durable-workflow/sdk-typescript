// Conditions that stay open next to other steps while signals and updates
// arrive (sdk-typescript#175, #196): each opens once, and ends when the
// workflow finds it true, at its time limit, or with its race.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, defineActivity, defineSignal, defineUpdate, defineWorkflow, type HistoryEvent, type WorkflowContext, type WorkflowDefinition, WorkflowRun } from '../../src/index.ts';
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

/** Each command with its sequence, or the condition's key. */
function sent(result: ActivationResult | undefined): string[] {
  return (result?.steps ?? []).flatMap((step) => (step.kind === 'command' ? [`${step.command.type} ${String(step.command['condition_key'] ?? step.sequence ?? step.command['sequence'] ?? '')}`.trim()] : []));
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
    test('each of two conditions opens once and ends when it is true', async () => {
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
        [],
        ['resolve_condition_wait 2'],
        [],
        ['resolve_condition_wait 1', 'complete_workflow'],
      ]);
      await replayable(definition, history.events);
    });

    test('a condition that lost its race is not evaluated again', async () => {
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
        ['resolve_condition_wait 1', 'complete_workflow'],
      ]);
      await replayable(definition, history.events);
    });

    test('the conditions of ctx.all() end together', async () => {
      const definition = counting(async (ctx, n) => {
        const many = ctx.condition('many', () => n() >= 3);
        await ctx.all([ctx.condition('a', () => n() >= 2), ctx.condition('b', () => n() >= 2)]);
        await many;
        return n();
      });
      const { results, history } = await drive(definition, [signal, signal, signal], options(), mode);
      assert.deepEqual(results.map(sent), [
        ['open_condition_wait many', 'open_condition_wait a', 'open_condition_wait b'],
        [],
        ['resolve_condition_wait 2', 'resolve_condition_wait 3'],
        ['resolve_condition_wait 1', 'complete_workflow'],
      ]);
      await replayable(definition, history.events);
    });

    test('a condition with a time limit keeps it when another one ends', async () => {
      const definition = counting(async (ctx, n) => {
        const early = ctx.condition('early', () => n() >= 9, { timeout: 30 });
        const some = ctx.condition('some', () => n() >= 1);
        await some;
        return await early;
      });
      const { results, history } = await drive(definition, [(h) => h.advance(40).signal('go'), (h) => h.conditionTimeout(1)], options(), mode);
      assert.deepEqual(results.slice(1).map(sent), [['resolve_condition_wait 2'], ['complete_workflow']]);
      assert.equal(results[2]?.outcome === 'completed' ? results[2].result : null, false);
      await replayable(definition, history.events);
    });
  });
}

test('an activity ends while a signal finds the condition false', async () => {
  const definition = counting(async (ctx, n) => {
    const many = ctx.condition('many', () => n() >= 3);
    await ctx.activity(note, 1);
    await ctx.activity(note, 2);
    await many;
    return n();
  });
  const { results, history } = await drive(definition, [signalDuring(2), () => undefined, signalDuring(3), () => undefined, signal], options());
  assert.deepEqual(results.map(sent), [
    ['open_condition_wait many', 'schedule_activity 2'],
    [],
    ['schedule_activity 3'],
    [],
    [],
    ['resolve_condition_wait 1', 'complete_workflow'],
  ]);
  await replayable(definition, history.events);
});

test('a signal that arrives while the workflow ends gets a task before the end', async () => {
  const definition = counting(async (ctx, n) => {
    void ctx.condition('never', () => n() >= 9);
    await ctx.activity(note, 1);
    return n();
  });
  const { history } = await drive(definition, [], options());
  history.complete(2, 'done');
  const run = new WorkflowRun(definition, options());
  assert.deepEqual(sent(await run.activate(history.events, history.handOut())), ['complete_workflow']);
  run.dispose();
  // The Server drops the completion, because a signal waits.
  history.signal('go');
  history.record([]);
  history.handOut();
  const last = await replayable(definition, history.events);
  assert.equal(last.outcome === 'completed' ? last.result : last.outcome, 1);
});

test('an update that makes a condition true is answered first', async () => {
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
  assert.deepEqual(results.map(sent), [['open_condition_wait two', 'open_condition_wait one'], ['complete_update', 'resolve_condition_wait 2']]);
});

describe('a condition with a time limit that a signal leaves false', () => {
  const places: Record<string, (ctx: WorkflowContext, approved: () => boolean) => PromiseLike<unknown>> = {
    'on its own': (ctx, approved) => ctx.condition('approved', approved, { timeout: 12 }),
    'in a race': async (ctx, approved) => (await ctx.race({ approved: ctx.condition('approved', approved, { timeout: 12 }), late: ctx.sleep(60) })).value,
    'in ctx.all()': async (ctx, approved) => (await ctx.all([ctx.condition('approved', approved, { timeout: 12 }), ctx.sleep(5)]))[0],
  };
  const outcome = (result: ActivationResult | undefined): unknown => (result?.outcome === 'completed' ? result.result : result?.outcome);

  for (const [place, wait] of Object.entries(places)) {
    for (const mode of ['warm', 'cold'] as const) {
      const begin = [(server: History) => (place === 'in ctx.all()' ? server.advance(5).fire(2) : server.advance(5)), (server: History) => server.advance(1).signal('go')];

      test(`${place}: it keeps its end (${mode})`, async () => {
        const definition = counting(async (ctx, n) => await wait(ctx, () => n() >= 9));
        const { results, history } = await drive(definition, [...begin, (server) => server.advance(4).signal('go'), (server) => server.advance(2).conditionTimeout(1)], options(), mode);
        assert.deepEqual(results.slice(1, -1).map(sent), [[], [], []]);
        assert.equal(outcome(results.at(-1)), false);
        await replayable(definition, history.events);
      });

      test(`${place}: a later signal makes it true (${mode})`, async () => {
        const definition = counting(async (ctx, n) => await wait(ctx, () => n() >= 2));
        const { results, history } = await drive(definition, [...begin, (server) => server.advance(4).signal('go')], options(), mode);
        assert.deepEqual(results.slice(1).map(sent), [[], [], ['resolve_condition_wait 1', 'complete_workflow']]);
        assert.equal(outcome(results.at(-1)), true);
        await replayable(definition, history.events);
      });
    }
  }
});
