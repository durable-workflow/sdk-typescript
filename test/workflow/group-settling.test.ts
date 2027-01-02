// A condition that already holds as a member: a group waits for the rest of
// its members wherever that condition stands, live and on replay, a race is
// won by it before another member starts, and in a cancelled scope it settles
// at once and sends nothing.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineWorkflow, type HistoryEvent, replay, type ScopeContext, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { drive, type History } from './support.ts';

const step = defineActivity<[], string>('test.step');
const poke = defineSignal<[]>('test.poke');
const child = defineWorkflow('test.child', async () => 'child');

type Members = (ctx: WorkflowContext, pokes: () => number) => unknown[];

function workflow(run: (ctx: WorkflowContext, pokes: () => number) => Promise<unknown>) {
  return defineWorkflow(
    'test.held',
    async (ctx) => {
      let count = 0;
      ctx.setSignalHandler(poke, () => {
        count++;
      });
      return run(ctx, () => count);
    },
    { signals: [poke] },
  ) as WorkflowDefinition<readonly unknown[], unknown>;
}

const holds = (ctx: WorkflowContext, key = 'held') => ctx.condition(key, () => true);

/** Two members of each kind, the script that settles them one at a time, given their sequences, and their values. */
const kinds: Record<string, { members: Members; script: ReadonlyArray<(history: History, first: number, second: number) => unknown>; values: unknown[] }> = {
  condition: {
    members: (ctx, pokes) => [ctx.condition('one', () => pokes() >= 1), ctx.condition('two', () => pokes() >= 2)],
    script: [(h) => h.signal('test.poke'), (h) => h.signal('test.poke')],
    values: [true, true],
  },
  timer: { members: (ctx) => [ctx.sleep(5), ctx.sleep(9)], script: [(h, first) => h.fire(first), (h, _, second) => h.fire(second)], values: [undefined, undefined] },
  activity: { members: (ctx) => [ctx.activity(step), ctx.activity(step)], script: [(h, first) => h.complete(first, 'A'), (h, _, second) => h.complete(second, 'B')], values: ['A', 'B'] },
  child: { members: (ctx) => [ctx.child(child), ctx.child(child)], script: [(h, first) => h.childCompleted(first, 'A'), (h, _, second) => h.childCompleted(second, 'B')], values: ['A', 'B'] },
  branch: {
    members: () => [(m: { activity(a: typeof step): unknown }) => m.activity(step), (m: { sleep(s: number): unknown }) => m.sleep(5)],
    script: [(h, first) => h.complete(first, 'A'), (h, _, second) => h.fire(second)],
    values: ['A', undefined],
  },
};

function sent(result: ActivationResult): unknown[] {
  return result.steps.map((step) => (step.kind === 'command' ? step.command.type : step.route));
}

function outcome(result: ActivationResult | undefined): string {
  return result?.outcome ?? 'none';
}

/** What the workflow returned; timers' `undefined` is reported as `'fired'`, which a payload can carry. */
const report = (values: readonly unknown[]) => values.map((value) => (value === undefined ? 'fired' : value));

async function replaysTheSame(definition: WorkflowDefinition<readonly unknown[], unknown>, history: History): Promise<void> {
  const replayed = await replay(definition, history.events);
  assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
  assert.deepEqual(replayed.steps, []);
}

for (const combinator of ['all', 'allSettled'] as const) {
  describe(`ctx.${combinator}() with a condition that already holds`, () => {
    for (const [kind, { members, script, values }] of Object.entries(kinds)) {
      for (const position of [0, 1, 2]) {
        test(`at ${position} beside two ${kind} members waits for both`, async () => {
          const definition = workflow(async (ctx, pokes) => {
            const list = members(ctx, pokes);
            list.splice(position, 0, holds(ctx));
            if (combinator === 'all') {
              return report((await ctx.all(list as never[])) as unknown[]);
            }
            const settled = (await ctx.allSettled(list as never[])) as Array<{ status: string; value?: unknown }>;
            assert.ok(settled.every((entry) => entry.status === 'fulfilled'));
            return report(settled.map((entry) => entry.value));
          });
          const expected = [...values];
          expected.splice(position, 0, true);
          for (const mode of ['warm', 'cold'] as const) {
            const [first, second] = [position === 0 ? 2 : 1, position === 2 ? 2 : 3];
            const { results, history } = await drive(definition, script.map((entry) => (h: History) => entry(h, first, second)), undefined, mode);
            assert.deepEqual(results.map(outcome), ['open', 'open', 'completed'], mode);
            const last = results[2] as ActivationResult;
            assert.deepEqual(last.outcome === 'completed' ? last.result : null, report(expected));
            await replaysTheSame(definition, history);
          }
        });
      }
    }

    test('returns one value per member when every member already holds, in one task', async () => {
      for (const keys of [['same', 'same', 'same'], ['a', 'b', 'c']]) {
        const definition = workflow(async (ctx) => ((await ctx[combinator](keys.map((key) => holds(ctx, key)))) as unknown[]).length);
        const { results, history } = await drive(definition, []);
        const last = results[0] as ActivationResult;
        assert.equal(last.outcome === 'completed' ? last.result : last.outcome, 3);
        assert.deepEqual(sent(last), ['open_condition_wait', 'open_condition_wait', 'open_condition_wait', 'resolve_condition_wait', 'resolve_condition_wait', 'resolve_condition_wait', 'complete_workflow']);
        await replaysTheSame(definition, history);
      }
    });

    test('two conditions that hold ahead of one that waits', async () => {
      const definition = workflow(async (ctx, pokes) => ((await ctx[combinator]([holds(ctx), holds(ctx), ctx.condition('held', () => pokes() > 0)])) as unknown[]).length);
      const { results, history } = await drive(definition, [(h) => h.signal('test.poke')]);
      assert.deepEqual(results.map(outcome), ['open', 'completed']);
      await replaysTheSame(definition, history);
    });

    test('in a loop, each round waits', async () => {
      const definition = workflow(async (ctx) => {
        const lengths: number[] = [];
        for (let round = 0; round < 3; round++) {
          lengths.push(((await ctx[combinator]([holds(ctx), ctx.sleep(5)])) as unknown[]).length);
        }
        return lengths;
      });
      const { results, history } = await drive(definition, [(h) => h.fire(2), (h) => h.fire(4), (h) => h.fire(6)]);
      assert.deepEqual(results.map(outcome), ['open', 'open', 'open', 'completed']);
      const last = results[3] as ActivationResult;
      assert.deepEqual(last.outcome === 'completed' ? last.result : null, [2, 2, 2]);
      await replaysTheSame(definition, history);
    });
  });
}

describe('failures beside a condition that already holds', () => {
  test('ctx.all() rejects at the first failure', async () => {
    const definition = workflow(async (ctx) => ctx.all([holds(ctx), ctx.activity(step), ctx.sleep(60)]).then(() => 'finished', (error: unknown) => (error as Error).message));
    const { results } = await drive(definition, [(h) => h.fail(2, 'broke')]);
    assert.deepEqual(results.map(outcome), ['open', 'completed']);
    const last = results[1] as ActivationResult;
    assert.match(String(last.outcome === 'completed' ? last.result : ''), /broke/);
  });

  test('ctx.allSettled() reports it and waits for the rest', async () => {
    const definition = workflow(async (ctx) => (await ctx.allSettled([holds(ctx), ctx.activity(step), ctx.sleep(60)])).map((entry) => entry.status));
    const { results } = await drive(definition, [(h) => h.fail(2, 'broke'), (h) => h.fire(3)]);
    assert.deepEqual(results.map(outcome), ['open', 'open', 'completed']);
    const last = results[2] as ActivationResult;
    assert.deepEqual(last.outcome === 'completed' ? last.result : null, ['fulfilled', 'rejected', 'fulfilled']);
  });
});

describe('selections with a condition that already holds', () => {
  for (const combinator of ['race', 'any'] as const) {
    for (const first of [true, false]) {
      test(`ctx.${combinator}() is won by it as the ${first ? 'first' : 'second'} member, and nothing else starts`, async () => {
        const definition = workflow(async (ctx) => {
          const held = holds(ctx);
          const timer = ctx.sleep(60);
          const members: Array<readonly [string, typeof held | typeof timer]> = first ? [['held', held], ['timer', timer]] : [['timer', timer], ['held', held]];
          const won = await ctx[combinator](members);
          return { key: won.key, value: won.value };
        });
        const { results, history } = await drive(definition, []);
        const last = results[0] as ActivationResult;
        assert.deepEqual(last.outcome === 'completed' ? last.result : last.outcome, { key: 'held', value: true });
        assert.deepEqual(sent(last), ['open_condition_wait', 'resolve_condition_wait', 'complete_workflow']);
        await replaysTheSame(definition, history);
      });
    }
  }

  test('a group that holds one is refused as a member, wherever it stands', async () => {
    for (const first of [true, false]) {
      const definition = workflow(async (ctx) => {
        const inner = first ? [holds(ctx), ctx.child(child)] : [ctx.child(child), holds(ctx)];
        return (await ctx.race({ group: ctx.all(inner), timer: ctx.sleep(60) })).key;
      });
      const { results } = await drive(definition, []);
      const last = results[0] as ActivationResult;
      assert.equal(last.outcome === 'refused' ? last.refusal.kind : last.outcome, 'unsupported_group_member');
      assert.match(last.outcome === 'refused' ? last.refusal.message : '', /is a group of condition held/);
    }
  });
});

describe('cancelling a group with a condition that already holds', () => {
  for (const position of [0, 1, 2]) {
    test(`at ${position}, a scope's cancellation covers the whole group`, async () => {
      const definition = workflow(async (ctx) => {
        const inScope = await ctx.cancellationScope(async (scope) => {
          ctx.setSignalHandler(poke, () => scope.cancel('stop'));
          const members: unknown[] = [scope.sleep(60), scope.activity(step)];
          members.splice(position, 0, scope.condition('held', () => true));
          return scope.all(members as never[]).then(() => 'finished', (error: unknown) => (error instanceof CancelledError ? 'cancelled' : String(error)));
        });
        return { inScope, cleanup: await ctx.activity(step) };
      });
      const { results, history } = await drive(definition, [(h) => h.signal('test.poke'), () => undefined, (h) => h.complete(6, 'cleaned')]);
      assert.deepEqual(results[2]?.steps[0], { kind: 'route', route: 'cancellation-scopes/deliver', scope_id: 'scope-1', sequence: 2, call_kind: 'parallel', sequence_span: 3 });
      const last = results[3] as ActivationResult;
      assert.deepEqual(last.outcome === 'completed' ? last.result : null, { inScope: 'cancelled', cleanup: 'cleaned' });
      await replaysTheSame(definition, history);
    });
  }
});

describe('a group or selection in a scope that was already cancelled', () => {
  const inCancelledScope = (body: (scope: ScopeContext) => PromiseLike<unknown>) =>
    workflow(async (ctx) => {
      const inScope = await ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(poke, () => scope.cancel('stop'));
        await scope.sleep(60).catch(() => undefined);
        return await Promise.resolve(body(scope)).then(
          (value) => ({ value }),
          (error: unknown) => ({ error: (error as Error).name, errors: error instanceof AggregateError ? error.errors.map((entry: Error) => entry.name) : undefined }),
        );
      });
      return { inScope: JSON.parse(JSON.stringify(inScope)) as unknown, cleanup: await ctx.activity(step) };
    });
  const cancelled = { error: 'CancelledError' };
  const names = (settled: readonly PromiseSettledResult<unknown>[]) => settled.map((entry) => (entry.status === 'fulfilled' ? entry.value : (entry.reason as Error).name));
  const cases: Record<string, [(scope: ScopeContext) => PromiseLike<unknown>, unknown]> = {
    'ctx.all()': [(scope) => scope.all([scope.activity(step), scope.sleep(5)]), cancelled],
    'ctx.all() after a condition that holds': [(scope) => scope.all([scope.condition('held', () => true), scope.activity(step)]), cancelled],
    'ctx.all() of member branches': [(scope) => scope.all([(m) => m.activity(step), (m) => m.sleep(5)]), cancelled],
    'ctx.allSettled()': [
      (scope) => scope.allSettled([scope.activity(step), scope.condition('held', () => true), (m) => m.sleep(5), scope.condition('waits', () => false)]).then(names),
      { value: ['CancelledError', true, 'CancelledError', 'CancelledError'] },
    ],
    'ctx.race()': [(scope) => scope.race({ work: scope.activity(step), timer: scope.sleep(5) }), cancelled],
    'ctx.race() of member branches': [(scope) => scope.race({ work: (m) => m.activity(step), timer: (m) => m.sleep(5) }), cancelled],
    'ctx.race() with a condition that holds first': [(scope) => scope.race({ held: scope.condition('held', () => true), timer: scope.sleep(5) }), cancelled],
    'ctx.race() with a condition that holds last': [(scope) => scope.race({ timer: scope.sleep(5), held: scope.condition('held', () => true) }), cancelled],
    'ctx.any()': [(scope) => scope.any({ work: scope.activity(step), timer: scope.sleep(5) }), { error: 'AggregateError', errors: ['CancelledError', 'CancelledError'] }],
    'ctx.any() with a condition that holds': [(scope) => scope.any({ timer: scope.sleep(5), held: scope.condition('held', () => true) }).then((won) => won.key), { value: 'held' }],
  };
  for (const [name, [body, expected]] of Object.entries(cases)) {
    test(`${name} settles with the cancellation and sends nothing`, async () => {
      const definition = inCancelledScope(body);
      for (const mode of ['warm', 'cold'] as const) {
        const { results, history } = await drive(definition, [(h) => h.signal('test.poke'), () => undefined, (h) => h.complete(4, 'cleaned')], undefined, mode);
        const last = results[3] as ActivationResult;
        assert.deepEqual(last.outcome === 'completed' ? last.result : last, { inScope: expected, cleanup: 'cleaned' });
        assert.deepEqual(results[2]?.steps.map((entry) => (entry.kind === 'command' ? entry.command.type : 'route')), ['route', 'schedule_activity']);
        await replaysTheSame(definition, history);
      }
    });
  }
});

interface Recorded {
  workflow_type: string;
  note: string;
  /** `same` replays with no new steps; `blocked` stops at the step the group should not have allowed. */
  expect: 'same' | 'blocked';
  history: HistoryEvent[];
}
