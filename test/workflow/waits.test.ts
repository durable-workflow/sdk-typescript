// Signal and condition waits: several open at once, timed signal waits,
// waits as selection and all-group members, condition reopenings that keep
// their member frame, and the pairs Native does not admit. Each driven
// history is replayed cold afterwards.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  defineActivity,
  defineSignal,
  defineWorkflow,
  replay,
  type Step,
  type WorkflowContext,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { drive, type History } from './support.ts';

const a = defineActivity<[], string>('test.a');
const first = defineSignal<[string]>('test.first');
const second = defineSignal<[string]>('test.second');
const poke = defineSignal<[]>('test.poke');
const child = defineWorkflow('test.child', async () => 'child');

function workflow(run: (ctx: WorkflowContext) => Promise<unknown>) {
  return defineWorkflow('test.waits', run, { signals: [first, second, poke] }) as WorkflowDefinition<readonly unknown[], unknown>;
}

function commands(result: ActivationResult | undefined): Array<Record<string, unknown>> {
  return (result?.steps ?? []).filter((step): step is Extract<Step, { kind: 'command' }> => step.kind === 'command').map((step) => step.command);
}

function value(result: ActivationResult | undefined): unknown {
  assert.ok(result !== undefined);
  assert.equal(result.outcome, 'completed', JSON.stringify(result));
  return result.outcome === 'completed' ? result.result : undefined;
}

function refusal(result: ActivationResult | undefined): string {
  assert.equal(result?.outcome, 'refused', JSON.stringify(result));
  assert.deepEqual(result?.steps, []);
  return result?.outcome === 'refused' ? result.refusal.kind : '';
}

async function replaysClean(definition: WorkflowDefinition<readonly unknown[], unknown>, history: History): Promise<void> {
  const replayed = await replay(definition, history.events);
  assert.notEqual(replayed.outcome, 'nondeterminism', JSON.stringify(replayed));
  assert.notEqual(replayed.outcome, 'refused', JSON.stringify(replayed));
  assert.deepEqual(replayed.steps, []);
}

async function both(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  script: Parameters<typeof drive>[1],
  check: (results: ActivationResult[], history: History) => void | Promise<void>,
): Promise<void> {
  for (const mode of ['warm', 'cold'] as const) {
    const { results, history } = await drive(definition, script, undefined, mode);
    await check(results, history);
    await replaysClean(definition, history);
  }
}

describe('several waits at once', () => {
  test('two signal waits and a condition are open together; the condition opens once', async () => {
    const definition = workflow(async (ctx) => {
      let pokes = 0;
      ctx.setSignalHandler(poke, () => {
        pokes++;
      });
      const one = ctx.waitForSignal(first);
      const two = ctx.waitForSignal(second);
      const enough = ctx.condition('two-pokes', () => pokes >= 1);
      const [b] = await two;
      const [x] = await one;
      await enough;
      return { x, b, pokes };
    });
    await both(
      definition,
      [(h) => h.signal('test.second', ['B']), (h) => h.signal('test.first', ['A']), (h) => h.signal('test.poke')],
      (results) => {
        assert.deepEqual(
          commands(results[0]).map((command) => command['type']),
          ['open_signal_wait', 'open_signal_wait', 'open_condition_wait'],
        );
        assert.deepEqual([commands(results[1]), commands(results[2])], [[], []]);
        assert.deepEqual(value(results[3]), { x: 'A', b: 'B', pokes: 1 });
      },
    );
  });
});

describe('timed signal waits', () => {
  const definition = workflow(async (ctx) => {
    const got = await ctx.waitForSignal(first, { timeout: 30 });
    return got === null ? 'timed out' : got[0];
  });

  test('resolve with null when the timeout fires first', async () => {
    await both(definition, [(h) => h.signalTimeout(1)], (results) => {
      assert.deepEqual(commands(results[0]), [{ type: 'open_signal_wait', signal_name: 'test.first', timeout_seconds: 30 }]);
      assert.equal(value(results[1]), 'timed out');
    });
  });

  test('resolve with the signal when it arrives in time', async () => {
    await both(definition, [(h) => h.signal('test.first', ['in time'])], (results) => {
      assert.equal(value(results[1]), 'in time');
    });
  });
});

test('a time has whole seconds on the Server: a fraction is rounded up, and a number below 0 is 0', async () => {
  for (const [seconds, sent] of [[0, 0], [-0.5, 0], [-90, 0], [0.001, 1], [1.5, 2], [3, 3]] as const) {
    const definition = workflow(async (ctx) => {
      await ctx.sleep(seconds);
      await ctx.all([(branch) => branch.sleep(seconds)]);
      await ctx.condition('paid', () => false, { timeout: seconds });
      await ctx.waitForSignal(first, { timeout: seconds });
    });
    await both(definition, [(h) => h.fire(1), (h) => h.fire(2), (h) => h.conditionTimeout(3)], (results) => {
      assert.deepEqual(results.map((result) => commands(result)[0]).map((command) => command?.['delay_seconds'] ?? command?.['timeout_seconds']), [sent, sent, sent, sent]);
    });
  }
});

describe('waits without any time', () => {
  const paid = (ctx: WorkflowContext, paidAlready: boolean) => ctx.condition('paid', () => paidAlready, { timeout: 0 });

  test('a condition and a signal wait end at once', async () => {
    const definition = workflow(async (ctx) => [await paid(ctx, false), await ctx.waitForSignal(first, { timeout: 0 })]);
    await both(definition, [(h) => h.conditionTimeout(1), (h) => h.signalTimeout(2)], (results) => {
      assert.equal(commands(results[0])[0]?.['timeout_seconds'], 0);
      assert.deepEqual(value(results[2]), [false, null]);
    });
  });

  test('a condition decides its race when it begins, and nothing else starts', async () => {
    const definition = workflow(async (ctx) => {
      const race = await ctx.race({ slept: ctx.sleep(60), paid: paid(ctx, false) });
      return [race.key, race.value];
    });
    await both(definition, [(h) => h.conditionTimeout(1)], (results) => {
      assert.deepEqual(commands(results[0]).map(({ type, parallel_group_path: path }) => [type, path]), [['open_condition_wait', undefined]]);
      assert.deepEqual(value(results[1]), ['paid', false]);
    });
  });

  test('a race gives the cancellation of its scope, at the same place in each replay', async () => {
    const definition = workflow(async (ctx) => {
      const cancelled = await ctx
        .cancellationScope(async (scope) => {
          scope.cancel('no longer needed');
          await ctx.cancellationShield(() => scope.sleep(1));
          await scope.race({ slept: scope.sleep(60), paid: scope.condition('paid', () => false, { timeout: 0 }) });
        })
        .catch((error: unknown) => (error as Error).name);
      return [cancelled, await ctx.activity(a)];
    });
    await both(definition, [(h) => h.fire(3), (h) => h.complete(5, 'did it')], (results) => {
      assert.deepEqual(value(results[2]), ['CancelledError', 'did it']);
    });
  });

  const races: Record<string, (scope: WorkflowContext, wait: ReturnType<WorkflowContext['condition']>) => PromiseLike<unknown>> = {
    'the first member of a race': (scope, wait) => scope.race({ wait, timer: scope.sleep(600) }),
    'the second member of a race': (scope, wait) => scope.race({ timer: scope.sleep(600), wait }),
    'a wait of its own': (_, wait) => wait,
  };
  for (const [place, race] of Object.entries(races)) {
    test(`${place} gives the cancellation that its scope asked for right before, and goes on if it is true`, async () => {
      const definition = (holds: boolean) => workflow((ctx) => ctx
        .cancellationScope(async (scope) => {
          scope.cancel('stop');
          await race(scope, scope.condition('ready', () => holds, { timeout: 0 }));
          return 'went on';
        })
        .catch((error: unknown) => (error as Error).name));
      await both(definition(false), [(h) => h.conditionTimeout(3)], (results) => {
        assert.equal(value(results[1]), 'CancelledError');
      });
      await both(definition(true), [], (results) => {
        assert.equal(value(results[0]), 'went on');
      });
    });
  }
});

describe('waits as selection members', () => {
  test('two signals race; the loser keeps its wait and hands its next signal to the next waitForSignal', async () => {
    const definition = workflow(async (ctx) => {
      const won = await ctx.race({ one: ctx.waitForSignal(first), two: ctx.waitForSignal(second) });
      const [late] = await ctx.waitForSignal(first);
      return { winner: won.key, value: won.value, late };
    });
    await both(definition, [(h) => h.signal('test.second', ['B']), (h) => h.signal('test.first', ['A'])], (results) => {
      const opened = commands(results[0]);
      assert.deepEqual(
        opened.map((command) => [command['type'], command['parallel_group_kind'], command['selection_member_kind'], command['parallel_group_mode']]),
        [
          ['open_signal_wait', 'signal', 'signal', 'select'],
          ['open_signal_wait', 'signal', 'signal', 'select'],
        ],
      );
      // The race resolved; the next wait for test.first reuses nothing yet, so it is opened.
      assert.deepEqual(commands(results[1]).map((command) => command['type']), ['open_signal_wait']);
      assert.deepEqual(value(results[2]), { winner: 'two', value: ['B'], late: 'A' });
    });
  });

  test('a child and a signal race; the signal wins', async () => {
    const definition = workflow(async (ctx) => {
      const won = await ctx.race({ work: ctx.child(child), go: ctx.waitForSignal(first) });
      return won.key;
    });
    await both(definition, [(h) => h.signal('test.first', ['now'])], (results) => {
      assert.deepEqual(commands(results[0]).map((command) => [command['type'], command['parallel_group_kind']]), [
        ['start_child_workflow', 'mixed'],
        ['open_signal_wait', 'mixed'],
      ]);
      assert.equal(value(results[1]), 'go');
    });
  });

  test('a child and a signal race; the child wins and the losing wait stays open', async () => {
    const definition = workflow(async (ctx) => {
      const won = await ctx.race({ work: ctx.child(child), go: ctx.waitForSignal(first) });
      return won.key;
    });
    await both(definition, [(h) => h.childCompleted(1, 'done').resolve(1)], (results) => {
      assert.equal(value(results[1]), 'work');
    });
  });

  test('a timer and a condition race; a signal handler makes the condition win', async () => {
    const definition = workflow(async (ctx) => {
      let approved = false;
      ctx.setSignalHandler(first, (_value) => {
        approved = true;
      });
      const won = await ctx.race({ late: ctx.sleep(600), ok: ctx.condition('approved', () => approved) });
      return [won.key, won.value];
    });
    await both(definition, [(h) => h.signal('test.first', ['x']), (h) => h.resolve(2)], (results) => {
      assert.deepEqual(commands(results[0]).map((command) => [command['type'], command['selection_member_kind']]), [
        ['start_timer', 'timer'],
        ['open_condition_wait', 'condition'],
      ]);
      assert.deepEqual(value(results[1]), ['ok', true]);
    });
  });

  test("a condition member that a signal leaves false stays open", async () => {
    const definition = workflow(async (ctx) => {
      let count = 0;
      ctx.setSignalHandler(poke, () => {
        count++;
      });
      const won = await ctx.race({ late: ctx.sleep(600), ok: ctx.condition('two', () => count >= 2) });
      return won.key;
    });
    await both(definition, [(h) => h.signal('test.poke'), (h) => h.signal('test.poke'), (h) => h.resolve(2)], (results) => {
      assert.deepEqual(commands(results[1]), []);
      assert.deepEqual(commands(results[2])[0], { type: 'resolve_condition_wait', sequence: 2 });
      assert.equal(value(results[2]), 'ok');
    });
  });

  test('a losing condition is not evaluated again', async () => {
    const definition = workflow(async (ctx) => {
      let approved = false;
      ctx.setSignalHandler(first, (_value) => {
        approved = true;
      });
      const won = await ctx.race({ late: ctx.sleep(5), ok: ctx.condition('approved', () => approved) });
      await ctx.waitForSignal(second);
      return won.key;
    });
    await both(definition, [(h) => h.fire(1).resolve(1), (h) => h.signal('test.first', ['x']), (h) => h.signal('test.second', ['y'])], (results) => {
      // After the timer won, test.first runs its handler but opens no condition wait.
      assert.deepEqual(commands(results[2]), []);
      assert.equal(value(results[3]), 'late');
    });
  });

  test('a condition that already holds wins at once and nothing else starts', async () => {
    const { results } = await drive(
      workflow(async (ctx) => {
        const won = await ctx.race({ late: ctx.sleep(600), ok: ctx.condition('always', () => true) });
        return won.key;
      }),
      [],
    );
    assert.deepEqual(commands(results[0]), [
      { type: 'open_condition_wait', condition_key: 'always', condition_definition_fingerprint: 'revision:v1:1' },
      { type: 'resolve_condition_wait', sequence: 1 },
      { type: 'complete_workflow', result: 'ok' },
    ]);
  });
});

describe('waits as all-group members', () => {
  test('a condition is an all-group member', async () => {
    const definition = workflow(async (ctx) => {
      let approved = false;
      ctx.setSignalHandler(first, (_value) => {
        approved = true;
      });
      return ctx.all([ctx.activity(a), ctx.condition('approved', () => approved)]);
    });
    await both(definition, [(h) => h.complete(1, 'A'), (h) => h.signal('test.first', ['x'])], (results) => {
      assert.deepEqual(commands(results[0]).map((command) => [command['type'], command['parallel_group_kind'], command['parallel_group_id']]), [
        ['schedule_activity', 'mixed', 'parallel-calls:1:2'],
        ['open_condition_wait', 'mixed', 'parallel-calls:1:2'],
      ]);
      assert.deepEqual(value(results[2]), ['A', true]);
    });
  });
});

describe('refused wait shapes', () => {
  test('a signal wait is not an all-group member', async () => {
    const { results } = await drive(workflow(async (ctx) => ctx.all([ctx.waitForSignal(first), ctx.sleep(1)])), []);
    assert.equal(refusal(results[0]), 'unsupported_group_member');
  });

  test('a timed signal wait is not a selection member', async () => {
    const { results } = await drive(workflow(async (ctx) => ctx.race({ x: ctx.waitForSignal(first, { timeout: 5 }), y: ctx.waitForSignal(second) })), []);
    assert.equal(refusal(results[0]), 'unsupported_group_member');
  });

  test('pairs the Server does not admit are refused before anything is sent', async () => {
    for (const shape of [
      (ctx: WorkflowContext) => ctx.race({ x: ctx.waitForSignal(first), y: ctx.sleep(5) }),
      (ctx: WorkflowContext) => ctx.race({ x: ctx.activity(a), y: ctx.waitForSignal(first) }),
      (ctx: WorkflowContext) => ctx.race({ x: ctx.activity(a), y: ctx.condition('c', () => false) }),
    ]) {
      const { results } = await drive(workflow(async (ctx) => shape(ctx)), []);
      assert.equal(refusal(results[0]), 'unsupported_selection_shape');
    }
  });

  for (const [what, members] of [
    ['child', (ctx: WorkflowContext) => ({ work: ctx.child(child), go: ctx.waitForSignal(first) })],
    ['group of children', (ctx: WorkflowContext) => ({ work: ctx.all([(m) => m.child(child), (m) => m.child(child)]), go: ctx.waitForSignal(first) })],
    ['signal', (ctx: WorkflowContext) => ({ work: ctx.waitForSignal(second), go: ctx.waitForSignal(first) })],
    ['child that never started', (ctx: WorkflowContext) => ({ work: ctx.child(child), go: ctx.condition('ready', () => true) })],
  ] as const) {
    for (const ended of [false, true]) {
      if (ended && !what.includes('child')) {
        continue;
      }
      test(`cancelLosers() refuses a losing ${what}${ended ? ' that has ended since' : ''}`, async () => {
        const definition = workflow(async (ctx) => {
          await ctx.sleep(1);
          const won = await ctx.race(members(ctx));
          await ctx.sleep(1);
          try {
            won.cancelLosers();
          } catch {
            return 'caught';
          }
          return 'no error';
        });
        const timer = (h: History): unknown => h.fire(h.events.findLast(({ event_type: type }) => type === 'TimerScheduled')?.payload['sequence'] as number);
        for (const mode of ['warm', 'cold'] as const) {
          const { results } = await drive(
            definition,
            [
              timer,
              (h) => (what === 'child that never started' ? undefined : h.signal('test.first', ['now'])),
              (h) => {
                if (ended && what !== 'child that never started') {
                  for (const { payload } of h.events.filter(({ event_type: type }) => type === 'ChildWorkflowScheduled')) {
                    h.childCompleted(payload['sequence'] as number, 'done');
                  }
                }
                timer(h);
              },
            ],
            undefined,
            mode,
          );
          const last = results.at(-1);
          assert.equal(last?.outcome, 'refused');
          assert.match(last?.outcome === 'refused' ? last.refusal.message : '', /^ctx\.race\(\)\.cancelLosers\(\): .*activities and timers.*scope\.cancel\(\)/);
        }
      });
    }
  }

  test('a losing child is cancelled with the scope of the race, as cancelLosers() says', async () => {
    const definition = workflow(async (ctx) => {
      const key = await ctx.cancellationScope(async (scope) => {
        const won = await scope.race({ work: scope.child(child), go: scope.waitForSignal(first) });
        scope.cancel('not needed');
        return won.key;
      });
      await ctx.activity(a);
      return key;
    });
    const finish = (h: History): unknown => h.complete(h.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number, 'done');
    await both(definition, [(h) => h.signal('test.first', ['now']), () => undefined, finish], (results, history) => {
      assert.equal(value(results.at(-1)), 'go');
      assert.ok(history.events.some(({ event_type: type, payload }) => type === 'CancellationScopeDelivered' && payload['call_kind'] === 'child' && payload['sequence'] === 2), JSON.stringify(history.events));
    });
  });

  for (const [what, members] of [
    ['a child that never started', (ctx: WorkflowContext) => ({ work: ctx.child(child), go: ctx.condition('ready', () => true) })],
    ['a group that never started', (ctx: WorkflowContext) => ({ work: ctx.all([(m) => m.child(child), (m) => m.child(child)]), go: ctx.condition('ready', () => true) })],
    ['a timer that never started', (ctx: WorkflowContext) => ({ work: ctx.sleep(5), go: ctx.condition('ready', () => true) })],
    ['a condition', (ctx: WorkflowContext) => ({ work: ctx.condition('never', () => false), go: ctx.sleep(1) })],
    ['a condition that came true later', (ctx: WorkflowContext) => {
      let asked = 0;
      return { work: ctx.condition('later', () => ++asked > 1_000), go: ctx.sleep(1) };
    }],
    ['a signal', (ctx: WorkflowContext) => ({ work: ctx.waitForSignal(second), go: ctx.waitForSignal(first) })],
  ] as [string, (ctx: WorkflowContext) => { work: PromiseLike<unknown>; go: PromiseLike<unknown> }][]) {
    for (const place of ['', ' in a shield'] as const) {
      test(`the loser of a race in a cancelled scope, ${what}, gives the cancellation at each await${place}`, async () => {
        const definition = workflow(async (ctx) => {
          let lost: PromiseLike<unknown> | undefined;
          const ends: string[] = [];
          const ask = async (run: () => PromiseLike<unknown>): Promise<unknown> => ends.push(await Promise.resolve(run()).then(String, (error: Error) => error.name));
          await ask(() => ctx.cancellationScope(async (scope) => {
            const pair = members(scope);
            lost = pair.work;
            await scope.race(pair as never);
            scope.cancel('not needed');
            await scope.activity(a);
          }));
          const again = async (): Promise<void> => {
            await ask(() => lost as PromiseLike<unknown>);
            await ask(() => lost as PromiseLike<unknown>);
          };
          await (place === '' ? again() : ctx.cancellationShield(again));
          return ends;
        });
        const decide = (h: History): unknown => (what === 'a signal' ? h.signal('test.first', ['now']) : what.startsWith('a condition') ? h.fire(3).resolve(3) : undefined);
        await both(definition, [decide, () => undefined], (results) => {
          assert.deepEqual(value(results.at(-1)), ['CancelledError', 'CancelledError', 'CancelledError'], JSON.stringify(results.at(-1)));
        });
      });
    }
  }
});

describe('a child group as a selection member', () => {
  const definition = workflow(async (ctx) => {
    const won = await ctx.race({
      kids: ctx.all([(m) => m.child(child), (m) => m.child(child)]),
      go: ctx.waitForSignal(first),
    });
    return won.key;
  });

  test("sends the children as the member's leaves under the selection frame", async () => {
    await both(definition, [(h) => h.childCompleted(1, 'one'), (h) => h.childCompleted(2, 'two').resolve(1)], (results) => {
      const sent = commands(results[0]);
      assert.deepEqual(
        sent.map((command) => [command['type'], command['parallel_group_id'], command['parallel_group_index']]),
        [
          ['start_child_workflow', 'parallel-children:1:2', 0],
          ['start_child_workflow', 'parallel-children:1:2', 1],
          ['open_signal_wait', 'select-calls:1:3', 2],
        ],
      );
      const path = sent[1]?.['parallel_group_path'] as Array<Record<string, unknown>>;
      assert.deepEqual(path[0], {
        parallel_group_id: 'select-calls:1:3',
        parallel_group_kind: 'mixed',
        parallel_group_mode: 'select',
        parallel_group_base_sequence: 1,
        parallel_group_size: 3,
        parallel_group_index: 1,
        selection_member_key: 'kids',
        selection_member_index: 0,
        selection_member_base_sequence: 1,
        selection_member_size: 2,
        selection_member_kind: 'group',
      });
      assert.deepEqual(path[1], { parallel_group_id: 'parallel-children:1:2', parallel_group_kind: 'child', parallel_group_base_sequence: 1, parallel_group_size: 2, parallel_group_index: 1 });
      assert.equal(sent[2]?.['selection_member_base_sequence'], 3);
      assert.equal(value(results.at(-1)), 'kids');
    });
  });

  test('the signal wins over the group', async () => {
    await both(definition, [(h) => h.signal('test.first', ['now'])], (results) => {
      assert.equal(value(results[1]), 'go');
    });
  });

  test('a group of activities is not a selection member', async () => {
    const { results } = await drive(
      workflow(async (ctx) => ctx.race({ work: ctx.all([ctx.activity(a), ctx.activity(a)]), go: ctx.waitForSignal(first) })),
      [],
    );
    assert.equal(refusal(results[0]), 'unsupported_group_member');
  });
});
