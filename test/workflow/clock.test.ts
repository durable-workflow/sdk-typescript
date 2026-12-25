// `ctx.now()`. The vectors are copies of conformance/replay-clock in
// durable-workflow/.github; every SDK reads the same times from them. A
// JavaScript date has their milliseconds.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, defineActivity, defineQuery, defineSignal, defineUpdate, defineWorkflow, encodeArguments, type HistoryEvent, toEnvelope, WorkflowRun, replay } from '../../src/index.ts';
import { WorkflowTestEnvironment } from '../../src/testing/index.ts';
import { provedStart } from '../../src/workflow/clock.ts';
import type { WorkflowContext } from '../../src/workflow/index.ts';
import { OutdatedRunError } from '../../src/workflow/engine.ts';
import { conformanceFixture } from '../conformance/support.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

type Definition = Parameters<typeof drive>[0];

interface Vectors {
  workflow: { run_id: string; deadline_at?: string; members?: { key: string; activity_type: string }[]; waits?: { key: string; timeout_seconds: number | null }[] };
  history: HistoryEvent[];
  cases: { id: string; replay_clock?: unknown; expected: Record<string, unknown> }[];
}

const vectors = (name: string): Vectors => conformanceFixture(`replay-clock/vectors-${name}v1.json`);
/**
 * Fills in what the shared histories leave out and this SDK reads: a group's
 * policy, a condition's fingerprint and occurrence, a signal's id. Their race
 * pairs two activities, which the Server doesn't admit, so the second becomes
 * a timer.
 */
const asRecorded = (event: HistoryEvent): HistoryEvent => {
  const frame = (fields: Record<string, unknown>): Record<string, unknown> => ({
    ...fields,
    ...(fields['parallel_group_mode'] === 'select' ? { parallel_group_kind: 'mixed', ...(fields['parallel_group_index'] === 1 ? { selection_member_kind: 'timer' } : {}) } : { parallel_group_policy: 'propagate' }),
  });
  const path = event.payload['parallel_group_path'] as Record<string, unknown>[] | undefined;
  const { condition_wait_id: condition, workflow_command_id: command } = event.payload;
  if (typeof condition === 'string') {
    const occurrence = condition.replace('condition-', 'ts:condition:v1:');
    return { ...event, payload: { ...event.payload, condition_definition_fingerprint: 'revision:v1:1', condition_wait_occurrence_id: occurrence } };
  }
  if (typeof command === 'string') {
    return { ...event, payload: { ...event.payload, signal_id: command } };
  }
  if (path === undefined) {
    return event;
  }
  const payload = { ...frame(event.payload), parallel_group_path: path.map(frame) };
  if (event.payload['parallel_group_mode'] !== 'select' || event.payload['parallel_group_index'] !== 1) {
    return { ...event, payload };
  }
  const { activity_type: _type, activity_execution_id: timer, ...fields } = payload as Record<string, unknown>;
  return { ...event, event_type: event.event_type === 'ActivityScheduled' ? 'TimerScheduled' : 'TimerFired', payload: { ...fields, timer_id: timer, delay_seconds: 5 } };
};
const milliseconds = (time: unknown): string => new Date(String(time)).toISOString();

/** Runs `body` over the vectors' history and returns the times it read. */
async function reads(vector: Vectors, carrier: unknown, body: (ctx: WorkflowContext, read: () => void) => Promise<unknown>): Promise<{ times: string[]; answer: string }> {
  const times: string[] = [];
  const definition = defineWorkflow('test.clock', async (ctx) => {
    const read = (): void => {
      const time = ctx.now().toISOString();
      assert.equal(ctx.now().toISOString(), time);
      times.push(time);
    };
    return await body(ctx, read);
  }, { signals: [approve] });
  const run = new WorkflowRun(definition, { runId: vector.workflow.run_id, startedAt: provedStart(carrier, vector.workflow.run_id, vector.history) });
  try {
    const started: HistoryEvent[] = vector.history[0]?.event_type === 'WorkflowStarted' ? [] : [{ sequence: 1, id: 'started', event_type: 'WorkflowStarted', payload: {}, recorded_at: '2026-01-01T00:00:00Z' }];
    const history = [...started, ...vector.history].map((event, index) => ({ ...asRecorded(event), sequence: index + 1 }));
    return { times, answer: JSON.stringify(await run.activate(history)) };
  } finally {
    run.dispose();
  }
}

const approve = defineSignal<[string]>('approve');
const step = defineActivity<[], unknown>('conformance.step');
const arrived = defineSignal<[]>('test.clock.arrived');
const child = defineWorkflow('conformance.child', async () => null);
const races = async (ctx: WorkflowContext, vector: Vectors): Promise<void> => {
  const first = defineActivity<[], unknown>(vector.workflow.members?.[0]?.activity_type ?? '');
  assert.equal((await ctx.race({ first: ctx.activity(first), second: ctx.sleep(5) })).key, 'first');
};

describe('ctx.now() reads the times of the shared vectors', () => {
  const scalar = vectors('');
  for (const { id, replay_clock: carrier, expected } of scalar.cases) {
    test(`an activity and timers: ${id}`, async () => {
      const body = async (ctx: WorkflowContext, read: () => void): Promise<void> => {
        await ctx.activity(step);
        read();
        const deadline = Date.parse(String(scalar.workflow.deadline_at));
        while (ctx.now().getTime() < deadline) {
          await ctx.sleep(2);
          read();
        }
      };
      const { times } = await reads(scalar, carrier, body);
      assert.deepEqual(times, [expected['after_activity'], ...(expected['timer_reads'] as string[])].map(milliseconds));
      const entry = await reads(scalar, carrier, async (ctx, read) => {
        read();
        await ctx.activity(step);
      });
      assert.deepEqual(entry.times, expected['entry'] === null ? [] : [milliseconds(expected['entry'])]);
      if (expected['entry'] === null) {
        assert.match(entry.answer, /replay_clock_unavailable.*ctx\.now\(\) has no time yet|ctx\.now\(\) has no time yet.*replay_clock_unavailable/);
      }
    });
  }

  test('groups of child workflows: the latest member counts', async () => {
    const grouped = vectors('grouped-child-');
    const { replay_clock: carrier, expected } = grouped.cases[0] as Vectors['cases'][number];
    const { times } = await reads(grouped, carrier, async (ctx, read) => {
      read();
      await ctx.all([ctx.child(child), ctx.child(child)]);
      read();
      await ctx.all([ctx.child(child), ctx.child(child)]);
      read();
    });
    assert.deepEqual(times, [expected['entry'], expected['after_distinct_group'], expected['after_tie_group']].map(milliseconds));
  });

  test('a group of an activity and a timer', async () => {
    const mixed = vectors('mixed-group-');
    const { times } = await reads(mixed, undefined, async (ctx, read) => {
      await ctx.all([ctx.activity(defineActivity<[], unknown>('clock-a')), ctx.sleep(1)]);
      read();
    });
    assert.deepEqual(times, [milliseconds(mixed.cases[0]?.expected['time'])]);
  });

  test("a race: the time it was decided, not the loser's", async () => {
    const selection = vectors('selection-');
    const { times } = await reads(selection, undefined, async (ctx, read) => {
      await races(ctx, selection);
      read();
    });
    assert.deepEqual(times, [milliseconds(selection.cases[0]?.expected['time'])]);
  });

  test('conditions: a satisfied one keeps the time, and a timeout reads its timer', async () => {
    const condition = vectors('condition-');
    // The Server records the timeout itself only for workers that ask it to
    // decide timeouts, which this SDK doesn't; the timer's time is the one left.
    condition.history = condition.history.filter((event) => event.event_type !== 'ConditionWaitTimedOut');
    const late = condition.history.find((event) => event.event_type === 'TimerFired' && event.payload['condition_wait_id'] === 'condition-4')?.recorded_at;
    const expected = { ...condition.cases[0]?.expected, after_late_timeout: late, after_second_satisfied: late } as Record<string, unknown>;
    const results: boolean[] = [];
    const { times } = await reads(condition, undefined, async (ctx, read) => {
      await races(ctx, condition);
      read();
      for (const { key, timeout_seconds: timeout } of condition.workflow.waits ?? []) {
        let looks = 0;
        results.push(await ctx.condition(key, () => timeout === null && looks++ > 0, timeout === null ? {} : { timeout }));
        read();
      }
    });
    assert.deepEqual(results, expected['results']);
    assert.deepEqual(times, ['after_selection', 'after_satisfied', 'after_native_timeout', 'after_core_timeout', 'after_late_timeout', 'after_second_satisfied'].map((name) => milliseconds(expected[name])));
  });

  test('a result without a time makes the clock unavailable, not late', async () => {
    const untimed = { ...scalar, history: scalar.history.map(({ recorded_at: _time, ...event }) => event) };
    const { answer } = await reads(untimed, scalar.cases[0]?.replay_clock, async (ctx) => {
      await ctx.activity(step);
      ctx.now();
    });
    assert.match(answer, /an event of this history has no recorded_at/);
  });

  // The rule of https://github.com/durable-workflow/.github/issues/957. The shared
  // vector still names the time before each wait.
  test('a signal moves the time to when it arrived', async () => {
    const signal = vectors('signal-');
    const [first, second] = signal.history.filter((event) => event.event_type === 'SignalReceived').map((event) => event.recorded_at);
    const before = signal.cases[0]?.expected['after_selection'];
    const expected: Record<string, unknown> = { after_selection: before, after_first_signal: [before, first].sort().at(-1), after_second_signal: [before, first, second].sort().at(-1) };
    assert.notEqual(expected['after_second_signal'], before);
    const { times } = await reads(signal, undefined, async (ctx, read) => {
      await races(ctx, signal);
      read();
      for (let wait = 0; wait < 2; wait++) {
        await ctx.waitForSignal(approve);
        read();
      }
    });
    assert.deepEqual(times, ['after_selection', 'after_first_signal', 'after_second_signal'].map((name) => milliseconds(expected[name])));
  });
});

test('every replay reads the same times, from the start of the run on', async () => {
  const replays: string[][] = [];
  const nested = defineWorkflow('test.clock.child', async (ctx) => {
    await ctx.sleep(30);
    return ctx.now().toISOString();
  });
  const env = new WorkflowTestEnvironment({ startTime: new Date('2026-03-01T00:00:00Z'), workflows: [nested] });
  env.mockActivity(step, () => 'done');
  const times = defineQuery<[], string>('times');
  const handle = await env.start(
    defineWorkflow(
      'test.clock.replays',
      async (ctx) => {
        const seen: string[] = [];
        replays.push(seen);
        const read = (): void => void seen.push(ctx.now().toISOString().slice(11, 19));
        ctx.setQueryHandler(times, () => ctx.now().toISOString());
        read();
        await ctx.sleep(10);
        read();
        await ctx.all([ctx.sleep(5), ctx.sleep(20), ctx.activity(step)]);
        read();
        await ctx.race({ slow: ctx.child(nested), fast: ctx.sleep(3) });
        read();
        await ctx.sideEffect(() => 1);
        read();
        assert.equal(await ctx.child(nested), ctx.now().toISOString());
        read();
        await ctx.condition('never', () => false, { timeout: 7 });
        read();
        await ctx.sleep(1);
        read();
      },
      { queries: [times] },
    ),
  );
  await handle.result();
  const expected = ['00:00:00', '00:00:10', '00:00:30', '00:00:33', '00:00:33', '00:01:03', '00:01:10', '00:01:11'];
  assert.deepEqual(replays.at(-1), expected);
  assert.ok(replays.length > 6);
  for (const seen of replays) {
    assert.deepEqual(seen, expected.slice(0, seen.length));
  }
  assert.equal(await handle.query(times), '2026-03-01T00:01:11.000Z');
});

test('a timer that fires while a task runs moves the clock where the first execution saw it', async () => {
  const run = (reads: string[]): WorkflowRun =>
    new WorkflowRun(
      defineWorkflow('test.clock.late', async (ctx) => {
        const first = ctx.activity(step);
        const timer = ctx.sleep(5);
        const read = (): void => void reads.push(ctx.now().toISOString().slice(17, 19));
        await first;
        read();
        await ctx.sideEffect(() => 1);
        read();
        await ctx.activity(step);
        read();
        await timer;
        read();
      }),
    );
  const history = (
    [
      ['WorkflowStarted', 0, {}],
      ['ActivityScheduled', 0, { sequence: 1, activity_type: step.name }],
      ['TimerScheduled', 0, { sequence: 2, delay_seconds: 5 }],
      ['ActivityCompleted', 3, { sequence: 1, activity_type: step.name, result: null }],
      // The timer fires while the task runs that the result started, before that task's steps are recorded.
      ['TimerFired', 5, { sequence: 2, delay_seconds: 5 }],
      ['SideEffectRecorded', 6, { sequence: 3, result: 1 }],
      ['ActivityScheduled', 6, { sequence: 4, activity_type: step.name }],
      ['ActivityCompleted', 8, { sequence: 4, activity_type: step.name, result: null }],
    ] as const
  ).map(([event_type, second, payload], index): HistoryEvent => ({ sequence: index + 1, id: `e${index + 1}`, event_type, payload, recorded_at: `2026-01-01T00:00:0${second}Z` }));
  const [live, cold]: [string[], string[]] = [[], []];
  const warm = run(live);
  for (const end of [1, 4, 7, 8]) {
    await warm.activate(history.slice(0, end));
  }
  assert.equal((await run(cold).activate(history)).outcome, 'completed');
  assert.deepEqual(live, ['03', '03', '08', '08']);
  assert.deepEqual(cold, live);
});

test('a local activity leaves the clock, also for handlers while the run waits', async () => {
  const go = defineSignal<[]>('test.clock.go');
  const time = defineQuery<[], number>('test.clock.time');
  const env = new WorkflowTestEnvironment();
  env.mockActivity(step, () => 'done');
  const handle = await env.start(
    defineWorkflow(
      'test.clock.local',
      async (ctx) => {
        const start = ctx.now().getTime();
        let signalled: number | null = null;
        ctx.setSignalHandler(go, () => {
          signalled = ctx.now().getTime();
        });
        ctx.setQueryHandler(time, () => ctx.now().getTime() - start);
        await ctx.localActivity(step);
        const after = ctx.now().getTime() - start;
        await ctx.condition('signalled', () => signalled !== null);
        return [after, Number(signalled) - start];
      },
      { signals: [go], queries: [time] },
    ),
  );
  assert.equal(await handle.query(time), 0);
  await handle.signal(go);
  assert.deepEqual(await handle.result(), [0, 0]);
});

test('a wait for a signal that has arrived leaves the clock', async () => {
  const flow = defineWorkflow(
    'test.clock.early',
    async (ctx) => {
      await ctx.activity(step);
      await ctx.waitForSignal(arrived);
      return ctx.now().toISOString().slice(17, 19);
    },
    { signals: [arrived] },
  ) as Definition;
  const { results, history } = await drive(flow, [(h) => { h.advance(1).signal('test.clock.arrived'); h.advance(2).complete(1, 'done').advance(1); }], options({ startedAt: '2026-01-01T00:00:00Z' }));
  const end = results.at(-1);
  assert.equal(end?.outcome === 'completed' ? end.result : end?.outcome, '03');
  const again = await replay(flow, history.events, options({ startedAt: '2026-01-01T00:00:00Z' }));
  assert.equal(again.outcome === 'completed' ? again.result : again.outcome, '03');
});

// The task sends the opening and the end of the condition, but opens the scope only in the next one.
for (const [name, wait] of Object.entries({
  'a condition': (ctx: WorkflowContext) => ctx.condition('yes', () => true),
  'a race with a condition': (ctx: WorkflowContext) => ctx.race({ late: ctx.sleep(50), yes: ctx.condition('yes', () => true) }),
})) {
  test(`${name} that is true at once keeps its time when the workflow goes on from it in the next task`, async () => {
    const flow = defineWorkflow('test.clock.true-at-once', async (ctx) => {
      let kept: PromiseLike<unknown> | undefined;
      await ctx
        .cancellationScope(async (scope) => {
          await scope.sleep(1);
          scope.cancel('enough');
          kept = wait(ctx);
          await ctx.cancellationShield(async () => {
            await ctx.cancellationScope(async () => undefined);
          });
        })
        .catch(() => undefined);
      await kept;
      return ctx.now().toISOString().slice(17, 19);
    }) as Definition;
    const history = new History({ whole: true });
    const start = { startedAt: '2026-01-01T00:00:00Z' };
    const { results } = await drive(flow, [(h) => h.advance(1).fire(2), (h) => h.advance(5).signal('test.other')], options(start), 'warm', undefined, history);
    const end = results.at(-1);
    const again = await replay(flow, history.events, options(start));
    assert.equal(again.outcome, 'completed', JSON.stringify([end, again]));
    assert.equal(end?.outcome === 'completed' && end.result, '01');
  });
}

// The rule of https://github.com/durable-workflow/.github/issues/957 for conditions.
describe('a condition that a signal or an update makes true', () => {
  const add = defineUpdate<[number], number>('test.clock.add');
  const counted = defineWorkflow(
    'test.clock.condition',
    async (ctx) => {
      let count = 0;
      const times: string[] = [];
      const read = (): void => void times.push(ctx.now().toISOString().slice(17, 19));
      ctx.setSignalHandler(arrived, () => void count++);
      ctx.setUpdateHandler(add, (by) => (count += by));
      await ctx.activity(step);
      read();
      await ctx.condition('three', () => count >= 3, { timeout: 60 });
      read();
      await ctx.race({ more: ctx.condition('more', () => count >= 4), late: ctx.sleep(50) });
      read();
      await ctx.activity(step);
      read();
      return times;
    },
    { signals: [arrived], updates: [add] },
  ) as Definition;
  // The scripted Server's clock moves by a second for each event.
  for (const mode of ['warm', 'cold'] as const) {
    test(`the time is when the task began that found it true (${mode}), and any worker reads the same`, async () => {
      const { results, history } = await drive(
        counted,
        [
          (h) => h.complete(1, 'done'),
          (h) => h.signal('test.clock.arrived'),
          (h) => h.signal('test.clock.arrived'),
          (h) => h.signal('test.clock.arrived'),
          (h) => h.update('test.clock.add', [2]),
          (h) => h.complete(Math.max(...h.events.filter((event) => event.event_type === 'ActivityScheduled').map((event) => Number(event.payload['sequence']))), 'done'),
        ],
        options({ startedAt: '2026-01-01T00:00:00Z' }),
        mode,
        (h) => { const add = h.add.bind(h); h.add = (type, payload) => { h.now += 1000; return add(type, payload); }; },
      );
      const end = results.at(-1);
      const times = end?.outcome === 'completed' ? (end.result as string[]) : [JSON.stringify(end)];
      const ended = (nth: number): string => String(history.events.filter((event) => event.event_type === 'ActivityCompleted').at(nth)?.recorded_at).slice(17, 19);
      const resolved = history.events.filter((event) => event.event_type === 'ConditionWaitSatisfied').map((event) => String(event.payload['resolved_at']).slice(17, 19));
      assert.equal(resolved.length, 2);
      assert.deepEqual(times, [ended(0), ...resolved, ended(1)]);
      const again = await replay(counted, history.events, options({ startedAt: '2026-01-01T00:00:00Z' }));
      assert.deepEqual(again.outcome === 'completed' ? again.result : again, times);
    });
  }

  test('a race that a condition decides at once has that time too, and one that another member wins has the time of its end', async () => {
    const races = defineWorkflow('test.clock.races', async (ctx) => {
      const times: string[] = [];
      const read = (): void => void times.push(ctx.now().toISOString().slice(17, 19));
      await ctx.activity(step);
      await ctx.race({ late: ctx.sleep(60), held: ctx.condition('held', () => true) });
      read();
      await ctx.race({ late: ctx.sleep(5), never: ctx.condition('never', () => false) });
      read();
      return times;
    }) as Definition;
    const { results, history } = await drive(
      races,
      [(h) => { h.advance(3).complete(1, 'done').advance(4); }, (h) => { h.advance(5).fire(3).resolve(3).advance(6); }],
      options({ startedAt: '2026-01-01T00:00:00Z' }),
    );
    const end = results.at(-1);
    assert.deepEqual(end?.outcome === 'completed' ? end.result : end, ['07', '12']);
    const again = await replay(races, history.events, options({ startedAt: '2026-01-01T00:00:00Z' }));
    assert.deepEqual(again.outcome === 'completed' ? again.result : again, ['07', '12']);
  });
});

describe('a result that the workflow has not awaited', () => {
  const work = defineActivity<[string], string>('test.clock.work', { startToCloseTimeout: 5 });
  const startedAt = '2026-01-01T00:00:00Z';
  const second = (at: number): string => new Date(Date.parse(startedAt) + at * 1000).toISOString();

  const waits: Array<[string, (ctx: WorkflowContext) => Promise<unknown>, (history: History) => unknown]> = [
    ['a local activity', async (ctx) => await ctx.localActivity(work, 'local'), () => undefined],
    ['the cancellation of a scope', async (ctx) => await ctx.cancellationScope(async (scope) => {
      const waiting = scope.sleep(600);
      scope.cancel('stop');
      await waiting;
    }).catch(() => undefined), () => undefined],
    ['the cancellation of the run', async (ctx) => await ctx.sleep(600).catch(() => undefined), (history) => history.requestRunCancellation('stop')],
  ];
  for (const [name, wait, before] of waits) {
    for (const meanwhile of [true, false]) {
      test(`leaves the time after ${name}, recorded ${meanwhile ? 'while the task ran' : 'before'}`, async () => {
        const reads: string[][] = [];
        const definition = defineWorkflow('test.clock.beside', async (ctx) => {
          const times: string[] = [];
          reads.push(times);
          const beside = ctx.activity(work, 'beside');
          await ctx.sleep(1);
          times.push(ctx.now().toISOString());
          await wait(ctx);
          times.push(ctx.now().toISOString());
          await beside;
          times.push(ctx.now().toISOString());
          await ctx.activity(work, 'last');
        });
        const history = new History();
        let open = true;
        const finish = (): void => {
          if (open && history.events.some((event) => event.event_type === 'TimerFired')) {
            open = false;
            history.now += 1000;
            history.complete(1, 'done');
          }
        };
        const delivers = (route: 'cancellation-scopes/deliver' | 'deliver-cancellation') => async (at: object) => {
          finish();
          history.record([{ kind: 'route', route, ...at } as never]);
          return { delivered: true };
        };
        const routes = {
          ...stubRoutes(),
          openScope: async (at: object) => {
            history.record([{ kind: 'route', route: 'cancellation-scopes/open', scope_id: 'scope-1', ...at } as never]);
            return { scope_id: 'scope-1' };
          },
          deliverScope: delivers('cancellation-scopes/deliver'),
          deliverRunCancellation: delivers('deliver-cancellation'),
          recordedSince: (known: number) => history.events.slice(known),
          runLocalActivity: async () => {
            finish();
            return { outcome: 'completed' as const, attempts: [{ attempt_id: 'a', attempt_number: 1, duration_ms: 1, outcome: 'completed' as const }], result: 'local' };
          },
        };
        for (let task = 0; task < 5 && !history.events.some((event) => event.payload['arguments'] !== undefined && JSON.stringify(event.payload['arguments']).includes('last')); task++) {
          const start = history.handOut();
          const run = new WorkflowRun(definition, options({ routes, startedAt }));
          try {
            const { steps } = await run.activate([...history.events], start);
            history.record(steps.filter((step) => step.kind === 'command'));
          } finally {
            run.dispose();
          }
          if (task === 0) {
            history.now += 1000;
            history.fire(2);
            before(history);
            if (!meanwhile) {
              finish();
            }
          }
        }
        const seen = reads.reduce((longest, times) => (times.length > longest.length ? times : longest), []);
        assert.deepEqual(seen, [second(1), second(1), second(2)]);
        for (const times of reads) {
          assert.deepEqual(times, seen.slice(0, times.length));
        }
      });
    }
  }

  // In 0.7.0 such a result moved the time, so the cleanup went the other way.
  test('a run of 0.7.0 whose steps depend on the time goes on', async () => {
    const cleaning = (moved: (now: Date) => boolean) =>
      defineWorkflow('test.clock.earlier', async (ctx) => {
        ctx.activity(work, 'beside').ignore();
        await ctx.sleep(600).catch(() => undefined);
        await (moved(ctx.now()) ? ctx.sleep(5) : ctx.activity(work, 'cleanup'));
      });
    const recorded = async (moved: (now: Date) => boolean): Promise<readonly HistoryEvent[]> => {
      const script = [
        (h: History) => {
          h.now += 1000;
          h.complete(1, 'done');
          h.requestRunCancellation('stop');
        },
        () => undefined,
      ];
      return (await drive(cleaning(moved), script, options({ startedAt }))).history.events;
    };
    const byTime = cleaning((now) => now.getTime() > Date.parse(startedAt));
    const outcome = async (definition: typeof byTime, events: readonly HistoryEvent[]): Promise<string> => (await replay(definition, events, { startedAt })).outcome;
    assert.equal(await outcome(byTime, await recorded(() => true)), 'open');
    assert.equal(await outcome(byTime, await recorded(() => false)), 'open');
    // Another change of the code is still found.
    assert.equal(await outcome(cleaning((now) => now.getTime() < 0), await recorded(() => true)), 'nondeterminism');
  });
});
