// Signal and condition waits against a real Native Server: several waits
// open at once, timed signal waits, waits racing children, a child group, a
// timer and each other, a condition reopened inside a race, and conditions
// in all-groups, also ones that already hold when the group is built. Each recorded history is replayed offline, cold.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  defineActivity,
  defineSignal,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  implementActivity,
  replay,
  type ScopeContext,
  type ServerCapabilities,
  type WorkflowContext,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { client, control, eventually, registered, skip, unique, withWorker } from './support.ts';

const first = defineSignal<[string]>('it.waits.first');
const second = defineSignal<[string]>('it.waits.second');
const poke = defineSignal<[]>('it.waits.poke');
const other = defineSignal<[]>('it.waits.other');
const signals = { signals: [first, second, poke, other] };
const echo = defineActivity<[string], string>('it.waits.echo');
const endless = defineActivity<[], string>('it.waits.endless');
const brief = defineActivity<[], string>('it.waits.brief');
const activities = [
  implementActivity(brief, async () => {
    await new Promise((resolve) => setTimeout(resolve, 1000));
    return 'done';
  }),
  implementActivity(echo, async (_context, text) => `echo:${text}`),
  implementActivity(endless, async (context) => {
    await new Promise<void>((resolve) => context.signal.addEventListener('abort', () => resolve(), { once: true }));
    throw new Error('stopped');
  }),
];

const child = defineWorkflow('it.waits.child', async (ctx, ms: number) => {
  await ctx.sleep(ms);
  return `slept:${ms}`;
});

const several = defineWorkflow(
  'it.waits.several',
  async (ctx) => {
    let pokes = 0;
    ctx.setSignalHandler(poke, () => {
      pokes++;
    });
    const one = ctx.waitForSignal(first);
    const two = ctx.waitForSignal(second);
    const poked = ctx.condition('poked', () => pokes >= 1, { timeout: 120 });
    const [b] = await two;
    const [x] = await one;
    const held = await poked;
    return { x, b, held, pokes };
  },
  signals,
);

const timed = defineWorkflow(
  'it.waits.timed',
  async (ctx) => {
    const missed = await ctx.waitForSignal(first, { timeout: 1 });
    const caught = await ctx.waitForSignal(second, { timeout: 120 });
    return { missed, caught };
  },
  signals,
);

const twoSignals = defineWorkflow(
  'it.waits.two-signals',
  async (ctx) => {
    const won = await ctx.race({ one: ctx.waitForSignal(first), two: ctx.waitForSignal(second) });
    const [late] = await ctx.waitForSignal(first);
    return { winner: won.key, value: won.value, late };
  },
  signals,
);

const childOrSignal = defineWorkflow(
  'it.waits.child-or-signal',
  async (ctx) => {
    const won = await ctx.race({ work: ctx.child(child, { args: [600] }), go: ctx.waitForSignal(first) });
    return won.key;
  },
  signals,
);

const groupOrSignal = defineWorkflow(
  'it.waits.group-or-signal',
  async (ctx) => {
    const won = await ctx.race({
      kids: ctx.all([(m) => m.child(child, { args: [1] }), (m) => m.child(child, { args: [1] })]),
      go: ctx.waitForSignal(first),
    });
    return { winner: won.key, value: won.value };
  },
  { signals: [first, second, poke] },
);

const timerOrCondition = defineWorkflow(
  'it.waits.timer-or-condition',
  async (ctx) => {
    let pokes = 0;
    ctx.setSignalHandler(poke, () => {
      pokes++;
    });
    const won = await ctx.race({ late: ctx.sleep(600), ok: ctx.condition('two-pokes', () => pokes >= 2) });
    return { winner: won.key, pokes };
  },
  signals,
);

const timerBeatsCondition = defineWorkflow(
  'it.waits.timer-beats-condition',
  async (ctx) => {
    let pokes = 0;
    ctx.setSignalHandler(poke, () => {
      pokes++;
    });
    const won = await ctx.race({ soon: ctx.sleep(1), never: ctx.condition('never', () => pokes >= 100) });
    const [after] = await ctx.waitForSignal(second);
    return { winner: won.key, pokes, after };
  },
  signals,
);

const groupWithCondition = defineWorkflow(
  'it.waits.group-condition',
  async (ctx) => {
    let approved = false;
    ctx.setSignalHandler(first, (_value) => {
      approved = true;
    });
    return ctx.all([ctx.activity(echo, 'x'), ctx.condition('approved', () => approved)]);
  },
  signals,
);

/** Every place a condition that already holds can take beside a timer, a timed wait and an activity. */
const heldInGroups = defineWorkflow(
  'it.waits.held-in-groups',
  async (ctx) => {
    const results: string[] = [];
    for (const combinator of ['all', 'allSettled'] as const) {
      for (const position of [0, 1, 2]) {
        for (const kind of ['timer', 'condition', 'activity'] as const) {
          const other = () =>
            kind === 'timer' ? ctx.sleep(1) : kind === 'condition' ? ctx.condition('never', () => false, { timeout: 1 }) : ctx.activity(echo, 'x');
          const members: unknown[] = [other(), other()];
          members.splice(position, 0, ctx.condition('held', () => true));
          const settled = (await ctx[combinator](members as never[])) as unknown[];
          const values = combinator === 'all' ? settled : settled.map((entry) => (entry as { value?: unknown }).value);
          results.push(values.map((value) => (value === undefined ? 'fired' : String(value))).join(' '));
        }
      }
    }
    return results;
  },
  signals,
);

/** A run cancelled while it waits for a group whose first member already held. */
const heldThenCancelled = defineWorkflow(
  'it.waits.held-then-cancelled',
  async (ctx) => {
    const inScope = await ctx.cancellationScope(async (scope) => {
      ctx.setSignalHandler(poke, () => scope.cancel('poked'));
      return scope.all([scope.condition('held', () => true), scope.sleep(600), scope.sleep(601)]).then(
        () => 'finished',
        (error: unknown) => (error as Error).name,
      );
    });
    return { inScope, after: await ctx.activity(echo, 'after') };
  },
  signals,
);

/** Groups and selections called in a scope that was already cancelled. */
const afterCancellation = defineWorkflow(
  'it.waits.after-cancellation',
  async (ctx) => {
    const inScope = await ctx.cancellationScope(async (scope) => {
      ctx.setSignalHandler(poke, () => scope.cancel('poked'));
      const name = (error: unknown): string => (error as Error).name;
      const names = [await scope.sleep(600).then(() => 'slept', name)];
      names.push(await scope.all([scope.activity(echo, 'x'), scope.sleep(5)]).then(() => 'finished', name));
      names.push(...(await scope.allSettled([(m) => m.activity(echo, 'x'), scope.sleep(5)])).map((entry) => (entry.status === 'rejected' ? name(entry.reason) : 'finished')));
      names.push(await scope.race({ work: scope.activity(echo, 'x'), timer: scope.sleep(5) }).then((won) => won.key, name));
      names.push(await scope.any({ work: scope.activity(echo, 'x'), timer: scope.sleep(5) }).then((won) => won.key, name));
      return names;
    });
    return { inScope, after: await ctx.activity(echo, 'after') };
  },
  signals,
);

type Waiting = ScopeContext | WorkflowContext;

/** The waits a cancellation interrupts, each after a condition that already holds. */
const interrupted: Record<string, (context: Waiting) => PromiseLike<unknown>> = {
  timer: (context) => context.sleep(600),
  activity: (context) => context.activity(endless),
  child: (context) => context.child(child, { args: [600] }),
  signal: (context) => context.waitForSignal(first),
  condition: (context) => context.condition('open', () => false),
  'timed condition': (context) => context.condition('open', () => false, { timeout: 600 }),
};

async function afterHeld(context: Waiting, kind: string): Promise<string> {
  await context.condition('held', () => true);
  return Promise.resolve((interrupted[kind] as (context: Waiting) => PromiseLike<unknown>)(context)).then(
    () => 'finished',
    (error: unknown) => (error as Error).name,
  );
}

const scopeAfterHeld = defineWorkflow(
  'it.waits.scope-after-held',
  async (ctx, kind: string) => {
    const inScope = await ctx.cancellationScope(async (scope) => {
      ctx.setSignalHandler(other, () => undefined);
      ctx.setSignalHandler(poke, () => scope.cancel('poked'));
      return afterHeld(scope, kind);
    });
    return { inScope, after: await ctx.activity(echo, 'after') };
  },
  signals,
);

const runAfterHeld = defineWorkflow(
  'it.waits.run-after-held',
  async (ctx, kind: string) => {
    ctx.setSignalHandler(other, () => undefined);
    const ended = await afterHeld(ctx, kind);
    await ctx.activity(echo, ended);
    return ended;
  },
  signals,
);

type Steps = (ctx: WorkflowContext) => PromiseLike<unknown>;

/** What a run is about to wait for when its cancellation arrives. */
const nextSteps: Record<string, Steps> = {
  ...interrupted,
  'group with a timer': (ctx) => ctx.all([ctx.activity(echo, 'x'), ctx.sleep(600), ctx.sleep(700)]),
  'group of children': (ctx) => ctx.all([ctx.child(child, { args: [1] }), ctx.child(child, { args: [1] })]),
  race: (ctx) => ctx.race({ work: ctx.activity(echo, 'x'), timeout: ctx.sleep(600) }),
  'side effect, then a condition': async (ctx) => {
    await ctx.sideEffect(() => 'noted');
    await ctx.condition('open', () => false);
  },
};

const cancelledAhead = defineWorkflow('it.waits.cancelled-ahead', async (ctx, kind: string, first: boolean) => {
  try {
    if (!first) {
      await ctx.sleep(1);
    }
    await (nextSteps[kind] as Steps)(ctx);
  } catch (error) {
    await ctx.activity(echo, 'cleanup 1');
    await ctx.activity(echo, 'cleanup 2');
    throw error;
  }
  return 'finished';
});

/** Waits that settle within about a second, and the event that settles each. */
const settling: Record<string, [Steps, string]> = {
  activity: [(ctx) => ctx.activity(brief), 'ActivityCompleted'],
  timer: [(ctx) => ctx.sleep(1), 'TimerFired'],
  child: [(ctx) => ctx.child(child, { args: [1] }), 'ChildRunCompleted'],
  group: [(ctx) => ctx.all([ctx.activity(brief)]), 'ActivityCompleted'],
  race: [(ctx) => ctx.race({ work: ctx.activity(brief), timeout: ctx.sleep(600) }), 'SelectionResolved'],
  any: [(ctx) => ctx.any({ work: ctx.activity(brief), timeout: ctx.sleep(600) }), 'SelectionResolved'],
};

const overtaken = defineWorkflow(
  'it.waits.overtaken',
  async (ctx, kind: string, scoped: boolean) => {
    const wait = (settling[kind] as [Steps, string])[0];
    let seen = 'settled';
    try {
      if (scoped) {
        await ctx.cancellationScope(async (scope) => {
          ctx.setSignalHandler(poke, () => scope.cancel('stop'));
          await wait(scope);
        });
      } else {
        await wait(ctx);
      }
    } catch (error) {
      seen = (error as Error).name;
    }
    await ctx.activity(echo, 'cleanup 1');
    await ctx.activity(echo, 'cleanup 2');
    return seen;
  },
  signals,
);

/** Undoes a member of a cancelled group only if it saw that member finish. */
const undoing = defineWorkflow(
  'it.waits.undoing',
  async (ctx, scoped: boolean, look: 'never' | 'at once' | 'later') => {
    let finished = false;
    let started: PromiseLike<unknown> | undefined;
    const group: Steps = (at) => {
      const work = at.activity(brief);
      if (look === 'at once') {
        work.then(
          () => {
            finished = true;
          },
          () => undefined,
        );
      }
      started = work;
      return at.all([work, at.sleep(600)]);
    };
    try {
      if (scoped) {
        await ctx.cancellationScope(async (scope) => {
          ctx.setSignalHandler(poke, () => scope.cancel('stop'));
          await group(scope);
        });
      } else {
        await group(ctx);
      }
    } catch {
      if (look === 'later') {
        try {
          await started;
          finished = true;
        } catch {
          finished = false;
        }
      }
      if (finished) {
        await ctx.activity(echo, 'undo');
      }
    }
    await ctx.activity(echo, 'cleanup');
    return finished;
  },
  signals,
);

/** A worker's `fetch` that holds its first delivery of a cancellation back until `handle` has recorded an event of `type`. */
function deliveringAfter(handle: Handle, type: string, finish: () => void = () => undefined): typeof fetch {
  let held = 0;
  return async (input, init) => {
    if (/\/(cancellation-scopes\/prepare|deliver-cancellation)$/.test(String(input)) && held++ === 0) {
      finish();
      await opened(handle, type, 1);
    }
    return await fetch(input, init);
  };
}

let serverCapabilities: ServerCapabilities | undefined;

async function capabilities(): Promise<ServerCapabilities> {
  if (serverCapabilities === undefined) {
    const info = await control().request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
    serverCapabilities = (info['worker_protocol'] as Record<string, unknown>)['server_capabilities'] as ServerCapabilities;
  }
  return serverCapabilities;
}

async function replayRecorded(definition: WorkflowDefinition<readonly unknown[], unknown>, events: readonly HistoryEvent[], args: readonly unknown[] = []): Promise<void> {
  const result = await replay(definition, events, { input: args, capabilities: await capabilities(), decodePayload: (payload) => fromEnvelope(payload) });
  assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
  assert.notEqual(result.outcome, 'refused', JSON.stringify(result));
  assert.deepEqual(result.steps, [], 'replaying the recorded history sends nothing new');
}

type Handle = Awaited<ReturnType<ReturnType<typeof client>['start']>>;

async function count(handle: Handle, type: string): Promise<number> {
  return ((await handle.history()) as unknown as HistoryEvent[]).filter((event) => event.event_type === type).length;
}

/** Runs `definition`, lets `drive` signal it, and replays the recorded history. */
async function run(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  drive: (handle: Handle) => Promise<void>,
  extra: WorkflowDefinition<readonly unknown[], unknown>[] = [],
): Promise<{ result: unknown; events: HistoryEvent[] }> {
  const taskQueue = unique('ts-it-waits');
  return withWorker({ taskQueue, workflows: [definition, ...extra], activities }, async () => {
    await registered(taskQueue);
    const handle = await client().start(definition, { workflowId: unique('waits'), taskQueue });
    await drive(handle);
    const result = await handle.result({ signal: AbortSignal.timeout(60_000) });
    const events = (await handle.history()) as unknown as HistoryEvent[];
    await replayRecorded(definition, events);
    return { result, events };
  });
}

async function opened(handle: Handle, type: string, atLeast: number): Promise<void> {
  await eventually(async () => ((await count(handle, type)) >= atLeast ? true : undefined));
}

describe('signal and condition waits against a real Native Server', { skip }, () => {
  test('two signal waits and a condition open at once', async () => {
    const { result } = await run(several as never, async (handle) => {
      await opened(handle, 'ConditionWaitOpened', 1);
      await handle.signal(second, 'B');
      await opened(handle, 'ConditionWaitOpened', 2);
      await handle.signal(first, 'A');
      await opened(handle, 'ConditionWaitOpened', 3);
      await handle.signal(poke);
    });
    assert.deepEqual(result, { x: 'A', b: 'B', held: true, pokes: 1 });
  });

  test('a timed signal wait resolves with null on timeout, and with the signal in time', async () => {
    const { result, events } = await run(timed as never, async (handle) => {
      await opened(handle, 'SignalWaitOpened', 2);
      await handle.signal(second, 'in time');
    });
    assert.deepEqual(result, { missed: null, caught: ['in time'] });
    const timers = events.filter((event) => event.payload['timer_kind'] === 'signal_timeout').map((event) => event.event_type);
    assert.deepEqual(timers, ['TimerScheduled', 'TimerFired', 'TimerScheduled', 'TimerCancelled']);
  });

  test("two signals race; the loser's wait takes a later signal for the next wait", async () => {
    const { result, events } = await run(twoSignals as never, async (handle) => {
      await opened(handle, 'SignalWaitOpened', 2);
      await handle.signal(second, 'B');
      await opened(handle, 'SignalWaitOpened', 3);
      await handle.signal(first, 'A');
    });
    assert.deepEqual(result, { winner: 'two', value: ['B'], late: 'A' });
    assert.equal(events.find((event) => event.event_type === 'SelectionResolved')?.payload['operation_kind'], 'signal');
  });

  test('a signal wins a race against a child', async () => {
    const { result } = await run(
      childOrSignal as never,
      async (handle) => {
        await opened(handle, 'ChildRunStarted', 1);
        await handle.signal(first, 'go');
      },
      [child as never],
    );
    assert.equal(result, 'go');
  });

  test('a child group wins a race against a signal', async () => {
    const { result, events } = await run(groupOrSignal as never, async () => undefined, [child as never]);
    assert.deepEqual(result, { winner: 'kids', value: ['slept:1', 'slept:1'] });
    const resolved = events.find((event) => event.event_type === 'SelectionResolved');
    assert.equal(resolved?.payload['operation_kind'], 'group');
    assert.equal(resolved?.payload['member_size'], 2);
  });

  test('a condition reopened after a false wake wins a race against a timer', async () => {
    const { result } = await run(timerOrCondition as never, async (handle) => {
      await opened(handle, 'ConditionWaitOpened', 1);
      await handle.signal(poke);
      await opened(handle, 'ConditionWaitOpened', 2);
      await handle.signal(poke);
    });
    assert.deepEqual(result, { winner: 'ok', pokes: 2 });
  });

  test('a losing condition is not evaluated again after a timer wins', async () => {
    const { result } = await run(timerBeatsCondition as never, async (handle) => {
      await opened(handle, 'SelectionResolved', 1);
      await handle.signal(poke);
      await handle.signal(second, 'after');
    });
    assert.deepEqual(result, { winner: 'soon', pokes: 1, after: 'after' });
  });

  test('a condition is an all-group member', async () => {
    const { result } = await run(groupWithCondition as never, async (handle) => {
      await opened(handle, 'ActivityCompleted', 1);
      await handle.signal(first, 'yes');
    });
    assert.deepEqual(result, ['echo:x', true]);
  });

  test('a group waits for every member beside a condition that already holds', async () => {
    const { result } = await run(heldInGroups as never, async () => undefined);
    const expected: string[] = [];
    for (let combinator = 0; combinator < 2; combinator++) {
      for (const position of [0, 1, 2]) {
        for (const other of ['fired', 'false', 'echo:x']) {
          const values = [other, other];
          values.splice(position, 0, 'true');
          expected.push(values.join(' '));
        }
      }
    }
    assert.deepEqual(result, expected);
  });

  test('a scope is cancelled while its group waits beside a condition that already holds', async () => {
    const { result, events } = await run(heldThenCancelled as never, async (handle) => {
      await opened(handle, 'TimerScheduled', 2);
      await handle.signal(poke);
    });
    assert.deepEqual(result, { inScope: 'CancelledError', after: 'echo:after' });
    const delivered = events.find((event) => event.event_type === 'CancellationScopeDelivered');
    assert.equal(delivered?.payload['sequence_span'], 2);
  });

  test('groups and selections in a scope that was already cancelled settle with the cancellation', async () => {
    const { result, events } = await run(afterCancellation as never, async (handle) => {
      await opened(handle, 'TimerScheduled', 1);
      await handle.signal(poke);
    });
    assert.deepEqual(result, { inScope: ['CancelledError', 'CancelledError', 'CancelledError', 'CancelledError', 'CancelledError', 'AggregateError'], after: 'echo:after' });
    assert.equal(events.filter((event) => event.event_type === 'ActivityScheduled').length, 1);
  });

  test('a run or a scope is cancelled at a wait that follows a condition that already held', async () => {
    const taskQueue = unique('ts-it-waits');
    await withWorker({ taskQueue, workflows: [scopeAfterHeld, runAfterHeld, child], activities }, async () => {
      await registered(taskQueue);
      const cases = Object.keys(interrupted).flatMap((kind) => [false, true].map((woken) => ({ kind, woken })));
      await Promise.all(
        cases.map(async ({ kind, woken }) => {
          const name = `${kind}${woken ? ' after another signal' : ''}`;
          const scoped = await client().start(scopeAfterHeld, { workflowId: unique('waits'), taskQueue, args: [kind] });
          const whole = await client().start(runAfterHeld, { workflowId: unique('waits'), taskQueue, args: [kind] });
          const type = { timer: 'TimerScheduled', activity: 'ActivityStarted', child: 'ChildRunStarted', signal: 'SignalWaitOpened' }[kind] ?? 'ConditionWaitOpened';
          for (const handle of [scoped, whole]) {
            await opened(handle, type, 1);
            if (woken) {
              // It wakes an open condition, which still doesn't hold.
              await handle.signal(other);
              await opened(handle, 'SignalApplied', 1);
              if (type === 'ConditionWaitOpened') {
                await opened(handle, type, 2);
              }
            }
          }
          await scoped.signal(poke);
          await whole.requestCancellation('stop');
          assert.deepEqual(await scoped.result({ signal: AbortSignal.timeout(60_000) }), { inScope: 'CancelledError', after: 'echo:after' }, name);
          await eventually(async () => ((await count(whole, 'WorkflowCancelled')) + (await count(whole, 'WorkflowCompleted')) > 0 ? true : undefined), 60_000);
          const events = (await whole.history()) as unknown as HistoryEvent[];
          const at = events.findIndex((event) => event.event_type === 'CooperativeCancellationDelivered');
          const waited = events.slice(0, Math.max(at, 0)).filter((event) => event.event_type === type);
          assert.equal(events[at]?.payload['sequence'], waited.at(-1)?.payload['sequence'] ?? 'delivered', name);
          await replayRecorded(runAfterHeld as never, events, [kind]);
          await replayRecorded(scopeAfterHeld as never, (await scoped.history()) as unknown as HistoryEvent[], [kind]);
        }),
      );
    });
  });

  test('a run that is cancelled before its next step observes it there', async () => {
    const taskQueue = unique('ts-it-waits');
    const definitions = { taskQueue, workflows: [cancelledAhead, child], activities };
    const start = (first: boolean) =>
      Promise.all(
        Object.keys(nextSteps).map(async (kind) => ({ kind, first, handle: await client().start(cancelledAhead, { workflowId: unique('waits'), taskQueue, args: [kind, first] }) })),
      );
    const later = await start(false);
    await withWorker(definitions, async () => {
      await Promise.all(later.map(({ handle }) => opened(handle, 'TimerScheduled', 1)));
    });
    // No worker runs now, so each request comes before the run's next task.
    await Promise.all(later.map(({ handle }) => opened(handle, 'TimerFired', 1)));
    const runs = [...later, ...(await start(true))];
    await Promise.all(runs.map(({ handle }) => handle.requestCancellation('stop')));
    await withWorker(definitions, async () => {
      await Promise.all(
        runs.map(async ({ kind, first, handle }) => {
          const name = `${kind}, ${first ? 'before the first task' : 'between two steps'}`;
          await eventually(async () => ((await count(handle, 'WorkflowCancelled')) > 0 ? true : undefined), 60_000);
          const events = (await handle.history()) as unknown as HistoryEvent[];
          const delivered = events.find((event) => event.event_type === 'CooperativeCancellationDelivered');
          const at = (first ? 1 : 2) + (kind.startsWith('side effect') ? 1 : 0);
          assert.equal(delivered?.payload['sequence'], at, name);
          const cleanups = events.filter((event) => event.event_type === 'ActivityCompleted');
          assert.deepEqual(cleanups.map((event) => event.payload['sequence']), [at + 1, at + 2], name);
          await replayRecorded(cancelledAhead as never, events, [kind, first]);
        }),
      );
    });
  });

  test('a wait that settles while its cancellation is delivered replays as cancelled', async () => {
    const cases = Object.keys(settling).flatMap((kind) => [true, false].map((scoped) => ({ kind, scoped })));
    await Promise.all(
      cases.map(async ({ kind, scoped }) => {
        const name = `${kind}, ${scoped ? 'scope' : 'run'}`;
        const settles = (settling[kind] as [Steps, string])[1];
        const taskQueue = unique('ts-it-waits');
        const handle = await client().start(overtaken, { workflowId: unique('waits'), taskQueue, args: [kind, scoped] });
        const options = { taskQueue, workflows: [overtaken, child], activities, stickyCacheSize: 0, fetch: deliveringAfter(handle, settles) };
        await withWorker(options, async () => {
          await eventually(async () => ((await count(handle, 'ActivityScheduled')) + (await count(handle, 'TimerScheduled')) + (await count(handle, 'ChildWorkflowScheduled')) > 0 ? true : undefined));
          await (scoped ? handle.signal(poke) : handle.requestCancellation('stop'));
          await eventually(async () => ((await count(handle, 'WorkflowCompleted')) + (await count(handle, 'WorkflowCancelled')) > 0 ? true : undefined), 60_000).catch(() =>
            assert.fail(`${name} did not close`),
          );
        });
        const events = (await handle.history()) as unknown as HistoryEvent[];
        const settled = events.findIndex((event) => event.event_type === settles);
        const delivery = events.findIndex((event) => /^CancellationScopeDeliveryPrepared$|^CooperativeCancellationDelivered$/.test(event.event_type));
        assert.ok(settled > 0 && settled < delivery, `${name}: the outcome comes before the delivery in history`);
        await replayRecorded(overtaken as never, events, [kind, scoped]);
      }),
    );
  });

  const finishing = [true, false].flatMap((scoped) =>
    (['never', 'at once', 'later'] as const).flatMap((look) => [0, 100].map((stickyCacheSize) => ({ scoped, look, stickyCacheSize, name: `${scoped ? 'scope' : 'run'}, ${look}, cache ${stickyCacheSize}` }))),
  );

  /** Cancels an `undoing` run whose requests go through `send`, and returns the names of its cleanup steps. */
  async function cancelUndoing({ scoped, look, stickyCacheSize }: (typeof finishing)[number], send: (handle: Handle, finish: () => void) => typeof fetch): Promise<unknown[]> {
    const taskQueue = unique('ts-it-waits');
    const handle = await client().start(undoing, { workflowId: unique('waits'), taskQueue, args: [scoped, look] });
    let finish: () => void = () => undefined;
    const finished = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const work = implementActivity(brief, async (context) => {
      context.signal.addEventListener('abort', finish, { once: true });
      await finished;
      return 'done';
    });
    await withWorker({ taskQueue, workflows: [undoing], activities: [work, ...activities.slice(1)], stickyCacheSize, fetch: send(handle, finish) }, async () => {
      await opened(handle, 'ActivityStarted', 1);
      await (scoped ? handle.signal(poke) : handle.requestCancellation('stop'));
      await eventually(async () => ((await count(handle, 'WorkflowCompleted')) + (await count(handle, 'WorkflowCancelled')) > 0 ? true : undefined), 60_000);
    });
    const events = (await handle.history()) as unknown as HistoryEvent[];
    await replayRecorded(undoing as never, events, [scoped, look]);
    const steps = events.filter((event) => event.event_type === 'ActivityScheduled').map((event) => (event.payload['activity'] as { arguments: unknown }).arguments);
    return steps.slice(1).map((envelope) => (fromEnvelope(envelope) as unknown[])[0]);
  }

  /** Counts the history reads that follow a delivery and passes each to `answer`. */
  function readingAfter(deliver: typeof fetch, answer: (read: number, real: () => Promise<Response>) => Promise<Response>): { send: typeof fetch; reads: () => number } {
    let delivered = false;
    let reads = 0;
    const send: typeof fetch = async (input, init) => {
      if (delivered && /\/workflow-tasks\/[^/]+\/history$/.test(String(input))) {
        return await answer(++reads, () => deliver(input, init));
      }
      const response = await deliver(input, init);
      delivered ||= /\/(cancellation-scopes\/deliver|deliver-cancellation)$/.test(String(input));
      return response;
    };
    return { send, reads: () => reads };
  }

  test('a group member that finishes while the cancellation is delivered is seen once and for all', async () => {
    await Promise.all(
      finishing.map(async (shape) => {
        let reads = () => 0;
        const steps = await cancelUndoing(shape, (handle, finish) => {
          const reading = readingAfter(deliveringAfter(handle, 'ActivityCompleted', finish), (_, real) => real());
          reads = reading.reads;
          return reading.send;
        });
        assert.deepEqual(steps, shape.look === 'never' ? ['cleanup'] : ['undo', 'cleanup'], shape.name);
        assert.equal(reads(), shape.look === 'never' ? 0 : 1, `${shape.name}: history reads after the delivery`);
      }),
    );
  });

  test('a cancellation that overlaps no outcome reads no history', async () => {
    await Promise.all(
      finishing.map(async (shape) => {
        let reads = () => 0;
        const steps = await cancelUndoing(shape, () => {
          const reading = readingAfter(fetch, (_, real) => real());
          reads = reading.reads;
          return reading.send;
        });
        assert.deepEqual(steps, ['cleanup'], shape.name);
        // The Server's answer for a run doesn't say what the delivery cancelled.
        assert.equal(reads(), shape.scoped || shape.look === 'never' ? 0 : 1, `${shape.name}: history reads after the delivery`);
      }),
    );
  });

  test('a history read that fails or is slow after the delivery repeats no cleanup', async () => {
    const answers: Array<(read: number, real: () => Promise<Response>) => Promise<Response>> = [
      async (read, real) => (read === 1 ? new Response('{"reason":"unavailable"}', { status: 400 }) : await real()),
      async (read, real) => (read <= 3 ? await Promise.reject(new TypeError('fetch failed')) : await real()),
      async (read, real) => {
        if (read === 1) {
          await new Promise((resolve) => setTimeout(resolve, 12_000));
        }
        return await real();
      },
    ];
    await Promise.all(
      answers.flatMap((answer, index) =>
        finishing
          .filter(({ look }) => look !== 'never')
          .map(async (shape) => {
            const steps = await cancelUndoing(shape, (handle, finish) => readingAfter(deliveringAfter(handle, 'ActivityCompleted', finish), answer).send);
            assert.deepEqual(steps, ['undo', 'cleanup'], `${shape.name}, answer ${index}`);
          }),
      ),
    );
  });
});
