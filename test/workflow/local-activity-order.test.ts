// Local activities beside steps that end in the same task. The first run goes
// on from them in the order in which the task sends them, which is the order of
// history, and a replay does the same. A task that is cancelled while a local
// activity runs ends right behind it.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineServiceOperation, defineSignal, defineWorkflow, type LocalActivityReport, replay, type ScopeContext, type Step, type WorkflowContext, type WorkflowDefinition, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { drive, History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;
type Say = (what: string) => void;

const near = defineActivity<[], string>('test.near');
const work = defineActivity<[string], string>('test.work');
const note = defineSignal<[]>('test.note');
const kid = defineWorkflow('test.kid', async () => null);
const service = defineServiceOperation<[], string>('test', 'desk', 'open');

/** What one task sends: a command as `sequence type`, a route by its name. */
function sent(result: ActivationResult | undefined): string[] {
  const name = (step: Step): string => (step.kind === 'route' ? step.route : `${String(step.sequence ?? step.command['sequence'] ?? '')} ${step.command.type}`.trim());
  return (result?.steps ?? []).map(name);
}

interface Seen {
  /** What the workflow did, in the last run of its code. */
  readonly live: () => readonly string[];
  readonly results: ActivationResult[];
  /** How often the local activity ran. */
  readonly ran: () => number;
}

/** Drives `body` through `script` and checks that a replay of the history goes the same way. */
async function check(
  mode: 'warm' | 'cold',
  body: (ctx: WorkflowContext, say: Say) => Promise<unknown>,
  { script = [], during }: { script?: Array<(history: History) => unknown>; during?: (history: History) => unknown },
): Promise<Seen> {
  const runs: string[][] = [];
  const definition = defineWorkflow(
    'test.order',
    async (ctx) => {
      const order: string[] = [];
      runs.push(order);
      try {
        await body(ctx, (what) => order.push(what));
      } catch (error) {
        if (!(error instanceof CancelledError)) {
          throw error;
        }
        order.push('cancelled');
        await ctx.activity(work, 'cleanup');
        throw error;
      }
    },
    { signals: [note] },
  ) as Definition;
  let history: History | undefined;
  let happens = during;
  let ran = 0;
  const routes: Partial<WorkflowTaskRoutes> = {
    async runLocalActivity(request): Promise<LocalActivityReport> {
      ran++;
      await new Promise((resolve) => setImmediate(resolve));
      const events = (history as History).events;
      const before = events.length;
      happens?.(history as History);
      happens = undefined;
      const cancelled = request.shielded !== true && events.slice(before).some(({ event_type }) => event_type === 'CooperativeCancellationRequested');
      return { outcome: 'completed', result: 'near', attempts: [{ attempt_id: 'a1', attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }], ...(cancelled ? { cancelled } : {}) };
    },
  };
  const driven = await drive(definition, script, options({ routes }), mode, (created) => {
    history = created;
  });
  const live = runs.at(-1) as string[];
  const again = await replay(definition, driven.history.events);
  assert.deepEqual(again.steps, [], JSON.stringify(again));
  assert.equal(again.outcome, driven.results.at(-1)?.outcome, JSON.stringify(again));
  assert.deepEqual(runs.at(-1), live, 'a replay goes another way');
  return { live: () => live, results: driven.results, ran: () => ran };
}

const cancel = (history: History): unknown => history.requestRunCancellation('stop');

for (const mode of ['warm', 'cold'] as const) {
  describe(`a local activity beside a condition that is already true (${mode})`, () => {
    for (const [what, during] of [
      ['a signal arrives', (h: History) => h.signal('test.note')],
      ['a started child ends', (h: History) => h.childCompleted(1, null)],
      ['nothing happens', () => undefined],
    ] as const) {
      for (const first of ['near', 'ready'] as const) {
        test(`ends in the order of the calls, ${first} first, while ${what}`, async () => {
          const { live, results } = await check(
            mode,
            async (ctx, say) => {
              ctx.child(kid).ignore();
              await ctx.sleep(1);
              const calls = {
                near: () => ctx.localActivity(near).then(() => say('near')),
                ready: () => ctx.condition('ready', () => true).then(() => say('ready')),
              };
              await Promise.all([calls[first](), calls[first === 'near' ? 'ready' : 'near']()]);
              await ctx.activity(work, 'next');
            },
            { script: [(h) => h.fire(2), () => undefined], during },
          );
          assert.deepEqual(live(), first === 'near' ? ['near', 'ready'] : ['ready', 'near']);
          assert.equal(sent(results[1]).at(-1), '5 schedule_activity');
        });
      }
    }

    test('ends before a condition that the workflow awaits first', async () => {
      const { live } = await check(
        mode,
        async (ctx, say) => {
          const started = ctx.localActivity(near).then(() => say('near'));
          await ctx.condition('ready', () => true);
          say('ready');
          await started;
          await ctx.sleep(1);
        },
        { script: [() => undefined], during: (h) => h.signal('test.note') },
      );
      assert.deepEqual(live(), ['near', 'ready']);
    });
  });

  describe(`a run that is cancelled while a local activity runs (${mode})`, () => {
    for (const [name, body] of [
      ['in Promise.all', (ctx: WorkflowContext) => Promise.all([ctx.localActivity(near), ctx.condition('ready', () => true)])],
      [
        'started before it',
        async (ctx: WorkflowContext) => {
          const started = ctx.localActivity(near);
          await ctx.condition('ready', () => true);
          await started;
        },
      ],
    ] as const) {
      test(`sends nothing of a true condition behind it, ${name}`, async () => {
        const { live, results, ran } = await check(
          mode,
          async (ctx) => {
            await body(ctx);
            await ctx.sleep(60);
          },
          { script: [() => undefined], during: cancel },
        );
        assert.deepEqual(results.map(sent), [['1 record_local_activity'], ['cancellation-scopes/checkpoint', 'deliver-cancellation', '4 schedule_activity']]);
        assert.deepEqual(live(), ['cancelled']);
        assert.equal(ran(), 1);
      });
    }

    test('sends neither the end of the workflow nor a step behind it, and the next task does', async () => {
      const { results, ran } = await check(
        mode,
        async (ctx) => {
          ctx.localActivity(near).ignore();
          ctx.child(kid, { parentClosePolicy: 'abandon' }).ignore();
        },
        { script: [() => undefined], during: cancel },
      );
      assert.equal(results[0]?.outcome, 'open');
      assert.deepEqual(results.map(sent), [['1 record_local_activity'], ['2 start_child_workflow', 'complete_workflow']]);
      assert.equal(ran(), 1);
    });
  });

  describe(`a run that was cancelled before a local activity (${mode})`, () => {
    for (const first of ['near', 'ready'] as const) {
      test(`doesn't start it, and a true condition beside it is sent with its outcome, ${first} first`, async () => {
        const { live, results, ran } = await check(
          mode,
          async (ctx, say) => {
            await ctx.cancellationShield(() => ctx.sleep(1));
            const calls = { near: () => ctx.localActivity(near), ready: () => ctx.condition('ready', () => true).then(() => say('ready')) };
            await Promise.all([calls[first](), calls[first === 'near' ? 'ready' : 'near']()]);
          },
          { script: [(h) => (cancel(h), h.fire(1)), () => undefined] },
        );
        assert.equal(ran(), 0);
        assert.ok(!results.flatMap(sent).some((step) => step.endsWith('record_local_activity')), JSON.stringify(results.map(sent)));
        assert.ok(live().includes('cancelled'));
      });
    }

    for (const kind of ['timer', 'activity'] as const) {
      test(`gets the cancellation behind it, at a ${kind} that a shield started before`, async () => {
        const { live, results, ran } = await check(
          mode,
          async (ctx, say) => {
            const started = await ctx.cancellationShield(async () => {
              await ctx.sleep(1);
              const step = kind === 'timer' ? ctx.sleep(60) : ctx.activity(work, 'started');
              step.ignore();
              await ctx.localActivity(near);
              say('near');
              return { step };
            });
            await started.step;
          },
          { script: [(h) => (cancel(h), h.fire(1))] },
        );
        assert.deepEqual(live(), ['near', 'cancelled']);
        assert.deepEqual(results.slice(1).map(sent), [['cancellation-scopes/checkpoint', 'cancellation-scopes/checkpoint', 'deliver-cancellation', '4 schedule_activity']]);
        assert.equal(ran(), 1);
      });
    }

    test('has the outcome recorded before the cancellation arrives at a step behind another one', async () => {
      const { live, results } = await check(
        mode,
        async (ctx, say) => {
          const started = await ctx.cancellationShield(async () => {
            await ctx.sleep(1);
            ctx.sleep(30).ignore();
            const step = ctx.sleep(60);
            step.ignore();
            await ctx.localActivity(near);
            say('near');
            return { step };
          });
          await started.step;
        },
        { script: [(h) => (cancel(h), h.fire(1))] },
      );
      assert.deepEqual(live(), ['near', 'cancelled']);
      assert.deepEqual(sent(results[1]), ['cancellation-scopes/checkpoint', 'cancellation-scopes/checkpoint', 'deliver-cancellation', '5 schedule_activity']);
    });
  });
}

test('a worker that takes over a task sends nothing again when the run is cancelled during a local activity before a scope', async () => {
  const definition = defineWorkflow('test.takeover', async (ctx) => {
    ctx.localActivity(near).ignore();
    ctx.localActivity(near).ignore();
    await ctx.cancellationScope((scope) => scope.sleep(60));
  }) as Definition;
  const history = new History();
  let ran = 0;
  const routes: Partial<WorkflowTaskRoutes> = {
    async runLocalActivity(): Promise<LocalActivityReport | null> {
      if (++ran === 2) {
        return null; // the worker stops
      }
      if (ran === 3) {
        cancel(history);
      }
      return { outcome: 'completed', result: 'near', attempts: [{ attempt_id: 'a1', attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }], ...(ran === 3 ? { cancelled: true } : {}) };
    },
  };
  const { results } = await drive(definition, [() => undefined], options({ routes }), 'cold', undefined, history);
  assert.deepEqual(results.map(sent), [['1 record_local_activity'], ['2 record_local_activity']]);
});

describe('a condition of a race ends, and a local activity runs behind it', () => {
  // The Server can refuse the end of the condition, so it's recorded before the activity runs, with every step before it.
  const steps: Array<[type: string, take: (ctx: WorkflowContext, before: { scope: ScopeContext; race: ReturnType<WorkflowContext['race']> }) => void]> = [
    ['request_scope_cancellation', (_, { scope }) => scope.cancel('enough')],
    ['cancel_selection_operation', (_, { race }) => race.cancelLosers().ignore()],
    ['signal_external_workflow', (ctx) => ctx.signalExternalWorkflow('other', note).ignore()],
    ['start_service_operation', (ctx) => ctx.startServiceOperation(service).ignore()],
  ];
  for (const [type, take] of steps) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`${type} in the signal handler that makes it true, ${mode}`, async () => {
        const definition = defineWorkflow(
          'test.behind-step',
          async (ctx) => {
            let gone = false;
            const scope = await ctx.cancellationScope(async (opened) => {
              opened.sleep(600).ignore();
              return opened;
            });
            const race = ctx.race({ quick: ctx.activity(work, 'quick'), limit: ctx.sleep(600) });
            await race;
            ctx.setSignalHandler(note, () => {
              take(ctx, { scope, race });
              gone = true;
            });
            const { key } = await ctx.race({ child: ctx.child(kid), gone: ctx.condition('gone', () => gone) });
            return [key, await ctx.localActivity(near)];
          },
          { signals: [note] },
        ) as Definition;
        const order: string[] = [];
        const history = new History();
        const { checkpoint } = history.routes();
        const routes: Partial<WorkflowTaskRoutes> = {
          checkpoint: (request) => {
            order.push(...request.commands.map((command) => command.type));
            return checkpoint?.(request);
          },
          runLocalActivity: async () => {
            order.push('runs');
            return { outcome: 'completed', result: 'near', attempts: [{ attempt_id: 'a1', attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }] };
          },
        };
        const { results } = await drive(definition, [(h) => h.complete(3, 'quick').resolve(3), (h) => h.signal('test.note')], options({ routes }), mode, undefined, history);
        assert.deepEqual(order, [type, 'resolve_condition_wait', 'runs']);
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['gone', 'near']);
        assert.equal((await replay(definition, history.events)).outcome, 'completed');
      });
    }
  }
});

describe('what happens while a local activity runs', () => {
  /** Runs `body` with routes that record at once, as the Server does, and checks that a replay goes the same way. */
  async function play(body: (ctx: WorkflowContext, say: Say) => Promise<unknown>, { script, during, after }: { script: Array<(history: History) => unknown>; during: (history: History) => unknown; after?: (history: History) => unknown }): Promise<string[]> {
    const runs: string[][] = [];
    const definition = defineWorkflow(
      'test.meanwhile',
      async (ctx) => {
        const order: string[] = [];
        runs.push(order);
        ctx.setSignalHandler(note, () => void order.push('note'));
        await body(ctx, (what) => order.push(what));
      },
      { signals: [note] },
    ) as Definition;
    const history = new History({ whole: true });
    let ran = 0;
    const routes = history.routes({
      async runLocalActivity(): Promise<LocalActivityReport> {
        await new Promise((resolve) => setImmediate(resolve));
        if (++ran === 1) {
          during(history);
        }
        return { outcome: 'completed', result: 'near', attempts: [{ attempt_id: 'a1', attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }] };
      },
    });
    const run = new WorkflowRun(definition, options());
    let live: string[] = [];
    for (const next of [...script, () => undefined]) {
      const start = history.handOut();
      const result = await run.activate(history.events.slice(), start, routes);
      assert.ok(result.outcome === 'open' || result.outcome === 'completed', JSON.stringify(result));
      if (history.events.at(-1)?.event_type === 'CooperativeCancellationDelivered') {
        after?.(history);
      }
      history.record(result.steps.filter(({ kind }) => kind === 'command'));
      live = [...(runs[0] as string[])];
      const again = await replay(definition, history.events);
      // A replay already sees what happened during the task, so it can be further on.
      assert.ok(again.outcome === 'open' || again.outcome === 'completed', JSON.stringify(again));
      assert.deepEqual((runs.at(-1) as string[]).slice(0, live.length), live, 'a replay goes another way');
      if (result.outcome === 'completed') {
        break;
      }
      next(history);
    }
    run.dispose();
    return live;
  }

  // The task that ran the local activity delivers the cancellation, and doesn't know that the step has ended.
  for (const place of ['a scope', 'the workflow itself']) {
    test(`a step ends that the cancelled run then awaits in ${place}: it is cancelled there, also in a replay`, async () => {
      const live = await play(
        async (ctx, say) => {
          const step = ctx.activity(work, 'started');
          step.ignore();
          await ctx.cancellationShield(async () => {
            await ctx.sleep(1);
            await ctx.localActivity(near);
          });
          try {
            await (place === 'a scope' ? ctx.cancellationScope(async () => await step) : step);
            say('done');
          } catch (error) {
            say(error instanceof CancelledError ? 'cancelled' : String(error));
          }
        },
        { script: [(h) => (cancel(h), h.fire(2)), () => undefined], during: (h) => h.complete(1, 'done') },
      );
      assert.deepEqual(live, ['cancelled']);
    });
  }

  test('a step that ends right after the delivery gives the cancellation, also in a replay that has read its end', async () => {
    const live = await play(
      async (ctx, say) => {
        const step = ctx.activity(work, 'started');
        step.ignore();
        await ctx.cancellationShield(() => ctx.sleep(1));
        await Promise.all([ctx.localActivity(near), ctx.condition('ready', () => true).then(() => say('condition'))]).catch(() => say('cancelled'));
        await step.then(() => say('step'), () => say('step cancelled'));
      },
      { script: [(h) => (cancel(h), h.fire(2)), () => undefined], during: () => undefined, after: (h) => h.complete(1, 'done') },
    );
    assert.deepEqual(live, ['cancelled', 'step cancelled']);
  });

  test('signals that arrive before a scope opens in the next task are handled before a local activity in front of the scope ends', async () => {
    const live = await play(
      async (ctx, say) => {
        const first = await ctx.cancellationScope(async (scope) => scope);
        first.cancel('enough');
        const started = ctx.localActivity(near).then(() => say('near'));
        await ctx.cancellationScope(async (scope) => {
          say('scope');
          await started;
          await scope.sleep(60);
        });
      },
      { script: [(h) => h.signal('test.note'), (h) => h.signal('test.note')], during: () => undefined },
    );
    assert.ok(live.includes('near') && live.includes('note'), JSON.stringify(live));
  });

  test('signals that arrive before a scope opens in the next task are handled before the steps in it', async () => {
    const live = await play(
      async (ctx, say) => {
        const first = await ctx.cancellationScope(async (scope) => scope);
        first.cancel('enough');
        await ctx.cancellationScope(async (scope) => {
          await ctx.sideEffect(() => 1);
          say('side effect');
          await scope.sleep(60);
        });
      },
      { script: [(h) => h.signal('test.note'), (h) => h.signal('test.note')], during: () => undefined },
    );
    assert.deepEqual(live, ['note', 'side effect', 'note']);
  });
});

describe('a step in front of a local activity', () => {
  const kinds: Array<[string, (ctx: WorkflowContext) => unknown, string[]]> = [
    ['a search attribute', (ctx) => ctx.upsertSearchAttributes({ Stage: 'new' }), ['upsert_search_attributes']],
    ['a memo', (ctx) => ctx.upsertMemo({ stage: 'new' }), ['upsert_memo']],
    ['a timer', (ctx) => ctx.sleep(60).ignore(), ['start_timer']],
    ['an activity', (ctx) => ctx.activity(work, 'x').ignore(), ['schedule_activity']],
    ['a child workflow', (ctx) => ctx.child(kid).ignore(), ['start_child_workflow']],
    ['a service call', (ctx) => ctx.serviceOperation(service).ignore(), ['start_service_operation']],
    ['a new condition that already holds', (ctx) => ctx.condition('ready', () => true), ['open_condition_wait', 'resolve_condition_wait']],
    ['a local activity', (ctx) => ctx.localActivity(near), []],
    ['a side effect', (ctx) => ctx.sideEffect(() => 1), []],
    ['a patch', (ctx) => ctx.patched('fix'), []],
  ];
  for (const [what, step, first] of kinds) {
    test(`is ${first.length > 0 ? 'recorded before it runs' : 'sent with it'}: ${what}`, async () => {
      const recorded: string[][] = [];
      let before = -1;
      let history: History | undefined;
      const definition = defineWorkflow('test.front', async (ctx) => {
        await step(ctx);
        await ctx.localActivity(near);
        await ctx.sleep(1);
      });
      await drive(
        definition as Definition,
        [],
        options({
          routes: {
            checkpoint: async (request) => {
              recorded.push(request.commands.map(({ type }) => type));
              await history?.routes().checkpoint?.(request);
            },
            async runLocalActivity(): Promise<LocalActivityReport> {
              before = recorded.length;
              return { outcome: 'completed', result: 'near', attempts: [{ attempt_id: 'a1', attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }] };
            },
          },
        }),
        'warm',
        (created) => {
          history = created;
        },
      );
      assert.deepEqual(recorded, first.length > 0 ? [first] : []);
      assert.equal(before, recorded.length);
    });
  }
});
