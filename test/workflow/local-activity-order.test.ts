// Local activities beside steps that end in the same task. The first run goes
// on from them in the order in which the task sends them, which is the order of
// history, and a replay does the same. A task that is cancelled while a local
// activity runs ends right behind it.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineWorkflow, type LocalActivityReport, replay, type Step, type WorkflowContext, type WorkflowDefinition, type WorkflowTaskRoutes } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;
type Say = (what: string) => void;

const near = defineActivity<[], string>('test.near');
const work = defineActivity<[string], string>('test.work');
const note = defineSignal<[]>('test.note');
const kid = defineWorkflow('test.kid', async () => null);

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
  const routes: WorkflowTaskRoutes = {
    ...stubRoutes(),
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
          { script: [() => undefined, () => undefined], during: cancel },
        );
        assert.deepEqual(results.map(sent), [['1 record_local_activity'], ['2 open_condition_wait', '2 resolve_condition_wait'], ['deliver-cancellation', '4 schedule_activity']]);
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
          { script: [(h) => (cancel(h), h.fire(1)), () => undefined] },
        );
        assert.deepEqual(live(), ['near', 'cancelled']);
        assert.deepEqual(results.slice(1).map(sent), [
          [kind === 'timer' ? '2 start_timer' : '2 schedule_activity', '3 record_local_activity'],
          ['deliver-cancellation', '4 schedule_activity'],
        ]);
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
        { script: [(h) => (cancel(h), h.fire(1)), () => undefined] },
      );
      assert.deepEqual(live(), ['near', 'cancelled']);
      assert.deepEqual(sent(results[1]), ['2 start_timer', '3 start_timer', '4 record_local_activity']);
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
  const routes: WorkflowTaskRoutes = {
    ...stubRoutes(),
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
