// A scope is cancelled while its steps run and the workflow waits somewhere
// else. The engine delivers the cancellation at the first of these steps, so
// that the Server stops them, and the workflow goes on where it is.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, type ScopeContext, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const step = defineActivity<[string], string>('test.step');
const abandoned = defineActivity<[string], string>('test.step', { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 60 });
const child = defineWorkflow('test.child', async () => 'child');
const stop = defineSignal<[]>('test.stop');

const started: Record<string, { start: (scope: ScopeContext) => PromiseLike<unknown>[]; at: string; span?: number }> = {
  'an activity': { start: (scope) => [scope.activity(step, 'a')], at: 'activity' },
  'a timer': { start: (scope) => [scope.sleep(600)], at: 'timer' },
  'a child': { start: (scope) => [scope.child(child)], at: 'child' },
  'a group': { start: (scope) => [scope.all([scope.activity(step, 'a'), scope.activity(step, 'b')])], at: 'parallel', span: 2 },
  'a race': { start: (scope) => [scope.race({ work: scope.activity(step, 'a'), limit: scope.sleep(600) })], at: 'activity' },
  'an activity behind an abandoned one': {
    start: (scope) => [scope.activity(abandoned, 'a'), scope.activity(step, 'b')],
    at: 'activity',
  },
};

describe('a scope cancelled while the workflow waits outside of it', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const by of ['the workflow', 'a signal'] as const) {
      for (const [name, { start, at, span }] of Object.entries(started)) {
        test(`${name}, cancelled by ${by}, ${mode}`, async () => {
          const definition = defineWorkflow(
            'test.started',
            async (ctx) => {
              let scope: ScopeContext | undefined;
              ctx.setSignalHandler(stop, () => scope?.cancel('enough'));
              await ctx.cancellationScope(async (inner) => {
                scope = inner;
                for (const item of start(inner)) {
                  void (item as ReturnType<ScopeContext['sleep']>).ignore();
                }
                await ctx.sleep(1);
                if (by === 'the workflow') {
                  inner.cancel('enough');
                }
              });
              return await ctx.activity(step, 'after');
            },
            { signals: [stop] },
          );
          const asked: Parameters<NonNullable<WorkflowTaskRoutes['deliverScope']>>[0][] = [];
          const routes: WorkflowTaskRoutes = {
            ...stubRoutes(),
            deliverScope: (request) => {
              asked.push(request);
              return { delivered: true };
            },
          };
          const timer = (h: History): number => h.events.findLast(({ event_type: type, payload }) => type === 'TimerScheduled' && payload['delay_seconds'] === 1)?.payload['sequence'] as number;
          const { results, history } = await drive(
            definition,
            [
              (h) => h.fire(timer(h)),
              (h) => (by === 'a signal' ? h.signal('test.stop') : undefined),
              () => undefined,
              () => undefined,
              (h) => h.complete(h.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number, 'done'),
            ],
            options({ routes }),
            mode,
          );
          const last = results.at(-1);
          assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), 'done');
          assert.deepEqual(asked.map(({ sequence, call_kind, sequence_span }) => [sequence, call_kind, sequence_span ?? 1]), [[2, at, span ?? 1]]);
          assert.equal((await replay(definition, history.events)).outcome, 'completed');
        });
      }
    }
  }

  test('a scope with abandoned steps only has nothing to stop', async () => {
    const definition = defineWorkflow('test.abandoned', async (ctx) => {
      await ctx.cancellationScope(async (scope) => {
        void scope.child(child, { cancellationPolicy: 'abandon' }).ignore();
        await ctx.sleep(1);
        scope.cancel('enough');
      });
      return await ctx.activity(step, 'after');
    });
    let asked = 0;
    const routes: WorkflowTaskRoutes = { ...stubRoutes(), deliverScope: () => ({ delivered: ++asked > 0 }) };
    const { results } = await drive(definition, [(h) => h.fire(3), (h) => h.complete(5, 'done')], options({ routes }));
    assert.equal(results.at(-1)?.outcome, 'completed');
    assert.equal(asked, 0);
  });

  for (const mode of ['warm', 'cold'] as const) {
    test(`a child that takes its time to stop doesn't hold the workflow up, ${mode}`, async () => {
      const definition = defineWorkflow('test.slow-child', async (ctx) => {
        await ctx.cancellationScope(async (scope) => {
          void scope.child(child, { cancellationPolicy: 'wait_cancellation_completed' }).ignore();
          await ctx.sleep(1);
          scope.cancel('enough');
        });
        return [await ctx.activity(step, 'first'), await ctx.activity(step, 'second')];
      });
      const history = new History({ whole: true });
      let stopped = false;
      const asked: number[] = [];
      const routes: WorkflowTaskRoutes = {
        ...stubRoutes(),
        deliverScope: (request) => {
          asked.push(request.sequence);
          history.meanwhile = (h) => (stopped ? h.deliverPrepared(request.scope_id) : h.prepareDelivery(request.scope_id, request));
          return { delivered: stopped };
        },
      };
      const latest = (h: History): number => h.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number;
      const { results } = await drive(
        definition,
        [
          (h) => h.fire(3),
          () => undefined,
          (h) => h.complete(latest(h), 'one'),
          (h) => {
            stopped = true;
            h.add('ChildRunCancelled', { sequence: 2 });
          },
          (h) => h.complete(latest(h), 'two'),
        ],
        options({ routes }),
        mode,
        undefined,
        history,
      );
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : JSON.stringify(results), ['one', 'two']);
      assert.ok(asked.length > 1 && asked.every((sequence) => sequence === 2), JSON.stringify(asked));
      assert.ok(history.events.some(({ event_type: type }) => type === 'CancellationScopeDelivered'));
      assert.equal((await replay(definition, history.events)).outcome, 'completed');
    });
  }

  /**
   * Runs `definition` cold in each task on a Server whose history grows while a
   * task runs. `deliver` answers a request, and `after` acts once a task is over.
   */
  const play = async (definition: Parameters<typeof replay>[0], history: History, deliver: (at: Parameters<NonNullable<WorkflowTaskRoutes['deliverScope']>>[0]) => boolean, after: (task: number) => void): Promise<string[]> => {
    let scopes = 0;
    const routes = {
      ...stubRoutes(),
      openScope: async (at: object) => {
        const scope = `scope-${String(++scopes)}`;
        history.record([{ kind: 'route', route: 'cancellation-scopes/open', scope_id: scope, ...at } as never]);
        return { scope_id: scope };
      },
      checkpoint: async (at: { commands: readonly object[] }) => {
        history.record(at.commands.map((entry) => ({ kind: 'command', ...entry })) as never);
      },
      deliverScope: async (at: Parameters<typeof deliver>[0]) => ({ delivered: deliver(at) }),
      recordedSince: (known: number) => history.events.slice(known),
    } as unknown as WorkflowTaskRoutes;
    const types = (): string[] => history.events.map(({ event_type: type }) => type);
    for (let task = 0; task < 12 && !types().includes('WorkflowCompleted'); task++) {
      const start = history.handOut();
      const run = new WorkflowRun(definition as never, options({ routes }));
      try {
        const result = await run.activate([...history.events], start);
        assert.ok(result.outcome === 'open' || result.outcome === 'completed', JSON.stringify(result));
        const known = (sequence: unknown): boolean => history.events.some(({ event_type: type, payload }) => /Scheduled$/.test(type) && payload['sequence'] === sequence);
        history.record(result.steps.filter((entry) => entry.kind === 'command' && !known(entry.sequence)));
      } finally {
        run.dispose();
      }
      after(task);
    }
    assert.equal(types().at(-1), 'WorkflowCompleted', types().join(' '));
    const replayed = await replay(definition, history.events);
    assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
    return types();
  };
  const latest = (history: History): number => history.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number;

  test('a step that ends just before the delivery opens the next scope, also on replay', async () => {
    const definition = defineWorkflow('test.overtaken', async (ctx) => {
      await ctx.cancellationScope(async (scope) => {
        void scope.sleep(600).ignore();
        await ctx.sleep(1);
        scope.cancel('enough');
      });
      await ctx.activity(step, 'first');
      return await ctx.cancellationScope((scope) => scope.activity(step, 'second'));
    });
    const history = new History();
    const types = await play(
      definition,
      history,
      (at) => {
        history.complete(latest(history), 'done');
        history.record([{ kind: 'route', route: 'cancellation-scopes/deliver', ...at } as never]);
        return true;
      },
      (task) => {
        if (task === 0) {
          history.fire(3);
        } else if (history.events.at(-1)?.event_type === 'ActivityScheduled' && history.events.some(({ event_type: type }) => type === 'CancellationScopeDelivered')) {
          history.complete(latest(history), 'done');
        }
      },
    );
    const prepared = types.indexOf('CancellationScopeDeliveryPrepared');
    assert.ok(types.indexOf('ActivityCompleted') < prepared && prepared < types.lastIndexOf('CancellationScopeOpened'), types.join(' '));
  });

  test('a step that ends just before the delivery leads to a side effect and to the cancelled step, also on replay', async () => {
    const definition = defineWorkflow('test.side-effect-behind', async (ctx) => {
      let held: PromiseLike<unknown> | undefined;
      await ctx.cancellationScope(async (scope) => {
        const running = scope.sleep(600);
        running.ignore();
        held = running;
        scope.cancel('enough');
      });
      await ctx.activity(step, 'first');
      await ctx.sideEffect(() => 1);
      return await Promise.resolve(held).catch((error: unknown) => (error as Error).name);
    });
    const history = new History();
    const types = await play(
      definition,
      history,
      (at) => {
        history.complete(latest(history), 'done');
        history.record([{ kind: 'route', route: 'cancellation-scopes/deliver', ...at } as never]);
        return true;
      },
      () => undefined,
    );
    const prepared = types.indexOf('CancellationScopeDeliveryPrepared');
    assert.ok(types.indexOf('ActivityCompleted') < prepared && prepared < types.indexOf('SideEffectRecorded'), types.join(' '));
  });

  test('a scope in the scope that waits for a child goes first', async () => {
    const definition = defineWorkflow('test.nested', async (ctx) => {
      await ctx
        .cancellationScope(async (outer) => {
          await outer.cancellationScope(async (inner) => {
            void inner.child(child, { cancellationPolicy: 'wait_cancellation_completed' }).ignore();
            await ctx.sleep(1);
            inner.cancel('the inner one');
          });
          await outer.activity(step, 'first');
          outer.cancel('the outer one');
          await outer.sleep(600);
        })
        .catch(() => undefined);
      return await ctx.activity(step, 'last');
    });
    const history = new History();
    const asked: string[] = [];
    const answered = new Set<number>();
    let waited = 0;
    let stopped = false;
    await play(
      definition,
      history,
      (at) => {
        const isInner = at.scope_id === 'scope-2';
        asked.push(`${isInner ? 'inner' : 'outer'} ${String(stopped)}`);
        if (isInner && !stopped) {
          history.prepareDelivery(at.scope_id, at);
        } else if (!isInner || !history.deliverPrepared(at.scope_id)) {
          history.record([{ kind: 'route', route: 'cancellation-scopes/deliver', ...at } as never]);
        }
        return !isInner || stopped;
      },
      (task) => {
        const requests = history.events.filter(({ event_type: type }) => type === 'CancellationScopeRequested').length;
        if (task === 0) {
          history.fire(4);
        } else if (requests === 2 && !stopped && ++waited > 1) {
          stopped = true;
          history.add('ChildRunCancelled', { sequence: 3 });
        } else if (asked.length > 0 && !answered.has(latest(history))) {
          answered.add(latest(history));
          history.complete(latest(history), 'done');
        }
      },
    );
    const outer = asked.indexOf('outer true');
    assert.ok(outer > 0 && !asked.includes('outer false') && asked.slice(0, outer).includes('inner true'), asked.join(', '));
  });
});
