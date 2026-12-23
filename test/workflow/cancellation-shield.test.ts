// `ctx.cancellationShield()` holds the run's cancellation back while a cleanup
// or another part of the workflow that must finish runs.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');
const isCancelled = (error: unknown): string => (error instanceof CancelledError ? `cancelled ${error.scopeId === 'root' ? 'root' : 'scope'}` : String(error));

const activities = (history: History): unknown[] => history.events.filter((event) => event.event_type === 'ActivityScheduled').map((event) => event.payload['sequence']);
const deliveredAt = (history: History): unknown[] => history.events.filter((event) => event.event_type === 'CooperativeCancellationDelivered').map((event) => event.payload['sequence']);

const openings = (history: History) => history.events.filter((event) => event.event_type === 'CancellationScopeOpened');

/** Passes a request on to the scopes inside `parent`, except those that are shielded from it, as Native does. */
function passOn(history: History, parent: string): void {
  for (const { payload } of openings(history)) {
    if (payload['parent_scope_id'] === parent && payload['shield_parent'] !== true) {
      history.propagateScopeRequest(String(payload['scope_id']), parent);
      passOn(history, String(payload['scope_id']));
    }
  }
}

function cancelRun(history: History): void {
  history.requestRunCancellation('stop');
  passOn(history, 'root');
}

/** Drives `body` to its result and checks that every task's history replays. */
async function outcome(body: (ctx: WorkflowContext) => Promise<unknown>, turns: Array<(history: History) => void>, mode: 'warm' | 'cold'): Promise<{ result: unknown; history: History }> {
  const definition = defineWorkflow('test.shield', body);
  const { results, history } = await drive(definition, turns, undefined, mode);
  const last = results.at(-1);
  assert.equal(last?.outcome, 'completed', JSON.stringify(last));
  const run = new WorkflowRun(definition, options({ routes: stubRoutes() }));
  const replayed = await run.activate(history.events);
  run.dispose();
  assert.ok(replayed.outcome === 'completed' || replayed.outcome === 'open', JSON.stringify(replayed));
  return { result: last?.outcome === 'completed' ? last.result : undefined, history };
}

describe('ctx.cancellationShield()', () => {
  for (const mode of ['warm', 'cold'] as const) {
    test(`lets a cleanup after a cancelled scope run whole, ${mode}`, async () => {
      const { result, history } = await outcome(
        async (ctx) => {
          try {
            return await ctx.cancellationScope((scope) => scope.sleep(600));
          } catch (error) {
            return await ctx.cancellationShield(async () => [isCancelled(error), await ctx.activity(work, '1'), await ctx.activity(work, '2')]);
          }
        },
        [cancelRun, (h) => h.complete(3, 'one'), (h) => h.complete(4, 'two')],
        mode,
      );
      assert.deepEqual(result, ['cancelled scope', 'one', 'two']);
      assert.deepEqual(activities(history), [3, 4]);
      assert.deepEqual(deliveredAt(history), []);
    });

    test(`delivers the cancellation at the first wait after it, ${mode}`, async () => {
      const { result, history } = await outcome(
        async (ctx) => {
          const kept = await ctx.cancellationShield(async () => [await ctx.activity(work, '1'), await ctx.activity(work, '2')]);
          return [...kept, await ctx.activity(work, '3').catch(isCancelled), await ctx.activity(work, '4')];
        },
        [cancelRun, (h) => h.complete(1, 'one'), (h) => h.complete(2, 'two'), (h) => h.complete(4, 'four')],
        mode,
      );
      assert.deepEqual(result, ['one', 'two', 'cancelled root', 'four']);
      assert.deepEqual(activities(history), [1, 2, 4]);
      assert.deepEqual(deliveredAt(history), [3]);
    });

    test(`holds it back until the outer shield ends, also from a step started before, ${mode}`, async () => {
      const { result, history } = await outcome(
        async (ctx) => {
          const started = ctx.sleep(600);
          const kept = await ctx.cancellationShield(async () => {
            const inner = await ctx.cancellationShield(() => ctx.activity(work, 'inner'));
            return [inner, await ctx.activity(work, 'outer')];
          });
          return [...kept, await started.catch(isCancelled)];
        },
        [cancelRun, (h) => h.complete(2, 'one'), (h) => h.complete(3, 'two')],
        mode,
      );
      assert.deepEqual(result, ['one', 'two', 'cancelled root']);
      assert.deepEqual(deliveredAt(history), [1]);
    });
  }

  for (const mode of ['warm', 'cold'] as const) {
    test(`holds it back in a scope that is opened inside, ${mode}`, async () => {
      const { result, history } = await outcome(
        async (ctx) => {
          const kept = await ctx.cancellationShield(() =>
            ctx.cancellationScope((outer) => outer.cancellationScope(async (scope) => [await scope.activity(work, '1'), await scope.activity(work, '2')])),
          );
          return [...kept, await ctx.activity(work, '3').catch(isCancelled)];
        },
        [cancelRun, (h) => h.complete(3, 'one'), (h) => h.complete(4, 'two')],
        mode,
      );
      assert.deepEqual(result, ['one', 'two', 'cancelled root']);
      assert.deepEqual(openings(history).map((event) => event.payload['shield_parent']), [true, false]);
      assert.deepEqual(deliveredAt(history), [5]);
    });

    test(`a scope inside can still be cancelled by itself, ${mode}`, async () => {
      const stop = defineSignal<[]>('test.stop');
      const { result } = await outcome(
        async (ctx) =>
          await ctx.cancellationShield(async () => {
            const waited = await ctx
              .cancellationScope(async (scope) => {
                ctx.setSignalHandler(stop, () => {
                  scope.cancel('enough');
                });
                return await scope.sleep(600);
              })
              .catch(isCancelled);
            return [waited, await ctx.activity(work, '1')];
          }),
        [
          (h) => h.signal('test.stop'),
          () => undefined,
          (h) => h.complete(Number(activities(h)[0]), 'one'),
        ],
        mode,
      );
      assert.deepEqual(result, ['cancelled scope', 'one']);
    });
  }

  for (const mode of ['warm', 'cold'] as const) {
    test(`a scope inside passes its own cancellation on to a scope nested in it, unless a shield is between them, ${mode}`, async () => {
      const stop = defineSignal<[]>('test.stop');
      for (const between of [false, true]) {
        const { result, history } = await outcome(
          async (ctx) =>
            await ctx.cancellationShield(async () =>
              ctx
                .cancellationScope(async (outer) => {
                  ctx.setSignalHandler(stop, () => {
                    outer.cancel('enough');
                  });
                  const nested = () => outer.cancellationScope((inner) => inner.activity(work, '1')).catch(isCancelled);
                  return await (between ? ctx.cancellationShield(nested) : nested());
                })
                .catch(isCancelled),
            ),
          [
            (h) => h.signal('test.stop'),
            (h) => {
              passOn(h, String(openings(h)[0]?.payload['scope_id']));
            },
            ...(between ? [(h: History) => h.complete(3, 'one')] : []),
          ],
          mode,
        );
        assert.equal(result, between ? 'one' : 'cancelled scope');
        assert.deepEqual(openings(history).map((event) => event.payload['shield_parent']), [true, between]);
      }
    });
  }

  test('a scope opened after the shield is cancelled with the run', async () => {
    const { result, history } = await outcome(
      async (ctx) => {
        await ctx.cancellationShield(() => 7);
        return await ctx.cancellationScope((scope) => scope.sleep(600)).catch(isCancelled);
      },
      [cancelRun],
      'cold',
    );
    assert.equal(result, 'cancelled scope');
    assert.deepEqual(openings(history).map((event) => event.payload['shield_parent']), [false]);
  });

  test('follows a history in which 0.5.0 opened the scope like any other', async () => {
    const flow = (shielded: boolean) =>
      defineWorkflow('test.shield', async (ctx) => {
        const body = async () => [await ctx.cancellationScope((scope) => scope.activity(work, '1')).catch(isCancelled), await ctx.sleep(1).catch(isCancelled)];
        return await (shielded ? ctx.cancellationShield(body) : body());
      });
    // 0.5.0 opened it without shield_parent, as a workflow without a shield does.
    const { history } = await drive(flow(false), [cancelRun], undefined, 'cold');
    assert.deepEqual(openings(history).map((event) => event.payload['shield_parent']), [false]);
    const at = (type: string): number => history.events.findIndex((event) => event.event_type === type);
    for (const [length, delivers] of [
      [at('CooperativeCancellationRequested'), false],
      [at('CancellationScopeRequested') + 1, true],
      [at('CancellationScopeDelivered') + 1, false],
    ] as const) {
      assert.ok(length > 0);
      const run = new WorkflowRun(flow(true), options({ routes: stubRoutes() }));
      const replayed = await run.activate(history.events.slice(0, length));
      run.dispose();
      assert.equal(replayed.outcome, 'open', JSON.stringify(replayed));
      assert.equal(replayed.steps.some((step) => step.kind === 'route' && step.route === 'cancellation-scopes/deliver'), delivers, `${length} events`);
    }
  });

  test('passes on the result or the error of a function, and ends either way', async () => {
    const { result, history } = await outcome(
      async (ctx) => {
        const broke = await ctx.cancellationShield(() => Promise.reject(new Error('broke'))).catch((error: Error) => error.message);
        const threw = await ctx
          .cancellationShield((): string => {
            throw new Error('threw');
          })
          .catch((error: Error) => error.message);
        return [broke, threw, await ctx.cancellationShield(() => 7), await ctx.sleep(600).catch(isCancelled)];
      },
      [cancelRun],
      'cold',
    );
    assert.deepEqual(result, ['broke', 'threw', 7, 'cancelled root']);
    assert.deepEqual(deliveredAt(history), [1]);
  });

  test('added where a cancellation was already delivered is nondeterminism', async () => {
    const flow = (shielded: boolean) =>
      defineWorkflow('test.shield', async (ctx) => {
        try {
          return await ctx.cancellationScope((scope) => scope.sleep(600));
        } catch {
          const cleanUp = () => ctx.activity(work, 'clean').catch(() => ctx.activity(work, 'again'));
          return await (shielded ? ctx.cancellationShield(cleanUp) : cleanUp());
        }
      });
    const { history } = await drive(flow(false), [cancelRun], undefined, 'cold');
    assert.deepEqual(deliveredAt(history), [3]);
    const run = new WorkflowRun(flow(true), options({ routes: stubRoutes() }));
    const replayed = await run.activate(history.events);
    run.dispose();
    assert.equal(replayed.outcome, 'nondeterminism', JSON.stringify(replayed));
  });

  test('takes only a function', async () => {
    const { result } = await outcome(
      async (ctx) => {
        const timer = ctx.sleep(1);
        timer.catch(() => {});
        try {
          return await ctx.cancellationShield(timer as never);
        } catch (error) {
          return (error as Error).message;
        }
      },
      [],
      'cold',
    );
    assert.equal(result, 'ctx.cancellationShield(body) takes a function');
  });
});
