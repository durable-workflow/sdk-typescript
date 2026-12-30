// A workflow cancels a scope and opens another one without an await in between.
// Native can't open a scope in the task that requests a cancellation, so the
// new scope opens in the next task.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineQuery, defineSignal, defineWorkflow, replay, type ScopeContext, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');
const stop = defineSignal<[]>('test.stop');
const isCancelled = (error: unknown): string => (error instanceof CancelledError ? 'cancelled' : String(error));
const sent = (result: ActivationResult | undefined): string[] => (result?.steps ?? []).map((step) => (step.kind === 'command' ? step.command.type : step.route));
const define = (body: (ctx: WorkflowContext) => Promise<unknown>) => defineWorkflow('test.reopen', body, { signals: [stop] });

/** What Native does with a request: it reaches the open scopes inside. */
function passOn(history: History, parent: string): void {
  for (const { event_type, payload } of [...history.events]) {
    if (event_type === 'CancellationScopeOpened' && payload['parent_scope_id'] === parent) {
      history.propagateScopeRequest(String(payload['scope_id']), parent);
    }
  }
}

/** Completes the activities that are open. */
function finishOpen(history: History): void {
  const ended = history.events.filter(({ event_type }) => /^Activity(Completed|Cancelled)$/.test(event_type)).map(({ payload }) => payload['sequence']);
  for (const { event_type, payload } of [...history.events]) {
    if (event_type === 'ActivityScheduled' && !ended.includes(payload['sequence'])) {
      history.complete(payload['sequence'] as number, 'done');
    }
  }
}

async function replays(definition: ReturnType<typeof define>, history: History): Promise<void> {
  for (let length = 1; length <= history.events.length; length++) {
    if (['ScopeCancellationRequested', 'ConditionWaitSatisfied'].includes(String(history.events[length]?.event_type))) {
      continue; // recorded together with the event before it
    }
    const run = new WorkflowRun(definition, options({ routes: stubRoutes() }));
    const replayed = await run.activate(history.events.slice(0, length));
    run.dispose();
    assert.ok(['open', 'completed', 'failed'].includes(replayed.outcome), `${length} events: ${JSON.stringify(replayed)}`);
  }
}

describe('A scope opened right after scope.cancel()', () => {
  for (const mode of ['warm', 'cold'] as const) {
    test(`opens in the next task, after the cancelled scope, ${mode}`, async () => {
      const definition = define(async (ctx) => {
        let first: ScopeContext | undefined;
        await ctx.cancellationScope(async (scope) => {
          first = scope;
          await scope.activity(work, 'first');
        });
        first?.cancel('not needed any more');
        return await ctx.cancellationScope((scope) => scope.activity(work, 'next'));
      });
      const { results, history } = await drive(definition, [(h) => h.complete(2, 'first'), () => undefined, (h) => h.complete(5, 'next')], undefined, mode);
      assert.deepEqual(sent(results[1]), ['request_scope_cancellation']);
      assert.deepEqual(sent(results[2]), ['cancellation-scopes/open', 'schedule_activity']);
      const last = results.at(-1);
      assert.equal(last?.outcome === 'completed' ? last.result : last, 'next');
      await replays(definition, history);
    });

    test(`opens in the next task also if the workflow ends right behind it, so the run is open until then, ${mode}`, async () => {
      const definition = define(async (ctx) => {
        const first = await ctx.cancellationScope(async (scope) => scope);
        first.cancel('not needed any more');
        ctx.cancellationScope(async () => 'empty').ignore();
        return 'done';
      });
      const { results, history } = await drive(definition, [() => undefined], undefined, mode);
      assert.deepEqual(results.map(({ outcome }) => outcome), ['open', 'completed']);
      assert.deepEqual(sent(results[1]), ['cancellation-scopes/open', 'complete_workflow']);
      await replays(definition, history);
    });

    test(`opens in the next task, inside the cancelled scope, which is cancelled at its next wait, ${mode}`, async () => {
      const definition = define(async (ctx) => {
        const caught = await ctx
          .cancellationScope(async (outer) => {
            outer.cancel('stop');
            return await outer.cancellationScope(async (inner) => {
              await inner.sideEffect(() => 1);
              return await inner.activity(work, 'never');
            });
          })
          .catch(isCancelled);
        return [caught, await ctx.activity(work, 'cleanup')];
      });
      const { results, history } = await drive(definition, [() => undefined, (h) => h.complete(6, 'cleaned')], undefined, mode);
      assert.deepEqual(sent(results[0]), ['cancellation-scopes/open', 'request_scope_cancellation']);
      // Native offers no other task for the delivery, so everything happens in this one.
      assert.deepEqual(sent(results[1]), ['cancellation-scopes/open', 'cancellation-scopes/checkpoint', 'cancellation-scopes/deliver', 'schedule_activity']);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : last, ['cancelled', 'cleaned']);
      await replays(definition, history);
    });
    test(`a condition that is already true ends in that scope, and the next step is cancelled, ${mode}`, async () => {
      const definition = define(async (ctx) => {
        let at = 'condition';
        const inside = async (scope: ScopeContext): Promise<string> => {
          await scope.condition('true', () => true);
          at = 'activity';
          return await scope.activity(work, 'never');
        };
        const outer = async (scope: ScopeContext): Promise<string> => {
          scope.cancel('stop');
          return await scope.cancellationScope(inside);
        };
        return await ctx.cancellationScope(outer).catch((error: unknown) => `${at} ${isCancelled(error)}`);
      });
      const { results, history } = await drive(definition, [(h) => passOn(h, String(h.events.find(({ event_type }) => event_type === 'CancellationScopeOpened')?.payload['scope_id']))], undefined, mode);
      const checkpoint = results[1]?.steps.find((step) => step.kind === 'route' && step.route === 'cancellation-scopes/checkpoint');
      assert.deepEqual(checkpoint !== undefined && 'commands' in checkpoint ? checkpoint.commands.map(({ command }) => command.type) : null, ['open_condition_wait', 'resolve_condition_wait']);
      assert.equal(sent(results[1]).includes('schedule_activity'), false);
      const last = results.at(-1);
      assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'activity cancelled');
      await replays(definition, history);
    });

  }

  test('changes nothing for a scope that was opened before scope.cancel()', async () => {
    const definition = define((ctx) =>
      ctx
        .cancellationScope((outer) =>
          outer.cancellationScope(async (inner) => {
            outer.cancel('stop');
            await inner.sideEffect(() => 1);
            await inner.activity(work, 'sent');
          }),
        )
        .catch(isCancelled),
    );
    const { results, history } = await drive(definition, []);
    assert.deepEqual(sent(results[0]).slice(-3), ['request_scope_cancellation', 'record_side_effect', 'schedule_activity']);
    // Another attempt of a task of which history has only the request delivers it before the activity starts.
    const requested = history.events.findIndex((event) => event.event_type === 'ScopeCancellationRequested');
    const run = new WorkflowRun(definition, options({ routes: stubRoutes() }));
    assert.deepEqual(sent(await run.activate(history.events.slice(0, requested + 1))), ['cancellation-scopes/checkpoint', 'cancellation-scopes/deliver', 'complete_workflow']);
    run.dispose();
  });

  const refusal = async (definition: ReturnType<typeof define>, script: Array<(history: History) => unknown>): Promise<string> => {
    const { results } = await drive(definition, script, options());
    const last = results.at(-1);
    assert.equal(last?.outcome, 'refused', JSON.stringify(last));
    return last?.outcome === 'refused' ? last.refusal.message : '';
  };

  test('opens at once if that cancellation was requested before, because the workflow has nothing to request', async () => {
    const definition = define((ctx) =>
      ctx.cancellationScope(async (outer) => {
        await outer.activity(work, '1');
        outer.cancel('stop');
        await outer.cancellationScope((inner) => inner.activity(work, '2'));
      }),
    );
    // The activity ends and the run is cancelled before the workflow sees either.
    const { results, history } = await drive(definition, [
      (h) => {
        h.complete(2, 'one').requestRunCancellation('stop');
        passOn(h, 'root');
      },
    ]);
    assert.deepEqual(sent(results[1]), ['cancellation-scopes/open', 'cancellation-scopes/deliver', 'deliver-cancellation', 'fail_workflow']);
    await replays(definition, history);
  });

  test('is refused if a step that has to end a task comes before the next wait of the cancelled scope', async () => {
    const definition = define(async (ctx) => {
      await ctx.cancellationScope(async (outer) => {
        outer.cancel('stop');
        await outer.cancellationScope(async (inner) => {
          void ctx.signalExternalWorkflow('other', stop);
          await inner.activity(work, 'never');
        });
      });
    });
    assert.match(await refusal(definition, [() => undefined]), /signal_external_workflow was called after scope\.cancel\(\)/);
  });
});

describe('A replay without routes that reaches a scope', () => {
  const state = defineQuery<[], string>('test.state');
  const withoutRoutes = () => {
    const { routes: _, ...rest } = options();
    return rest;
  };
  const definition = defineWorkflow(
    'test.reopen',
    async (ctx) => {
      let at = 'activity';
      ctx.setQueryHandler(state, () => at);
      await ctx.activity(work, 'first');
      at = 'scope';
      await ctx.cancellationScope((scope) => scope.activity(work, 'second'));
      at = 'done';
    },
    { queries: [state] },
  );

  test('answers a query if history ends before the scope opened', async () => {
    const { history } = await drive(definition, []);
    history.complete(1, 'first');
    const run = new WorkflowRun(definition, withoutRoutes());
    const result = await run.activate(history.events);
    assert.deepEqual([result.outcome, sent(result)], ['open', []]);
    assert.deepEqual(run.query('test.state'), { found: true, value: 'scope' });
    run.dispose();
  });

  test('reports nondeterminism if history records another step there', async () => {
    const before = define(async (ctx) => {
      await ctx.activity(work, 'first');
      await ctx.sleep(5);
    });
    const { history } = await drive(before, [(h) => h.complete(1, 'first')]);
    const result = await replay(definition, history.events, withoutRoutes());
    assert.ok(result.outcome === 'nondeterminism', JSON.stringify(result));
    assert.deepEqual([result.nondeterminism.at_sequence, result.nondeterminism.recorded_event_type], [2, 'TimerScheduled']);
  });

  test('answers a query while a prepared delivery waits for an activity to stop', async () => {
    const cancelled = defineWorkflow(
      'test.reopen',
      async (ctx) => {
        let at = 'started';
        ctx.setQueryHandler(state, () => at);
        await ctx
          .cancellationScope((scope) => {
            ctx.setSignalHandler(stop, () => scope.cancel('stop'));
            at = 'scope';
            return scope.activity(work, 'slow');
          })
          .catch(() => {
            at = 'cancelled';
          });
        await ctx.activity(work, 'cleanup');
      },
      { queries: [state], signals: [stop] },
    );
    const { history } = await drive(cancelled, [(h) => h.signal('test.stop'), () => undefined]);
    const at = (type: string): number => history.events.findIndex((event) => event.event_type === type);
    const [prepared, delivered] = [at('CancellationScopeDeliveryPrepared'), at('CancellationScopeDelivered')];
    assert.ok(prepared > 0 && delivered > prepared);
    for (const [length, value] of [[prepared, 'scope'], [prepared + 1, 'scope'], [delivered, 'scope'], [delivered + 1, 'cancelled']] as const) {
      const run = new WorkflowRun(cancelled, withoutRoutes());
      const result = await run.activate(history.events.slice(0, length));
      assert.equal(result.outcome, 'open');
      assert.deepEqual(run.query('test.state'), { found: true, value }, `after ${length} events`);
      run.dispose();
    }
  });
});

test('a scope that Native cancelled as it opened keeps the request that the workflow sent for it', async () => {
  const definition = define(async (ctx) => {
    const caught = await ctx
      .cancellationScope(async (scope) => {
        await scope.condition('true', () => true);
        scope.cancel('not needed');
        await scope.activity(work, 'never');
      })
      .catch(isCancelled);
    return [caught, await ctx.cancellationShield(() => ctx.activity(work, 'cleanup'))];
  });
  const { results, history } = await drive(definition, [() => undefined, (h) => finishOpen(h)], undefined, 'warm');
  assert.deepEqual(sent(results[0]).slice(0, 4), ['cancellation-scopes/open', 'open_condition_wait', 'resolve_condition_wait', 'request_scope_cancellation']);
  // The worker sent its request before it could see that the run's cancellation had reached the scope.
  const opened = history.events.findIndex(({ event_type }) => event_type === 'CancellationScopeOpened');
  history.propagateScopeRequest(String(history.events[opened]?.payload['scope_id']), 'root');
  history.events.splice(opened + 1, 0, ...history.events.splice(-1));
  const run = new WorkflowRun(definition, options({ routes: stubRoutes() }));
  const replayed = await run.activate(history.events.map((event, index) => ({ ...event, sequence: index + 1 })));
  run.dispose();
  assert.deepEqual(replayed.outcome === 'completed' ? replayed.result : replayed, ['cancelled', 'done']);
});
