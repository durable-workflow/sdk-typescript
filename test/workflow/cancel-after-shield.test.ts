// A workflow cancels its own scope, cleans up in a shield, and goes on in the
// scope. The Server offers one task for the delivery of the cancellation, and
// the shield used it up. So the next wait in the scope isn't started: the task
// that reaches it delivers the cancellation there.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineWorkflow, type HistoryEvent, replay, type ScopeContext, type WorkflowContext, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, options } from './support.ts';

const work = defineActivity<[string], string>('work');
const go = defineSignal('go');
const kid = defineWorkflow('kid', async () => 'kid');
type Wait = (scope: ScopeContext, ctx: WorkflowContext) => PromiseLike<unknown>;

const sent = ({ steps }: ActivationResult): string[] => steps.map((step) => `${step.kind === 'route' ? step.route : step.command.type} ${'sequence' in step ? (step.sequence ?? '') : ''}`.trim());

/** Cancels a scope that is open, runs `cleanup` in a shield, and then waits in the scope. */
const workflow = (wait: Wait, cleanup: (ctx: WorkflowContext) => PromiseLike<unknown> = (ctx) => ctx.activity(work, 'refund')) =>
  defineWorkflow(
    'test.after-shield',
    async (ctx) =>
      await ctx
        .cancellationScope(async (scope) => {
          scope.cancel('no longer wanted');
          await ctx.cancellationShield(() => cleanup(ctx));
          await wait(scope, ctx);
          return 'went on';
        })
        .catch((error: unknown) => (error instanceof CancelledError ? 'cancelled' : error)),
    { signals: [go] },
  );

/** Every prefix of the history that ends a task replays. */
async function replays(definition: ReturnType<typeof workflow>, events: HistoryEvent[], from: number): Promise<void> {
  for (let length = from; length <= events.length; length++) {
    if (['CancellationScopeDelivered', 'ScopeCancellationRequested', 'CancellationScopeRequested'].includes(String(events[length]?.event_type))) {
      continue; // recorded together with the event before it
    }
    const run = new WorkflowRun(definition, options({ routes: stubRoutes() }));
    const result = await run.activate(events.slice(0, length));
    run.dispose();
    assert.ok(['open', 'completed'].includes(result.outcome), `${length} events: ${JSON.stringify(result)}`);
  }
}

describe('The next wait in a cancelled scope after a shield', () => {
  const waits: Array<[name: string, wait: Wait, kind: string, span?: number]> = [
    ['an activity', (scope) => scope.activity(work, 'next'), 'activity'],
    ['a timer', (scope) => scope.sleep(3600), 'timer'],
    ['a child workflow', (scope) => scope.child(kid), 'child'],
    ['a signal', (scope) => scope.waitForSignal(go), 'signal'],
    ['a condition', (scope) => scope.condition('never', () => false), 'condition'],
    ['a group', (scope) => scope.all([scope.activity(work, '1'), scope.sleep(3600)]), 'parallel', 2],
    ['a race', (scope) => scope.race({ work: scope.activity(work, '1'), timeout: scope.sleep(3600) }), 'parallel', 2],
  ];
  for (const [name, wait, kind, span] of waits) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`${name}, ${mode}: the cancellation arrives instead`, async () => {
        const definition = workflow(wait);
        const { results, history } = await drive(definition, [(h) => h.complete(3, 'refunded')], undefined, mode);
        assert.deepEqual(sent(results[0] as ActivationResult), ['cancellation-scopes/open 1', 'request_scope_cancellation 2', 'schedule_activity 3']);
        const last = results[1] as Extract<ActivationResult, { outcome: 'completed' }>;
        assert.equal(last.result, 'cancelled', JSON.stringify(last));
        assert.deepEqual(last.steps[0], { kind: 'route', route: 'cancellation-scopes/deliver', scope_id: 'scope-1', sequence: 4, call_kind: kind, ...(span === undefined ? {} : { sequence_span: span }) });
        assert.deepEqual(sent(last).slice(1), ['complete_workflow']);
        await replays(definition, history.events, 1);
      });
    }
  }

  test('steps before the wait are sent first', async () => {
    const definition = workflow(async (scope) => {
      await scope.sideEffect(() => 'noted');
      await scope.sleep(3600);
    });
    const { results, history } = await drive(definition, [(h) => h.complete(3, 'refunded')]);
    assert.deepEqual(sent(results[1] as ActivationResult), ['cancellation-scopes/checkpoint', 'cancellation-scopes/deliver 5', 'complete_workflow']);
    await replays(definition, history.events, 1);
  });

  test('a step before the wait that ends a task is sent with the wait, as before', async () => {
    const definition = workflow(async (scope, ctx) => {
      ctx.signalExternalWorkflow('other', go).ignore();
      await scope.sleep(3600);
    });
    const { results } = await drive(definition, [(h) => h.complete(3, 'refunded')]);
    assert.deepEqual(sent(results[1] as ActivationResult), ['signal_external_workflow 4', 'start_timer 5']);
  });

  // The step that the workflow waits for runs already. No other task comes for the delivery before it ends.
  const local = async (ctx: WorkflowContext, label: string): Promise<unknown> => await ctx.localActivity(work, label);
  const befores: Array<[name: string, before: (ctx: WorkflowContext) => PromiseLike<unknown> | void, ran: string[]]> = [
    ['a local activity', (ctx) => local(ctx, 'one'), ['one']],
    ['two local activities', async (ctx) => [await local(ctx, 'one'), await local(ctx, 'two')], ['one', 'two']],
    ['a side effect', (ctx) => ctx.sideEffect(() => 'noted'), []],
    ['a memo', (ctx) => ctx.upsertMemo({ noted: true }), []],
    ['a started activity', (ctx) => void ctx.activity(work, 'more').ignore(), []],
    ['a condition that is true', (ctx) => ctx.condition('true', () => true), []],
    ['a race with a condition that is true', (ctx) => ctx.race({ now: ctx.condition('true', () => true), later: ctx.sleep(3600) }), []],
    ['a local activity and a condition that is true', async (ctx) => [await local(ctx, 'one'), await ctx.condition('true', () => true)], ['one']],
  ];
  for (const [name, before, expected] of befores) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`${name} before a wait for a step that runs already: the cancellation arrives in the same task, ${mode}`, async () => {
        const definition = defineWorkflow('test.open-step', async (ctx) => {
          let open: PromiseLike<unknown> | undefined;
          const scope = await ctx.cancellationScope(async (inner) => {
            open = inner.child(kid);
            return inner;
          });
          await ctx.sleep(1);
          await ctx.cancellationShield(async () => {
            scope.cancel('no longer wanted');
            await ctx.sleep(1);
          });
          await before(ctx);
          return await Promise.resolve(open).catch((error: unknown) => (error instanceof CancelledError ? 'cancelled' : error));
        });
        const ran: unknown[] = [];
        const routes: WorkflowTaskRoutes = {
          ...stubRoutes(),
          runLocalActivity: async ({ arguments: args }) => {
            ran.push(...args);
            return { outcome: 'completed', result: 'ok', attempts: [{ attempt_id: `a${ran.length}`, attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }] };
          },
        };
        const { results, history } = await drive(definition, [(h) => h.fire(3), (h) => h.fire(5)], options({ routes }), mode);
        const last = results[2] as Extract<ActivationResult, { outcome: 'completed' }>;
        assert.equal(last.result, 'cancelled', JSON.stringify(results));
        assert.deepEqual(sent(last).slice(-3), ['cancellation-scopes/checkpoint', 'cancellation-scopes/deliver 2', 'complete_workflow']);
        assert.deepEqual(ran, expected);
        assert.equal((await replay(definition, history.events)).outcome, 'completed');
      });
    }
  }

  for (const mode of ['warm', 'cold'] as const) {
    test(`a condition that is true before the wait in the scope is sent first, ${mode}`, async () => {
      const definition = workflow(async (scope) => {
        await scope.condition('true', () => true);
        await scope.sleep(3600);
      });
      const { results, history } = await drive(definition, [(h) => h.complete(3, 'refunded')], undefined, mode);
      assert.deepEqual(sent(results[1] as ActivationResult), ['cancellation-scopes/checkpoint', 'cancellation-scopes/deliver 5', 'complete_workflow']);
      assert.equal((await replay(definition, history.events)).outcome, 'completed');
    });

    test(`a condition that is true before a wait outside: the scope's step stops in the same task, ${mode}`, async () => {
      const definition = defineWorkflow('test.left-behind', async (ctx) => {
        const scope = await ctx.cancellationScope(async (inner) => {
          inner.child(kid).ignore();
          return inner;
        });
        await ctx.sleep(1);
        await ctx.cancellationShield(async () => {
          scope.cancel('no longer wanted');
          await ctx.sleep(1);
        });
        await ctx.condition('true', () => true);
        await ctx.sleep(3600);
      });
      const { results, history } = await drive(definition, [(h) => h.fire(3), (h) => h.fire(5)], undefined, mode);
      assert.deepEqual(sent(results[2] as ActivationResult), ['cancellation-scopes/checkpoint', 'cancellation-scopes/deliver 2']);
      const again = await replay(definition, history.events);
      assert.deepEqual([again.outcome, again.steps], ['open', []], JSON.stringify(again));
    });
  }

  // The workflow goes on from the condition before the delivery, as a replay does.
  for (const mode of ['warm', 'cold'] as const) {
    test(`a condition that is true, then a new wait in the scope beside a running step: the cancellation arrives at the wait, ${mode}`, async () => {
      const definition = defineWorkflow('test.behind-condition', async (ctx) => {
        await ctx
          .cancellationScope(async (scope) => {
            scope.child(kid).ignore();
            await ctx.sleep(1);
            scope.cancel('no longer wanted');
            await ctx.cancellationShield(() => ctx.sleep(1));
            await ctx.condition('true', () => true);
            await scope.sleep(3600);
          })
          .catch((error: unknown) => assert.ok(error instanceof CancelledError));
        await ctx.activity(work, 'after');
      });
      const { results, history } = await drive(definition, [(h) => h.fire(3), (h) => h.fire(5), () => undefined], undefined, mode);
      assert.deepEqual(sent(results[2] as ActivationResult), ['cancellation-scopes/checkpoint', 'cancellation-scopes/deliver 7', 'schedule_activity 8']);
      assert.equal(results[3]?.outcome, 'open', JSON.stringify(results[3]));
      const again = await replay(definition, history.events);
      assert.deepEqual([again.outcome, again.steps], ['open', []], JSON.stringify(again));
    });
  }

  // `cancel()` can only be sent by the end of a task, so the steps before it can't go by themselves.
  for (const mode of ['warm', 'cold'] as const) {
    test(`a scope that is cancelled while its step runs: the step starts, and the cancellation arrives at it, ${mode}`, async () => {
      const definition = workflow((scope) =>
        scope.cancellationScope(async (inner) => {
          const step = inner.activity(work, 'next');
          inner.cancel('changed our mind');
          return await step;
        }),
      );
      const { results, history } = await drive(definition, [(h) => h.complete(3, 'refunded'), () => undefined], undefined, mode);
      assert.deepEqual(results.slice(1).map(sent), [
        ['cancellation-scopes/open 4', 'schedule_activity 5', 'request_scope_cancellation 6'],
        ['cancellation-scopes/deliver 5', 'complete_workflow'],
      ]);
      await replays(definition, history.events, 1);
    });
  }

  test('a history where the wait began replays as before', async () => {
    const definition = workflow((scope) => scope.sleep(3600));
    const { history } = await drive(definition, []);
    // What 0.7.0 recorded: the timer started, and the cancellation arrived when it had ended.
    history.complete(3, 'refunded').record([{ kind: 'command', sequence: 4, command: { type: 'start_timer', delay_seconds: 3600, cancellation_scope_id: 'scope-1' } }]);
    const open = await replay(definition, history.events);
    assert.deepEqual([open.outcome, open.steps], ['open', []]);
    history.fire(4).record([{ kind: 'route', route: 'cancellation-scopes/deliver', scope_id: 'scope-1', sequence: 4, call_kind: 'timer' }]);
    const closed = await replay(definition, history.events);
    assert.equal(closed.outcome === 'completed' ? closed.result : JSON.stringify(closed), 'cancelled');
  });
});

test('a worker that takes over sends no step again when the next scope waits for another task', async () => {
  const definition = defineWorkflow('test.scopes-in-a-row', async (ctx) => {
    const cutShort = (): PromiseLike<unknown> =>
      ctx
        .cancellationScope(async (scope) => {
          scope.cancel('enough');
          await ctx.sideEffect(() => 'noted');
        });
    await cutShort();
    await cutShort();
    await cutShort();
    await ctx.sleep(5);
  });
  const expected = [
    ['cancellation-scopes/open 1', 'request_scope_cancellation 2', 'record_side_effect 3'],
    ['cancellation-scopes/open 4', 'request_scope_cancellation 5', 'record_side_effect 6'],
    ['cancellation-scopes/open 7', 'request_scope_cancellation 8', 'record_side_effect 9', 'start_timer 10'],
  ];
  for (const mode of ['warm', 'cold'] as const) {
    const { results } = await drive(definition, [() => undefined, () => undefined], undefined, mode);
    assert.deepEqual(results.map(sent), expected, mode);
  }
});

test('steps behind a scope that waits for the next task wait with it, so a replay finds the same order', async () => {
  const definition = defineWorkflow('test.scopes-in-branches', async (ctx) => {
    const branch = async (cleanup: () => PromiseLike<unknown>): Promise<void> => {
      await ctx.cancellationScope(async (scope) => {
        scope.cancel('enough');
        await ctx.cancellationShield(cleanup);
      });
    };
    const first = branch(async () => {
      await ctx.sideEffect(() => 'noted');
      await ctx.activity(work, 'refund');
    });
    await Promise.all([first, branch(() => ctx.sideEffect(() => 'noted'))]);
    return 'done';
  });
  const { results, history } = await drive(definition, [() => undefined], undefined, 'cold');
  assert.deepEqual(results.map(sent), [
    ['cancellation-scopes/open 1', 'request_scope_cancellation 2', 'record_side_effect 3'],
    ['cancellation-scopes/open 4', 'request_scope_cancellation 5', 'record_side_effect 6', 'schedule_activity 7'],
  ]);
  const again = await replay(definition, history.events);
  assert.deepEqual([again.outcome, again.steps], ['open', []], JSON.stringify(again));
});

describe('A workflow whose code changed before several cancelled scopes in a row', () => {
  const definition = (first: (ctx: WorkflowContext) => PromiseLike<unknown>) =>
    defineWorkflow('test.scopes-in-a-row', async (ctx) => {
      for (const body of [first, () => ctx.sideEffect(() => 'noted'), () => ctx.sideEffect(() => 'noted')]) {
        await ctx.cancellationScope(async (scope) => {
          scope.cancel('enough');
          await body(ctx);
        });
      }
    });
  const changes: Array<[string, (ctx: WorkflowContext) => PromiseLike<unknown>, string]> = [
    ['a step removed', async () => undefined, 'the workflow opened a cancellation scope at sequence 3, where history records SideEffectRecorded'],
    ['another step', (ctx) => ctx.cancellationShield(() => ctx.sleep(1)), 'the workflow scheduled a 1-second timer at sequence 3, where history records SideEffectRecorded'],
  ];
  for (const [name, first, message] of changes) {
    test(`${name}: is nondeterministic, and nothing is sent`, async () => {
      const { history } = await drive(definition((ctx) => ctx.sideEffect(() => 'noted')), []);
      const routes = stubRoutes();
      const result = await new WorkflowRun(definition(first), options({ routes })).activate(history.events);
      assert.equal(result.outcome === 'nondeterminism' ? result.nondeterminism.message : JSON.stringify(result), message);
      assert.deepEqual([result.steps, routes.opened], [[], 0]);
    });
  }
});
