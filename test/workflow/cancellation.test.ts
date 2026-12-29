// Cancellation scopes and cooperative run cancellation in the replay engine:
// the scope-opening checkpoint, delivery boundaries (an activity, a parallel
// group, a selection handle), held and released deliveries, the run's own
// cooperative cancellation, scoped member admission, and cold replay of each
// recorded history.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  CancelledError,
  defineActivity,
  defineSignal,
  defineWorkflow,
  replay,
  type ScopeCancelOptions,
  type ScopeContext,
  type Step,
  type WorkflowContext,
  type WorkflowDefinition,
  type WorkflowTaskRoutes,
  withActivityOptions,
} from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const a = defineActivity<[], string>('test.a');
const b = defineActivity<[], string>('test.b');
const stop = defineSignal<[]>('test.stop');

function workflow(run: (ctx: WorkflowContext) => Promise<unknown>) {
  return defineWorkflow('test.cancellation', run, { signals: [stop, defineSignal<[]>('test.never')] }) as WorkflowDefinition<readonly unknown[], unknown>;
}

function names(steps: readonly Step[]): string[] {
  return steps.map((step) => (step.kind === 'route' ? step.route : step.command.type));
}

function result(outcome: ActivationResult | undefined): unknown {
  assert.ok(outcome !== undefined);
  assert.equal(outcome.outcome, 'completed', JSON.stringify(outcome));
  return outcome.outcome === 'completed' ? outcome.result : undefined;
}

function outcome(error: unknown): string {
  return error instanceof CancelledError ? `cancelled:${String(error.reason)}` : `other:${String(error)}`;
}

/** Replays the recorded history cold and checks it sends nothing new. */
async function replaysClean(definition: WorkflowDefinition<readonly unknown[], unknown>, history: History): Promise<void> {
  const replayed = await replay(definition, history.events);
  assert.notEqual(replayed.outcome, 'nondeterminism', JSON.stringify(replayed));
  assert.notEqual(replayed.outcome, 'refused', JSON.stringify(replayed));
  assert.deepEqual(replayed.steps, []);
}

/** A workflow whose scope a `stop` signal cancels while `body` awaits. */
function cancelledBySignal(body: (scope: ScopeContext) => PromiseLike<unknown>) {
  return workflow(async (ctx) => {
    let current: ScopeContext | null = null;
    ctx.setSignalHandler(stop, () => current?.cancel('stop'));
    const inScope = await ctx.cancellationScope(async (scope) => {
      current = scope;
      return body(scope);
    });
    const cleanup = await ctx.activity(b);
    return { inScope, cleanup };
  });
}

describe('cancellation scopes', () => {
  test('cancel() sends the time for the cleanup, and replay takes the recorded one', async () => {
    const cancelling = (cancel: ScopeCancelOptions | undefined) =>
      workflow(async (ctx) => {
        const tick = ctx.sleep(5);
        return await ctx.cancellationScope(async (scope) => {
          const work = scope.activity(a);
          await tick;
          scope.cancel('tick', cancel);
          return work.then(() => 'finished', outcome);
        });
      });
    const variants = [undefined, {}, { cleanupTimeoutSeconds: 300 }, { cleanupTimeoutSeconds: 3_600 }];
    for (const recorded of variants) {
      const { results, history } = await drive(cancelling(recorded), [(h) => h.fire(1), () => undefined], options({ routes: stubRoutes() }));
      const request = results.flatMap((task) => task.steps).find((step) => step.kind === 'command' && step.command.type === 'request_scope_cancellation');
      assert.deepEqual(request?.kind === 'command' ? { ...request.command, scope_id: 'x' } : null, {
        type: 'request_scope_cancellation',
        scope_id: 'x',
        reason: 'tick',
        ...(recorded?.cleanupTimeoutSeconds === undefined ? {} : { cleanup_timeout_seconds: recorded.cleanupTimeoutSeconds }),
      });
      for (const changed of variants) {
        await replaysClean(cancelling(changed), history);
      }
    }
  });

  test('cancel() refuses a time for the cleanup that the Server would refuse', async () => {
    for (const cleanupTimeoutSeconds of [0, -1, 1.5, 3_601, Number.NaN, '300' as unknown as number]) {
      const definition = workflow((ctx) =>
        ctx.cancellationScope(async (scope) => {
          try {
            scope.cancel('tick', { cleanupTimeoutSeconds });
          } catch (error) {
            return String(error);
          }
          return 'accepted';
        }),
      );
      const { results } = await drive(definition, [], options({ routes: stubRoutes() }));
      assert.match(String(result(results.at(-1))), /TypeError: cleanupTimeoutSeconds is a whole number of seconds from 1 to 3600/);
    }
  });

  test('a scope opened after other commands in the same task checkpoints them first', async () => {
    const routes = stubRoutes();
    const definition = workflow(async (ctx) => {
      const tick = ctx.sleep(5);
      const inScope = await ctx.cancellationScope(async (scope) => {
        const work = scope.activity(a);
        await tick;
        scope.cancel('tick');
        return work.then(() => 'finished', outcome);
      });
      return inScope;
    });
    const { results, history } = await drive(definition, [(h) => h.fire(1), () => undefined], options({ routes }));
    assert.equal(routes.checkpoints, 1);
    const first = results[0]?.steps ?? [];
    assert.deepEqual(names(first), ['cancellation-scopes/checkpoint', 'cancellation-scopes/open', 'schedule_activity']);
    assert.deepEqual(first[0], {
      kind: 'route',
      route: 'cancellation-scopes/checkpoint',
      checkpoint_id: 'ts:scope-prefix:1',
      start_sequence: 1,
      commands: [{ sequence: 1, command: { type: 'start_timer', delay_seconds: 5 } }],
    });
    assert.equal(first[1]?.kind === 'route' && 'sequence' in first[1] ? first[1].sequence : null, 2);
    assert.deepEqual(names(results[1]?.steps ?? []), ['request_scope_cancellation']);
    assert.deepEqual(names(results[2]?.steps ?? []), ['cancellation-scopes/deliver', 'complete_workflow']);
    assert.equal(result(results[2]), 'cancelled:tick');
    await replaysClean(definition, history);
  });

  test('a repeated task leaves out of the checkpoint what an earlier attempt committed', async () => {
    const definition = workflow(async (ctx) => {
      const first = ctx.sleep(5);
      const one = await ctx.cancellationScope(async (scope) => {
        await scope.sleep(1);
        return 'one';
      });
      await first;
      return one;
    });
    const attempt = async (record: (history: History) => void) => {
      const routes = stubRoutes();
      const { results } = await drive(definition, [], options({ routes }), 'warm', record);
      return { routes, steps: results[0]?.steps ?? [], result: results[0] };
    };
    const fresh = await attempt(() => undefined);
    assert.deepEqual(names(fresh.steps), ['cancellation-scopes/checkpoint', 'cancellation-scopes/open', 'start_timer']);

    // The checkpoint was recorded, and its answer was lost or the scope was not opened.
    const checkpointed = await attempt((history) => void history.record(fresh.steps.slice(0, 1)));
    assert.equal(checkpointed.routes.checkpoints, 0);
    assert.deepEqual(names(checkpointed.steps), ['cancellation-scopes/open', 'start_timer']);
    assert.deepEqual(checkpointed.steps, fresh.steps.slice(1));

    // The scope was opened too, and the completion was lost.
    const opened = await attempt((history) => void history.record(fresh.steps.slice(0, 2)));
    assert.equal(opened.routes.checkpoints + opened.routes.opened, 0);
    assert.deepEqual(names(opened.steps), ['start_timer']);
  });

  test('a scope cancelled while the workflow awaits a race is delivered at the selection handle', async () => {
    const definition = cancelledBySignal((scope) => scope.race({ work: scope.activity(a), tick: scope.sleep(60) }).then(() => 'finished', outcome));
    const { results, history } = await drive(definition, [(h) => h.signal('test.stop'), () => undefined, (h) => h.complete(6, 'B')]);
    assert.deepEqual(names(results[1]?.steps ?? []), ['request_scope_cancellation']);
    const delivery = results[2]?.steps ?? [];
    // The request took sequence 4; the handle takes 5 and the cleanup 6.
    assert.deepEqual(delivery[0], {
      kind: 'route',
      route: 'cancellation-scopes/deliver',
      scope_id: 'scope-1',
      sequence: 5,
      call_kind: 'selection_handle',
      operation_sequence: 2,
      operation_sequence_span: 2,
    });
    assert.deepEqual(names(delivery), ['cancellation-scopes/deliver', 'schedule_activity']);
    assert.equal(delivery[1]?.kind === 'command' ? delivery[1].sequence : null, 6);
    assert.deepEqual(result(results[3]), { inScope: 'cancelled:stop', cleanup: 'B' });
    await replaysClean(definition, history);
  });

  test('a scope cancelled while the workflow awaits a group is delivered at the parallel boundary', async () => {
    const definition = cancelledBySignal((scope) => scope.all([scope.activity(a), scope.sleep(60)]).then(() => 'finished', outcome));
    const { results, history } = await drive(definition, [(h) => h.signal('test.stop'), () => undefined, (h) => h.complete(5, 'B')]);
    assert.deepEqual(results[2]?.steps[0], { kind: 'route', route: 'cancellation-scopes/deliver', scope_id: 'scope-1', sequence: 2, call_kind: 'parallel', sequence_span: 2 });
    assert.deepEqual(result(results[3]), { inScope: 'cancelled:stop', cleanup: 'B' });
    await replaysClean(definition, history);
  });

  test('a scoped signal wait is delivered at the signal boundary', async () => {
    const definition = cancelledBySignal((scope) => scope.waitForSignal(defineSignal<[]>('test.never')).then(() => 'signalled', outcome));
    const { results, history } = await drive(definition, [(h) => h.signal('test.stop'), () => undefined, (h) => h.complete(4, 'B')]);
    const delivery = results[2]?.steps[0];
    assert.equal(delivery?.kind === 'route' && 'call_kind' in delivery ? delivery.call_kind : null, 'signal');
    assert.deepEqual(result(results[3]), { inScope: 'cancelled:stop', cleanup: 'B' });
    await replaysClean(definition, history);
  });

  test('a delivery the Server holds (an activity has not acknowledged its stop) sends nothing and is retried next task', async () => {
    const routes: WorkflowTaskRoutes = { ...stubRoutes(), deliverScope: () => ({ delivered: false }) };
    const waited = withActivityOptions(a, { cancellationPolicy: 'wait_cancellation_completed' });
    const definition = cancelledBySignal((scope) => scope.activity(waited).then(() => 'finished', outcome));
    const { results } = await drive(definition, [(h) => h.signal('test.stop'), () => undefined], options({ routes }));
    const held = results[2] as ActivationResult;
    assert.equal(held.outcome, 'open');
    assert.deepEqual(held.steps, []);
  });

  test("a replay behind a run's delivery that overtook another outcome doesn't ask for it again", async () => {
    const waited = withActivityOptions(a, { cancellationPolicy: 'wait_cancellation_completed' });
    let asked = 0;
    const definition = workflow(async (ctx) => {
      try {
        return await ctx.all([ctx.activity(waited), ctx.activity(b)]);
      } catch (error) {
        assert.ok(error instanceof CancelledError, String(error));
        return await ctx.activity(b);
      }
    });
    const history = new History({ whole: true });
    const routes: WorkflowTaskRoutes = {
      ...stubRoutes(),
      deliverRunCancellation: () => {
        asked++;
        return { delivered: asked > 1 };
      },
    };
    const script = [
      (h: History) => {
        h.requestRunCancellation('stop').fail(2, 'no');
      },
      // The Server fenced the activity when it held the delivery, and its worker has stopped.
      (h: History) => {
        h.add('ActivityCancelled', { sequence: 1, activity_type: 'test.a', workflow_command_id: h.runCancellation }).add('ActivityCancellationAcknowledged', { sequence: 1 });
      },
      (h: History) => {
        h.complete(3, 'cleaned');
      },
    ];
    const { results } = await drive(definition, script, options({ routes }), 'cold', undefined, history);
    const last = results.at(-1);
    assert.deepEqual([last?.outcome, last?.outcome === 'completed' && last.result], ['completed', 'cleaned'], JSON.stringify(results));
    assert.equal(asked, 2); // held once, then delivered
  });

  test('activity cancellation policies are sent with the call, and abandon needs a schedule-to-close timeout', async () => {
    assert.throws(() => defineActivity('test.abandoned', { cancellationPolicy: 'abandon' }), /scheduleToCloseTimeout/);
    const abandoned = withActivityOptions(a, { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 30, retryPolicy: { maxAttempts: 3, backoffSeconds: [1, 5] } });
    const { results } = await drive(
      workflow(async (ctx) => ctx.cancellationScope(async (scope) => scope.activity(abandoned))),
      [],
    );
    const command = results[0]?.steps.find((step) => step.kind === 'command');
    assert.deepEqual(command?.kind === 'command' ? command.command : null, {
      type: 'schedule_activity',
      activity_type: 'test.a',
      arguments: [],
      schedule_to_close_timeout: 30,
      retry_policy: { max_attempts: 3, backoff_seconds: [1, 5] },
      cancellation_policy: 'abandon',
      cancellation_scope_id: 'scope-1',
    });
  });

  test('a child in a group inside a scope carries the scope and group metadata', async () => {
    const child = defineWorkflow('test.child', async () => 'child');
    const { results } = await drive(
      workflow(async (ctx) => ctx.cancellationScope(async (scope) => scope.all([(m) => m.child(child), (m) => m.child(child)]))),
      [],
    );
    const first = results[0] as ActivationResult;
    assert.equal(first.outcome, 'open', JSON.stringify(first));
    const commands = first.steps.filter((step) => step.kind === 'command').map((step) => step.command);
    assert.equal(commands.length, 2);
    for (const [index, command] of commands.entries()) {
      assert.equal(command['type'], 'start_child_workflow');
      assert.equal(command['cancellation_scope_id'], 'scope-1');
      assert.equal(command['parallel_group_id'], 'parallel-children:2:2');
      assert.equal(command['parallel_group_index'], index);
    }
  });
});

describe('cooperative run cancellation', () => {
  const definition = workflow(async (ctx) => {
    let aborted = false;
    ctx.signal.addEventListener('abort', () => {
      aborted = true;
    });
    try {
      await ctx.sleep(600);
      return 'slept';
    } catch (error) {
      const cleanup = await ctx.activity(a);
      return { caught: outcome(error), cleanup, aborted };
    }
  });

  test('is delivered at the root await; cleanup runs and the run completes', async () => {
    const routes = stubRoutes();
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(
        definition,
        [(h) => h.requestRunCancellation('operator'), (h) => h.complete(2, 'cleaned')],
        options({ routes }),
        mode,
      );
      const delivered = results[1]?.steps ?? [];
      assert.deepEqual(delivered[0], { kind: 'route', route: 'deliver-cancellation', sequence: 1, call_kind: 'timer' });
      assert.deepEqual(names(delivered), ['deliver-cancellation', 'schedule_activity']);
      assert.equal(delivered[1]?.kind === 'command' ? delivered[1].sequence : null, 2);
      assert.deepEqual(result(results[2]), { caught: 'cancelled:operator', cleanup: 'cleaned', aborted: true });
      // Native records the timer's fence before the delivery.
      const types = history.events.map((event) => event.event_type);
      assert.ok(types.indexOf('TimerCancelled') < types.indexOf('CooperativeCancellationDelivered'));
      await replaysClean(definition, history);
    }
  });

  test('a delivery whose claim Native released reports nothing', async () => {
    const routes: WorkflowTaskRoutes = { ...stubRoutes(), deliverRunCancellation: () => ({ delivered: false }) };
    const { results } = await drive(definition, [(h) => h.requestRunCancellation()], options({ routes }));
    const released = results[1] as ActivationResult;
    assert.equal(released.outcome, 'released');
    assert.deepEqual(released.steps, []);
  });

  test('group delivery receipts skip recordedSince when every member was cancelled and read history when one was not', async () => {
    const groupWorkflow = workflow(async (ctx) => {
      const first = ctx.activity(a);
      const second = ctx.activity(b);
      try {
        await ctx.all([first, second]);
        return 'all';
      } catch (error) {
        if (!(error instanceof CancelledError)) {
          throw error;
        }
        return await Promise.allSettled([first, second]);
      }
    });

    // Case 1: receipts confirm both members (sequences 1 and 2) were cancelled -> no recordedSince call.
    let readsWhenAllCancelled = 0;
    const allCancelledRoutes: WorkflowTaskRoutes = {
      ...stubRoutes(),
      deliverRunCancellation: () => ({ delivered: true, cancelled: new Set([1, 2]) }),
      recordedSince: () => {
        readsWhenAllCancelled++;
        return [];
      },
    };
    await drive(groupWorkflow, [(h) => h.requestRunCancellation('stop')], options({ routes: allCancelledRoutes }), 'cold');
    assert.equal(readsWhenAllCancelled, 0);

    // Case 2: receipt omits sequence 1 (finished before delivery) -> recordedSince IS called.
    let readsWhenOneFinished = 0;
    const oneFinishedRoutes: WorkflowTaskRoutes = {
      ...stubRoutes(),
      deliverRunCancellation: () => ({ delivered: true, cancelled: new Set([2]) }),
      recordedSince: () => {
        readsWhenOneFinished++;
        return [];
      },
    };
    await drive(groupWorkflow, [(h) => h.requestRunCancellation('stop')], options({ routes: oneFinishedRoutes }), 'cold');
    assert.equal(readsWhenOneFinished, 1);

    // Case 3: older server omits receipts (cancelled: undefined) -> recordedSince IS called.
    let readsWhenNoReceipts = 0;
    const legacyRoutes: WorkflowTaskRoutes = {
      ...stubRoutes(),
      deliverRunCancellation: () => ({ delivered: true }),
      recordedSince: () => {
        readsWhenNoReceipts++;
        return [];
      },
    };
    await drive(groupWorkflow, [(h) => h.requestRunCancellation('stop')], options({ routes: legacyRoutes }), 'cold');
    assert.equal(readsWhenNoReceipts, 1);
  });
});
