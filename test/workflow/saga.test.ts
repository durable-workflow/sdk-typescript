// The saga helper (`ctx.saga()`): compensations in reverse registration
// order, the typed failure that stops them, the run-once rules, and the
// cancellation shield: compensations still run after the run's
// cancellation or their scope's, and a cancellation requested while they
// run is held back until they finish. Each recorded history replays cold.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  ActivityFailure,
  CancelledError,
  defineActivity,
  defineSignal,
  defineWorkflow,
  replay,
  Saga,
  SagaCompensationFailed,
  type ScopeContext,
  type Step,
  type WorkflowContext,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { capabilities, stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const step = defineActivity<[string], string>('test.saga.step');
const undo = defineActivity<[string], string>('test.saga.undo');
const stop = defineSignal<[]>('test.saga.stop');

function workflow(run: (ctx: WorkflowContext) => Promise<unknown>): Definition {
  return defineWorkflow('test.saga', run, { signals: [stop] }) as Definition;
}

function commands(result: ActivationResult | undefined): Array<Record<string, unknown>> {
  return (result?.steps ?? []).flatMap((entry: Step) => (entry.kind === 'command' ? [{ sequence: entry.sequence, ...entry.command }] : []));
}

function names(steps: readonly Step[] | undefined): string[] {
  return (steps ?? []).map((entry) => (entry.kind === 'route' ? entry.route : entry.command.type));
}

function result(outcome: ActivationResult | undefined): unknown {
  assert.equal(outcome?.outcome, 'completed', JSON.stringify(outcome));
  return outcome?.outcome === 'completed' ? outcome.result : undefined;
}

async function replaysClean(definition: Definition, history: History): Promise<void> {
  const replayed = await replay(definition, history.events, { capabilities: capabilities() });
  assert.notEqual(replayed.outcome, 'nondeterminism', JSON.stringify(replayed));
  assert.notEqual(replayed.outcome, 'refused', JSON.stringify(replayed));
  assert.deepEqual(replayed.steps, []);
}

function summary(error: unknown): unknown {
  if (error instanceof SagaCompensationFailed) {
    return {
      kind: 'compensation_failed',
      name: error.compensationName,
      activityType: error.compensationActivityType,
      order: error.compensationRegistrationOrder,
      initiating: (error.initiatingFailure as Error).message,
      compensation: (error.compensationFailure as Error).message,
      cause: error.cause === error.compensationFailure,
    };
  }
  if (error instanceof CancelledError) {
    return { kind: 'cancelled', reason: error.reason };
  }
  return { kind: 'failed', message: error instanceof Error ? error.message : String(error) };
}

/** Books a flight and a hotel, registering an undo after each, then fails to charge. */
const trip = workflow(async (ctx) => {
  try {
    return await ctx.saga().run(async (saga) => {
      const flight = await ctx.activity(step, 'flight');
      saga.addCompensation(undo, flight);
      const hotel = await ctx.activity(step, 'hotel');
      saga.addCompensation(undo, hotel);
      await ctx.activity(step, 'charge');
      return 'booked';
    });
  } catch (error) {
    return summary(error);
  }
});

describe('ctx.saga()', () => {
  for (const mode of ['warm', 'cold'] as const) {
    test(`compensates in reverse registration order, one at a time, then rethrows the failure (${mode})`, async () => {
      const { results, history } = await drive(
        trip,
        [(h) => h.complete(1, 'F'), (h) => h.complete(2, 'H'), (h) => h.fail(3, 'declined'), (h) => h.complete(4, 'undid H'), (h) => h.complete(5, 'undid F')],
        options(),
        mode,
      );
      assert.deepEqual(commands(results[3]), [{ sequence: 4, type: 'schedule_activity', activity_type: undo.name, arguments: ['H'] }]);
      assert.deepEqual(commands(results[4]), [{ sequence: 5, type: 'schedule_activity', activity_type: undo.name, arguments: ['F'] }]);
      assert.deepEqual(result(results[5]), { kind: 'failed', message: 'declined' });
      await replaysClean(trip, history);
    });

    test(`stops at the first failed compensation with SagaCompensationFailed (${mode})`, async () => {
      const { results, history } = await drive(trip, [(h) => h.complete(1, 'F'), (h) => h.complete(2, 'H'), (h) => h.fail(3, 'declined'), (h) => h.fail(4, 'hotel kept')], options(), mode);
      assert.deepEqual(names(results[4]?.steps), ['complete_workflow']);
      assert.deepEqual(result(results[4]), {
        kind: 'compensation_failed',
        name: undo.name,
        activityType: undo.name,
        order: 2,
        initiating: 'declined',
        compensation: 'hotel kept',
        cause: true,
      });
      await replaysClean(trip, history);
    });
  }

  test('a forward path that succeeds runs no compensation', async () => {
    const { results } = await drive(trip, [(h) => h.complete(1, 'F'), (h) => h.complete(2, 'H'), (h) => h.complete(3, 'paid')]);
    assert.equal(result(results[3]), 'booked');
    assert.deepEqual(names(results[3]?.steps), ['complete_workflow']);
  });

  test('a named function compensation receives the root context and can make any durable call', async () => {
    const child = defineWorkflow('test.saga.refund', async () => 'refunded');
    const definition = workflow(async (ctx) => {
      const saga = ctx.saga();
      saga.addCompensation('refund', (root) => root.child(child, { workflowId: 'refund-1' }));
      saga.addCompensation(undo, 'first');
      await saga.compensate(new Error('boom'));
      return 'compensated';
    });
    const { results, history } = await drive(definition, [(h) => h.complete(1, 'undid'), (h) => h.childCompleted(2, 'refunded')]);
    assert.deepEqual(names(results[0]?.steps), ['schedule_activity']);
    assert.deepEqual(commands(results[1]).map((command) => command['type']), ['start_child_workflow']);
    assert.equal(result(results[2]), 'compensated');
    await replaysClean(definition, history);
  });

  test('a function compensation failure names the compensation and has no activity type', async () => {
    const definition = workflow(async (ctx) => {
      const saga = ctx.saga();
      saga.addCompensation('notify', () => {
        throw new Error('mailer down');
      });
      return saga.compensate('initial').then(() => 'ok', summary);
    });
    const { results } = await drive(definition, []);
    assert.deepEqual(result(results[0]), { kind: 'compensation_failed', name: 'notify', activityType: null, order: 1, initiating: undefined, compensation: 'mailer down', cause: true });
  });

  test('compensations run once: a second call resolves again, or rethrows the same failure', async () => {
    const definition = workflow(async (ctx) => {
      const ok = ctx.saga();
      ok.addCompensation(undo, 'a');
      await ok.compensate('first');
      await ok.compensate('second');
      const failing = ctx.saga();
      failing.addCompensation('bad', () => Promise.reject(new Error('no')));
      const first = await failing.compensate('x').catch((error: unknown) => error);
      const second = await failing.compensate('y').catch((error: unknown) => error);
      let late = '';
      try {
        ok.addCompensation(undo, 'late');
      } catch (error) {
        late = String(error);
      }
      return { same: first === second && first instanceof SagaCompensationFailed, late };
    });
    const { results } = await drive(definition, [(h) => h.complete(1, 'undid a')]);
    assert.deepEqual(names(results[0]?.steps), ['schedule_activity']);
    assert.deepEqual(result(results[1]), { same: true, late: 'TypeError: a saga cannot register a compensation after compensation has started' });
  });

  test('compensating again from a compensation is a compensation failure', async () => {
    const definition = workflow(async (ctx) => {
      const saga = ctx.saga();
      saga.addCompensation('again', () => saga.compensate('inner'));
      return saga.compensate('outer').then(() => 'ok', (error: unknown) => (error instanceof SagaCompensationFailed ? String(error.compensationFailure) : 'other'));
    });
    const { results } = await drive(definition, []);
    assert.equal(result(results[0]), 'TypeError: a saga cannot start compensating again from one of its compensations');
  });

  test('bad registrations throw at once', async () => {
    let saga: Saga | null = null;
    const definition = workflow(async (ctx) => {
      saga = ctx.saga();
      return 'ok';
    });
    await drive(definition, []);
    const created = saga as unknown as Saga;
    assert.ok(created instanceof Saga);
    assert.throws(() => created.addCompensation({ kind: 'nope' } as never), TypeError);
    assert.throws(() => created.addCompensation(' padded ', () => undefined), TypeError);
    assert.throws(() => created.addCompensation('name', 'not a function' as never), TypeError);
    assert.throws(() => new (Saga as unknown as new (...args: unknown[]) => Saga)(Symbol('saga'), null, null), TypeError);
  });

  test('a run cancelled at a forward step still compensates, and closes with the cancellation', async () => {
    const definition = workflow(async (ctx) =>
      ctx.saga().run(async (saga) => {
        const flight = await ctx.activity(step, 'flight');
        saga.addCompensation(undo, flight);
        await ctx.sleep(300);
        return 'booked';
      }),
    );
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(definition, [(h) => h.complete(1, 'F'), (h) => h.requestRunCancellation('abandoned'), (h) => h.complete(3, 'undid F')], options({ routes: stubRoutes() }), mode);
      assert.deepEqual(names(results[2]?.steps), ['deliver-cancellation', 'schedule_activity']);
      assert.deepEqual(commands(results[2])[0], { sequence: 3, type: 'schedule_activity', activity_type: undo.name, arguments: ['F'] });
      assert.deepEqual(names(results[3]?.steps), ['fail_workflow']);
      assert.equal(commands(results[3])[0]?.['exception_type'], 'CancelledError');
      await replaysClean(definition, history);
    }
  });

  test('a run cancellation requested while the saga compensates is held back until it finishes', async () => {
    const definition = workflow(async (ctx) => {
      const outcome = await ctx
        .saga()
        .run(async (saga) => {
          saga.addCompensation(undo, 'flight');
          saga.addCompensation(undo, 'hotel');
          await ctx.activity(step, 'charge');
        })
        .then(() => 'paid', summary);
      const after = await ctx.sleep(60).then(() => 'slept', summary);
      return { outcome, after };
    });
    for (const mode of ['warm', 'cold'] as const) {
      const routes = stubRoutes();
      const { results, history } = await drive(
        definition,
        [(h) => h.fail(1, 'declined'), (h) => h.requestRunCancellation('late'), (h) => h.complete(2, 'undid hotel'), (h) => h.complete(3, 'undid flight')],
        options({ routes }),
        mode,
      );
      // The request's task delivers nothing: the workflow awaits a compensation.
      assert.equal(results[2]?.outcome, 'open');
      assert.deepEqual(results[2]?.steps, []);
      assert.deepEqual(commands(results[3]), [{ sequence: 3, type: 'schedule_activity', activity_type: undo.name, arguments: ['flight'] }]);
      // It reaches the first await after the compensations, in place of the timer.
      assert.deepEqual(names(results[4]?.steps), ['deliver-cancellation', 'complete_workflow']);
      assert.deepEqual(results[4]?.steps[0], { kind: 'route', route: 'deliver-cancellation', sequence: 4, call_kind: 'timer' });
      assert.equal(routes.runDeliveries, 1);
      assert.deepEqual(result(results[4]), { outcome: { kind: 'failed', message: 'declined' }, after: { kind: 'cancelled', reason: 'late' } });
      await replaysClean(definition, history);
    }
  });

  test("compensations made in a cancelled scope run in the root scope", async () => {
    const definition = workflow(async (ctx) => {
      let current: ScopeContext | null = null;
      ctx.setSignalHandler(stop, () => current?.cancel('stop'));
      return ctx.cancellationScope(async (scope) => {
        current = scope;
        return scope
          .saga()
          .run(async (saga) => {
            const flight = await scope.activity(step, 'flight');
            saga.addCompensation(undo, flight);
            await scope.activity(step, 'slow');
            return 'booked';
          })
          .catch(summary);
      });
    });
    const { results, history } = await drive(definition, [(h) => h.complete(2, 'F'), (h) => h.signal('test.saga.stop'), () => undefined, (h) => h.complete(5, 'undid F')], options({ routes: stubRoutes() }));
    assert.equal(commands(results[0])[0]?.['cancellation_scope_id'], 'scope-1');
    const delivery = results[3]?.steps ?? [];
    assert.deepEqual(names(delivery), ['cancellation-scopes/deliver', 'schedule_activity']);
    // The compensation carries no scope: the scope's cancellation does not reach it.
    assert.deepEqual(commands(results[3])[0], { sequence: 5, type: 'schedule_activity', activity_type: undo.name, arguments: ['F'] });
    assert.deepEqual(result(results[4]), { kind: 'cancelled', reason: 'stop' });
    await replaysClean(definition, history);
  });

  test('a compensation activity failure keeps the ActivityFailure', async () => {
    const definition = workflow(async (ctx) => {
      const saga = ctx.saga();
      saga.addCompensation(undo, 'x');
      return saga.compensate(new Error('start')).then(
        () => 'ok',
        (error: unknown) => error instanceof SagaCompensationFailed && error.compensationFailure instanceof ActivityFailure && error.message,
      );
    });
    const { results } = await drive(definition, [(h) => h.fail(1, 'stuck')]);
    assert.equal(result(results[1]), `saga compensation ${undo.name} (registration 1) failed: stuck; initiating failure: start`);
  });
});
