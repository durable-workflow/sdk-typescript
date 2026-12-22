// A cancellation shield that starts in a scope whose cancellation was already
// delivered: its steps belong to the scope around the cancelled one, or to the
// run.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineQuery, defineSignal, defineWorkflow, type ScopeContext, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');
const refundStep = defineActivity<[string], string>('test.refund');
const mailStep = defineActivity<[string], string>('test.mail');
const stop = defineSignal<[]>('test.stop');
const never = defineSignal<[]>('test.never');
const steps = defineQuery<[], string[]>('test.steps');
const child = defineWorkflow('test.child', async () => 1);
const isCancelled = (error: unknown): string => (error instanceof CancelledError ? `cancelled ${error.scopeId === 'root' ? 'run' : 'scope'}` : String(error));
const commands = (result: ActivationResult | undefined): Array<Record<string, unknown>> => (result?.steps ?? []).flatMap((step) => (step.kind === 'command' ? [step.command as Record<string, unknown>] : []));
const define = (body: (ctx: WorkflowContext) => Promise<unknown>) => defineWorkflow('test.outward', body, { signals: [stop, never], queries: [steps] });
const scheduled = (history: History, name: string): Array<Record<string, unknown>> =>
  history.events.filter((event) => event.event_type === 'ActivityScheduled' && JSON.stringify(event.payload).includes(`"test.${name}"`)).map((event) => event.payload);

function cancelRun(history: History): void {
  history.requestRunCancellation('stop');
  for (const { event_type, payload } of [...history.events]) {
    if (event_type === 'CancellationScopeOpened' && payload['shield_parent'] !== true) {
      history.propagateScopeRequest(String(payload['scope_id']), 'root');
    }
  }
}

/** Waits in a scope until it is cancelled, then runs `cleanup` there. */
const cancelledScope = (cleanup: (scope: ScopeContext, ctx: WorkflowContext) => PromiseLike<unknown>, after?: (ctx: WorkflowContext, caught: string) => PromiseLike<unknown>) =>
  define(async (ctx) => {
    const seen: string[] = [];
    ctx.setQueryHandler(steps, () => seen);
    const caught = await ctx
      .cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('stop'));
        try {
          await scope.activity(work, 'slow');
        } catch (error) {
          try {
            await cleanup(scope, ctx);
            seen.push('shielded step ran');
          } catch (reason) {
            seen.push(`shielded step ${isCancelled(reason)}`);
          }
          throw error;
        }
      })
      .then(() => 'returned', isCancelled);
    seen.push(`scope ${caught}`);
    if (after !== undefined) {
      seen.push(`after ${String(await after(ctx, caught))}`);
    }
    return seen;
  });

/** Every prefix of the history replays: nothing is nondeterministic or refused. */
async function replays(definition: ReturnType<typeof define>, history: History, from = 1): Promise<ActivationResult[]> {
  const results: ActivationResult[] = [];
  for (let length = from; length <= history.events.length; length++) {
    if (['ScopeCancellationRequested', 'CancellationScopeRequested'].includes(history.events[length]?.event_type ?? '')) {
      continue; // recorded together with the event before it
    }
    const run = new WorkflowRun(definition, options({ routes: stubRoutes() }));
    const replayed = await run.activate(history.events.slice(0, length));
    run.dispose();
    assert.ok(replayed.outcome === 'open' || replayed.outcome === 'completed', `${length} events: ${JSON.stringify(replayed)}`);
    results.push(replayed);
  }
  return results;
}

const last = (results: readonly ActivationResult[]): unknown => {
  const result = results.at(-1);
  return result?.outcome === 'completed' ? result.result : JSON.stringify(result);
};

describe('A shielded step in a scope that is already cancelled', () => {
  // The task after the request delivers it.
  const by: Record<string, Array<(h: History) => void>> = { 'the scope is cancelled': [(h) => h.signal('test.stop'), () => undefined], 'the run is cancelled': [cancelRun] };
  const byScope = by['the scope is cancelled'] as Array<(h: History) => void>;

  for (const mode of ['warm', 'cold'] as const) {
    for (const [who, cancel] of Object.entries(by)) {
      test(`an activity runs outside the scope: ${who}, ${mode}`, async () => {
        const definition = cancelledScope((scope, ctx) => ctx.cancellationShield(() => scope.activity(refundStep, 'order')));
        const turns = [...cancel, (h: History) => h.complete(Number(scheduled(h, 'refund')[0]?.['sequence']), 'refunded')];
        const { results, history } = await drive(definition, turns, undefined, mode);
        assert.deepEqual(last(results), ['shielded step ran', 'scope cancelled scope']);
        const refund = results.flatMap(commands).filter((command) => JSON.stringify(command).includes('refund'));
        assert.equal(refund.length, 1);
        assert.equal(refund[0]?.['cancellation_scope_id'], undefined, 'the run owns the step');
        await replays(definition, history);
      });
    }

    test(`belongs to the nearest scope around that is not cancelled, ${mode}`, async () => {
      const definition = define(async (ctx) =>
        ctx.cancellationScope(async (outer) => {
          const caught = await outer
            .cancellationScope((middle) =>
              middle.cancellationScope(async (inner) => {
                ctx.setSignalHandler(stop, () => middle.cancel('stop'));
                try {
                  await inner.activity(work, 'slow');
                } catch (error) {
                  await ctx.cancellationShield(() => inner.activity(refundStep, 'order'));
                  throw error;
                }
              }),
            )
            .catch(isCancelled);
          return caught;
        }),
      );
      const { results, history } = await drive(
        definition,
        [
          (h) => h.signal('test.stop'),
          (h) => {
            const opened = h.events.filter((event) => event.event_type === 'CancellationScopeOpened');
            h.propagateScopeRequest(String(opened[2]?.payload['scope_id']), String(opened[1]?.payload['scope_id']));
          },
          (h) => h.complete(Number(scheduled(h, 'refund')[0]?.['sequence']), 'refunded'),
        ],
        undefined,
        mode,
      );
      assert.equal(last(results), 'cancelled scope');
      const outer = history.events.find((event) => event.event_type === 'CancellationScopeOpened')?.payload['scope_id'];
      const refund = results.flatMap(commands).find((command) => JSON.stringify(command).includes('refund'));
      assert.equal(refund?.['cancellation_scope_id'], outer);
    });
  }

  const kinds: Record<string, (scope: ScopeContext) => PromiseLike<unknown>> = {
    timer: (scope) => scope.sleep(5),
    child: (scope) => scope.child(child),
    condition: (scope) => scope.condition('later', () => false, { timeout: 5 }),
    signal: (scope) => scope.waitForSignal(never),
    group: (scope) => scope.all([scope.activity(work, 'one'), scope.activity(work, 'two')]),
    'group of branches': (scope) => scope.all([(m) => m.activity(work, 'one'), (m) => m.activity(work, 'two')]),
    race: (scope) => scope.race({ step: scope.activity(work, 'one'), limit: scope.sleep(5) }),
  };
  for (const [kind, step] of Object.entries(kinds)) {
    test(`${kind}: is sent outside the cancelled scope`, async () => {
      const definition = cancelledScope((scope, ctx) => ctx.cancellationShield(() => step(scope)));
      const { results } = await drive(definition, byScope, options({ routes: stubRoutes() }));
      const sent = results.at(-1);
      assert.equal(sent?.outcome, 'open', JSON.stringify(sent));
      const own = commands(sent);
      assert.ok((sent?.steps ?? []).length > 1, 'the step follows the delivery');
      assert.ok(own.every((command) => command['cancellation_scope_id'] !== 'scope-1'), JSON.stringify(own));
    });
  }

  test('a new scope opens under the run, shielded from it', async () => {
    const definition = cancelledScope((scope, ctx) => ctx.cancellationShield(() => scope.cancellationScope((inner) => inner.activity(refundStep, 'order'))));
    const { results, history } = await drive(definition, [...byScope, (h) => h.complete(Number(scheduled(h, 'refund')[0]?.['sequence']), 'refunded')]);
    assert.deepEqual(last(results), ['shielded step ran', 'scope cancelled scope']);
    const names = history.events.map((event) => event.event_type);
    const second = names.lastIndexOf('CancellationScopeOpened');
    assert.ok(second < names.indexOf('ActivityScheduled', second));
    assert.equal(history.events[second]?.payload['parent_scope_id'], 'root');
    assert.equal(history.events[second]?.payload['shield_parent'], true);
    await replays(definition, history);
  });

  test('a scope opened inside the shield and cancelled itself ends its own steps', async () => {
    const definition = define((ctx) =>
      ctx.cancellationShield(() =>
        ctx
          .cancellationScope(async (scope) => {
            ctx.setSignalHandler(stop, () => scope.cancel('stop'));
            await scope.activity(work, 'slow').catch(() => undefined);
            return await scope.activity(work, 'never');
          })
          .catch(isCancelled),
      ),
    );
    const { results, history } = await drive(definition, byScope);
    assert.equal(last(results), 'cancelled scope');
  });

  test("the run's cancellation doesn't reach the step while the shield is open", async () => {
    const definition = cancelledScope(
      (scope, ctx) => ctx.cancellationShield(() => scope.activity(refundStep, 'order')),
      (ctx) => ctx.activity(work, 'after').catch(isCancelled),
    );
    const refund = (h: History) => Number(scheduled(h, 'refund')[0]?.['sequence']);
    const { results, history } = await drive(definition, [...byScope, (h) => h.requestRunCancellation('stop'), (h) => h.complete(refund(h), 'refunded')]);
    assert.deepEqual(last(results), ['shielded step ran', 'scope cancelled scope', 'after cancelled run']);
    await replays(definition, history);
  });

  test('a loop that goes on in the cancelled scope is refused, and one that ends is not', async () => {
    const loop = (rounds: number) =>
      cancelledScope(async (scope) => {
        for (let round = 0; round < rounds; round++) {
          await scope.activity(work, 'again').catch(() => undefined);
        }
      });
    const endless = await drive(loop(Infinity), byScope, options({ routes: stubRoutes() })).catch((error: unknown) => String(error));
    const run = new WorkflowRun(loop(Infinity), options({ routes: stubRoutes() }));
    const recorded = (await drive(loop(10), byScope)).history;
    const refused = await run.activate(recorded.events.slice(0, recorded.events.findIndex((event) => event.event_type === 'CancellationScopeDelivered') + 1));
    run.dispose();
    assert.equal(refused.outcome === 'refused' ? refused.refusal.kind : JSON.stringify([refused, endless]), 'cancelled_scope_loop');
    assert.deepEqual(last((await drive(loop(1500), byScope)).results), ['shielded step ran', 'scope cancelled scope']);
  });
});
