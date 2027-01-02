// A scope is cancelled while the workflow waits outside of it, and a step of the
// scope with `wait_cancellation_completed` takes time to stop. Whatever else the
// workflow awaits of the scope gets the cancellation when that step has stopped,
// not earlier, and the run can't end before that. Steps outside go on.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineWorkflow, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { drive, History, options } from './support.ts';

const step = defineActivity<[string], string>('test.step');
const child = defineWorkflow('test.child', async () => 'child');

interface Kept {
  readonly scope: ScopeContext;
  readonly timer: PromiseLike<unknown>;
  readonly slow: PromiseLike<unknown>;
}

/** What the workflow awaits of the cancelled scope after the timer outside of it. */
const calls: Record<string, (ctx: WorkflowContext, kept: Kept) => PromiseLike<unknown>> = {
  'the step that stops': (_ctx, { slow }) => slow,
  'another step of the scope': (_ctx, { timer }) => timer,
  'another step, in a shield': (ctx, { timer }) => ctx.cancellationShield(() => timer),
  'a new activity': (_ctx, { scope }) => scope.activity(step, 'late'),
  'a new timer': (_ctx, { scope }) => scope.sleep(5),
  'a new child': (_ctx, { scope }) => scope.child(child),
  'a new condition': (_ctx, { scope }) => scope.condition('never', () => false),
  'a new group': (_ctx, { scope }) => scope.all([scope.activity(step, 'late'), scope.sleep(5)]),
  'a new race': (_ctx, { scope }) => scope.race({ activity: scope.activity(step, 'late'), timer: scope.sleep(5) }),
  'a new scope': (_ctx, { scope }) => scope.cancellationScope(async (inner) => inner.sleep(5)),
};

/** Leaves a scope with a child that is slow to stop, cancels it, and goes on outside. */
const leave = async (ctx: WorkflowContext, seen: string[]): Promise<Kept> => {
  const kept = await ctx.cancellationScope(async (scope) => {
    const slow = scope.child(child, { cancellationPolicy: 'wait_cancellation_completed' });
    const timer = scope.sleep(600);
    slow.ignore();
    timer.ignore();
    await ctx.sleep(1);
    scope.cancel('enough');
    return { scope, timer, slow };
  });
  await ctx.sleep(3);
  seen.push('outside');
  return kept;
};

const sequenceOf = (history: History, type: string, nth: number): number => history.events.filter((event) => event.event_type === type)[nth]?.payload['sequence'] as number;

/** The timer outside of the scope fires. */
const fire = (history: History): unknown => history.fire(sequenceOf(history, 'TimerScheduled', 2));

/** The child of the scope has stopped. */
const stop = (history: History): void => {
  history.holds = false;
  history.add('ChildRunCancelled', { sequence: sequenceOf(history, 'ChildWorkflowScheduled', 0) });
};

/** The timer outside of the scope fired between the preparation of the delivery and the delivery. */
function inForcedOrder(history: History): void {
  const types = history.events.map(({ event_type: type }) => type).filter((type) => /^(CancellationScopeDeliver|TimerFired)/.test(type));
  assert.deepEqual(types, ['TimerFired', 'CancellationScopeDeliveryPrepared', 'TimerFired', 'CancellationScopeDelivered']);
}

/** The task that the Server hands out for the cancellation. It asks for the delivery, before the timer outside fires. */
const prepared = (): void => undefined;

describe('A cancelled scope with a step that is still stopping', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, call, together] of Object.entries(calls).flatMap(([name, call]) => [[name, call, false], [name, call, true]] as const)) {
      test(`${name}, ${mode}${together ? ', the step stops in the same task' : ''}: the cancellation comes when the step has stopped`, async () => {
        const seen: string[] = [];
        const definition = defineWorkflow('test.stopping', async (ctx) => {
          seen.length = 0;
          const kept = await leave(ctx, seen);
          const beside = ctx.activity(step, 'beside');
          try {
            await call(ctx, kept);
            seen.push('went on');
          } catch (error) {
            seen.push(error instanceof CancelledError ? 'cancelled' : String(error));
          }
          const after = ctx.activity(step, 'after');
          return [await beside, await after];
        });
        const waits = (): void => assert.deepEqual(seen, ['outside'], 'the step is still stopping');
        const history = new History({ whole: true });
        history.holds = true;
        const { results } = await drive(
          definition,
          [
            (h) => h.fire(sequenceOf(h, 'TimerScheduled', 1)),
            prepared,
            ...(together ? [(h: History) => (fire(h), stop(h))] : [fire, waits, (h: History) => (waits(), stop(h))]),
            (h) => [0, 1].forEach((nth) => h.complete(sequenceOf(h, 'ActivityScheduled', nth), 'done')),
          ],
          options(),
          mode,
          undefined,
          history,
        );
        const last = results.at(-1);
        assert.deepEqual(last?.outcome === 'completed' ? last.result : JSON.stringify(results), ['done', 'done']);
        assert.deepEqual(seen, ['outside', 'cancelled']);
        inForcedOrder(history);
        assert.equal((await replay(definition, history.events)).outcome, 'completed');
      });
    }

    test(`nothing more to await, ${mode}: the run ends when the step has stopped`, async () => {
      const seen: string[] = [];
      const definition = defineWorkflow('test.stopping', async (ctx) => {
        seen.length = 0;
        await leave(ctx, seen);
        return 'done';
      });
      const history = new History({ whole: true });
      history.holds = true;
      const { results } = await drive(
        definition,
        [
          (h) => h.fire(sequenceOf(h, 'TimerScheduled', 1)),
          prepared,
          fire,
          (h, result) => {
            assert.equal(result.outcome, 'open', 'the step is still stopping');
            stop(h);
          },
        ],
        options(),
        mode,
        undefined,
        history,
      );
      const last = results.at(-1);
      assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), 'done');
      inForcedOrder(history);
      assert.equal((await replay(definition, history.events)).outcome, 'completed');
    });

    const others: Record<string, (history: History) => unknown> = {
      'the run': (h) => h.requestRunCancellation('stop'),
      'the outer scope': (h) => h.update('test.cancel', []),
    };
    for (const [name, cancel] of Object.entries(others)) {
      for (const early of [false, true]) {
        test(`${name} is cancelled meanwhile, ${early ? 'before' : 'after'} the workflow awaits a step of the scope, ${mode}`, async () => {
          const seen: string[] = [];
          const definition = defineWorkflow('test.stopping', async (ctx) => {
            seen.length = 0;
            const scopes: ScopeContext[] = [];
            const note = (error: unknown): void => {
              const id = error instanceof CancelledError ? error.scopeId : String(error);
              seen.push(id === 'root' ? 'run' : id === scopes[0]?.scopeId ? 'outer' : id === scopes[1]?.scopeId ? 'inner' : String(id));
            };
            ctx.setUpdateHandler('test.cancel', () => {
              scopes[0]?.cancel('enough');
              return null;
            });
            await ctx
              .cancellationScope(async (outer) => {
                scopes.push(outer);
                const kept = await leave(outer, seen);
                scopes.push(kept.scope);
                await Promise.resolve(kept.timer).catch(note);
                await outer.sleep(900);
              })
              .catch(note);
            return [...seen];
          });
          const history = new History({ whole: true });
          history.holds = true;
          const script = early ? [cancel, fire] : [fire, cancel];
          const { results } = await drive(
            definition,
            [(h) => h.fire(sequenceOf(h, 'TimerScheduled', 1)), prepared, ...script, prepared, stop, prepared, prepared],
            options(),
            mode,
            undefined,
            history,
          ).catch((error: unknown) => {
            throw new Error(`${String(error)}: ${seen.join(' ')}: ${history.events.map(({ event_type: type, payload }) => `${type}:${String(payload['sequence'])}`).join(' ')}`);
          });
          const last = results.find(({ outcome }) => outcome === 'completed' || outcome === 'failed');
          // Before the timer outside fires, the workflow waits in the outer scope and leaves it. After that it awaits a step of the inner one.
          assert.deepEqual(last?.outcome === 'completed' ? last.result : [seen, last ?? results.at(-1)], early ? ['outer'] : ['outside', 'inner', 'outer']);
          const types = history.events.map(({ event_type: type }) => type);
          assert.ok(types.indexOf('ChildRunCancelled') < types.findIndex((type) => /^Workflow(Completed|Cancelled)$/.test(type)), `the run ended before the child had stopped: ${types.join(' ')}`);
          assert.equal((await replay(definition, history.events)).outcome, 'completed');
        });
      }
    }

    test(`the run is cancelled meanwhile, and no scope is around it, ${mode}`, async () => {
      const seen: string[] = [];
      const definition = defineWorkflow('test.stopping', async (ctx) => {
        seen.length = 0;
        try {
          await leave(ctx, seen);
        } catch (error) {
          seen.push(error instanceof CancelledError && error.scopeId === 'root' ? 'run' : String(error));
          await ctx.cancellationShield(() => ctx.activity(step, 'cleanup'));
          throw error;
        }
      });
      const history = new History({ whole: true });
      history.holds = true;
      const { results } = await drive(
        definition,
        [
          (h) => h.fire(sequenceOf(h, 'TimerScheduled', 1)),
          prepared,
          (h) => h.requestRunCancellation('stop'),
          (h) => h.complete(sequenceOf(h, 'ActivityScheduled', 0), 'done'),
          prepared,
          stop,
          prepared,
        ],
        options(),
        mode,
        undefined,
        history,
      );
      const types = history.events.map(({ event_type: type }) => type);
      assert.deepEqual(seen, ['run']);
      assert.ok(results.some(({ outcome }) => outcome === 'failed'), JSON.stringify(results.at(-1)));
      assert.ok(types.indexOf('ChildRunCancelled') < types.findIndex((type) => /^Workflow(Completed|Cancelled|Failed)$/.test(type)), types.join(' '));
      assert.equal(types.filter((type) => type === 'ActivityCompleted').length, 1);
    });
  }
});
