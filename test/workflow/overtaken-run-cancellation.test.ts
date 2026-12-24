// Work that ends after the run was cancelled, but before a worker delivers the
// cancellation. The request came first, so the workflow sees the cancellation
// at that wait. SDK 0.4.9 and earlier went on with the outcome.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineWorkflow, type HistoryEvent, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');
const child = defineWorkflow('test.child', async () => 'child');
type Body = (ctx: WorkflowContext) => Promise<unknown>;
const definition = (body: Body) =>
  defineWorkflow('test.overtaken', async (ctx) => {
    try {
      return await body(ctx);
    } catch (error) {
      if (error instanceof CancelledError) {
        await ctx.activity(work, 'cleanup');
      }
      throw error;
    }
  });

async function replay(body: Body, events: HistoryEvent[], routes = true): Promise<ActivationResult> {
  const all = options({ routes: stubRoutes() });
  if (!routes) {
    delete all.routes;
  }
  const run = new WorkflowRun(definition(body), all);
  try {
    return await run.activate(events);
  } finally {
    run.dispose();
  }
}

/** The events from the run's first task on, and then `turn`, which no worker has seen. */
async function until(body: Body, turn: (history: History) => void): Promise<History> {
  const { history } = await drive(definition(body), []);
  turn(history);
  return history;
}

const steps = ({ steps: all }: ActivationResult): string[] => all.map((step) => `${step.kind === 'route' ? step.route : step.kind === 'command' ? step.command.type : 'other'} ${'sequence' in step ? step.sequence : ''}`);
const activity: Body = (ctx) => ctx.activity(work, '1');

describe('Work that ends after the run was cancelled', () => {
  const waits: Array<[string, Body, (history: History) => unknown, string[]]> = [
    ['an activity', activity, (h) => h.complete(1, 'one'), ['deliver-cancellation 1', 'schedule_activity 2']],
    ['an activity that fails', activity, (h) => h.fail(1, 'broken'), ['deliver-cancellation 1', 'schedule_activity 2']],
    ['a timer', async (ctx) => ctx.sleep(5), (h) => h.fire(1), ['deliver-cancellation 1', 'schedule_activity 2']],
    ['a group with a child', async (ctx) => ctx.all([ctx.child(child), ctx.sleep(5)]), (h) => h.childCompleted(1, 'child').fire(2), ['deliver-cancellation 1', 'schedule_activity 3']],
    ['a race with a child', async (ctx) => ctx.race({ child: ctx.child(child), timer: ctx.sleep(5) }), (h) => h.childCompleted(1, 'child').add('SelectionResolved', { selection_group_id: 'select-calls:1:2', member_key: 'child', member_index: 0, outcome: 'completed' }), ['deliver-cancellation 3', 'schedule_activity 4']],
    ['a group', async (ctx) => ctx.all([ctx.activity(work, '1'), ctx.sleep(5)]), (h) => h.complete(1, 'one').fire(2), ['deliver-cancellation 1', 'schedule_activity 3']],
  ];
  for (const [name, body, ends, expected] of waits) {
    test(`${name}: the cancellation arrives at the wait`, async () => {
      const history = await until(body, (h) => {
        h.requestRunCancellation('stop');
        ends(h);
      });
      assert.deepEqual(steps(await replay(body, history.events)), expected);
    });

    test(`${name}: an outcome from before the request counts`, async () => {
      const history = await until(body, (h) => {
        ends(h);
        h.requestRunCancellation('stop');
      });
      const result = await replay(body, history.events);
      assert.notEqual(result.outcome, 'open', JSON.stringify(result));
      assert.deepEqual(steps(result).filter((step) => step.startsWith('deliver')), []);
    });
  }

  test('a group with a child in a run from Server 3.76.0, which delivered at the next step, takes the outcome', async () => {
    const body: Body = async (ctx) => {
      await ctx.all([ctx.child(child), ctx.sleep(5)]);
      return ctx.activity(work, 'next');
    };
    const history = await until(body, (h) => h.requestRunCancellation('stop').childCompleted(1, 'child').fire(2));
    history.add('CooperativeCancellationDelivered', { sequence: 3, call_kind: 'activity', sequence_span: 1 });
    assert.deepEqual(steps(await replay(body, history.events)), ['schedule_activity 4']);
  });

  test('a query of a run that closed with the outcome still sees it', async () => {
    const history = await until(activity, (h) => h.requestRunCancellation('stop').complete(1, 'one'));
    const result = await replay(activity, history.events, false);
    assert.equal(result.outcome === 'completed' ? result.result : result.outcome, 'one');
  });
});

describe('A signal whose wait the cancellation takes', () => {
  const go = defineSignal<[number]>('go');
  const stop = defineSignal('stop');
  const waits: Array<[string, (ctx: WorkflowContext) => Promise<unknown>]> = [
    ['a wait', async (ctx) => ctx.waitForSignal(go)],
    ['a race', async (ctx) => ctx.race({ go: ctx.waitForSignal(go), stop: ctx.waitForSignal(stop) })],
    ['a wait in a scope', async (ctx) => ctx.cancellationScope((scope) => scope.waitForSignal(go))],
  ];
  for (const [name, wait] of waits) {
    test(`${name}: the cleanup reads it, and the ones after it in their order`, async () => {
      const cleansUp = defineWorkflow(
        'test.unread',
        async (ctx) => {
          try {
            await wait(ctx);
          } catch (error) {
            await ctx.cancellationShield(async () => {
              const read = [(await ctx.waitForSignal(go))[0], (await ctx.waitForSignal(go))[0], (await ctx.waitForSignal(go))[0]];
              await ctx.activity(work, read.join());
            });
            throw error;
          }
        },
        { signals: [go, stop] },
      );
      const { history } = await drive(cleansUp, []);
      history.requestRunCancellation('stop');
      if (name === 'a wait in a scope') {
        const { scope_id: scope } = history.events.find((event) => event.event_type === 'CancellationScopeOpened')?.payload as { scope_id: string };
        history.add('CancellationScopeRequested', { scope_id: scope, request_id: 'request-1', reason: 'stop' });
      }
      for (const value of [0, 1, 2]) {
        history.signal('go', [value]);
      }
      const start = history.handOut();
      const cleanup = (result: ActivationResult): unknown => result.steps.flatMap((step) => (step.kind === 'command' && step.command.type === 'schedule_activity' ? [step.command['arguments']] : []))[0];
      const run = new WorkflowRun(cleansUp, options({ routes: stubRoutes() }));
      const first = await run.activate(history.events, start);
      run.dispose();
      assert.deepEqual(cleanup(first), ['0,1,2'], JSON.stringify(first));
    });
  }

  for (const readsAgain of [false, true]) {
    for (const first of ['signal', 'cancellation'] as const) {
      test(`a plain wait, the ${first} came first, ${readsAgain ? 'and the cleanup waits for the same signal' : 'and the cleanup reads nothing'}`, async () => {
        const seen: string[] = [];
        const plain = defineWorkflow(
          'test.plain-wait',
          async (ctx) => {
            try {
              seen.push(`read ${(await ctx.waitForSignal(go))[0]}`);
              await ctx.sleep(60);
            } catch (error) {
              seen.push(error instanceof CancelledError ? 'cancelled' : 'failed');
              await ctx.cancellationShield(async () => {
                if (readsAgain) {
                  seen.push(`cleanup read ${(await ctx.waitForSignal(go))[0]}`);
                }
                await ctx.activity(work, 'cleanup');
              });
              throw error;
            }
          },
          { signals: [go] },
        );
        const { history } = await drive(plain, []);
        // The first worker that got the signal died, so one task has to deal with both.
        if (first === 'signal') {
          history.signal('go', [0]);
          history.handOut();
          history.requestRunCancellation('stop');
          history.signal('go', [1]);
        } else {
          history.requestRunCancellation('stop');
          history.signal('go', [0]);
          history.signal('go', [1]);
        }
        const start = history.handOut();
        seen.length = 0;
        const run = new WorkflowRun(plain, options({ routes: stubRoutes() }));
        const result = await run.activate(history.events, start);
        run.dispose();
        const reads = readsAgain ? [`cleanup read ${first === 'signal' ? 1 : 0}`] : [];
        assert.deepEqual(seen, [...(first === 'signal' ? ['read 0'] : []), 'cancelled', ...reads], JSON.stringify(result));
        assert.deepEqual(steps(result), first === 'signal' ? ['deliver-cancellation 2', 'schedule_activity 3'] : ['deliver-cancellation 1', 'schedule_activity 2']);
      });
    }
  }
});
