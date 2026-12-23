// Work that ends after the run was cancelled, but before a worker delivers the
// cancellation. The request came first, so the workflow sees the cancellation
// at that wait. SDK 0.4.9 and earlier went on with the outcome.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineWorkflow, type HistoryEvent, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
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
