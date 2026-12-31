// A step behind a scope waits for its place while the scope can't open yet.
// Whatever the workflow does with it meanwhile, it's sent once.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { defineActivity, defineWorkflow, type DurablePromise, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { History, options } from './support.ts';

const work = defineActivity<[], string>('held.work');

const uses: Record<string, (ctx: WorkflowContext, step: DurablePromise<string>) => Promise<unknown>> = {
  'a race': (ctx, step) => ctx.race({ step, limit: ctx.sleep(60) }),
  'a group': (ctx, step) => ctx.all([step, ctx.activity(work)]),
};

for (const [name, use] of Object.entries(uses)) {
  test(`A step that joins ${name} while it waits behind a scope is sent once`, async () => {
    const flow = defineWorkflow('held.steps', async (ctx) => {
      const [first, second] = [ctx.sleep(1), ctx.sleep(1)];
      second.ignore();
      await first;
      const scope = ctx.cancellationScope(async (inner) => void inner.sleep(1).ignore());
      const step = ctx.activity(work);
      step.ignore();
      await second;
      await use(ctx, step);
      await scope;
      return 'done';
    });
    const history = new History();
    const run = new WorkflowRun(flow, options());
    history.finish(await run.activate(history.events, history.handOut(), history.routes()));
    history.fire(1).fire(2);
    const { steps } = history.finish(await run.activate(history.events, history.handOut(), history.routes()));
    assert.deepEqual(steps.map((step) => 'sequence' in step && step.sequence), [3, 4, 5, 6]);
    history.complete(5, 'x');
    if (name === 'a race') {
      history.resolve(5);
    } else {
      history.complete(6, 'y');
    }
    for (const replayed of [run, new WorkflowRun(flow, options())]) {
      assert.equal((await replayed.activate(history.events)).outcome, 'completed');
    }
  });
}
