// A parent has its child run again after a failure, but not if the child failed
// with an error that is non-retryable. That also goes for an error that the
// child got from a step and didn't handle.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ApplicationFailure, ChildWorkflowFailure, defineActivity, defineWorkflow, implementActivity, type WorkflowContext } from '../../src/index.ts';
import { WorkflowTestEnvironment } from '../../src/testing/index.ts';

const fail = async (_ctx: unknown, final: boolean): Promise<never> => {
  throw final ? ApplicationFailure.nonRetryable('the card was declined', 'CardDeclined') : new ApplicationFailure('try again', { type: 'Busy' });
};
const decline = defineActivity<[boolean], string>('final.decline', { retryPolicy: { maxAttempts: 1 } });
const grandchild = defineWorkflow('final.grandchild', fail);

const steps: Record<string, (ctx: WorkflowContext, final: boolean) => PromiseLike<unknown>> = {
  'an activity': (ctx, final) => ctx.activity(decline, final),
  'a local activity': (ctx, final) => ctx.localActivity(decline, final),
  'a child workflow': (ctx, final) => ctx.child(grandchild, { args: [final] }),
};

/** How often a child with two attempts runs, and whether its failure is final for the parent. */
async function runs(body: (ctx: WorkflowContext) => PromiseLike<unknown>): Promise<[number, boolean]> {
  let count = 0;
  const child = defineWorkflow('final.child', async (ctx) => {
    await ctx.sideEffect(() => ++count);
    await body(ctx);
  });
  const parent = defineWorkflow('final.parent', async (ctx) => {
    try {
      await ctx.child(child, { retryPolicy: { maxAttempts: 2, backoffSeconds: [1] } });
    } catch (error) {
      assert.ok(error instanceof ChildWorkflowFailure);
      return error.nonRetryable;
    }
    return null;
  });
  const env = new WorkflowTestEnvironment({ workflows: [child, grandchild], activities: [implementActivity(decline, fail)] });
  const final = (await (await env.start(parent)).result()) as boolean;
  return [count, final];
}

test('A child gets an ID of its own in each run of the workflow that calls it', async () => {
  const quick = defineWorkflow('final.quick', async () => 'quick');
  const again = defineWorkflow('final.again', async (ctx, left: number): Promise<number> => {
    await ctx.child(quick);
    return left === 0 ? left : ctx.continueAsNew([left - 1]);
  });
  const env = new WorkflowTestEnvironment({ workflows: [quick, again] });
  assert.equal(await (await env.start(again, { args: [2] })).result(), 0);
});

describe('A child that ends with the error of a step', () => {
  for (const [name, step] of Object.entries(steps)) {
    test(`the error of ${name}, non-retryable: it runs once`, async () => {
      assert.deepEqual(await runs((ctx) => step(ctx, true)), [1, true]);
    });
    test(`the error of ${name}, retryable: it runs again`, async () => {
      assert.deepEqual(await runs((ctx) => step(ctx, false)), [2, false]);
    });
    test(`the error of ${name}, handled, and then another one: it runs again`, async () => {
      const body = async (ctx: WorkflowContext): Promise<void> => {
        await Promise.resolve(step(ctx, true)).catch((error: unknown) => {
          throw new Error('the order failed', { cause: error });
        });
      };
      assert.deepEqual(await runs(body), [2, false]);
    });
  }
});
