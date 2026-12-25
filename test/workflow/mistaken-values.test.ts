// A mistake in a value must not end a run: the Server refuses the task, and the
// run goes on when the code is corrected. So the SDK sends such a value. An error
// that the workflow itself can cause, a side effect that throws, is recorded.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ApplicationFailure, defineActivity, defineSignal, defineWorkflow, replay, withActivityOptions, type WorkflowContext } from '../../src/index.ts';
import { localFailure } from '../../src/worker/attempts.ts';
import { drive } from './support.ts';

const work = defineActivity<[], string>('work');
const go = defineSignal('go');
type Body = (ctx: WorkflowContext) => PromiseLike<unknown> | unknown;

/** How the first task of a workflow ends: with the message of its failure, or null. */
async function failure(body: Body): Promise<string | null> {
  const { results } = await drive(defineWorkflow('test.refused', async (ctx) => await body(ctx)), []);
  const step = results[0]?.steps.at(-1);
  return step?.kind === 'command' && step.command['type'] === 'fail_workflow' ? `${String(step.command['exception_type'])}: ${String(step.command['message'])}` : null;
}

describe('a mistaken value that only the Server refuses or changes', () => {
  const values: Array<[name: string, write: (ctx: WorkflowContext, mistaken: boolean) => unknown]> = [
    ['the key of a race member', (ctx, mistaken) => ctx.race({ [mistaken ? 'a ' : 'a']: ctx.activity(work), b: ctx.sleep(1) })],
    ['the key of a member that is decided at once', (ctx, mistaken) => ctx.race({ [mistaken ? 'a ' : 'a']: ctx.condition('k', () => true), b: ctx.sleep(1) })],
    ['a workflow ID', (ctx, mistaken) => ctx.signalExternalWorkflow(mistaken ? 'order-1 ' : 'order-1', go)],
    ['a run ID', (ctx, mistaken) => ctx.signalExternalWorkflow({ workflowId: 'order-1', runId: mistaken ? 'run ' : 'run' }, go)],
    ['an error type of a retry policy', (ctx, mistaken) => ctx.activity(withActivityOptions(work, { retryPolicy: { nonRetryableErrorTypes: [mistaken ? ' ' : 'NoCredit'] } }))],
    ['the reason of a failed stream', (ctx, mistaken) => ctx.failWorkflowStream('out', mistaken ? ' ' : 'broken')],
    ['a map as a search attribute', (ctx, mistaken) => ctx.upsertSearchAttributes({ A: mistaken ? {} : 'x' })],
    ['a search attribute of another type', (ctx, mistaken) => ctx.upsertSearchAttributes({ A: mistaken ? 'x' : 2 }, { A: 'int' })],
  ];
  const workflow = (write: (typeof values)[number][1], mistaken: boolean) =>
    defineWorkflow('test.mistaken', async (ctx) => {
      await ctx.activity(work);
      await write(ctx, mistaken);
      await ctx.sleep(9);
    });
  const fails = (steps: readonly { kind: string; command?: Record<string, unknown> }[]) => steps.some((step) => step.command?.['type'] === 'fail_workflow');

  for (const [name, write] of values) {
    test(`${name}: the run stays open, and goes on with the corrected code`, async () => {
      const { history } = await drive(workflow(write, false), [(h) => h.complete(1, 'ok')]);
      const before = history.events.findIndex((event) => event.event_type === 'ActivityCompleted') + 1;
      for (const events of [history.events.slice(0, before), history.events]) {
        const mistaken = await replay(workflow(write, true), events);
        assert.notEqual(mistaken.outcome, 'failed', JSON.stringify(mistaken));
        assert.equal('steps' in mistaken && fails(mistaken.steps as never), false);
        assert.equal((await replay(workflow(write, false), events)).outcome, 'open');
      }
    });
  }
});

test('an error type with spaces at its ends still ends the attempts of a local activity', () => {
  const failed = { kind: 'failed', failure: { type: 'NoCredit', message: 'no credit', non_retryable: false }, heartbeats: [] } as const;
  assert.equal(localFailure(failed as never, { non_retryable_error_types: [' NoCredit '] } as never).nonRetryable, true);
  assert.equal(localFailure(failed as never, { non_retryable_error_types: ['Other'] } as never).nonRetryable, false);
});

describe('a side effect whose function throws', () => {
  const cases: Array<[name: string, thrown: unknown, expected: unknown[]]> = [
    ['an error', new RangeError('too far'), ['too far', 'RangeError', false, undefined]],
    ['an ApplicationFailure', new ApplicationFailure('no credit', { type: 'NoCredit', nonRetryable: true, details: { missing: 5 } }), ['no credit', 'NoCredit', true, { missing: 5 }]],
    ['something else', 'plain', ['plain', 'Error', false, undefined]],
  ];
  for (const [name, thrown, expected] of cases) {
    test(`${name}: the workflow can go on, and a replay sees the same error without running the function`, async () => {
      let calls = 0;
      const definition = defineWorkflow('test.throws', async (ctx) => {
        let seen: unknown[] = [];
        try {
          await ctx.sideEffect(() => {
            calls++;
            throw thrown;
          });
        } catch (error) {
          assert.ok(error instanceof ApplicationFailure);
          seen = [error.message, error.type, error.nonRetryable, error.details];
        }
        await ctx.sleep(5);
        await ctx.sideEffect(() => 'after');
        return seen;
      });
      for (const mode of ['warm', 'cold'] as const) {
        calls = 0;
        const { results, history } = await drive(definition, [(h) => h.fire(2)], undefined, mode);
        assert.deepEqual(results.at(-1)?.outcome === 'completed' ? (results.at(-1) as { result: unknown }).result : results.at(-1), expected);
        assert.equal(calls, 1);
        const again = await replay(definition, history.events);
        assert.equal(again.outcome, 'completed', JSON.stringify(again));
        assert.equal(calls, 1);
      }
    });
  }

  test('an error that the workflow does not catch fails the run as before', async () => {
    assert.equal(
      await failure((ctx) =>
        ctx.sideEffect(() => {
          throw new RangeError('too far');
        }),
      ),
      'RangeError: too far',
    );
  });
});
