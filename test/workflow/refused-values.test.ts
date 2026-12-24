// Values that no Server can accept are refused in the line where the workflow
// writes them, with the name of the option. Sent, they would repeat the
// workflow task without end.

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

describe('a value that no Server accepts', () => {
  const refused: Array<[name: string, body: Body, message: RegExp]> = [
    ['a race member key with spaces at its ends', (ctx) => ctx.race({ ' a ': ctx.activity(work), b: ctx.sleep(1) }), /TypeError: ctx\.race\(\).* member key " a " must not be empty or have spaces at its ends/],
    ['a blank member key', (ctx) => ctx.any({ '  ': ctx.activity(work), b: ctx.sleep(1) }), /member key "  " must not/],
    ['a workflow ID with spaces at its ends', (ctx) => ctx.signalExternalWorkflow(' order-1', go), /TypeError: ctx\.signalExternalWorkflow\(\) takes a target workflow id/],
    ['a run ID with spaces at its ends', (ctx) => ctx.signalExternalWorkflow({ workflowId: 'order-1', runId: 'run ' }, go), /TypeError: a signalExternalWorkflow\(\) target runId/],
    ['a blank error type in a retry policy', (ctx) => ctx.activity(withActivityOptions(work, { retryPolicy: { nonRetryableErrorTypes: ['  '] } })), /TypeError: retryPolicy\.nonRetryableErrorTypes/],
    ['a blank reason of a failed stream', (ctx) => ctx.failWorkflowStream('out', '  '), /TypeError: a workflow stream's error reason must not be blank/],
    ['a map as a search attribute', (ctx) => ctx.upsertSearchAttributes({ A: {} }), /TypeError: upsertSearchAttributes\(\) A must be a text, a number, a boolean or a list of texts, or null to clear it/],
    ['a list of numbers as a search attribute', (ctx) => ctx.upsertSearchAttributes({ A: [1] }), /A must be a text, a number/],
    ['a text for a number', (ctx) => ctx.upsertSearchAttributes({ A: '2' }, { A: 'int' }), /A must be a whole number, as its type is int/],
    ['a fraction for a whole number', (ctx) => ctx.upsertSearchAttributes({ A: 1.5 }, { A: 'int' }), /A must be a whole number/],
    ['a text for a boolean', (ctx) => ctx.upsertSearchAttributes({ A: 'true' }, { A: 'bool' }), /A must be true or false/],
    ['a number for a keyword', (ctx) => ctx.upsertSearchAttributes({ A: 2 }, { A: 'keyword' }), /A must be a text, as its type is keyword/],
    ['a text for a list', (ctx) => ctx.upsertSearchAttributes({ A: 'x' }, { A: 'keyword_list' }), /A must be a list of texts/],
  ];
  for (const [name, body, message] of refused) {
    test(`${name} fails the run at once`, async () => {
      assert.match(String(await failure(body)), message);
    });
  }

  test('every value that fits its declared type is sent', async () => {
    const fits = { string: 'x', keyword: ' ', keyword_list: ['a', ''], int: 2, float: 2.5, bool: false, datetime: '2026-12-24T10:00:00Z' } as const;
    for (const [type, value] of Object.entries(fits)) {
      const { results } = await drive(
        defineWorkflow('test.fits', async (ctx) => {
          ctx.upsertSearchAttributes({ A: value }, { A: type as keyof typeof fits });
          ctx.upsertSearchAttributes({ A: value });
          ctx.upsertSearchAttributes({ A: null }, { A: type as keyof typeof fits });
        }),
        [],
      );
      assert.deepEqual(results[0]?.steps.map((step) => (step.kind === 'command' ? step.command['attributes'] ?? step.command['type'] : step.kind)), [{ A: value }, { A: value }, { A: null }, 'complete_workflow']);
    }
  });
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
