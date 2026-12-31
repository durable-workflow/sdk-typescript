// Memo and search-attribute upserts: recorded in order with the workflow's
// other commands, held for a blocking command, matched on replay, and
// refused without the Server capability.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, defineWorkflow, replay, type SearchAttributeType, type Step, WorkflowRun } from '../../src/index.ts';
import { drive } from './support.ts';

function commands(result: ActivationResult | undefined): Array<Record<string, unknown>> {
  return (result?.steps ?? []).filter((step): step is Extract<Step, { kind: 'command' }> => step.kind === 'command').map((step) => step.command);
}

const tagged = defineWorkflow('test.tagged', async (ctx) => {
  ctx.upsertMemo({ customer: 'acme', step: 1 });
  ctx.upsertSearchAttributes({ Stage: 'started' }, { Stage: 'keyword' });
  await ctx.sleep(5);
  ctx.upsertMemo({ step: 2, customer: null });
  return 'done';
});

describe('memo and search-attribute upserts', () => {
  test('are sent in order with the blocking command and replay cleanly', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(tagged, [(h) => h.fire(3)], undefined, mode);
      assert.deepEqual(commands(results[0]), [
        { type: 'upsert_memo', entries: { customer: 'acme', step: 1 } },
        { type: 'upsert_search_attributes', attributes: { Stage: 'started' }, attribute_types: { Stage: 'keyword' } },
        { type: 'start_timer', delay_seconds: 5 },
      ]);
      assert.deepEqual(commands(results[1]), [{ type: 'upsert_memo', entries: { step: 2, customer: null } }, { type: 'complete_workflow', result: 'done' }]);
      const replayed = await replay(tagged, history.events);
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    }
  });

  test('code that drops an upsert on replay is nondeterministic', async () => {
    const { history } = await drive(tagged, [(h) => h.fire(3)]);
    const changed = defineWorkflow('test.tagged', async (ctx) => {
      ctx.upsertSearchAttributes({ Stage: 'started' }, { Stage: 'keyword' });
      await ctx.sleep(5);
      return 'done';
    });
    const replayed = await replay(changed, history.events);
    assert.equal(replayed.outcome, 'nondeterminism');
  });

  test('a search attribute goes out as written', async () => {
    const cases: Array<[value: unknown, type: SearchAttributeType | null]> = [
      ['  x  ', 'keyword'], ['', 'string'], ['  2026-12-24T10:00:00Z ', null], [['  a ', ''], 'keyword_list'], [2, 'int'], [false, 'bool'], [null, null],
      // The longest that the Server takes, in bytes.
      ['é'.repeat(1024), 'string'], ['é'.repeat(1024), null], [`${'é'.repeat(127)} `, 'keyword'], [['é'.repeat(127)], null],
    ];
    for (const [value, type] of cases) {
      const definition = defineWorkflow('test.attribute', async (ctx) => {
        ctx.upsertSearchAttributes({ A: value }, type === null ? undefined : { A: type });
      });
      const { results } = await drive(definition, []);
      assert.deepEqual(commands(results[0])[0]?.['attributes'], { A: value }, `${JSON.stringify(value).slice(0, 40)} as ${type}`);
    }
  });

  test('a workflow can catch what the Server never takes', async () => {
    const cases: Array<[attributes: Record<string, unknown>, types: Record<string, SearchAttributeType> | undefined, message: RegExp]> = [
      [{ Note: 'é'.repeat(1025) }, undefined, /\[Note\]: a text can have 2048 bytes, and this one has 2050$/],
      [{ Note: `${'y'.repeat(2048)} ` }, { Note: 'string' }, /\[Note\]: a text can have 2048 bytes, and this one has 2049$/],
      [{ Stage: 'é'.repeat(128) }, { Stage: 'keyword' }, /\[Stage\]: a keyword can have 255 bytes, and this one has 256$/],
      [{ Tags: ['a', 'é'.repeat(128)] }, undefined, /\[Tags\]: a list item can have 255 bytes, and this one has 256$/],
      [{ 'order-total': 1 }, undefined, /\[order-total\]: a name has 1 to 64 letters/],
      [Object.fromEntries(Array.from({ length: 101 }, (_, n) => [`A${n}`, n])), undefined, /100 attributes at once, not 101$/],
    ];
    for (const [attributes, types, message] of cases) {
      const definition = defineWorkflow('test.attribute', async (ctx) => {
        try {
          ctx.upsertSearchAttributes(attributes, types);
        } catch (error) {
          return (error as Error).message;
        }
        return null;
      });
      const { results } = await drive(definition, []);
      assert.match(String(results[0]?.outcome === 'completed' ? results[0].result : ''), message);
    }
  });

  test('bad keys are usage errors', async () => {
    const bad = defineWorkflow('test.bad-key', async (ctx) => {
      try {
        ctx.upsertMemo({ '123': 'x' });
      } catch (error) {
        return (error as Error).message;
      }
      return null;
    });
    const { results } = await drive(bad, []);
    assert.match(String(results[0]?.outcome === 'completed' ? results[0].result : ''), /not a number/);
  });
});
