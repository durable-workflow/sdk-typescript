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

  test('spaces and empty texts that the Server refuses go out as Server 3.76 recorded them', async () => {
    const long = 'é'.repeat(127);
    const cases: Array<[value: unknown, type: SearchAttributeType | null, sent: unknown]> = [
      // A date.
      ['  2026-12-24T10:00:00Z ', 'datetime', '2026-12-24T10:00:00Z'],
      ['\t2026-12-24T10:00:00.5+01:00\n', null, '2026-12-24T10:00:00.5+01:00'],
      ['  2026-12-24T10:00:00Z ', 'keyword', '  2026-12-24T10:00:00Z '],
      // Over the limit because of the spaces. The limits count bytes.
      [`${long}  `, 'keyword', long],
      [`${long}  `, 'string', `${long}  `],
      [`${long} `, 'keyword', `${long} `],
      [`${long}xy  `, 'keyword', `${long}xy  `],
      [`${'y'.repeat(2048)}  `, 'string', 'y'.repeat(2048)],
      [`${'y'.repeat(2048)}  `, null, 'y'.repeat(2048)],
      [[`${long}  `, ' a ', ''], 'keyword_list', [long, ' a ', '']],
      // An empty text clears an attribute whose type has none.
      ...(['int', 'float', 'bool', 'datetime', 'keyword_list'] as const).flatMap((type): typeof cases => [['', type, null], ['  ', type, null]]),
      // Everything else goes out as written.
      ...(['keyword', 'string', null] as const).flatMap((type): typeof cases => [['', type, ''], ['  ', type, '  '], ['  x  ', type, '  x  ']]),
      [2, 'int', 2],
      [false, 'bool', false],
    ];
    for (const [value, type, sent] of cases) {
      const definition = defineWorkflow('test.attribute', async (ctx) => {
        ctx.upsertSearchAttributes({ A: value }, type === null ? undefined : { A: type });
      });
      const { results } = await drive(definition, []);
      assert.deepEqual(commands(results[0])[0]?.['attributes'], { A: sent }, `${JSON.stringify(value).slice(0, 40)} as ${type}`);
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
