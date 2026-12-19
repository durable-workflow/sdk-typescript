// Memo and search-attribute upserts: recorded in order with the workflow's
// other commands, held for a blocking command, matched on replay, and
// refused without the Server capability.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, defineWorkflow, replay, type Step, WorkflowRun } from '../../src/index.ts';
import { capabilities } from '../corpus/harness.ts';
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
      const replayed = await replay(tagged, history.events, { capabilities: capabilities() });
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
    const replayed = await replay(changed, history.events, { capabilities: capabilities() });
    assert.equal(replayed.outcome, 'nondeterminism');
  });

  test('are refused without the Server capability, and bad keys are usage errors', async () => {
    const run = new WorkflowRun(tagged, { capabilities: {} });
    const result = await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
    assert.equal(result.outcome, 'refused');
    assert.equal(result.outcome === 'refused' ? result.refusal.capability : null, 'workflow_memo_updates');
    run.dispose();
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
