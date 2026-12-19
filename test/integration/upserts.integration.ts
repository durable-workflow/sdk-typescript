// Memo and search-attribute upserts from workflow code against a real
// Native Server, replayed offline afterwards.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineWorkflow, fromEnvelope, type HistoryEvent, replay, ServerError, type WorkflowDefinition } from '../../src/index.ts';
import { client, control, registered, skip, unique, withWorker } from './support.ts';

const attribute = `TsItStage${Date.now().toString(36)}`;

const tagged = defineWorkflow('it.upserts.tagged', async (ctx) => {
  ctx.upsertMemo({ customer: 'acme', step: 1 });
  ctx.upsertSearchAttributes({ [attribute]: 'started' }, { [attribute]: 'keyword' });
  await ctx.sleep(1);
  ctx.upsertMemo({ step: 2, customer: null });
  ctx.upsertSearchAttributes({ [attribute]: 'finished' });
  return 'done';
});

describe('memo and search-attribute upserts against a real Native Server', { skip }, () => {
  test('a workflow upserts its memo and search attributes, and the history replays', async () => {
    await control()
      .request('register search attribute', '/search-attributes', { plane: 'control', body: { name: attribute, type: 'keyword' } })
      .catch((error: unknown) => {
        if (!(error instanceof ServerError && error.status === 409)) {
          throw error;
        }
      });
    const taskQueue = unique('ts-it-upserts');
    await withWorker({ taskQueue, workflows: [tagged] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(tagged, { workflowId: unique('upserts'), taskQueue });
      assert.equal(await handle.result({ signal: AbortSignal.timeout(60_000) }), 'done');
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      assert.equal(types.filter((type) => type === 'MemoUpserted').length, 2, types.join(','));
      assert.equal(types.filter((type) => type === 'SearchAttributesUpserted').length, 2, types.join(','));
      const raw = (await handle.describe()).raw;
      assert.deepEqual(raw['memo'], { step: 2 });
      assert.equal((raw['search_attributes'] as Record<string, unknown>)[attribute], 'finished');
      const replayed = await replay(tagged as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, {
        capabilities: { memo_upserts: true, search_attribute_upserts: true },
        decodePayload: (payload) => fromEnvelope(payload),
      });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    });
  });
});
