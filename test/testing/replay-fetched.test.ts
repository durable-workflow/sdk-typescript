// replay() on what people have: a run's events as `handle.history()` returned them, and its export, both from Server 3.75.0.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { type CodecError, defineActivity, defineSignal, defineWorkflow, type WorkflowContext } from '../../src/index.ts';
import { type HistoryEvent, type HistoryExport, HistoryPayloadError, replay } from '../../src/testing/index.ts';

const recorded = () => JSON.parse(readFileSync(new URL('./fixtures/fetched-run.json', import.meta.url), 'utf8')) as { export: HistoryExport; history: HistoryEvent[] };

const charge = defineActivity<[id: string, cents: number], { id: string; cents: number }>('orders.charge');
const approve = defineSignal<[string]>('orders.approve');
const body = (pause: number) => async (ctx: WorkflowContext, id: string, cents: number) => {
  ctx.now(); // needs the start time
  const { id: receipt, cents: paid } = await ctx.activity(charge, id, cents);
  await ctx.sleep(pause);
  const [who] = await ctx.waitForSignal(approve);
  return { first: receipt, second: (await ctx.activity(charge, `${receipt}-${who}`, paid)).id };
};
const fulfil = defineWorkflow('orders.fulfil', body(1), { signals: [approve] });
const changed = defineWorkflow('orders.fulfil', body(2), { signals: [approve] });

describe('replay() of a run fetched from a Server', () => {
  for (const form of ['history', 'export'] as const) {
    test(`needs nothing but the ${form}`, async () => {
      assert.equal((await replay(fulfil, recorded()[form])).outcome, 'completed');
      assert.equal((await replay(changed, recorded()[form])).outcome, 'nondeterminism');
    });
  }

  for (const payload of [{ codec: 'avro', external_payload: { uri: 's3://a' } }, { codec: 'encrypted', blob: 'abcd' }, { codec: 'avro', blob: '!' }]) {
    test(`a payload that can't be decoded is no change of the code: ${JSON.stringify(payload)}`, async () => {
      const { history } = recorded();
      const completed = history.find((event) => event.event_type === 'ActivityCompleted') as HistoryEvent;
      const result = completed.payload['result'];
      completed.payload['result'] = payload;
      await assert.rejects(replay(fulfil, history), (error: unknown) => error instanceof HistoryPayloadError && /payload at history sequence \d+ cannot be decoded/.test(error.message));
      completed.payload['result'] = result;
      const command = history.find((event) => event.event_type === 'WorkflowStarted')?.payload['command'] as { payload: unknown };
      command.payload = payload;
      await assert.rejects(replay(fulfil, history), (error: unknown) => error instanceof TypeError && /cannot read the input/.test(error.message) && (error.cause as CodecError).name === 'CodecError');
      assert.equal((await replay(fulfil, history, { input: ['o1', 1999] })).outcome, 'completed');
    });
  }

  test('says when the events lack the input, and when an export lacks events', async () => {
    const { history, export: exported } = recorded();
    const started = history.find((event) => event.event_type === 'WorkflowStarted') as HistoryEvent;
    delete started.payload['command'];
    await assert.rejects(replay(fulfil, history), /don't record the run's input/);
    assert.equal((await replay(fulfil, history, { input: ['o1', 1999], startedAt: '2026-12-22T22:52:31Z' })).outcome, 'completed');
    await assert.rejects(replay(fulfil, { ...exported, history_complete: false }), /not complete/);
  });
});
