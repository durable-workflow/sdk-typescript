// Update validators against a real Native Server: the worker declares the
// validator, Native holds each update for a validation task, and the
// validator approves or rejects it against the run's replayed state. A
// rejected update never reaches the handler; Native records it as
// UpdateRejected, which replay passes over.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ApplicationFailure,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  replay,
  type WorkflowDefinition,
  ServerError,
  WorkflowUpdateFailedError,
} from '../../src/index.ts';
import { client, eventually, registered, skip, unique, withWorker } from './support.ts';

const deposit = defineSignal<[number]>('it.validators.deposit');
const close = defineSignal<[]>('it.validators.close');
const withdraw = defineUpdate<[number], number>('it.validators.withdraw');

const account = defineWorkflow(
  'it.validators.account',
  async (ctx) => {
    let balance = 0;
    ctx.setSignalHandler(deposit, (amount) => {
      balance += amount;
    });
    ctx.setUpdateHandler(
      withdraw,
      (amount) => {
        balance -= amount;
        return balance;
      },
      {
        validator: (amount) => {
          if (amount > balance) {
            throw new ApplicationFailure(`insufficient funds: ${balance} < ${amount}`, { type: 'InsufficientFunds' });
          }
        },
      },
    );
    await ctx.waitForSignal(close);
    return balance;
  },
  { signals: [deposit, close], updates: [withdraw], updateValidators: [withdraw] },
);

describe('update validators against a real Native Server', { skip }, () => {
  test('approve an update the state allows and reject one it does not, before acceptance', async () => {
    const taskQueue = unique('ts-it-validators');
    await withWorker({ taskQueue, workflows: [account] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(account, { workflowId: unique('account'), taskQueue });
      await handle.signal(deposit, 30);
      await eventually(async () => {
        const events = (await handle.history()) as unknown as HistoryEvent[];
        return events.some((event) => event.event_type === 'SignalApplied') ? true : undefined;
      });
      assert.equal(await handle.update(withdraw, [20]), 10);
      await assert.rejects(handle.update(withdraw, [11]), (error: unknown) => {
        assert.ok(error instanceof WorkflowUpdateFailedError, String(error));
        assert.ok(error.runId !== null && error.cause instanceof ServerError);
        assert.equal(error.reason, 'update_validator_rejected');
        assert.equal(error.failureType, 'InsufficientFunds');
        assert.match(error.message, /insufficient funds: 10 < 11/);
        return true;
      });
      assert.equal(await handle.update(withdraw, [10]), 0);
      await handle.signal(close);
      assert.equal(await handle.result({ signal: AbortSignal.timeout(60_000) }), 0);
      const events = (await handle.history()) as unknown as HistoryEvent[];
      assert.equal(events.filter((event) => event.event_type === 'UpdateCompleted').length, 2);
      // The rejected update is recorded as UpdateRejected and never accepted or applied.
      assert.equal(events.filter((event) => event.event_type === 'UpdateRejected').length, 1);
      assert.equal(events.filter((event) => event.event_type === 'UpdateAccepted').length, 2);
      const replayed = await replay(account as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, {
        decodePayload: (payload) => fromEnvelope(payload),
      });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    });
  });
});
