// Update validators: declared on the workflow definition, set with the
// handler, and run against state replayed from history.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ApplicationFailure, defineSignal, defineUpdate, defineWorkflow, WorkflowRun } from '../../src/index.ts';
import { capabilities } from '../corpus/harness.ts';
import { drive } from './support.ts';

const add = defineSignal<[number]>('test.add');
const withdraw = defineUpdate<[number], number>('test.withdraw');
const done = defineSignal<[]>('test.done');

const account = defineWorkflow(
  'test.account',
  async (ctx) => {
    let balance = 0;
    ctx.setSignalHandler(add, (amount) => {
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
    await ctx.waitForSignal(done);
    return balance;
  },
  { signals: [add, done], updates: [withdraw], updateValidators: [withdraw] },
);

async function replayed(signals: number[]): Promise<WorkflowRun> {
  const { history } = await drive(account, signals.map((amount) => (h) => h.signal('test.add', [amount])));
  const run = new WorkflowRun(account, { capabilities: capabilities() });
  const result = await run.activate(history.events);
  assert.equal(result.outcome, 'open', JSON.stringify(result));
  return run;
}

describe('update validators', () => {
  test('defineWorkflow lists validated updates, which must be declared updates', () => {
    assert.deepEqual(account.updateValidators, ['test.withdraw']);
    assert.throws(() => defineWorkflow('test.bad', async () => null, { updateValidators: [withdraw] }), /which updates does not list/);
  });

  test('approve against the replayed state, and reject with what the validator threw', async () => {
    const run = await replayed([30, 20]);
    assert.deepEqual(run.validateUpdate('test.withdraw', [50]), { found: true });
    const verdict = run.validateUpdate('test.withdraw', [51]);
    assert.equal(verdict.found, true);
    assert.ok(verdict.found && verdict.rejection instanceof ApplicationFailure);
    assert.match(String((verdict as { rejection: Error }).rejection.message), /insufficient funds: 50 < 51/);
    run.dispose();
  });

  test('an update with no validator set is reported as not found', async () => {
    const run = await replayed([]);
    assert.deepEqual(run.validateUpdate('test.other', [1]), { found: false });
    run.dispose();
  });

  test('an async validator and a validator that makes a durable call are faults, not verdicts', async () => {
    const shapes = [
      (ctx: Parameters<Parameters<typeof defineWorkflow>[1]>[0]) =>
        ctx.setUpdateHandler(withdraw, (amount: number) => amount, { validator: (async () => undefined) as unknown as () => void }),
      (ctx: Parameters<Parameters<typeof defineWorkflow>[1]>[0]) =>
        ctx.setUpdateHandler(withdraw, (amount: number) => amount, {
          validator: () => {
            void ctx.sleep(1);
          },
        }),
    ];
    for (const shape of shapes) {
      const definition = defineWorkflow(
        'test.faulty',
        async (ctx) => {
          shape(ctx);
          await ctx.waitForSignal(done);
        },
        { signals: [done], updates: [withdraw], updateValidators: [withdraw] },
      );
      const run = new WorkflowRun(definition, { capabilities: capabilities() });
      await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
      const verdict = run.validateUpdate('test.withdraw', [1]);
      assert.equal(verdict.found, true);
      assert.equal(typeof (verdict as { fault?: string }).fault, 'string');
      run.dispose();
    }
  });

  test('the validator does not run on the live path; the handler applies the update', async () => {
    const { results } = await drive(account, [(h) => h.signal('test.add', [10]), (h) => h.update('test.withdraw', [4]), (h) => h.signal('test.done')]);
    const final = results.at(-1);
    assert.equal(final?.outcome, 'completed');
    assert.equal(final?.outcome === 'completed' ? final.result : null, 6);
  });
});
