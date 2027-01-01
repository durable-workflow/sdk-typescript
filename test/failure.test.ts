// The message of a failure report. The Server refuses a failure without one.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ApplicationFailure, FailureCause, fromEnvelope } from '../src/index.ts';
import { CAUSE_LIMITS, failureCauses, failureReport } from '../src/failure.ts';
import { localFailure } from '../src/worker/attempts.ts';

test('an error without a message gets a sentence that names its type', () => {
  for (const [thrown, type, retryable] of [
    [new Error(), 'Error', true],
    [new RangeError(' \n '), 'RangeError', true],
    ['', 'TypeScriptActivityFailure', true],
    [new ApplicationFailure('', { type: 'NoCredit', nonRetryable: true }), 'NoCredit', false],
  ] as const) {
    const report = failureReport(thrown, 'TypeScriptActivityFailure');
    const expected = { type, message: `${type} was thrown without a message.` };
    assert.deepEqual(report, { ...expected, non_retryable: !retryable });
    const local = localFailure({ kind: 'failed', failure: report, heartbeats: [] }, null as never);
    assert.deepEqual([local.type, local.message, local.nonRetryable], [expected.type, expected.message, !retryable]);
  }
});

test('half an emoji in the type, message, details or cause becomes a replacement character', () => {
  const half = 'said: 👍'.slice(0, 7);
  const whole = 'said: \ufffd';
  const error = new ApplicationFailure(half, { type: half, details: { rows: [half] }, cause: new FailureCause(half, { type: 'a.b' }) });
  const report = failureReport(error);
  assert.deepEqual([report.type, report.message, fromEnvelope(report.details as never)], [whole, whole, { rows: [whole] }]);
  assert.deepEqual(failureCauses(error, CAUSE_LIMITS), [{ type: 'a.b', message: whole }]);
  assert.deepEqual(failureReport(Object.assign(new Error(half), { name: half })), { type: whole, message: whole, non_retryable: false });
  assert.equal(failureReport(new Error(`${'x'.repeat(4094)}👍 and more`)).message, `${'x'.repeat(4094)}\ufffd…`);
});

test('details that throw when they are copied are left out, and the failure is reported', () => {
  const throws = () => {
    throw new Error('not for you');
  };
  for (const handler of [{ ownKeys: throws }, { getPrototypeOf: throws }]) {
    for (const details of [new Proxy({}, handler), { rows: [new Proxy({}, handler)] }]) {
      const reasons: Error[] = [];
      const report = failureReport(new ApplicationFailure('said: \ud83d', { type: 'NoCredit', details }), 'Error', (reason) => reasons.push(reason));
      assert.deepEqual(report, { type: 'NoCredit', message: 'said: \ufffd', non_retryable: false });
      assert.match(String(reasons), /could not be inspected/);
    }
  }
});

test('any other message stays as it is', () => {
  assert.equal(failureReport(new Error('  no credit ')).message, '  no credit ');
  assert.equal(failureReport(undefined).message, 'undefined');
});
