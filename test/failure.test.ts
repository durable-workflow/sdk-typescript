// The message of a failure report. The Server refuses a failure without one.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ApplicationFailure } from '../src/index.ts';
import { failureReport } from '../src/failure.ts';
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

test('any other message stays as it is', () => {
  assert.equal(failureReport(new Error('  no credit ')).message, '  no credit ');
  assert.equal(failureReport(undefined).message, 'undefined');
});
