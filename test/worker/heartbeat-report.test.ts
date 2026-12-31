// What a heartbeat may report: what JSON hands back as it was.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ApplicationFailure, avroDouble } from '../../src/index.ts';
import { heartbeatReport } from '../../src/worker/attempts.ts';

const itself: unknown[] = [];
itself.push(itself);

test('a report is a copy of what was given', () => {
  const details = { rows: [1, 2.5, null, true, 'x'], at: { deep: [[{}]] } };
  const report = heartbeatReport({ message: 'half', current: 1, details });
  assert.deepEqual(report, { message: 'half', current: 1, details });
  details.rows.push('later');
  assert.equal((report['details'] as typeof details).rows.length, 5);
  assert.deepEqual(heartbeatReport({}), {});
});

for (const [name, value] of Object.entries({
  undefined: undefined,
  function: () => 1,
  NaN: Number.NaN,
  bigint: 1n,
  Date: new Date(0),
  Map: new Map([['a', 1]]),
  Uint8Array: new Uint8Array([1]),
  Buffer: Buffer.from('a'),
  avroDouble: avroDouble(1),
  'lone surrogate': '\ud800',
  'array with a hole': new Array<number>(2),
  'array that contains itself': itself,
})) {
  test(`a report with this value is refused for good: ${name}`, () => {
    assert.throws(
      () => heartbeatReport({ details: { rows: [value] } }),
      (error) => error instanceof ApplicationFailure && error.type === 'ActivityCodecError' && error.nonRetryable && /^a heartbeat can't report this value: /.test(error.message),
    );
  });
}
