// What a heartbeat may report: what JSON hands back as it was.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ApplicationFailure, avroDouble, defineActivity, defineWorkflow, encodeArguments, implementActivity, Worker } from '../../src/index.ts';
import { heartbeatReport } from '../../src/worker/attempts.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

/** What `slice()` can leave of a text, and what a report makes of it. */
const [half, whole] = ['said: 👍'.slice(0, 7), 'said: \ufffd'];
const itself: unknown[] = [];
itself.push(itself);

test('a report is a copy of what was given', () => {
  const details = { rows: [1, 2.5, null, true, 'x'], at: { deep: [[{}]] } };
  const report = heartbeatReport({ message: 'half', current: 1, details }, 1000);
  assert.deepEqual(report, { message: 'half', current: 1, details });
  details.rows.push('later');
  assert.equal((report['details'] as typeof details).rows.length, 5);
  assert.deepEqual(heartbeatReport({}, 1000), {});
  assert.deepEqual(heartbeatReport({ message: half, details: { rows: [half] } }, 1000), { message: whole, details: { rows: [whole] } });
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
  'array with a hole': new Array<number>(2),
  'array that contains itself': itself,
})) {
  test(`a report with this value is refused for good: ${name}`, () => {
    assert.throws(
      () => heartbeatReport({ details: { rows: [value] } }, 100_000),
      (error) => error instanceof ApplicationFailure && error.type === 'ActivityCodecError' && error.nonRetryable && /^a heartbeat can't report this value: /.test(error.message),
    );
  });
}

test('the details nest at most 16 levels, and are the first themselves', () => {
  const nested = (levels: number): Record<string, unknown> => ({ at: Array.from({ length: levels - 1 }).reduce<unknown>((inner, _none, index) => (index % 2 === 0 ? [inner] : { inner }), 1) });
  const deepest = nested(16);
  assert.deepEqual(heartbeatReport({ details: deepest }, 1000), { details: deepest });
  assert.throws(() => heartbeatReport({ details: nested(17) }, 1000), (error) => error instanceof ApplicationFailure && error.nonRetryable && /\.details: nesting exceeds 16 levels$/.test(error.message));
});

test("a failure's details that can't be sent are left out, and the log says so once", async () => {
  const pay = defineActivity<[], void>('test.pay');
  const flow = defineWorkflow('test.flow', (ctx) => ctx.localActivity(pay));
  const server = new FakeServer();
  server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
  const logged: string[] = [];
  const logger = { warn: (message: string) => void logged.push(message) };
  const activities = [implementActivity(pay, () => Promise.reject(ApplicationFailure.nonRetryable('declined', 'Declined', () => 1)))];
  const controller = new AbortController();
  const done = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', fetch: server.fetch, logger, workflows: [flow], activities }).run({ signal: controller.signal });
  const leftOut = (): number => logged.filter((message) => message.startsWith("the details of an activity's failure can't be sent")).length;
  try {
    server.activityTasks.push(activityTask({ id: 'a', type: pay.name, arguments: encodeArguments([]) }));
    const [failed] = await server.until('/at-a/fail');
    const failure = failed?.body['failure'] as Record<string, unknown>;
    assert.deepEqual([failure['type'], failure['message'], 'details' in failure, leftOut()], ['Declined', 'declined', false, 1]);
    server.workflowTasks.push(workflowTask({ run: 'r1', type: flow.name, arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }));
    const [completed] = await server.until('/complete');
    const record = (completed?.body['commands'] as Record<string, unknown>[])[0];
    assert.deepEqual([record?.['exception_type'], record?.['message'], 'failure_details' in (record ?? {}), leftOut()], ['Declined', 'declined', false, 2]);
  } finally {
    controller.abort();
    await done;
  }
});
