// What a worker reports for a signal that it can't read, and that it doesn't
// read one which the Server has taken back.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { defineSignal, defineWorkflow, encodeArguments, Worker } from '../../src/index.ts';
import { FakeServer, workflowTask } from './fake-server.ts';

const go = defineSignal<[unknown]>('test.go');
const flow = defineWorkflow(
  'test.flow',
  async (ctx) => {
    const got = await ctx.waitForSignal(go);
    await ctx.sleep(1);
    return got;
  },
  { signals: [go] },
);

type Events = Array<[string, Record<string, unknown>]>;

/** The run waits, and a signal with these arguments comes. */
const arrived = (id: string, args: unknown): Events => [
  ['SignalReceived', { signal_id: id, signal_name: go.name, signal_wait_id: 'w1', arguments: args }],
  ['SignalApplied', { signal_id: id, signal_name: go.name, signal_wait_id: 'w1', sequence: 1 }],
];
const waiting: Events = [
  ['WorkflowStarted', {}],
  ['SignalWaitOpened', { sequence: 1, signal_name: go.name, signal_wait_id: 'w1' }],
];
// The frame of an encrypted value.
const encrypted = { codec: 'avro', blob: 'wwELpww/1sMRygA=' };
const broken = { codec: 'avro', blob: 'AAAA' };
const unknownCodec = { codec: 'morse', blob: 'AAAA' };
const slept: Events = [['TimerScheduled', { sequence: 2, delay_seconds: 1 }]];

async function answers(events: Events, path: string): Promise<Record<string, unknown>> {
  const server = new FakeServer();
  server.workflowTasks.push(workflowTask({ run: 'r1', type: flow.name, arguments: encodeArguments([]), events }));
  const controller = new AbortController();
  const done = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', fetch: server.fetch, logger: {}, workflows: [flow] }).run({ signal: controller.signal });
  try {
    const [request] = await server.until(path, 1, 6_000);
    return request?.body as Record<string, unknown>;
  } finally {
    controller.abort();
    await done;
  }
}

for (const [name, args, reason, more] of [
  ['that is encrypted', encrypted, 'invalid_signal_arguments', []],
  ['with broken data', broken, 'invalid_signal_arguments', []],
  ['with a codec that the SDK does not know', unknownCodec, 'invalid_signal_arguments', []],
  ['with broken data, behind which the workflow has recorded a step', broken, 'payload_type_mismatch', slept],
  ["with an integer that a worker with longs: 'bigint' can read", encodeArguments([2n ** 63n - 1n]), 'payload_type_mismatch', []],
] as const) {
  test(`A signal ${name} is reported as ${reason}, with its place`, async () => {
    const { failure } = (await answers([...waiting, ...arrived('s1', args), ...more], '/fail')) as { failure: Record<string, unknown> };
    assert.deepEqual([failure['reason'], failure['sequence']], [reason, 3]);
    assert.equal(String(failure['message']).includes('"test.go" (ID s1)'), reason === 'invalid_signal_arguments');
    assert.equal(/the TypeScript SDK doesn't support encrypted payloads/.test(String(failure['message'])), args === encrypted);
  });
}

test('A signal that the Server has taken back is not read again', async () => {
  const events: Events = [...waiting, ...arrived('s1', broken), ['SignalRejected', { signal_id: 's1', withdrawn_history_sequences: [3, 4] }], ...arrived('s2', encodeArguments(['good']))];
  const { commands } = (await answers(events, '/complete')) as { commands: Array<Record<string, unknown>> };
  assert.deepEqual(commands.map(({ type }) => type), ['start_timer']);
});
