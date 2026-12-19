import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, encodeArguments, encodePayload, fromEnvelope, implementActivity, payloadToAvroJson, Worker, type WorkerOptions } from '../../src/index.ts';
import { AVRO_JSON_MEMBERS } from '../../src/transport/avro-json-wire.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

const shout = defineActivity<[string], string>('test.shout');
const greet = defineWorkflow('test.greet', async (ctx, name: string) => ({ greeting: `hello ${name}`, shouted: await ctx.activity(shout, name) }));

function info(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  const capabilities: Record<string, unknown> = {};
  for (const member of Object.values(AVRO_JSON_MEMBERS)) {
    capabilities[member] = { supported: true, version: 1 };
  }
  return {
    version: '3.68.0',
    capabilities,
    worker_protocol: { server_capabilities: { avro_json_workflow_task_responses_v2: { supported: true, version: 2 } } },
    ...overrides,
  };
}

/** The Avro JSON envelope of a binary blob, as the Server sends it. */
function avroJson(blob: string): Record<string, unknown> {
  return { codec: 'avro-json', value: JSON.parse(payloadToAvroJson(blob)) };
}

function setup(options: Partial<WorkerOptions> = {}, discovery = info()): { server: FakeServer; worker: Worker } {
  const server = new FakeServer();
  server.handlers.set('/cluster/info', () => ({ status: 200, body: discovery }));
  const worker = new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'q',
    workerId: 'worker-1',
    fetch: server.fetch,
    workflows: [greet],
    activities: [implementActivity(shout, async (_ctx, text) => text.toUpperCase())],
    avroJson: true,
    ...options,
  });
  return { server, worker };
}

async function running(subject: Worker, body: () => Promise<void>): Promise<void> {
  const controller = new AbortController();
  const done = subject.run({ signal: controller.signal });
  try {
    await body();
  } finally {
    controller.abort();
    await done;
  }
}

describe('Worker Avro JSON payloads', () => {
  test('a worker with workflows asks for Avro JSON workflow-task responses at registration', async () => {
    const { server, worker } = setup();
    await running(worker, async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok((registration!.body['capabilities'] as string[]).includes('avro_json_workflow_task_responses_v2'));
    });
  });

  test('an activity-only worker, a Server without the v2 descriptor, or the option off asks for nothing', async () => {
    for (const { options, discovery } of [
      { options: { workflows: [] }, discovery: info() },
      { options: {}, discovery: info({ worker_protocol: { server_capabilities: {} } }) },
      { options: { avroJson: false }, discovery: info() },
    ]) {
      const { server, worker } = setup(options, discovery);
      await running(worker, async () => {
        const [registration] = await server.until('/worker/register');
        assert.ok(!(registration!.body['capabilities'] as string[]).some((flag) => flag.startsWith('avro_json')));
      });
    }
  });

  test('Avro JSON task payloads decode, and commands and activity results go back as Avro JSON', async () => {
    const { server, worker } = setup();
    server.workflowTasks.push(
      workflowTask({
        run: 'g1',
        type: 'test.greet',
        arguments: avroJson(encodeArguments(['ada']).blob),
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.shout' }],
          ['ActivityCompleted', { sequence: 1, result: avroJson(encodePayload('ADA')) }],
        ],
      }),
    );
    server.activityTasks.push(activityTask({ id: 'a1', type: 'test.shout', arguments: avroJson(encodeArguments(['grace']).blob) }));
    await running(worker, async () => {
      const [completion] = await server.until('/workflow-tasks/wt-g1-3/complete');
      const command = (completion!.body['commands'] as Array<Record<string, unknown>>)[0]!;
      assert.equal(command['type'], 'complete_workflow');
      const result = command['result'] as Record<string, unknown>;
      assert.equal(result['codec'], 'avro-json');
      const [activity] = await server.until('/activity-tasks/at-a1/complete');
      const value = activity!.body['result'] as Record<string, unknown>;
      assert.equal(value['codec'], 'avro-json');
      assert.deepEqual(value['value'], JSON.parse(payloadToAvroJson(encodePayload('GRACE'))));
    });
  });

  test('a refused workflow completion is resent with binary commands', async () => {
    const { server, worker } = setup();
    let refusals = 0;
    server.handlers.set('/workflow-tasks/wt-g2-3/complete', (body) => {
      if (JSON.stringify(body).includes('"avro-json"')) {
        refusals++;
        return { status: 422, body: { reason: 'validation_failed', message: 'unsupported_payload_codec: the workflow worker Avro JSON switch is off' } };
      }
      return undefined;
    });
    server.workflowTasks.push(
      workflowTask({
        run: 'g2',
        type: 'test.greet',
        arguments: encodeArguments(['lin']),
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.shout' }],
          ['ActivityCompleted', { sequence: 1, result: { codec: 'avro', blob: encodePayload('LIN') } }],
        ],
      }),
    );
    await running(worker, async () => {
      const calls = await server.until('/workflow-tasks/wt-g2-3/complete', 2);
      assert.equal(refusals, 1);
      const result = (calls[1]!.body['commands'] as Array<Record<string, unknown>>)[0]!['result'] as { codec: string; blob: string };
      assert.equal(result.codec, 'avro');
      assert.deepEqual(fromEnvelope(result), { greeting: 'hello lin', shouted: 'LIN' });
    });
  });
});
