import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { setImmediate } from 'node:timers/promises';

import { avroJsonToPayload, CodecError, fromEnvelope, HttpTransport, payloadToAvroJson, toEnvelope, TransportError } from '../../src/index.ts';
import {
  AVRO_JSON_MEMBERS,
  AvroJsonState,
  avroJsonBody,
  avroJsonRoute,
  binaryEnvelopes,
  unsupportedPayloadCodec,
} from '../../src/transport/avro-json-wire.ts';

/** A cluster-info answer that advertises every Avro JSON member, with overrides. */
function avroJsonInfo(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  const capabilities: Record<string, unknown> = {};
  for (const member of Object.values(AVRO_JSON_MEMBERS)) {
    capabilities[member] = { supported: true, version: 1 };
  }
  return {
    capabilities,
    worker_protocol: { server_capabilities: { avro_json_workflow_task_responses_v2: { supported: true, version: 2 } } },
    limits: { max_payload_bytes: 2 * 1024 * 1024, max_workflow_task_completion_bytes: 32 * 1024 * 1024 },
    ...overrides,
  };
}

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

/** The Avro JSON envelope text of a value. */
function avroJsonEnvelope(value: unknown): string {
  return `{"codec":"avro-json","value":${payloadToAvroJson(toEnvelope(value).blob)}}`;
}

// A map whose datum lists "b" before the integer-like "10", which JSON.parse
// would move to the front.
const orderedDatum = '{"value":{"durable_workflow.protocol.MapValue":{"entries":{"b":{"value":{"durable_workflow.protocol.LongValue":{"long":1}}},"10":{"value":{"durable_workflow.protocol.StringValue":{"string":"ten"}}}}}}}';

describe('Avro JSON routes', () => {
  const envelope = toEnvelope('x');

  test('signals, updates and stream appends convert only with a request or message key', () => {
    assert.deepEqual(avroJsonRoute('/workflows/w/signal/s', { request_id: 'r', input: envelope }), { member: AVRO_JSON_MEMBERS.signal, slots: [['input']], completion: false });
    assert.equal(avroJsonRoute('/workflows/w/signal/s', { input: envelope }), null);
    assert.equal(avroJsonRoute('/workflows/w/signal/s', { request_id: '', input: envelope }), null);
    assert.equal(avroJsonRoute('/workflows/w/runs/r/signal/s', { request_id: 'r' })?.member, AVRO_JSON_MEMBERS.selectedRunSignal);
    assert.equal(avroJsonRoute('/workflows/w/update/u', { request_id: 'r' })?.member, AVRO_JSON_MEMBERS.update);
    assert.equal(avroJsonRoute('/workflows/w/runs/r/update/u', { request_id: 'r' })?.member, AVRO_JSON_MEMBERS.update);
    assert.equal(avroJsonRoute('/workflows/w/message-streams/s/messages', { message_id: 'm' })?.member, AVRO_JSON_MEMBERS.messageStream);
    assert.equal(avroJsonRoute('/workflows/w/message-streams/s/messages', { request_id: 'm' }), null);
  });

  test('signal-with-start converts the signal input and leaves the start input binary', () => {
    assert.deepEqual(avroJsonRoute('/workflows/w/signal-with-start/s', { request_id: 'r' })?.slots, [['signal_input']]);
    assert.equal(avroJsonRoute('/workflows', { workflow_id: 'w', input: envelope }), null);
  });

  test('worker reports convert their payload members', () => {
    assert.deepEqual(avroJsonRoute('/worker/activity-tasks/t/complete', {})?.slots, [['result']]);
    assert.deepEqual(avroJsonRoute('/worker/activity-tasks/t/fail', {})?.slots, [['failure', 'details']]);
    assert.deepEqual(avroJsonRoute('/worker/activity-tasks/t/heartbeat', {})?.slots, [['details']]);
    assert.deepEqual(avroJsonRoute('/worker/query-tasks/t/complete', {})?.slots, [['result_envelope']]);
    const commands = avroJsonRoute('/worker/workflow-tasks/t/complete', {
      commands: [{ type: 'record_side_effect' }, { type: 'start_timer' }, { type: 'record_local_activity' }, { type: 'complete_workflow' }],
    });
    assert.equal(commands?.completion, true);
    assert.deepEqual(commands?.slots, [
      ['commands', 0, 'result'],
      ['commands', 2, 'arguments'],
      ['commands', 2, 'result'],
      ['commands', 3, 'result'],
    ]);
    assert.equal(avroJsonRoute('/worker/workflow-tasks/t/cancellation-scopes/checkpoint', { commands: [] })?.member, AVRO_JSON_MEMBERS.workflowWorker);
    assert.equal(avroJsonRoute('/worker/register', {}), null);
  });
});

describe('Avro JSON request bodies', () => {
  const route = avroJsonRoute('/workflows/w/update/u', { request_id: 'r' })!;
  const limit = 2 * 1024 * 1024;

  test('an inline binary envelope is written as its Avro JSON datum, keeping the map order', () => {
    const blob = avroJsonToPayload(orderedDatum);
    const text = avroJsonBody({ request_id: 'r', input: { codec: 'avro', blob } }, route, limit, limit);
    assert.equal(text, `{"request_id":"r","input":{"codec":"avro-json","value":${orderedDatum}}}`);
  });

  test('the body is copied, not changed', () => {
    const body = { request_id: 'r', input: toEnvelope([1, 'two']) };
    const before = JSON.stringify(body);
    assert.ok(avroJsonBody(body, route, limit, limit)?.includes('"avro-json"'));
    assert.equal(JSON.stringify(body), before);
  });

  test('external references, other shapes and frames the codec refuses stay binary', () => {
    const reference = { codec: 'avro', external_payload: { reference_id: 'ep_x' } };
    assert.equal(avroJsonBody({ request_id: 'r', input: reference }, route, limit, limit), null);
    assert.equal(avroJsonBody({ request_id: 'r', input: { codec: 'avro', blob: 'not a frame' } }, route, limit, limit), null);
    assert.equal(avroJsonBody({ request_id: 'r', input: { ...toEnvelope(1), extra: true } }, route, limit, limit), null);
    assert.equal(avroJsonBody({ request_id: 'r' }, route, limit, limit), null);
  });

  test('a datum over the payload limit, or a body over budget that binary was not over, stays binary', () => {
    const body = { request_id: 'r', input: toEnvelope({ text: 'x'.repeat(200) }) };
    const datum = payloadToAvroJson(body.input.blob);
    assert.equal(avroJsonBody(body, route, datum.length - 1, limit), null);
    const binaryLength = JSON.stringify(body).length;
    assert.equal(avroJsonBody(body, route, limit, binaryLength), null);
    assert.ok(avroJsonBody(body, route, limit, binaryLength + 1000) !== null);
  });

  test('a marker-looking string in the body is not replaced', () => {
    const body = { request_id: '\u0000avro-json:fake:0', input: toEnvelope('x') };
    const text = avroJsonBody(body, route, limit, limit)!;
    assert.equal(JSON.parse(text).request_id, '\u0000avro-json:fake:0');
  });
});

describe('Avro JSON answers', () => {
  test('an Avro JSON envelope becomes the binary envelope of the same bytes, in the order received', () => {
    const text = `{"task":{"arguments":{"codec":"avro-json","value":${orderedDatum}},"n":1}}`;
    const out = binaryEnvelopes(text);
    assert.deepEqual(JSON.parse(out), { task: { arguments: { codec: 'avro', blob: avroJsonToPayload(orderedDatum) }, n: 1 } });
    // The blob keeps "b" before "10".
    assert.equal(payloadToAvroJson(JSON.parse(out).task.arguments.blob), orderedDatum);
  });

  test('envelopes in arrays and with either member order and whitespace convert', () => {
    const one = payloadToAvroJson(toEnvelope('one').blob);
    const text = `[ { "value" : ${one} , "codec" : "avro-json" }, {"codec":"avro-json","value":${one}} ]`;
    assert.deepEqual(JSON.parse(binaryEnvelopes(text)).map((envelope: { blob: string }) => fromEnvelope(envelope as never)), ['one', 'one']);
  });

  test('strings, three-member objects and other codecs are left alone', () => {
    const one = payloadToAvroJson(toEnvelope('one').blob);
    for (const text of [
      `{"note":"{\\"codec\\":\\"avro-json\\",\\"value\\":1}"}`,
      `{"codec":"avro-json","value":${one},"extra":1}`,
      `{"codec":"avro","value":${one}}`,
      `{"codec":"avro-json","blob":"x"}`,
      '{"a":"avro-json"}',
    ]) {
      assert.equal(binaryEnvelopes(text), text);
    }
  });

  test('text that is not JSON is returned unchanged', () => {
    for (const text of ['{"codec":"avro-json","value":', '{"codec":"avro-json"} trailing', 'not json "avro-json"']) {
      assert.equal(binaryEnvelopes(text), text);
    }
  });

  test('a datum that is not one valid Value throws a CodecError', () => {
    assert.throws(() => binaryEnvelopes('{"codec":"avro-json","value":{"value":{"nope":1}}}'), CodecError);
  });

  test('nesting deeper than the scanner bound is returned unchanged', () => {
    const text = `${'['.repeat(2000)}"avro-json"${']'.repeat(2000)}`;
    assert.equal(binaryEnvelopes(text), text);
  });
});

describe('Avro JSON refusals', () => {
  test('a 422 unsupported_payload_codec, or a validation failure that starts with it, means binary', () => {
    assert.equal(unsupportedPayloadCodec(422, { reason: 'unsupported_payload_codec' }), true);
    assert.equal(unsupportedPayloadCodec(422, { code: 'unsupported_payload_codec' }), true);
    assert.equal(unsupportedPayloadCodec(422, { reason: 'validation_failed', message: 'unsupported_payload_codec: avro-json is off' }), true);
    assert.equal(unsupportedPayloadCodec(422, { reason: 'validation_failed', errors: { input: ['unsupported_payload_codec'] } }), true);
    assert.equal(unsupportedPayloadCodec(422, { code: 'validation_failed', validation_errors: { input: 'unsupported_payload_codec' } }), true);
    assert.equal(unsupportedPayloadCodec(422, { reason: 'validation_failed', message: 'input is required' }), false);
    assert.equal(unsupportedPayloadCodec(400, { reason: 'unsupported_payload_codec' }), false);
    assert.equal(unsupportedPayloadCodec(422, { reason: 'other', code: 'unsupported_payload_codec' }), false);
    assert.equal(unsupportedPayloadCodec(422, null), false);
  });
});

describe('Avro JSON discovery', () => {
  test('members count only as {supported: true, version: 1}', async () => {
    const state = new AvroJsonState();
    const discovery = await state.discovery(async () => avroJsonInfo());
    assert.equal(state.available(discovery, AVRO_JSON_MEMBERS.update), true);
    assert.equal(discovery.responses, true);
    assert.equal(discovery.completionBytes, 32 * 1024 * 1024);

    const loose = await new AvroJsonState().discovery(async () =>
      avroJsonInfo({
        capabilities: { [AVRO_JSON_MEMBERS.update]: { supported: true, version: 2 }, [AVRO_JSON_MEMBERS.signal]: true },
        worker_protocol: { server_capabilities: { avro_json_workflow_task_responses_v1: { supported: true, version: 1 } } },
      }),
    );
    assert.equal(loose.members.size, 0);
    assert.equal(loose.responses, false);
  });

  test('a first read that fails counts as advertising nothing for a minute', async () => {
    let now = 1_000;
    const state = new AvroJsonState(() => now);
    const failed = await state.discovery(async () => {
      throw new Error('down');
    });
    assert.equal(failed.members.size, 0);
    now += 59_000;
    assert.equal((await state.discovery(async () => avroJsonInfo())).members.size, 0);
    now += 1_000;
    await state.discovery(async () => avroJsonInfo());
    await setImmediate();
    assert.notEqual((await state.discovery(async () => avroJsonInfo())).members.size, 0);
  });

  test('the read is shared, and once a minute it happens beside the request', async () => {
    let now = 1_000;
    let reads = 0;
    const state = new AvroJsonState(() => now);
    const read = async () => {
      reads++;
      return avroJsonInfo();
    };
    await Promise.all([state.discovery(read), state.discovery(read)]);
    assert.equal(reads, 1);
    now += 59_000;
    await state.discovery(read);
    assert.equal(reads, 1);
    now += 2_000;
    await state.discovery(read);
    assert.equal(reads, 2);
    now += 61_000;
    const kept = await state.discovery(async () => {
      throw new Error('down');
    });
    assert.notEqual(kept.members.size, 0);
  });

  test('a refused member stays binary until the next read', async () => {
    let now = 0;
    const state = new AvroJsonState(() => now);
    const first = await state.discovery(async () => avroJsonInfo());
    state.refuse(AVRO_JSON_MEMBERS.update);
    assert.equal(state.available(first, AVRO_JSON_MEMBERS.update), false);
    assert.equal(state.available(first, AVRO_JSON_MEMBERS.signal), true);
    now = 60_000;
    await state.discovery(async () => avroJsonInfo());
    await setImmediate();
    const second = await state.discovery(async () => avroJsonInfo());
    assert.equal(state.available(second, AVRO_JSON_MEMBERS.update), true);
  });
});

describe('HttpTransport with avroJson', () => {
  type Call = { path: string; body: string };

  function server(answer: (call: Call, index: number) => Response | undefined, info: Record<string, unknown> = avroJsonInfo()) {
    const calls: Call[] = [];
    const fetch = async (url: string, init: RequestInit): Promise<Response> => {
      const call = { path: new URL(url).pathname.replace(/^\/api/, ''), body: typeof init.body === 'string' ? init.body : '' };
      if (call.path === '/cluster/info') {
        calls.push(call);
        return json(200, info);
      }
      calls.push(call);
      return answer(call, calls.filter((candidate) => candidate.path !== '/cluster/info').length - 1) ?? json(200, { ok: true });
    };
    return { calls, fetch };
  }

  const update = { request_id: 'r', input: toEnvelope([{ b: 1 }]) };

  test('off by default: no discovery read, binary bodies, answers untouched', async () => {
    const answer = `{"result":${avroJsonEnvelope('x')}}`;
    const fake = server(() => new Response(answer, { status: 200 }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: fake.fetch });
    const got = await transport.request<Record<string, unknown>>('update', '/workflows/w/update/u', { plane: 'control', body: update });
    assert.deepEqual(fake.calls.map((call) => call.path), ['/workflows/w/update/u']);
    assert.equal(fake.calls[0]!.body, JSON.stringify(update));
    assert.deepEqual(got['result'], JSON.parse(avroJsonEnvelope('x')));
    assert.equal(await transport.avroJsonResponsesFlag(), null);
  });

  test('an advertised route sends Avro JSON and answers come back binary', async () => {
    const fake = server(() => new Response(`{"result":${avroJsonEnvelope({ ok: 'yes' })}}`, { status: 200 }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: fake.fetch, avroJson: true });
    const got = await transport.request<{ result: { codec: string; blob: string } }>('update', '/workflows/w/update/u', { plane: 'control', body: update });
    assert.deepEqual(fake.calls.map((call) => call.path), ['/cluster/info', '/workflows/w/update/u']);
    assert.match(fake.calls[1]!.body, /^\{"request_id":"r","input":\{"codec":"avro-json","value":/);
    assert.equal(got.result.codec, 'avro');
    assert.deepEqual(fromEnvelope(got.result), { ok: 'yes' });
    assert.equal(await transport.avroJsonResponsesFlag(), 'avro_json_workflow_task_responses_v2');
  });

  test('a route the Server does not advertise stays binary', async () => {
    const fake = server(() => undefined, avroJsonInfo({ capabilities: {} }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: fake.fetch, avroJson: true });
    await transport.request('update', '/workflows/w/update/u', { plane: 'control', body: update });
    assert.equal(fake.calls[1]!.body, JSON.stringify(update));
  });

  test('a refusal with unsupported_payload_codec is resent binary, and the route stays binary', async () => {
    const fake = server((call) => (call.body.includes('"avro-json"') ? json(422, { reason: 'unsupported_payload_codec', message: 'off' }) : undefined));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: fake.fetch, avroJson: true });
    await transport.request('update', '/workflows/w/update/u', { plane: 'control', body: update });
    await transport.request('update', '/workflows/w/update/u', { plane: 'control', body: update });
    const sent = fake.calls.filter((call) => call.path !== '/cluster/info').map((call) => call.body.includes('"avro-json"'));
    assert.deepEqual(sent, [true, false, false]);
  });

  test('another refusal is thrown as is', async () => {
    const fake = server(() => json(422, { reason: 'validation_failed', message: 'input is required' }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: fake.fetch, avroJson: true });
    await assert.rejects(transport.request('update', '/workflows/w/update/u', { plane: 'control', body: update }), (error: unknown) => (error as { status?: number }).status === 422);
    assert.equal(fake.calls.filter((call) => call.path !== '/cluster/info').length, 1);
  });

  test('an answer with an invalid Avro JSON datum is an invalid response', async () => {
    const fake = server(() => new Response('{"result":{"codec":"avro-json","value":{"value":{"nope":1}}}}', { status: 200 }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: fake.fetch, avroJson: true });
    await assert.rejects(
      transport.request('describe', '/workflows/w', { plane: 'control' }),
      (error: unknown) => error instanceof TransportError && error.code === 'invalid_response',
    );
  });

  test('a Server without the v2 responses descriptor gets no registration flag', async () => {
    const fake = server(() => undefined, avroJsonInfo({ worker_protocol: { server_capabilities: {} } }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: fake.fetch, avroJson: true });
    assert.equal(await transport.avroJsonResponsesFlag(), null);
  });
});
