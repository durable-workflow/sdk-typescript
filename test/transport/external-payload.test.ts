import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { setImmediate } from 'node:timers/promises';

import { encodePayload, ExternalPayloadError, fromEnvelope, HttpTransport, isExternalEnvelope, parseExternalPayloadReference, ServerError, toEnvelope } from '../../src/index.ts';
import { ExternalPayloads, payloadPolicy } from '../../src/transport/external-payload.ts';
import { ExternalStorage, json, REFERENCE_SCHEMA, sha256 } from './external-storage.ts';

function setup(options: ConstructorParameters<typeof ExternalPayloads>[1] = {}, storage = new ExternalStorage()) {
  const transport = new HttpTransport({
    endpoint: 'http://server',
    token: 'tok',
    fetch: storage.wrap(async () => json(404, { reason: 'not_found' })),
  });
  return { storage, payloads: new ExternalPayloads(transport, options) };
}

const big = 'x'.repeat(4000);

async function rejectsWith(promise: Promise<unknown>, code: string): Promise<ExternalPayloadError> {
  let caught: unknown;
  try {
    await promise;
  } catch (error) {
    caught = error;
  }
  assert.ok(caught instanceof ExternalPayloadError, `expected an ExternalPayloadError, got ${String(caught)}`);
  assert.equal(caught.code, code);
  return caught;
}

describe('external payload references', () => {
  const valid = { schema: REFERENCE_SCHEMA, reference_id: 'ep_01MA7EY1N313C2Q0X9VQJN5JF9', codec: 'avro', size_bytes: 4, sha256: 'A'.repeat(64) };

  test('a reference has exactly its five fields, an ep_ id, codec avro, a size and a SHA-256', () => {
    assert.equal(parseExternalPayloadReference(valid).sha256, 'a'.repeat(64));
    for (const broken of [
      { ...valid, extra: 1 },
      { ...valid, schema: 'other' },
      { ...valid, reference_id: 'ep_short' },
      { ...valid, reference_id: 'ep_01MA7EY1N313C2Q0X9VQJN5JFU' },
      { ...valid, codec: 'json' },
      { ...valid, size_bytes: -1 },
      { ...valid, size_bytes: 1.5 },
      { ...valid, sha256: 'z'.repeat(64) },
      null,
      [],
    ]) {
      assert.throws(() => parseExternalPayloadReference(broken), (error: unknown) => error instanceof ExternalPayloadError && error.code === 'external_payload_unsupported');
    }
  });

  test('an external envelope has exactly codec and external_payload, and the sync decoder refuses it', () => {
    assert.equal(isExternalEnvelope({ codec: 'avro', external_payload: valid }), true);
    assert.equal(isExternalEnvelope({ codec: 'avro', blob: 'x' }), false);
    assert.equal(isExternalEnvelope({ codec: 'avro', external_payload: valid, blob: 'x' }), false);
    assert.throws(() => fromEnvelope({ codec: 'avro', external_payload: valid }), /resolve it before decoding/);
  });

  test('the policy reads the namespace storage and the limits', () => {
    const storage = new ExternalStorage();
    const policy = payloadPolicy(storage.info(), 'DEFAULT');
    assert.equal(policy.available, true);
    assert.equal(policy.threshold, 1024);
    assert.equal(policy.requestBytes, 2 * 1024 * 1024);
    assert.equal(policy.maxBytes, 67108864);
    assert.equal(policy.timeoutMs, 30_000);
    assert.equal(payloadPolicy(storage.info(), 'other').available, false);
    storage.configured = false;
    storage.status = 'unconfigured';
    storage.threshold = null;
    const unconfigured = payloadPolicy(storage.info(), 'default');
    assert.equal(unconfigured.available, false);
    assert.equal(unconfigured.configured, false);
    assert.equal(unconfigured.threshold, 2 * 1024 * 1024);
    assert.equal(payloadPolicy({}, 'default').available, false);
  });
});

describe('fetching external payloads', () => {
  test('resolve fetches, verifies and inlines every nested reference, once per object', async () => {
    const { storage, payloads } = setup();
    const blob = encodePayload({ order: 42, lines: [big] });
    const envelope = storage.store(blob);
    const history = [
      { event_type: 'ActivityCompleted', payload: { result: structuredClone(envelope) } },
      { event_type: 'ActivityCompleted', payload: { result: structuredClone(envelope), other: { codec: 'avro', blob: encodePayload(1) } } },
    ];
    const resolved = await payloads.resolve(history);
    assert.equal(resolved, history);
    assert.deepEqual(history[0]?.payload['result'], { codec: 'avro', blob });
    assert.deepEqual(fromEnvelope(history[1]?.payload['result']), { order: 42, lines: [big] });
    assert.equal(storage.fetches.length, 1);
    // An envelope passed directly comes back inline; the cache answers it.
    assert.deepEqual(await payloads.resolve(structuredClone(envelope)), { codec: 'avro', blob });
    assert.equal(storage.fetches.length, 1);
  });

  test('the fetch sends the reference metadata and the namespace', async () => {
    const storage = new ExternalStorage();
    const seen: Array<Record<string, string>> = [];
    const answer = storage.wrap(async () => json(404, {}));
    const wrapped = new HttpTransport({
      endpoint: 'http://server',
      token: 'tok',
      fetch: async (url, init) => {
        seen.push({ url, ...(init.headers as Record<string, string>), redirect: String(init.redirect) });
        return answer(url, init);
      },
    });
    const envelope = storage.store(encodePayload('hello'));
    await new ExternalPayloads(wrapped).resolve(envelope);
    const fetch = seen.find((call) => call['url']!.includes('/external-payloads/'))!;
    assert.equal(fetch['url'], `http://server/api/external-payloads/v1/${envelope.external_payload['reference_id'] as string}`);
    assert.equal(fetch['Accept'], 'application/octet-stream');
    assert.equal(fetch['X-Durable-Workflow-Payload-Codec'], 'avro');
    assert.equal(fetch['X-Durable-Workflow-Payload-Size'], String(envelope.external_payload['size_bytes']));
    assert.equal(fetch['X-Durable-Workflow-Payload-SHA256'], envelope.external_payload['sha256']);
    assert.equal(fetch['X-Namespace'], 'default');
    assert.equal(fetch['Authorization'], 'Bearer tok');
    assert.equal(fetch['redirect'], 'manual');
  });

  test('bytes that do not match the reference are refused before decoding', async () => {
    const { storage, payloads } = setup();
    const envelope = storage.store(encodePayload('hello'));
    storage.tamper = (object) => ({ bytes: new Uint8Array(object.bytes).fill(65) });
    await rejectsWith(payloads.resolve(structuredClone(envelope)), 'external_payload_integrity_mismatch');
    storage.tamper = () => ({ headers: { 'X-Durable-Workflow-Payload-SHA256': '0'.repeat(64) } });
    await rejectsWith(payloads.resolve(structuredClone(envelope)), 'external_payload_integrity_mismatch');
    storage.tamper = (object) => ({ bytes: new Uint8Array([...object.bytes, 65]) });
    await rejectsWith(payloads.resolve(structuredClone(envelope)), 'external_payload_integrity_mismatch');
    storage.tamper = () => ({ headers: { 'Content-Type': 'application/json' } });
    await rejectsWith(payloads.resolve(structuredClone(envelope)), 'external_payload_integrity_mismatch');
    storage.tamper = null;
    assert.deepEqual(fromEnvelope(await payloads.resolve(structuredClone(envelope))), 'hello');
  });

  test('the Server outcomes keep their typed codes and retryability', async () => {
    const { storage, payloads } = setup();
    const missing = { codec: 'avro', external_payload: { schema: REFERENCE_SCHEMA, reference_id: `ep_${'7'.repeat(26)}`, codec: 'avro', size_bytes: 3, sha256: 'b'.repeat(64) } };
    const error = await rejectsWith(payloads.resolve(missing), 'external_payload_not_found');
    assert.equal(error.status, 404);
    assert.equal(error.retryable, false);
    const oversized = structuredClone(missing);
    oversized.external_payload.size_bytes = 67108865;
    await rejectsWith(payloads.resolve(oversized), 'external_payload_oversized');
    const wrongCodec = { codec: 'avro-json', external_payload: missing.external_payload };
    await rejectsWith(payloads.resolve(wrongCodec), 'external_payload_unsupported');
    assert.equal(storage.fetches.length, 1);
  });

  describe('once a policy is known', () => {
    const known = async () => {
      const storage = new ExternalStorage();
      const server = { now: 1_000_000, answer: async (): Promise<void> => {} };
      const fetch = storage.wrap(async () => json(404, {}));
      const transport = new HttpTransport({
        endpoint: 'http://server',
        fetch: async (url, init) => {
          const answer = await fetch(url, init);
          await server.answer();
          return answer;
        },
      });
      const payloads = new ExternalPayloads(transport, {}, () => server.now);
      await Promise.all([payloads.policy(), payloads.policy()]);
      await payloads.policy();
      assert.equal(storage.discoveries, 1);
      const offload = async (text = 'small') => {
        const body: Record<string, unknown> = { input: toEnvelope([text]) };
        await payloads.offload(body, [{ holder: body, key: 'input' }], 'request', { kind: 'client' });
        return isExternalEnvelope(body['input']);
      };
      return { storage, server, payloads, offload };
    };

    test('no request waits while the SDK reads it again, once a minute', async () => {
      const { storage, server, payloads, offload } = await known();
      let answer = (): void => {};
      server.answer = () => new Promise((resolve) => (answer = resolve));
      server.now += 60_000;
      storage.threshold = 1;
      assert.deepEqual(await Promise.all([offload(), offload()]), [false, false]);
      assert.equal(await offload(), false);
      assert.equal(storage.discoveries, 2);
      server.answer = async () => {};
      answer();
      await setImmediate();
      assert.equal((await payloads.policy()).threshold, 1);
      assert.equal(await offload(), true);
      assert.equal(storage.discoveries, 2);
    });

    test('it stays if the read fails, and the next one comes after a pause', async () => {
      const { storage, server, offload } = await known();
      server.answer = async () => {
        throw new TypeError('not reachable');
      };
      server.now += 60_000;
      for (const [passed, discoveries] of [[0, 2], [4999, 2], [1, 3]] as const) {
        server.now += passed;
        assert.equal(await offload(), false);
        await setImmediate();
        assert.equal(storage.discoveries, discoveries);
      }
    });

    test('before a value is refused as too large, the SDK asks again', async () => {
      const { storage, server, payloads, offload } = await known();
      Object.assign(storage, { configured: false, status: 'unconfigured', threshold: null, maxPayloadBytes: 1000 });
      server.now += 60_000;
      await payloads.policy();
      await setImmediate();
      await rejectsWith(offload(big), 'payload_too_large');
      assert.equal(storage.discoveries, 2);
      Object.assign(storage, { configured: true, status: 'available' });
      server.now += 60_000;
      assert.equal(await offload(big), true);
      assert.equal(storage.discoveries, 3);
    });
  });
});

describe('storing external payloads', () => {
  test('in a namespace without storage every payload stays inline, and what is over a limit is refused', async () => {
    const { storage } = setup();
    const body: Record<string, unknown> = { input: toEnvelope([big]) };
    const offload = (maxPayloadBytes: number) => {
      Object.assign(storage, { configured: false, status: 'unconfigured', threshold: null, maxPayloadBytes });
      return setup({}, storage).payloads.offload(body, [{ holder: body, key: 'input' }], 'request', { kind: 'client' });
    };
    const payload = (body['input'] as { blob: string }).blob.length;
    const request = JSON.stringify(body).length;
    await offload(request);
    await rejectsWith(offload(request - 1), 'payload_too_large');
    await rejectsWith(offload(payload - 1), 'payload_too_large');
    assert.equal(storage.uploads.length, 0);
    assert.ok('blob' in (body['input'] as object));
  });

  test('if the policy cannot be read, only a payload that does not fit inline fails', async () => {
    const payloads = new ExternalPayloads(new HttpTransport({ endpoint: 'http://server', fetch: async () => json(404, { reason: 'not_found' }) }));
    const body: Record<string, unknown> = { input: toEnvelope([big]) };
    const slots = [{ holder: body, key: 'input' }];
    await payloads.offload(body, slots, 'request', { kind: 'client' });
    assert.ok('blob' in (body['input'] as object));
    body['input'] = toEnvelope(['x'.repeat(2 * 1024 * 1024)]);
    await assert.rejects(payloads.offload(body, slots, 'request', { kind: 'client' }), ServerError);
  });

  test('a payload over the namespace threshold is uploaded with its metadata and replaced by the reference', async () => {
    const { storage, payloads } = setup();
    const small = toEnvelope('small');
    const body: Record<string, unknown> = { input: toEnvelope([big]), signal_input: small };
    await payloads.offload(
      body,
      [
        { holder: body, key: 'input' },
        { holder: body, key: 'signal_input' },
      ],
      'request',
      { kind: 'client' },
    );
    assert.equal(storage.uploads.length, 1);
    const [upload] = storage.uploads;
    const blob = new TextDecoder().decode(upload!.bytes);
    assert.equal(blob, toEnvelope([big]).blob);
    assert.equal(upload!.headers['Content-Type'], 'application/octet-stream');
    assert.equal(upload!.headers['X-Durable-Workflow-Payload-Codec'], 'avro');
    assert.equal(upload!.headers['X-Durable-Workflow-Payload-Size'], String(blob.length));
    assert.equal(upload!.headers['X-Durable-Workflow-Payload-SHA256'], sha256(upload!.bytes));
    assert.equal(upload!.headers['X-Durable-Workflow-Payload-Completion'], undefined);
    assert.ok(isExternalEnvelope(body['input']));
    assert.equal(body['signal_input'], small);
    assert.deepEqual(fromEnvelope(await payloads.resolve(body['input'])), [big]);
  });

  test('thresholdBytes replaces the namespace threshold', async () => {
    const { storage, payloads } = setup({ thresholdBytes: 10 });
    storage.threshold = 1_000_000;
    const body: Record<string, unknown> = { input: toEnvelope(['twenty characters..']) };
    await payloads.offload(body, [{ holder: body, key: 'input' }], 'request', { kind: 'client' });
    assert.ok(isExternalEnvelope(body['input']));
  });

  test('identical payloads are uploaded once', async () => {
    const { storage, payloads } = setup();
    const body: Record<string, unknown> = { a: toEnvelope([big]), b: toEnvelope([big]) };
    await payloads.offload(
      body,
      [
        { holder: body, key: 'a' },
        { holder: body, key: 'b' },
      ],
      'request',
      { kind: 'client' },
    );
    assert.equal(storage.uploads.length, 1);
    assert.deepEqual(body['a'], body['b']);
  });

  test('the largest payloads are stored while the body is over the request limit', async () => {
    const { storage, payloads } = setup();
    storage.threshold = 1_000_000;
    storage.maxPayloadBytes = 6000;
    const body: Record<string, unknown> = { a: toEnvelope('a'.repeat(3000)), b: toEnvelope('b'.repeat(2000)), c: toEnvelope('c') };
    const slots = ['a', 'b', 'c'].map((key) => ({ holder: body, key }));
    await payloads.offload(body, slots, 'request', { kind: 'client' });
    assert.ok(isExternalEnvelope(body['a']));
    assert.ok(!isExternalEnvelope(body['b']));
    assert.ok(!isExternalEnvelope(body['c']));
  });

  test('refusals: oversized, too large even by reference, and no available storage, leaving every slot inline', async () => {
    const { storage, payloads } = setup();
    const original = toEnvelope([big]);
    const body: Record<string, unknown> = { input: original };
    const slots = [{ holder: body, key: 'input' }];
    storage.status = 'disabled';
    storage.maxPayloadBytes = 1000;
    await rejectsWith(payloads.offload(body, slots, 'request', { kind: 'client' }), 'external_payload_unavailable');
    assert.equal(body['input'], original);

    const tight = setup();
    tight.storage.maxPayloadBytes = 50;
    tight.storage.threshold = 1_000_000;
    const padded: Record<string, unknown> = { input: toEnvelope('x'), padding: 'p'.repeat(100) };
    await rejectsWith(tight.payloads.offload(padded, [{ holder: padded, key: 'input' }], 'request', { kind: 'client' }), 'payload_too_large');
    assert.equal(tight.storage.uploads.length, 0);

    const capped = setup();
    capped.storage.storageMaxBytes = 100;
    await rejectsWith(capped.payloads.offload({ input: toEnvelope([big]) }, [{ holder: { input: toEnvelope([big]) }, key: 'input' }], 'request', { kind: 'client' }), 'external_payload_oversized');
  });

  test('while the storage is away, what fits inline goes inline after one try, and the rest waits', async () => {
    const { storage, payloads } = setup();
    const refuse = (): void => void storage.uploadRefusals.push({ status: 503, body: { reason: 'external_payload_storage_unavailable', retryable: true } });
    const body: Record<string, unknown> = { a: toEnvelope([big]), b: toEnvelope([`${big}b`]) };
    const slots = [{ holder: body, key: 'a' }, { holder: body, key: 'b' }];
    refuse();
    await payloads.offload(body, slots, 'request', { kind: 'client' });
    assert.ok(!isExternalEnvelope(body['a']) && !isExternalEnvelope(body['b']));
    assert.equal(storage.uploads.length, 1);
    // Each payload fits, but the request doesn't.
    const padded = { ...body, padding: 'p'.repeat(storage.maxPayloadBytes) };
    refuse();
    await assert.rejects(payloads.offload(padded, [{ holder: padded, key: 'a' }], 'request', { kind: 'client' }), ExternalPayloadError);

    // The policy says it already, so there is nothing to try.
    const away = setup();
    away.storage.status = 'unavailable';
    await away.payloads.offload(body, slots, 'request', { kind: 'client' });
    assert.ok(!isExternalEnvelope(body['a']));
    assert.equal(away.storage.uploads.length, 0);
  });

  test('the uploads of a request that fits inline have five seconds together, and others the time that the Server names', async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const storage = new ExternalStorage();
    const wrapped = storage.wrap(async () => json(404, {}));
    let uploading = (): void => {};
    const transport = new HttpTransport({
      endpoint: 'http://server',
      fetch: (url, init) => {
        if (init.method !== 'POST') {
          return wrapped(url, init);
        }
        uploading();
        return new Promise((_resolve, reject) => init.signal?.addEventListener('abort', () => reject(init.signal?.reason)));
      },
    });
    for (const [limit, seconds] of [[storage.maxPayloadBytes, 5], [1000, 30]] as const) {
      storage.maxPayloadBytes = limit;
      const body: Record<string, unknown> = { input: toEnvelope([big]) };
      const started = new Promise<void>((resolve) => {
        uploading = resolve;
      });
      let ended = false;
      const stored = new ExternalPayloads(transport).offload(body, [{ holder: body, key: 'input' }], 'request', { kind: 'client' }).then(
        () => 'inline',
        (error: ExternalPayloadError) => error.code,
      ).finally(() => {
        ended = true;
      });
      await started;
      t.mock.timers.tick(seconds * 1000 - 500);
      await setImmediate();
      assert.equal(ended, false);
      t.mock.timers.tick(501);
      assert.equal(await stored, seconds === 5 ? 'inline' : 'external_payload_unavailable');
    }
  });

  test('without configured storage a body that fits stays inline', async () => {
    const { storage, payloads } = setup();
    storage.configured = false;
    storage.status = 'unconfigured';
    const body: Record<string, unknown> = { input: toEnvelope([big]) };
    await payloads.offload(body, [{ holder: body, key: 'input' }], 'request', { kind: 'client' });
    assert.equal(storage.uploads.length, 0);
    assert.ok(!isExternalEnvelope(body['input']));
  });

  test('an activity result retries a draining refusal once with the completion context of its claim', async () => {
    const { storage, payloads } = setup();
    storage.uploadRefusals.push({ status: 503, body: { reason: 'storage_pressure', storage_state: 'draining', request_admitted: false } });
    const body: Record<string, unknown> = { result: toEnvelope([big]) };
    await payloads.offload(body, [{ holder: body, key: 'result' }], 'request', { kind: 'activity', taskId: 'task-1', attemptId: 'attempt-1', leaseOwner: 'worker-1' });
    assert.equal(storage.uploads.length, 2);
    assert.equal(storage.uploads[0]!.headers['X-Durable-Workflow-Payload-Completion'], undefined);
    assert.deepEqual(JSON.parse(storage.uploads[1]!.headers['X-Durable-Workflow-Payload-Completion']!), {
      schema: 'durable-workflow.v2.payload-completion-context.v1',
      kind: 'activity',
      task_id: 'task-1',
      attempt: 'attempt-1',
      lease_owner: 'worker-1',
      operation: 'complete',
      slot: ['result'],
    });
    assert.ok(isExternalEnvelope(body['result']));
  });

  test('a workflow-task upload that meets a draining refusal is refused with external_payload_completion_unsupported', async () => {
    const { storage, payloads } = setup();
    storage.maxPayloadBytes = 1000;
    storage.uploadRefusals.push({ status: 503, body: { reason: 'storage_pressure', storage_state: 'draining', request_admitted: false } });
    const body: Record<string, unknown> = { result: toEnvelope([big]) };
    const error = await rejectsWith(payloads.offload(body, [{ holder: body, key: 'result' }], 'completion', { kind: 'workflow' }), 'external_payload_completion_unsupported');
    assert.equal(error.retryable, true);
    assert.equal(storage.uploads.length, 1);
  });

  test('a client upload keeps the ordinary refusal, and quota refusals keep their retry delay', async () => {
    const { storage, payloads } = setup();
    storage.maxPayloadBytes = 1000;
    storage.uploadRefusals.push({ status: 503, body: { reason: 'storage_pressure', storage_state: 'draining', request_admitted: false } });
    const body: Record<string, unknown> = { input: toEnvelope([big]) };
    const draining = await rejectsWith(payloads.offload(body, [{ holder: body, key: 'input' }], 'request', { kind: 'client' }), 'external_payload_unavailable');
    assert.equal(draining.retryable, true);
    storage.uploadRefusals.push({ status: 429, body: { reason: 'external_payload_namespace_bytes_exhausted', retryable: true, retry_after_seconds: 60 } });
    const quota = await rejectsWith(payloads.offload(body, [{ holder: body, key: 'input' }], 'request', { kind: 'client' }), 'external_payload_namespace_bytes_exhausted');
    assert.equal(quota.retryAfterSeconds, 60);
    assert.equal(quota.retryable, true);
  });

  test('a receipt for other bytes is refused', async () => {
    const storage = new ExternalStorage();
    storage.maxPayloadBytes = 1000;
    const wrapped = storage.wrap(async () => json(404, {}));
    const transport = new HttpTransport({
      endpoint: 'http://server',
      fetch: async (url, init) => {
        const answer = await wrapped(url, init);
        if (init.method === 'POST') {
          const receipt = (await answer.json()) as Record<string, Record<string, unknown>>;
          receipt['reference']!['sha256'] = 'c'.repeat(64);
          return json(201, receipt);
        }
        return answer;
      },
    });
    const payloads = new ExternalPayloads(transport);
    const body: Record<string, unknown> = { input: toEnvelope([big]) };
    await rejectsWith(payloads.offload(body, [{ holder: body, key: 'input' }], 'request', { kind: 'client' }), 'external_payload_integrity_mismatch');
  });
});
