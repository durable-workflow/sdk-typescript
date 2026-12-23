import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { inspect } from 'node:util';

import {
  CodecError,
  decodeArguments,
  encodeArguments,
  fromEnvelope,
  HttpTransport,
  ServerError,
  toEnvelope,
  TransportError,
} from '../../src/index.ts';

type Call = { url: string; init: RequestInit };

function fakeFetch(answer: (call: Call) => Response): { fetch: (url: string, init: RequestInit) => Promise<Response>; calls: Call[] } {
  const calls: Call[] = [];
  return {
    calls,
    fetch: async (url, init) => {
      const call = { url, init };
      calls.push(call);
      return answer(call);
    },
  };
}

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

describe('HttpTransport', () => {
  test('sends the worker protocol and control-plane headers, namespace and token', async () => {
    const server = fakeFetch(() => json(200, { ok: true }));
    const transport = new HttpTransport({ endpoint: 'http://server:8080/', namespace: 'orders', token: 't0k', fetch: server.fetch });
    await transport.request('poll', '/worker/workflow-tasks/poll', { plane: 'worker', body: { a: 1 } });
    await transport.request('describe', '/workflows/x', { plane: 'control', query: { run_id: 'r', skip: undefined } });
    const [worker, control] = server.calls as [Call, Call];
    const workerHeaders = worker.init.headers as Record<string, string>;
    assert.equal(worker.url, 'http://server:8080/api/worker/workflow-tasks/poll');
    assert.equal(worker.init.method, 'POST');
    assert.equal(workerHeaders['X-Durable-Workflow-Protocol-Version'], '1.20');
    assert.equal(workerHeaders['X-Namespace'], 'orders');
    assert.equal(workerHeaders['Authorization'], 'Bearer t0k');
    assert.equal(workerHeaders['Content-Type'], 'application/json');
    assert.equal(worker.init.body, '{"a":1}');
    const controlHeaders = control.init.headers as Record<string, string>;
    assert.equal(control.url, 'http://server:8080/api/workflows/x?run_id=r');
    assert.equal(control.init.method, 'GET');
    assert.equal(controlHeaders['X-Durable-Workflow-Control-Plane-Version'], '2');
    assert.equal(controlHeaders['X-Durable-Workflow-Protocol-Version'], undefined);
  });

  test('gives up on a request that gets no complete answer in time, and leaves no timer behind', async () => {
    const silent = (_url: string, init: RequestInit): Promise<Response> =>
      new Promise((_resolve, reject) => {
        init.signal?.addEventListener('abort', () => {
          reject(new DOMException('aborted', 'AbortError'));
        });
      });
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: silent });
    await assert.rejects(
      transport.request('beat', '/worker/heartbeat', { plane: 'worker', body: {}, timeoutMs: 30 }),
      (error: unknown) => error instanceof TransportError && error.code === 'request_failed' && /no complete answer within 30 ms/.test(error.message),
    );
    const caller = new AbortController();
    const pending = transport.request('beat', '/worker/heartbeat', { plane: 'worker', body: {}, timeoutMs: 60_000, signal: caller.signal });
    caller.abort();
    await assert.rejects(pending, (error: unknown) => error instanceof TransportError && error.code === 'aborted');
  });

  test('a worker request may send a later protocol version; a control request never sends one', async () => {
    const server = fakeFetch(() => json(200, { ok: true }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: server.fetch });
    await transport.request('complete', '/worker/workflow-tasks/t/complete', { plane: 'worker', body: {}, protocolVersion: '1.21' });
    await transport.request('describe', '/workflows/x', { plane: 'control', protocolVersion: '1.21' });
    const [worker, control] = server.calls as [Call, Call];
    assert.equal((worker.init.headers as Record<string, string>)['X-Durable-Workflow-Protocol-Version'], '1.21');
    assert.equal((control.init.headers as Record<string, string>)['X-Durable-Workflow-Protocol-Version'], undefined);
  });

  test('calls fetch with no receiver, as Cloudflare Workers requires of its global fetch', async () => {
    // workerd throws "Illegal invocation" when its fetch is called as a
    // method of anything but the global object.
    const receivers: unknown[] = [];
    function strictFetch(this: unknown, _url: string, _init: RequestInit): Promise<Response> {
      receivers.push(this);
      if (this !== undefined && this !== globalThis) {
        throw new TypeError('Illegal invocation: function called with incorrect `this` reference.');
      }
      return Promise.resolve(json(200, { ok: true }));
    }
    const supplied = new HttpTransport({ endpoint: 'http://server', fetch: strictFetch });
    assert.deepEqual(await supplied.request('describe', '/workflows/x', { plane: 'control' }), { ok: true });

    const original = globalThis.fetch;
    globalThis.fetch = strictFetch as typeof fetch;
    try {
      const defaulted = new HttpTransport({ endpoint: 'http://server' });
      assert.deepEqual(await defaulted.request('describe', '/workflows/x', { plane: 'control' }), { ok: true });
    } finally {
      globalThis.fetch = original;
    }
    assert.deepEqual(receivers, [undefined, globalThis]);
  });

  test('refuses endpoints with the /api suffix, credentials or a query', () => {
    assert.throws(() => new HttpTransport({ endpoint: 'http://server/api' }), /\/api suffix/);
    assert.throws(() => new HttpTransport({ endpoint: 'http://user:pw@server' }), TypeError);
    assert.throws(() => new HttpTransport({ endpoint: 'http://server?x=1' }), TypeError);
    assert.throws(() => new HttpTransport({ endpoint: 'ftp://server' }), TypeError);
  });

  test('a refusal becomes a ServerError with the reason and retry delay', async () => {
    const server = fakeFetch(() => json(409, { reason: 'lease_credential_mismatch', message: 'stale token', retry_after_seconds: 3 }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: server.fetch });
    await assert.rejects(transport.request('complete', '/worker/x', { plane: 'worker', body: {} }), (error: unknown) => {
      assert.ok(error instanceof ServerError);
      assert.equal(error.status, 409);
      assert.equal(error.reason, 'lease_credential_mismatch');
      assert.equal(error.retryAfterSeconds, 3);
      assert.match(error.message, /stale token/);
      return true;
    });
  });

  test('a 401 says what to do about the token', async () => {
    const server = fakeFetch(() => json(401, { reason: 'unauthorized', message: 'Invalid or missing authentication token.' }));
    const send = (token?: string): Promise<unknown> => new HttpTransport({ endpoint: 'http://server', fetch: server.fetch, token }).request('start workflow', '/workflows', { plane: 'control', body: {} });
    await assert.rejects(send(), /missing authentication token\. The request had no token: set the `token` option\.$/);
    await assert.rejects(send('wrong'), /missing authentication token\. The Server does not accept the token of this request: check the `token` option\.$/);
  });

  test('a start with a used workflow ID says what to do', async () => {
    const server = fakeFetch(() => json(409, { reason: 'instance_already_started', workflow_id: 'order-42', message: null }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: server.fetch });
    await assert.rejects(transport.request('start workflow', '/workflows', { plane: 'control', body: {} }), /already started with the ID order-42; an ID can be used once/);
  });

  test('a request that never reached the Server names the cause', async () => {
    const send = (cause: unknown): Promise<unknown> =>
      new HttpTransport({ endpoint: 'http://server', fetch: async () => Promise.reject(new TypeError('fetch failed', { cause })) }).request('poll', '/worker/x', { plane: 'worker', body: {} });
    await assert.rejects(send(new Error('connect ECONNREFUSED 127.0.0.1:8080')), /^TransportError: poll: request_failed: no answer from http:\/\/server: fetch failed \(connect ECONNREFUSED 127\.0\.0\.1:8080\)$/);
    await assert.rejects(send(Object.assign(new AggregateError([], ''), { code: 'ECONNREFUSED' })), /fetch failed \(ECONNREFUSED\)$/);
    await assert.rejects(send(undefined), /fetch failed$/);
  });

  test("a printed refusal leaves out the Server's answer", async () => {
    const server = fakeFetch(() => json(401, { reason: 'unauthorized', message: 'no', server_capabilities: { many: 'capabilities' } }));
    const error = await new HttpTransport({ endpoint: 'http://server', token: 'x', fetch: server.fetch }).request('poll', '/worker/x', { plane: 'worker', body: {} }).catch((e: unknown) => e);
    assert.ok(error instanceof ServerError);
    assert.doesNotMatch(inspect(error), /many/);
    assert.deepEqual((error.body as { server_capabilities: unknown }).server_capabilities, { many: 'capabilities' });
  });

  test('a refusal without a JSON body still reports its status', async () => {
    const server = fakeFetch(() => new Response('<html>bad gateway</html>', { status: 502 }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: server.fetch });
    await assert.rejects(transport.request('poll', '/worker/x', { plane: 'worker' }), (error: unknown) => {
      assert.ok(error instanceof ServerError);
      assert.equal(error.status, 502);
      assert.equal(error.reason, 'request_refused');
      return true;
    });
  });

  test('a body past the response cap is refused before it is parsed', async () => {
    const server = fakeFetch(() => new Response('{"x":"' + 'a'.repeat(2048) + '"}', { status: 200 }));
    const transport = new HttpTransport({ endpoint: 'http://server', fetch: server.fetch, maxResponseBytes: 1024 });
    await assert.rejects(transport.request('poll', '/worker/x', { plane: 'worker' }), (error: unknown) => {
      assert.ok(error instanceof TransportError);
      assert.equal(error.code, 'response_too_large');
      return true;
    });
  });

  test('a non-JSON success body and a network failure are transport errors', async () => {
    const text = new HttpTransport({ endpoint: 'http://server', fetch: async () => new Response('not json', { status: 200 }) });
    await assert.rejects(text.request('poll', '/x', { plane: 'worker' }), (error: unknown) => error instanceof TransportError && error.code === 'invalid_response');
    const down = new HttpTransport({
      endpoint: 'http://server',
      fetch: async () => {
        throw new TypeError('fetch failed');
      },
    });
    await assert.rejects(down.request('poll', '/x', { plane: 'worker' }), (error: unknown) => error instanceof TransportError && error.code === 'request_failed');
  });

  test('an aborted request reports aborted', async () => {
    const controller = new AbortController();
    const transport = new HttpTransport({
      endpoint: 'http://server',
      fetch: (_url, init) =>
        new Promise((_resolve, reject) => {
          init.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
        }),
    });
    const pending = transport.request('poll', '/x', { plane: 'worker', body: {}, signal: controller.signal });
    controller.abort();
    await assert.rejects(pending, (error: unknown) => error instanceof TransportError && error.code === 'aborted');
  });
});

describe('payload envelopes', () => {
  test('round-trip values and argument lists', () => {
    const envelope = toEnvelope({ id: 7, tags: ['a'] });
    assert.equal(envelope.codec, 'avro');
    assert.deepEqual(fromEnvelope(envelope), { id: 7, tags: ['a'] });
    assert.deepEqual(decodeArguments(encodeArguments(['x', 2])), ['x', 2]);
    assert.deepEqual(decodeArguments(null), []);
    assert.deepEqual(decodeArguments(toEnvelope('solo')), ['solo']);
  });

  test('bare JSON and other codecs are refused', () => {
    assert.throws(() => fromEnvelope({ value: 1 }), (error: unknown) => error instanceof CodecError && error.code === 'payload_envelope_unsupported');
    assert.throws(() => fromEnvelope({ codec: 'json', blob: '1' }), /codec "json"/);
  });

  test('bigint decoding is opt-in', () => {
    const envelope = toEnvelope(2n ** 60n);
    assert.throws(() => fromEnvelope(envelope), (error: unknown) => error instanceof CodecError && error.code === 'unsafe_integer');
    assert.equal(fromEnvelope(envelope, { longs: 'bigint' }), 2n ** 60n);
  });
});
