import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Client, decodeArguments, encodePayload, ExternalPayloadError, fromEnvelope, isExternalEnvelope, toEnvelope } from '../../src/index.ts';
import { ExternalStorage, json } from '../transport/external-storage.ts';

const big = 'x'.repeat(5000);

function setup(routes: Record<string, (body: Record<string, unknown>) => unknown>) {
  const storage = new ExternalStorage();
  const calls: Array<{ path: string; body: Record<string, unknown> }> = [];
  const fetch = storage.wrap(async (url, init) => {
    const path = new URL(url).pathname.replace(/^\/api/, '');
    const body = typeof init.body === 'string' ? (JSON.parse(init.body) as Record<string, unknown>) : {};
    calls.push({ path, body });
    const route = routes[`${String(init.method)} ${path}`];
    return route === undefined ? json(404, { reason: 'not_found' }) : json(200, route(body));
  });
  const client = new Client({ endpoint: 'http://server', token: 'tok', fetch });
  return { storage, calls, client };
}

describe('Client external payloads', () => {
  test('start stores a large input by reference and keeps a small one inline', async () => {
    const { storage, calls, client } = setup({ 'POST /workflows': (body) => ({ workflow_id: body['workflow_id'], run_id: 'run-1' }) });
    await client.start('big', { workflowId: 'w-1', taskQueue: 'q', args: [big] });
    await client.start('small', { workflowId: 'w-1', taskQueue: 'q', args: ['tiny'] });
    const [large, small] = calls.filter((call) => call.path === '/workflows');
    assert.ok(isExternalEnvelope(large?.body['input']));
    assert.equal(storage.uploads.length, 1);
    assert.deepEqual(decodeArguments(small?.body['input']), ['tiny']);
    const stored = [...storage.objects.values()][0]!;
    assert.deepEqual(decodeArguments({ codec: 'avro', blob: new TextDecoder().decode(stored.bytes) }), [big]);
  });

  test('signal-with-start, signals, queries and updates offload their inputs', async () => {
    const { storage, calls, client } = setup(
      {
        'POST /workflows/w-1/signal-with-start/go': () => ({ workflow_id: 'w-1', run_id: 'run-1' }),
        'POST /workflows/w-1/signal/go': () => ({ command_id: 'c' }),
        'POST /workflows/w-1/query/look': () => ({ result_envelope: toEnvelope('ok') }),
        'POST /workflows/w-1/update/change': () => ({ update_status: 'completed', update_id: 'u', result_envelope: toEnvelope('done') }),
      },
    );
    await client.signalWithStart('wf', 'go', { workflowId: 'w-1', taskQueue: 'q', args: [big], signalArgs: [`${big}!`] });
    const handle = client.handle('w-1');
    await handle.signal('go', big);
    assert.equal(await handle.query('look', big), 'ok');
    assert.equal(await handle.update('change', [big]), 'done');
    const signalWithStart = calls.find((call) => call.path.endsWith('/signal-with-start/go'))!;
    assert.ok(isExternalEnvelope(signalWithStart.body['input']));
    assert.ok(isExternalEnvelope(signalWithStart.body['signal_input']));
    for (const suffix of ['/signal/go', '/query/look', '/update/change']) {
      assert.ok(isExternalEnvelope(calls.find((call) => call.path.endsWith(suffix))!.body['input']), suffix);
    }
    // Five uploads of two distinct blobs; the Server stores content once per namespace.
    assert.equal(storage.uploads.length, 5);
    assert.equal(new Set(storage.uploads.map((upload) => new TextDecoder().decode(upload.bytes))).size, 2);
    assert.equal(storage.objects.size, 2);
  });

  test('results, query answers and update answers stored by reference are fetched, verified and decoded', async () => {
    const storage = new ExternalStorage();
    const output = storage.store(encodePayload({ report: big }));
    const answer = storage.store(encodePayload(['answer', big]));
    const routes: Record<string, () => unknown> = {
      'GET /workflows/w-1': () => ({ workflow_id: 'w-1', run_id: 'run-1', status: 'completed', is_terminal: true, output_envelope: structuredClone(output) }),
      'POST /workflows/w-1/query/look': () => ({ result_envelope: structuredClone(answer) }),
      'POST /workflows/w-1/update/change': () => ({ update_status: 'accepted', update_id: 'u-1' }),
      'GET /workflows/w-1/updates/u-1': () => ({ update_status: 'completed', update_id: 'u-1', result_envelope: structuredClone(answer) }),
    };
    const fetch = storage.wrap(async (url, init) => {
      const route = routes[`${String(init.method)} ${new URL(url).pathname.replace(/^\/api/, '')}`];
      return route === undefined ? json(404, {}) : json(200, route());
    });
    const client = new Client({ endpoint: 'http://server', fetch });
    const handle = client.handle('w-1');
    assert.deepEqual(await handle.result(), { report: big });
    assert.deepEqual(await handle.query('look'), ['answer', big]);
    assert.deepEqual(await handle.update('change', []), ['answer', big]);
    // The bounded cache answers the repeated reference.
    assert.equal(storage.fetches.length, 2);
  });

  test('a result whose bytes do not match its reference is refused', async () => {
    const storage = new ExternalStorage();
    const output = storage.store(encodePayload('real'));
    storage.tamper = () => ({ bytes: new TextEncoder().encode(encodePayload('fake')) });
    const fetch = storage.wrap(async () => json(200, { workflow_id: 'w-1', run_id: 'run-1', status: 'completed', is_terminal: true, output_envelope: output }));
    const client = new Client({ endpoint: 'http://server', fetch });
    await assert.rejects(client.handle('w-1').result(), (error: unknown) => error instanceof ExternalPayloadError && error.code === 'external_payload_integrity_mismatch');
  });

  test('resolveExternalPayloads inlines a history for offline replay', async () => {
    const storage = new ExternalStorage();
    const fetch = storage.wrap(async () => json(404, {}));
    const client = new Client({ endpoint: 'http://server', fetch });
    const history = [{ sequence: 1, event_type: 'ActivityCompleted', payload: { result: storage.store(encodePayload(big)) } }];
    const resolved = await client.resolveExternalPayloads(history);
    assert.equal(resolved, history);
    assert.equal(fromEnvelope(history[0]!.payload.result), big);
  });

  test('in a namespace without storage a large input stays inline, and the policy is read once', async () => {
    const { storage, calls, client } = setup({ 'POST /workflows': (body) => ({ workflow_id: body['workflow_id'], run_id: 'run-1' }) });
    Object.assign(storage, { configured: false, status: 'unconfigured', threshold: null });
    await client.start('big', { workflowId: 'w-1', taskQueue: 'q', args: [big] });
    await client.start('big', { workflowId: 'w-2', taskQueue: 'q', args: [big] });
    assert.equal(storage.discoveries, 1);
    assert.equal(calls.length, 2);
    assert.ok(calls.every((call) => !isExternalEnvelope(call.body['input'])));
  });
});
