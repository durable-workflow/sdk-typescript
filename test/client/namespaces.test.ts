// Namespace administration: the routes and bodies sent, the descriptions read
// back, and the options and answers refused.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Client, ServerError, TransportError } from '../../src/index.ts';

const billing = {
  name: 'billing',
  description: 'Invoices',
  retention_mode: 'bounded',
  retention_days: 7,
  status: 'active',
  external_payload_storage: { driver: 'local', enabled: true, threshold_bytes: 2048 },
  default_activity_start_to_close_timeout_seconds: 3600,
  created_at: '2026-12-21T10:00:00+00:00',
  updated_at: '2026-12-21T10:00:01+00:00',
  max_workflow_run_timeout_seconds: 600,
};

function serving(answer: unknown, status = 200) {
  const sent: Array<{ method: string; path: string; body: unknown; plane: string | undefined }> = [];
  const client = new Client({
    endpoint: 'http://server',
    token: 'admin',
    fetch: async (input: string, init: RequestInit): Promise<Response> => {
      const plane = (init.headers as Record<string, string>)['X-Durable-Workflow-Control-Plane-Version'];
      sent.push({ method: String(init.method), path: new URL(input).pathname, body: typeof init.body === 'string' ? JSON.parse(init.body) : undefined, plane });
      return new Response(JSON.stringify(answer), { status });
    },
  });
  return { sent, client };
}

describe('namespace administration', () => {
  test('lists and describes namespaces', async () => {
    const list = serving({ namespaces: [billing, { name: 'default' }] });
    const [first, second] = await list.client.listNamespaces();
    assert.deepEqual(list.sent, [{ method: 'GET', path: '/api/namespaces', body: undefined, plane: '2' }]);
    assert.deepEqual(first, {
      name: 'billing',
      description: 'Invoices',
      retentionDays: 7,
      status: 'active',
      createdAt: '2026-12-21T10:00:00+00:00',
      updatedAt: '2026-12-21T10:00:01+00:00',
      externalPayloadStorage: { driver: 'local', enabled: true, threshold_bytes: 2048 },
      defaultActivityStartToCloseTimeoutSeconds: 3600,
      maxWorkflowExecutionTimeoutSeconds: null,
      maxWorkflowRunTimeoutSeconds: 600,
      deleted: null,
      raw: billing,
    });
    assert.equal(second?.retentionDays, null);

    const one = serving(billing);
    assert.equal((await one.client.describeNamespace('billing/eu')).name, 'billing');
    assert.equal(one.sent[0]?.path, '/api/namespaces/billing%2Feu');
  });

  test('creates with the defaults, and with every setting', async () => {
    const { sent, client } = serving(billing, 201);
    await client.createNamespace('billing');
    await client.createNamespace('billing', {
      description: 'Invoices',
      retentionDays: 7,
      defaultActivityStartToCloseTimeoutSeconds: 120,
      maxWorkflowExecutionTimeoutSeconds: 3_153_600_000,
      maxWorkflowRunTimeoutSeconds: null,
    });
    assert.deepEqual(sent.map(({ method, path, body }) => [method, path, body]), [
      ['POST', '/api/namespaces', { name: 'billing', description: null, retention_days: 30 }],
      [
        'POST',
        '/api/namespaces',
        {
          name: 'billing',
          description: 'Invoices',
          retention_days: 7,
          default_activity_start_to_close_timeout_seconds: 120,
          max_workflow_execution_timeout_seconds: 3_153_600_000,
          max_workflow_run_timeout_seconds: null,
        },
      ],
    ]);
  });

  test('an update sends only what was given, and null clears a timeout', async () => {
    const { sent, client } = serving(billing);
    await client.updateNamespace('billing', { retentionDays: 14 });
    await client.updateNamespace('billing', { description: '', defaultActivityStartToCloseTimeoutSeconds: null, maxWorkflowRunTimeoutSeconds: 60 });
    assert.deepEqual(sent.map(({ method, path, body }) => [method, path, body]), [
      ['PUT', '/api/namespaces/billing', { retention_days: 14 }],
      ['PUT', '/api/namespaces/billing', { description: '', default_activity_start_to_close_timeout_seconds: null, max_workflow_run_timeout_seconds: 60 }],
    ]);
  });

  test('deletes, and reports what was deleted', async () => {
    const { sent, client } = serving({ name: 'billing', status: 'deleted', deleted: { workflow_runs: 3 } });
    const answer = await client.deleteNamespace('billing');
    assert.deepEqual([answer.status, answer.deleted], ['deleted', { workflow_runs: 3 }]);
    assert.deepEqual(sent.map(({ method, path, body }) => [method, path, body]), [['DELETE', '/api/namespaces/billing', undefined]]);
  });

  test('sets the external storage policy', async () => {
    const { sent, client } = serving(billing);
    const answer = await client.setNamespaceExternalStorage('billing', { driver: 'local', thresholdBytes: 2048, config: { uri: 'file:///payloads' } });
    await client.setNamespaceExternalStorage('billing', { driver: 'local', enabled: false });
    assert.equal(answer.externalPayloadStorage?.['driver'], 'local');
    assert.deepEqual(sent.map(({ method, path, body }) => [method, path, body]), [
      ['PUT', '/api/namespaces/billing/external-storage', { driver: 'local', enabled: true, threshold_bytes: 2048, config: { uri: 'file:///payloads' } }],
      ['PUT', '/api/namespaces/billing/external-storage', { driver: 'local', enabled: false }],
    ]);
  });

  test('options are checked before anything is sent', async () => {
    const { sent, client } = serving(billing);
    const refused: Array<() => Promise<unknown>> = [
      () => client.describeNamespace(''),
      () => client.deleteNamespace(''),
      () => client.updateNamespace(' billing', {}),
      () => client.createNamespace('billing', { retentionDays: 0 }),
      () => client.createNamespace('billing', { description: 5 as unknown as string }),
      () => client.updateNamespace('billing', { defaultActivityStartToCloseTimeoutSeconds: 1.5 }),
      () => client.updateNamespace('billing', { maxWorkflowRunTimeoutSeconds: 3_153_600_001 }),
      () => client.setNamespaceExternalStorage('billing', { driver: '' }),
      () => client.setNamespaceExternalStorage('billing', { driver: 'local', thresholdBytes: 0 }),
    ];
    for (const call of refused) {
      await assert.rejects(call, TypeError);
    }
    assert.deepEqual(sent, []);
  });

  test("the Server's refusal keeps its reason, and an answer without a namespace is refused", async () => {
    await assert.rejects(serving({ reason: 'namespace_not_found', message: 'Namespace [nope] not found.' }, 404).client.describeNamespace('nope'), (error: unknown) => {
      assert.ok(error instanceof ServerError);
      assert.deepEqual([error.status, error.reason], [404, 'namespace_not_found']);
      return true;
    });
    await assert.rejects(serving({}).client.describeNamespace('billing'), TransportError);
    await assert.rejects(serving({ namespaces: null }).client.listNamespaces(), TransportError);
    await assert.rejects(serving({ namespaces: ['billing'] }).client.listNamespaces(), TransportError);
  });

  test('a call can be aborted', async () => {
    await assert.rejects(serving(billing).client.listNamespaces({ signal: AbortSignal.abort() }));
  });
});
