// Namespace administration against a real Native Server: a namespace's whole
// life, a workflow run inside it, and the Server's refusals.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Client, defineWorkflow, type NamespaceDescription, ServerError } from '../../src/index.ts';
import { client, serverToken, serverUrl, skip, unique, withWorker } from './support.ts';

const hello = defineWorkflow('it.namespaces.hello', async () => 'hello');

async function refused(call: Promise<unknown>, status: number, reason: string): Promise<void> {
  await assert.rejects(call, (error: unknown) => {
    assert.ok(error instanceof ServerError, String(error));
    assert.deepEqual([error.status, error.reason], [status, reason]);
    return true;
  });
}

describe('namespace administration against a real Native Server', { skip }, () => {
  test('creates, reads, changes, uses and deletes a namespace', async () => {
    const admin = client();
    const name = unique('ts-it-namespace').toLowerCase();
    const created = await admin.createNamespace(name, { description: 'Invoices', retentionDays: 7, maxWorkflowRunTimeoutSeconds: 600 });
    let deleted: NamespaceDescription;
    try {
      assert.deepEqual(
        [created.name, created.description, created.retentionDays, created.status, created.maxWorkflowRunTimeoutSeconds, created.maxWorkflowExecutionTimeoutSeconds],
        [name, 'Invoices', 7, 'active', 600, null],
      );
      assert.equal(created.defaultActivityStartToCloseTimeoutSeconds, 3600);
      await refused(admin.createNamespace(name), 409, 'namespace_already_exists');
      assert.ok((await admin.listNamespaces()).some((namespace) => namespace.name === name));

      const updated = await admin.updateNamespace(name, { defaultActivityStartToCloseTimeoutSeconds: 120, maxWorkflowRunTimeoutSeconds: null });
      assert.deepEqual([updated.description, updated.retentionDays], ['Invoices', 7], 'settings left out stay');
      assert.deepEqual([updated.defaultActivityStartToCloseTimeoutSeconds, updated.maxWorkflowRunTimeoutSeconds], [120, null]);
      assert.equal((await admin.updateNamespace(name, { defaultActivityStartToCloseTimeoutSeconds: null })).defaultActivityStartToCloseTimeoutSeconds, 3600);

      const stored = await admin.setNamespaceExternalStorage(name, { driver: 'local', thresholdBytes: 4096 });
      assert.deepEqual([stored.externalPayloadStorage?.['driver'], stored.externalPayloadStorage?.['enabled'], stored.externalPayloadStorage?.['threshold_bytes']], ['local', true, 4096]);
      await refused(admin.setNamespaceExternalStorage(name, { driver: 's3' }), 422, 'development_external_storage_driver_unqualified');
      assert.deepEqual((await admin.describeNamespace(name)).externalPayloadStorage, stored.externalPayloadStorage);

      const taskQueue = unique('ts-it-namespace-queue');
      await withWorker({ taskQueue, namespace: name, workflows: [hello] }, async () => {
        const inside = new Client({ endpoint: serverUrl as string, token: serverToken, namespace: name });
        const handle = await inside.start(hello, { workflowId: unique('namespaced'), taskQueue, args: [] });
        assert.equal(await handle.result({ signal: AbortSignal.timeout(30_000) }), 'hello');
      });
    } finally {
      deleted = await admin.deleteNamespace(name);
    }
    assert.deepEqual([deleted.name, deleted.status, deleted.deleted?.['workflow_runs']], [name, 'deleted', 1]);
    await refused(admin.describeNamespace(name), 404, 'namespace_not_found');
    await refused(admin.deleteNamespace(name), 404, 'namespace_not_found');
  });
});
