// Jest's CommonJS mode: require() of the ES module package, which Jest 30
// supports on Node.js 24.9+.
const { expect, test } = require('@jest/globals');

const root = require('@durable-workflow/sdk');
const client = require('@durable-workflow/sdk/client');
const worker = require('@durable-workflow/sdk/worker');
const workflow = require('@durable-workflow/sdk/workflow');
const testing = require('@durable-workflow/sdk/testing');
const { openHandles, runSmoke } = require('../shared/smoke.mjs');

test('require(esm): the packed SDK runs a worker and a client, then shuts down with nothing left open', async () => {
  expect(new client.Client({ endpoint: 'http://127.0.0.1:1' })).toBeInstanceOf(root.Client);
  const summary = await runSmoke({ root, client, worker, workflow, testing });
  expect(summary.requests).toBeGreaterThan(0);
  expect(await openHandles(summary.baseline)).toEqual([]);
});
