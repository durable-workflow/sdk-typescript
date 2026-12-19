// Bun, CommonJS: require() of the ES module package.
'use strict';

const root = require('@durable-workflow/sdk');
const client = require('@durable-workflow/sdk/client');
const worker = require('@durable-workflow/sdk/worker');
const workflow = require('@durable-workflow/sdk/workflow');
const testing = require('@durable-workflow/sdk/testing');
const { openHandles, runSmoke } = require('../shared/smoke.mjs');

runSmoke({ root, client, worker, workflow, testing }, { log: (message) => console.log(`bun cjs: ${message}`) })
  .then(async (summary) => {
    console.log(`bun cjs: ${summary.requests} requests served; open handles: ${JSON.stringify(await openHandles(summary.baseline))}`);
  })
  .catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
