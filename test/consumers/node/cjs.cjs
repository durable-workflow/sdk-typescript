// CommonJS consumer: require(esm) of every subpath, as Node.js 22.12+ allows
// for an ES module graph without top-level await.
'use strict';

if (process.features.require_module !== true) {
  throw new Error(`require(esm) is not available on Node.js ${process.version}`);
}

const root = require('@durable-workflow/sdk');
const client = require('@durable-workflow/sdk/client');
const worker = require('@durable-workflow/sdk/worker');
const workflow = require('@durable-workflow/sdk/workflow');
const testing = require('@durable-workflow/sdk/testing');
const { openHandles, runSmoke } = require('../shared/smoke.mjs');

if (require.resolve('@durable-workflow/sdk/client') !== require.resolve('@durable-workflow/sdk/client', { paths: [__dirname] })) {
  throw new Error('the client entry resolved twice');
}

runSmoke({ root, client, worker, workflow, testing }, { log: (message) => console.log(`cjs: ${message}`) })
  .then(async (summary) => {
    const handles = await openHandles(summary.baseline);
    console.log(`cjs: ${summary.requests} requests served; open handles after shutdown: ${JSON.stringify(handles)}`);
    if (handles === null || handles.length > 0) {
      process.exitCode = 1;
    }
  })
  .catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
