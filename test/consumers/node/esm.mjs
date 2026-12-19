// ESM consumer: static imports of every subpath.
import * as root from '@durable-workflow/sdk';
import * as client from '@durable-workflow/sdk/client';
import * as testing from '@durable-workflow/sdk/testing';
import * as worker from '@durable-workflow/sdk/worker';
import * as workflow from '@durable-workflow/sdk/workflow';
import manifest from '@durable-workflow/sdk/package.json' with { type: 'json' };

import { openHandles, runSmoke } from '../shared/smoke.mjs';

if (manifest.name !== '@durable-workflow/sdk' || manifest.type !== 'module') {
  throw new Error('package.json is not exported as expected');
}
// Only the exports map is public.
for (const hidden of ['@durable-workflow/sdk/dist/client/index.js', '@durable-workflow/sdk/src/index.ts', '@durable-workflow/sdk/codec']) {
  const code = await import(hidden).then(
    () => 'loaded',
    (error) => error.code,
  );
  if (code !== 'ERR_PACKAGE_PATH_NOT_EXPORTED') {
    throw new Error(`${hidden}: expected ERR_PACKAGE_PATH_NOT_EXPORTED, got ${code}`);
  }
}

const summary = await runSmoke({ root, client, worker, workflow, testing }, { log: (message) => console.log(`esm: ${message}`) });
const handles = await openHandles(summary.baseline);
console.log(`esm: ${summary.requests} requests served; open handles after shutdown: ${JSON.stringify(handles)}`);
if (handles === null || handles.length > 0) {
  process.exitCode = 1;
}
