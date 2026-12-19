// Vite SSR entry: the bundled SDK runs the smoke test on Node.js.
import * as root from '@durable-workflow/sdk';
import * as client from '@durable-workflow/sdk/client';
import * as testing from '@durable-workflow/sdk/testing';
import * as worker from '@durable-workflow/sdk/worker';
import * as workflow from '@durable-workflow/sdk/workflow';

import { openHandles, runSmoke } from '../shared/smoke.mjs';

const summary = await runSmoke({ root, client, worker, workflow, testing }, { log: (message) => console.log(`vite ssr: ${message}`) });
const handles = await openHandles(summary.baseline);
console.log(`vite ssr: ${summary.requests} requests served; open handles after shutdown: ${JSON.stringify(handles)}`);
if (handles === null || handles.length > 0) {
  process.exitCode = 1;
}
