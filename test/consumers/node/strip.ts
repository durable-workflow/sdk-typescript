// A TypeScript consumer run directly under Node.js type stripping.
import * as root from '@durable-workflow/sdk';
import * as client from '@durable-workflow/sdk/client';
import type { ClientOptions } from '@durable-workflow/sdk/client';
import * as testing from '@durable-workflow/sdk/testing';
import * as worker from '@durable-workflow/sdk/worker';
import type { WorkerOptions } from '@durable-workflow/sdk/worker';
import * as workflow from '@durable-workflow/sdk/workflow';

import { openHandles, runSmoke } from '../shared/smoke.mjs';

const options: ClientOptions = { endpoint: 'http://127.0.0.1:1', namespace: 'default' };
const workerOptions: Pick<WorkerOptions, 'taskQueue'> = { taskQueue: 'smoke' };
console.log(`strip: ${options.namespace} ${workerOptions.taskQueue}`);

const summary = await runSmoke({ root, client, worker, workflow, testing }, { log: (message: string) => console.log(`strip: ${message}`) });
const handles = await openHandles(summary.baseline);
console.log(`strip: ${summary.requests} requests served; open handles after shutdown: ${JSON.stringify(handles)}`);
if (handles === null || handles.length > 0) {
  process.exitCode = 1;
}
