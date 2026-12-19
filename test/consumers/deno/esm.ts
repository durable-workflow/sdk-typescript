// Deno: the package from node_modules, imported from TypeScript, which
// `deno check` type-checks against the shipped declarations.
import * as root from '@durable-workflow/sdk';
import * as client from '@durable-workflow/sdk/client';
import type { ClientOptions } from '@durable-workflow/sdk/client';
import * as testing from '@durable-workflow/sdk/testing';
import * as worker from '@durable-workflow/sdk/worker';
import * as workflow from '@durable-workflow/sdk/workflow';

// @ts-types="../shared/smoke.d.mts"
import { openHandles, runSmoke } from '../shared/smoke.mjs';

const options: ClientOptions = { endpoint: 'http://127.0.0.1:1' };
if (!(new client.Client(options) instanceof root.Client)) {
  throw new Error('the client entry and the root disagree');
}
const summary = await runSmoke({ root, client, worker, workflow, testing }, { log: (message) => console.log(`deno: ${message}`) });
console.log(`deno: ${summary.requests} requests served; open handles: ${JSON.stringify(await openHandles(summary.baseline))}`);
