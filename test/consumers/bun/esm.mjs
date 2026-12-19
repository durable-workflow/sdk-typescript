// Bun, ESM: static imports of every subpath. Besides the open-handle list,
// the check that nothing stays open is that this process exits on its own
// (CI runs it under a timeout).
import * as root from '@durable-workflow/sdk';
import * as client from '@durable-workflow/sdk/client';
import * as testing from '@durable-workflow/sdk/testing';
import * as worker from '@durable-workflow/sdk/worker';
import * as workflow from '@durable-workflow/sdk/workflow';

import { openHandles, runSmoke } from '../shared/smoke.mjs';

const summary = await runSmoke({ root, client, worker, workflow, testing }, { log: (message) => console.log(`bun esm: ${message}`) });
console.log(`bun esm: ${summary.requests} requests served; open handles: ${JSON.stringify(await openHandles(summary.baseline))}`);
