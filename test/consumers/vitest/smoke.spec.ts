import { expect, test } from 'vitest';

import * as root from '@durable-workflow/sdk';
import * as client from '@durable-workflow/sdk/client';
import type { ClientOptions } from '@durable-workflow/sdk/client';
import * as testing from '@durable-workflow/sdk/testing';
import * as worker from '@durable-workflow/sdk/worker';
import * as workflow from '@durable-workflow/sdk/workflow';

import { openHandles, runSmoke } from '../shared/smoke.mjs';

test('the packed SDK runs a worker and a client, then shuts down with nothing left open', async () => {
  const options: ClientOptions = { endpoint: 'http://127.0.0.1:1' };
  expect(new client.Client(options)).toBeInstanceOf(root.Client);
  const summary = await runSmoke({ root, client, worker, workflow, testing });
  expect(summary.requests).toBeGreaterThan(0);
  expect(await openHandles(summary.baseline)).toEqual([]);
});
