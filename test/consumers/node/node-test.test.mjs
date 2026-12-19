// node:test as the consumer's test runner.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import * as root from '@durable-workflow/sdk';
import * as client from '@durable-workflow/sdk/client';
import * as testing from '@durable-workflow/sdk/testing';
import * as worker from '@durable-workflow/sdk/worker';
import * as workflow from '@durable-workflow/sdk/workflow';

import { openHandles, runSmoke } from '../shared/smoke.mjs';

test('the packed SDK runs a worker and a client, then shuts down with nothing left open', async () => {
  const summary = await runSmoke({ root, client, worker, workflow, testing });
  assert.ok(summary.requests > 0);
  assert.deepEqual(await openHandles(summary.baseline), []);
});
