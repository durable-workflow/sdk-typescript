// Tests the landing page's workflow as a reader would, without a Server.
// run.ts copies this file into the quickstart's project.

import assert from 'node:assert/strict';

import { WorkflowTestEnvironment } from '@durable-workflow/sdk/testing';

import { charge, order, ship } from './workflows.ts';

const env = new WorkflowTestEnvironment();
const calls: string[] = [];
env.mockActivity(charge, (_ctx, id) => {
  calls.push(`charge ${id}`);
});
env.mockActivity(ship, (_ctx, id) => {
  calls.push(`ship ${id}`);
  return `tracking-${id}`;
});
const began = env.now().getTime();
const handle = await env.start(order, { args: ['1001'] });
assert.equal(await handle.result(), 'tracking-1001');
assert.deepEqual(calls, ['charge 1001', 'ship 1001']);
assert.equal(env.now().getTime() - began, 30_000);
console.log('The order works in the test environment.');
