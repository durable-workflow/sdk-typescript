// A Cloudflare Worker that drives one workflow through the SDK client. The
// package resolves through its `workerd` export condition, which wrangler's
// bundler selects. Every Server call is made from inside this request
// handler, on workerd's own fetch.
//
// GET /run?workflowId=...&taskQueue=...
//   starts `workerd.greeter`, queries it until it reports `waiting`, signals
//   it, queries it again, lists it and returns its result, as JSON.

import { Client, WorkflowFailedError } from '@durable-workflow/sdk/client';
import { defineQuery, defineSignal } from '@durable-workflow/sdk/workflow';

const nameSignal = defineSignal('workerd.name');
const statusQuery = defineQuery('workerd.status');

async function until(check, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value !== undefined) {
      return value;
    }
    if (Date.now() > deadline) {
      throw new Error('timed out');
    }
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

async function run(url, env) {
  const workflowId = url.searchParams.get('workflowId');
  const taskQueue = url.searchParams.get('taskQueue');
  if (!workflowId || !taskQueue) {
    return Response.json({ error: 'workflowId and taskQueue are required' }, { status: 400 });
  }
  const client = new Client({ endpoint: env.DW_SERVER_URL, token: env.DW_SERVER_TOKEN, namespace: 'default' });
  const handle = await client.start('workerd.greeter', { workflowId, taskQueue, args: ['Hello'] });
  const before = await until(async () => {
    const status = await handle.query(statusQuery).catch(() => undefined);
    return status === 'waiting' ? status : undefined;
  }, 30_000);
  await handle.signal(nameSignal, 'workerd');
  const result = await handle.result();
  const after = await handle.query(statusQuery);
  const description = await handle.describe();
  const listed = await client.listWorkflows({ query: workflowId, workflowType: 'workerd.greeter', pageSize: 10 });
  return Response.json({
    runtime: {
      userAgent: globalThis.navigator?.userAgent ?? null,
      // Without nodejs_compat, workerd defines no `process` or `Buffer`.
      process: typeof globalThis.process,
      buffer: typeof globalThis.Buffer,
    },
    workflowId,
    runId: handle.runId,
    startOutcome: handle.startOutcome ?? null,
    queryBeforeSignal: before,
    queryAfterResult: after,
    result,
    status: description.status,
    listedRunIds: listed.workflows.map((run) => run.runId),
  });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/ready') {
      return new Response('ready');
    }
    if (url.pathname !== '/run') {
      return new Response('not found', { status: 404 });
    }
    try {
      return await run(url, env);
    } catch (error) {
      const failure = error instanceof WorkflowFailedError ? { failureType: error.failureType } : {};
      return Response.json({ error: String(error?.stack ?? error), ...failure }, { status: 500 });
    }
  },
};
