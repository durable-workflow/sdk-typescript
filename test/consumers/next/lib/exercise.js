// What both routes run: the codec, and a client start and result against a
// scripted fetch, so the minified server and Edge bundles execute real SDK
// code rather than only importing it.
import { CodecError, decodePayload, encodePayload, toEnvelope } from '@durable-workflow/sdk';
import { Client } from '@durable-workflow/sdk/client';
import { defineActivity, defineWorkflow } from '@durable-workflow/sdk/workflow';

const greet = defineActivity('next.greet');
const greeter = defineWorkflow('next.greeter', async (ctx, name) => ({ greeting: await ctx.activity(greet, name) }));

function json(body, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

async function scriptedFetch(input, init) {
  const url = new URL(input);
  if (init.method === 'POST' && url.pathname === '/api/workflows') {
    return json({ workflow_id: JSON.parse(init.body).workflow_id, run_id: 'run-next', outcome: 'started_new' }, 201);
  }
  if (init.method === 'GET' && url.pathname === '/api/workflows/next-1/runs/run-next') {
    return json({ workflow_id: 'next-1', run_id: 'run-next', status: 'completed', is_terminal: true, closed_reason: 'completed', output_envelope: toEnvelope({ greeting: 'hello ada' }) });
  }
  return json({ reason: 'not_found' }, 404);
}

export async function exercise(runtime) {
  const roundTrip = decodePayload(encodePayload({ id: 42, tags: ['a'] }));
  let code = null;
  try {
    encodePayload({ when: new Date(0) });
  } catch (error) {
    code = error instanceof CodecError ? error.code : `not a CodecError: ${String(error)}`;
  }
  const client = new Client({ endpoint: 'http://server.test', token: 'next', fetch: scriptedFetch });
  const handle = await client.start(greeter, { workflowId: 'next-1', taskQueue: 'next', args: ['ada'] });
  const result = await handle.result({ pollIntervalMs: 1 });
  return { runtime, roundTrip, code, runId: handle.runId, result };
}
