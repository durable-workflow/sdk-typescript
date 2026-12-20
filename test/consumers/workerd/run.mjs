// Runs the Cloudflare Workers consumer check.
//
// 1. Checks that wrangler resolves the Worker with no compatibility flags.
// 2. Starts a Node.js worker, from the same installed tarball, that serves
//    `workerd.greeter` on a fresh task queue of the Server at DW_SERVER_URL.
// 3. Starts `wrangler dev`, which runs src/worker.js in workerd.
// 4. Requests /run: the Worker starts the workflow, queries it, signals it,
//    reads the result, queries it again and lists it, all through the SDK
//    client.
// 5. Checks the answer and stops wrangler.
// Steps 3 to 5 run twice: at the configured compatibility date, where the
// Worker has only Web APIs, and at a current one. Then the worker shuts down.

import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { Worker, implementActivity } from '@durable-workflow/sdk/worker';
import { defineActivity, defineQuery, defineSignal, defineWorkflow } from '@durable-workflow/sdk/workflow';

const here = dirname(fileURLToPath(import.meta.url));
const serverUrl = process.env.DW_SERVER_URL;
const serverToken = process.env.DW_SERVER_TOKEN;
const port = Number(process.env.WORKERD_PORT ?? '8787');
if (!serverUrl || !serverToken) {
  throw new Error('DW_SERVER_URL and DW_SERVER_TOKEN are required');
}

function check(condition, message) {
  if (!condition) {
    throw new Error(`workerd consumer: ${message}`);
  }
}

// 1. The configuration must not opt into any compatibility layer.
const config = readFileSync(join(here, 'wrangler.jsonc'), 'utf8');
check(!/compatibility_flags|nodejs_compat|node_compat/.test(config.replace(/^\s*\/\/.*$/gm, '')), 'wrangler.jsonc must not set compatibility flags');

// 2. The workflow, served from Node.js.
const nameSignal = defineSignal('workerd.name');
const statusQuery = defineQuery('workerd.status');
const shout = defineActivity('workerd.shout');
const greeter = defineWorkflow(
  'workerd.greeter',
  async (ctx, greeting) => {
    let state = 'waiting';
    ctx.setQueryHandler(statusQuery, () => state);
    const [who] = await ctx.waitForSignal(nameSignal);
    state = 'greeting';
    const loud = await ctx.activity(shout, who);
    state = 'done';
    return { greeting: `${greeting}, ${loud}` };
  },
  { signals: [nameSignal], queries: [statusQuery] },
);

const suffix = `${process.pid}-${Date.now().toString(36)}`;
const taskQueue = `workerd-consumer-${suffix}`;
const worker = new Worker({
  endpoint: serverUrl,
  token: serverToken,
  taskQueue,
  workflows: [greeter],
  activities: [implementActivity(shout, async (_ctx, who) => who.toUpperCase())],
  pollTimeoutSeconds: 5,
  activityShutdownGraceMs: 1000,
});
const stopWorker = new AbortController();
const running = worker.run({ signal: stopWorker.signal });
let workerFailure;
running.catch((error) => {
  workerFailure = error;
});

// 3. wrangler dev, local mode, with the Server address as plain vars.
const wranglerBin = join(here, 'node_modules', 'wrangler', 'bin', 'wrangler.js');

async function runPass({ compatibilityDate, webOnly }) {
  const args = [
    wranglerBin,
    'dev',
    '--ip', '127.0.0.1',
    '--port', String(port),
    '--var', `DW_SERVER_URL:${serverUrl}`,
    '--var', `DW_SERVER_TOKEN:${serverToken}`,
    '--show-interactive-dev-session=false',
    '--log-level', 'info',
  ];
  if (compatibilityDate !== undefined) {
    args.push('--compatibility-date', compatibilityDate);
  }
  const wrangler = spawn(process.execPath, args, {
    cwd: here,
    env: { ...process.env, CI: '1', WRANGLER_SEND_METRICS: 'false' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  wrangler.stdout.on('data', (chunk) => process.stdout.write(chunk));
  wrangler.stderr.on('data', (chunk) => process.stderr.write(chunk));
  const exited = new Promise((resolve) => wrangler.on('exit', resolve));
  try {
    const base = `http://127.0.0.1:${port}`;
    const deadline = Date.now() + 120_000;
    for (;;) {
      check(wrangler.exitCode === null, `wrangler dev exited with ${wrangler.exitCode}`);
      const ready = await fetch(`${base}/ready`).then((response) => response.ok, () => false);
      if (ready) {
        break;
      }
      check(Date.now() < deadline, 'wrangler dev did not become ready');
      await new Promise((resolve) => setTimeout(resolve, 500));
    }

    // 4. The whole workflow interaction happens inside workerd.
    const workflowId = `workerd-consumer-${suffix}-${compatibilityDate ?? 'configured'}`;
    const response = await fetch(`${base}/run?workflowId=${encodeURIComponent(workflowId)}&taskQueue=${encodeURIComponent(taskQueue)}`);
    const answer = await response.json();
    console.log(JSON.stringify(answer, null, 2));
    check(response.status === 200, `the Worker answered ${response.status}`);

    // 5. The answer came from workerd and the workflow ran end to end.
    check(answer.runtime.userAgent === 'Cloudflare-Workers', `navigator.userAgent is ${answer.runtime.userAgent}`);
    if (webOnly) {
      check(answer.runtime.process === 'undefined', `process is defined in the Worker (${answer.runtime.process})`);
      check(answer.runtime.buffer === 'undefined', `Buffer is defined in the Worker (${answer.runtime.buffer})`);
    }
    check(answer.workflowId === workflowId, 'the workflow id round-trips');
    check(typeof answer.runId === 'string' && answer.runId !== '', 'the start returned a run id');
    check(answer.startOutcome === 'started_new', `start outcome ${answer.startOutcome}`);
    check(answer.queryBeforeSignal === 'waiting', `query before the signal: ${answer.queryBeforeSignal}`);
    check(answer.queryAfterResult === 'done', `query after the result: ${answer.queryAfterResult}`);
    check(JSON.stringify(answer.result) === JSON.stringify({ greeting: 'Hello, WORKERD' }), `result ${JSON.stringify(answer.result)}`);
    check(answer.status === 'completed', `status ${answer.status}`);
    check(Array.isArray(answer.listedRunIds) && answer.listedRunIds.includes(answer.runId), `the workflow list holds the run: ${JSON.stringify(answer.listedRunIds)}`);
    check(workerFailure === undefined, `the Node.js worker failed: ${workerFailure}`);
    console.log(`workerd consumer (${compatibilityDate ?? 'configured date'}): start, query, signal, result, query and list ran in workerd`);
  } finally {
    if (wrangler.exitCode === null) {
      wrangler.kill('SIGTERM');
      const timer = setTimeout(() => wrangler.kill('SIGKILL'), 10_000);
      await exited;
      clearTimeout(timer);
    }
  }
}

try {
  // The configured date: Web APIs only, no process or Buffer.
  await runPass({ compatibilityDate: undefined, webOnly: true });
  // A current date, where workerd also defines some Node.js globals by
  // default; the client must not change behaviour because of them.
  await runPass({ compatibilityDate: '2026-12-01', webOnly: false });
} finally {
  stopWorker.abort();
  await running.catch(() => undefined);
}
