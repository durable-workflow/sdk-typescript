// The consumer smoke test every runtime and tool runs against the installed
// tarball. Each fixture imports the package its own way (ESM, require(esm),
// a bundler, a test runner) and hands the modules in, so this file never
// resolves the package itself.
//
// It checks the subpath exports, round-trips a payload, replays a workflow
// offline through `/testing`, runs a worker against a local HTTP stand-in for
// the Server (one workflow task, one activity task, then a graceful
// shutdown), and starts a workflow and reads its result with the client. The
// stand-in is closed at the end, so afterwards nothing the SDK opened may
// still be alive: see `openHandles`.

import http from 'node:http';

const SUBPATHS = ['root', 'client', 'worker', 'workflow', 'testing'];

function check(condition, message) {
  if (!condition) {
    throw new Error(`consumer smoke: ${message}`);
  }
}

function same(actual, expected, message) {
  const a = JSON.stringify(actual);
  const e = JSON.stringify(expected);
  check(a === e, `${message}: expected ${e}, got ${a}`);
}

function startStandIn(sdk) {
  const received = [];
  const workflowTasks = [];
  const activityTasks = [];
  const waiting = new Set();
  const token = 'a'.repeat(32);
  const capabilities = { selection_member_pairs: [['activity', 'timer']] };
  const output = sdk.root.toEnvelope({ greeting: 'hello ada' });

  const server = http.createServer((request, response) => {
    let raw = '';
    request.setEncoding('utf8');
    request.on('data', (chunk) => {
      raw += chunk;
    });
    request.on('end', () => {
      const url = new URL(request.url ?? '/', 'http://stand-in');
      const path = url.pathname.replace(/^\/api/, '');
      const body = raw === '' ? {} : JSON.parse(raw);
      received.push({ method: request.method, path, body });
      const json = (status, answer) => {
        if (!response.destroyed) {
          response.writeHead(status, { 'Content-Type': 'application/json' });
          response.end(JSON.stringify(answer));
        }
      };
      if (path === '/worker/register') {
        json(200, { worker_id: body.worker_id, registration_token: token, heartbeat_interval_seconds: 1, server_capabilities: capabilities });
        return;
      }
      const queue = path === '/worker/workflow-tasks/poll' ? workflowTasks : path === '/worker/activity-tasks/poll' ? activityTasks : path === '/worker/query-tasks/poll' ? [] : undefined;
      if (queue !== undefined) {
        const answer = (task) => json(200, { task: task ?? null, poll_status: task === undefined ? 'empty' : 'leased', server_capabilities: capabilities });
        const task = queue.shift();
        if (task !== undefined) {
          answer(task);
          return;
        }
        // A short long-poll that ends early when the worker aborts it.
        const timer = setTimeout(() => {
          waiting.delete(timer);
          answer(queue.shift());
        }, 25);
        waiting.add(timer);
        response.on('close', () => {
          clearTimeout(timer);
          waiting.delete(timer);
        });
        return;
      }
      if (request.method === 'POST' && path === '/workflows') {
        json(201, { workflow_id: body.workflow_id, run_id: 'run-smoke', outcome: 'started_new' });
        return;
      }
      if (request.method === 'GET' && path === '/workflows/smoke-1/runs/run-smoke') {
        json(200, {
          workflow_id: 'smoke-1',
          run_id: 'run-smoke',
          workflow_type: 'smoke.greeter',
          status: 'completed',
          is_terminal: true,
          closed_reason: 'completed',
          output_envelope: output,
        });
        return;
      }
      json(200, { outcome: 'ok', recorded: true });
    });
  });

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({
        endpoint: `http://127.0.0.1:${port}`,
        received,
        workflowTasks,
        activityTasks,
        calls: (suffix) => received.filter((call) => call.path.endsWith(suffix)),
        async until(suffix, timeoutMs = 10_000) {
          const deadline = Date.now() + timeoutMs;
          while (!received.some((call) => call.path.endsWith(suffix))) {
            check(Date.now() < deadline, `timed out waiting for ${suffix}; saw ${received.map((call) => call.path).join(', ')}`);
            await new Promise((done) => setTimeout(done, 5));
          }
          return received.filter((call) => call.path.endsWith(suffix));
        },
        close() {
          for (const timer of waiting) {
            clearTimeout(timer);
          }
          waiting.clear();
          return new Promise((done) => {
            server.close(() => done());
            server.closeAllConnections?.();
          });
        },
      });
    });
  });
}

/**
 * Runs the smoke test. `sdk` holds the module namespaces a consumer got for
 * `@durable-workflow/sdk` and its `/client`, `/worker`, `/workflow` and
 * `/testing` subpaths.
 */
export async function runSmoke(sdk, { log = () => {} } = {}) {
  const baseline = activeResources();
  for (const name of SUBPATHS) {
    check(sdk[name] !== undefined && sdk[name] !== null, `the ${name} entry did not load`);
  }
  const { root, client, worker, workflow, testing } = sdk;

  // Subpaths share one module instance with the root, so classes and
  // instanceof checks agree whichever entry a value came from.
  check(typeof client.Client === 'function' && client.Client === root.Client, 'client.Client is the root Client');
  check(typeof worker.Worker === 'function' && worker.Worker === root.Worker, 'worker.Worker is the root Worker');
  check(workflow.defineWorkflow === root.defineWorkflow, 'workflow.defineWorkflow is the root export');
  check(typeof testing.replay === 'function' && testing.replay === root.replay, 'testing.replay is the root replay');
  check(client.Worker === undefined && client.WorkflowRun === undefined, 'the client entry exports neither the worker nor the engine');
  same(root.protocol, { workerProtocolVersion: '1.20' }, 'protocol');

  // The codec, including error codes, which must survive minification.
  const blob = root.encodePayload({ id: 42, ratio: root.avroDouble(7), tags: ['a'] });
  same(root.decodePayload(blob), { id: 42, ratio: 7, tags: ['a'] }, 'payload round trip');
  check(root.decodePayload(blob, { longs: 'bigint' }).id === 42n, 'bigint decode mode');
  let refused;
  try {
    root.encodePayload({ when: new Date(0) });
  } catch (error) {
    refused = error;
  }
  check(refused instanceof root.CodecError && typeof refused.code === 'string' && refused.code.length > 0, 'a Date is refused with a CodecError code');
  log('codec ok');

  const greet = workflow.defineActivity('smoke.greet');
  const greeter = workflow.defineWorkflow('smoke.greeter', async (ctx, name) => ({ greeting: await ctx.activity(greet, name) }));

  // Offline replay through /testing.
  const replayed = await testing.replay(greeter, [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }], { input: ['ada'] });
  same(replayed, { outcome: 'open', steps: [{ kind: 'command', sequence: 1, command: { type: 'schedule_activity', activity_type: 'smoke.greet', arguments: ['ada'] } }], notCompared: [] }, 'offline replay');
  log('offline replay ok');

  const standIn = await startStandIn(sdk);
  try {
    // The worker: one workflow task and one activity task, then shutdown.
    standIn.workflowTasks.push({
      task_id: 'wt-1',
      workflow_id: 'smoke-1',
      run_id: 'run-smoke',
      workflow_type: 'smoke.greeter',
      workflow_task_attempt: 1,
      lease_owner: 'smoke-worker',
      arguments: root.encodeArguments(['ada']),
      history_events: [
        { sequence: 1, event_type: 'StartAccepted', payload: { outcome: 'started_new' } },
        { sequence: 2, event_type: 'WorkflowStarted', payload: {} },
      ],
      next_history_page_token: null,
    });
    standIn.activityTasks.push({
      task_id: 'at-1',
      workflow_id: 'smoke-1',
      run_id: 'run-smoke',
      workflow_type: 'smoke.greeter',
      activity_type: 'smoke.greet',
      activity_execution_id: 'ax-1',
      activity_attempt_id: 'aa-1',
      attempt_number: 1,
      lease_owner: 'smoke-worker',
      arguments: root.encodeArguments(['ada']),
    });
    const shutdown = new AbortController();
    const subject = new worker.Worker({
      endpoint: standIn.endpoint,
      token: 'smoke-token',
      taskQueue: 'smoke',
      workerId: 'smoke-worker',
      workflows: [greeter],
      activities: [worker.implementActivity(greet, async (_ctx, name) => `hello ${name}`)],
      activityShutdownGraceMs: 1_000,
    });
    const running = subject.run({ signal: shutdown.signal });
    try {
      const [completion] = await standIn.until('/worker/workflow-tasks/wt-1/complete');
      const [command] = completion.body.commands;
      check(command?.type === 'schedule_activity' && command.activity_type === 'smoke.greet', `workflow task command ${JSON.stringify(command)}`);
      same(root.fromEnvelope(command.arguments), ['ada'], 'activity arguments');
      const [activity] = await standIn.until('/worker/activity-tasks/at-1/complete');
      same(root.fromEnvelope(activity.body.result), 'hello ada', 'activity result');
    } finally {
      shutdown.abort();
      await running;
    }
    check(standIn.calls('/deregister').length === 1, 'the worker deregistered on shutdown');
    log('worker ok');

    // The client: start, then read the result.
    const operator = new client.Client({ endpoint: standIn.endpoint, token: 'smoke-token' });
    const handle = await operator.start(greeter, { workflowId: 'smoke-1', taskQueue: 'smoke', args: ['ada'] });
    check(handle.runId === 'run-smoke' && handle.startOutcome === 'started_new', 'start binds the handle to the run');
    same(root.decodeArguments(standIn.calls('/workflows')[0].body.input), ['ada'], 'start input');
    same(await handle.result({ pollIntervalMs: 5 }), { greeting: 'hello ada' }, 'workflow result');
    log('client ok');
  } finally {
    await standIn.close();
  }
  return { requests: standIn.received.length, baseline };
}

function activeResources() {
  // Touch stdio first: Node.js opens its handles lazily, on first use.
  void globalThis.process?.stdout;
  void globalThis.process?.stderr;
  const list = globalThis.process?.getActiveResourcesInfo;
  return typeof list === 'function' ? list.call(globalThis.process) : null;
}

/**
 * The resources still keeping the event loop alive that were not there
 * before `runSmoke` started (its `baseline`, which holds stdio pipes and the
 * like), after a short settle for close callbacks. Uses Node.js
 * `process.getActiveResourcesInfo()`; `null` where the runtime cannot list
 * them, and the process exiting on its own is then the check.
 */
export async function openHandles(baseline) {
  if (activeResources() === null || baseline === null) {
    return null;
  }
  let remaining = [];
  for (let attempt = 0; attempt < 20; attempt++) {
    await new Promise((done) => setImmediate(done));
    remaining = activeResources();
    for (const name of baseline) {
      const index = remaining.indexOf(name);
      if (index !== -1) {
        remaining.splice(index, 1);
      }
    }
    if (remaining.length === 0) {
      break;
    }
    await new Promise((done) => setTimeout(done, 10));
  }
  return remaining;
}
