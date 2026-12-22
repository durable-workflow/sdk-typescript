# Durable Workflow TypeScript SDK

`@durable-workflow/sdk` is the TypeScript client and worker SDK for the
Durable Workflow Server. It is plain ESM with no runtime dependencies, no
sandbox, no native addon and no decorators:

- workflows are replayed `async` functions;
- workflows, activities, signals, queries and updates have explicit wire names;
- the Avro codec has no dependencies and enforces decode limits;
- releases go to npm only through trusted publishing.

The documentation site, <https://typescript.durable-workflow.com/>, has
install and quickstart guidance and the API reference for each entry point.
[docs/design/authoring-model.md](docs/design/authoring-model.md) covers the
ordering rules, the combinators, refusals and lifetime guarantees.
[docs/design/worker.md](docs/design/worker.md) covers the worker protocol,
the codec boundary and shutdown, [docs/design/client.md](docs/design/client.md)
the control-plane client, and [docs/design/packaging.md](docs/design/packaging.md)
the build, the exports and the runtimes CI checks the package on.

## Installing

```bash
npm install @durable-workflow/sdk
```

The package is ES modules with TypeScript declarations. Import from `import`
statements, or `require()` it from CommonJS on Node.js 22.12 and later.
Each part of the SDK has its own entry point:

| Import | For |
| --- | --- |
| `@durable-workflow/sdk/workflow` | Defining workflows, activities, signals, queries and updates |
| `@durable-workflow/sdk/worker` | Running a worker and implementing activities |
| `@durable-workflow/sdk/client` | Starting workflows and sending them signals, queries and updates |
| `@durable-workflow/sdk/testing` | Testing a workflow without a Server, and replaying recorded histories |
| `@durable-workflow/sdk` | The workflow, worker and client entries in one, plus the payload codec |

The SDK uses only Web APIs (`fetch`, `AbortSignal`, `TextDecoder`), so it
runs on Node.js 22.18+, Bun and Deno, and the client and workflow entries
bundle for browsers and Edge runtimes with no Node.js built-ins. TypeScript
projects need `moduleResolution` `nodenext`, `node16` or `bundler`; the
[quickstart](#quickstart) has a `tsconfig.json` that works.

## Quickstart

These are the steps of the
[Quickstart](https://durable-workflow.com/docs/quickstart/) on the documentation
site. You need Docker and Node.js 22.18 or newer.

**1. Start a local Server.** It listens on `localhost:8080`, and its token is
`dev-token`. The two `WATERLINE` settings turn on its web page and let you sign in
without HTTPS:

```bash
docker rm -f durable-workflow-server >/dev/null 2>&1 || true
docker run -d --pull always --name durable-workflow-server \
  -p 127.0.0.1:8080:8080 \
  -v durable-workflow-quickstart:/app/database \
  -e DW_AUTH_TOKEN=dev-token \
  -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false \
  durableworkflow/server:3

until curl -sf http://localhost:8080/api/ready >/dev/null; do sleep 1; done
echo "The Server is ready."
```

If it isn't ready after a minute, `docker logs durable-workflow-server` says why.

**2. Create a project.** `type=module` makes Node.js read your files as ES modules:

```bash
mkdir durable-workflow-typescript-quickstart
cd durable-workflow-typescript-quickstart
npm init -y
npm pkg set type=module
npm install @durable-workflow/sdk
```

**3. Run a worker and a client.** Save this as `main.ts`:

```ts
import { Client } from '@durable-workflow/sdk/client';
import { implementActivity, Worker } from '@durable-workflow/sdk/worker';
import { defineActivity, defineWorkflow } from '@durable-workflow/sdk/workflow';

type Greeting = { greeting: string; language: string };

const greet = defineActivity<[name: string], Greeting>('quickstart.greet');
const greeter = defineWorkflow('quickstart.greeter', async (ctx, name: string) => ctx.activity(greet, name));

const endpoint = 'http://localhost:8080';
const token = 'dev-token';
const taskQueue = 'quickstart-typescript';

const worker = new Worker({
  endpoint,
  token,
  taskQueue,
  workflows: [greeter],
  activities: [
    implementActivity(greet, (_ctx, name) => ({ greeting: `Hello, ${name}!`, language: 'typescript' })),
  ],
});
const stopWorker = new AbortController();
const running = worker.run({ signal: stopWorker.signal });

try {
  const client = new Client({ endpoint, token });
  const handle = await client.start(greeter, {
    workflowId: `quickstart-typescript-greeter-${crypto.randomUUID().slice(0, 8)}`,
    taskQueue,
    args: ['TypeScript'],
  });

  const result = await handle.result({ timeoutMs: 30_000 });
  const execution = await handle.describe();

  console.log(`workflow_id=${execution.workflowId}`);
  console.log(`status=${execution.status}`);
  console.log(`result=${JSON.stringify(result)}`);
} finally {
  stopWorker.abort();
  await running;
}
```

Node.js runs the TypeScript file directly:

```bash
node main.ts
```

It prints `status=completed` and `"greeting":"Hello, TypeScript!"`. To see the run
and each of its steps, open
[http://localhost:8080/waterline/](http://localhost:8080/waterline/) and sign in
with `dev-token`.

### A worker and a client of their own

An application usually runs them as separate processes. In the same project,
`workflows.ts` defines a workflow and names the activity it calls:

```ts
import { defineActivity, defineWorkflow } from '@durable-workflow/sdk/workflow';

// Wire names are explicit strings, shared with workers in any language.
export const charge = defineActivity<[orderId: string, amount: number], string>('orders.charge', {
  startToCloseTimeout: 30, // seconds one attempt may take
  retryPolicy: { maxAttempts: 5, backoffSeconds: [1, 5, 30] }, // without it, there is one attempt
});

export const fulfil = defineWorkflow('orders.fulfil', async (ctx, orderId: string, amount: number) => {
  const receipt = await ctx.activity(charge, orderId, amount);
  await ctx.sleep(5); // a durable timer, in whole seconds
  return { orderId, receipt };
});
```

`worker.ts` runs both:

```ts
import { implementActivity, Worker } from '@durable-workflow/sdk/worker';
import { charge, fulfil } from './workflows.ts';

const worker = new Worker({
  endpoint: 'http://localhost:8080',
  token: process.env.DW_WORKER_TOKEN,
  taskQueue: 'orders',
  workflows: [fulfil],
  activities: [
    implementActivity(charge, async (ctx, orderId, amount) => {
      await ctx.heartbeat({ message: 'charging' });
      ctx.signal.throwIfAborted();
      return `receipt-${orderId}-${amount}`;
    }),
  ],
});

const shutdown = new AbortController();
process.once('SIGINT', () => shutdown.abort()); // Ctrl+C
process.once('SIGTERM', () => shutdown.abort());
await worker.run({ signal: shutdown.signal });
```

`client.ts` starts the workflow and waits for its result:

```ts
import { Client } from '@durable-workflow/sdk/client';
import { fulfil } from './workflows.ts';

const client = new Client({ endpoint: 'http://localhost:8080', token: process.env.DW_OPERATOR_TOKEN });
const orderId = `order-${crypto.randomUUID().slice(0, 8)}`;

const handle = await client.start(fulfil, {
  workflowId: orderId, // each workflow ID can be used once
  taskQueue: 'orders', // the worker's task queue
  args: [orderId, 1999],
});
const { receipt } = await handle.result();
console.log(receipt); // receipt-order-…-1999
```

Run the worker in one terminal and the client in another:

```bash
DW_WORKER_TOKEN=dev-token node worker.ts
DW_OPERATOR_TOKEN=dev-token node client.ts
```

The client prints the receipt after about five seconds. Stop the worker with
Ctrl+C. It finishes the activities it is running first.

The SDK doesn't read environment variables itself: the two names above are this
example's. A Server can have separate tokens for workers and operators; the local
one uses the same token for both.

For type checks, install TypeScript and the types of Node.js:

```bash
npm install --save-dev typescript @types/node
```

Save this as `tsconfig.json`:

```json
{
  "compilerOptions": {
    "module": "nodenext",
    "target": "es2023",
    "types": ["node"],
    "strict": true,
    "noEmit": true,
    "allowImportingTsExtensions": true,
    "erasableSyntaxOnly": true
  }
}
```

This prints nothing when the types are right:

```bash
npx tsc
```

If your project has a build that writes JavaScript, replace `noEmit` with `outDir`
and `allowImportingTsExtensions` with `"rewriteRelativeImportExtensions": true`.

To remove the Server and its data:

```bash
docker rm -f durable-workflow-server
docker volume rm durable-workflow-quickstart
```

### If something doesn't work

| What you see | What to do |
| --- | --- |
| `Cannot use import statement outside a module` | Run `npm pkg set type=module`. |
| `HTTP 401 (unauthorized)` | Set the token the Server was started with. |
| `no answer from http://...` | The Server isn't running at that address, the `endpoint`. |
| `HTTP 409 (instance_already_started)` | Start each workflow with a new `workflowId`. |
| `workflow "..." waits: no worker ...` | The names in the message don't match: the `taskQueue`, or the workflow's or activity's name. |
| The client waits, and the worker prints `workflow task failed` | Fix what the message names and restart the worker. The run goes on by itself. |
| `workflow task failed` with `NondeterminismError` | You changed the code of a workflow that has open runs. Keep the old steps for them with [`ctx.patched()`](https://durable-workflow.com/docs/features/versioning/), restart the worker, and call `handle.repair()` or run `dw workflow:repair <workflow id>`. |
| The worker prints `activity attempt failed` | `next` in the message says whether another attempt follows. The activity's `retryPolicy` sets how many it has. |

## Running a worker

The worker speaks worker protocol 1.20 over the global `fetch`, encodes and
decodes every payload with the Avro codec at the wire boundary, and on
shutdown drains running work before it deregisters. Throw
`ApplicationFailure` from an activity or workflow to report a portable
failure type, a non-retryable flag and details. A `FailureCause` as its `cause`
tells the workflow why, in `causes` of the `ActivityFailure` it catches; the
Server takes causes with `DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`.

The worker prints what happens to it on standard error: its registration, failed
workflow tasks, failed activity attempts and requests it repeats. Pass your own
`logger` to send that elsewhere, or `logger: {}` to print nothing.

**Give each activity a `retryPolicy`.** Without one it has a single attempt, so if
the worker's process dies during the activity, the activity fails.

When its signal aborts, the worker takes no new work and gives running activities
25 seconds to finish. Then their `ctx.signal` aborts. An activity that stops for
it fails, and runs again if its retry policy allows another attempt; without one,
the workflow sees the failure, and a saga compensates. `activityShutdownGraceMs`
changes the time. Keep it a few seconds below the time after which your platform
kills the process, 30 seconds in Kubernetes by default
(`terminationGracePeriodSeconds`).

If the Server refuses the token when the worker starts, `run()` rejects at once.
A running worker keeps trying, and stops when the Server has refused one kind of
request for `refusedTokenTimeout` seconds (300 by default).

The worker keeps up to `stickyCacheSize` runs in memory between tasks (100
by default), and the Server then sends it only the new events. Another
worker, or the same one after a restart, replays the whole history to the
same result. `stickyCacheSize: 0` turns this off.

**Wait for every promise your code creates, or add a `catch`.** By default
Node.js ends the process when a promise rejects and nothing handles it. The
worker prevents that for the code it runs. It logs the error with its stack, and
only the task it came from fails:

- **Workflow code:** the workflow task fails. The Server offers it again with a
  growing delay, so the run goes on once a fixed version of the code is
  deployed.
- **Activity code:** if its function is still running, the attempt fails, and
  the activity's retry policy decides what follows. The activity may therefore
  run again, as it did when the process ended. A rejection that comes after the
  function has settled goes to Node.js.

```ts
void notify(order);                                       // a rejection fails the task or attempt
await notify(order);                                      // a rejection fails the workflow or activity
notify(order).catch((error) => log.warn('notify', error)); // a rejection is logged
```

This also happens if you wait for something else first. Here nothing handles
`p` during the sleep:

```ts
const p = work(ctx);     // an async function that throws
await ctx.sleep(1);
await p;                 // too late
```

Start the function after the sleep, or give the promise a `catch` at once. A
promise that a `ctx` method returns, such as `ctx.activity()`, needs neither.

Rejections in the rest of your process go to Node.js as before. If your
application listens for `unhandledRejection`, Node.js calls that listener for
all of them, the worker's too. `unhandledRejections: 'process'` turns the
worker's handling off. So does the Node.js option `--unhandled-rejections`. An
error thrown in a `setTimeout` or event callback isn't a rejection, and still
ends the process.

This costs a little CPU time, most of it on Node.js 22. Measured there for each
workflow task, as medians:

- **Without a network or activities, on a short history:** 0.89 ms instead of
  0.75 ms. On Node.js 24 and 26 the difference is about 0.03 ms.
- **With a real Server and three activities per workflow:** 8.3 ms instead of
  7.8 ms, but single measurements scatter by more than that.

`unhandledRejections: 'process'` removes this cost too.

## Worker sessions

A worker session keeps a series of activities on one worker, for steps that
share a downloaded file or a model in GPU memory. Name the session on each
activity, and opt the workers in with `workerSessions`:

```ts
const download = defineActivity<[url: string], string>('documents.download');
const convert = defineActivity<[path: string], string>('documents.convert');

const convertDocument = defineWorkflow('documents.convert-document', async (ctx, jobId: string, url: string) => {
  const session = {
    scheduleToStartTimeout: 300,
    workerSession: { id: `documents:${jobId}`, requirements: ['fs:documents'] },
  };
  const path = await ctx.activity(withActivityOptions(download, session), url);
  return ctx.activity(withActivityOptions(convert, session), path);
});

const worker = new Worker({
  endpoint: 'http://localhost:8080',
  taskQueue: 'documents',
  workflows: [convertDocument],
  activities: [downloadFile, convertFile], // from implementActivity
  workerSessions: { capabilities: ['fs:documents'], maxConcurrentSessions: 4 },
});
```

The workers that run the workflow opt in too. The worker renews its sessions
and closes them at shutdown; an activity can end its session early with
`ctx.closeWorkerSession()`. If the worker is lost, another one takes the
session over once the lease (`leaseSeconds`) lapses, and has to rebuild what
the lost worker held; `noReacquire: true` refuses that. A closed session id
can't be used again. `client.workerSessions()` lists the namespace's sessions.

## Starting and calling workflows

```ts
import { Client } from '@durable-workflow/sdk/client';

const client = new Client({ endpoint: 'http://localhost:8080', token: process.env.DW_OPERATOR_TOKEN });
const handle = await client.start(fulfil, { workflowId: 'order-42', taskQueue: 'orders', args: ['order-42', 1999] });
console.log(await handle.result()); // { orderId: 'order-42', receipt: 'receipt-order-42-1999' }
```

`result()` waits until the run closes. With `timeoutMs` it throws a
`ResultTimeoutError` after that time, and the run goes on. When no worker can take
the run's next task, the client says so after 5 and after 30 seconds, for example
`no worker on the task queue "orders" runs the workflow type "orders.fulfill" yet; its workers run "orders.fulfil"`.
It prints that on standard error, or to the client's `logger`.
A Server that is away for a while doesn't end the wait: the client warns and asks again
until `timeoutMs` is over, or without one for 5 minutes.

A workflow runs activities at the same time with `ctx.all`. `Promise.all` isn't
allowed for them, and the worker's error says so:

```ts
const [stock, rate] = await ctx.all([ctx.activity(reserve, orderId), ctx.activity(quote, orderId)]);
```

A `WorkflowHandle` also sends signals, queries and updates, describes,
cancels, terminates, repairs and redrives the run, and reads its history.
[docs/design/client.md](docs/design/client.md) lists the routes and errors.

The client lists the namespace's runs with a visibility query over run
fields and registered search attributes, one page per request or every page
through an async iterator:

```ts
const page = await client.listWorkflows({ query: 'WorkflowType = "orders.fulfil" AND OrderStage = "packed"', pageSize: 50 });
console.log(page.workflows.map((run) => run.workflowId), page.nextPageToken);

for await (const run of client.workflows({ status: 'running', workflowType: 'orders.fulfil' })) {
  console.log(run.workflowId, run.runId, run.status);
}
```

The client also administers namespaces, with an administrator's token:

```ts
await client.createNamespace('billing', { description: 'Invoices', retentionDays: 14, maxWorkflowRunTimeoutSeconds: 86_400 });
await client.updateNamespace('billing', { retentionDays: 30 }); // the other settings stay
console.log((await client.listNamespaces()).map((namespace) => namespace.name));
```

`describeNamespace`, `setNamespaceExternalStorage` and `deleteNamespace`
complete the set. Deleting a namespace deletes every workflow in it, open
ones included, without asking for confirmation.

## Signals, queries and updates

A workflow declares the messages it accepts, and sets a handler or waits for
them:

```ts
import { defineQuery, defineSignal, defineUpdate, defineWorkflow } from '@durable-workflow/sdk/workflow';

const approve = defineSignal<[string]>('orders.approve');
const status = defineQuery<[], string>('orders.status');
const addItem = defineUpdate<[string], number>('orders.add-item');

const collect = defineWorkflow(
  'orders.collect',
  async (ctx, orderId: string) => {
    const items: string[] = [];
    ctx.setQueryHandler(status, () => `${items.length} items`);
    ctx.setUpdateHandler(addItem, (sku) => items.push(sku));
    const [approver] = await ctx.waitForSignal(approve);
    return { orderId, items, approver };
  },
  { signals: [approve], queries: [status], updates: [addItem] },
);

const handle = await client.start(collect, { workflowId: 'order-43', taskQueue: 'orders', args: ['order-43'] });
await handle.update(addItem, ['sku-1']); // 1
await handle.query(status); // '1 items'
await handle.signal(approve, 'carol');
```

An activity retry can resume from the last heartbeat details an earlier
attempt recorded, when the Server advertises `activity_heartbeat_resume`:

```ts
implementActivity(importRows, async (ctx, file) => {
  const checkpoint = ctx.lastHeartbeatCheckpoint();
  let row = checkpoint === null ? 0 : Number((checkpoint.details() as { row: number }).row);
  for (; row < 1000; row++) {
    await importRow(file, row);
    await ctx.heartbeat({ details: { row: row + 1 } });
  }
});
```

Every signal carries a request key, random unless you pass one. To retry a
signal safely after an uncertain outcome, send it with your own key: the
Server admits it once and returns the original receipt (`retained: true`).

```ts
await handle.signalWithOptions(approve, ['carol'], { requestId: 'approve-order-43' });
```

A workflow can read an ordered message stream instead of signals. The Server
numbers each message, drops a repeated message id, and carries unconsumed
messages across continue-as-new:

```ts
const addLine = defineActivity<[string], void>('orders.add-line');

const lines = defineWorkflow('orders.lines', async (ctx) => {
  const stream = ctx.messageStream('lines');
  for (;;) {
    for (const message of await stream.receive(10)) {
      const sku = message.args[0] as string | null;
      if (sku === null) {
        return 'closed';
      }
      await ctx.activity(addLine, sku);
    }
  }
});

const lineHandle = await client.start(lines, { workflowId: 'order-44', taskQueue: 'orders' });
await lineHandle.appendMessage('lines', 'order-44:line-1', 'sku-1'); // position 1
await lineHandle.appendMessage('lines', 'order-44:line-1', 'sku-1'); // duplicate: position 1 again
await lineHandle.appendMessage('lines', 'order-44:close', null);
```

### Show a workflow's output while it runs

A workflow can write progress, log lines or a model's tokens to an output stream.
Clients read it while the workflow runs, and for an hour after the stream ended:

```ts
const importRows = defineActivity<[batch: number], number>('orders.import');

export const importOrders = defineWorkflow('orders.import-all', async (ctx, batches: number) => {
  for (let batch = 1; batch <= batches; batch++) {
    const rows = await ctx.activity(importRows, batch);
    ctx.appendWorkflowStream('progress', [{ payload: { batch, rows } }]);
  }
  ctx.closeWorkflowStream('progress');
});
```

```ts
const running = await client.start(importOrders, { workflowId: 'import-1', taskQueue: 'orders', args: [3] });
for await (const item of running.workflowStream('progress').items()) {
  console.log(item.offset, item.payload); // 0 { batch: 1, rows: … }
}
```

The loop waits for the stream to begin and for new items, and returns after the last one
when the stream was closed or the workflow completed. If the output is incomplete, it
throws instead: a `WorkflowStreamFailedError` with the `reason` when the workflow ended the
stream with `ctx.failWorkflowStream(name, reason)`, or the error of `result()` when the
workflow failed or was cancelled with the stream open. When a workflow continues as new
with the stream open, the items of the next run follow.

- **Going on after a restart:** store `item.runId` and `item.offset` together with the
  item's effect, and read on with
  `client.handle(id, runId).workflowStream('progress').items({ from: offset + 1 })`.
- **Limits:** a stream holds 10,000 items that nobody has read. After that, the workflow
  stops at its next append until a client has read the stream to its end. So don't write
  a stream that nobody reads, and set a lower limit with `maxPendingItems`.
- **Other ways:** `read()` returns one page, and `append()` writes up to 500 items from
  outside the workflow. Give those an `idempotencyKey`, so that a retry doesn't write
  them twice.

### Call another namespace

A namespace can publish operations in its service catalog: each one starts, signals,
updates or queries a workflow there, or runs an activity. A workflow in any namespace
calls it by name and gets the result:

```ts
import { defineServiceOperation, ServiceOperationFailure } from '@durable-workflow/sdk';

// The endpoint, service and operation, and the namespace that publishes them.
const createInvoice = defineServiceOperation<[{ amount: number }], { id: string }>('billing', 'invoices', 'create', { namespace: 'finance' });

export const checkout = defineWorkflow('orders.checkout', async (ctx, amount: number) => {
  try {
    const invoice = await ctx.serviceOperation(createInvoice, { args: [{ amount }] });
    return invoice.id;
  } catch (error) {
    if (error instanceof ServiceOperationFailure && error.failureType === 'NoCredit') {
      return null;
    }
    throw error;
  }
});
```

`ctx.startServiceOperation()` returns the call's id as soon as the other namespace has
admitted the call, and doesn't wait for the result. Both take a `namespace` that replaces
the one of the definition. See
[Cross-namespace service calls](https://durable-workflow.com/docs/polyglot/service-operations/)
for publishing an operation, its deadline and its access rules.

### What else workflow code can do

Workflow code can also:

- wait for state with `ctx.condition(key, predicate, { timeout })`, woken
  by signal handlers and updates;
- start child workflows with `ctx.child(workflow, { args })`, alone or as
  `ctx.all` members, and have the Server retry a failed child run with
  `retryPolicy: { maxAttempts, backoffSeconds, nonRetryableErrorTypes }`
  (needs the Server's `child_workflow_retry_policy` capability);
- undo completed steps when a later one fails with `ctx.saga()`: register a
  compensation after each step, and `saga.run(forward)` runs them in
  reverse order, under a cancellation shield, stopping at the first that
  fails with a `SagaCompensationFailed` that keeps both failures;
- record a non-deterministic value once with `ctx.sideEffect(fn)`;
- read the time with `ctx.now()`, which every replay repeats: when the run
  started, and then when the latest activity, timer, child or timeout ended that
  the workflow waited for. A signal doesn't move it;
- branch on code changes with `ctx.patched(changeId)` or
  `ctx.getVersion(changeId, min, max)`, and keep a patch's change point
  with `ctx.deprecatePatch(changeId)` after its old branch is deleted
  (see [Staged patches](#staged-patches) to roll one out by hand);
- start a fresh run with `ctx.continueAsNew(args)`, on the task queue's
  promoted build with `{ targetBuild: 'promoted' }`;
- read the Server's history budget with `ctx.historyBudget()`, recorded
  once so replay decides the same way, and continue as new when
  `continueAsNewRecommended` is set;
- read the schedule fire that started the run with `ctx.scheduleOrigin()`;
- receive the messages clients append with `handle.appendMessage(stream,
  messageId, ...args)` through `ctx.messageStream(stream).receive(maxItems)`,
  once each and in the order the Server numbered them;
- clean up before a timeout: a run started with `timeoutCleanupSeconds`
  (and `executionTimeoutSeconds` or `runTimeoutSeconds`) receives a
  `CancelledError` with `cancellationCause: 'timeout'` at its work deadline,
  and may run compensations before the run closes as timed out;
- signal another workflow with
  `ctx.signalExternalWorkflow(workflowId, signal, ...args)`, which resolves
  with the recorded outcome (`delivered`, `target_not_found`,
  `target_closed` or `rejected`) and is never sent again on replay;
- read its own `ctx.workflowId` and `ctx.runId`, which are the same on every
  replay (a run that continued as new keeps the workflow id and has its own
  run id);
- log through `ctx.logger`, which writes to the worker's `logger` with the
  run's identity and drops records while the run replays history, so each
  line appears once rather than on every workflow task.

### Clean up after a cancellation

`handle.requestCancellation()` rejects the call the workflow waits on with a
`CancelledError`, and the workflow can clean up before the run closes. If that
call is in a `ctx.cancellationScope()`, two cancellations arrive: first the
scope's, then the run's own at the next step outside the scope. A plain cleanup
call after the scope is interrupted by the second one before it starts. Hold it
back with `ctx.cancellationShield()`:

```ts
try {
  await ctx.cancellationScope((scope) => scope.activity(ship, orderId));
} catch (error) {
  if (error instanceof CancelledError) {
    await ctx.cancellationShield(async () => {
      await ctx.activity(releaseStock, orderId);
      await ctx.activity(notifyCustomer, orderId);
    });
  }
  throw error;
}
```

The shield is safe everywhere: use it for every cleanup, with or without a
scope. It also covers a scope that you open inside it. In a scope that is
already cancelled, its calls run outside that scope. A `ctx.saga()`
compensates under one, so it needs none of its own. The Server still ends the
cleanup at its deadline.

[docs/design/authoring-model.md](docs/design/authoring-model.md) lists each
call's protocol form and the shapes the SDK refuses.

## Testing workflows

`WorkflowTestEnvironment` runs a workflow in your test, without a Server or a
worker. Waits take no time: the environment's clock skips to the next timer.

```ts
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WorkflowTestEnvironment } from '@durable-workflow/sdk/testing';
import { charge, fulfil } from './workflows.ts';

test('an order is charged', async () => {
  const env = new WorkflowTestEnvironment();
  env.mockActivity(charge, (_ctx, orderId) => `receipt-${orderId}`);

  const handle = await env.start(fulfil, { args: ['order-7', 1999] });
  assert.deepEqual(await handle.result(), { orderId: 'order-7', receipt: 'receipt-order-7' });
});
```

- **Activities** run with `mockActivity()`, or pass the real ones in `activities`.
  Retries and timeouts follow the activity's options. `{ takesSeconds: 40 }` lets a
  mock take 40 seconds on the environment's clock, for example to test a timeout.
  A function that hangs until its `ctx.signal` aborts really takes its timeout, unless
  the test moves the clock past it with `env.sleep()`.
- **Child workflows** run too when you list them in `workflows`, and
  `env.handle(id)` reaches one. `mockChildWorkflow()` and `mockServiceOperation()`
  put a function in their place.
- **The handle** has `signal()`, `query()`, `update()`, `requestCancellation()`,
  `cancel()`, `terminate()` and `history()`. `env.sleep(3600)` moves the clock on by
  an hour, so that you can look at a run in between.
- **Mistakes fail the test:** code that isn't deterministic, a workflow that waits
  for `setTimeout`, or a run that waits for a signal nobody sends.

This package's own tests run 36 workflows both here and on a real Server, and compare
their results and histories. The environment has no worker sessions, message streams,
workflow streams or staged patches, and doesn't apply heartbeat timeouts. Test those
against a Server.

`replay()` from the same entry point checks new workflow code against the recorded
history of a run:

```ts
const replayed = await replay(fulfil, await client.handle('order-7').history());
assert.notEqual(replayed.outcome, 'nondeterminism');
```

## Staged patches

`ctx.patched(changeId)` normally takes the new branch in every run that
starts on new code. A staged patch waits for an operator instead. List its
change id in the worker's `supportedPatchIds`:

```ts
const checkout = defineWorkflow('orders.checkout', async (ctx, orderId: string) => {
  const cents = (await ctx.patched('tax-v2')) ? await ctx.activity(taxV2, orderId) : await ctx.activity(taxV1, orderId);
  return ctx.activity(charge, orderId, cents);
});

const worker = new Worker({
  endpoint: 'http://localhost:8080',
  taskQueue: 'orders',
  workflows: [checkout],
  supportedPatchIds: ['tax-v2'],
});
```

1. Stage the id on the task queue: `POST
   /api/task-queues/orders/staged-workflow-patches` with
   `{ "change_id": "tax-v2" }`.
2. Deploy the workers. Runs take the old branch until every live workflow
   worker on the queue declares the id.
3. Activate it: `POST
   /api/task-queues/orders/staged-workflow-patches/activate` with the same
   body. Runs that reach the call from then on take the new branch.

A run keeps its first decision. The Server offers a run with a recorded
staged patch only to workers that declare its id. `supportedPatchIds: []`
opts a worker in before it has a patch to stage. The Server needs
`DW_WORKFLOW_TURN_ENROLLMENT=true`; without it these patches stay on the old
branch. A change id is either staged or versioned with `ctx.getVersion`, not
both.

To replay an exported history, pass the ids, and the turns that
`GET /api/workflows/{id}/runs/{runId}/history/export?schema_version=3` lists
as `workflow_task_turns`:

```ts
await replay(checkout, history, { stagedPatchIds: ['tax-v2'], turns });
```

## Redrive and repair

A failed run can be continued in a new run that reuses its completed
activities, timers, side effects and version markers and runs the failed
activity again. The Server redrives a run only when the workers on its task
queue still register the definition the run started with, so give the
workflow a revision, and change it when the workflow's code changes in a
way that would replay its histories differently:

```ts
const fulfil = defineWorkflow(
  'orders.fulfil',
  async (ctx, orderId: string, amount: number) => {
    const receipt = await ctx.activity(charge, orderId, amount);
    await ctx.sleep(60);
    return { orderId, receipt };
  },
  { revision: 'orders-2' },
);

// The charge failed and the run failed with it. After fixing the cause:
const failed = client.handle('order-42', failedRunId);
const { handle, resumeStepSequence } = await failed.redrive();
console.log(resumeStepSequence, await handle.result()); // 1, and the receipt
```

The worker registers the revision as the fingerprint `revision:v1:orders-2`,
the same one a Go worker registers for that revision. A workflow without a
revision cannot be redriven, and neither can a run that failed in workflow
code rather than on an activity failure it let escape; the refusal is a
`ServerError` with the Server's reason.

`handle.repair()` asks the Server to redispatch the task an open run is
waiting on when it is missing, overdue, held by an expired lease or blocked
after a worker reported nondeterminism. The receipt's `outcome` is
`repair_dispatched` or `repair_not_needed`.

## Payload codec

Every v2 payload is a base64 Avro single-object frame of the fixed
`durable_workflow.protocol.Value` schema. The codec follows the
[polyglot codec round-trip contract](https://github.com/durable-workflow/workflow/blob/main/docs/architecture/polyglot-codec-roundtrip.md)
and has no dependencies:

```ts
import { avroDouble, decodePayload, encodePayload } from '@durable-workflow/sdk';

const blob = encodePayload({ id: 42, ratio: avroDouble(7), tags: ['a'] });
decodePayload(blob); // { id: 42, ratio: 7, tags: ['a'] }
decodePayload(blob, { longs: 'bigint' }); // { id: 42n, ratio: 7, tags: ['a'] }
```

- A safe-integer `number` (not `-0`) or a signed 64-bit `bigint` is a
  `LongValue`; other finite numbers, and `avroDouble(n)`, are a `DoubleValue`.
- A `LongValue` decodes to a `number`. One outside ±(2^53−1) is refused with
  `unsafe_integer` unless you decode with `{ longs: 'bigint' }`, which makes
  every `LongValue` a `bigint`.
- Class instances (`Date` included), functions, symbols, nested `undefined`,
  accessors, cycles, sparse arrays, `NaN`, `±Infinity` and lone surrogates are
  refused with a `CodecError` whose `code` names the reason. The encoder never
  calls `toJSON`, `valueOf` or a getter.
- Decoding is bounded: 1,048,576 values and 1,024 levels by default
  (`maxValues`, `maxDepth`), with an explicit stack instead of recursion.
  `readBodyWithLimit` stops reading a response body past 32 MiB (`maxBytes`).
- `avroJsonToPayload`, `payloadToAvroJson` and `decodeAvroJson` convert the
  Server's Avro JSON form within its bounds of 64 levels and 16,384 values.

## Development

Sources are `.ts` files with erasable syntax only, so Node.js 22.18+ runs
them directly for the tests. The published package is the `tsc` build of
those sources. Releases are published only by the `release.yml` workflow from a
`v*` tag, through npm trusted publishing; there is no npm token. A tag is
published only if the tagged commit carries a passing release comparison for
the exact tarball, recorded by the `Release candidate` workflow before
tagging; [docs/design/packaging.md](docs/design/packaging.md#releasing) lists
the steps.

```bash
npm ci --ignore-scripts
npm test                  # node --test under type stripping
npm run typecheck         # tsc --noEmit with erasableSyntaxOnly
npm run fixtures:verify   # vendored contract fixtures match their pins
npm run build             # tsc: dist/*.js, .d.ts and declaration maps
npm run check:edge        # no Edge entry of dist/ reaches a node: module
npm run docs              # TypeDoc API reference and landing page into site/build
npm run docs:check        # shared header and footer, links and snippets on every page
```

The site's sources are in `site/`: the landing page, the shared header and
footer, and the quickstart files in `site/snippets/`, which `npm run
typecheck` checks against the SDK. TypeDoc fails on any warning, so every
public export needs a doc comment and every `{@link}` must resolve. The
`TypeScript SDK Pages` workflow deploys the site on each push to `main`.

`test/consumers/pack.sh` packs the package, and each fixture under
`test/consumers/` installs the tarball and runs it the way one kind of
consumer would; [docs/design/packaging.md](docs/design/packaging.md) lists
them.

`npm run test:integration` runs the end-to-end suite against a real Native
Server. Start one with SQLite and point the suite at it:

```bash
docker run -d --rm --name dw-server -p 127.0.0.1:8080:8080 \
  -e DW_AUTH_DRIVER=token -e DW_AUTH_TOKEN=dev-token \
  ghcr.io/durable-workflow/server:3.73.0
DW_SERVER_URL=http://127.0.0.1:8080 DW_SERVER_TOKEN=dev-token npm run test:integration
```

`fixtures/manifest.json` pins each shared contract fixture to a commit of the
repository that owns it. `node scripts/refresh-fixtures.ts --pin
durable-workflow/.github=<commit>` moves a repository's fixtures to a new
commit. Fixtures are never edited by hand.
[docs/design/conformance.md](docs/design/conformance.md) lists each shared
conformance suite and how this SDK runs it.

## License

MIT. See [LICENSE](LICENSE).
