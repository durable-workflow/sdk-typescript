# Durable Workflow TypeScript SDK

Write long-running processes as ordinary `async` functions: a crash, a restart or a wait
of several weeks doesn't lose them, because the self-hosted
[Durable Workflow Server](https://github.com/durable-workflow/server) records every step.

## Quickstart

You need Docker and Node.js 22.18 or newer.

**1. Start a local Server.** Its token is `dev-token`:

```bash
docker rm -f durable-workflow-server >/dev/null 2>&1 || true
docker run -d --pull always --name durable-workflow-server \
  -p 127.0.0.1:8080:8080 \
  -v durable-workflow-quickstart:/app/database \
  -e DW_AUTH_TOKEN=dev-token \
  -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false \
  durableworkflow/server:3 &&
until curl -sf http://localhost:8080/api/ready >/dev/null; do sleep 1; done &&
echo "The Server is ready."
```

**2. Create a project:**

```bash
mkdir durable-workflow-typescript-quickstart
cd durable-workflow-typescript-quickstart
npm init -y
npm pkg set type=module
npm install @durable-workflow/sdk
```

**3. Save a workflow, its worker and a client** as `main.ts`:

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

**4. Run it:**

```bash
node main.ts
```

Between lines that the worker prints about itself, you see:

```text
workflow_id=quickstart-typescript-greeter-…
status=completed
result={"greeting":"Hello, TypeScript!","language":"typescript"}
```

Every step of the run is at
[http://localhost:8080/waterline/](http://localhost:8080/waterline/). Sign in with
`dev-token`. To remove the Server and its data:

```bash
docker rm -f durable-workflow-server
docker volume rm durable-workflow-quickstart
```

## Next

- [**TypeScript guide**](https://durable-workflow.com/docs/polyglot/typescript/): signals,
  updates, timers, retries, child workflows, cancellation, tests, and what to do
  [if something doesn't work](https://durable-workflow.com/docs/polyglot/typescript/#troubleshooting)
- [**A worker and a client in files of their own**](https://typescript.durable-workflow.com/),
  as an application has them
- [**Sample app**](https://github.com/durable-workflow/sample-app/tree/main/apps/typescript-fastify)
  with Fastify
- [**API reference**](https://typescript.durable-workflow.com/api/)
- [**Changelog**](https://github.com/durable-workflow/sdk-typescript/blob/main/CHANGELOG.md)
  and [**contributing**](https://github.com/durable-workflow/sdk-typescript/blob/main/CONTRIBUTING.md)

The package has no dependencies. It runs on Node.js, Bun and Deno, and its client also in
browsers and on Edge runtimes. A workflow can call activities and child workflows that
are written with the [Go](https://go.durable-workflow.com/), [PHP](https://php.durable-workflow.com/),
[Python](https://python.durable-workflow.com/), [Rust](https://rust.durable-workflow.com/)
and TypeScript SDKs. MIT license.
