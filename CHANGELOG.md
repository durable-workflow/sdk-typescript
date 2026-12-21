# Changelog

## Unreleased

- **Digest fallback reads the answer capabilities:** when a worker answer
  names a capabilities digest the transport cannot resolve, it now puts
  `worker_protocol.answer_capabilities` from `GET /api/cluster/info` in its
  place, the object a digest names (Native 3.72.0 and later). It falls back
  to `worker_protocol.server_capabilities`, the full set, only on a Server
  that does not publish `answer_capabilities`. When
  `answer_capabilities_digest` equals the digest that could not be resolved,
  the transport holds that pair, so the next request sends that digest
  instead of `none`.
- **Child retries:** `ctx.child(workflow, { retryPolicy })` sends
  `retry_policy` on `start_child_workflow` (`maxAttempts`,
  `backoffSeconds`, `nonRetryableErrorTypes`, checked as an activity's
  retry policy is), and the Server starts a new child run after each
  retryable failure. The child's promise settles once, with the last run's
  result or failure. A new child with a policy needs the Server's top-level
  `child_workflow_retry_policy` capability, which the worker now reads from
  `GET /api/cluster/info` before it registers, and is refused before
  anything is sent without it. Histories with child retries replay on any
  worker.
- **Sagas:** `ctx.saga()` returns a `Saga`, with the contract of the Go,
  PHP, Python and Rust saga helpers. `addCompensation(activity, ...args)` or
  `addCompensation(name, fn)` registers a compensation; `run(forward)` or
  `compensate(failure)` runs them in reverse registration order, one at a
  time, and stops at the first that fails with a `SagaCompensationFailed`
  holding the initiating failure, the compensation's failure, its name,
  activity type and registration order. Compensations run in the root
  scope with the run's cancellation held back, so a cancelled run or scope
  still compensates.
- **Heartbeat resume:** a worker that runs activities declares
  `activity_heartbeat_resume` when the Server advertises it, and
  `ctx.lastHeartbeatCheckpoint()` returns the last heartbeat details an
  earlier attempt recorded (`details()`, `acknowledgedAt`,
  `contractVersion`), or `null` on a first attempt. It throws
  `ActivityHeartbeatResumeUnavailable` when the claim has no checkpoint
  fields, and in a local activity. A claim whose checkpoint fields do not
  hold together is refused before the activity runs.

## 0.2.1 - 2026-12-20

- **Smaller worker answers:** worker-plane requests now send
  `X-Durable-Workflow-Server-Capabilities-Digest`, as the Go, PHP, Python
  and Rust SDKs do. The Server then answers with a 71-byte digest in place
  of the 19 KB `server_capabilities` object it repeats in every worker
  answer, and the transport puts the object back before the worker reads
  it. On Native 3.70.1 an empty workflow poll drops from 19,320 to 157
  bytes, and one workflow with one activity from 121,951 to 6,973 bytes of
  worker answers. Each answer is resolved against the digest its request
  sent, so overlapping requests across a capabilities change each read the
  right object, and a changed digest takes effect from the answer that
  carries it. A Server that ignores the header answers in full, which reads
  as before. A digest the worker cannot resolve keeps the answer, reads the
  capabilities from `GET /api/cluster/info` and asks for a full copy next;
  no request is sent twice for it.

## 0.2.0 - 2026-12-20

- **Signals from workflow code:**
  `ctx.signalExternalWorkflow(target, signal, ...args)` sends
  `signal_external_workflow` to another workflow in the namespace, by id or
  `{ workflowId, runId }`. It resolves on the next workflow task with an
  `ExternalSignalResult`: `delivered`, `outcome`, `reason`, the target's
  ids, `requestId` and `retained`. A missing, closed or refusing target is
  a result, not an error. Replay returns the recorded result and never
  sends the signal again. A new signal needs the Server's
  `signal_external_workflow` capability. A signal in a cancellation scope,
  during cancellation cleanup or as a combinator member is refused before
  anything is sent.
- **Idempotent client signals:** `handle.signal()` now sends a random
  `request_id`, and `handle.signalWithOptions(ref, args, { requestId,
  signal })` sends your own. Resending the same key admits the signal once.
  `SignalReceipt` adds `requestId`, `retained` and `intentVerified`. With
  `avroJson: true`, signal inputs now convert to Avro JSON too. Request keys
  for signals, signal-with-start and updates are checked before sending:
  non-blank, at most 255 characters, and not one of the Server's reserved
  prefixes.
- **Workflow listing:** `client.listWorkflows({ query, workflowType,
  status, pageSize, nextPageToken })` reads one page of runs from
  `GET /api/workflows`, with the Server's visibility query over run fields
  and registered search attributes. It returns
  `{ workflows, nextPageToken }`, one `WorkflowSummary` per run.
  `client.workflows(options)` is an async iterator over every page. Both use
  only `fetch`, so they run on Edge runtimes and Cloudflare Workers too.
  Options are checked before sending, and an answer that doesn't hold
  together is a `ServerError` with reason `invalid_workflow_list`.
- **Workflow identity:** workflow code reads `ctx.workflowId` and
  `ctx.runId`. Both are the same on every replay. A run that continued as
  new keeps the workflow id and has its own run id. Query handlers and
  update validators read the same values.
- **Replay-aware logger:** `ctx.logger` (`debug`, `info`, `warn`, `error`)
  writes to the worker's `logger` only while the run executes code for the
  first time. Records made while the run replays history, and records from
  query tasks and update validation, are dropped. Each record carries
  `workflowId`, `runId` and `workflowType`. Offline, `replay()` and
  `WorkflowRun` take a `logger` option.
- The `duplicatePolicy` documentation now names the Server's default for
  `start` correctly: `fail`, which refuses a second start of an open
  workflow id with `instance_already_started`. `use-existing` is the default
  only for `signalWithStart`.

## 0.1.2 - 2026-12-19

- Request ids, default worker ids and the Avro JSON wire nonce always come
  from the Web Crypto API: `crypto.randomUUID()`, or a version 4 UUID built
  from `crypto.getRandomValues()` where only that exists. The SDK no longer
  falls back to `Math.random()` for them. It throws if the runtime has neither.
- A local activity's deadline wait always handles a rejection of the
  activity's promise, so it can't leave a rejection unhandled.

## 0.1.1 - 2026-12-19

The first release of `@durable-workflow/sdk` on npm. The `v0.1.0` tag exists,
but its release workflow stopped before publishing, so 0.1.0 is not on npm;
0.1.1 has the same code.

## 0.1.0 - 2026-12-19 (not published)

The first release of `@durable-workflow/sdk`, the TypeScript client and worker
SDK for Durable Workflow Server.

- **Workflows** are replayed `async` functions with explicit wire names. The
  SDK's own `all`, `allSettled`, `race` and `any` order concurrent steps
  deterministically. A native `Promise` combinator over durable work is
  refused rather than allowed to race.
- **Workflow API:** activities and local activities, timers, signals,
  conditions (timed), queries, updates with validators, child workflows, side
  effects, version markers, continue-as-new, cancellation scopes, memo and
  search attribute updates.
- **Worker:** worker protocol 1.20 with workflow and activity workers,
  heartbeats, cooperative cancellation and graceful shutdown.
- **Client:** start, signal-with-start, describe, result, signal, query,
  update, cancel, terminate, history, and schedules (create, describe, list,
  update, pause, resume, trigger, backfill and delete).
- **Payloads:** a zero-dependency Avro codec with decode limits, opt-in Avro
  JSON payloads, and payloads stored by reference (`external_payload`) with
  size and SHA-256 checks.
- **Packaging:** ESM with `.d.ts` types, and subpath exports for `client`,
  `worker`, `workflow` and `testing`. The client and workflow entry points
  import no Node.js built-ins, so the client runs on Cloudflare Workers and
  other Edge runtimes. Qualified on Node 22, 24 and 26, Bun, Deno,
  Cloudflare Workers (workerd), Next.js, Vite, Vitest, Jest and `node:test`.
- **Conformance:** passes the cross-SDK async-ordering, failures, parallel
  groups, payloads and lifecycle suites against Native Server 3.68.0. It also
  interoperates with Go, PHP, Python and Rust workers and clients.
- Published from GitHub Actions through npm trusted publishing, with
  provenance.
