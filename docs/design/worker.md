# Worker and transport

The worker connects the replay engine (see [authoring-model.md](authoring-model.md))
to a Native Server over worker protocol 1.20. It follows the same protocol
choices as the Go and Rust SDKs.

## Portability

`src/transport`, `src/worker` and `src/client` use only global `fetch`,
`AbortController`, `AbortSignal`, `setTimeout`, `TextDecoder`,
`URLSearchParams` and `crypto.randomUUID`. Nothing under `src/` imports a
`node:` module, so the client can be bundled for edge runtimes and the worker
runs wherever those Web APIs exist. Tests may use `node:` modules.

## Transport

`HttpTransport` sends versioned JSON requests to one Server and namespace:

- `endpoint` is the base URL without the SDK-owned `/api` suffix. URLs with
  credentials, a query or a fragment are refused.
- Worker-plane requests send `X-Durable-Workflow-Protocol-Version: 1.20`.
  Control-plane requests send `X-Durable-Workflow-Control-Plane-Version: 2`.
  Both send `X-Namespace` and, when configured, `Authorization: Bearer`.
- Redirects are not followed, so the token never leaves `endpoint`.
- Every response body is read through `readBodyWithLimit`: 32 MiB for
  answers and 64 KiB for refusals, refused before any parsing.
- A non-2xx answer is a `ServerError` with `status`, the Server's `reason`
  (or `code`), its message and `retry_after_seconds`. Network failures, an
  aborted request, a non-JSON answer and an oversized answer are a
  `TransportError` with a stable `code`.

## The codec at the wire boundary

Workflow and activity code only see values. The worker converts at the edge:

| Wire field | Direction | Conversion |
| --- | --- | --- |
| workflow task `arguments` | in | `decodeArguments`, an argument list |
| `ActivityCompleted.result`, `WorkflowCompleted.output` | in | `fromEnvelope`, through the engine's `decodePayload` |
| activity task `arguments` | in | `decodeArguments` |
| `schedule_activity.arguments` | out | `encodeArguments` |
| `complete_workflow.result`, activity `result` | out | `toEnvelope` |
| failure `details` | out | `toEnvelope` |

Only inline `{"codec":"avro","blob":…}` envelopes are read. Anything else is
refused with `CodecError` `payload_envelope_unsupported`. `longs: 'bigint'`
on the worker decodes every `LongValue` as a `bigint`.

Decoding failures:

- in a workflow task, they fail the task (`PayloadDecodeFailure`) and discard
  the warm run, so a fixed worker resumes the run;
- in an activity, they fail the attempt as non-retryable `ActivityCodecError`
  with `kind: decode_failure`, as Go does.

Encoding failures:

- a value the codec refuses in a workflow command fails the task
  (`PayloadEncodeFailure`);
- an unencodable activity result is a non-retryable `ActivityCodecError` with
  `kind: malformed_output`.

## Registration and liveness

`Worker.run({ signal })` registers with:

- `runtime: "typescript"`, the workflow and activity wire names, and the
  optional `build_id`;
- the `capability_manifest` that protocol 1.18+ requires: `local_activities`,
  `worker_sessions` and `sticky_execution` declared unsupported, and
  `parallel_group_policies` version 1 with `propagate`, `cancel_remaining`
  and `settle` (Native refuses a policy-carrying group from a worker that
  does not declare it);
- the flat capabilities `lease_registration_token` and
  `parallel_group_policies`.

Every lease request (polls, completions, failures, heartbeats, history pages)
carries the returned `registration_token`. The fleet heartbeat runs every
`heartbeat_interval_seconds`. A poll that answers
`poll_status: stale_worker_registration`, or a heartbeat refused as stale,
makes the worker register again; that rotates the token and clears the warm
run cache. Registration retries transient failures with jittered backoff.

## Polling and concurrency

Workflow and activity tasks each have one long-poll loop with a slot limit
(`maxConcurrentWorkflowTasks`, default 4; `maxConcurrentActivityTasks`,
default 8). A loop polls only when it has a free slot. Poll failures back off
from 250 ms to 30 s with jitter; 401, 403 and `unsupported_protocol_version`
stop the worker, because retrying cannot fix them.

## Workflow tasks

1. Read the whole history: the task's `history_events`, then every page from
   `/worker/workflow-tasks/{id}/history` while `next_history_page_token` is
   set.
2. Take the warm run for `run_id` from the `RunCache`, or create one from the
   task's decoded `arguments`. A warm run that refuses the history (for
   example after a task retry) is disposed and the task replays cold once.
3. `run.activate(history)`. The engine accepts Native's history as recorded:
   a leading `StartAccepted`, and the informational `ActivityStarted`,
   `ActivityHeartbeatRecorded` and `ActivityRetryScheduled` events.
   `ActivityTimedOut` rejects the activity like `ActivityFailed`.
4. Send the result:

| Engine outcome | Worker action |
| --- | --- |
| `open` with commands | `complete` with the encoded commands; the run stays warm |
| `open` with no commands | `fail` with `WorkflowTaskWaitingForHistory`, as Go does; Native refuses an empty completion |
| `completed` / `failed` | `complete` with the terminal command; the run is disposed |
| `refused` | `fail` with type `WorkflowRefusal:<kind>`; the Server retries the task with backoff, so a fixed deployment resumes the run |
| `nondeterminism` | `fail` with type `NondeterminismError` and reason `workflow_nondeterministic`; Native holds the run for repair |

The Server assigns authored sequences itself; the engine's numbering must
match it, and replay compares each recorded `sequence`.

`fail_workflow` carries `message`, `exception_type`, `non_retryable` and an
`exception` object (`type`, `message`, `non_retryable`, `details`), the shape
the Go SDK sends.

Sticky execution is process-local: the worker keeps warm runs keyed by
`run_id` and gives every task the full history, so a warm run only applies
the new suffix. It declares `sticky_execution` unsupported, so the Server
never expects a history suffix and any worker can take the next task.

## Activity tasks

`implementActivity(reference, fn)` pairs an activity reference with its
implementation. The function receives an `ActivityContext`:

- `info`: the task, execution and attempt ids, the attempt number, the
  workflow, the namespace, the task queue and the idempotency key;
- `signal`: an `AbortSignal` whose `reason` is an `ActivityStopped` with
  `reason` `cancelled`, `worker_shutdown` or `lease_lost`;
- `heartbeat(progress)`: posts `message`, `current`, `total`, `unit` and
  `details`. An answer with `cancel_requested: true` aborts the signal with
  `cancelled` (Native answers so once the run is cancelled); `can_continue:
  false` or a 409 aborts it with `lease_lost`.

Outcomes:

- a returned value is encoded and sent to `complete`;
- a thrown `ApplicationFailure` reports its `type`, `message`,
  `non_retryable` and encoded `details`;
- any other `Error` reports its `name` as the type, and a thrown non-error
  reports `TypeScriptActivityFailure`;
- after a `lease_lost` abort nothing is reported, because the Server has
  already closed or reassigned the attempt;
- a 409 on `complete` or `fail` (a cancelled run, a stale attempt) is logged
  and dropped.

## Shutdown

Aborting the run signal:

1. aborts the in-flight long polls;
2. lets running workflow tasks finish;
3. waits up to `activityShutdownGraceMs` (default 10 s) for running
   activities, then aborts their signals with `worker_shutdown`. An activity
   that then rejects is reported as the retryable `worker_lost` failure Go
   reports, so the Server retries it on another worker;
4. clears the warm run cache and deregisters through
   `/worker/registrations/{id}/deregister` with the registration token.

`run()` resolves when all of that is done.

## Not implemented

These worker-side contracts are not declared, so the Server never routes
their work here:

- cooperative cancellation (`cooperative_cancellation`), which cancellation
  scopes also require, so `ctx.cancellationScope` is refused with
  `unsupported_capability`;
- local activities, worker sessions and the sticky history suffix;
- the Avro JSON payload transport and external payload references;
- activity-workflow continuations and carried polls.

## Tests

- `test/transport/http.test.ts`: headers, endpoint checks, refusals, the
  response cap, aborts and envelopes.
- `test/worker/worker.test.ts`: the worker against a scripted fake Server
  (`test/worker/fake-server.ts`): registration, heartbeats, stale
  re-registration, warm and cold replay, failure shapes, refusals,
  nondeterminism, decode failures, heartbeat cancellation and the shutdown
  grace period.
- `test/integration/*.integration.ts`: the same worker against a real Native
  Server, run with `npm run test:integration` when `DW_SERVER_URL` is set.
  The CI job `Native Server integration` runs it against Native Server
  3.68.0 (SQLite, pinned by digest) as a service container on every pull
  request and push to `main`.
