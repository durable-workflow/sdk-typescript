# Worker and transport

The worker connects the replay engine (see [authoring-model.md](authoring-model.md))
to a Native Server over worker protocol 1.20. It follows the same protocol
choices as the Go and Rust SDKs.

## Modules

`Worker` in `src/worker/worker.ts` has the options, the polls and the
shutdown. Its parts share a `WorkerContext` (`context.ts`):

| Module | What it does |
| --- | --- |
| `registration.ts` | Registers the worker, sends its heartbeats and replaces a lost registration |
| `workflow-tasks.ts` | Runs workflow tasks and sends their steps |
| `warm-runs.ts` | Loads a task's history and keeps runs in memory between their tasks |
| `workflow-code.ts` | Runs workflow code, and fails its run if it leaves a rejected promise behind |
| `query-tasks.ts` | Answers queries and checks updates before the Server accepts them |
| `local-activities.ts` | Runs local activities inside a workflow task |
| `activity-tasks.ts` | Confirms and runs activities, renews their leases and reports their outcomes |
| `session-leases.ts` | Renews and closes worker sessions |
| `claims.ts` | Knows when a task's lease ends, and repeats a request about it until then |
| `answers.ts` | Says what a failed request means: send it again, give up or register again |

## Portability

`src/transport`, `src/worker` and `src/client` use only global `fetch`,
`AbortController`, `AbortSignal`, `setTimeout`, `TextDecoder`, `TextEncoder`,
`URLSearchParams`, `crypto.randomUUID` and `crypto.subtle.digest` (a local
attempt's id falls back to a plain id where it is missing). Nothing under `src/` imports a
`node:` module, so the client can be bundled for edge runtimes and the worker
runs wherever those Web APIs exist. Tests may use `node:` modules.
`scripts/check-edge-imports.ts` enforces this on the sources, the build and
the packed tarball; see [packaging.md](packaging.md).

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
- `exchange` sends a byte body and returns the raw answer, with the same
  headers, redirect rule and refusals. The external payload upload and fetch
  routes use it.
- `avroJson: true` sends the payloads of the routes the Server advertises
  as Avro JSON and turns Avro JSON in every answer back into binary
  envelopes on the raw text, before parsing. A route refused with
  `unsupported_payload_codec` is resent binary. Off by default.
- Worker-plane JSON requests send
  `X-Durable-Workflow-Server-Capabilities-Digest` with the digest the last
  worker answer named in that header, or `none` before the first (Server
  `docs/contracts/server-capabilities-digest.md`). The Server then leaves its
  capabilities (19 KB) out of each answer. Nothing reads them there, so the
  transport keeps no copy.
  Control-plane requests and `exchange` send no digest.

## The codec at the wire boundary

Workflow and activity code only see values. The worker converts at the edge:

| Wire field | Direction | Conversion |
| --- | --- | --- |
| workflow task `arguments` | in | `decodeArguments`, an argument list |
| `ActivityCompleted.result`, `WorkflowCompleted.output` | in | `fromEnvelope`, through the engine's `decodePayload` |
| activity task `arguments` | in | `decodeArguments` |
| `SignalReceived.arguments`, `UpdateAccepted.arguments`, query `query_arguments` and `workflow_arguments` | in | argument lists |
| `ChildRunCompleted.output`, `SideEffectRecorded.result` | in | `fromEnvelope` |
| `schedule_activity`, `start_child_workflow` and `continue_as_new` `arguments` | out | `encodeArguments` |
| `complete_workflow.result`, `complete_update.result`, `record_side_effect.result`, activity `result`, query `result_envelope` | out | `toEnvelope` |
| `record_local_activity` `arguments` | out | `encodeArguments` |
| `record_local_activity` `result` and `failure_details` | out | `toEnvelope` when the worker runs the activity; the engine reads the result back through `decodePayload` |
| failure `details` | out | `toEnvelope` |

The codec reads inline `{"codec":"avro","blob":…}` envelopes. Before a task
runs, the worker replaces every external envelope
(`{"codec":"avro","external_payload":…}`) in its arguments and history with
the inline envelope it stands for, after fetching the bytes and verifying
their size and SHA-256. Any other shape is refused with `CodecError`
`payload_envelope_unsupported`. `longs: 'bigint'` on the worker decodes every
`LongValue` as a `bigint`.

In a namespace with external storage, large activity results and workflow
command payloads are uploaded and sent as references. An activity result whose
upload meets a draining refusal is retried once under the advertised
completion context of its live claim. [Payloads](payloads.md) has the
rules, the payloads each side stores, and what stays inline.

With `avroJson: true`, a worker with workflows lists
`avro_json_workflow_task_responses_v2` at registration when the Server
advertises that descriptor, and receives workflow-task payloads as Avro
JSON; the transport turns them back into binary before the worker reads
them. Activity results, failure and heartbeat details, workflow command
payloads and query results go out as Avro JSON where the Server advertises
the worker routes. Activity arguments arrive binary: this worker does not
declare the activity-arguments projection.
[Payloads](payloads.md#avro-json-payloads) has the rules.

Decoding failures:

- in a workflow task, they fail the task (`PayloadDecodeFailure`, reason
  `payload_type_mismatch`) and discard the warm run, so a compatible worker
  resumes the run. For a payload history records (an activity or child
  result, signal or update arguments, failure details, a side effect), the
  engine throws `HistoryPayloadError` and the failure carries `sequence`,
  the position of the event that carries the payload; for an update it is
  the update's `UpdateAccepted`. The message names the codec code and the
  event, never the value, as Go reports it;
- a live update whose arguments the worker cannot decode, or a replayed
  update history records as failed, fails as `update_argument_decode_failed`
  before its handler runs; replaying an update history records as applied
  fails the task at its `UpdateAccepted` instead;
- a signal is the exception: if its arguments can't be read when it is applied,
  the task reports `invalid_signal_arguments` with the `sequence` of its
  `SignalReceived`. The Server rejects the signal, and the run goes on without
  it. Replay leaves out what `withdrawn_history_sequences` lists
  (`withoutWithdrawn`). Once a step is recorded behind the signal, or if the
  value is only a too large integer (`unsafe_integer`), it is
  `payload_type_mismatch` as above;
- in an activity, they fail the attempt as non-retryable `ActivityCodecError`
  with `kind: decode_failure`, as Go does;
- an external payload that cannot be fetched or verified fails a workflow
  task (`ExternalPayloadFailure`, retried by the Server) or an activity
  attempt (`ExternalPayloadFailure`, retryable when the Server's outcome
  is), and a query or validation task is answered as failed. When the
  stored bytes of a history payload fail verification, the workflow task
  failure carries reason `payload_type_mismatch` and the `sequence` of the
  event whose reference they belong to, so restoring the object lets the
  retried task resume the run.

Encoding failures:

- a value in a workflow command that the codec refuses, or that is too large for
  the Server, fails the task (`PayloadEncodeFailure`, reason
  `payload_encode_failed`, as in every SDK). The message has the cause;
- an unencodable activity result is a non-retryable `ActivityCodecError` with
  `kind: malformed_output`;
- the details of a failure are left out with a warning if they can't be encoded
  or make the report larger than the Server takes, and the failure is reported.

What happens to values that are too large is in [payloads.md](payloads.md).

## Registration and liveness

The first registration reads `GET /api/cluster/info` and checks the Server's
`version`: this SDK needs `MINIMUM_SERVER_VERSION` (`src/transport/version.ts`)
or later, and `Worker.run()` rejects with "This SDK needs Durable Workflow
Server …" otherwise, also when the answer names no version. A Server built
from source calls itself 0.0.0 and passes. A Server that can't be reached, or
that answers with a retryable failure, is retried like the registration
itself. Nothing else in the SDK asks what the Server can do, except for what
an operator can switch off: failure causes, external payloads and Avro JSON.

`Worker.run({ signal })` registers with:

- `runtime: "typescript"`, `sdk_version` (`durable-workflow-typescript/<version>`,
  from `SDK_VERSION`, which matches package.json), the workflow and activity
  wire names, and the optional `build_id`;
- the `capability_manifest` that protocol 1.18+ requires: `local_activities`
  supported with `minimum_protocol_version: 1.18` when the worker runs any
  workflow type (and unsupported otherwise), `sticky_execution` supported with
  `minimum_protocol_version: 1.18` when the worker runs any workflow type and
  `stickyCacheSize > 0` (and unsupported otherwise), `worker_sessions` supported
  with `minimum_protocol_version: 1.18`,
  `parallel_group_policies` version 1 with `propagate`, `cancel_remaining`
  and `settle` (Native refuses a policy-carrying group from a worker that
  does not declare it), and, when the worker runs any workflow type,
  `timeout_cleanup` (`version: 1`, `minimum_protocol_version: 1.20`) and
  `continue_as_new_target_build` (`minimum_protocol_version: 1.21`);
- the flat capabilities `lease_registration_token`,
  `parallel_group_policies`, `query_tasks`, `workflow_updates`,
  `cooperative_cancellation`,
  `activity_cancellation_acknowledgement`, `memo_upserts` and
  `typed_search_attributes`, plus `update_validation_tasks`
  when a workflow type declares an update validator, `local_activities`,
  `timeout_cleanup`, `message_streams` and `nexus_cooperative_cancellation`
  when the worker runs a workflow type (Native refuses a registration whose flat capability and manifest
  entry disagree, and
  admits a start that reserves timeout cleanup only when a live worker on
  its queue declares it), `sticky_execution` when the worker runs a workflow
  type with `stickyCacheSize > 0`, and `sticky_history_suffix` with it,
  `worker_sessions` plus any configured
  session capability labels (and `max_concurrent_worker_sessions`, default 10),
  and `activity_heartbeat_resume` when the
  worker runs activities (see [Heartbeat resume](#heartbeat-resume));
- `workflow_definition_fingerprints`: `revision:v1:<revision>` for each
  workflow type defined with a `revision`, the fingerprint a Go worker
  registers for the same revision. Native records the fingerprint the live
  workers on the queue agree on at each start, routes the run's tasks to
  workers that register it, and compares it again before a redrive. A type
  without a revision registers none, so its runs are not pinned and cannot
  be redriven. A worker that registers any fingerprint also declares
  `workflow_entry_arguments_validation`, as the Go, PHP, Python and Rust
  workers do: Native then lets it take a pinned run of another revision
  when no worker with the recorded one is live, and the worker refuses what
  it cannot replay by failing the workflow task, never the run (input it
  cannot decode, and replay that differs from the history). Native refuses
  a worker id that registers again with a changed fingerprint
  (`workflow_definition_changed`); a worker registers once per process with
  a random id unless `workerId` is set;
- `workflow_command_contracts`: for each workflow type, the signal, query
  and update names its definition declares
  (`defineWorkflow(name, run, { signals, queries, updates, updateValidators })`),
  each query and update with one optional variadic parameter, and the
  validated updates in `update_validators`. Native refuses a signal, query
  or update the worker did not declare.

The worker sends a completion that carries a `target_build`, and the task
failure for its refusal, at protocol 1.21; every other request stays at 1.20. When the queue has no
promoted build, Native refuses the completion with
`409 promoted_build_unavailable` and records the refusal, which the run's
observation reports as `continue_as_new_refusal`; the worker fails the task
with `type: PromotedBuildUnavailable` and `reason:
promoted_build_unavailable`, as the Go SDK does, so the task is retried
later.

Every lease request (polls, completions, failures, heartbeats, history pages)
carries the returned `registration_token`. The fleet heartbeat runs every
`heartbeat_interval_seconds`. Registration and heartbeat both send
`process_metrics` with the process ID and start time. The Server ties a held
poll to that identity. Without one it compares the registration's heartbeat
time instead, so the worker's own heartbeat ends the poll as stale.

A worker registers again only when a heartbeat is refused as
`worker_registration_superseded`, `stale_worker_registration` or
`worker_not_registered`. Another 404, such as
a proxy's, doesn't count. A poll that answers
`poll_status: stale_worker_registration` may only mean missed heartbeats,
after an outage or while the process was blocked. The worker then sends a
heartbeat, keeps its registration if the Server accepts it, and registers
again if it is refused, or if polls stay stale after ten accepted heartbeats.

Before it registers again, the worker takes no new work and lets its running
activities finish, heartbeat and report under the old registration:

- **Superseded.** After an outage of more than 30 seconds, another worker may
  recover a workflow task this one held, and the Server then marks this
  registration superseded. Its token stays valid for activities, so their
  heartbeats still renew the lease and their results are accepted.
- **Replaced.** `lease_credential_mismatch` means that another process has
  registered the same worker id. All SDKs share the rule: the worker stops as
  after `shutdown()`, so its running activities still report, and `run()`
  rejects with a `WorkerIdInUseError`. It neither registers again nor
  deregisters. Only a worker with a random id registers again, because no
  other process has that id: a late registration of its own replaced it.

The worker doesn't wait for an attempt that already stopped with `lease_lost`
or `session_lost`. Nothing else limits the wait: a long activity keeps the
worker from other work until it ends, as in the PHP SDK, whose worker runs
one activity at a time. An activity longer than its five-minute lease has to
heartbeat, as always. Workflow tasks aren't waited for, because the Server
refuses their completion and offers them again.

Recoveries follow the PHP SDK's schedule (sdk-php issue 357). The first one
isn't delayed. The next ones come at least 1 second after the loss is
noticed, doubling to 60, less up to 20% of jitter. The schedule starts over
once a heartbeat is accepted a full heartbeat interval after the last
recovery. Two warnings name each recovery: one with the attempt, the delay
and the number of running activities, and one with a 12-character SHA-256
prefix of the old and the new registration token. No log has a token. A
shutdown ends the wait, and the worker doesn't register again. Registering
rotates the token and clears the warm run cache.

A worker id belongs to one live process. When two processes use the same one,
each recovery takes the other's registration away, and the waits keep that
from becoming a loop. A replaced worker doesn't stop for good, because Server
3.73.0 can't tell it for certain that another live process took over: its
token is refused the same way after the Server's database was restored, or
when the other process registered and then crashed.

Registration retries transient failures with jittered backoff.

## Lost requests and answers

A request about a claimed task is sent again after a transient failure: a
lost connection, a 429 or 5xx answer that says `retryable: true`, any other
503, or a 500, 502 or 504 that names no other reason than an outage.
`retryable: false` is final. The wait is random, up to 250 ms, doubling to 4 seconds, and at
least the answer's `retry_after`, up to 60 seconds. The PHP, Python and Rust
SDKs share these rules.

| Request | Sent again until |
| --- | --- |
| Confirmation that a reserved activity starts | The reservation ends. |
| Activity result or failure | The attempt's lease ends. The end is the time between two times of the Server's clock, counted from when the request was sent, and each accepted heartbeat moves it. |
| Workflow task completion or failure, history page of any task | The task's lease ends. |
| Status of a cancelled attempt | The attempt's lease ends, and for at least a minute. |
| Confirmation that a cancelled activity stopped | The run's cleanup time ends, and for at least 5 seconds. Without it, the run closes without its cleanup. |
| Query answer, update validation | 10 seconds, because a caller is waiting. |
| External payload read or upload | 30 seconds. |

When an activity's `ctx.heartbeat()` gets no answer, it resolves, the worker warns once per
outage, and the activity goes on until the lease ends that the Server last confirmed. In the
background, the worker sends the newest heartbeat again with its details, at least every second unless
the Server asks for a longer pause, until it has an answer or the activity sends a newer one. Otherwise
an activity that sends one every 15 seconds with a `heartbeatTimeout` of 20 would lose its attempt because of
one lost request. An answer that the claim is gone stops it at once.

- **An answer that was lost:** the Server may have recorded the first copy.
  It answers a repeated workflow task completion with `already_completed`. A
  repeated activity result gets a 409 `stale_attempt` that names the same
  attempt and lease owner as completed, which counts as delivered. For a
  repeated failure, Server 3.73.0 doesn't say how the attempt ended, so the
  worker logs that it doesn't know whether the first copy was recorded.
- **Shutdown:** a stopping worker repeats a report until
  `activityShutdownGraceMs` after the shutdown, and for at least 5 seconds. It
  gives up a request without an answer after 10 seconds, and sends the report
  again. If the outcome of an activity is lost then, `run()` rejects with an
  `ActivityOutcomesLostError`, as
  [every SDK does](https://github.com/durable-workflow/.github/issues/933).
  After a loss, closing a session and deregistering get 2 seconds each and not 5,
  so that the process ends before the platform kills it.
- **Polls** send a `poll_request_id` and keep it while a poll is repeated. If
  the answer with a task was lost, the Server gives the same poll the same
  task again. Otherwise the task would wait until its lease ends.
- **Time limits:** 10 seconds for a heartbeat or a lease renewal, or half of the time that is left if that's
  shorter, but at least 1 second. 30 seconds for other requests, and the
  Server's longest wait plus 15 seconds for a poll, so a connection that went
  silent can't hold the worker. A worker without `pollTimeoutSeconds` can't
  learn the Server's `DW_WORKER_POLL_TIMEOUT`, so it allows 75 seconds and then
  repeats the poll without a warning, in case an operator set a longer wait.
- **Lease renewals.** From the claim until the outcome is reported, the worker
  renews an activity's lease with `renew-lease`, whether or not its function
  sends heartbeats: when a third of the time left is over, and every 30 seconds
  at the latest, as the Python SDK does. The first lease of a step in a cancelled
  run is 10 seconds. An ordinary renewal gives 300, but a heartbeat gives 10
  again, so each answer plans the next renewal.
  - A renewal records nothing and moves no deadline. An activity with a
    `heartbeatTimeout` that sends no heartbeats still times out.
  - A refusal aborts the activity's signal: with `cancelled` if it says
    `cancel_requested`, otherwise with `lease_lost` or `session_lost`. If the
    function returns a value all the same, the worker still sends it, and the
    Server alone decides: it refuses the outcome of an attempt that isn't current.
  - Without an answer, the renewal is repeated until the lease is over. Then the
    signal aborts with `lease_lost`.
  - The renewals end when the signal aborts, so also at the end of the shutdown
    grace period. No timer is left that could keep the process alive.
- **Local activities** go on while the Server gives no answer to a lease
  renewal, until 1 second before the end of the lease that was confirmed last.
  One that blocks the event loop can outlast its lease. Its outcome stays in
  memory (`LocalActivities`) for the run's next task, for at most 100 runs.
- **A process that stood still.** The Server's answer can wait in the socket until
  its lease is over. If a renewal is that old when a local activity is to start,
  the worker asks again, and the Server decides. An activity whose lease is over
  before it starts isn't run, and the Server hands it out again.

## Polling and concurrency

Workflow and activity tasks each have one long-poll loop with a slot limit
(`maxConcurrentWorkflowTasks`, default 4; `maxConcurrentActivityTasks`,
default 8). Query tasks have a loop with two slots when any registered
workflow declares a query, and update validation tasks another when any
declares an update validator. A loop polls only when it has a free slot. Poll failures back off
from 250 ms to 30 s with jitter. `unsupported_protocol_version` stops the
worker, because retrying cannot fix it.

A 401 or 403 stops a worker that is starting. A running worker logs an error
and keeps trying, because a proxy can have a short fault and a token can change
on the Server. It stops when one kind of request, a route without its IDs, has
been refused for `refusedTokenTimeout` seconds (300 by default). Only an
accepted request of the same kind starts that time again, so refused heartbeats
stop the worker though its polls succeed. Reports about a claimed task are
repeated until the claim ends.

## Changed arguments

Replay matches a step by its kind, name and position. If changed code gives the
step other arguments, the run goes on with the result of the old ones.
`replay()` always compares the arguments of activities, local activities, child
workflows and signals to other workflows, and shows both values. In a worker, `changedArguments`
decides: `off` (the default) compares nothing, `warn` logs a step once per run,
and `block` fails the task with the reason `activity_identity_mismatch`, for
which the Server tries the task again from time to time, until the code is right. Logs and failures name only
the places that differ, because arguments can be confidential. All SDKs share
the rules and their cases (`conformance/argument-comparison` in
durable-workflow/.github). Arguments that can't be read are not compared.

## Workflow tasks

1. Read the history: the task's `history_events`, then every page from
   `/worker/workflow-tasks/{id}/history` while `next_history_page_token` is
   set. When the claim carries a suffix (`history_after_sequence > 0`), the
   worker merges the suffix onto the cached run's events only when the warm
   run matches `run_id`, `build_id`, and `history_after_sequence` and the
   claim is not `forced_cold_replay`; otherwise it discards the suffix and
   refetches the full history from sequence 1 before activating. A history
   that has a gap, or ends before the claim's last event, fails the task. If
   the task reads history again, after a checkpoint or a delivery, the first
   page says where it ends.
2. Take the warm run for `run_id` from the `RunCache`, or create one from the
   task's decoded `arguments`. For full-history deliveries, cached prefix
   events are compared with incoming events under the late
   `SignalReceived.payload.workflow_sequence` rule (`x-durable-workflow-signal-received-late-sequence`):
   an event without `workflow_sequence` matches the same `SignalReceived`
   with it (keeping the copy that carries `workflow_sequence`), while
   conflicting values or any other mismatch drop the warm run and replay
   cold without failing the task. A warm run that refuses the history (for
   example after a task retry) is disposed and the task replays cold once.
3. `run.activate(history, start)`, with the time at which the task was handed
   out. The engine accepts Native's history as
   recorded: a leading `StartAccepted`, and the informational
   `ActivityStarted`, `ActivityHeartbeatRecorded`, `ActivityRetryScheduled`,
   `SignalReceived`, `UpdateAccepted` and `MessageCursorAdvanced` events.
   `ActivityTimedOut` rejects the activity like `ActivityFailed`. A redriven
   run's `WorkflowStarted` has `recovery_kind: redrive` and
   `continued_from_run_id`; every event Native copied from that run carries
   `reused_from_run_id` naming it, and another value fails the task. A
   copied `ActivityCompleted` without its `ActivityScheduled` records the
   activity's step and its result at once.
4. Send the result:

| Engine outcome | Worker action |
| --- | --- |
| `open` with commands | `complete` with the encoded commands; the run stays warm |
| `open` with no commands | `fail` with `WorkflowTaskWaitingForHistory`, as Go does; Native refuses an empty completion |
| `completed` / `failed` / `continued` | `complete` with the terminal command; the run is disposed. A `fail_workflow` for an activity failure the workflow let escape (as is or through `Error.cause`) carries `failed_step_sequence` and `failed_activity_execution_id`, which make the run redrivable |
| `refused` | `fail` with type `WorkflowRefusal:<kind>` and the kind as `reason`; the Server retries the task with backoff, so a fixed deployment resumes the run |
| `nondeterminism` | `fail` with type `NondeterminismError` and reason `workflow_nondeterministic`; Native tries the task again from time to time, and soon after a new worker registers |

Every failed task but the wait for history has a `reason`. Without one Native searches the
message for words such as "determinism", and marks a run as impossible to replay because of
the name of a patch, a workflow or an activity in it.

### Signals and updates

Native records a signal (`SignalReceived`) or an update (`UpdateAccepted`) when
it arrives, and applies all that have arrived when it hands out a workflow task
(`SignalApplied`, `UpdateApplied`). So the task's history already has them, and
the worker passes nothing else to the engine. See
[Messages and conditions of a task](authoring-model.md#messages-and-conditions-of-a-task).

An activity, timer or child can finish while the task runs. History then has the
outcome before the task's own steps, which the running code hasn't seen. A warm
run in that position refuses its next task, and the worker replays cold.

If a message or an outcome changes what the task may send, the Server answers
409 (`update_not_answered`, `condition_wait_ended`, `condition_wait_not_open`),
records nothing and hands the task out again. The worker logs that at `debug`.

### Sequences

The Server assigns authored sequences itself, and the engine's numbering
must match it, because group frames carry their base sequence. Native
numbers the steps of one completion consecutively, update replies included,
but starts the next completion after the highest step that is not an update
reply. The engine numbers the steps of the current task the same way, and
during replay takes each step's sequence from the event that records it.

An update reply goes before any step its handler makes, so `UpdateApplied`
precedes their records and replay runs the handler first. Update handlers
must settle before the workflow goes quiet; one that awaits a durable call
is refused with `update_handler_not_settled`.

A completion can hold only side effects, version markers, memos and search
attributes, if the workflow goes on waiting for something that is already open.
Native creates the next task when that ends, also if it ended while this task ran.
A workflow that waits for a promise of its own instead, which a signal handler
resolves, gets its next task with the next signal or update.

`fail_workflow` carries `message`, `exception_type`, `non_retryable` and an
`exception` object (`type`, `message`, `non_retryable`, `details`), the shape
the Go SDK sends.

Sticky execution uses the Server's sticky cache protocol when the worker runs
workflows with `stickyCacheSize > 0`: the worker registers `sticky_execution`
and `sticky_history_suffix`, keeps
warm runs and their applied history in `RunCache` keyed by `run_id`, sends
`sticky_cache` (`worker_id`, `workflow_id`, `run_id`, `build_id`,
`ttl_seconds` from `stickyCacheTtlSeconds` in `1..3600` defaulting to `300`,
`history_last_sequence`, and the `metrics`
counters `hit`, `miss`, `eviction`, `forced_cold_replay`, cumulative since the
worker started; a forced cold replay counts as a miss too) on open completions,
and omits `sticky_cache` and evicts the run on terminal completions.
The kept histories are bounded at an estimated 16 MiB in all; the oldest runs
are evicted past it, expired ones on the next workflow task, and a run whose
history alone is larger is neither claimed nor kept. A history that has a gap,
ends before the claim does or repeats a page cursor fails the task before any
workflow code runs. When `stickyCacheSize` is `0` or the worker runs only activities, it declares
`sticky_execution` unsupported and replays cold.

## Query tasks

A query task carries the first page of the run's history and the workflow's
arguments. `WarmRuns.read()` loads the rest as for a workflow task, from
`/worker/query-tasks/{id}/history`. It adds a suffix to the events kept for the
run, and leaves those and the warm run for the next workflow task. A query is
never answered from a part of the history. The worker replays the history into
a fresh run, calls the handler set with `setQueryHandler`, and completes the
task with `result_envelope`. A missing handler fails it with reason
`rejected_unknown_query`; a handler that throws, or a history that cannot be
read or replayed, fails it with `query_rejected`. Query handlers answer
synchronously and must not change state.

## Update validation tasks

When the Server advertises `synchronous_update_validation`, it holds each
update named in a run's `update_validators` until a worker approves it. The
worker polls `/worker/update-validation-tasks/poll`. A task carries the first
page of the run's history, the workflow's arguments, the update name and its
arguments. The worker reads the other pages from
`/worker/update-validation-tasks/{id}/history`, replays the history into a
fresh run, as for a query, and calls the `validator` passed to
`setUpdateHandler`; the handler never runs, and the run is discarded.

- The validator returns: `POST .../{taskId}/approve` with `lease_owner`,
  `update_validation_attempt` and the registration token. Native then
  accepts the update and delivers it in a workflow task as usual.
- The validator throws: `.../reject` with `failure.message` and
  `failure.type` (an `ApplicationFailure`'s type, else the error's name).
  Native records `UpdateRejected` with reason `update_validator_rejected`,
  the client gets that reason, and the workflow never sees the update.
  Replay passes over `UpdateRejected`.
- The validator is async, makes a durable call, or is missing, or the
  history cannot be read or replayed: `.../reject` with reason
  `update_validation_worker_failed`.
- A completion refused because the task is no longer this attempt's
  (`update_validation_task_not_found`, `stale_update_validation_completion`
  and the other fenced reasons) is dropped.

Protected update and signal validation are not advertised; a task carrying
either is answered as a worker failure.

## Cancellation routes

While the engine holds a workflow task it calls these routes on the task's
claim (see [authoring-model.md](authoring-model.md#cancellation)):

- `cancellation-scopes/checkpoint`, then `cancellation-scopes/open`;
- `cancellation-scopes/prepare`, then `cancellation-scopes/deliver`. While an
  activity of the scope has not stopped
  (`cancellation_scope_activity_stop_not_acknowledged`) or a child has not
  closed (409 `cancellation_scope_child_completion_not_established`), the task
  ends without steps, and the Server gives the run its next one when they have.
  It only answers updates, if their handlers do nothing else. The others stay
  open for the next task (`#answerMeanwhile()` in the engine);
- `deliver-cancellation` for the run's own cooperative cancellation. A
  `delivered: false` answer means Native released the claim, and nothing is
  reported.

A route refused with `workflow_task_attempt_mismatch`, `lease_owner_mismatch`,
`lease_expired`, `stale_worker_registration`, `run_closed` or
`task_not_found` means another attempt holds the task now; the worker drops
the run and reports nothing.

## Local activities

When the engine calls the task's `runLocalActivity`
route (see [authoring-model.md](authoring-model.md#local-activities)), the
worker:

1. Fails the workflow task if this worker does not register the activity's
   implementation, and encodes the arguments, so a codec refusal fails the
   task before anything runs. The function gets the arguments decoded again,
   as an activity task would.
2. Before each attempt, renews the claim with `POST
   /worker/workflow-tasks/{id}/heartbeat` if it's due, then calls the function with an
   `ActivityContext` whose `info.local` is `true`, `taskId` is the workflow
   task, `activityAttemptId` is a SHA-256 of the task id, the task attempt,
   the command's sequence and the attempt number (as Go and Rust derive it),
   `activityExecutionId` is `local:<run id>:<sequence>` and `idempotencyKey`
   is `null`. `heartbeat(progress)` keeps `{ elapsed_ms, details }` with the
   attempt and resolves at once. The Server takes 1,000 heartbeats for all
   attempts of a call together. After that, each new one replaces the attempt's
   last, or is left out if the attempt has none.
3. While the attempt runs, renews the lease every second, as Go and Rust do,
   and enforces the timeouts. At a deadline the attempt's signal aborts with
   `ActivityStopped` reason `timed_out`, and the attempt is reported
   `timed_out` with its `timeout_kind` (`start_to_close`,
   `schedule_to_close` or `heartbeat`) and type `LocalActivityTimeout`; the
   function's eventual outcome is discarded. A schedule-to-close deadline
   that passes before an attempt starts is reported as a timed-out attempt
   without calling the function.
4. Classifies the outcome as an activity task does: a returned value is
   encoded (a codec refusal is the non-retryable `ActivityCodecError`, and more
   than the Server's limit for one payload `ActivityResultTooLarge`), and a
   throw reports its type, message, `non_retryable` and encoded details. A
   type in the policy's `non_retryable_error_types` is non-retryable.
5. Retries while attempts remain, the failure is retryable and it was not a
   schedule-to-close timeout. The attempt gets `retry_reason` `failure` or
   `timeout` and `backoff_seconds` from the policy (the last entry repeats;
   no list means 0), and the worker waits out the backoff, renewing the
   lease, until the schedule-to-close deadline at the latest.
6. Renews once more if it's due, and returns the report: the attempts and the encoded
   result, or the terminal message, type, `non_retryable`, `timeout_kind`
   and, for a failure, `failure_details` of at most 64 KiB.

**When a renewal is due.** Before and after an activity, the worker renews at most
once a second, so many short activities don't cost two requests each. The renewals
while an activity runs don't count for this. After an activity of more than a second,
the worker therefore always asks before it starts another. It also asks after a
checkpoint, which can take a while and whose answer doesn't tell of a cancellation.

**Many or large steps.** All steps of a task go to the Server in one
completion, of at most 32 MiB. When those that the Server hasn't recorded add up
to more than its limit for one request (2 MiB), or to more than 1,000 events of
history, the worker has them recorded through `cancellation-scopes/checkpoint`
before the next local activity starts. One completion may write 5,000 events.
That always fits: at most 2 MiB wait, and one activity adds at most 2 MiB of
arguments, 2 MiB of result and 16 MiB of heartbeats. If a value among them needs
external storage and the storage is away, the task fails, only the local
activities before that value are recorded, and the next one doesn't start.
Arguments of its own that are too large to go inline are stored before its code
runs, and the record names them by reference.

**A lost claim.** A renewal that fails, is refused or does not answer
`renewed: true` ends the claim. The attempt's signal aborts with `lease_lost`
and the worker reports nothing for the task: no completion, no failure.
Native's repair reclaims the task once its lease expires, and the next task
runs the local activity again, unless this worker still has its outcome.

**The run is cancelled meanwhile.** A renewal can carry a
`cancellation_request` that the task's claim did not. The attempt's signal
then aborts with `cancelled`, and the attempt goes on until it settles:

- It ends by itself, with a result or with an error of its own: the outcome
  is recorded. The task sends it with the steps before it and ends there.
  The Server refuses a whole completion that also opens a wait, and the
  outcome would be lost with it. What the workflow called behind the local
  activity is left out too, the end of the workflow included. The next task
  delivers the cancellation at the next call.
- It throws the signal's reason, an error with that reason as a `cause`, or
  an `AbortError`: it stopped for the cancellation and has no outcome. The
  same goes for an attempt that has yet to start. The task sends the steps
  before the activity, and the next one delivers the cancellation at this
  call.
- In a shield, the signal does not abort, and further attempts run. The task
  still ends behind the outcome.

Between short activities, the worker learns of the cancellation only with the next
renewal that is due. Those that start before that run once, and their outcomes are
recorded. If the task ends before, the Server keeps the steps up to the last local
activity, and the next task delivers the cancellation.

**Shutdown.** Running local attempts and backoffs get
`activityShutdownGraceMs`. After that their signals abort with
`worker_shutdown`, their tasks are abandoned the same way, and no new local
attempt starts.

## Stopping

The rule is the same in all SDKs
(https://github.com/durable-workflow/sdk-typescript/issues/240). A worker told to stop
starts no new poll. What it does with those that are open depends on whether it still
runs a task of any kind:

- **While it does,** the polls stay open. The Server may just have given one of them a
  task, and would hold it for this worker until it signs off. The worker does a workflow
  task, a query, an update's check or an activity whose attempt has started, and posts
  `release` for an activity that is only reserved.
- **As soon as nothing runs,** it closes the polls and deregisters. The Server then
  gives back what was still on its way. An idle worker does so at once.

All activities share one grace period, `activityShutdownGraceMs` from the moment the
worker was told to stop. One that arrives after it starts with an aborted signal.

## Activity tasks

`implementActivity(reference, fn)` pairs an activity reference with its
implementation. The function receives an `ActivityContext`:

- `info`: the task, execution and attempt ids, the attempt number, the
  workflow, the namespace, the task queue, the idempotency key and
  `workerSessionId` (when running in a worker session);
- `signal`: an `AbortSignal` whose `reason` is an `ActivityStopped` with
  `reason` `cancelled`, `worker_shutdown`, `lease_lost` or `session_lost`;
- `heartbeat(progress)`: posts `message`, `current`, `total`, `unit` and
  `details`. An answer with `cancel_requested: true` aborts the signal with
  `cancelled` (Native answers so once the run, or the activity's
  cancellation scope, is cancelled); `can_continue: false` or a 409 aborts it
  with `session_lost` (when the refusal reason indicates session loss) or
  `lease_lost`. Without heartbeats, an activity sees a cancellation when its
  lease is renewed next, so after 30 seconds at the latest;
- `lastHeartbeatCheckpoint()`: the last heartbeat details an earlier
  attempt recorded, for a retry to resume from; see
  [Heartbeat resume](#heartbeat-resume).
- `closeWorkerSession(reason?)`: marks the activity's held worker session to
  close once the callback finishes (and no other activity runs in the
  session), before reporting the attempt's outcome; see
  [Worker sessions](#worker-sessions).

### Confirmation

On Server 3.79.0 and later, a worker with activities declares
`activity_delivery_release_v1`. A poll's answer with `admission_required: true`
only reserves the activity: no attempt has started. The worker posts `admit` with
the attempt, its `lease_owner` and the registration token that polled, and runs the
activity only after the answer `admitted`, with the lease that the answer names. It
sends the same request again while an answer is missing or decides nothing, until the
reservation ends; the Server answers a repeated one with the same attempt. After a
refusal (409) nothing runs here, and the Server offers the activity again as the same
attempt number. A worker that is stopping posts `release` instead.

So a worker that stands still when its poll is answered uses up no attempt
(https://github.com/durable-workflow/sdk-typescript/issues/236). Session activities
arrive without the field and have started.

The worker declares it only if discovery (`GET /api/cluster/info`) has
`activity_delivery_release_v1` version 1.

Outcomes:

- a returned value is encoded and sent to `complete`;
- a thrown `ApplicationFailure` reports its `type`, `message`,
  `non_retryable` and encoded `details`. The `FailureCause`s below it are its
  `causes`, within the limits of `activity_failure_cause_chain` in the
  registration's answer, and not sent without that capability. They end at the
  first the Server would refuse; none is cut. When the Server refuses them
  (409 `activity_failure_causes_reader_unavailable`, 422
  `invalid_activity_failure_causes`) it recorded nothing, and the failure is
  sent again without them. A worker with workflows declares
  `activity_failure_cause_chain_reader`;
- any other `Error` reports its `name` as the type, and a thrown non-error
  reports `TypeScriptActivityFailure`;
- after a `lease_lost` abort nothing is reported, because the Server has
  already closed or reassigned the attempt;
- after a `cancelled` abort, whether the function then throws or returns,
  nothing is reported: Native closed the attempt. The worker reads
  `/status` and, when its `cancellation_acknowledgement` has
  `callback_state: unknown`, posts `acknowledge-cancellation` with the
  receipt's `request_id`, which releases a delivery held for the stop;
- a 409 on `complete` or `fail` (a cancelled run, a stale attempt) is logged
  and dropped. The activity may have been cancelled before the function could
  notice, so the worker then reads `/status` and acknowledges the stop in the
  same way (https://github.com/durable-workflow/sdk-typescript/issues/144). Both
  requests are sent again after every answer that decides nothing, also a 5xx with its own
  reason: Native accepts the acknowledgement after the lease too.

### Heartbeat resume

A worker that declared `activity_heartbeat_resume` gets two more fields in
each activity claim, as the Go, PHP, Python and Rust workers do:
`last_heartbeat_details` and `last_heartbeat_at`. On a retry they carry the
`progress.details` and `heartbeat_at` of the last `ActivityHeartbeatRecorded`
with details that an earlier attempt of the same activity execution
recorded; a heartbeat without details does not replace it. A first attempt,
and a retry whose earlier attempts recorded no details, carry `null` for
both. `ctx.lastHeartbeatCheckpoint()` returns them as an
`ActivityHeartbeatCheckpoint` (`details()`, a fresh copy on each call,
`acknowledgedAt`, the RFC 3339 text as received, and `contractVersion` 1),
or `null`. It throws `ActivityHeartbeatResumeUnavailable` when the claim
carries neither field, as for a local activity, which has no claim (as in Go
and Rust).

The details are plain JSON, as from the Go, PHP and Python SDKs, never a
payload envelope, so no codec or `longs` mode applies. Native records them as
they are. `heartbeatReport` refuses what the next attempt wouldn't get back
as it was: a value that the codec refuses, and a map, bytes, a `bigint` or an
`avroDouble`, which JSON would change. It also refuses details that nest
more than 16 levels, the limit in every SDK, and more bytes than the Server
takes in one request. `ctx.heartbeat()` then rejects before anything is sent,
with a non-retryable `ActivityCodecError`. That also goes for a local activity
and the test environment. The heartbeats of all attempts of a local activity go
to the Server in one completion, so together they may have half of its limit.

A claim whose fields do not hold together is refused before the activity
runs, as in the other SDKs: only one of the two fields, a checkpoint on a
first attempt, details that are not an object or array, a time that is not
RFC 3339, or another namespace or task queue. The worker logs an error and
reports nothing; the lease expires and the Server offers the attempt again.

### Worker sessions

An activity reference configured with `workerSession` (`defineActivity` or
`withActivityOptions`) emits `schedule_activity.worker_session` with
`session_id`, optional `queue`, sorted unique `requirements`, `lease_seconds`
(1 to 86,400, default 120), `ttl_seconds` (1 to 2,592,000, default 1,800),
`max_concurrent_activities` (1 to 1,000, default 1), `create_if_missing`
(`!mustExist`), and `allow_reacquire_after_failure` (`!noReacquire`). Local
activities refuse `workerSession`.

Every worker registers `worker_sessions` (manifest floor 1.18) and
`max_concurrent_worker_sessions`. The option
`workerSessions: { capabilities, maxConcurrentSessions }` adds the labels of what
its machine offers and changes the number (default 10). When an activity claim carries an active `worker_session` owned
by this worker, the worker tracks it, renews its lease once half of `lease_seconds`,
less the second Native's whole-second expiry may cut off, has passed
via `POST /api/worker/sessions/{id}/heartbeat` with `registration_token`,
reports `available_worker_session_slots` on fleet heartbeats, and closes held
sessions via `DELETE /api/worker/sessions/{id}` on `ctx.closeWorkerSession()`
(before reporting the activity outcome) and on graceful shutdown (before
deregistering). Renewals go on while the worker drains, until its last activity
has finished. A claim's session is held from the claim on, even when the attempt
fails before its function runs. `client.workerSessions()` and `client.workerSession(id)` read
session diagnostics from `GET /api/worker-sessions` and
`GET /api/worker-sessions/{id}`.

## Shutdown

Aborting the run signal:

1. aborts the in-flight long polls;
2. lets running workflow tasks finish;
3. waits up to `activityShutdownGraceMs` (default 25 s) for running
   activities, then names those still running in a warning and aborts their
   signals with `worker_shutdown`. An activity
   that then rejects is reported as the retryable `worker_lost` failure Go
   reports, so the Server retries it on another worker;
4. clears the warm run cache and deregisters through
   `/worker/registrations/{id}/deregister` with the registration token.

`run()` settles when all of that is done. It rejects if the outcome of a
finished activity didn't reach the Server.

## Not implemented

These worker-side contracts are not declared, so the Server never routes
their work here:

- the prepared local activity routes and the `prepared_local_activities`
  capabilities, which a scoped or grouped local activity needs; those
  shapes are refused instead (see
  [authoring-model.md](authoring-model.md#local-activities));
- the Avro JSON activity-arguments projection;
- activity-workflow continuations and carried polls.

## Tests

- `test/transport/http.test.ts`: headers, endpoint checks, refusals, the
  response cap, aborts and envelopes.
- `test/transport/external-payload.test.ts`,
  `test/worker/external-payloads.test.ts` and
  `test/integration/external-payloads.integration.ts`: external payloads
  (see [Payloads](payloads.md#tests)).
- `test/transport/avro-json.test.ts`, `test/worker/avro-json.test.ts` and
  `test/integration/avro-json.integration.ts`: Avro JSON payloads (see
  [Payloads](payloads.md#tests)).
- `test/workflow/messages.test.ts`: signals, conditions, updates, queries,
  children, side effects, versions and continue-as-new against the scripted
  Server in `test/workflow/support.ts`, warm and cold, each followed by a
  full cold replay.
- `test/workflow/cancellation.test.ts`: scope checkpoints, delivery at an
  activity, a group, a selection handle and a signal wait, held and released
  deliveries, member admission, and the run's cooperative cancellation, warm
  and cold, each followed by a cold replay of the recorded history.
- `test/workflow/versioning-time-control.test.ts`: `deprecatePatch` against
  markers `patched()` recorded and the reverse, `scheduleOrigin`, history
  budget readings (task figures, fallbacks, frozen results, replay without
  figures, and a recorded side effect that is not a reading), continue-as-new
  target builds, timeout cleanup (the
  marker only on the delivered error, a wrapped or copied error, a return
  during cleanup, a cancellation request) and a child's cleanup allowance.
- `test/workflow/message-streams.test.ts`: messages received once each in
  position order, warm and cold, batches of messages applied while the
  workflow was busy, repeated ids and positions, a continued run's cursor
  checkpoint, the cursors and waits a completion reports, and the names and
  batch sizes refused.
- `test/workflow/validators.test.ts`: update validators declared on the
  definition, approving and rejecting against replayed state, and the
  faults (an async validator, a durable call).
- `test/workflow/waits.test.ts`: several signal and condition waits open at
  once, timed signal waits, signal waits, conditions and a child group as
  race members, conditions in all-groups,
  and the refused wait shapes, warm and cold, each followed by a cold
  replay.
- `test/workflow/local-activities.test.ts`: local activities run through
  the scripted route, warm and cold, each followed by a cold replay that
  never calls the route: a completion followed by more steps in the same
  task, a chain with retries, failures and timeouts that reject with the
  same `ActivityFailure` live and on replay, a local activity after a
  signal, nondeterminism between local and remote activities, a recorded
  local activity without its outcome, the pending call without a route, and
  every refused shape and option.
- `test/workflow/local-activity-order.test.ts`: local activities beside
  conditions that are already true, with something recorded meanwhile, and a
  cancellation before or while one runs.
- `test/workflow/random-local-activities.test.ts`: 1,500 random programs with
  local activities, scopes, shields, signals and cancellations. A replay
  after every task has to do what the workflow did.
- `test/workflow/left-scope.test.ts`: a scope's step that is awaited outside of
  every scope, in another scope and in a shield, with the scope cancelled, the
  run cancelled before, and the worker lost during the delivery.
- `test/worker/local-activities.test.ts`: the worker's side against the fake
  Server: the declared capability, a completed attempt with heartbeats and
  lease renewals, retries with backoff, a non-retryable failure with
  details, a start-to-close timeout, an unregistered activity, and the
  claims abandoned on a refused renewal, a
  run cancellation and shutdown.
- `test/worker/activity-confirmation.test.ts` and
  `test/integration/frozen-worker.integration.ts`: the confirmation of reserved
  activities, and a worker process that is frozen while it polls.
- `test/worker/heartbeat-resume.test.ts`: the declared
  `activity_heartbeat_resume`, the checkpoint a retry reads, `null` on a
  first attempt, a claim without the fields, and the inconsistent claims
  refused before the activity runs.
  `test/integration/heartbeat-resume.integration.ts` runs an activity that
  heartbeats a checkpoint, fails, and resumes from it on its retry against
  a real Native Server.
- `test/worker/worker.test.ts`: the worker against a scripted fake Server
  (`test/worker/fake-server.ts`): the Server's version, registration, heartbeats, stale
  re-registration, warm and cold replay, failure shapes, refusals,
  nondeterminism, decode failures, heartbeat cancellation, update
  validation tasks, the shutdown grace period, the timeout cleanup and
  target-build declarations, protocol 1.21 on a target-build completion and
  its `promoted_build_unavailable` task failure, the history budget figures
  a task carries, a child's cleanup allowance, and the capabilities digest.
- `test/integration/*.integration.ts`: the same worker against a real Native
  Server, run with `npm run test:integration` when `DW_SERVER_URL` is set.
  They cover activities, groups, races, timers, failures, shutdown, the
  client, signals, conditions, queries, updates, children, side effects,
  versions and continue-as-new, cancellation scopes (a checkpointed
  opening; delivery at an activity, a group, a selection handle, a signal
  wait and a scoped child; abandon; a stop acknowledgement) and the run's
  cooperative cancellation, signal and condition waits (several at once,
  timed signal waits, races between waits, children, a child group and a
  timer, and a condition in an all-group), local activities (completions,
  a retry with backoff, a non-retryable failure, a timeout and heartbeats,
  on a warm worker and on one that replays every task cold, without running
  a recorded local activity again), update validators (an approval
  and a rejection against replayed state), patch deprecation, schedule
  origin and history budget readings, continue-as-new on the inherited
  build and the promoted-build refusal, timeout cleanup (completed for a
  run, failed for a child, and the refused start), and the async-ordering corpus scenarios,
  whose recorded histories are then replayed offline under many seeds.
  The CI job `Native Server integration` runs it against Native Server
  3.85.0 (SQLite, pinned by digest) as a service container on every pull
  request and push to `main`.
