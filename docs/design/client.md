# Client

`Client` is the control-plane API (version 2) for starting workflows and
working with them through a `WorkflowHandle`. Like the worker it uses only
the global `fetch` and Web APIs, and it imports nothing from the worker or
the replay engine beyond reference types, so it bundles cleanly for edge
runtimes.

```ts
const client = new Client({ endpoint, token, namespace: 'default' });
const handle = await client.start(fulfil, { workflowId: 'order-42', taskQueue: 'orders', args: ['order-42', 1999] });
await handle.signal(approve, 'alice');
const status = await handle.query(currentStatus);
const total = await handle.update(addItem, ['sku-9']);
const result = await handle.result();
```

## Routes

| Method | Route | Notes |
| --- | --- | --- |
| `client.start(workflow, options)` | `POST /workflows` | `workflow_id`, `workflow_type`, `task_queue`, Avro `input`, optional timeouts, `duplicate_policy` (Native's default is `fail`, which refuses a second start of an open workflow id with `409 instance_already_started`; `use-existing` returns the open run), `business_key`, `memo` and `search_attributes` (plain JSON objects; each search attribute must be registered in the namespace), and `timeout_cleanup_seconds` (1 to 86,400, shorter than each timeout that is set, and needing one of them; checked before sending). The handle is bound to the returned `run_id`; `startOutcome` reports `started_new` or `returned_existing_active`. Native refuses a cleanup allowance when no live worker on the task queue advertises timeout cleanup (`422 timeout_cleanup_not_supported`), which is a `TimeoutCleanupNotSupportedError` (a `ServerError`) naming the `taskQueue`; nothing was started. |
| `client.signalWithStart(workflow, signal, options)` | `POST /workflows/{id}/signal-with-start/{name}` | The start fields plus `signal_input`, `request_id` (random unless given) and `closed_run_policy`. Starts the workflow or reuses its open run and admits the signal in one transaction. Returns the handle and a receipt with `startOutcome`, `commandId`, `requestId`, `retained` and `closedRunId`. |
| `client.createSchedule(options)` | `POST /schedules` | `spec` (`cron_expressions`, `intervals` as `PT<n>S`, `timezone`), `action` (`workflow_type`, `task_queue`, Avro `input`, timeouts), `overlap_policy`, `jitter_seconds`, `max_runs`, `memo`, `search_attributes`, `note`, `paused`. Returns a `ScheduleHandle`. |
| `client.listWorkflows(options)`, `client.workflows(options)` | `GET /workflows` | Filters `query` (a visibility query over run fields and registered search attributes, or a plain term matched against workflow ids and business keys), `workflow_type` and `status` (`running`, `completed`, `failed`, `cancelled`, `terminated`); paging with `page_size` (1 to 200, Native's default 50) and `next_page_token`. Returns `{ workflows, nextPageToken }`, one `WorkflowSummary` per run (workflow and run id, type, business key, task queue, status and bucket, terminal flag, build id, start and close times, search attributes, and the whole entry in `raw`). `workflows()` is an async iterator that reads the next page when the loop reaches it. Options are checked before sending; an answer whose entries, `workflow_count` or token don't hold together is a `ServerError` with reason `invalid_workflow_list`, as in the Go client. |
| `client.scheduleHandle(id)`, `client.listSchedules(options)` | `GET /schedules` | Filters `status`, `workflow_type`, `query`; paging with `page_size` and `next_page_token`. |
| `schedule.describe()`, `update()`, `pause()`, `resume()`, `trigger()`, `backfill()`, `delete()` | `GET`, `PUT`, `DELETE /schedules/{id}`, `POST …/pause`, `…/resume`, `…/trigger`, `…/backfill` | `describe` returns a `ScheduleDescription` with the whole answer in `raw`. |
| `schedule.historyPage(options)`, `schedule.history(options)` | `GET /schedules/{id}/history` | The audit history: one page (`pageSize` 1 to 500, `afterSequence`), or an async iterator over all of it. |
| `client.listNamespaces()`, `client.describeNamespace(name)` | `GET /namespaces`, `GET /namespaces/{name}` | `NamespaceDescription`s with `name`, `description`, `retentionDays`, `status`, timestamps, `externalPayloadStorage`, the activity timeout default, the workflow timeout maxima and the whole answer in `raw`. An unknown name is a `ServerError` (404, `namespace_not_found`). |
| `client.createNamespace(name, options)`, `client.updateNamespace(name, options)` | `POST /namespaces`, `PUT /namespaces/{name}` | `description`, `retention_days` (30 for a new namespace), `default_activity_start_to_close_timeout_seconds`, `max_workflow_execution_timeout_seconds` and `max_workflow_run_timeout_seconds`. Create and update send only the timeouts given: `null` restores the Server default of 3,600 seconds for the activity timeout and clears a maximum. Numbers are checked before sending. Same names and semantics as the PHP and Python clients. |
| `client.deleteNamespace(name)` | `DELETE /namespaces/{name}` | Deletes the namespace and every record in it, open runs included. Native does not exempt `default`. The answer has status `deleted` and the counts in `deleted`. |
| `client.setNamespaceExternalStorage(name, options)` | `PUT /namespaces/{name}/external-storage` | `driver`, `enabled` (default `true`), `threshold_bytes` and `config`, sent as given. Native accepts `local` and refuses another driver (422, `development_external_storage_driver_unqualified`). |
| `handle.describe()` | `GET /workflows/{id}[/runs/{runId}]` | A `WorkflowDescription` with the whole answer in `raw`. |
| `handle.result({ timeoutMs, pollIntervalMs, signal })` | describe, polled | After 50 ms, then each time after 1.5 times the last pause, up to 500 ms or `pollIntervalMs`; Native has no blocking result read. After 5 and 30 seconds, and shortly before `timeoutMs`, it reads `GET /task-queues/{queue}` once to see whether a worker can take the run's next task ([.github#921](https://github.com/durable-workflow/.github/issues/921)). A read without an answer within 30 seconds, or with 429, 502, 503 or 504, is repeated after 250 ms, doubling to 4 seconds, until `timeoutMs` is over or for 5 minutes ([.github#928](https://github.com/durable-workflow/.github/issues/928)). |
| `handle.workflowStreams()`, `handle.workflowStream(name).describe()` | `GET /workflows/{id}/runs/{runId}/streams[/{name}]` | `WorkflowStreamDescription`s with status (`open`, `closed`, `errored`), offsets, backlog and the whole answer in `raw`. Without a run id in the handle, the stream handle takes the current run at its first request and keeps it. |
| `stream.read({ from, maxItems, waitSeconds })`, `stream.items({ from })` | `GET …/streams/{name}/items` | One page, or every item until the stream ends, with waits of 10 seconds. A stream that hasn't begun is asked for again. After an empty read, `items` looks whether the run has closed, and after its last items it ends. Aborting the signal cancels the request. |
| `stream.append(items, { maxPendingItems })`, `stream.close()`, `stream.fail(reason)` | `POST …/streams/{name}/items`, `…/close` | Up to 500 items with `origin: external` and their own `idempotency_key`. Native refuses `payload_reference` (422 for a string, 501 for an object), so items are always inline. |
| `handle.appendMessage(stream, messageId, ...args)`, `handle.appendMessageWithOptions(stream, messageId, args, { signal })` | `POST /workflows/{id}/message-streams/{stream}/messages` | `{ message_id, input }`, the Avro envelope of the argument list, always inline (Native answers 501 `message_stream_external_payload_unavailable` for an external reference). Native assigns the next position and delivers the message to the current run (202). The `MessageAppendReceipt` has `accepted`, `duplicate`, `outcome`, `streamName`, `messageId`, `position`, `cursorPosition` and `runId`. The same message id with the same arguments answers its original position with `duplicate: true` and delivers nothing; with other arguments it is a `ServerError` (409, `message_identity_conflict`). A closed run is a 409 `run_not_active`, an unknown workflow a 404. The stream name (1 to 128) and message id (1 to 191) of `[A-Za-z0-9._:-]` are checked before sending. |
| `handle.signal(ref, ...args)`, `handle.signalWithOptions(ref, args, { requestId, signal })` | `POST …/signal/{name}` | Avro `input` of the argument list and a `request_id`: random (`sdk-typescript-<uuid>`) unless given. Resending the same key with the same signal, arguments and run target admits the signal once, even after the run continued as new; the receipt has `commandId`, `runId`, `requestId`, `retained` and `intentVerified`. The same key with another signal is a `ServerError` (409, `request_id_conflict`). A key is checked before sending: non-blank, at most 255 characters, and not starting with `workflow-signal:` or `dw-bridge:`, which Native reserves. Signal-with-start and update keys are checked the same way (update keys may start with `workflow-signal:`). |
| `handle.query(ref, ...args)` | `POST …/query/{name}` | Blocks until a worker answers; decodes `result_envelope`. |
| `handle.update(ref, args, options)` | `POST …/update/{name}` with `wait_for: completed`, then `GET /workflows/{id}/updates/{updateId}?wait_for=completed` | A random `request_id` unless one is given; resending the same key returns the original outcome. |
| `handle.cancel(reason, { cleanupTimeoutSeconds })` | `POST …/cancel` | The workflow observes a `CancelledError` at its current await, may clean up, and then closes as cancelled. Returns the `requestId`, whether it joined an earlier request (`duplicate`), and whether the run closed at once because no worker had begun it (`closed`; `cancellation_request` is `null` then). |
| `handle.terminate(reason)` | `POST …/terminate` | Native closes the run at once. |
| `handle.history()` | `GET /workflows/{id}/runs/{runId}/history` | Follows `next_page_token`. |
| `handle.redrive({ requestId, signal })` | `POST /workflows/{id}/runs/{runId}/redrive` | Needs a handle with a run id. Optional `request_id` (non-blank, at most 191 characters, checked before sending). Continues the failed run in a new run that reuses its completed steps and runs the failed activity again. Returns a `RedriveReceipt` with `sourceRunId`, `runId`, `resumeStepSequence`, `taskId` and a `handle` on the new run. A run already redriven answers with its new run and `taskId: null`. Refusals are `ServerError` with Native's reason, for example `run_not_failed`, `workflow_definition_unavailable_or_changed`, `unrecorded_failure_boundary`, `service_redrive_history_not_qualified` or `request_id_already_used` (409), and `run_not_found` (404). An accepted answer that doesn't name a new run of the requested run is a `TransportError` (`invalid_response`). See [Redrive](#redrive). |
| `handle.repair({ signal })` | `POST /workflows/{id}[/runs/{runId}]/repair` | An empty body. Returns a `RepairReceipt` with `runId`, `commandId`, `commandSequence`, `outcome` (`repair_dispatched` or `repair_not_needed`) and Native's `definitionRouting`. A closed run is refused with `run_not_active` (409; Native records the refused command), a run that is no longer current with `historical_run_command_rejected` (409), and an unknown workflow with `instance_not_found` (404). |

A handle without a run id targets the current run through the instance
routes. A handle with one uses the run routes, which Native refuses with
`historical_run_command_rejected` once that run is no longer current.

## Redrive

Native redrives a failed run only when it can prove the workers would replay
the same definition. At start it records the definition fingerprint the
workers on the task queue agree on (`workflow_definition_fingerprint`, with
source `worker`); at redrive it compares that with the fingerprint the live
workers register now (in the run's build, or the unversioned workers). A
TypeScript worker registers `revision:v1:<revision>` for each workflow
defined with `defineWorkflow(name, run, { revision })`, the same fingerprint
a Go worker registers for the same `WorkflowRegistrationOptions.Revision`.
A workflow without a revision registers none, and Native refuses to redrive
its runs (`workflow_definition_unavailable_or_changed`), as it refuses a run
whose workers now register another revision.

The failed step must be the failure or timeout of an activity that the workflow let escape, as is
or wrapped through `Error.cause`: the worker names its `failed_step_sequence`
and `failed_activity_execution_id` on `fail_workflow`, and Native records
them on `WorkflowFailed` when that activity's end is the run's last event.
A failure in workflow code records no boundary (`unrecorded_failure_boundary`).
Native also refuses a run that applied a signal or update, completed a child
workflow, or upserted memo or search attributes before it failed
(`service_redrive_history_not_qualified`, `unsupported_visibility_metadata`).
`handle.describe()` reports Native's decision before you try, in
`raw.actions.can_redrive` and `raw.actions.redrive_blocked_reason`.

## Results and errors

- `completed`: `output_envelope` decoded with the client's `longs` mode.
- `completed` with `closed_reason: continued`: the chain is followed to the
  current run, unless `followContinueAsNew: false`, which throws
  `WorkflowContinuedAsNewError`.
- `failed`: `WorkflowFailedError` with the recorded message, `failureType`
  (the workflow's `ApplicationFailure` type or error name), `nonRetryable`
  and the raw `failure` object.
- `cancelled`, `terminated` or timed out: `WorkflowClosedError` with
  `status` and `closedReason`. Native reports a timed-out run as `failed`
  with `closed_reason: timed_out` and the timeout kind as `failure.reason`;
  the client throws `WorkflowClosedError` for it, not `WorkflowFailedError`,
  with `timeoutKind` set to `execution_timeout` or `run_timeout`. A cancelled
  run whose cleanup failed has `closedReason` `cleanup_failed`, and
  `cleanupFailure` with the type and message of the error. A `closedReason`
  that the SDK doesn't know is passed on as it is.
- A query with no handler (`rejected_unknown_query`) or a throwing handler
  (`query_rejected`): `WorkflowQueryFailedError`.
- An update whose handler failed, or that the Server rejected (for example
  `invalid_update_arguments`): `WorkflowUpdateFailedError` with the failure
  message and `reason`.
- An external payload that cannot be stored, fetched or verified:
  `ExternalPayloadError`.
- Any other refusal is the transport's `ServerError`.

## External payloads

A result, query answer or update answer stored by reference
(`{"codec":"avro","external_payload":…}`) is fetched from
`/api/external-payloads/v1/{reference_id}`, checked against the reference's
size and SHA-256 with Web Crypto, and then decoded. With
`externalPayloads: { offload: true }` (or a `thresholdBytes`), the inputs of
`start`, `signalWithStart`, signals, queries and updates follow the
namespace storage policy: large ones are uploaded and sent as references,
and a request that cannot be sent is refused before anything goes out.
Offloading is off by default. `client.resolveExternalPayloads(value)`
inlines the references in any other value, such as a history read for an
offline replay. Failures are `ExternalPayloadError` with a stable `code`.
[Payloads](payloads.md) has the rules.

## Avro JSON payloads

With `avroJson: true`, the signal input, the signal-with-start signal input
and the update input go as Avro JSON (`{"codec":"avro-json","value":…}`)
when the Server advertises the route, and Avro JSON in answers is read back
as binary. Native turns these routes off by default, so without its
`DW_AVRO_JSON_*` switches everything stays binary. A route the answering
instance refuses with `unsupported_payload_codec` is resent binary.
[Payloads](payloads.md#avro-json-payloads) has the rules.

## Not implemented

Repair's `retry_task_id` (advancing a
workflow task's fault backoff, `targeted_workflow_retry_repair`), which no
other SDK sends either.
