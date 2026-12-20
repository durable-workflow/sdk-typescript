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
| `client.start(workflow, options)` | `POST /workflows` | `workflow_id`, `workflow_type`, `task_queue`, Avro `input`, optional timeouts, `duplicate_policy` (Native's default is `fail`, which refuses a second start of an open workflow id with `409 instance_already_started`; `use-existing` returns the open run), `business_key`, `memo` and `search_attributes` (plain JSON objects; each search attribute must be registered in the namespace). The handle is bound to the returned `run_id`; `startOutcome` reports `started_new` or `returned_existing_active`. |
| `client.signalWithStart(workflow, signal, options)` | `POST /workflows/{id}/signal-with-start/{name}` | The start fields plus `signal_input`, `request_id` (random unless given) and `closed_run_policy`. Starts the workflow or reuses its open run and admits the signal in one transaction. Returns the handle and a receipt with `startOutcome`, `commandId`, `requestId`, `retained` and `closedRunId`. Needs `capabilities.signal_with_start`. |
| `client.createSchedule(options)` | `POST /schedules` | `spec` (`cron_expressions`, `intervals` as `PT<n>S`, `timezone`), `action` (`workflow_type`, `task_queue`, Avro `input`, timeouts), `overlap_policy`, `jitter_seconds`, `max_runs`, `memo`, `search_attributes`, `note`, `paused`. Returns a `ScheduleHandle`. |
| `client.listWorkflows(options)`, `client.workflows(options)` | `GET /workflows` | Filters `query` (a visibility query over run fields and registered search attributes, or a plain term matched against workflow ids and business keys), `workflow_type` and `status` (`running`, `completed`, `failed`, `cancelled`, `terminated`); paging with `page_size` (1 to 200, Native's default 50) and `next_page_token`. Returns `{ workflows, nextPageToken }`, one `WorkflowSummary` per run (workflow and run id, type, business key, task queue, status and bucket, terminal flag, build id, start and close times, search attributes, and the whole entry in `raw`). `workflows()` is an async iterator that reads the next page when the loop reaches it. Options are checked before sending; an answer whose entries, `workflow_count` or token don't hold together is a `ServerError` with reason `invalid_workflow_list`, as in the Go client. |
| `client.scheduleHandle(id)`, `client.listSchedules(options)` | `GET /schedules` | Filters `status`, `workflow_type`, `query`; paging with `page_size` and `next_page_token`. |
| `schedule.describe()`, `update()`, `pause()`, `resume()`, `trigger()`, `backfill()`, `delete()` | `GET`, `PUT`, `DELETE /schedules/{id}`, `POST …/pause`, `…/resume`, `…/trigger`, `…/backfill` | `describe` returns a `ScheduleDescription` with the whole answer in `raw`. |
| `handle.describe()` | `GET /workflows/{id}[/runs/{runId}]` | A `WorkflowDescription` with the whole answer in `raw`. |
| `handle.result()` | describe, polled | Every 250 ms by default, as Go does; Native has no blocking result read. |
| `handle.signal(ref, ...args)`, `handle.signalWithOptions(ref, args, { requestId, signal })` | `POST …/signal/{name}` | Avro `input` of the argument list and a `request_id`: random (`sdk-typescript-<uuid>`) unless given. Resending the same key with the same signal, arguments and run target admits the signal once, even after the run continued as new; the receipt has `commandId`, `runId`, `requestId`, `retained` and `intentVerified`. The same key with another signal is a `ServerError` (409, `request_id_conflict`). A key is checked before sending: non-blank, at most 255 characters, and not starting with `workflow-signal:` or `dw-bridge:`, which Native reserves. Signal-with-start and update keys are checked the same way (update keys may start with `workflow-signal:`). |
| `handle.query(ref, ...args)` | `POST …/query/{name}` | Blocks until a worker answers; decodes `result_envelope`. |
| `handle.update(ref, args, options)` | `POST …/update/{name}` with `wait_for: completed`, then `GET /workflows/{id}/updates/{updateId}?wait_for=completed` | A random `request_id` unless one is given; resending the same key returns the original outcome. |
| `handle.cancel(reason)` | `POST …/cancel` | Native closes the run as cancelled and cancels its open activities and timers. |
| `handle.requestCancellation(reason, { cleanupTimeoutSeconds })` | `POST …/request-cancellation` | Cooperative: the workflow observes a `CancelledError` at its current await, may clean up, and then closes as cancelled. Returns the `requestId` and whether it joined an earlier request (`duplicate`). |
| `handle.terminate(reason)` | `POST …/terminate` | |
| `handle.history()` | `GET /workflows/{id}/runs/{runId}/history` | Follows `next_page_token`. |

A handle without a run id targets the current run through the instance
routes. A handle with one uses the run routes, which Native refuses with
`historical_run_command_rejected` once that run is no longer current.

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
  with `timeoutKind` set to `execution_timeout` or `run_timeout`.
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

Schedule history and message streams.
