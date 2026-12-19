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
| `client.start(workflow, options)` | `POST /workflows` | `workflow_id`, `workflow_type`, `task_queue`, Avro `input`, optional timeouts, `duplicate_policy` and `business_key`. The handle is bound to the returned `run_id`; `startOutcome` reports `started_new` or `returned_existing_active`. |
| `handle.describe()` | `GET /workflows/{id}[/runs/{runId}]` | A `WorkflowDescription` with the whole answer in `raw`. |
| `handle.result()` | describe, polled | Every 250 ms by default, as Go does; Native has no blocking result read. |
| `handle.signal(ref, ...args)` | `POST …/signal/{name}` | Avro `input` of the argument list. |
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
  `status` and `closedReason`.
- A query with no handler (`rejected_unknown_query`) or a throwing handler
  (`query_rejected`): `WorkflowQueryFailedError`.
- An update whose handler failed, or that the Server rejected (for example
  `invalid_update_arguments`): `WorkflowUpdateFailedError` with the failure
  message and `reason`.
- Any other refusal is the transport's `ServerError`.

## Not implemented

Signal-with-start, workflow listing, schedules, message streams,
update validation and the Avro JSON payload transport.
