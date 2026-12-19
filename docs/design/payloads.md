# Payloads

Every payload on the wire is an envelope. Workflow, activity and client code
only see decoded values; the SDK converts at the wire boundary.

| Envelope | Shape | Meaning |
| --- | --- | --- |
| Inline | `{"codec":"avro","blob":"<base64 Avro frame>"}` | The encoded value itself. |
| External | `{"codec":"avro","external_payload":{…}}` | A reference to the same base64 text, stored by the namespace runtime. |

`toEnvelope`, `fromEnvelope`, `encodeArguments` and `decodeArguments` work
on inline envelopes. `fromEnvelope` refuses an external envelope with
`CodecError` `payload_envelope_unsupported`, because reading one needs a
fetch; the client and the worker resolve external envelopes before they
decode.

## External payloads

The Server advertises the transport as
`worker_protocol.server_capabilities.runtime_external_payload_transport`
and each namespace's policy as `namespace.external_payload_storage` in
`GET /api/cluster/info`. The SDK reads both at most once a minute, as the Go,
PHP and Rust SDKs do. The code is in `src/transport/external-payload.ts` and
uses only `fetch`, `TextEncoder`/`TextDecoder` and Web Crypto
(`crypto.subtle.digest('SHA-256', …)`), so the client entry stays bundleable
for browsers and edge runtimes.

### The reference

A reference has exactly five fields:

```json
{
  "schema": "durable-workflow.v2.runtime-external-payload-reference.v1",
  "reference_id": "ep_01J…",
  "codec": "avro",
  "size_bytes": 4194304,
  "sha256": "0123…"
}
```

`parseExternalPayloadReference` refuses any other shape, an id that is not
`ep_` and a Crockford ULID, a codec other than `avro`, a negative or
fractional size and a digest that is not 64 hex characters, with
`ExternalPayloadError` `external_payload_unsupported`. `isExternalEnvelope`
matches an object with exactly `codec` and `external_payload`.

### Reading

Reading needs no option. Wherever the SDK decodes a payload, an external
envelope is fetched, verified and decoded:

| Side | Payloads |
| --- | --- |
| Client | `result()` (`output_envelope`), `query()` and `update()` answers (`result_envelope`) |
| Worker, workflow tasks | the run's `arguments` and every envelope in the history, including later history pages |
| Worker, query tasks | `workflow_arguments`, `query_arguments` and the history |
| Worker, update validation tasks | `workflow_arguments`, `update_arguments` and the history |
| Worker, activity tasks | `arguments` |

The worker replaces each external envelope in the task with the inline
envelope it stands for before the replay engine runs, so warm runs, cold
replay and the engine's `decodePayload` see the same inline values. The
engine compares decoded values, never envelopes, so a reference and the
bytes it names replay identically.

`Client.resolveExternalPayloads(value)` does the same for a value read some
other way, such as `handle.history()` before an offline `replay`.

A fetch is `GET /api/external-payloads/v1/{reference_id}` with the
reference's codec, size and digest in the `X-Durable-Workflow-Payload-*`
headers, the namespace and the token. It is checked before anything is
decoded:

- the advertised fetch route must be the one this SDK speaks, and the size
  must be within `limits.max_payload_bytes`;
- the answer must be 200 `application/octet-stream`, with the same codec,
  size and digest headers, and a `Content-Length`, when sent, equal to the
  size;
- the body is read with a limit of exactly the reference's size, and its
  length and SHA-256 must match the reference. Any mismatch is
  `external_payload_integrity_mismatch`;
- redirects are never followed and the request is aborted after
  `limits.request_timeout_seconds` (`external_payload_unavailable`,
  retryable).

Fetched blobs are kept in a bounded least-recently-used cache, keyed by
reference id and digest (`externalPayloads.cacheBytes`, default 16 MiB; 0
keeps none), because a worker without a warm run reads the whole history on
every task. Concurrent reads of one reference share a fetch, and a task
fetches at most four references at once. The cache never deletes a stored
object; the runtime owns retention.

A failed read fails the work, not the run:

- a workflow task fails with `ExternalPayloadFailure`, and the Server
  retries it;
- a query is answered with `query_rejected`, and a validation task is
  reported as a worker failure;
- an activity attempt fails with `ExternalPayloadFailure`, non-retryable
  unless the Server's outcome is retryable.

### Writing

Writing is off by default: every payload stays inline, as in Go. The
`externalPayloads` option of `Client` and `Worker` turns it on:

```ts
const client = new Client({ endpoint, token, externalPayloads: { offload: true } });
const worker = new Worker({ endpoint, token, taskQueue, workflows, activities, externalPayloads: { offload: true } });
// Or with a threshold of its own, in place of the namespace's threshold_bytes:
new Client({ endpoint, token, externalPayloads: { thresholdBytes: 64 * 1024 } });
```

For each request the SDK plans which inline payloads to store, then uploads
them, following the Go, PHP and Rust SDKs:

1. A payload larger than the storage maximum
   (`limits.max_payload_bytes` of the transport) is refused with
   `external_payload_oversized`.
2. Every payload larger than the threshold (`thresholdBytes`, or the
   namespace's `threshold_bytes`, or the request limit when the namespace
   names none) or than the per-payload request limit
   (`limits.max_payload_bytes`) is stored.
3. While the JSON body is still over its limit, the largest remaining
   payload is stored too. If none is left, the request is refused with
   `payload_too_large`. The limit is `limits.max_payload_bytes` for client
   requests and activity results, and
   `limits.max_workflow_task_completion_bytes` for a workflow-task
   completion or scope checkpoint.
4. When the namespace has no configured storage and everything fits,
   nothing changes. A payload that must be stored without available storage
   is refused with `external_payload_unavailable`. Nothing falls back to
   inline, and on any refusal every payload keeps its inline envelope.

The body is measured with each stored payload replaced by a reference of its
final size, so nothing is uploaded until the plan fits. Identical blobs in
one request are uploaded once, and the runtime stores identical bytes once
per namespace.

| Side | Payloads that may be stored |
| --- | --- |
| Client | the `input` of `start`, signals, queries and updates; `input` and `signal_input` of `signalWithStart` |
| Worker, activity tasks | the activity `result` |
| Worker, workflow tasks | `complete_workflow.result`; on Native 3.58.0 and later also `complete_update.result`, `record_side_effect.result` and the `arguments` of `schedule_activity`, `start_child_workflow` and `continue_as_new` |

Native stores those command payloads by reference only from 3.58.0
(server#1805), so on an older Server, by its reported `version`, they stay
inline, as Go keeps them. Commands sent through a cancellation-scope
checkpoint follow the same rules as a completion.

An upload is `POST /api/external-payloads/v1` with the blob's base64 text as
an `application/octet-stream` body and its codec, size and SHA-256 in the
declared metadata headers. The receipt must be 201 JSON with the upload
schema and `transport_version: 1`, and its reference must name exactly the
size and digest sent (`invalid_external_payload_receipt` or
`external_payload_integrity_mismatch` otherwise).

A failed upload fails the work it belongs to: a client call throws
`ExternalPayloadError`; a workflow task fails with `ExternalPayloadFailure`
and is retried; an activity attempt fails with `ExternalPayloadFailure`,
retryable when the Server's outcome is.

### Uploads while storage drains

The transport advertises a completion context
(`upload.completion_context`) for a namespace whose storage is draining.
Native admits it only for the current activity lease's `complete` slot
`["result"]`, and refuses other contexts in every storage state.

- An activity result whose upload is refused with `storage_pressure`,
  `storage_state: draining` and `request_admitted: false` is retried once
  with `X-Durable-Workflow-Payload-Completion` set to the exact v1 object
  (`schema`, `kind: activity`, `task_id`, `attempt` (the activity attempt
  id), `lease_owner`, `operation: complete`, `slot: ["result"]`), when the
  advertised context is the v1 shape and its per-lease byte allowance covers
  the blob. Before uploading, the worker checks that the claim's namespace
  is its own.
- A workflow-task upload that meets the same refusal is refused with
  `external_payload_completion_unsupported` (retryable). Native advertises
  no workflow-task completion schema, and the prepared-local-activity v2
  context needs local activities, which this worker does not declare, so a
  context there would only be refused. The task fails and the Server retries
  it once storage admits uploads again.
- Client uploads are new work and keep the ordinary refusal
  (`external_payload_unavailable`, retryable).

### Errors

`ExternalPayloadError` carries `code`, `operation`, the HTTP `status` when
the Server refused, `retryable` and `retryAfterSeconds`. A Server refusal
keeps its typed reason (`external_payload_not_found`,
`external_payload_expired`, `external_payload_unauthorized`,
`external_payload_unavailable`, `external_payload_storage_access_denied`,
`external_payload_storage_binding_unavailable`,
`external_payload_oversized`, `external_payload_unsupported`,
`external_payload_integrity_mismatch`, the namespace quota outcomes and the
completion outcomes) and its `retryable` flag. An untyped refusal is mapped
by status. The SDK adds `external_payload_completion_unsupported`,
`invalid_external_payload_receipt` and `payload_too_large`.

### Left out

- Provider-specific `external_storage` envelopes and direct provider
  adapters. The remote boundary does not accept them, and the Server leaves
  direct adapters disabled by default. An `external_storage` envelope is
  refused like any other unknown envelope when it is decoded.
- Query results stay inline: Native resolves a query result reference only
  for a protected frame, and this SDK sends no protected frames.
- Failure `details`, heartbeat `details`, schedule inputs and
  `signal_external_workflow` arguments stay inline, as in Go: Native's
  reference resolution covers only the payloads listed under Writing.
- A local activity's `record_local_activity` `arguments`, `result` and
  `failure_details` stay inline. Native accepts references for the
  arguments and result, and this SDK does not store them. A recorded
  reference in a local activity's history events is resolved like any
  other before replay.

## Avro JSON payloads

Native can also take and give payloads as Avro JSON
(`{"codec":"avro-json","value":<datum>}`, server#1598): the same Value
schema written as JSON instead of base64 Avro. Native turns it off by
default and enables each route with its own startup switch
(`DW_AVRO_JSON_*_ENABLED`). The default `GET /api/cluster/info` advertises
none of them, so a Server with the default configuration only ever sees
binary from this SDK.

The `avroJson: true` option of the client and the worker (on
`HttpTransport`) opts in, as Go and Rust do. It is off by default.

### Discovery

The transport reads `GET /api/cluster/info` before the first request it
could convert and again after a minute. A route converts only when:

- the Server is newer than Native 3.56.0, which stored Avro JSON maps in
  UTF-8 key order rather than in the order sent, so a map could replay in
  another order than workflow code first saw;
- its ingress member under the top-level `capabilities` is exactly
  `{"supported": true, "version": 1}`.

A worker with workflows also lists `avro_json_workflow_task_responses_v2` at
registration when `worker_protocol.server_capabilities` advertises it
exactly as `{"supported": true, "version": 2}` (the descriptor that
promises maps in stored order). A Server with only the version 1 descriptor
gets binary workflow-task responses.

### What converts

| Route | Member | Payloads sent as Avro JSON |
| --- | --- | --- |
| signal, selected-run signal | `avro_json_signal_input_v1`, `avro_json_selected_run_signal_input_v1` | `input`, only with a `request_id` |
| signal-with-start | `avro_json_signal_with_start_input_v1` | `signal_input`, with a `request_id`; the start `input` stays binary |
| update | `avro_json_update_input_v1` | `input`, with a `request_id` |
| message stream append | `avro_json_message_stream_input_v1` | `input`, with a `message_id` |
| activity complete, fail, heartbeat | `avro_json_activity_worker_input_v1` | `result`, `failure.details`, `details` |
| workflow-task complete and scope checkpoint | `avro_json_workflow_worker_input_v1` | the payload members of `complete_workflow`, `schedule_activity`, `start_child_workflow`, `continue_as_new`, `complete_update`, `record_side_effect`, `record_local_activity`, `start_service_operation`, `upsert_memo` and `signal_external_workflow` |
| query-task complete | `avro_json_workflow_worker_input_v1` | `result_envelope` |

Only an exact inline binary envelope converts. An external reference, a
frame the codec refuses and a datum longer than the Server's
`max_payload_bytes` stay binary, and a converted body longer than the
Server's limit (the workflow-task completion limit for workflow commands)
is sent binary unless the binary body was already over it. A key is
required on signals and updates so that a retry in either encoding returns
the first receipt.

Native answers `422` `unsupported_payload_codec` (or a `validation_failed`
whose message starts with it) when the answering instance has the switch
off. It wrote nothing, so the transport resends the same request as binary
and keeps that route binary until the next discovery read.

### Answers

Every answer is read as JSON text, and each `{"codec":"avro-json",…}`
envelope in it is turned back into the binary envelope of the same bytes
before anything parses it. The rest of the SDK, the engine, replay and
history checks only ever see binary. The conversion works on the text
rather than on parsed objects because `JSON.parse` moves integer-like keys
to the front, and each map must keep the order the Server stored. A datum
that is not one valid Value makes the answer a `TransportError`
`invalid_response`.

External payloads and Avro JSON work together: the offload plan runs on the
binary body first, references stay references, and only the inline
envelopes left are converted.

### Left out

- The activity-arguments projection (`avro_json_activity_arguments_v1` and
  `v2`). Native gives it only to a worker that declares provisional
  activity delivery (`activity_delivery_release_v1`), which this SDK does
  not. Activity tasks arrive binary; an Avro JSON envelope in any answer
  is still read.
- Signals sent with `handle.signal` carry no `request_id`, so they stay
  binary. Signal-with-start and updates carry one and convert.
- The start input, query inputs and schedule inputs have no Avro JSON
  route on the Server and stay binary.
- A strict mode that refuses instead of falling back to binary is not
  exposed.

## Tests

- `test/transport/external-payload.test.ts`: reference and envelope
  validation, the policy, fetch headers and verification, typed outcomes,
  the cache, the offload plan and its refusals, upload receipts, and the
  draining retry for activity results and its refusal for workflow tasks.
- `test/client/external-payloads.test.ts`: client inputs stored by
  reference, results, query and update answers read back, a tampered
  result refused, and `resolveExternalPayloads`.
- `test/worker/external-payloads.test.ts`: activity arguments read and
  results stored, workflow arguments and history references replayed warm
  and cold, command payloads stored by Server version, and a query task
  read by reference.
- `test/integration/external-payloads.integration.ts`: against a real
  Native Server, in a namespace of its own with the local storage driver
  and a 1 KiB threshold, a workflow input, a signal, a query and an update
  input, activity arguments and results, an update result and the workflow
  result go over the threshold and are recorded by reference; the client
  reads them back, a cold worker replays them, and the recorded history
  replays offline after `resolveExternalPayloads`.
- `test/transport/avro-json.test.ts`: the routes and their keys, request
  bodies (map order, copies, what stays binary, the payload limit and the
  budget), answers turned back into binary on raw text (integer-like keys,
  member order, strings and lookalikes, malformed text, nesting, an invalid
  datum), the `422` refusals, discovery gating by version and descriptor,
  its cache and refusals, and the transport end to end with the fallback.
- `test/worker/avro-json.test.ts`: the registration flag (and when it is
  not sent), Avro JSON task payloads decoded, commands and activity results
  sent as Avro JSON, and a refused completion resent binary.
- `test/integration/avro-json.integration.ts`: against a Native Server
  started with the `DW_AVRO_JSON_*` switches (`DW_AVRO_JSON_SERVER_URL`,
  skipped when the members are not advertised), a client and a worker
  opted in run a workflow with a signal-with-start, an update, a query, a
  side effect and an activity, with maps that have integer-like keys and
  non-ASCII text. A fetch spy shows Avro JSON in the signal input, the
  update input, the activity result, the workflow commands, the query
  result and the workflow-task responses, and binary in the start input; a
  binary client reads the same result, the stored history has no Avro JSON,
  and it replays offline unchanged.
