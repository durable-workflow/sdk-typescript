# Shared conformance fixtures

The Durable Workflow SDKs share conformance suites in
[durable-workflow/.github `conformance/`](https://github.com/durable-workflow/.github/tree/main/conformance).
This SDK vendors the offline fixtures it runs into `fixtures/`, each pinned
to a commit with its SHA-256 in `fixtures/manifest.json`
(`npm run fixtures:verify` checks them; `scripts/refresh-fixtures.ts` moves
them). `npm test` runs every suite marked `pass` below. Suites that need a
running Server are run against one elsewhere, as noted. The live suites run
the published npm release, `@durable-workflow/sdk@0.6.1`, installed with
`scripts/conformance/install.sh npm:0.6.1`, and their 0.6.1 receipts are in
[`conformance/receipts/0.6.1`](../../conformance/receipts/0.6.1). The 0.6.0, 0.5.8, 0.5.7, 0.5.6, 0.5.5, 0.5.4, 0.5.3, 0.5.2, 0.5.1, 0.5.0, 0.4.9, 0.4.8, 0.4.7, 0.4.6, 0.4.5, 0.4.4, 0.4.3, 0.4.2, 0.4.1, 0.4.0, 0.3.0,
0.2.1, 0.2.0, 0.1.2 and 0.1.1 receipts stay in [`conformance/receipts/0.6.0`](../../conformance/receipts/0.6.0),
[`conformance/receipts/0.5.8`](../../conformance/receipts/0.5.8),
[`conformance/receipts/0.5.7`](../../conformance/receipts/0.5.7),
[`conformance/receipts/0.5.6`](../../conformance/receipts/0.5.6),
[`conformance/receipts/0.5.5`](../../conformance/receipts/0.5.5),
[`conformance/receipts/0.5.4`](../../conformance/receipts/0.5.4),
[`conformance/receipts/0.5.3`](../../conformance/receipts/0.5.3),
[`conformance/receipts/0.5.2`](../../conformance/receipts/0.5.2),
[`conformance/receipts/0.5.1`](../../conformance/receipts/0.5.1),
[`conformance/receipts/0.5.0`](../../conformance/receipts/0.5.0),
[`conformance/receipts/0.4.9`](../../conformance/receipts/0.4.9),
[`conformance/receipts/0.4.8`](../../conformance/receipts/0.4.8),
[`conformance/receipts/0.4.7`](../../conformance/receipts/0.4.7),
[`conformance/receipts/0.4.6`](../../conformance/receipts/0.4.6),
[`conformance/receipts/0.4.5`](../../conformance/receipts/0.4.5),
[`conformance/receipts/0.4.4`](../../conformance/receipts/0.4.4),
[`conformance/receipts/0.4.3`](../../conformance/receipts/0.4.3),
[`conformance/receipts/0.4.2`](../../conformance/receipts/0.4.2),
[`conformance/receipts/0.4.1`](../../conformance/receipts/0.4.1),
[`conformance/receipts/0.4.0`](../../conformance/receipts/0.4.0),
[`conformance/receipts/0.3.0`](../../conformance/receipts/0.3.0),
[`conformance/receipts/0.2.1`](../../conformance/receipts/0.2.1),
[`conformance/receipts/0.2.0`](../../conformance/receipts/0.2.0),
[`conformance/receipts/0.1.2`](../../conformance/receipts/0.1.2)
and [`conformance/receipts/0.1.1`](../../conformance/receipts/0.1.1).

## Status per suite

| Suite | TypeScript | Where, or why |
| --- | --- | --- |
| `argument-comparison` | pass | `cases-v1.json`, in both directions: `test/workflow/argument-comparison.test.ts`, which also replays a run recorded on Server 3.75.0 with changed arguments. |
| `async-ordering` | pass | `test/workflow/corpus.test.ts` runs every scenario turn by turn, warm and cold, and each upgrade; `test/workflow/randomized-replay.test.ts` and `test/workflow/unhandled-rejection.test.ts` replay the same corpus. See [authoring-model.md](authoring-model.md). |
| `cancellation` | not applicable | The fixtures record how published Temporal, Restate and DBOS releases behave under cancellation, with Python workers on each engine. They compare other engines and run no Durable Workflow SDK. |
| `command-keys` | pass | `test/integration/command-keys.integration.ts` loses the Server's complete answer to a committed signal, update and signal-with-start, as the shared proxy does, and sends each again under its `requestId`: one admission each, the first outcome, and 409 `request_id_conflict` for the key with other arguments. `client.start` sends no key: sent again, it finds its run by the workflow id (409, or `duplicatePolicy: 'use-existing'`). |
| `cross-release-replay` | pass | `scripts/conformance/release_replay/` on Native 3.68.0. 0.1.1 recorded the first TypeScript set: the six shared families and the reorder-after-restart control, each resumed by a new process after its checkpoint and replayed offline. 0.1.2 recorded its set the same way with predecessor 0.1.1, and the release comparison passed in both directions: each release replayed the other's exports offline to the same results, resumed the other's runs after the checkpoint to the same decisions and terminal results, and reported the same reorder divergence live and offline. 0.2.0 did the same with predecessor 0.1.2, 0.2.1 with predecessor 0.2.0, 0.3.0 with predecessor 0.2.1, 0.4.0 with predecessor 0.3.0, 0.4.1 with predecessor 0.4.0, 0.4.2 with predecessor 0.4.1, 0.4.3 with predecessor 0.4.2, 0.4.4 with predecessor 0.4.3, 0.4.5 with predecessor 0.4.4, 0.4.6 with predecessor 0.4.5, 0.4.7 with predecessor 0.4.6, 0.4.8 with predecessor 0.4.7, 0.4.9 with predecessor 0.4.8, 0.5.0 with predecessor 0.4.9, 0.5.1 with predecessor 0.5.0, 0.5.2 with predecessor 0.5.1, 0.5.3 with predecessor 0.5.2, 0.5.4 with predecessor 0.5.3, 0.5.5 with predecessor 0.5.4, 0.5.6 with predecessor 0.5.5, 0.5.7 with predecessor 0.5.6, 0.5.8 with predecessor 0.5.7, 0.6.0 with predecessor 0.5.8, and 0.6.1 with predecessor 0.6.0; each one's decision records equal its predecessor's case for case. The sets are retained in `.github` at `sets/typescript/durable-workflow-sdk/<version>/sqlite` (`rollback_window.previous_stable_releases: 1`). |
| `failures` | pass | `failure-envelope-v1.json`: `test/conformance/failures.test.ts`. The installed pairwise matrix (`failures/pairwise`) passes all 8 TypeScript directions on Native 3.69.0 with the npm release, and all 20 directions of the five SDKs; see [below](#failures-installed-pairwise-matrix). `activity-failure-causes-v1.json`: `test/conformance/failure-causes.test.ts`, and the cross-SDK matrix (`failures/causes`) runs `scripts/conformance/activity_failure_causes/adapter.ts`. |
| `lifecycle` | pass | All 7 cells of `worker-lifecycle-v1.json` pass on Native 3.68.0 with the npm release, and `check_receipts.py` accepts the receipt: `scripts/conformance/worker_lifecycle/`, run by the `worker-lifecycle` workflow. See [below](#lifecycle-worker-lifecycle-v1json). |
| `parallel-groups` | pass | `fixtures-v1.json`: `test/conformance/parallel-groups.test.ts`. |
| `payload-protection` | refused | This SDK sends no protected frames and has no protection reader ([payloads.md](payloads.md)). A frame with the ProtectedValue fingerprint `0ba70c3fd6c311ca` is refused with `CodecError` `payload_envelope_unsupported` and never decoded as a plain value: `test/conformance/payload-protection.test.ts`. |
| `payloads` | pass, and not supported | `go-php-map-echo-v1.json`, `php-rust-empty-collections-v1.json` and `avro-json-value-v1.json`: `test/conformance/payloads.test.ts`; `avro-json-value-v2.json`: `test/codec/avro-json.test.ts`. `payload-decode-recovery-v1.json` runs against Native 3.68.0 with `scripts/conformance/decode_recovery/`: `update_input` and `external_payload` pass, and the three map-payload cases are not supported, because TypeScript binds no payload type; see [below](#payloads-payload-decode-recovery-v1json). |
| `polyglot` | pass | Cross-SDK workflows on a standalone Server, run in `.github` `conformance/polyglot` with the npm release the tuple pins: all 12 TypeScript directions pass on Native 3.73.0 with Go, PHP, Python and Rust. |
| `replay-clock` | pass | All six vector files, read with `ctx.now()` at a date's milliseconds: `test/workflow/clock.test.ts`. After a signal wait it reads the signal's `SignalReceived`, as [.github#957](https://github.com/durable-workflow/.github/issues/957) decided; `vectors-signal-v1.json` still names the time before the wait. One case of `vectors-condition-v1.json` isn't applicable, a `ConditionWaitTimedOut` after its timer: Native records it only for workers that decide condition timeouts themselves, which this SDK doesn't. `test/integration/clock.integration.ts` compares tasks, queries, replays and a redriven run with a Native Server's times. |

## Case by case

### failures: `failure-envelope-v1.json`

| Group | Result |
| --- | --- |
| `application_cases` (4) | pass. Each case is built as an `ApplicationFailure`, wrapped in ordinary `Error`s through `cause`, then in the classified wrappers. `failureReport` gives the innermost type, message and details, non-retryable if any `ApplicationFailure` layer is, and the details frame matches the golden `long_7` frame byte for byte. The same fields are checked on `fail_workflow` and on a worker's `POST /worker/activity-tasks/{id}/fail`. |
| `runtime_cases`, activity (5) | pass. Replayed `ActivityCancelled` reaches workflow code as `CancelledError`; `ActivityTimedOut` as `ActivityFailure` with `failureType: 'ActivityTimedOut'` and `timeoutKind` set to the recorded kind. |
| `runtime_cases`, workflow (3) | pass. `handle.result()` throws `WorkflowClosedError`: `closedReason: 'cancelled'` for a cancelled run, and `closedReason: 'timed_out'` with `timeoutKind` `execution_timeout` or `run_timeout` for a timed-out one, which Native describes as `failed` with the kind as `failure.reason`. |
| `shutdown_cases` (1) | pass. A shutdown that starts while the selected non-retryable failure is being reported leaves that one report unchanged; a classified failure an activity throws after the shutdown abort is reported as itself, not as `worker_lost`. |

Two divergences were found and fixed while adding this suite:

- A wrapped `ApplicationFailure` was reported as a plain `Error` with the
  outer wrapper's name and message. `classifyFailure` now walks the
  `Error.cause` chain for activity failures, workflow and update failures,
  update validator rejections and the shutdown check.
- `handle.result()` threw `WorkflowFailedError` for a timed-out run, because
  Native reports it with status `failed`. It now throws `WorkflowClosedError`
  with `timeoutKind`, as [client.md](client.md) describes.

### failures: installed pairwise matrix

The [shared runner](https://github.com/durable-workflow/.github/tree/main/conformance/failures/pairwise)
runs the `retryable_outer_classification_keeps_inner_stop` case between
separate producer and receiver workers on a disposable Native 3.69.0. The
TypeScript adapter, `scripts/conformance/failure_envelope/adapter.ts`, runs
from the npm registry tarball of 0.6.1, and the receipt records its version,
its SHA-256 and the `v0.6.1` commit. The other four adapters are Go v1.0.0, PHP 3.52.0, Python 2.44.0 and Rust 5.12.1.

| Direction | Result |
| --- | --- |
| Go, PHP, Python and Rust producers, TypeScript receiver (4) | pass. The workflow catches `ActivityFailure` with `failureType` `ledger.period_closed`, the inner message, `nonRetryable` true and `details` 7, after one attempt and no retry. |
| TypeScript producer, Go, PHP, Python and Rust receivers (4) | pass. Native commits the innermost classified failure, non-retryable, with the golden Avro long 7 details frame. |

Every direction of the five SDKs (20) passes on the same Native. One
divergence was found and fixed: `ActivityFailure` gave workflow code no
details, so the receiver could not read the producer's value. It now has
`details`, decoded with the worker's long mode.

### lifecycle: `worker-lifecycle-v1.json`

`scripts/conformance/worker_lifecycle/run-lifecycle.sh` runs each cell
against a Native started with `DW_ACTIVITY_TASK_TIMEOUT=4`. This worker does
not negotiate provisional activity delivery, so it runs the base matrix.
`sigterm_drain`, `terminal_report`, `shutdown_deregistration`,
`shutdown_expiry`, `fenced_worker_release`, `stale_report` and
`cancellation_latency` pass. The stale report is refused with HTTP 409
`stale_attempt`, and the cancellation reaches the activity in a heartbeat
answer. The SDK sets no timeout on heartbeat requests, so the driver's
`fetch` enforces the declared 1,000 ms.

### payloads: `payload-decode-recovery-v1.json`

`scripts/conformance/decode_recovery/run.sh` runs each case against
Native 3.68.0. A passing case has two workflow-task faults on distinct
attempts with reason `payload_type_mismatch` and `failure.sequence` at the
undecodable event, `consecutive_fault_count` 1 then 2 with more than
1,000 ms before the second attempt, the run open and its history unchanged.
Then a compatible worker or the restored object completes the same run
without repeating settled work, and its export replays offline.

| Case | Result |
| --- | --- |
| `activity_result`, `signal_input`, `child_result` | not supported. Workflow code declares no payload type, so every well-formed Avro map, including the fixture's `map_keys_0_1`, decodes into a plain object and no TypeScript worker refuses it. |
| `update_input` | pass. The committed update input is `long_max`. A worker with `longs: 'number'` refuses it as `unsafe_integer` at the `UpdateAccepted` event during a cold replay, and a worker with `longs: 'bigint'` completes the run. The fixture names `value_kind_mismatch` for its typed bindings. |
| `external_payload` | pass. The worker verifies the fetched object itself and reports `external_payload_integrity_mismatch` (the fixture's `external_payload_sha256_mismatch`) at the `ActivityCompleted` event. Restoring the object completes the run. |
| `activity_result_unsafe_long`, `signal_input_unsafe_long`, `child_result_unsafe_long` | pass. Additional codec-level cases at the three map boundaries with `long_max`, refused with `longs: 'number'` and completed with `longs: 'bigint'`. |

One divergence was found and fixed: a workflow task whose history payload
could not be decoded failed with no reason and no sequence. Native retried it
but could not point at the event. The worker now reports
`payload_type_mismatch` with the event's history sequence, for a codec error
and for an external object that fails verification. A live update whose
arguments cannot be decoded is rejected with `update_argument_decode_failed`
instead of failing the task.

### parallel-groups: `fixtures-v1.json`

Each case's history is replayed through a workflow of the same shape:
`ctx.all(members)` for `propagate`, `ctx.all(members, { onFailure:
'cancel_remaining' })` for `cancel_remaining` and `ctx.allSettled(members)`
for `settle`, with activity, timer, condition and child members as the
history records them. The history is replayed through the end of the failure
transaction, then through the end of the case.

| Group | Result |
| --- | --- |
| `cases` with an explicit policy (14) | pass. The continuation (pending, failed or completed), the failing member, the members still open after the failure transaction, the members a producer cancellation closes (a `ChildCancellationRequested` leaves its child open), the members left uncancelled, the `settle` outcomes in member order, and that the consumer sends no cancellation command. Later sibling results settle their members without changing the group's outcome, and the successor call takes its own result (`tail-result`). |
| `cases` with `legacy_binding: python` (2) | not applicable. Absence of a policy is the Python binding's legacy list group. This SDK has no legacy group and records a policy on every group it sends; replaying such a history through `ctx.all()` stops with nondeterminism rather than reinterpreting it as explicit `propagate`. |
| `clock_event_sequence`, `successor_clock_event_sequence` | pass. `ctx.now()` reads the time of the named event after the group, also when later sibling results follow, and after the successor call. |
| `producer_cancellations`, `transaction_event_sequences`, `parent_wakes` | The producer records these. The consumer side is checked as above. |
| `refusal_vectors` (6 of 9) | pass. An unknown or null `onFailure` is a `TypeError` before anything is sent; every member frame of a group carries the same policy, flat and in `parallel_group_path`; a selection frame carries none; a `cancel_remaining` member with `cancellationPolicy: 'wait_cancellation_completed'` (activity or child) is refused with `unsupported_group_member` before send. |
| `refusal_vectors` (3 of 9) | not applicable: `missing-producer-capability`, `unsupported-selected-policy` and `legacy-replacement-worker` are producer admission and claim fences. Native refuses the completion (`parallel_group_policy_not_supported`, `recorded: false`) and publishes no discovery descriptor for a worker to check first. |
| `registration_claim_vectors` (27 of 28) | pass. A checker of the registration rules agrees with every vector's `registration` verdict and stored descriptor, and accepts this worker's registration: the flat `parallel_group_policies` flag and the closed descriptor `{"supported": true, "version": 1, "policies": ["propagate", "cancel_remaining", "settle"]}` at `capability_manifest.parallel_group_policies`, already in canonical order. Claim eligibility and held-poll staleness are the Server's. |
| `registration-version-fractional-number` (1 of 28) | not applicable: `JSON.parse` reads `1.0` as the integer `1`, so JavaScript cannot tell it from a valid version. This worker writes the integer `1`. |

The fixture's late child result in `cancel-remaining-records-rejected-child-request`
and `cancel-remaining-leaves-abandoned-child-running`
(`wwHioz3/VYAiNwoQbGF0ZS1jaGlsZA==`) has a string length prefix of 8 where 10
bytes follow. The codec refuses it with `invalid_payload_framing`, and the
test replays the well-formed frame of the same string in its place.

One divergence was found and fixed: a `cancel_remaining` member that waits
for its own cancellation was sent, and Native refused the completion
(`parallel_group_wait_cancellation_unqualified`). The SDK now refuses it
before send, like its other unsupported shapes.

### payloads

| Fixture | Result |
| --- | --- |
| `go-php-map-echo-v1.json` | pass. TypeScript has no `map[string]string`, so the equivalent string-keyed object is encoded: it gives the golden `map_keys_0_1` frame, is the single item of the activity argument array, and the echoed frame reads back as a map with the original string keys, not a list. |
| `php-rust-empty-collections-v1.json` | pass. The positional arguments encode to `wire_base64`, decode to the same values with the untyped kinds `list`, `map`, `null`, `map`, `map`, and swapping the empty list, empty map and null changes the frame. The Rust and PHP typed bindings are those SDKs'; this SDK reads the nonempty list as a list. |
| `avro-json-value-v1.json` | pass. 25 valid cases convert to `wire_base64` byte for byte and back; `nested-map-reversed` is compared by decoded value, because version 2 (Native 3.57.0) keeps a map's member order where version 1 sorted it, and this SDK follows version 2. All 40 invalid cases are refused with the same codes. Every version 1 case is in version 2 and decodes equal. |

### payload-protection

The vector's protected frame is refused with `payload_envelope_unsupported`
by `decodeValue`, `decodePayload`, `fromEnvelope`, `decodeArguments` and
`payloadToAvroJson`, which is the `protected-envelope-seen-without-enabled-reader`
case; its plain inner `Value` decodes normally, and a user map with the
envelope's field names stays a plain value (`ordinary-map-with-protection-like-keys`).
The other 11 negative cases presume a protection reader with keys.
