# Shared conformance fixtures

The Durable Workflow SDKs share conformance suites in
[durable-workflow/.github `conformance/`](https://github.com/durable-workflow/.github/tree/main/conformance).
This SDK vendors the offline fixtures it runs into `fixtures/`, each pinned
to a commit with its SHA-256 in `fixtures/manifest.json`
(`npm run fixtures:verify` checks them; `scripts/refresh-fixtures.ts` moves
them). `npm test` runs every suite marked `pass` below. Suites that need a
running Server are run against one elsewhere, as noted.

## Status per suite

| Suite | TypeScript | Where, or why |
| --- | --- | --- |
| `async-ordering` | pass | `test/workflow/corpus.test.ts` runs every scenario turn by turn, warm and cold, and each upgrade; `test/workflow/randomized-replay.test.ts` and `test/workflow/unhandled-rejection.test.ts` replay the same corpus. See [authoring-model.md](authoring-model.md). |
| `cancellation` | not applicable | The fixtures record how published Temporal, Restate and DBOS releases behave under cancellation, with Python workers on each engine. They compare other engines and run no Durable Workflow SDK. |
| `command-keys` | live | A transport control for SDK and CLI adapters: a loopback proxy that drops the response to one committed request. An adapter fits this client, because `client.start` sends a `request_id` idempotency key (random unless `requestId` is given) and `handle.update` sends one too; it routes the client through the proxy against a Server and checks that resending the same key returns the original outcome. Tracked in https://github.com/durable-workflow/.github/issues/763. |
| `cross-release-replay` | not applicable | Qualifies an SDK release by replaying histories retained from its previous published release (`rollback_window.previous_stable_releases: 1`). It applies to this SDK from its second published release, when there is a retained set to replay. |
| `failures` | pass, and live | `failure-envelope-v1.json`: `test/conformance/failures.test.ts`. The pairwise runner (`failures/pairwise`) and the activity causes fixture (`activity-failure-causes-v1.json`, `failures/causes`) need a Native Server; this SDK's failure report has no `causes` list. Tracked in https://github.com/durable-workflow/.github/issues/763. |
| `lifecycle` | live | `worker-lifecycle-v1.json` is run against a published Server and the installed SDK, and its receipts are checked with `check_receipts.py`. Tracked in https://github.com/durable-workflow/.github/issues/763. |
| `parallel-groups` | pass | `fixtures-v1.json`: `test/conformance/parallel-groups.test.ts`. |
| `payload-protection` | refused | This SDK sends no protected frames and has no protection reader ([payloads.md](payloads.md)). A frame with the ProtectedValue fingerprint `0ba70c3fd6c311ca` is refused with `CodecError` `payload_envelope_unsupported` and never decoded as a plain value: `test/conformance/payload-protection.test.ts`. |
| `payloads` | pass, and live | `go-php-map-echo-v1.json`, `php-rust-empty-collections-v1.json` and `avro-json-value-v1.json`: `test/conformance/payloads.test.ts`; `avro-json-value-v2.json`: `test/codec/avro-json.test.ts`. The decode-recovery fixtures (`activity-result-decode-recovery-v1.json`, `update-argument-decode-recovery-v1.json`, `payload-decode-recovery-v1.json`) and the external integrity evidence need a Server. Tracked in https://github.com/durable-workflow/.github/issues/763. |
| `polyglot` | live | Cross-SDK workflows on a standalone Server, run in `.github` `conformance/polyglot`. Tracked in https://github.com/durable-workflow/.github/issues/763. |
| `replay-clock` | not supported | The vectors read a replay-safe workflow clock (`replayNow()` in PHP, `replay_now()` in Python and Rust) from the `replay_clock` carrier. This SDK exposes no workflow clock and does not read `replay_clock`, so there is nothing to compare. It is not a refusal. |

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
| `clock_event_sequence`, `successor_clock_event_sequence` | not supported, as for `replay-clock`: there is no workflow clock to read. |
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
