# TypeScript payload decode recovery

Runs the shared
[payload decode-recovery fixture](https://github.com/durable-workflow/.github/blob/main/conformance/payloads/payload-decode-recovery-v1.json)
with the SDK packed from this checkout and a published Native image:

```sh
scripts/conformance/decode_recovery/run.sh ghcr.io/durable-workflow/server:3.77.1 results/decode-recovery
```

`run.sh` packs and installs the SDK (or installs `DR_TARBALL`, which may be
`npm:VERSION` for a published release), starts Native
as the current user on a loopback port with a local external store, and runs
`driver.ts` once per case. Each case writes one JSON report with `status`
`pass`, `fail` or `not_supported`. A case passes when:

- the incompatible worker (or the altered external object) produces two
  workflow-task faults that Native accepts, on distinct task attempts, each
  with the polled lease owner and attempt, reason `payload_type_mismatch`,
  `failure.sequence` at the undecodable event and the expected codec code;
- Native's `workflow_task_retry.consecutive_fault_count` reads 1, then 2,
  the second attempt arrives at least 1,000 ms after the first fault, and
  after each fault the run is open and its history unchanged;
- a compatible worker (or the restored object) completes the same run with
  the recovered value, the committed prefix unchanged and no settled
  activity, signal, child or update repeated; and
- the completed run's portable export replays offline to the same result
  with no new commands.

| Case | Undecodable event | Incompatible worker | Repair |
| --- | --- | --- | --- |
| `activity_result` | `ActivityCompleted` | not supported | |
| `signal_input` | `SignalReceived` | not supported | |
| `update_input` | `UpdateAccepted` of an update already accepted and completed | `longs: 'number'` for `long_max` | `longs: 'bigint'` worker |
| `child_result` | `ChildRunCompleted` | not supported | |
| `external_payload` | `ActivityCompleted` whose stored object was altered | none | restore the object |
| `activity_result_unsafe_long` | `ActivityCompleted` | `longs: 'number'` for `long_max` | `longs: 'bigint'` worker |
| `signal_input_unsafe_long` | `SignalReceived` | `longs: 'number'` for `long_max` | `longs: 'bigint'` worker |
| `child_result_unsafe_long` | `ChildRunCompleted` | `longs: 'number'` for `long_max` | `longs: 'bigint'` worker |

## TypeScript-specific notes

- TypeScript workflow code declares no payload types. Any well-formed Avro
  map, including the fixture's `map_keys_0_1`, decodes into a plain object,
  so no TypeScript worker refuses the payload of `activity_result`,
  `signal_input` or `child_result`. Those reports are `not_supported`.
- The codec-level refusal TypeScript has is a long beyond 2^53 - 1 decoded
  with `longs: 'number'` (`unsafe_integer`). `update_input` already carries
  `long_max`. The three `_unsafe_long` cases are additional codec-level
  cases, as the fixture allows, that run the same boundaries with `long_max`.
  The fixture names `value_kind_mismatch` for its typed bindings; TypeScript
  reports `unsafe_integer`.
- TypeScript fetches and verifies an external object itself and reports a
  digest or size mismatch as `external_payload_integrity_mismatch`, the code
  Go and Native use for what the fixture calls
  `external_payload_sha256_mismatch`.
- The driver records each fault from the worker's own requests through the
  Worker `fetch` option and reads `workflow_task_retry` from the run
  description after each one.
