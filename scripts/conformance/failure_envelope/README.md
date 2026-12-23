# TypeScript failure envelope adapter

The TypeScript adapter for the shared
[installed failure matrix](https://github.com/durable-workflow/.github/tree/main/conformance/failures/pairwise),
with the same commands as the Go, PHP, Python and Rust adapters. It runs under
Node.js 22.18 or later with type stripping and imports the SDK from an
installed tarball, so the matrix exercises the files a consumer installs.
The matrix pins the npm release; a tarball packed from a checkout works the
same way for local runs:

```sh
scripts/conformance/install.sh npm:VERSION
# or
test/consumers/pack.sh
scripts/conformance/install.sh test/consumers/.pack/durable-workflow-sdk.tgz
```

`install.sh` installs the tarball into `scripts/conformance/node_modules` and
prints the identity the matrix records: the version, the source commit (a
release's tag commit), the tarball's SHA-256 and a digest of the installed
files. The matrix runner checks the same digest against the tarball, and the
tarball's `src/` and `package.json` against the commit.

Set `DW_REPLAY_ENDPOINT` to the isolated Native origin and
`DW_REPLAY_TOKEN_FILE` to the path of a private token file, then run:

```sh
node scripts/conformance/failure_envelope/adapter.ts worker activity ACTIVITY_QUEUE
node scripts/conformance/failure_envelope/adapter.ts worker workflow WORKFLOW_QUEUE
node scripts/conformance/failure_envelope/adapter.ts run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID
```

Workers stop on SIGTERM. `identity` prints the installed version and file
digest.

- **Producer.** `conformance.failure.activity` takes one empty Avro map and
  throws the shared
  [`retryable_outer_classification_keeps_inner_stop` case](https://github.com/durable-workflow/.github/blob/main/conformance/failures/failure-envelope-v1.json):
  a retryable `billing.invoice_error` `ApplicationFailure` whose `cause` is an
  ordinary `Error`, whose `cause` is the non-retryable `ledger.period_closed`
  failure with details `7`. The worker reports the innermost classified
  failure, non-retryable, with the Avro long `7` frame.
- **Receiver.** `conformance.failure.workflow` takes `{activity_queue}` and
  calls the activity on that queue with two allowed attempts. It catches the
  `ActivityFailure` and returns its `failureType`, message, `nonRetryable`
  flag and decoded `details`. `run` starts it, waits for the result and
  prints `{"workflow_id", "run_id", "observed"}`, where `observed` has
  `exception_type`, `message`, `non_retryable` and `details_value`.
