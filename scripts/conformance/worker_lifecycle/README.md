# TypeScript worker lifecycle evidence

These drivers run the shared
[worker lifecycle cases](https://github.com/durable-workflow/.github/tree/f0f484a603187f6898be946b3694e9ff6a342815/conformance/lifecycle)
with the TypeScript SDK installed from a packed tarball or from npm, against
a Native Server, and assemble one receipt that the shared `check_receipts.py`
accepts. They follow the
[Go drivers](https://github.com/durable-workflow/sdk-go/tree/main/scripts/conformance/worker_lifecycle)
case for case.

The receipt's `sdk` entry identifies the tarball. For a published release
installed with `npm:VERSION`, `version` is the npm version and `sha256` is
the registry tarball's SHA-256. For a tarball packed from a checkout,
`version` is `source-<commit>` for the commit it was built from. `sdk_build`
is what [`install.sh`](../install.sh) printed: the version, the source
commit (a release's tag commit), the tarball's SHA-256 and a digest of the
installed files, which `install.sh` checks against the tarball before any
driver runs, plus `registry` and the SHA-512 `integrity` for a release. `runtime` is Native Server
3.78.0, image index
`sha256:95df7d69406e7be12f1dcb9d81ed83ccf9ba9a99fc35be9efc7dec41b695f13f`.

## Running

The Server must use SQLite, token authentication and a 4-second activity
lease (`DW_ACTIVITY_TASK_TIMEOUT=4`), so the recovery cases wait out one
lease. With Node.js 22.18 or later, Python 3, curl and a checkout of
durable-workflow/.github at `f0f484a603187f6898be946b3694e9ff6a342815`:

```sh
npm ci --ignore-scripts
test/consumers/pack.sh
DW_ENDPOINT=http://127.0.0.1:8080 DW_AUTH_TOKEN="$TOKEN" \
  bash scripts/conformance/worker_lifecycle/run-lifecycle.sh \
  typescript-worker-lifecycle.json "$CORPUS_CHECKOUT" test/consumers/.pack/durable-workflow-sdk.tgz
```

To qualify a published release, pass `npm:VERSION` in place of the
tarball, from a checkout that has the `vVERSION` tag. `install.sh` fetches
the release from the npm registry, which checks it against the registry's
integrity:

```sh
DW_ENDPOINT=http://127.0.0.1:8080 DW_AUTH_TOKEN="$TOKEN" \
  bash scripts/conformance/worker_lifecycle/run-lifecycle.sh \
  typescript-worker-lifecycle.json "$CORPUS_CHECKOUT" npm:VERSION
```

`conformance/receipts/<version>/worker-lifecycle.json` is the newest release's
receipt, from the `Worker lifecycle` workflow dispatched with that release. All
seven cells have to pass.

`DW_AUTH_TOKEN_FILE` may name a private token file instead of
`DW_AUTH_TOKEN`. The script installs the tarball, runs `negotiation` and
then each case in turn, writes the receipt only after
`check_receipts.py` accepts it, and never overwrites an existing file. One
case can be run on its own, after `install.sh`, with
`DW_LIFECYCLE_FIXTURE=$CORPUS_CHECKOUT/conformance/lifecycle/worker-lifecycle-v1.json node scripts/conformance/worker_lifecycle/driver.ts CASE`.

The [Worker lifecycle workflow](../../../.github/workflows/worker-lifecycle.yml)
runs every case on pull requests that change these drivers, the installer
or the worker, and on dispatch. It packs the checked-out commit, or with the
`release` input installs that npm release, runs Native Server 3.78.0 by
digest as a service container and retains the checked receipt.

## Cases

Whether the worker negotiates provisional activity delivery
(`activity_delivery_release_v1`) depends on the Server: it does with Server
3.79.0 and later. `negotiation` reads the registration and prints
`{"activity_delivery_release_v1":true}` or `false`. With `false`, the base
matrix of seven cells runs. With `true`, `shutdown_provisional_delivery` and
`shutdown_provisional_expiry` replace `shutdown_deregistration` and
`shutdown_expiry`, and the receipt is checked with `--provisional-matrix`.

| Case | What it proves |
| --- | --- |
| `sigterm_drain` | A running callback finishes after SIGTERM, the worker polls nothing after the drain starts, records the original attempt's one completion and exits 0 within the fixture's 30-second limit. |
| `terminal_report` | The fixture's `wrapped_non_retryable_failure`, selected before SIGTERM and reported during the drain, is recorded once with its type and non-retryable flag and not retried, under a retry policy of two attempts and no non-retryable types. |
| `shutdown_deregistration` | An attempt the Server assigned to a poll whose reply arrives after SIGTERM never runs; the worker deregisters and the Server retries it with `worker_deregistered`; a replacement completes it at attempt two. |
| `shutdown_expiry` | An attempt held by a killed worker is retried after `lease_expired`; a replacement completes it at attempt two. |
| `shutdown_provisional_delivery` | A worker that stops as it reads the reply that reserves an activity gives it back and never confirms it. The replacement runs it as attempt one of one, with one `ActivityStarted` and no retry. |
| `shutdown_provisional_expiry` | A reservation held by a killed worker returns to the queue when it ends. The replacement runs it as attempt one of one, with no retry. |
| `fenced_worker_release` | A drain bounded at 100 ms aborts the running callback with `worker_shutdown`, and the worker's `worker_lost` report is recorded under the original attempt's fence. |
| `stale_report` | A completion delayed past the lease and the retry is refused (409, not recorded); the replacement's completion is the only outcome. |
| `cancellation_latency` | After the Server delivers the run's cancellation, the activity callback stops within the declared budget, and the history records one cancellation of the original attempt. |

## How the drivers observe the worker

Each SIGTERM and recovery case runs its original worker as a child process
of `driver.ts`. The child passes its own `fetch` to the `Worker`, which sees
every request at the SDK's HTTP boundary: it counts polls after the drain
starts, reports the claim, deregistration, recorded outcomes and the
release report as JSON lines, and holds a reply until the driver writes a
byte to its stdin. The workflow side runs in the driver process as a
workflows-only `Worker` on the same task queue, and each replacement is an
activity `Worker` the driver starts only after the retry is recorded.
Durable outcomes, attempts, owners and the retry policy come from the run's
history export.

- **A reply after shutdown.** The TypeScript worker aborts its in-flight
  polls when it shuts down. The held poll's reply is read in full and kept
  until the driver releases it after the drain starts; the child's `fetch`
  then rejects it with the request's abort reason, as a fetch aborted
  before its reply arrives does. The attempt is never run, and deregistration
  returns it to the Server. A reply that only reserves an activity is handed
  over instead, as one that was read just before the abort: the worker then
  releases the reservation itself.
- **The stale report.** The child reaches the Server through a loopback
  relay in the driver process. The relay holds the first activity report,
  the driver kills the child with SIGKILL, waits for the `lease_expired`
  retry and then delivers the held report.
- **The cancellation budget.** A TypeScript activity sees a cancellation
  only in a heartbeat answer, so the activity heartbeats every 250 ms
  (`observation_interval_ms`). The SDK sets no timeout on a heartbeat
  request, so the driver's `fetch` bounds each one at 1,000 ms
  (`observation_request_timeout_ms`). The callback returns on its signal's
  abort event, with an allowance of 500 ms (`callback_cleanup_timeout_ms`).
  The budget is declared before the run, and the case fails when the time
  from canonical delivery to the callback's stop exceeds their sum.
  Canonical delivery is the workflow worker's first `deliver-cancellation`
  answer that is delivered or holds the delivery for the activity
  (`cancellation_waiting_for_activity`); the stopping observation is an
  answer with `cancel_requested: true` and `can_continue: false`.
- **Timelines** are integer milliseconds from one monotonic clock per case.

`receipt.ts` holds the pinned fixture checks (the lifecycle fixture and the
failure fixture's SHA-256 at the corpus commit), the history projections and
the receipt assembly; `test/conformance/worker-lifecycle.test.ts` covers
them without a Server.
