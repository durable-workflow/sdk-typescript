# TypeScript cross-release replay

Records the [cross-release replay](https://github.com/durable-workflow/.github/tree/main/conformance/cross-release-replay)
set of a published `@durable-workflow/sdk` release: the six shared families
and the reorder-after-restart control, on Native Server 3.68.0 (SQLite,
image index `sha256:84c170553e02c9764db8ae5016eeaf98141aea6f1ce5ad3d148e2dd6638532b6`),
and compares the release with its predecessor's retained set in both
directions. The workflows in [`cases.ts`](cases.ts) follow the
[Go fixture](https://github.com/durable-workflow/sdk-go/tree/main/scripts/conformance/release_replay)
case for case: the same workflow, activity, signal and update names, inputs
and results, each on its own `qualification-typescript-replay-<case>` queue.

Run it with Bash, Docker, curl, Node.js 22.18 or later and Python 3.10 or
later, from a checkout that has both releases' `vVERSION` tags. Use a new
output directory:

```sh
bash scripts/conformance/release_replay/run.sh ./replay-0.6.2 0.6.2 0.6.1
```

The third argument is the predecessor, the closest lower release with a
retained set. Leave it out only for the first set of a chain, as 0.1.1 was.
`run.sh` installs each release with `install.sh npm:VERSION` into its own
copy of the driver, so one process imports exactly one release. It then
records the release's set. For each family:

1. **write**: a workflow worker runs the case until the event before the
   checkpoint and stops. The checkpoint event (an activity or child
   completion, an admitted update, a signal wait, a condition wait or a
   version marker) is recorded while no workflow worker runs.
2. **resume**: a new process sends the case's signal or update and
   completes the original run. The completed history must keep the writer's
   prefix and record the case's events, and update-wait must complete the
   admitted update exactly once. The export is retained byte for byte.
3. **replay**: the completed export replays offline to the same result with
   no new commands.

For saga compensation the child runs on its own queue, so the parent's
`ChildRunFailed` is recorded with no parent worker running.

The reorder control runs `fixture.ordered`, which calls `fixture.first`
(true) and then `fixture.second` (false) and starts a 1-second timer. The
writer stops once both results are recorded. Native is stopped and the
SQLite database is copied as the checkpoint. The original run then completes
on the original database. `corpus_set.py reorder` swaps the two recorded
results in the checkpoint copy and in a copy of the completed export. On the
checkpoint copy, a new worker must fail the workflow task as
`NondeterminismError` (`workflow_nondeterministic`), and the run stays open
with the checkpoint prefix unchanged. Offline replay of the swapped export
must stop with the same message. The report is the recorded event's history
sequence and command, and the command the workflow authored in its place:

```json
{"type":"workflow_history_shape_mismatch","history_sequence":6,"recorded":"schedule_activity","replayed":"start_timer"}
```

`corpus_set.py build` then writes `OUTPUT/set`: the six exports, the
swapped control and `manifest.json` with the npm tarball's SHA-256, the tag
commit, the runtime, the predecessor, each case's checkpoint, authored
decisions and terminal result. The decisions follow the Go builder. A
release's set goes to durable-workflow/.github at
`conformance/cross-release-replay/sets/typescript/durable-workflow-sdk/<version>/sqlite/`.

## Release comparison

With a predecessor, `run.sh` first copies the predecessor's retained set
from durable-workflow/.github at `corpus_revision`, the commit pinned in
`run.sh`. `corpus_set.py fetch` refuses the set unless its manifest names
the tarball SHA-256 the registry serves, the `vVERSION` tag commit and the
same Native image, and every export and the control match the manifest's
digests. Move `corpus_revision` to the commit that retained the predecessor's
set before each release. It now names the commit that retained 0.6.1. Then, on the same Native image:

- **offline**: the release replays the predecessor's six retained exports to
  their results with no new commands, and reports the retained control's
  divergence. The predecessor does the same with the release's new exports
  and control.
- **upgrade**: on a new database, the predecessor writes each case and stops
  at its checkpoint; a new process with the release completes the original
  run. Both releases replay the completed export offline. The reorder
  control is written by the predecessor and read live by the release.
- **rollback**: the same with the roles swapped.

`corpus_set.py compare` requires each resumed run's decision record (the
checkpoint, every authored decision and the terminal result) to equal the
producer's: the predecessor's retained record for upgrade, and the release's
own for rollback. Every reorder report, live and offline, must be the
retained `workflow_history_shape_mismatch` at the same history sequence. It
writes `OUTPUT/compare/report.json`, and only then does `build` name the
predecessor in the set.

## Candidate before tagging

```sh
test/consumers/pack.sh
bash scripts/conformance/release_replay/run.sh --candidate test/consumers/.pack/durable-workflow-sdk.tgz ./replay-0.6.2 0.6.2 0.6.1
```

`--candidate` runs the same release comparison on a tarball packed from this
checkout before the release is tagged. The checkout must be clean, because
the candidate's identity names its HEAD as the source, and VERSION must be the
tarball's version. The candidate is installed with `install.sh TARBALL`
instead of from npm. The predecessor is still the published release, with
its retained set fetched and verified as above. The candidate records its own
cases, both releases replay each other's exports offline, and the upgrade and
rollback cases run live with the candidate as reader and as writer.
`corpus_set.py compare` writes `OUTPUT/compare/report.json`, whose candidate
has `"registry": null`, and `OUTPUT/run.json` records the Native image and
the corpus pin. No set is built: a set is recorded only from the published
tarball, after the release.

The `Release candidate` workflow (`.github/workflows/release-candidate.yml`)
runs this on `main` and turns a passing run into the candidate receipt that
`release.yml` requires before it publishes; the steps are under
[Releasing](../../../docs/design/packaging.md#releasing).

## Receipts

[`conformance/receipts/0.1.1/release-replay`](../../../conformance/receipts/0.1.1/release-replay)
holds the 0.1.1 run's install identity, set manifest and both reorder
reports. 0.1.1 is the first set, so its predecessor is null.
[`conformance/receipts/0.1.2/release-replay`](../../../conformance/receipts/0.1.2/release-replay)
holds the same for 0.1.2, with predecessor 0.1.1, plus the predecessor's
identity and `comparison.json`, the release comparison report: all six
families and the control agree offline and live in both directions.
[`conformance/receipts/0.2.0/release-replay`](../../../conformance/receipts/0.2.0/release-replay)
holds the same for 0.2.0, with predecessor 0.1.2, and its `candidate/`
directory holds the receipt the release candidate run produced before the
tag.
[`conformance/receipts/0.2.1/release-replay`](../../../conformance/receipts/0.2.1/release-replay)
holds the same for 0.2.1, with predecessor 0.2.0.
[`conformance/receipts/0.3.0/release-replay`](../../../conformance/receipts/0.3.0/release-replay)
holds the same for 0.3.0, with predecessor 0.2.1.
[`conformance/receipts/0.4.0/release-replay`](../../../conformance/receipts/0.4.0/release-replay)
holds the same for 0.4.0, with predecessor 0.3.0.
[`conformance/receipts/0.4.1/release-replay`](../../../conformance/receipts/0.4.1/release-replay)
holds the same for 0.4.1, with predecessor 0.4.0.
[`conformance/receipts/0.4.2/release-replay`](../../../conformance/receipts/0.4.2/release-replay)
holds the same for 0.4.2, with predecessor 0.4.1.
[`conformance/receipts/0.4.3/release-replay`](../../../conformance/receipts/0.4.3/release-replay)
holds the same for 0.4.3, with predecessor 0.4.2.
[`conformance/receipts/0.4.4/release-replay`](../../../conformance/receipts/0.4.4/release-replay)
holds the same for 0.4.4, with predecessor 0.4.3.
[`conformance/receipts/0.4.5/release-replay`](../../../conformance/receipts/0.4.5/release-replay)
holds the same for 0.4.5, with predecessor 0.4.4.
[`conformance/receipts/0.4.6/release-replay`](../../../conformance/receipts/0.4.6/release-replay)
holds the same for 0.4.6, with predecessor 0.4.5.
[`conformance/receipts/0.4.7/release-replay`](../../../conformance/receipts/0.4.7/release-replay)
holds the same for 0.4.7, with predecessor 0.4.6.
[`conformance/receipts/0.4.8/release-replay`](../../../conformance/receipts/0.4.8/release-replay)
holds the same for 0.4.8, with predecessor 0.4.7.
[`conformance/receipts/0.4.9/release-replay`](../../../conformance/receipts/0.4.9/release-replay)
holds the same for 0.4.9, with predecessor 0.4.8.
[`conformance/receipts/0.5.0/release-replay`](../../../conformance/receipts/0.5.0/release-replay)
holds the same for 0.5.0, with predecessor 0.4.9.
[`conformance/receipts/0.5.1/release-replay`](../../../conformance/receipts/0.5.1/release-replay)
holds the same for 0.5.1, with predecessor 0.5.0.
[`conformance/receipts/0.5.2/release-replay`](../../../conformance/receipts/0.5.2/release-replay)
holds the same for 0.5.2, with predecessor 0.5.1.
[`conformance/receipts/0.5.3/release-replay`](../../../conformance/receipts/0.5.3/release-replay)
holds the same for 0.5.3, with predecessor 0.5.2.
[`conformance/receipts/0.5.4/release-replay`](../../../conformance/receipts/0.5.4/release-replay)
holds the same for 0.5.4, with predecessor 0.5.3.
[`conformance/receipts/0.5.5/release-replay`](../../../conformance/receipts/0.5.5/release-replay)
holds the same for 0.5.5, with predecessor 0.5.4.
[`conformance/receipts/0.5.6/release-replay`](../../../conformance/receipts/0.5.6/release-replay)
holds the same for 0.5.6, with predecessor 0.5.5.
[`conformance/receipts/0.5.7/release-replay`](../../../conformance/receipts/0.5.7/release-replay)
holds the same for 0.5.7, with predecessor 0.5.6.
[`conformance/receipts/0.5.8/release-replay`](../../../conformance/receipts/0.5.8/release-replay)
holds the same for 0.5.8, with predecessor 0.5.7.
[`conformance/receipts/0.6.0/release-replay`](../../../conformance/receipts/0.6.0/release-replay)
holds the same for 0.6.0, with predecessor 0.5.8.
[`conformance/receipts/0.6.1/release-replay`](../../../conformance/receipts/0.6.1/release-replay)
holds the same for 0.6.1, with predecessor 0.6.0.
