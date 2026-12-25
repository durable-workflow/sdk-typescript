# TypeScript cross-release replay

Records the [cross-release replay](https://github.com/durable-workflow/.github/tree/main/conformance/cross-release-replay)
set of a published `@durable-workflow/sdk` release: the six shared families
and the reorder-after-restart control, on the Native Server that the release
needs (SQLite, `image_index` in [`run.sh`](run.sh)), and compares the release
with its predecessor. The workflows in [`cases.ts`](cases.ts) follow the
[Go fixture](https://github.com/durable-workflow/sdk-go/tree/main/scripts/conformance/release_replay)
case for case: the same workflow, activity, signal and update names, inputs
and results, each on its own `qualification-typescript-replay-<case>` queue.

Run it with Bash, Docker, curl, Node.js 22.18 or later and Python 3.10 or
later, from a checkout that has both releases' `vVERSION` tags. OUTPUT is a
new directory, and VERSION and PREDECESSOR are npm releases, such as 0.6.2
and 0.6.1:

```sh
bash scripts/conformance/release_replay/run.sh OUTPUT VERSION PREDECESSOR
```

The third argument is the predecessor, the closest lower release with a
retained set. Leave it out only for the first set of a chain.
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
the tarball SHA-256 the registry serves and the `vVERSION` tag commit, and
every export and the control match the manifest's digests. The set can come
from an older Native image. Move `corpus_revision` to the commit that retained the predecessor's
set before each release.

`run.sh` also names the Server that the predecessor was published with,
`predecessor_image_index`. After a release, set it to the current one. Then:

- **offline**: the release replays the predecessor's six retained exports to
  their results with no new commands, and reports the retained control's
  divergence.
- **upgrade**: on a new database, the predecessor writes each case on its own
  Server and stops at the checkpoint. The Server is replaced by the one that
  the release needs, on the same database, and a new process with the release
  completes the original runs and replays the exports offline. The reorder
  control is written by the predecessor and read live by the release. The
  predecessor also completes its own runs on its own Server, as the record to
  compare with.
- **the way back**, only if both releases need the same Server: the
  predecessor replays the release's exports and control offline, and completes
  runs that the release wrote. A newer Server gives no tasks to a worker of
  the older SDK, so otherwise there is no way back.

- **staged patch**: the predecessor starts one run on the old branch of a staged
  patch and one on the new branch, on a Server with
  `DW_WORKFLOW_TURN_ENROLLMENT=true`. The release completes both on their
  branches and replays them offline. If both releases need the same Server, the
  other direction runs too. The shared set has no such case, so the driver
  checks it and `report.json` doesn't list it; a failure ends the comparison.

`corpus_set.py compare` requires the commands of each resumed run from the
checkpoint on, and its terminal result, to equal the producer's: the
predecessor's own runs for upgrade, and the release's own for the way back.
Options aren't compared, because an open step keeps its recorded ones. Every reorder report, live and offline, must be the
retained `workflow_history_shape_mismatch` at the same history sequence. It
writes `OUTPUT/compare/report.json`, and only then does `build` name the
predecessor in the set.

## Candidate before tagging

```sh
test/consumers/pack.sh
bash scripts/conformance/release_replay/run.sh --candidate test/consumers/.pack/durable-workflow-sdk.tgz OUTPUT VERSION PREDECESSOR
```

`--candidate` runs the same release comparison on a tarball packed from this
checkout before the release is tagged. The checkout must be clean, because
the candidate's identity names its HEAD as the source, and VERSION must be the
tarball's version. The candidate is installed with `install.sh TARBALL`
instead of from npm. The predecessor is still the published release, with
its retained set fetched and verified as above. The candidate records its own
cases, and the comparison runs as described there.
`corpus_set.py compare` writes `OUTPUT/compare/report.json`, whose candidate
has `"registry": null`, and `OUTPUT/run.json` records the Native image and
the corpus pin. No set is built: a set is recorded only from the published
tarball, after the release.

The `Release candidate` workflow (`.github/workflows/release-candidate.yml`)
runs this on `main` and turns a passing run into the candidate receipt that
`release.yml` requires before it publishes; the steps are under
[Releasing](../../../docs/design/packaging.md#releasing).

## Receipts

`conformance/receipts/<version>/release-replay` holds the newest release's
install identity, its predecessor's identity, the set manifest, both reorder
reports and `comparison.json`, the release comparison report. Its `candidate/`
directory holds the receipt that the release candidate run produced before the
tag. The receipts of a new release take the place of its predecessor's, which
stay in the history of this repository.
