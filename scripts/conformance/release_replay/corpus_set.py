#!/usr/bin/env python3
"""Build a TypeScript set for the shared cross-release replay corpus.

The corpus at durable-workflow/.github keeps one set per released package
under conformance/cross-release-replay/sets. A set holds the release's
original export for each of the six shared cases, the reordered-activity
control and a manifest with the exact npm tarball, runtime, authored
decisions and terminal results. The schema is set-manifest.schema.json in
that directory. The decision record follows the Go builder
(sdk-go scripts/conformance/release_replay/corpus_set.py).

  corpus_set.py reorder DATABASE CASE_DIR      swap the two checkpoint results in a stopped Native's SQLite copy
  corpus_set.py confirm CASE_DIR               the live reader saw the reordered checkpoint prefix
  corpus_set.py fetch CORPUS DEST IDENTITY
                                               copy and verify the predecessor's retained set
  corpus_set.py compare OUTPUT RUNTIME_VERSION IMAGE_INDEX PREDECESSOR_RUNTIME_VERSION PREDECESSOR_IMAGE_INDEX
                                               compare the release (or a packed candidate) with its predecessor
  corpus_set.py run-record PATH RUNTIME_VERSION IMAGE_INDEX CORPUS_REVISION
                                               record the Native image and corpus pin a candidate was compared on
  corpus_set.py build OUTPUT RUNTIME_VERSION IMAGE_INDEX [PREDECESSOR_IDENTITY]

CORPUS is the cross-release-replay directory of a durable-workflow/.github
checkout, or its raw.githubusercontent.com URL at a pinned commit.
"""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import urllib.request

PACKAGE = "@durable-workflow/sdk"
REGISTRY = "npm"
PACKAGE_KEY = "durable-workflow-sdk"
BACKEND = "sqlite"
SET_SCHEMA = "durable-workflow.cross-release-replay-set.v1"
CHECKPOINT_FILE = "checkpoint.json"
REORDERED_FILE = "reordered.json"
FAMILIES = ("single-activity", "signal-wait", "condition-timeout", "update-wait", "version-marker", "saga-compensation")
GOLDEN_FAMILY = {
    "single-activity": "activity",
    "signal-wait": "signal-update",
    "condition-timeout": "wait-condition",
    "update-wait": "wait-condition",
    "version-marker": "version-marker",
    "saga-compensation": "saga-compensation",
}
REORDER = "reorder-after-restart"
REORDER_CASE = "reordered-activity-results"
ACTIVITY_OPTIONS = (
    "queue", "local_activity", "retry_policy", "cancellation_policy", "start_to_close_timeout",
    "schedule_to_start_timeout", "schedule_to_close_timeout", "heartbeat_timeout",
)
CHILD_OPTIONS = ("retry_policy", "parent_close_policy", "cancellation_policy", "timeout_policy")
RELEASE = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, document):
    Path(path).write_text(json.dumps(document, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


# ------------------------------------------------------------ reorder control

def reorder(database, case_dir):
    """Swap the two recorded activity results at the checkpoint, in the database copy and the synthetic export."""
    case_dir = Path(case_dir)
    selected = read_json(case_dir / CHECKPOINT_FILE)
    bundle = read_json(case_dir / "history.json")
    require(bundle["workflow"]["run_id"] == selected["run_id"], "the original export does not identify the checkpoint run")
    completions = [event for event in bundle["history_events"] if event["type"] == "ActivityCompleted"]
    require([event["payload"]["activity_type"] for event in completions] == ["fixture.first", "fixture.second"]
            and completions[-1]["sequence"] == selected["checkpoint_history_sequence"],
            "the checkpoint does not hold both ordered activity completions")
    results = [event["payload"]["result"] for event in completions]
    require(results[0] != results[1], "the two recorded results are the same")
    with closing(sqlite3.connect(f"{Path(database).resolve().as_uri()}?mode=rw", uri=True)) as connection, connection:
        stored = connection.execute(
            "SELECT sequence, payload FROM workflow_history_events "
            "WHERE workflow_run_id = ? AND event_type = 'ActivityCompleted' ORDER BY sequence",
            (selected["run_id"],),
        ).fetchall()
        require(len(stored) == 2, "the checkpoint database does not hold the two completions")
        for event, (sequence, payload), replacement in zip(completions, stored, results[::-1], strict=True):
            row = json.loads(payload)
            require(sequence == event["sequence"] and row["result"] == event["payload"]["result"],
                    "the stored delivery does not match the original export")
            row["result"] = event["payload"]["result"] = replacement
            connection.execute(
                "UPDATE workflow_history_events SET payload = ? WHERE workflow_run_id = ? AND sequence = ?",
                (json.dumps(row), selected["run_id"], sequence),
            )
    # The original export keeps its digest. This synthetic copy carries the
    # swapped results, so its integrity seal no longer applies.
    bundle.pop("integrity", None)
    (case_dir / REORDERED_FILE).write_text(json.dumps(bundle) + "\n", encoding="utf-8")


def confirm(case_dir):
    case_dir = Path(case_dir)
    selected = read_json(case_dir / CHECKPOINT_FILE)
    recorded = read_json(case_dir / REORDERED_FILE)
    live = read_json(case_dir / "live-history.json")
    prefix = recorded["history_events"][: selected["checkpoint_history_sequence"]]
    require(live["workflow"]["run_id"] == selected["run_id"]
            and live["history_events"][: len(prefix)] == prefix,
            "the live reader and the offline export do not share the reordered checkpoint history")
    offline = read_json(case_dir / "offline-report.json")
    live_report = read_json(case_dir / "live-report.json")
    fields = ("type", "history_sequence", "recorded", "replayed")
    # From 0.5.5 on, a worker's message goes on with what to do about the divergence.
    message = live_report["message"]
    require(all(offline[field] == live_report[field] for field in fields)
            and (message == offline["message"] or message.startswith(offline["message"] + ". ")),
            "the live reader and the offline replayer report different divergences")


# ------------------------------------------------------------ set

def payload_value(payload):
    require(isinstance(payload, dict) and payload.get("codec") == "avro" and isinstance(payload.get("blob"), str),
            "expected an Avro payload")
    return {"codec": "avro", "blob": payload["blob"]}


def child_arguments(export):
    payloads = export["payloads"]
    arguments = payloads["arguments"]
    blob = arguments["data"] if isinstance(arguments, dict) else arguments
    return payload_value({"codec": payloads.get("codec", arguments.get("codec") if isinstance(arguments, dict) else None),
                          "blob": blob})


def pick(payload, names):
    return {name: payload[name] for name in names if name in payload}


def authored_command(event, child):
    kind, payload = event["type"], event["payload"]
    if kind == "ActivityScheduled":
        activity = payload["activity"]
        return "schedule_activity", {
            "activity_type": payload["activity_type"],
            "arguments": payload_value(activity["arguments"]),
            "options": pick(activity, ACTIVITY_OPTIONS),
        }
    if kind == "TimerScheduled" and payload.get("timer_kind") != "condition_timeout":
        return "start_timer", {"delay_seconds": payload["delay_seconds"]}
    if kind == "SignalWaitOpened":
        return "open_signal_wait", {"name": payload["signal_name"], "options": pick(payload, ("timeout_seconds",))}
    if kind == "ConditionWaitOpened":
        return "open_condition_wait", {
            "name": payload["condition_key"],
            "predicate": payload["condition_definition_fingerprint"],
            "options": pick(payload, ("timeout_seconds", "condition_wait_occurrence_id",
                                      "condition_wait_resolution_clock_policy")),
        }
    if kind == "VersionMarkerRecorded":
        return "record_version_marker", {
            "marker_id": payload["change_id"], "version": payload["version"],
            "options": pick(payload, ("min_supported", "max_supported")),
        }
    if kind == "ChildWorkflowScheduled":
        require(child is not None and child["workflow"]["run_id"] == payload["child_workflow_run_id"],
                "the child export does not match the scheduled child")
        return "start_child_workflow", {
            "workflow_type": payload["child_workflow_type"],
            "arguments": child_arguments(child),
            "options": {"queue": child["workflow"]["queue"], **pick(payload, CHILD_OPTIONS)},
        }
    if kind == "UpdateCompleted" and "result" in payload:
        return "complete_update", {"name": payload["update_name"], "result": payload_value(payload["result"])}
    if kind == "ConditionWaitSatisfied" and payload.get("task", {}).get("type") == "workflow":
        return "resolve_condition_wait", {"satisfied": True, "options": {}}
    if kind == "WorkflowCompleted":
        return "complete_workflow", {"result": payload_value(payload["output"])}
    return None


def decision_record(export, checkpoint, child=None):
    """Group authored commands by the workflow task that recorded them."""
    require(export.get("history_complete") is True, "the retained export is incomplete")
    boundaries, decisions, terminal = {}, {}, None
    for event in export["history_events"]:
        sequence = event["sequence"]
        task = event["payload"].get("task") or {}
        boundary = boundaries.setdefault(task["id"], sequence - 1) if task.get("id") else sequence - 1
        if command := authored_command(event, child):
            command_type, authored = command
            decisions.setdefault(boundary, []).append({
                "sequence": event["payload"].get("sequence"), "command_type": command_type, "authored": authored,
            })
        if event["type"] == "WorkflowCompleted":
            terminal = {"status": "completed", "result": payload_value(event["payload"]["output"])}
    sequences = sorted(decisions)
    require(terminal is not None and sequences and sequences[0] < checkpoint <= sequences[-1],
            "the export needs decisions before and from the checkpoint and a terminal result")
    return {
        "checkpoint_history_sequence": checkpoint,
        "decisions": [{"index": index, "history_sequence": boundary, "commands": decisions[boundary]}
                      for index, boundary in enumerate(sequences, start=1)],
        "terminal": terminal,
    }


def artifact(identity):
    require(identity.get("registry") == REGISTRY and RELEASE.fullmatch(identity.get("version", "")),
            "the set is recorded only from a published npm release")
    require(re.fullmatch(r"[0-9a-f]{64}", identity.get("tarball_sha256", "")), "the identity has no tarball SHA-256")
    return {"registry": REGISTRY, "package": PACKAGE, "version": identity["version"],
            "artifact_sha256": identity["tarball_sha256"]}


def compared_artifact(identity):
    """The compared release: a published npm release, or a candidate packed from a checkout before tagging."""
    if "registry" in identity:
        return artifact(identity)
    require(RELEASE.fullmatch(identity.get("version", "")), "the candidate is not packed with a release version")
    require(re.fullmatch(r"[0-9a-f]{64}", identity.get("tarball_sha256", "")), "the identity has no tarball SHA-256")
    return {"registry": None, "package": PACKAGE, "version": identity["version"],
            "artifact_sha256": identity["tarball_sha256"]}


def native(runtime_version, image_index):
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", image_index), "the Native image index must be a sha256 digest")
    return {"kind": "native", "backend": BACKEND, "version": runtime_version, "image_index": image_index}


def run_record(path, runtime_version, image_index, corpus_revision):
    require(re.fullmatch(r"[0-9a-f]{40}", corpus_revision), "the corpus revision must be a full commit")
    write_json(path, {
        "runtime": native(runtime_version, image_index),
        "corpus": {"repository": "durable-workflow/.github", "revision": corpus_revision},
    })


def release_key(version):
    match = RELEASE.fullmatch(version)
    require(match is not None, f"{version} is not an npm release")
    return tuple(int(part) for part in match.groups())


# ------------------------------------------------------------ release comparison

def set_path(version):
    version = ".".join(str(part) for part in release_key(version))
    return f"sets/typescript/{PACKAGE_KEY}/{version}/{BACKEND}"


def read_corpus(corpus, relative):
    if corpus.startswith("https://"):
        require(corpus.startswith("https://raw.githubusercontent.com/durable-workflow/.github/"),
                "the corpus URL must name durable-workflow/.github on raw.githubusercontent.com")
        with urllib.request.urlopen(f"{corpus}/{relative}", timeout=60) as response:  # noqa: S310 (fixed https host)
            return response.read()
    return (Path(corpus) / relative).read_bytes()


def fetch(corpus, destination, identity_path):
    """Copy the predecessor's retained set and check it was recorded by the same tarball."""
    identity = read_json(identity_path)
    base = set_path(identity["version"])
    destination = Path(destination)
    (destination / "controls").mkdir(parents=True)
    body = read_corpus(corpus, f"{base}/manifest.json")
    (destination / "manifest.json").write_bytes(body)
    manifest = json.loads(body)
    require(manifest.get("schema") == SET_SCHEMA and manifest.get("sdk") == "typescript"
            and manifest.get("package_key") == PACKAGE_KEY,
            f"the retained {identity['version']} set is not a TypeScript set")
    require(manifest["artifact"] == artifact(identity),
            f"the retained {identity['version']} set was recorded by another tarball than the registry serves")
    require(manifest["source_revision"] == identity["source_revision"],
            f"the retained {identity['version']} set names another source revision than the v{identity['version']} tag")
    require(sorted(manifest["cases"]) == sorted(FAMILIES), "the retained set does not hold the six families")
    for family in FAMILIES:
        body = read_corpus(corpus, f"{base}/{family}.json")
        require(sha256(body).hexdigest() == manifest["cases"][family]["sha256"],
                f"the retained {family} export differs from its manifest")
        (destination / f"{family}.json").write_bytes(body)
    body = read_corpus(corpus, f"{base}/controls/{REORDER}.json")
    require(sha256(body).hexdigest() == manifest["controls"][REORDER]["sha256"],
            "the retained reorder control differs from its manifest")
    (destination / "controls" / f"{REORDER}.json").write_bytes(body)


def case_record(case_dir):
    case_dir = Path(case_dir)
    child = case_dir / "child.history.json"
    return decision_record(
        read_json(case_dir / "history.json"),
        read_json(case_dir / CHECKPOINT_FILE)["checkpoint_history_sequence"],
        read_json(child) if child.exists() else None,
    )


def from_checkpoint(record):
    """The decisions with the checkpoint or a later event as their last input, and the terminal result."""
    checkpoint = record["checkpoint_history_sequence"]
    return {
        "checkpoint_history_sequence": checkpoint,
        "decisions": [decision for decision in record["decisions"] if decision["history_sequence"] >= checkpoint],
        "terminal": record["terminal"],
    }


def authored(record):
    """What the workflow decided from the checkpoint on, without options: an open step keeps its recorded ones."""
    return {
        "decisions": [[{**command, "authored": {name: value for name, value in command["authored"].items() if name != "options"}}
                       for command in decision["commands"]] for decision in from_checkpoint(record)["decisions"]],
        "terminal": record["terminal"],
    }


def report_fields(report):
    return {field: report[field] for field in ("type", "history_sequence", "recorded", "replayed")}


def compare(output, runtime, predecessor_runtime):
    """The release resumed the predecessor's runs to the same commands, and replayed its exports offline.

    If both need the same Server, the same holds with the roles swapped.
    """
    way_back = runtime == predecessor_runtime
    output = Path(output)
    identity = read_json(output / "identity.json")
    previous = read_json(output / "predecessor-identity.json")
    require(release_key(previous["version"]) < release_key(identity["version"]),
            "the predecessor must be a lower release")
    retained = read_json(output / ".corpus" / "manifest.json")
    candidate = {family: case_record(output / "cases" / family) for family in FAMILIES}
    predecessor = {family: case_record(output / "compare" / "predecessor" / family) for family in FAMILIES}
    # upgrade: the predecessor wrote and the release resumed, so the commands
    # must equal the predecessor's own; rollback: the release wrote and the
    # predecessor resumed, so they must equal the release's own.
    producers = {"upgrade": (previous, identity, predecessor)}
    if way_back:
        producers["rollback"] = (identity, previous, candidate)
    live = {}
    for direction, (writer, reader, expected) in producers.items():
        cases = {}
        for family in FAMILIES:
            observed = case_record(output / "compare" / direction / family)
            require(authored(observed) == authored(expected[family]), f"{direction} {family}: the resumed run's commands "
                    f"differ from the {writer['version']} producer's")
            tail = from_checkpoint(observed)
            cases[family] = {"checkpoint_history_sequence": tail["checkpoint_history_sequence"],
                             "decisions_from_checkpoint": len(tail["decisions"]),
                             "terminal": tail["terminal"]["status"]}
        control = output / "compare" / direction / REORDER_CASE
        mine = report_fields(read_json(control / "live-report.json"))
        require(mine == report_fields(read_json(control / "offline-report.json"))
                and mine == retained["controls"][REORDER]["expected"],
                f"{direction}: the {reader['version']} reader's reorder report differs from the retained one")
        live[direction] = {"writer": writer["version"], "reader": reader["version"], "cases": cases,
                           "reorder_after_restart": {"live": mine, "offline": mine}}

    offline = {"retained": set(), "candidate": set()}
    for line in (output / "compare" / "offline.tsv").read_text(encoding="utf-8").splitlines():
        label, release, report = line.split("\t")
        report = json.loads(report)
        require(report.get("offline_replay") == "completed", f"offline replay of {report.get('case')} did not complete")
        reader = identity if label == "retained" else previous
        require(release == reader["version"], f"the {label} exports were replayed by {release}")
        offline[label].add(report["case"])
    require(offline == {"retained": set(FAMILIES), "candidate": set(FAMILIES) if way_back else set()},
            "offline replay did not cover the six families")
    expected = retained["controls"][REORDER]["expected"]
    require(report_fields(read_json(output / "compare" / "retained-control-report.json")) == expected,
            "the release reports a different divergence on the retained reorder control")
    replays = {"candidate_replays_retained": {"cases": list(FAMILIES), "reorder_after_restart": expected}}
    if way_back:
        control = report_fields(read_json(output / "compare" / "candidate-control-report.json"))
        require(control == report_fields(read_json(output / "cases" / REORDER_CASE / "offline-report.json")),
                "the predecessor reports a different divergence on the release's reorder control")
        replays["predecessor_replays_candidate"] = {"cases": list(FAMILIES), "reorder_after_restart": control}

    write_json(output / "compare" / "report.json", {
        "schema": "durable-workflow.typescript-release-comparison.v1",
        "candidate": compared_artifact(identity) | {"source_revision": identity["source_revision"]},
        "predecessor": artifact(previous) | {"source_revision": previous["source_revision"]},
        "retained_predecessor_set": {"path": set_path(previous["version"]),
                                     "manifest_sha256": digest(output / ".corpus" / "manifest.json")},
        "servers": {"candidate": runtime, "predecessor": predecessor_runtime},
        "offline": replays,
        "live": live,
        "result": "pass",
    })


def build(output, runtime_version, image_index, predecessor_identity=None):
    """Assemble the release's set from a passing run."""
    output = Path(output)
    identity = read_json(output / "identity.json")
    predecessor = None
    if predecessor_identity is not None:
        predecessor = artifact(read_json(predecessor_identity))
        require(release_key(predecessor["version"]) < release_key(identity["version"]),
                "the predecessor must be a lower release")
        require(read_json(output / "compare" / "report.json")["result"] == "pass",
                "the release comparison did not pass")
    runtime = native(runtime_version, image_index)
    destination = output / "set"
    (destination / "controls").mkdir(parents=True)
    cases = {}
    for family in FAMILIES:
        source = output / "cases" / family
        child = source / "child.history.json"
        name = f"{family}.json"
        shutil.copyfile(source / "history.json", destination / name)
        record = decision_record(
            read_json(destination / name),
            read_json(source / CHECKPOINT_FILE)["checkpoint_history_sequence"],
            read_json(child) if child.exists() else None,
        )
        cases[family] = {"golden_family": GOLDEN_FAMILY[family], "variant": "default",
                         "sha256": digest(destination / name), **record}
    reorder_dir = output / "cases" / REORDER_CASE
    control = destination / "controls" / f"{REORDER}.json"
    shutil.copyfile(reorder_dir / REORDERED_FILE, control)
    report = read_json(reorder_dir / "offline-report.json")
    expected = {field: report[field] for field in ("type", "history_sequence", "recorded", "replayed")}
    require(expected["type"] == "workflow_history_shape_mismatch" and expected["recorded"] != expected["replayed"],
            "the reorder control did not change the authored command")
    manifest = {
        "schema": SET_SCHEMA,
        "sdk": "typescript",
        "package_key": PACKAGE_KEY,
        "artifact": artifact(identity),
        "source_revision": identity["source_revision"],
        # The first set of a package has no predecessor to compare against.
        "predecessor": predecessor,
        "runtime": runtime,
        "cases": cases,
        "controls": {REORDER: {"sha256": digest(control), "expected": expected}},
    }
    write_json(destination / "manifest.json", manifest)


def main(arguments):
    match arguments:
        case ["reorder", database, case_dir]:
            reorder(database, case_dir)
        case ["confirm", case_dir]:
            confirm(case_dir)
        case ["fetch", corpus, destination, identity]:
            fetch(corpus, destination, identity)
        case ["compare", output, runtime_version, image_index, predecessor_version, predecessor_index]:
            compare(output, native(runtime_version, image_index), native(predecessor_version, predecessor_index))
        case ["run-record", path, runtime_version, image_index, corpus_revision]:
            run_record(path, runtime_version, image_index, corpus_revision)
        case ["build", output, runtime_version, image_index]:
            build(output, runtime_version, image_index)
        case ["build", output, runtime_version, image_index, predecessor_identity]:
            build(output, runtime_version, image_index, predecessor_identity)
        case _:
            raise SystemExit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
