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
  corpus_set.py build OUTPUT RUNTIME_VERSION IMAGE_INDEX
"""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import sqlite3
import sys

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
    fields = ("type", "history_sequence", "recorded", "replayed", "message")
    require(all(offline[field] == live_report[field] for field in fields),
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


def build(output, runtime_version, image_index):
    """Assemble the release's set from a passing run."""
    output = Path(output)
    identity = read_json(output / "identity.json")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", image_index), "the Native image index must be a sha256 digest")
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
        "predecessor": None,
        "runtime": {"kind": "native", "backend": BACKEND, "version": runtime_version, "image_index": image_index},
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
        case ["build", output, runtime_version, image_index]:
            build(output, runtime_version, image_index)
        case _:
            raise SystemExit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
