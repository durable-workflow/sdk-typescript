#!/usr/bin/env bash
# Records the cross-release replay set of a published @durable-workflow/sdk
# release on a pinned Native Server image, and compares it with the
# predecessor release:
#
#   bash scripts/conformance/release_replay/run.sh OUTPUT VERSION [PREDECESSOR]
#   bash scripts/conformance/release_replay/run.sh --candidate TARBALL OUTPUT VERSION PREDECESSOR
#
# OUTPUT must not exist. VERSION and PREDECESSOR are npm releases, such as
# 0.1.2 and 0.1.1; this checkout must have their vVERSION tags. Native runs
# on SQLite as the current user on a loopback port, and is stopped and
# restarted on the same database so every reader is a new process after the
# writer stopped. The script writes OUTPUT/set, the set for
# durable-workflow/.github conformance/cross-release-replay/sets/typescript/durable-workflow-sdk/VERSION/sqlite.
#
# With PREDECESSOR, the predecessor's set must be retained in the shared
# corpus at corpus_revision, recorded by the same npm tarball on the same
# Native image. Each release replays the other's exports offline, and each
# resumes the other's live runs after the checkpoint; OUTPUT/compare/report.json
# is the comparison, and the set names PREDECESSOR. Without it, the set is
# the first of its chain and its predecessor is null.
#
# --candidate compares a packed tarball that is not on npm yet, such as
# test/consumers/.pack/durable-workflow-sdk.tgz built from this checkout's
# HEAD, with PREDECESSOR before the release is tagged. VERSION must be the
# tarball's version and this checkout must be clean. It runs the same
# comparison, writes OUTPUT/compare/report.json and OUTPUT/run.json, and
# records no set: a set is recorded only from the published tarball.
# Set RR_CONTAINER_PREFIX to name the Native container.
set -euo pipefail
umask 077

native_version=3.68.0
image_index=sha256:84c170553e02c9764db8ae5016eeaf98141aea6f1ce5ad3d148e2dd6638532b6
image=ghcr.io/durable-workflow/server@$image_index
# The durable-workflow/.github commit that holds the predecessor's retained set:
# the TypeScript 0.1.1, 0.1.2, 0.2.0, 0.2.1, 0.3.0, 0.4.0, 0.4.1, 0.4.2, 0.4.3, 0.4.4, 0.4.5, 0.4.6, 0.4.7, 0.4.8, 0.4.9, 0.5.0, 0.5.1, 0.5.2, 0.5.3, 0.5.4, 0.5.5, 0.5.6, 0.5.7, 0.5.8, 0.6.0 and 0.6.1 sets. 0.1.2 was
# compared at f6dd1b1, which holds 0.1.1, 0.2.0 at 89f99c3, which holds 0.1.2,
# 0.2.1 at c278b60, which holds 0.2.0, 0.3.0 at 8665dac, which holds 0.2.1,
# 0.4.0 at b6ed023, which holds 0.3.0, 0.4.1 at 9d4b2ec, which holds 0.4.0,
# 0.4.2 at 1a75075, which holds 0.4.1,
# 0.4.3 at e361cf6, which holds 0.4.2,
# 0.4.4 at 5d5765b, which holds 0.4.3,
# 0.4.5 at 2b14c87, which holds 0.4.4,
# 0.4.6 at 16e08c2, which holds 0.4.5,
# 0.4.7 at 2c76d2d, which holds 0.4.6,
# 0.4.8 at 1088825, which holds 0.4.7,
# 0.4.9 at 48855a6, which holds 0.4.8,
# 0.5.0 at af0f523, which holds 0.4.9,
# 0.5.1 at 6f8f818, which holds 0.5.0,
# 0.5.2 at dcbf36e, which holds 0.5.1,
# 0.5.3 at 16cb8df, which holds 0.5.2,
# 0.5.4 at 4599404, which holds 0.5.3,
# 0.5.5 at dfcc753, which holds 0.5.4,
# 0.5.6 at 115ed0e, which holds 0.5.5,
# 0.5.7 at 1e97dca, which holds 0.5.6,
# 0.5.8 at 9af6c4f, which holds 0.5.7,
# 0.6.0 at 1aa1ce5, which holds 0.5.8,
# and 0.6.1 at 669d85e, which holds 0.6.0.
corpus_revision=eb08148224f3961728fbdf1bdad05c924f077ac3
corpus="https://raw.githubusercontent.com/durable-workflow/.github/$corpus_revision/conformance/cross-release-replay"
families=(single-activity signal-wait condition-timeout update-wait version-marker saga-compensation)
reorder=reordered-activity-results

usage() {
    printf 'Usage: bash run.sh OUTPUT VERSION [PREDECESSOR]\n       bash run.sh --candidate TARBALL OUTPUT VERSION PREDECESSOR\n' >&2
    exit 2
}
candidate=
if [[ "${1:-}" == --candidate ]]; then
    [[ $# -eq 5 && -f "$2" ]] || usage
    candidate=$(cd -- "$(dirname -- "$2")" && pwd -P)/$(basename -- "$2")
    shift 2
elif [[ $# -ne 2 && $# -ne 3 ]]; then
    usage
fi
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
out=$1
version=$2
predecessor=${3:-}
if [[ -n "$candidate" ]]; then
    # The candidate's identity names this checkout's HEAD as its source, so
    # the tarball must be built from exactly that tree.
    if [[ -n "$(git -C "$here" status --porcelain --untracked-files=no)" ]]; then
        printf 'The candidate must be packed from a clean checkout\n' >&2
        exit 2
    fi
fi
if [[ -n "$predecessor" && "$predecessor" == "$version" ]]; then
    printf 'The predecessor must be another release\n' >&2
    exit 2
fi
mkdir "$out"
out=$(cd -- "$out" && pwd -P)
prefix=${RR_CONTAINER_PREFIX:-release-replay}
container="$prefix-native-$(head -c 4 /dev/urandom | od -An -tx1 | tr -d ' \n')"
data="$out/.native"
mkdir -m 0700 "$data"
DW_AUTH_TOKEN="rr-$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')"
export DW_AUTH_TOKEN
cleanup() { docker rm -f "$container" >/dev/null 2>&1 || true; }
trap cleanup EXIT

# Each release gets its own copy of the driver and the SDK install beside
# it, so one process imports exactly one release.
install_release() {
    local release=$1 identity=$2
    sh "$here/../install.sh" "npm:$release" > "$identity"
    mkdir -p "$out/sdk/$release"
    cp "$here/driver.ts" "$here/cases.ts" "$here/../package.json" "$out/sdk/$release/"
    cp -R "$here/../node_modules" "$out/sdk/$release/node_modules"
}
if [[ -n "$predecessor" ]]; then
    install_release "$predecessor" "$out/predecessor-identity.json"
fi
if [[ -n "$candidate" ]]; then
    sh "$here/../install.sh" "$candidate" > "$out/identity.json"
    candidate_version=$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["version"])' "$out/identity.json")
    if [[ "$candidate_version" != "$version" ]]; then
        printf 'The candidate tarball holds %s, not %s\n' "$candidate_version" "$version" >&2
        exit 2
    fi
    mkdir -p "$out/sdk/$version"
    cp "$here/driver.ts" "$here/cases.ts" "$here/../package.json" "$out/sdk/$version/"
    cp -R "$here/../node_modules" "$out/sdk/$version/node_modules"
else
    install_release "$version" "$out/identity.json"
fi
if [[ -n "$predecessor" ]]; then
    python3 -I "$here/corpus_set.py" fetch "$corpus" "$out/.corpus" "$out/predecessor-identity.json" \
        "$native_version" "$image_index"
fi

start_native() {
    docker run -d --rm --init --name "$container" --user "$(id -u):$(id -g)" \
        --memory 2g --cpus 2 -p 127.0.0.1::8080 -v "$data:/data" \
        -e DB_CONNECTION=sqlite -e "DB_DATABASE=/data/$1" -e DW_AUTH_TOKEN "$image" >/dev/null
    # Plain HTTP stays on the loopback interface: the port is published on
    # 127.0.0.1 only.
    DW_ENDPOINT="http://$(docker port "$container" 8080/tcp | head -n 1)" # NOSONAR: loopback endpoint (127.0.0.1)
    export DW_ENDPOINT
    for _ in $(seq 1 60); do
        if curl -fsS -o /dev/null "$DW_ENDPOINT/api/ready" 2>/dev/null; then return; fi # NOSONAR: loopback endpoint (127.0.0.1)
        sleep 1
    done
    printf 'Native did not become ready\n' >&2
    exit 1
}
stop_native() {
    docker stop -t 10 "$container" >/dev/null
    while docker container inspect "$container" >/dev/null 2>&1; do sleep 0.2; done
}
# driver RELEASE COMMAND ...: the driver with that release's SDK.
driver() { local release=$1; shift; node "$out/sdk/$release/driver.ts" "$@"; }
# offline RELEASE LABEL CASE EXPORT: offline replay, logged for the comparison.
offline() {
    local line
    line=$(driver "$1" replay "$3" "$4")
    printf '%s\n' "$line"
    printf '%s\t%s\t%s\n' "$2" "$1" "$line" >> "$out/compare/offline.tsv"
}

# run_cases WRITER READER DIR DATABASE: WRITER runs each case until its
# checkpoint and stops; a new READER process completes the original run.
# Both releases replay each completed export offline.
run_cases() {
    local writer=$1 reader=$2 dir=$3 database=$4 family cases
    start_native "$database.sqlite"
    for family in "${families[@]}"; do
        mkdir -p "$dir/$family"
        driver "$writer" write "$family" "$dir/$family"
        driver "$reader" resume "$family" "$dir/$family"
        driver "$reader" replay "$family" "$dir/$family/history.json"
        if [[ "$writer" != "$reader" ]]; then driver "$writer" replay "$family" "$dir/$family/history.json"; fi
    done

    # The reorder control: the writer stops once both activity results are
    # recorded. A copy of that database is the checkpoint; the original run
    # then completes, and its export with the two results swapped is the
    # control. A new READER worker reads the swapped checkpoint.
    cases=$dir/$reorder
    mkdir -p "$cases"
    driver "$writer" write "$reorder" "$cases"
    stop_native
    for suffix in '' -wal -shm; do
        if [[ -e "$data/$database.sqlite$suffix" ]]; then
            cp "$data/$database.sqlite$suffix" "$data/$database-checkpoint.sqlite$suffix"
        fi
    done
    start_native "$database.sqlite"
    driver "$writer" resume "$reorder" "$cases"
    driver "$writer" replay "$reorder" "$cases/history.json"
    stop_native
    python3 -I "$here/corpus_set.py" reorder "$data/$database-checkpoint.sqlite" "$cases"
    start_native "$database-checkpoint.sqlite"
    driver "$reader" mismatch-live "$cases" > "$cases/live-report.json"
    stop_native
    driver "$reader" mismatch-offline "$cases/reordered.json" > "$cases/offline-report.json"
    python3 -I "$here/corpus_set.py" confirm "$cases"
}

run_cases "$version" "$version" "$out/cases" server

if [[ -n "$predecessor" ]]; then
    mkdir -p "$out/compare"
    : > "$out/compare/offline.tsv"
    # Offline, in both directions: the release replays the predecessor's
    # retained set, and the predecessor replays the release's new exports.
    for family in "${families[@]}"; do
        offline "$version" retained "$family" "$out/.corpus/$family.json"
        offline "$predecessor" candidate "$family" "$out/cases/$family/history.json"
    done
    driver "$version" mismatch-offline "$out/.corpus/controls/reorder-after-restart.json" > "$out/compare/retained-control-report.json"
    driver "$predecessor" mismatch-offline "$out/cases/$reorder/reordered.json" > "$out/compare/candidate-control-report.json"
    # Live, in both directions: upgrade (the predecessor writes, the release
    # resumes) and rollback (the release writes, the predecessor resumes),
    # each on its own database.
    run_cases "$predecessor" "$version" "$out/compare/upgrade" upgrade
    run_cases "$version" "$predecessor" "$out/compare/rollback" rollback
    python3 -I "$here/corpus_set.py" compare "$out"
    if [[ -n "$candidate" ]]; then
        python3 -I "$here/corpus_set.py" run-record "$out/run.json" "$native_version" "$image_index" "$corpus_revision"
        printf 'Comparison: %s\n' "$out/compare/report.json"
        exit 0
    fi
    python3 -I "$here/corpus_set.py" build "$out" "$native_version" "$image_index" "$out/predecessor-identity.json"
else
    python3 -I "$here/corpus_set.py" build "$out" "$native_version" "$image_index"
fi
printf 'Set: %s\n' "$out/set"
