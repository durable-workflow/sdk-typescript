#!/usr/bin/env bash
# Records the cross-release replay set of a published @durable-workflow/sdk
# release on a pinned Native Server image:
#
#   bash scripts/conformance/release_replay/run.sh OUTPUT VERSION
#
# OUTPUT must not exist. VERSION is an npm release, such as 0.1.1; this
# checkout must have its vVERSION tag. Native runs on SQLite as the current
# user on a loopback port, and is stopped and restarted on the same database
# so every reader is a new process after the writer stopped. The script
# writes OUTPUT/set, the set for
# durable-workflow/.github conformance/cross-release-replay/sets/typescript/durable-workflow-sdk/VERSION/sqlite.
# Set RR_CONTAINER_PREFIX to name the Native container.
set -euo pipefail
umask 077

native_version=3.68.0
image_index=sha256:84c170553e02c9764db8ae5016eeaf98141aea6f1ce5ad3d148e2dd6638532b6
image=ghcr.io/durable-workflow/server@$image_index
families=(single-activity signal-wait condition-timeout update-wait version-marker saga-compensation)
reorder=reordered-activity-results

if [[ $# -ne 2 ]]; then
    printf 'Usage: bash run.sh OUTPUT VERSION\n' >&2
    exit 2
fi
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
out=$1
version=$2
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

sh "$here/../install.sh" "npm:$version" > "$out/identity.json"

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
driver() { node "$here/driver.ts" "$@"; }

start_native server.sqlite
for family in "${families[@]}"; do
    mkdir -p "$out/cases/$family"
    driver write "$family" "$out/cases/$family"
    driver resume "$family" "$out/cases/$family"
    driver replay "$family" "$out/cases/$family/history.json"
done

# The reorder control: the writer stops once both activity results are
# recorded. A copy of that database is the checkpoint; the original run then
# completes, and its export with the two results swapped is the control.
cases=$out/cases/$reorder
mkdir -p "$cases"
driver write "$reorder" "$cases"
stop_native
for suffix in '' -wal -shm; do
    if [[ -e "$data/server.sqlite$suffix" ]]; then cp "$data/server.sqlite$suffix" "$data/checkpoint.sqlite$suffix"; fi
done
start_native server.sqlite
driver resume "$reorder" "$cases"
driver replay "$reorder" "$cases/history.json"
stop_native
python3 -I "$here/corpus_set.py" reorder "$data/checkpoint.sqlite" "$cases"
start_native checkpoint.sqlite
driver mismatch-live "$cases" > "$cases/live-report.json"
stop_native
driver mismatch-offline "$cases/reordered.json" > "$cases/offline-report.json"
python3 -I "$here/corpus_set.py" confirm "$cases"

python3 -I "$here/corpus_set.py" build "$out" "$native_version" "$image_index"
printf 'Set: %s\n' "$out/set"
