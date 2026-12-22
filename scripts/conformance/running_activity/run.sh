#!/usr/bin/env bash
# Checks, on a real Native Server, that a running activity is never started
# again by its own worker: across the worker's heartbeats, and across a
# Server outage longer than the Server's 30-second worker staleness window.
# Also checks that two live workers on one worker id don't replace each other
# in a loop.
#
#   bash scripts/conformance/running_activity/run.sh TARBALL|npm:VERSION
#
# TARBALL is a packed SDK (test/consumers/pack.sh builds one); npm:VERSION is
# a published release. Exits with 1 when any case fails. The Release
# candidate workflow runs it before it writes a receipt.
# Set RA_CONTAINER_PREFIX to name the Native container.
set -euo pipefail

# Native Server 3.73.0, on SQLite.
image=ghcr.io/durable-workflow/server@sha256:938a37d6fa2b1d9dd2f273ea901b5aaa40b2ba74e31d397c87966ab456dd94e2
outage_seconds=40

if [[ $# -ne 1 ]]; then
    printf 'Usage: bash run.sh TARBALL|npm:VERSION\n' >&2
    exit 2
fi
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
sh "$here/../install.sh" "$1"

scratch=$(mktemp -d)
container="${RA_CONTAINER_PREFIX:-running-activity}-native-$$"
cleanup() {
    docker rm -f "$container" >/dev/null 2>&1 || true
    rm -rf -- "$scratch"
}
trap cleanup EXIT
mkdir -m 0700 "$scratch/data"
DW_AUTH_TOKEN="ra-$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')"
export DW_AUTH_TOKEN
# The Server must return on the same port, so the port is chosen here.
port=$(node -e 'const s = require("node:net").createServer().listen(0, "127.0.0.1", () => { console.log(s.address().port); s.close(); })')
# Plain HTTP stays on the loopback interface.
export DW_ENDPOINT="http://127.0.0.1:$port" # NOSONAR: loopback endpoint
docker run -d --init --name "$container" --user "$(id -u):$(id -g)" --memory 2g --cpus 2 \
    -p "127.0.0.1:$port:8080" -v "$scratch/data:/data" \
    -e DB_CONNECTION=sqlite -e DB_DATABASE=/data/server.sqlite -e DW_AUTH_TOKEN "$image" >/dev/null
wait_ready() {
    for _ in $(seq 1 60); do
        if curl -fsS -o /dev/null "$DW_ENDPOINT/api/ready" 2>/dev/null; then return; fi
        sleep 1
    done
    printf 'Native did not become ready\n' >&2
    exit 1
}
wait_ready

failed=0
node "$here/driver.ts" heartbeats || failed=1
node "$here/driver.ts" shared-worker-id || failed=1

node "$here/driver.ts" outage "$scratch/running" &
driver=$!
for _ in $(seq 1 30); do
    if [[ -e $scratch/running ]]; then break; fi
    sleep 1
done
docker stop -t 5 "$container" >/dev/null
sleep "$outage_seconds"
docker start "$container" >/dev/null
wait "$driver" || failed=1
exit "$failed"
