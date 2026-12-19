#!/usr/bin/env bash
# Run the shared payload decode-recovery cases against the SDK packed from
# this checkout and a published Native image, writing one JSON report per
# case:
#
#   scripts/conformance/decode_recovery/run.sh <native-image> <result-dir> [case...]
#
# Set DR_TARBALL to install an existing tarball, or npm:VERSION for the
# published release, instead of packing one, and
# DR_CONTAINER_PREFIX to name the Native container. The container runs as
# the current user on a loopback port and is removed on exit.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)
image=${1:?usage: run.sh <native-image> <result-dir>}
results=${2:?usage: run.sh <native-image> <result-dir>}
shift 2
cases=("$@")
if [ ${#cases[@]} -eq 0 ]; then
  cases=(activity_result signal_input update_input child_result external_payload
    activity_result_unsafe_long signal_input_unsafe_long child_result_unsafe_long)
fi
prefix=${DR_CONTAINER_PREFIX:-decode-recovery}
mkdir -p "$results"
results=$(cd "$results" && pwd)
work=$(mktemp -d "$results/.work-XXXXXX")
store="$work/external"
mkdir -m 0700 "$store"
container="$prefix-server-$(head -c 4 /dev/urandom | od -An -tx1 | tr -d ' \n')"
token="dr-$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')"
cleanup() {
  docker rm -f "$container" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

tarball=${DR_TARBALL:-}
if [ -z "$tarball" ]; then
  "$root/test/consumers/pack.sh" >/dev/null
  tarball="$root/test/consumers/.pack/durable-workflow-sdk.tgz"
fi
case $tarball in
  npm:*) "$root/scripts/conformance/install.sh" "$tarball" > "$results/sdk.json" ;;
  *) "$root/scripts/conformance/install.sh" "$tarball" "$(git -C "$root" rev-parse HEAD)" > "$results/sdk.json" ;;
esac

docker run -d --rm --init --name "$container" --user "$(id -u):$(id -g)" \
  -p 127.0.0.1::8080 -e DB_CONNECTION=sqlite -e DB_DATABASE=/external/server.sqlite \
  -e DW_AUTH_TOKEN="$token" -v "$store:/external" "$image" >/dev/null
address=$(docker port "$container" 8080/tcp | head -n 1)
# Plain HTTP stays on the loopback interface: the port is published on
# 127.0.0.1 only.
endpoint="http://$address" # NOSONAR: loopback endpoint (127.0.0.1)
for _ in $(seq 1 60); do
  if curl -fsS -o /dev/null "$endpoint/api/ready" 2>/dev/null; then break; fi # NOSONAR: loopback endpoint (127.0.0.1)
  sleep 1
done
curl -fsS -o /dev/null "$endpoint/api/ready" # NOSONAR: loopback endpoint (127.0.0.1)
docker image inspect "$image" --format '{{index .RepoDigests 0}}' > "$results/server-image.txt"

status=0
for case in "${cases[@]}"; do
  if DW_ENDPOINT="$endpoint" DW_AUTH_TOKEN="$token" DR_PREFIX="$prefix" DR_EXTERNAL_ROOT="$store" DR_SERVER_CONTAINER="$container" node "$here/driver.ts" "$case" > "$results/$case.json"; then # NOSONAR: loopback endpoint (127.0.0.1)
    echo "$case: $(node -e 'process.stdout.write(JSON.parse(require("fs").readFileSync(process.argv[1], "utf8")).status)' "$results/$case.json")"
  else
    echo "$case: fail" >&2
    status=1
  fi
done
exit "$status"
