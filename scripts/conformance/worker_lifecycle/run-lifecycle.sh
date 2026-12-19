#!/usr/bin/env bash
# Runs every shared worker lifecycle cell with an installed SDK tarball
# against a running Native Server, assembles one receipt and checks it with
# the shared lifecycle checker. A worker that negotiates provisional
# activity delivery runs the provisional matrix.
#
#   DW_ENDPOINT=http://127.0.0.1:8080 DW_AUTH_TOKEN=... \
#     bash scripts/conformance/worker_lifecycle/run-lifecycle.sh NEW_RECEIPT CORPUS_CHECKOUT TARBALL [SOURCE_REVISION]
#
# The Server must run with DW_ACTIVITY_TASK_TIMEOUT=4, so the recovery
# cells wait out a 4-second activity lease. CORPUS_CHECKOUT is
# durable-workflow/.github at the pinned commit below. TARBALL is a packed
# SDK, or npm:VERSION for the published release (see ../install.sh).
# SOURCE_REVISION defaults to this checkout's HEAD and does not apply to
# npm:VERSION, whose revision is the vVERSION tag's commit.
set -euo pipefail
umask 077

corpus_commit=f0f484a603187f6898be946b3694e9ff6a342815
if [[ $# -lt 3 || $# -gt 4 ]]; then
    printf 'Usage: bash run-lifecycle.sh NEW_RECEIPT CORPUS_CHECKOUT TARBALL [SOURCE_REVISION]\n' >&2
    exit 2
fi
receipt=$1
corpus=$(cd -- "$2" && pwd -P)
tarball=$3
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
revision=${4:-$(git -C "$here" rev-parse HEAD)}
: "${DW_ENDPOINT:?DW_ENDPOINT must name the Server}"
if [[ -z ${DW_AUTH_TOKEN:-} && -z ${DW_AUTH_TOKEN_FILE:-} ]]; then
    printf 'Set DW_AUTH_TOKEN or DW_AUTH_TOKEN_FILE\n' >&2
    exit 2
fi
test ! -e "$receipt"
if [[ -d $corpus/.git ]] && [[ $(git -C "$corpus" rev-parse HEAD) != "$corpus_commit" ]]; then
    printf 'The corpus checkout must be durable-workflow/.github at %s\n' "$corpus_commit" >&2
    exit 1
fi

scratch=$(mktemp -d "$here/.run-XXXXXX")
trap 'rm -rf -- "$scratch"' EXIT

if [[ $tarball == npm:* ]]; then
    if [[ $# -eq 4 ]]; then
        printf 'npm:VERSION takes its revision from the vVERSION tag\n' >&2
        exit 2
    fi
    sh "$here/../install.sh" "$tarball" > "$scratch/identity.json"
else
    sh "$here/../install.sh" "$tarball" "$revision" > "$scratch/identity.json"
fi
export DW_LIFECYCLE_FIXTURE=$corpus/conformance/lifecycle/worker-lifecycle-v1.json
driver=$here/driver.ts

for (( attempt=1; attempt<=60; attempt++ )); do
    if curl -fsS --max-time 1 "$DW_ENDPOINT/api/ready" >/dev/null 2>&1; then break; fi
    if (( attempt == 60 )); then printf 'The Server is not ready\n' >&2; exit 1; fi
    sleep 1
done

node "$driver" negotiation > "$scratch/negotiation.json"
cases=$(node --input-type=module -e '
    import { readFileSync } from "node:fs";
    const { selectMatrix } = await import(process.argv[1]);
    console.log(selectMatrix(JSON.parse(readFileSync(process.argv[2], "utf8"))).join(" "));
' "$here/receipt.ts" "$scratch/negotiation.json")
for name in $cases; do
    printf 'Running %s\n' "$name" >&2
    node "$driver" "$name" > "$scratch/$name.json"
done

node --input-type=module -e '
    import { readFileSync, writeFileSync } from "node:fs";
    const [module, directory, matrix] = process.argv.slice(1);
    const { assembleReceipt } = await import(module);
    const read = (name) => JSON.parse(readFileSync(`${directory}/${name}.json`, "utf8"));
    const names = matrix.split(" ");
    const cases = Object.fromEntries(names.map((name) => [name, read(name)]));
    writeFileSync(`${directory}/receipt.json`, `${JSON.stringify(assembleReceipt(read("identity"), cases, names), null, 2)}\n`);
' "$here/receipt.ts" "$scratch" "$cases"

matrix=()
if [[ $cases == *shutdown_provisional_delivery* ]]; then matrix=(--provisional-matrix); fi
python3 -I "$corpus/conformance/lifecycle/check_receipts.py" "$scratch/receipt.json" "${matrix[@]}"
(set -o noclobber; cat -- "$scratch/receipt.json" > "$receipt")
