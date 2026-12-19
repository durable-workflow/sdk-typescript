#!/bin/sh
# Installs the SDK into node_modules beside this script, where every live
# conformance adapter and driver imports @durable-workflow/sdk from, and
# prints the identity the receipts record.
#
#   scripts/conformance/install.sh TARBALL [SOURCE_REVISION]
#   scripts/conformance/install.sh npm:VERSION
#
# TARBALL is a packed SDK (test/consumers/pack.sh builds one at
# test/consumers/.pack/durable-workflow-sdk.tgz). SOURCE_REVISION defaults
# to this checkout's HEAD:
#
#   {"version":"0.0.0","source_revision":"<commit>","tarball_sha256":"<hex>","installed_sha256":"<hex>"}
#
# npm:VERSION fetches the published @durable-workflow/sdk@VERSION tarball
# from the npm registry, which checks it against the registry's integrity.
# Its source revision is the commit of this checkout's vVERSION tag, and the
# identity also records the registry and the tarball's SHA-512 integrity:
#
#   {"version":"0.1.1","source_revision":"<tag commit>","tarball_sha256":"<hex>","installed_sha256":"<hex>","registry":"npm","integrity":"sha512-..."}
#
# The SDK has no runtime dependencies, so installing the tarball never
# reaches a registry.
set -eu
usage() {
  echo "usage: scripts/conformance/install.sh TARBALL [SOURCE_REVISION] | npm:VERSION" >&2
  exit 2
}
here=$(cd "$(dirname "$0")" && pwd)
registry=
case ${1:-} in
  npm:*)
    [ $# -eq 1 ] || usage
    version=${1#npm:}
    if ! printf '%s\n' "$version" | grep -Eqx '(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)'; then
      echo "npm:VERSION must name an exact release" >&2
      exit 2
    fi
    if ! revision=$(git -C "$here" rev-parse --verify --quiet "refs/tags/v$version^{commit}"); then
      echo "this checkout has no v$version tag; fetch the release tags first" >&2
      exit 2
    fi
    packed=$(mktemp -d "$here/.npm-XXXXXX")
    trap 'rm -rf "$packed"' EXIT
    (cd "$packed" && npm pack "@durable-workflow/sdk@$version" --registry https://registry.npmjs.org/ \
      --ignore-scripts --silent >/dev/null)
    tarball="$packed/durable-workflow-sdk-$version.tgz"
    registry=npm
    ;;
  *)
    if [ $# -lt 1 ] || [ $# -gt 2 ] || [ ! -f "$1" ]; then
      usage
    fi
    tarball=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
    revision=${2:-$(git -C "$here" rev-parse HEAD)}
    ;;
esac
case $revision in
  *[!0-9a-f]*|'') echo "SOURCE_REVISION must be a 40-character commit" >&2; exit 2 ;;
  *) ;;
esac
if [ ${#revision} -ne 40 ]; then
  echo "SOURCE_REVISION must be a 40-character commit" >&2
  exit 2
fi
rm -rf "$here/node_modules"
(cd "$here" && npm install --no-save --no-package-lock --ignore-scripts --no-audit --no-fund --offline "$tarball" >/dev/null)
node "$here/identity.ts" "$tarball" "$revision" $registry
