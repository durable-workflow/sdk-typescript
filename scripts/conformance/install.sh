#!/bin/sh
# Installs a packed SDK tarball (test/consumers/pack.sh builds one at
# test/consumers/.pack/durable-workflow-sdk.tgz) into node_modules beside
# this script, where every live conformance adapter and driver imports
# @durable-workflow/sdk from. Prints the identity the receipts record:
#
#   {"version":"0.0.0","source_revision":"<commit>","tarball_sha256":"<hex>","installed_sha256":"<hex>"}
#
#   scripts/conformance/install.sh TARBALL [SOURCE_REVISION]
#
# SOURCE_REVISION defaults to this checkout's HEAD. The SDK has no runtime
# dependencies, so the install never reaches a registry.
set -eu
if [ $# -lt 1 ] || [ $# -gt 2 ] || [ ! -f "$1" ]; then
  echo "usage: scripts/conformance/install.sh TARBALL [SOURCE_REVISION]" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
tarball=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
revision=${2:-$(git -C "$here" rev-parse HEAD)}
case $revision in
  *[!0-9a-f]*|'') echo "SOURCE_REVISION must be a 40-character commit" >&2; exit 2 ;;
esac
if [ ${#revision} -ne 40 ]; then
  echo "SOURCE_REVISION must be a 40-character commit" >&2
  exit 2
fi
rm -rf "$here/node_modules"
(cd "$here" && npm install --no-save --no-package-lock --ignore-scripts --no-audit --no-fund --offline "$tarball" >/dev/null)
node "$here/identity.ts" "$tarball" "$revision"
