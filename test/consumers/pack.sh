#!/bin/sh
# Builds the package with tsc, packs it with npm, and leaves the tarball at
# test/consumers/.pack/durable-workflow-sdk.tgz (unpacked beside it in
# .pack/package/) for the consumer fixtures to install.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
rm -rf "$here/.pack"
mkdir -p "$here/.pack"
cd "$root"
# npm pack runs the prepack script, which is the tsc build.
tarball=$(npm pack --silent --pack-destination "$here/.pack" | tail -n 1)
mv "$here/.pack/$tarball" "$here/.pack/durable-workflow-sdk.tgz"
tar -xzf "$here/.pack/durable-workflow-sdk.tgz" -C "$here/.pack"
echo "packed $tarball:"
tar -tzf "$here/.pack/durable-workflow-sdk.tgz" | sort > "$here/.pack/contents.txt"
cat "$here/.pack/contents.txt"
# Only the build, its sources (for the declaration maps), the manifest, the
# README, the changelog and the license.
unexpected=$(grep -Ev '^package/(dist/.+\.(js|d\.ts|d\.ts\.map)|src/.+\.ts|package\.json|README\.md|CHANGELOG\.md|LICENSE)$' "$here/.pack/contents.txt" || true)
if [ -n "$unexpected" ]; then
  echo "unexpected files in the tarball:" >&2
  echo "$unexpected" >&2
  exit 1
fi
for entry in index client/index worker/index workflow/index testing/index; do
  for ext in js d.ts; do
    grep -qx "package/dist/$entry.$ext" "$here/.pack/contents.txt" || { echo "missing dist/$entry.$ext" >&2; exit 1; }
  done
done
