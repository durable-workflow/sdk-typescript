// Prints the identity of the SDK install.sh installed:
//
//   node scripts/conformance/identity.ts TARBALL SOURCE_REVISION
//
// It refuses an install whose files differ from the tarball's `package/`
// entries, measured with the same tree digest.

import { mkdtempSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFileSync } from 'node:child_process';

import { fileSha256, installedIdentity, treeDigest } from './support.ts';

const [tarball, revision] = process.argv.slice(2);
if (tarball === undefined || revision === undefined || !/^[0-9a-f]{40}$/.test(revision)) {
  console.error('usage: node scripts/conformance/identity.ts TARBALL SOURCE_REVISION');
  process.exit(2);
}
const unpacked = mkdtempSync(join(dirname(fileURLToPath(import.meta.url)), '.tarball-'));
try {
  execFileSync('tar', ['-xzf', tarball, '-C', unpacked]);
  const installed = installedIdentity();
  if (treeDigest(join(unpacked, 'package')) !== installed.installed_sha256) {
    console.error('the installed SDK differs from the tarball');
    process.exit(1);
  }
  console.log(JSON.stringify({ version: installed.version, source_revision: revision, tarball_sha256: fileSha256(tarball), installed_sha256: installed.installed_sha256 }));
} finally {
  rmSync(unpacked, { recursive: true, force: true });
}
