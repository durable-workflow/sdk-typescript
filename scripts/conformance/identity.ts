// Prints the identity of the SDK install.sh installed:
//
//   node scripts/conformance/identity.ts TARBALL SOURCE_REVISION [npm]
//
// With `npm`, the tarball is the published registry tarball: the identity
// also records the registry and its SHA-512 integrity, and the installed
// version must be a release.
// It refuses an install whose files differ from the tarball's `package/`
// entries, measured with the same tree digest.

import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFileSync } from 'node:child_process';

import { fileSha256, installedIdentity, systemCommand, treeDigest } from './support.ts';

const [tarball, revision, registry, ...rest] = process.argv.slice(2);
if (tarball === undefined || revision === undefined || !/^[0-9a-f]{40}$/.test(revision) || (registry !== undefined && registry !== 'npm') || rest.length > 0) {
  console.error('usage: node scripts/conformance/identity.ts TARBALL SOURCE_REVISION [npm]');
  process.exit(2);
}
const unpacked = mkdtempSync(join(dirname(fileURLToPath(import.meta.url)), '.tarball-'));
try {
  execFileSync(systemCommand('tar'), ['-xzf', tarball, '-C', unpacked]);
  const installed = installedIdentity();
  if (treeDigest(join(unpacked, 'package')) !== installed.installed_sha256) {
    console.error('the installed SDK differs from the tarball');
    process.exit(1);
  }
  const identity: Record<string, string> = { version: installed.version, source_revision: revision, tarball_sha256: fileSha256(tarball), installed_sha256: installed.installed_sha256 };
  if (registry === 'npm') {
    if (!/^\d+\.\d+\.\d+$/.test(installed.version)) {
      console.error(`the registry tarball holds ${installed.version}, not a release`);
      process.exit(1);
    }
    identity['registry'] = 'npm';
    identity['integrity'] = `sha512-${createHash('sha512').update(readFileSync(tarball)).digest('base64')}`;
  }
  console.log(JSON.stringify(identity));
} finally {
  rmSync(unpacked, { recursive: true, force: true });
}
