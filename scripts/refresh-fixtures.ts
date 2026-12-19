// Vendors the shared contract fixtures this SDK tests against, each from one
// pinned commit of the repository that owns it.
//
//   node scripts/refresh-fixtures.ts --verify
//       Check every vendored file against its recorded SHA-256. Offline; CI
//       runs this.
//   node scripts/refresh-fixtures.ts
//       Download every fixture again from its recorded commit and rewrite the
//       recorded SHA-256 values.
//   node scripts/refresh-fixtures.ts --pin durable-workflow/.github=<commit>
//       Move every fixture from that repository to a new commit, download
//       it, and record the new commit and SHA-256 values. Repeat --pin for
//       several repositories.
//
// The manifest is fixtures/manifest.json. A fixture is never edited by hand:
// change it upstream, then pin the new commit here.

import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

interface FixtureEntry {
  path: string;
  repository: string;
  commit: string;
  source: string;
  sha256: string;
}

interface Manifest {
  schema: string;
  fixtures: FixtureEntry[];
}

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const manifestPath = join(root, 'fixtures', 'manifest.json');
const commitPattern = /^[0-9a-f]{40}$/;
const repositoryPattern = /^durable-workflow\/[A-Za-z0-9._-]+$/;

function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

async function loadManifest(): Promise<Manifest> {
  const manifest = JSON.parse(await readFile(manifestPath, 'utf8')) as Manifest;
  if (manifest.schema !== 'durable-workflow.sdk-typescript-fixtures/v1') {
    throw new Error(`unexpected fixture manifest schema ${String(manifest.schema)}`);
  }
  for (const entry of manifest.fixtures) {
    if (!repositoryPattern.test(entry.repository) || !commitPattern.test(entry.commit)) {
      throw new Error(`fixture ${entry.path} must name a durable-workflow repository and a full commit`);
    }
    if (entry.path.includes('..') || !entry.path.startsWith('fixtures/')) {
      throw new Error(`fixture path ${entry.path} must stay under fixtures/`);
    }
  }
  return manifest;
}

async function verify(manifest: Manifest): Promise<number> {
  let failures = 0;
  for (const entry of manifest.fixtures) {
    const actual = sha256(await readFile(join(root, entry.path)));
    if (actual !== entry.sha256) {
      failures++;
      console.error(`${entry.path}: SHA-256 ${actual} does not match the manifest's ${entry.sha256}`);
    } else {
      console.log(`${entry.path}: ${entry.repository}@${entry.commit.slice(0, 12)} ok`);
    }
  }
  return failures;
}

async function download(entry: FixtureEntry): Promise<Uint8Array> {
  const url = `https://raw.githubusercontent.com/${entry.repository}/${entry.commit}/${entry.source}`;
  const response = await fetch(url, { redirect: 'error' });
  if (!response.ok) {
    throw new Error(`${url} answered ${response.status}`);
  }
  return new Uint8Array(await response.arrayBuffer());
}

async function refresh(manifest: Manifest, pins: Map<string, string>): Promise<void> {
  // Download everything before writing anything, so a failed fetch leaves the
  // fixtures and the manifest as they were.
  const downloads: Array<[FixtureEntry, Uint8Array]> = [];
  for (const entry of manifest.fixtures) {
    const pinned = pins.get(entry.repository);
    downloads.push([{ ...entry, commit: pinned ?? entry.commit }, await download({ ...entry, commit: pinned ?? entry.commit })]);
  }
  manifest.fixtures = downloads.map(([entry, bytes]) => ({ ...entry, sha256: sha256(bytes) }));
  for (const [entry, bytes] of downloads) {
    await writeFile(join(root, entry.path), bytes);
  }
  await writeFile(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);
  for (const entry of manifest.fixtures) {
    console.log(`${entry.path}: ${entry.repository}@${entry.commit} ${entry.sha256}`);
  }
}

async function main(argv: string[]): Promise<number> {
  const manifest = await loadManifest();
  if (argv.includes('--verify')) {
    return (await verify(manifest)) === 0 ? 0 : 1;
  }
  const pins = new Map<string, string>();
  for (let index = 0; index < argv.length; index++) {
    if (argv[index] !== '--pin') {
      throw new Error(`unknown argument ${argv[index]}`);
    }
    const [repository, commit] = (argv[++index] ?? '').split('=');
    if (repository === undefined || commit === undefined || !repositoryPattern.test(repository) || !commitPattern.test(commit)) {
      throw new Error('--pin takes durable-workflow/<repository>=<full commit>');
    }
    pins.set(repository, commit);
  }
  await refresh(manifest, pins);
  return 0;
}

process.exitCode = await main(process.argv.slice(2));
