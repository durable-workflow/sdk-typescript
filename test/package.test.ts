import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { SDK_VERSION } from '../src/index.ts';

const root = join(import.meta.dirname, '..');

async function sourceFiles(directory: string): Promise<string[]> {
  const entries = await readdir(directory, { withFileTypes: true, recursive: true });
  return entries
    .filter((entry) => entry.isFile() && entry.name.endsWith('.ts'))
    .map((entry) => join(entry.parentPath, entry.name));
}

test('the package cannot be published by accident', async () => {
  const manifest = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  assert.equal(manifest.name, '@durable-workflow/sdk');
  // Publishable: release.yml publishes only from a v* tag through npm trusted
  // publishing, and no npm token exists, so a checkout cannot publish.
  assert.notEqual(manifest.private, true);
  assert.equal(manifest.type, 'module');
  assert.equal(manifest.sideEffects, false);
  assert.deepEqual(Object.keys(manifest.dependencies ?? {}), [], 'the SDK has no runtime dependencies');
});

test('SDK sources import no Node.js built-ins and use no top-level await', async () => {
  for (const file of await sourceFiles(join(root, 'src'))) {
    const source = await readFile(file, 'utf8');
    assert.doesNotMatch(source, /from\s+['"]node:/, `${file} imports a Node.js built-in`);
    assert.doesNotMatch(source, /^await\s/m, `${file} has a top-level await`);
  }
});

test('every vendored fixture matches its pinned SHA-256', async () => {
  const manifest = JSON.parse(await readFile(join(root, 'fixtures', 'manifest.json'), 'utf8'));
  assert.ok(manifest.fixtures.length > 0);
  for (const entry of manifest.fixtures) {
    assert.match(entry.commit, /^[0-9a-f]{40}$/);
    const digest = createHash('sha256').update(await readFile(join(root, entry.path))).digest('hex');
    assert.equal(digest, entry.sha256, `${entry.path} differs from ${entry.repository}@${entry.commit}`);
  }
});

test('SDK_VERSION matches the package version', async () => {
  const manifest = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  assert.equal(SDK_VERSION, manifest.version, 'a release sets the same version in package.json and src/version.ts');
});
