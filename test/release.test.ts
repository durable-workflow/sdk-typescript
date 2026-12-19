import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { promisify } from 'node:util';

import { checkRelease, ReleaseRefused } from '../scripts/check-release.ts';

const root = join(import.meta.dirname, '..');
const released = { name: '@durable-workflow/sdk', version: '1.2.3', private: false };

function refusal(tag: string, manifest: Record<string, unknown>): readonly string[] {
  try {
    checkRelease(tag, manifest);
  } catch (error) {
    assert.ok(error instanceof ReleaseRefused);
    return error.problems;
  }
  assert.fail(`${tag} was not refused`);
}

test('a v tag that matches a public manifest is releasable', () => {
  assert.deepEqual(checkRelease('refs/tags/v1.2.3', released), { version: '1.2.3', distTag: 'latest' });
  assert.deepEqual(checkRelease('v1.2.3', released), { version: '1.2.3', distTag: 'latest' });
  const { private: _private, ...withoutPrivate } = released;
  assert.equal(checkRelease('v1.2.3', withoutPrivate).version, '1.2.3');
});

test('a prerelease publishes under the next dist-tag', () => {
  assert.deepEqual(checkRelease('refs/tags/v2.0.0-rc.1', { ...released, version: '2.0.0-rc.1' }), {
    version: '2.0.0-rc.1',
    distTag: 'next',
  });
});

test('the release refuses a private package', () => {
  assert.match(refusal('v1.2.3', { ...released, private: true }).join('\n'), /"private": true/);
});

test('the release refuses a tag that differs from the package version', () => {
  assert.match(refusal('v1.2.4', released).join('\n'), /does not match tag/);
  assert.match(refusal('refs/tags/1.2.3', released).join('\n'), /does not start with v/);
  assert.match(refusal('refs/heads/v1.2.3', released).join('\n'), /not a tag ref/);
  assert.match(refusal('v1.2', { ...released, version: '1.2' }).join('\n'), /exact SemVer/);
});

test('the release refuses the placeholder version and another package name', () => {
  assert.match(refusal('v0.0.0', { ...released, version: '0.0.0' }).join('\n'), /placeholder/);
  assert.match(refusal('v1.2.3', { ...released, name: 'durable-workflow' }).join('\n'), /package name/);
});

test('the checked-in manifest is releasable only for its own tag', async () => {
  const manifest = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  assert.equal(checkRelease(`v${manifest.version}`, manifest).version, manifest.version);
  assert.match(refusal('v999.0.0', manifest).join('\n'), /does not match tag/);
});

test('the command prints the identity or exits 1 with every problem', async () => {
  const run = promisify(execFile);
  const script = join(root, 'scripts', 'check-release.ts');
  const manifest = join(root, 'package.json');
  const { version } = JSON.parse(await readFile(manifest, 'utf8')) as { version: string };
  const accepted = await run(process.execPath, [script, `refs/tags/v${version}`, manifest]);
  assert.match(accepted.stdout, new RegExp(`^version=${version.replaceAll('.', '\\.')}$`, 'm'));
  await assert.rejects(run(process.execPath, [script, 'refs/tags/v0.0.0', manifest]), (error: unknown) => {
    const failure = error as { code?: number; stderr?: string };
    assert.equal(failure.code, 1);
    assert.match(failure.stderr ?? '', /release refused/);
    assert.match(failure.stderr ?? '', /does not match tag/);
    return true;
  });
});
