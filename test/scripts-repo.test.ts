// The command-line scripts confine their path arguments to the repository,
// sort file names in a locale-independent order, and count a link that
// leaves the site as broken.

import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { after, test } from 'node:test';

import { brokenLinks } from '../scripts/check-site.ts';
import { compareCodeUnits, confineToRepo, REPO_ROOT } from '../scripts/repo.ts';

test('confineToRepo accepts paths inside the repository and refuses the rest', () => {
  assert.equal(confineToRepo(REPO_ROOT), REPO_ROOT);
  assert.equal(confineToRepo(join(REPO_ROOT, 'site', 'build')), join(REPO_ROOT, 'site', 'build'));
  assert.throws(() => confineToRepo(join(REPO_ROOT, '..')), /outside the repository/);
  assert.throws(() => confineToRepo(`${REPO_ROOT}-sibling`), /outside the repository/);
  assert.throws(() => confineToRepo('/etc'), /outside the repository/);
});

test('compareCodeUnits sorts as the default sort does', () => {
  const names = ['b.js', 'B.js', 'a/b.js', 'a.js', 'é.js', 'z.js'];
  assert.deepEqual([...names].sort(compareCodeUnits), [...names].sort());
});

const site = mkdtempSync(join(REPO_ROOT, 'site', '.links-'));
after(() => rmSync(site, { recursive: true, force: true }));

test('a link that decodes to a path outside the site is broken', () => {
  mkdirSync(join(site, 'docs'));
  writeFileSync(join(site, 'docs', 'index.html'), '');
  const page = join(site, 'index.html');
  const html = '<a href="/docs/"></a><a href="/..%2F..%2Fpackage.json"></a><a href="/missing.html"></a>';
  assert.deepEqual(brokenLinks(html, page, site), ['/..%2F..%2Fpackage.json', '/missing.html']);
});
