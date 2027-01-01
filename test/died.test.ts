// `npm test` names how the process of a test file ended.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';

const directory = mkdtempSync(join(tmpdir(), 'died-'));
after(() => rmSync(directory, { recursive: true, force: true }));

const files: Array<[string, string, string]> = [
  ['a signal', "process.kill(process.pid, 'SIGKILL'); await new Promise((done) => setTimeout(done, 10_000));", 'exit code none, signal SIGKILL'],
  ['an exit', 'process.exit(7);', 'exit code 7, signal none'],
  ['a failed test', "import test from 'node:test'; test('fails', () => { throw new Error('ordinary'); });", ''],
  ['a passed test', "import test from 'node:test'; test('passes', () => {});", ''],
];
for (const [name, source, expected] of files) {
  test(`${name}: ${expected || 'nothing to add'}`, () => {
    const file = join(directory, `${name.replaceAll(' ', '-')}.test.mjs`);
    writeFileSync(file, source);
    const { NODE_TEST_CONTEXT: _, ...env } = process.env;
    const { stdout } = spawnSync(process.execPath, ['--test', `--test-reporter=${new URL('died.ts', import.meta.url)}`, '--test-reporter-destination=stdout', file], { env, encoding: 'utf8' });
    assert.equal(stdout.trim(), expected && `✖ ${file} ended without a result: ${expected}`);
  });
}
