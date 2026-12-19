// Phase 1 criterion: losing race members and cancelled durable promises never
// trigger a fatal unhandledRejection under Node 22+.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { test } from 'node:test';

import { runRejectionCases, targetedCaseNames } from './rejection-cases.ts';

const fixture = join(import.meta.dirname, 'fixtures', 'rejection-stress.ts');

test('in process: no unhandledRejection, rejectionHandled or rejection warning', async (t) => {
  const seen: string[] = [];
  const onUnhandled = (reason: unknown) => {
    seen.push(`unhandledRejection: ${reason instanceof Error ? reason.stack : String(reason)}`);
  };
  const onHandled = () => {
    seen.push('rejectionHandled');
  };
  const onWarning = (warning: Error) => {
    if (warning.name === 'PromiseRejectionHandledWarning' || /rejection/i.test(warning.message)) {
      seen.push(`warning: ${warning.name} ${warning.message}`);
    }
  };
  process.on('unhandledRejection', onUnhandled);
  process.on('rejectionHandled', onHandled);
  process.on('warning', onWarning);
  try {
    const summary = await runRejectionCases(50);
    for (let turn = 0; turn < 5; turn++) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    t.diagnostic(`targeted_cases=${summary.cases} corpus_replays=${summary.replays} events=${seen.length}`);
  } finally {
    process.off('unhandledRejection', onUnhandled);
    process.off('rejectionHandled', onHandled);
    process.off('warning', onWarning);
  }
  assert.deepEqual(seen, []);
  assert.ok(targetedCaseNames.length >= 7);
});

for (const mode of [[], ['--unhandled-rejections=throw'], ['--unhandled-rejections=strict']]) {
  test(`child process ${mode.length === 0 ? 'with the default mode' : mode[0]} exits cleanly`, (t) => {
    const child = spawnSync(process.execPath, [...mode, fixture, '100'], { encoding: 'utf8', timeout: 120_000 });
    assert.equal(child.signal, null);
    assert.equal(child.status, 0, child.stderr);
    assert.doesNotMatch(child.stderr, /unhandled|rejection/i);
    const summary = JSON.parse(child.stdout.trim().split('\n').at(-1) ?? '{}');
    assert.ok(summary.replays > 0);
    t.diagnostic(`node=${summary.node} replays=${summary.replays} cases=${summary.cases}`);
  });
}
