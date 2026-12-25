// Replay criterion: a workflow left suspended on an unresolved await at task
// completion keeps no workflow closures alive in SDK registries or AbortSignal
// listeners. The fixture runs in a child process with --expose-gc, so the
// verdict does not depend on how this test runner was started.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { test } from 'node:test';

const fixture = join(import.meta.dirname, 'fixtures', 'gc-leak.ts');
const RUNS = 100;

interface Report {
  node: string;
  runs_per_case: number;
  payload_bytes: number;
  retained_runs: number;
  cached_before_clear: number;
  worker_signal_abort_listeners: number;
  array_buffers_baseline: number;
  array_buffers_after: number;
  report: Record<string, { registered: number; finalized: number }>;
}

test('suspended workflows are collected once a task completes', (t) => {
  const child = spawnSync(process.execPath, ['--expose-gc', fixture, String(RUNS)], {
    encoding: 'utf8',
    timeout: 120_000,
  });
  assert.equal(child.status, 0, child.stderr);
  const result = JSON.parse(child.stdout.trim().split('\n').at(-1) ?? '{}') as Report;

  const control = 'activity/disposed';
  let labels = 0;
  for (const [label, { registered, finalized }] of Object.entries(result.report)) {
    labels++;
    assert.equal(registered, RUNS, label);
    if (label.startsWith(`${control}#`)) {
      // The negative control keeps exactly one run, so the check can see a leak.
      assert.equal(finalized, RUNS - 1, `${label}: the retained run must stay alive`);
    } else {
      assert.equal(finalized, RUNS, `${label}: ${RUNS - finalized} of ${RUNS} are still reachable`);
    }
  }
  // 10 suspension shapes x 5 lifecycles x 4 tracked objects.
  assert.equal(labels, 200);
  assert.equal(result.retained_runs, 1);
  assert.equal(result.cached_before_clear, 4, 'the sticky cache holds at most its capacity');
  assert.equal(result.worker_signal_abort_listeners, 0, 'no listener stays on the long-lived worker signal');
  const retainedBytes = result.array_buffers_after - result.array_buffers_baseline;
  assert.ok(
    retainedBytes < 2 * result.payload_bytes,
    `${retainedBytes} ArrayBuffer bytes outlive the runs; only the control's ${result.payload_bytes} may`,
  );
  t.diagnostic(
    `node=${result.node} suspended_runs=${50 * RUNS} tracked_objects=${labels * RUNS} retained_array_buffer_bytes=${retainedBytes} worker_signal_listeners=${result.worker_signal_abort_listeners}`,
  );
});
