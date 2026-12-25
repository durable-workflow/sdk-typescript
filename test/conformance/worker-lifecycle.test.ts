// The pure half of the worker lifecycle drivers
// (scripts/conformance/worker_lifecycle/receipt.ts): the pinned fixtures,
// the history projections each cell's receipt comes from, and the receipt.
// The drivers themselves run against a Native Server in the
// worker-lifecycle workflow.

import assert from 'node:assert/strict';
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  assembleReceipt,
  BASE_CASES,
  cancellationHistory,
  type Claim,
  claimFromPoll,
  drainHistory,
  loadFixture,
  provisionalHistory,
  PROVISIONAL_CASES,
  RECEIPT_SCHEMA,
  recoveryHistory,
  retryRecorded,
  RUNTIME,
  selectMatrix,
} from '../../scripts/conformance/worker_lifecycle/receipt.ts';

const root = join(dirname(fileURLToPath(import.meta.url)), '..', '..');
const LIFECYCLE = join(root, 'fixtures', 'lifecycle', 'worker-lifecycle-v1.json');

const RUN = '01JRUN0000000000000000000';
const ACTIVITY = 'activity-1';

function event(type: string, payload: Record<string, unknown> = {}): Record<string, unknown> {
  return { type, payload: { activity_execution_id: ACTIVITY, ...payload } };
}

function started(attempt: string, number: number, owner: string, task = 'task-1'): Record<string, unknown> {
  return event('ActivityStarted', { activity_attempt_id: attempt, attempt_number: number, task: { id: task, lease_owner: owner } });
}

function exported(events: Record<string, unknown>[]): Record<string, unknown> {
  return { history_complete: true, workflow: { run_id: RUN }, history_events: [{ type: 'WorkflowStarted', payload: {} }, ...events] };
}

const claim: Claim = {
  task_id: 'task-1',
  activity_attempt_id: 'attempt-1',
  activity_execution_id: ACTIVITY,
  lease_owner: 'queue-original',
  run_id: RUN,
  lease_expires_at: '2026-12-19T00:00:04Z',
  attempt_number: 1,
  admission_required: false,
};

function recovered(reason: string): Record<string, unknown> {
  return exported([
    started('attempt-1', 1, 'queue-original'),
    event('ActivityRetryScheduled', { activity_attempt_id: 'attempt-1', failure_reason: reason }),
    started('attempt-2', 2, 'queue-replacement', 'task-2'),
    event('ActivityCompleted', { activity_attempt_id: 'attempt-2' }),
  ]);
}

test('the pinned lifecycle fixture gives the exit limit and the terminal report case', () => {
  const fixture = loadFixture(LIFECYCLE);
  assert.equal(fixture.exitLimitMs, 30_000);
  assert.deepEqual(fixture.terminal.retryPolicy, { max_attempts: 2, non_retryable_error_types: [] });
  assert.deepEqual(fixture.terminal.input, {
    exception_type: 'ledger.period_closed',
    message: 'The ledger period is closed',
    non_retryable: true,
    wrappers: ['Failed to commit posting', 'Failed to post invoice'],
  });
  assert.deepEqual(fixture.terminal.expected, { exception_type: 'ledger.period_closed', message: 'The ledger period is closed', non_retryable: true });
  assert.throws(() => loadFixture(undefined), /DW_LIFECYCLE_FIXTURE/);
});

test('a lifecycle fixture that differs from the pin is refused', () => {
  const corpus = mkdtempSync(join(tmpdir(), 'lifecycle-corpus-'));
  try {
    mkdirSync(join(corpus, 'lifecycle'));
    mkdirSync(join(corpus, 'failures'));
    copyFileSync(join(root, 'fixtures', 'failures', 'failure-envelope-v1.json'), join(corpus, 'failures', 'failure-envelope-v1.json'));
    writeFileSync(join(corpus, 'lifecycle', 'worker-lifecycle-v1.json'), '{"sigterm_drain":{"exit_limit_ms":99999}}');
    assert.throws(() => loadFixture(join(corpus, 'lifecycle', 'worker-lifecycle-v1.json')), /pinned contract/);
  } finally {
    rmSync(corpus, { recursive: true, force: true });
  }
});

test('the negotiation answer selects the matrix', () => {
  assert.equal(selectMatrix({ activity_delivery_release_v1: false }), BASE_CASES);
  assert.equal(selectMatrix({}), BASE_CASES);
  assert.equal(selectMatrix(null), BASE_CASES);
  assert.equal(selectMatrix({ activity_delivery_release_v1: true }), PROVISIONAL_CASES);
  assert.equal(new Set([...BASE_CASES, ...PROVISIONAL_CASES]).size, 9);
});

test('a poll answer gives the claim, and an empty poll none', () => {
  assert.equal(claimFromPoll({ task: null }), null);
  assert.equal(claimFromPoll({ poll_status: 'empty' }), null);
  assert.deepEqual(
    claimFromPoll({
      task: {
        task_id: 'task-1',
        activity_attempt_id: 'attempt-1',
        activity_execution_id: ACTIVITY,
        lease_owner: 'queue-original',
        workflow_run_id: RUN,
        lease_expires_at: '2026-12-19T00:00:04Z',
        attempt_number: 1,
      },
    }),
    claim,
  );
  assert.equal(claimFromPoll({ task: { admission_required: true } })?.admission_required, true);
  assert.equal(claimFromPoll({ task: { run_id: 'other' } })?.run_id, 'other');
});

test('the drain history is one original start and its completion', () => {
  const document = exported([started('attempt-1', 1, 'queue-activity'), event('ActivityCompleted', { activity_attempt_id: 'attempt-1' })]);
  assert.deepEqual(drainHistory(document, RUN, 'queue-activity', 'ActivityCompleted'), {
    activity_id: ACTIVITY,
    original_attempt: { id: 'attempt-1', owner: 'queue-activity', number: 1, callbacks: 0 },
    terminal_outcomes: [{ run_id: RUN, activity_id: ACTIVITY, attempt_id: 'attempt-1', kind: 'completed' }],
    retry_policy: null,
  });
  assert.throws(() => drainHistory(document, RUN, 'someone-else', 'ActivityCompleted'), /one original-attempt completion/);
  assert.throws(() => drainHistory({ ...document, history_complete: false }, RUN, 'queue-activity', 'ActivityCompleted'), /complete history/);
  assert.throws(() => drainHistory(document, 'another-run', 'queue-activity', 'ActivityCompleted'), /another run/);
  const retried = exported([
    started('attempt-1', 1, 'queue-activity'),
    event('ActivityRetryScheduled', { activity_attempt_id: 'attempt-1' }),
    event('ActivityCompleted', { activity_attempt_id: 'attempt-1' }),
  ]);
  assert.throws(() => drainHistory(retried, RUN, 'queue-activity', 'ActivityCompleted'), /unexpected ActivityRetryScheduled/);
});

test('the terminal report history keeps the recorded failure and retry policy', () => {
  const document = exported([
    started('attempt-1', 1, 'queue-activity'),
    event('ActivityFailed', {
      activity_attempt_id: 'attempt-1',
      exception_type: 'ledger.period_closed',
      non_retryable: true,
      activity: { retry_policy: { max_attempts: 2, non_retryable_error_types: [] } },
    }),
  ]);
  const history = drainHistory(document, RUN, 'queue-activity', 'ActivityFailed');
  assert.deepEqual(history.terminal_outcomes, [
    { run_id: RUN, activity_id: ACTIVITY, attempt_id: 'attempt-1', kind: 'failed', exception_type: 'ledger.period_closed', non_retryable: true },
  ]);
  assert.deepEqual(history.retry_policy, { max_attempts: 2, non_retryable_error_types: [] });
  assert.throws(() => drainHistory(document, RUN, 'queue-activity', 'ActivityCompleted'), /unexpected ActivityFailed/);
});

test('a retry is recognised only for the selected attempt and reason', () => {
  const page = (payload: Record<string, unknown>) => ({ events: [{ event_type: 'ActivityRetryScheduled', payload: { activity_execution_id: ACTIVITY, ...payload } }] });
  assert.equal(retryRecorded({ events: [] }, claim, 'lease_expired'), false);
  assert.equal(retryRecorded(page({ activity_attempt_id: 'attempt-1', failure_reason: 'lease_expired' }), claim, 'lease_expired'), true);
  // Without failure_reason the reported type names the cause, as for worker_lost.
  assert.equal(retryRecorded(page({ activity_attempt_id: 'attempt-1', exception_type: 'worker_lost' }), claim, 'worker_lost'), true);
  assert.throws(() => retryRecorded(page({ activity_attempt_id: 'attempt-1', failure_reason: 'lease_expired' }), claim, 'worker_deregistered'), /differs/);
  assert.throws(() => retryRecorded({ events: [], next_page_token: 'more' }, claim, 'lease_expired'), /history page/);
});

test('the recovery history is the original, one retry and the replacement completion at attempt two', () => {
  const cell = recoveryHistory(recovered('worker_deregistered'), RUN, claim, 'queue-replacement', 'worker_deregistered');
  assert.deepEqual(cell, {
    run_id: RUN,
    activity_id: ACTIVITY,
    original_attempt: { id: 'attempt-1', owner: 'queue-original', number: 1, callbacks: 0 },
    replacement_attempt: { id: 'attempt-2', owner: 'queue-replacement', number: 2, callbacks: 1 },
    retry: { attempt_id: 'attempt-1', activity_id: ACTIVITY, reason: 'worker_deregistered' },
    terminal_outcomes: [{ run_id: RUN, activity_id: ACTIVITY, attempt_id: 'attempt-2', kind: 'completed' }],
  });
  assert.throws(() => recoveryHistory(recovered('lease_expired'), RUN, claim, 'queue-replacement', 'worker_deregistered'), /wrong recovery record/);
  assert.throws(() => recoveryHistory(recovered('lease_expired'), RUN, claim, 'queue-original', 'lease_expired'), /wrong recovery record/);
  assert.throws(() => recoveryHistory(recovered('lease_expired'), RUN, { ...claim, task_id: 'task-9' }, 'queue-replacement', 'lease_expired'), /recorded task/);
  const failed = exported([started('attempt-1', 1, 'queue-original'), event('ActivityFailed', { activity_attempt_id: 'attempt-1' })]);
  assert.throws(() => recoveryHistory(failed, RUN, claim, 'queue-replacement', 'lease_expired'), /unexpected terminal activity event/);
});

test('a reserved activity leaves no trace, and the replacement runs it at attempt one', () => {
  const reserved = { ...claim, admission_required: true };
  const scheduled = event('ActivityScheduled', { activity: { retry_policy: { max_attempts: 1, non_retryable_error_types: [] } } });
  const completed = event('ActivityCompleted', { activity_attempt_id: 'attempt-2' });
  const document = exported([scheduled, started('attempt-2', 1, 'queue-replacement'), completed]);
  assert.deepEqual(provisionalHistory(document, RUN, reserved, 'queue-replacement'), {
    run_id: RUN,
    activity_id: ACTIVITY,
    original_attempt: { id: 'attempt-1', owner: 'queue-original', number: 1, callbacks: 0 },
    replacement_attempt: { id: 'attempt-2', owner: 'queue-replacement', number: 1, callbacks: 1 },
    terminal_outcomes: [{ run_id: RUN, activity_id: ACTIVITY, attempt_id: 'attempt-2', kind: 'completed' }],
    max_attempts: 1,
    activity_starts: 1,
    scheduled_retries: 0,
  });
  assert.throws(() => provisionalHistory(document, RUN, claim, 'queue-replacement'), /wrong record/);
  assert.throws(() => provisionalHistory(document, RUN, reserved, 'queue-original'), /wrong record/);
  const confirmed = exported([scheduled, started('attempt-1', 1, 'queue-original'), event('ActivityCompleted', { activity_attempt_id: 'attempt-1' })]);
  assert.throws(() => provisionalHistory(confirmed, RUN, reserved, 'queue-original'), /wrong record/);
  const retried = exported([scheduled, started('attempt-2', 1, 'queue-replacement'), event('ActivityRetryScheduled', {}), completed]);
  assert.throws(() => provisionalHistory(retried, RUN, reserved, 'queue-replacement'), /retries=1/);
});

test('the cancellation history is one start and its cancellation', () => {
  const document = exported([started('attempt-1', 1, 'queue-activity'), event('ActivityCancelled', { activity_attempt_id: 'attempt-1' })]);
  assert.deepEqual(cancellationHistory(document, RUN, 'queue-activity').terminal_outcomes, [
    { run_id: RUN, activity_id: ACTIVITY, attempt_id: 'attempt-1', kind: 'cancelled' },
  ]);
  const completed = exported([started('attempt-1', 1, 'queue-activity'), event('ActivityCompleted', { activity_attempt_id: 'attempt-1' })]);
  assert.throws(() => cancellationHistory(completed, RUN, 'queue-activity'), /unexpected ActivityCompleted/);
});

test('the receipt carries the tarball identity, the pinned runtime and exactly the matrix', () => {
  const identity = { version: '0.0.0', source_revision: 'a'.repeat(40), tarball_sha256: 'b'.repeat(64), installed_sha256: 'c'.repeat(64) };
  const cases = Object.fromEntries(BASE_CASES.map((name, index) => [name, { run_id: `run-${index}` }]));
  const receipt = assembleReceipt(identity, cases, BASE_CASES);
  assert.equal(receipt['schema'], RECEIPT_SCHEMA);
  assert.deepEqual(receipt['sdk'], { name: '@durable-workflow/sdk', version: `source-${'a'.repeat(40)}`, sha256: 'b'.repeat(64) });
  assert.deepEqual(receipt['runtime'], RUNTIME);
  assert.deepEqual(Object.keys(receipt['cases'] as object), [...BASE_CASES]);
  assert.throws(() => assembleReceipt(identity, cases, PROVISIONAL_CASES), /exactly the cells/);
  assert.throws(() => assembleReceipt({ ...identity, source_revision: 'main' }, cases, BASE_CASES), /40-character commit/);
});

test('a registry install names the receipt by its npm version', () => {
  const integrity = `sha512-${'A'.repeat(86)}==`;
  const identity = { version: '0.1.1', source_revision: 'a'.repeat(40), tarball_sha256: 'b'.repeat(64), installed_sha256: 'c'.repeat(64), registry: 'npm' as const, integrity };
  const cases = Object.fromEntries(BASE_CASES.map((name, index) => [name, { run_id: `run-${index}` }]));
  const receipt = assembleReceipt(identity, cases, BASE_CASES);
  assert.deepEqual(receipt['sdk'], { name: '@durable-workflow/sdk', version: '0.1.1', sha256: 'b'.repeat(64) });
  assert.deepEqual(receipt['sdk_build'], identity);
  assert.throws(() => assembleReceipt({ ...identity, version: '0.1.1-rc.1' }, cases, BASE_CASES), /npm release version/);
  assert.throws(() => assembleReceipt({ ...identity, integrity: 'sha1-abc' }, cases, BASE_CASES), /SHA-512 integrity/);
});
