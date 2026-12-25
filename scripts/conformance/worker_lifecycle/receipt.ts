// The pure half of the worker lifecycle drivers: the pinned fixtures, the
// projections of Native history into receipt cells, and the receipt itself.
// Nothing here imports the SDK, so the unit tests load it directly.

import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

/** worker-lifecycle-v1.json and failure-envelope-v1.json at durable-workflow/.github@f0f484a603187f6898be946b3694e9ff6a342815. */
export const CORPUS_COMMIT = 'f0f484a603187f6898be946b3694e9ff6a342815';
export const LIFECYCLE_FIXTURE_SHA256 = '22ccc7cb685e8a329e386f491cb2502c4a99806dedb7b64409a83d3c60b85897';
export const FAILURE_FIXTURE_SHA256 = '20d4d01945448d890cac9a6761251fd304ef3fc2e095200396300bf83cb3780b';

/** Native Server 3.78.0, the image index CI runs. */
export const RUNTIME = Object.freeze({
  name: 'durable-workflow/server',
  version: '3.78.0',
  sha256: '95df7d69406e7be12f1dcb9d81ed83ccf9ba9a99fc35be9efc7dec41b695f13f',
});

export const RECEIPT_SCHEMA = 'durable-workflow.worker-lifecycle-receipts/v1';

/** The base matrix, in the order the runner executes it. */
export const BASE_CASES = [
  'sigterm_drain',
  'terminal_report',
  'shutdown_deregistration',
  'shutdown_expiry',
  'fenced_worker_release',
  'stale_report',
  'cancellation_latency',
] as const;

/** The matrix of a worker that negotiates provisional activity delivery. */
export const PROVISIONAL_CASES = [
  'sigterm_drain',
  'terminal_report',
  'shutdown_provisional_delivery',
  'shutdown_provisional_expiry',
  'fenced_worker_release',
  'stale_report',
  'cancellation_latency',
] as const;

/** The cells to run for a negotiation answer. */
export function selectMatrix(negotiation: unknown): readonly string[] {
  return record(negotiation)?.['activity_delivery_release_v1'] === true ? PROVISIONAL_CASES : BASE_CASES;
}

export interface RetryPolicy {
  max_attempts: number;
  non_retryable_error_types: string[];
}

export interface LifecycleFixture {
  exitLimitMs: number;
  terminal: {
    retryPolicy: RetryPolicy;
    /** The application case the shutdown case names: what the activity throws. */
    input: { exception_type: string; message: string; non_retryable: boolean; wrappers: string[] };
    /** What Native must record. */
    expected: { exception_type: string; message: string; non_retryable: boolean };
  };
}

/** Reads a JSON file after checking its SHA-256 against the pinned contract. */
export function readPinned(path: string, sha256: string): unknown {
  const bytes = readFileSync(path);
  if (createHash('sha256').update(bytes).digest('hex') !== sha256) {
    throw new Error(`${path} does not match the pinned contract at ${CORPUS_COMMIT}`);
  }
  return JSON.parse(bytes.toString('utf8')) as unknown;
}

/**
 * Loads the pinned lifecycle fixture and the terminal report's application
 * failure from the sibling failure fixture (`../failures/failure-envelope-v1.json`).
 */
export function loadFixture(lifecyclePath: string | undefined): LifecycleFixture {
  if (lifecyclePath === undefined || lifecyclePath === '') {
    throw new Error('set DW_LIFECYCLE_FIXTURE to the pinned worker-lifecycle-v1.json');
  }
  const lifecycle = record(readPinned(lifecyclePath, LIFECYCLE_FIXTURE_SHA256)) ?? {};
  const failures = record(readPinned(join(dirname(lifecyclePath), '..', 'failures', 'failure-envelope-v1.json'), FAILURE_FIXTURE_SHA256)) ?? {};
  const sigterm = record(lifecycle['sigterm_drain']) ?? {};
  const terminal = record(lifecycle['terminal_report']) ?? {};
  const shutdown = list(failures['shutdown_cases']).map(record).find((row) => row?.['id'] === terminal['shutdown_case']);
  const application = list(failures['application_cases']).map(record).find((row) => row?.['id'] === shutdown?.['application_case']);
  const policy = record(terminal['retry_policy']);
  const input = record(application?.['input']);
  const expected = record(application?.['expected']);
  if (typeof sigterm['exit_limit_ms'] !== 'number' || policy === null || input === null || expected === null) {
    throw new Error('the lifecycle fixture is missing its exit limit or terminal report');
  }
  return {
    exitLimitMs: sigterm['exit_limit_ms'],
    terminal: {
      retryPolicy: { max_attempts: Number(policy['max_attempts']), non_retryable_error_types: list(policy['non_retryable_error_types']).map(String) },
      input: {
        exception_type: String(input['exception_type']),
        message: String(input['message']),
        non_retryable: input['non_retryable'] === true,
        wrappers: list(input['wrappers']).map(String),
      },
      expected: { exception_type: String(expected['exception_type']), message: String(expected['message']), non_retryable: expected['non_retryable'] === true },
    },
  };
}

/** What an activity poll answer's `task` says about the attempt. */
export interface Claim {
  task_id: string;
  activity_attempt_id: string;
  activity_execution_id: string;
  lease_owner: string;
  run_id: string;
  lease_expires_at: string | null;
  attempt_number: number;
  /** Whether the Server only reserved the activity, so its attempt has not started. */
  admission_required: boolean;
}

/** Reads the claim from an activity poll answer, or null when it holds no task. */
export function claimFromPoll(answer: unknown): Claim | null {
  const task = record(record(answer)?.['task']);
  if (task === null) {
    return null;
  }
  return {
    task_id: String(task['task_id'] ?? ''),
    activity_attempt_id: String(task['activity_attempt_id'] ?? ''),
    activity_execution_id: String(task['activity_execution_id'] ?? ''),
    lease_owner: String(task['lease_owner'] ?? ''),
    run_id: String(task['workflow_run_id'] ?? task['run_id'] ?? ''),
    lease_expires_at: typeof task['lease_expires_at'] === 'string' ? task['lease_expires_at'] : null,
    attempt_number: typeof task['attempt_number'] === 'number' ? task['attempt_number'] : 0,
    admission_required: task['admission_required'] === true,
  };
}

export interface Attempt {
  id: string;
  owner: string;
  number: number;
  callbacks: number;
}

export interface Outcome {
  run_id: string;
  activity_id: string;
  attempt_id: string;
  kind: 'completed' | 'failed' | 'cancelled';
  exception_type?: string;
  non_retryable?: boolean;
}

interface ActivityEvent {
  type: string;
  activityId: string;
  attemptId: string;
  number: number;
  reason: string;
  exceptionType: string | null;
  nonRetryable: boolean | null;
  taskId: string;
  owner: string;
  retryPolicy: RetryPolicy | null;
}

function activityEvent(type: string, value: unknown): ActivityEvent {
  const payload = record(value) ?? {};
  const task = record(payload['task']) ?? {};
  const activity = record(payload['activity']) ?? {};
  const policy = record(activity['retry_policy']);
  const exceptionType = typeof payload['exception_type'] === 'string' ? payload['exception_type'] : null;
  return {
    type,
    activityId: String(payload['activity_execution_id'] ?? ''),
    attemptId: String(payload['activity_attempt_id'] ?? ''),
    number: typeof payload['attempt_number'] === 'number' ? payload['attempt_number'] : 0,
    // A retry names its cause as failure_reason, or as the reported type.
    reason: typeof payload['failure_reason'] === 'string' && payload['failure_reason'] !== '' ? payload['failure_reason'] : (exceptionType ?? ''),
    exceptionType,
    nonRetryable: typeof payload['non_retryable'] === 'boolean' ? payload['non_retryable'] : null,
    taskId: String(task['id'] ?? ''),
    owner: String(task['lease_owner'] ?? ''),
    retryPolicy:
      policy === null
        ? null
        : { max_attempts: Number(policy['max_attempts']), non_retryable_error_types: list(policy['non_retryable_error_types']).map(String) },
  };
}

/** The events of a complete history export of `runId`. */
export function exportEvents(document: unknown, runId: string): ActivityEvent[] {
  const bundle = record(document);
  if (bundle === null || bundle['history_complete'] !== true) {
    throw new Error('expected a complete history export');
  }
  const workflow = record(bundle['workflow']);
  if (workflow !== null && workflow['run_id'] !== undefined && workflow['run_id'] !== runId) {
    throw new Error('the export names another run');
  }
  return list(bundle['history_events']).map((event) => {
    const row = record(event) ?? {};
    return activityEvent(String(row['type'] ?? row['event_type'] ?? ''), row['payload']);
  });
}

/**
 * The SIGTERM drain or terminal report cell's history: one start by the
 * original owner at attempt one, and its single completion (or failure).
 * No retry, cancellation or other outcome.
 */
export function drainHistory(
  document: unknown,
  runId: string,
  owner: string,
  expected: 'ActivityCompleted' | 'ActivityFailed',
): { activity_id: string; original_attempt: Attempt; terminal_outcomes: Outcome[]; retry_policy: RetryPolicy | null } {
  let activityId = '';
  let original: Attempt = { id: '', owner: '', number: 0, callbacks: 0 };
  let policy: RetryPolicy | null = null;
  let starts = 0;
  const outcomes: Outcome[] = [];
  for (const event of exportEvents(document, runId)) {
    if (event.type === 'ActivityStarted') {
      starts++;
      activityId = event.activityId;
      original = { id: event.attemptId, owner: event.owner, number: event.number, callbacks: 0 };
    } else if (event.type === expected) {
      const outcome: Outcome = { run_id: runId, activity_id: event.activityId, attempt_id: event.attemptId, kind: expected === 'ActivityFailed' ? 'failed' : 'completed' };
      if (expected === 'ActivityFailed') {
        policy = event.retryPolicy;
        if (event.exceptionType !== null) {
          outcome.exception_type = event.exceptionType;
        }
        if (event.nonRetryable !== null) {
          outcome.non_retryable = event.nonRetryable;
        }
      }
      outcomes.push(outcome);
    } else if (['ActivityCompleted', 'ActivityFailed', 'ActivityCancelled', 'ActivityTimedOut', 'ActivityRetryScheduled'].includes(event.type)) {
      throw new Error(`unexpected ${event.type} while draining`);
    }
  }
  const [only] = outcomes;
  if (starts !== 1 || activityId === '' || original.id === '' || original.owner !== owner || original.number !== 1 || outcomes.length !== 1 || only?.activity_id !== activityId || only.attempt_id !== original.id) {
    throw new Error(`history did not record one original-attempt ${expected === 'ActivityFailed' ? 'failure' : 'completion'}`);
  }
  return { activity_id: activityId, original_attempt: original, terminal_outcomes: outcomes, retry_policy: policy };
}

/** Whether a `/history` page records the selected attempt's retry; throws when the first retry differs. */
export function retryRecorded(page: unknown, claim: Claim, reason: string): boolean {
  const body = record(page) ?? {};
  if (typeof body['next_page_token'] === 'string' && body['next_page_token'] !== '') {
    throw new Error('the recovery run exceeded its history page');
  }
  for (const value of list(body['events'])) {
    const row = record(value) ?? {};
    if (row['event_type'] !== 'ActivityRetryScheduled') {
      continue;
    }
    const event = activityEvent('ActivityRetryScheduled', row['payload']);
    if (event.activityId !== claim.activity_execution_id || event.attemptId !== claim.activity_attempt_id || event.reason !== reason) {
      throw new Error(`the first retry differs from the selected attempt or reason (${event.reason})`);
    }
    return true;
  }
  return false;
}

export interface RecoveryCell {
  run_id: string;
  activity_id: string;
  original_attempt: Attempt;
  replacement_attempt: Attempt;
  retry: { attempt_id: string; activity_id: string; reason: string; recorded?: boolean };
  terminal_outcomes: Outcome[];
}

/**
 * A recovery cell's history: the original start on the held claim, one
 * retry with the expected reason, the replacement's start at attempt two
 * by its own owner, and one completion on the replacement's attempt.
 */
export function recoveryHistory(document: unknown, runId: string, claim: Claim, replacementOwner: string, expectedReason: string): RecoveryCell {
  const cell: RecoveryCell = {
    run_id: runId,
    activity_id: claim.activity_execution_id,
    original_attempt: { id: '', owner: '', number: 0, callbacks: 0 },
    replacement_attempt: { id: '', owner: '', number: 0, callbacks: 0 },
    retry: { attempt_id: '', activity_id: '', reason: '' },
    terminal_outcomes: [],
  };
  let starts = 0;
  let retries = 0;
  for (const event of exportEvents(document, runId)) {
    if (event.activityId !== '' && event.activityId !== claim.activity_execution_id) {
      throw new Error(`recovery changed activity identity at ${event.type}`);
    }
    switch (event.type) {
      case 'ActivityStarted':
        starts++;
        if (starts === 1) {
          if (event.taskId !== claim.task_id) {
            throw new Error('the original claim differs from the recorded task');
          }
          cell.original_attempt = { id: event.attemptId, owner: event.owner, number: event.number, callbacks: 0 };
        } else {
          cell.replacement_attempt = { id: event.attemptId, owner: event.owner, number: event.number, callbacks: 1 };
        }
        break;
      case 'ActivityRetryScheduled':
        retries++;
        if (starts !== 1) {
          throw new Error('the retry did not precede the replacement');
        }
        cell.retry = { attempt_id: event.attemptId, activity_id: event.activityId, reason: event.reason };
        break;
      case 'ActivityCompleted':
        cell.terminal_outcomes.push({ run_id: runId, activity_id: event.activityId, attempt_id: event.attemptId, kind: 'completed' });
        break;
      case 'ActivityFailed':
      case 'ActivityCancelled':
      case 'ActivityTimedOut':
        throw new Error(`unexpected terminal activity event ${event.type}`);
      default:
        break;
    }
  }
  const { original_attempt: original, replacement_attempt: replacement, retry, terminal_outcomes: outcomes } = cell;
  if (
    starts !== 2 || retries !== 1 || original.id !== claim.activity_attempt_id || original.number !== 1 || original.owner !== claim.lease_owner ||
    replacement.id === '' || replacement.id === claim.activity_attempt_id || replacement.number !== 2 || replacement.owner !== replacementOwner ||
    retry.attempt_id !== claim.activity_attempt_id || retry.activity_id !== claim.activity_execution_id || retry.reason !== expectedReason ||
    outcomes.length !== 1 || outcomes[0]?.attempt_id !== replacement.id || outcomes[0].activity_id !== claim.activity_execution_id
  ) {
    throw new Error(`wrong recovery record for ${expectedReason} (starts=${starts}, retries=${retries}, reason=${JSON.stringify(retry.reason)})`);
  }
  return cell;
}

export interface ProvisionalCell {
  run_id: string;
  activity_id: string;
  original_attempt: Attempt;
  replacement_attempt: Attempt;
  terminal_outcomes: Outcome[];
  max_attempts: number;
  activity_starts: number;
  scheduled_retries: number;
}

/**
 * The history of an activity whose first worker only held a reservation: the
 * replacement's start at attempt one, its completion, and nothing about the
 * reservation.
 */
export function provisionalHistory(document: unknown, runId: string, claim: Claim, replacementOwner: string): ProvisionalCell {
  const events = exportEvents(document, runId);
  const starts = events.filter((event) => event.type === 'ActivityStarted');
  const outcomes = events.filter((event) => ['ActivityCompleted', 'ActivityFailed', 'ActivityCancelled', 'ActivityTimedOut'].includes(event.type));
  const retries = events.filter((event) => event.type === 'ActivityRetryScheduled').length;
  const maxAttempts = events.find((event) => event.type === 'ActivityScheduled')?.retryPolicy?.max_attempts;
  const [start] = starts;
  const [outcome] = outcomes;
  if (
    !claim.admission_required || starts.length !== 1 || retries !== 0 || start?.activityId !== claim.activity_execution_id || start.attemptId === claim.activity_attempt_id ||
    start.number !== 1 || start.owner !== replacementOwner || outcomes.length !== 1 || outcome?.type !== 'ActivityCompleted' || outcome.attemptId !== start.attemptId || maxAttempts === undefined
  ) {
    throw new Error(`wrong record of a reserved activity (starts=${starts.length}, attempt=${start?.number}, retries=${retries}, outcomes=${outcomes.map(({ type }) => type).join()})`);
  }
  return {
    run_id: runId,
    activity_id: claim.activity_execution_id,
    original_attempt: { id: claim.activity_attempt_id, owner: claim.lease_owner, number: claim.attempt_number, callbacks: 0 },
    replacement_attempt: { id: start.attemptId, owner: start.owner, number: start.number, callbacks: 1 },
    terminal_outcomes: [{ run_id: runId, activity_id: start.activityId, attempt_id: start.attemptId, kind: 'completed' }],
    max_attempts: maxAttempts,
    activity_starts: starts.length,
    scheduled_retries: retries,
  };
}

/** The cancellation latency cell's history: one start at attempt one by `owner` and its one cancellation. */
export function cancellationHistory(document: unknown, runId: string, owner: string): { activity_id: string; original_attempt: Attempt; terminal_outcomes: Outcome[] } {
  let activityId = '';
  let original: Attempt = { id: '', owner: '', number: 0, callbacks: 0 };
  let starts = 0;
  const outcomes: Outcome[] = [];
  for (const event of exportEvents(document, runId)) {
    if (event.type === 'ActivityStarted') {
      starts++;
      activityId = event.activityId;
      original = { id: event.attemptId, owner: event.owner, number: event.number, callbacks: 0 };
    } else if (event.type === 'ActivityCancelled') {
      outcomes.push({ run_id: runId, activity_id: event.activityId, attempt_id: event.attemptId, kind: 'cancelled' });
    } else if (['ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'ActivityRetryScheduled'].includes(event.type)) {
      throw new Error(`unexpected ${event.type} during cancellation`);
    }
  }
  if (starts !== 1 || original.number !== 1 || original.owner !== owner || outcomes.length !== 1 || outcomes[0]?.attempt_id !== original.id || outcomes[0].activity_id !== activityId) {
    throw new Error('history did not record one cancellation of the original attempt');
  }
  return { activity_id: activityId, original_attempt: original, terminal_outcomes: outcomes };
}

/** The install.sh identity of the SDK under test. */
export interface SdkIdentity {
  version: string;
  source_revision: string;
  tarball_sha256: string;
  installed_sha256: string;
  /** `npm` when install.sh fetched the published registry tarball. */
  registry?: 'npm';
  /** The registry tarball's SHA-512 integrity, for a registry install. */
  integrity?: string;
}

/** Assembles the shared receipt from the install identity and the cells, refusing a mismatched matrix. */
export function assembleReceipt(identity: SdkIdentity, cases: Record<string, unknown>, matrix: readonly string[]): Record<string, unknown> {
  if (!/^[0-9a-f]{40}$/.test(identity.source_revision) || !/^[0-9a-f]{64}$/.test(identity.tarball_sha256) || !/^[0-9a-f]{64}$/.test(identity.installed_sha256)) {
    throw new Error('the SDK identity needs a 40-character commit and SHA-256 digests');
  }
  if (identity.registry !== undefined && (identity.registry !== 'npm' || !/^\d+\.\d+\.\d+$/.test(identity.version) || !/^sha512-[A-Za-z0-9+/]{86}==$/.test(identity.integrity ?? ''))) {
    throw new Error('a registry install needs an npm release version and its SHA-512 integrity');
  }
  const byCodeUnit = (a: string, b: string): number => (a < b ? -1 : Number(a > b));
  const names = Object.keys(cases).sort(byCodeUnit);
  if (JSON.stringify(names) !== JSON.stringify([...matrix].sort(byCodeUnit))) {
    throw new Error(`the receipt needs exactly the cells ${matrix.join(', ')}`);
  }
  const ordered: Record<string, unknown> = {};
  for (const name of matrix) {
    ordered[name] = cases[name];
  }
  return {
    schema: RECEIPT_SCHEMA,
    // A published release is named by its npm version; a packed checkout by
    // the commit it was built from.
    sdk: {
      name: '@durable-workflow/sdk',
      version: identity.registry === 'npm' ? identity.version : `source-${identity.source_revision}`,
      sha256: identity.tarball_sha256,
    },
    sdk_build: identity,
    runtime: { ...RUNTIME },
    cases: ordered,
  };
}

export function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? (value as Record<string, unknown>) : null;
}

function list(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}
