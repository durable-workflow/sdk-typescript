// What the receipts of a release have to hold. A check that never ran leaves
// a receipt that is missing or incomplete, and must not look like one that
// passed: the release gate (check-release.ts, release-candidate.ts) and the
// unit tests refuse such a receipt.

import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

/**
 * The payload decode-recovery cases, which `decode_recovery/run.sh` runs, and
 * how each ends. JavaScript can't express the wrong type of three of the
 * shared cases; the `unsafe_long` cases take their place.
 */
export const DECODE_CASES: Readonly<Record<string, 'pass' | 'not_supported'>> = {
  activity_result: 'not_supported',
  signal_input: 'not_supported',
  update_input: 'pass',
  child_result: 'not_supported',
  external_payload: 'pass',
  activity_result_unsafe_long: 'pass',
  signal_input_unsafe_long: 'pass',
  child_result_unsafe_long: 'pass',
};
/** The workflows that `release_replay/run.sh` records and replays. */
export const REPLAY_CASES = ['single-activity', 'signal-wait', 'condition-timeout', 'update-wait', 'version-marker', 'saga-compensation'] as const;
/** The cases of `worker_lifecycle/run-lifecycle.sh`. */
export const LIFECYCLE_CASES = [
  'sigterm_drain', 'terminal_report', 'shutdown_deregistration', 'shutdown_expiry',
  'fenced_worker_release', 'stale_report', 'cancellation_latency',
] as const;
/** The same for a worker that confirms its activities: from Server 3.79.0 on, two cases stand for two others. */
const CONFIRMING: Record<string, string> = { shutdown_deregistration: 'shutdown_provisional_delivery', shutdown_expiry: 'shutdown_provisional_expiry' };

type Json = Record<string, unknown>;

function record(value: unknown): Json {
  return typeof value === 'object' && value !== null && !Array.isArray(value) ? (value as Json) : {};
}

function readJson(path: string): Json | undefined {
  try {
    return record(JSON.parse(readFileSync(path, 'utf8')));
  } catch {
    return undefined;
  }
}

/** The status of every decode-recovery case in the output of `decode_recovery/run.sh`: `missing` for one without a report. */
export function decodeRecoveryStatuses(directory: string): Record<string, string> {
  return Object.fromEntries(Object.keys(DECODE_CASES).map((name) => {
    const report = readJson(join(directory, `${name}.json`));
    return [name, report?.['case'] === name && typeof report['status'] === 'string' ? report['status'] : 'missing'];
  }));
}

/** The decode-recovery cases that `statuses` lacks or that did not end as they should. */
export function decodeRecoveryProblems(statuses: unknown): string[] {
  const recorded = record(statuses);
  return Object.keys(DECODE_CASES).filter((name) => recorded[name] !== DECODE_CASES[name])
    .map((name) => `payload decode recovery: ${name} ${recorded[name] === undefined || recorded[name] === 'missing' ? 'did not run' : `is ${String(recorded[name])}`}`);
}

/**
 * What a release-replay comparison lacks. The release replays every case of
 * its predecessor, offline and live. If both need the same Server, the
 * predecessor also replays the release's. An older SDK gets no tasks from a
 * newer Server.
 */
export function comparisonProblems(comparison: unknown): string[] {
  const { offline, live, result, servers } = record(comparison);
  const [server, before] = ['candidate', 'predecessor'].map((release) => record(record(servers)[release])['image_index']);
  const wayBack = typeof server !== 'string' || typeof before !== 'string' || server === before;
  const problems = result === 'pass' ? [] : ['release replay: the comparison did not pass'];
  const parts: Array<readonly [string, unknown]> = [
    ['offline, the release with its predecessor\'s histories', record(record(offline)['candidate_replays_retained'])['cases']],
    ['live, upgrade', Object.keys(record(record(record(live)['upgrade'])['cases']))],
  ];
  if (wayBack) {
    parts.push(
      ['offline, the predecessor with the release\'s histories', record(record(offline)['predecessor_replays_candidate'])['cases']],
      ['live, rollback', Object.keys(record(record(record(live)['rollback'])['cases']))],
    );
  }
  for (const [part, cases] of parts) {
    const missing = REPLAY_CASES.filter((name) => !Array.isArray(cases) || !cases.includes(name));
    if (missing.length > 0) {
      problems.push(`release replay: ${part}: ${missing.join(', ')} did not run`);
    }
  }
  return problems;
}

/** The cases that a lifecycle receipt lacks, of the set that it belongs to. */
export function lifecycleProblems(receipt: unknown): string[] {
  const ran = Object.keys(record(record(receipt)['cases']));
  const confirming = Object.values(CONFIRMING).some((name) => ran.includes(name));
  return LIFECYCLE_CASES.map((name) => (confirming ? (CONFIRMING[name] ?? name) : name))
    .filter((name) => !ran.includes(name))
    .map((name) => `worker lifecycle: ${name} did not run`);
}

/** Everything the receipts of a published release lack; empty when they are complete and passed. */
export function releaseReceiptProblems(directory: string, version: string): string[] {
  const decode = join(directory, 'decode-recovery');
  const lifecycle = readJson(join(directory, 'worker-lifecycle.json'));
  const comparison = readJson(join(directory, 'release-replay', 'comparison.json'));
  const problems = [
    ...decodeRecoveryProblems(decodeRecoveryStatuses(decode)),
    ...comparisonProblems(comparison),
    ...lifecycleProblems(lifecycle),
  ];
  for (const [check, named] of [
    ['payload decode recovery', readJson(join(decode, 'sdk.json'))?.['version']],
    ['release replay', record(comparison?.['candidate'])['version']],
    ['worker lifecycle', record(lifecycle?.['sdk'])['version']],
  ] as const) {
    if (named !== version) {
      problems.push(`${check}: the receipt is for ${JSON.stringify(named ?? null)}, not ${version}`);
    }
  }
  return problems;
}

/** The versions that have a directory in `conformance/receipts`. */
export function receiptVersions(root: string): string[] {
  const directory = join(root, 'conformance', 'receipts');
  return existsSync(directory) ? readdirSync(directory).filter((name) => /^\d+\.\d+\.\d+$/.test(name)) : [];
}
