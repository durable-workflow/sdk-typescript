// What the receipt of a release candidate has to hold. A check that never ran
// leaves a receipt that is missing or incomplete, and must not look like one
// that passed: check-release.ts and release-candidate.ts refuse it.

import { readFileSync } from 'node:fs';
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
