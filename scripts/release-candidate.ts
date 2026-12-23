// Writes the candidate receipt that lets a release be tagged:
//
//   node scripts/release-candidate.ts <run-output> <decode-output> <tarball> <receipt-dir> <run-id> <run-attempt> <rehearsal>
//
// <run-output> is the directory `release_replay/run.sh --candidate` wrote,
// <decode-output> the one `decode_recovery/run.sh` wrote, <tarball> the packed candidate it compared, and <receipt-dir> a new
// directory (conformance/receipts/<version>/release-replay/candidate in the
// approval change). <run-id> and <run-attempt> name the Release candidate
// workflow run, and <rehearsal> is `true` when the version was already on
// npm when the candidate was compared, so the receipt can never approve it.
//
// The receipt holds the comparison report, both install identities and
// evidence.json, which `node scripts/check-release.ts --evidence` checks
// before the release is published.

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import { CANDIDATE_WORKFLOW, EVIDENCE_SCHEMA, npmIntegrity, RELEASE_REPOSITORY } from './check-release.ts';
import { comparisonProblems, decodeRecoveryProblems, decodeRecoveryStatuses } from './receipts.ts';

/** What {@link candidateEvidence} assembles the receipt from. */
export interface CandidateRun {
  /** The directory `run.sh --candidate` wrote. */
  output: string;
  /** The directory `decode_recovery/run.sh` wrote. */
  decodeOutput: string;
  tarball: Uint8Array;
  runId: number;
  runAttempt: number;
  rehearsal: boolean;
  /** The checkout the candidate was packed from. */
  root: string;
}

function readJson(path: string): Record<string, unknown> {
  return JSON.parse(readFileSync(path, 'utf8')) as Record<string, unknown>;
}

function record(value: unknown, what: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new Error(`${what} is missing`);
  }
  return value as Record<string, unknown>;
}

function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

/** The receipt files, by name, for a passing candidate comparison. */
export function candidateEvidence(run: CandidateRun): Record<string, Buffer> {
  const identityBytes = readFileSync(join(run.output, 'identity.json'));
  const predecessorBytes = readFileSync(join(run.output, 'predecessor-identity.json'));
  const comparisonBytes = readFileSync(join(run.output, 'compare', 'report.json'));
  const identity = JSON.parse(identityBytes.toString('utf8')) as Record<string, unknown>;
  const predecessor = JSON.parse(predecessorBytes.toString('utf8')) as Record<string, unknown>;
  const comparison = JSON.parse(comparisonBytes.toString('utf8')) as Record<string, unknown>;
  const recorded = readJson(join(run.output, 'run.json'));
  const decodeCases = decodeRecoveryStatuses(run.decodeOutput);
  const problems = [...comparisonProblems(comparison), ...decodeRecoveryProblems(decodeCases)];
  if (problems.length > 0) {
    throw new Error(problems.join('; '));
  }
  if ('registry' in identity) {
    throw new Error('the compared release is a published tarball, not a packed candidate');
  }
  const tarballSha256 = sha256(run.tarball);
  if (identity['tarball_sha256'] !== tarballSha256) {
    throw new Error('the tarball is not the candidate the comparison installed');
  }
  if (readJson(join(run.decodeOutput, 'sdk.json'))['tarball_sha256'] !== tarballSha256) {
    throw new Error('the tarball is not the candidate the decode-recovery check installed');
  }
  const sourceCommit = String(identity['source_revision']);
  const sourceTree = execFileSync('git', ['-C', run.root, 'rev-parse', '--verify', '--end-of-options', `${sourceCommit}^{tree}`], { // NOSONAR: PATH is the maintainer's or the runner's own
    encoding: 'utf8',
  }).trim();
  const retained = record(comparison['retained_predecessor_set'], 'the comparison\'s retained predecessor set');
  const evidence = {
    schema: EVIDENCE_SCHEMA,
    version: identity['version'],
    predecessor: predecessor['version'],
    source_commit: sourceCommit,
    source_tree: sourceTree,
    tarball: { sha256: tarballSha256, integrity: npmIntegrity(run.tarball) },
    run: { repository: RELEASE_REPOSITORY, workflow: CANDIDATE_WORKFLOW, id: run.runId, attempt: run.runAttempt },
    runtime: record(recorded['runtime'], 'run.json runtime'),
    corpus: { ...record(recorded['corpus'], 'run.json corpus'), predecessor_set: retained['path'], manifest_sha256: retained['manifest_sha256'] },
    comparison_sha256: sha256(comparisonBytes),
    decode_recovery: { server_image: readFileSync(join(run.decodeOutput, 'server-image.txt'), 'utf8').trim(), cases: decodeCases },
    rehearsal: run.rehearsal,
    result: 'pass',
  };
  return {
    'comparison.json': comparisonBytes,
    'evidence.json': Buffer.from(`${JSON.stringify(evidence, null, 2)}\n`),
    'identity.json': identityBytes,
    'predecessor-identity.json': predecessorBytes,
  };
}

if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [output, decodeOutput, tarball, receipt, runId, runAttempt, rehearsal, ...rest] = process.argv.slice(2);
  if (output === undefined || decodeOutput === undefined || tarball === undefined || receipt === undefined || !/^[1-9]\d*$/.test(runId ?? '')
    || !/^[1-9]\d*$/.test(runAttempt ?? '') || (rehearsal !== 'true' && rehearsal !== 'false') || rest.length > 0) {
    console.error('usage: node scripts/release-candidate.ts <run-output> <decode-output> <tarball> <receipt-dir> <run-id> <run-attempt> <true|false>');
    process.exit(2);
  }
  const files = candidateEvidence({
    output,
    decodeOutput,
    tarball: readFileSync(tarball),
    runId: Number(runId),
    runAttempt: Number(runAttempt),
    rehearsal: rehearsal === 'true',
    root: process.cwd(),
  });
  if (existsSync(receipt)) {
    console.error(`${receipt} already exists`);
    process.exit(2);
  }
  mkdirSync(receipt, { recursive: true });
  for (const [name, bytes] of Object.entries(files)) {
    writeFileSync(join(receipt, name), bytes);
  }
  process.stdout.write(files['evidence.json']?.toString('utf8') ?? '');
}
