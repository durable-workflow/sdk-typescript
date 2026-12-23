// Checks that a package manifest may be published for a release tag, and
// that the tagged commit carries passing release-replay evidence for the
// exact tarball.
//
//   node scripts/check-release.ts <tag-ref> <package.json>
//   node scripts/check-release.ts --evidence <tag-ref> <tarball> [<run.json> [<artifact-dir>]]
//
// <tag-ref> is the pushed ref, such as refs/tags/v1.2.3 (or just v1.2.3).
// <package.json> is the repository manifest, or the one unpacked from the
// tarball that is about to be published. On success it prints the version
// and the npm dist-tag to publish under; otherwise it lists every problem
// and exits 1. A manifest marked "private": true is refused too.
//
// --evidence runs in the repository whose HEAD is the tagged commit. It
// reads conformance/receipts/<version>/release-replay/candidate/evidence.json,
// which the Release candidate workflow produced for a commit on main, and
// refuses the release unless that run passed with every decode-recovery and
// replay case in it, the tagged commit adds only
// the candidate receipt to the candidate's commit, and <tarball> is the
// candidate's tarball byte for byte. <run.json> is the candidate run as the
// GitHub API returns it (gh api repos/OWNER/REPO/actions/runs/ID); with it,
// the run must be a successful dispatch of the Release candidate workflow
// on main at the candidate's commit. <artifact-dir> is that run's
// release-candidate-<version> artifact, downloaded; with it, the receipt
// files must be the run's own byte for byte and its tarball the same tarball,
// so the approval change can't alter what the run recorded.
//
// The release workflow runs the first form before building and again on the
// tarball it publishes, and the second form on the tarball before publishing.

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { lstatSync, readFileSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import { comparisonProblems, decodeRecoveryProblems } from './receipts.ts';

/** The checked release identity. */
export interface ReleaseIdentity {
  version: string;
  /** `latest` for a release, `next` for a prerelease such as `1.0.0-rc.1`. */
  distTag: 'latest' | 'next';
}

const semver =
  /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)(?:\.(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*))*))?$/;

/** The error thrown when a manifest may not be published for a tag. */
export class ReleaseRefused extends Error {
  readonly problems: readonly string[];

  constructor(problems: readonly string[]) {
    super(`release refused:\n- ${problems.join('\n- ')}`);
    this.name = 'ReleaseRefused';
    this.problems = problems;
  }
}

/** Returns the release identity, or throws {@link ReleaseRefused} listing every problem. */
export function checkRelease(tagRef: string, manifest: Record<string, unknown>): ReleaseIdentity {
  const problems: string[] = [];
  const tag = tagRef.startsWith('refs/tags/') ? tagRef.slice('refs/tags/'.length) : tagRef;
  if (tagRef.startsWith('refs/') && !tagRef.startsWith('refs/tags/')) {
    problems.push(`${tagRef} is not a tag ref`);
  }
  if (!/^v/.test(tag)) {
    problems.push(`tag ${JSON.stringify(tag)} does not start with v`);
  }
  const tagVersion = tag.replace(/^v/, '');
  if (!semver.test(tagVersion)) {
    problems.push(`tag ${JSON.stringify(tag)} is not v followed by an exact SemVer version`);
  }
  if (manifest['name'] !== '@durable-workflow/sdk') {
    problems.push(`package name is ${JSON.stringify(manifest['name'])}, not "@durable-workflow/sdk"`);
  }
  const version = manifest['version'];
  if (typeof version !== 'string' || version !== tagVersion) {
    problems.push(`package.json version ${JSON.stringify(version)} does not match tag ${JSON.stringify(tag)}`);
  }
  if (version === '0.0.0') {
    problems.push('0.0.0 is the placeholder that reserved the package name and cannot be published again');
  }
  if (manifest['private'] !== false && manifest['private'] !== undefined) {
    problems.push('package.json has "private": true; set it to false before tagging');
  }
  if (problems.length > 0) {
    throw new ReleaseRefused(problems);
  }
  return { version: tagVersion, distTag: tagVersion.includes('-') ? 'next' : 'latest' };
}

// ------------------------------------------------------------ release-replay evidence

/** The repository the candidate run and the release belong to. */
export const RELEASE_REPOSITORY = 'durable-workflow/sdk-typescript';
/** The workflow that compares a packed candidate with its predecessor. */
export const CANDIDATE_WORKFLOW = '.github/workflows/release-candidate.yml';
/** The schema of `evidence.json`. */
export const EVIDENCE_SCHEMA = 'durable-workflow.typescript-release-candidate.v2';
/** The files of a candidate receipt, which the tagged commit adds and nothing else. */
export const CANDIDATE_RECEIPT_FILES = ['comparison.json', 'evidence.json', 'identity.json', 'predecessor-identity.json'] as const;
const EVIDENCE_KEYS = [
  'comparison_sha256', 'corpus', 'decode_recovery', 'predecessor', 'rehearsal', 'result', 'run', 'runtime', 'schema',
  'source_commit', 'source_tree', 'tarball', 'version',
];
const MAX_RECEIPT_BYTES = 1024 * 1024;
const commitPattern = /^[0-9a-f]{40}$/;
const sha256Pattern = /^[0-9a-f]{64}$/;

/** Where the candidate receipt for a version lives in the repository. */
export function candidateReceiptDirectory(version: string): string {
  return `conformance/receipts/${version}/release-replay/candidate`;
}

/** The passing evidence a release was published on. */
export interface ReleaseEvidence {
  version: string;
  predecessor: string;
  sourceCommit: string;
  tarballSha256: string;
  runId: number;
}

/** What {@link checkReleaseEvidence} checks. */
export interface EvidenceInput {
  /** The repository checkout; its HEAD is the tagged commit unless `commit` is given. */
  root: string;
  tagRef: string;
  /** The tarball about to be published. */
  tarball: Uint8Array;
  /** The candidate run from the GitHub API, when the caller can read it. */
  run?: Record<string, unknown>;
  /** The candidate run's downloaded `release-candidate-<version>` artifact. */
  artifact?: string;
  commit?: string;
}

function git(root: string, args: readonly string[]): string {
  return execFileSync('git', ['-C', root, ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim(); // NOSONAR: PATH is the maintainer's or the runner's own
}

function gitSucceeds(root: string, args: readonly string[]): boolean {
  try {
    git(root, args);
    return true;
  } catch {
    return false;
  }
}

function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

/** The npm `integrity` value of a tarball. */
export function npmIntegrity(bytes: Uint8Array): string {
  return `sha512-${createHash('sha512').update(bytes).digest('base64')}`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readReceiptFile(path: string, limit = MAX_RECEIPT_BYTES): Buffer | undefined {
  try {
    const info = lstatSync(path);
    if (!info.isFile() || info.size > limit) {
      return undefined;
    }
    return readFileSync(path);
  } catch {
    return undefined;
  }
}

function parseObject(bytes: Buffer): Record<string, unknown> | undefined {
  try {
    const value: unknown = JSON.parse(bytes.toString('utf8'));
    return isRecord(value) ? value : undefined;
  } catch {
    return undefined;
  }
}

function sameKeys(value: Record<string, unknown>, keys: readonly string[]): boolean {
  return JSON.stringify(Object.keys(value).sort()) === JSON.stringify([...keys].sort());
}

function checkEvidenceFields(evidence: Record<string, unknown>, version: string, problems: string[]): void {
  if (!sameKeys(evidence, EVIDENCE_KEYS) || evidence['schema'] !== EVIDENCE_SCHEMA) {
    problems.push(`evidence.json is not a ${EVIDENCE_SCHEMA} document`);
    return;
  }
  if (evidence['version'] !== version) {
    problems.push(`evidence.json is for ${JSON.stringify(evidence['version'])}, not ${version}`);
  }
  if (evidence['result'] !== 'pass') {
    problems.push('the release-replay comparison did not pass');
  }
  problems.push(...decodeRecoveryProblems(isRecord(evidence['decode_recovery']) ? evidence['decode_recovery']['cases'] : undefined));
  if (evidence['rehearsal'] !== false) {
    problems.push('the evidence is a rehearsal: the candidate was compared after its version was published');
  }
  if (typeof evidence['source_commit'] !== 'string' || !commitPattern.test(evidence['source_commit'])
    || typeof evidence['source_tree'] !== 'string' || !commitPattern.test(evidence['source_tree'])) {
    problems.push('evidence.json does not name the candidate commit and tree');
  }
  const tarball = evidence['tarball'];
  if (!isRecord(tarball) || typeof tarball['sha256'] !== 'string' || !sha256Pattern.test(tarball['sha256'])
    || typeof tarball['integrity'] !== 'string' || !tarball['integrity'].startsWith('sha512-')) {
    problems.push('evidence.json does not name the candidate tarball SHA-256 and integrity');
  }
  const run = evidence['run'];
  if (!isRecord(run) || run['repository'] !== RELEASE_REPOSITORY || run['workflow'] !== CANDIDATE_WORKFLOW
    || !Number.isSafeInteger(run['id']) || (run['id'] as number) <= 0
    || !Number.isSafeInteger(run['attempt']) || (run['attempt'] as number) <= 0) {
    problems.push(`evidence.json does not name a ${CANDIDATE_WORKFLOW} run in ${RELEASE_REPOSITORY}`);
  }
}

/** The tagged commit must be a descendant of the candidate commit that adds only the candidate receipt. */
function checkSource(root: string, commit: string, evidence: Record<string, unknown>, directory: string, problems: string[]): void {
  const source = evidence['source_commit'];
  if (typeof source !== 'string' || !commitPattern.test(source)) {
    return;
  }
  if (source === commit) {
    problems.push('the tagged commit is the candidate commit; tag the commit that adds the candidate receipt');
    return;
  }
  if (!gitSucceeds(root, ['merge-base', '--is-ancestor', source, commit])) {
    problems.push(`the candidate commit ${source} is not an ancestor of the tagged commit ${commit}`);
    return;
  }
  if (git(root, ['rev-parse', '--verify', '--end-of-options', `${source}^{tree}`]) !== evidence['source_tree']) {
    problems.push('the candidate commit\'s tree differs from evidence.json');
  }
  const changed = git(root, ['diff', '--no-ext-diff', '--no-textconv', '--no-renames', '--name-status', source, commit, '--'])
    .split('\n')
    .filter((line) => line !== '');
  const expected = CANDIDATE_RECEIPT_FILES.map((name) => `A\t${directory}/${name}`);
  if (JSON.stringify([...changed].sort()) !== JSON.stringify([...expected].sort())) {
    problems.push('the tagged commit differs from the candidate commit by more than the candidate receipt');
  }
}

/** The comparison report must be the one the evidence names, for the same tarball and commit. */
function checkComparison(root: string, directory: string, evidence: Record<string, unknown>, problems: string[]): void {
  const bytes = readReceiptFile(join(root, directory, 'comparison.json'));
  const report = bytes === undefined ? undefined : parseObject(bytes);
  if (bytes === undefined || report === undefined) {
    problems.push('the candidate receipt has no comparison.json');
    return;
  }
  if (sha256(bytes) !== evidence['comparison_sha256']) {
    problems.push('comparison.json differs from the digest in evidence.json');
  }
  const candidate = isRecord(report['candidate']) ? report['candidate'] : {};
  const predecessor = isRecord(report['predecessor']) ? report['predecessor'] : {};
  const tarball = isRecord(evidence['tarball']) ? evidence['tarball'] : {};
  if (report['result'] !== 'pass' || candidate['version'] !== evidence['version']
    || candidate['artifact_sha256'] !== tarball['sha256'] || candidate['source_revision'] !== evidence['source_commit']
    || predecessor['version'] !== evidence['predecessor']) {
    problems.push('comparison.json is not a passing comparison of this candidate with its predecessor');
  }
  problems.push(...comparisonProblems(report));
}

/** The candidate run must be a successful dispatch of the candidate workflow on main at the candidate commit. */
function checkRun(run: Record<string, unknown>, evidence: Record<string, unknown>, problems: string[]): void {
  const named = isRecord(evidence['run']) ? evidence['run'] : {};
  const repository = isRecord(run['repository']) ? run['repository'] : {};
  const headRepository = isRecord(run['head_repository']) ? run['head_repository'] : {};
  if (run['id'] !== named['id'] || run['run_attempt'] !== named['attempt'] || run['path'] !== CANDIDATE_WORKFLOW
    || run['event'] !== 'workflow_dispatch' || run['head_branch'] !== 'main'
    || run['head_sha'] !== evidence['source_commit'] || run['status'] !== 'completed' || run['conclusion'] !== 'success'
    || repository['full_name'] !== RELEASE_REPOSITORY || headRepository['full_name'] !== RELEASE_REPOSITORY) {
    problems.push('the candidate run is not a successful Release candidate dispatch on main at the candidate commit');
  }
}

/** The receipt must be the one the candidate run uploaded, with the same tarball. */
function checkArtifact(root: string, artifact: string, version: string, directory: string, tarball: Uint8Array, problems: string[]): void {
  const uploaded = readReceiptFile(join(artifact, `durable-workflow-sdk-${version}.tgz`), 64 * MAX_RECEIPT_BYTES);
  if (uploaded === undefined) {
    problems.push('the candidate run\'s artifact is missing or expired; run the Release candidate workflow again');
    return;
  }
  const same = CANDIDATE_RECEIPT_FILES.every((name) => {
    const recorded = readReceiptFile(join(artifact, directory, name));
    const committed = readReceiptFile(join(root, directory, name));
    return recorded !== undefined && committed !== undefined && recorded.equals(committed);
  });
  if (!same) {
    problems.push('the candidate receipt differs from the one the candidate run uploaded');
  }
  if (sha256(uploaded) !== sha256(tarball)) {
    problems.push('the tarball differs from the one the candidate run uploaded');
  }
}

/**
 * Returns the evidence the release may be published on, or throws
 * {@link ReleaseRefused} listing every problem.
 */
export function checkReleaseEvidence(input: EvidenceInput): ReleaseEvidence {
  const tag = input.tagRef.startsWith('refs/tags/') ? input.tagRef.slice('refs/tags/'.length) : input.tagRef;
  const version = tag.replace(/^v/, '');
  if (!/^v/.test(tag) || !semver.test(version)) {
    throw new ReleaseRefused([`tag ${JSON.stringify(tag)} is not v followed by an exact SemVer version`]);
  }
  const directory = candidateReceiptDirectory(version);
  const bytes = readReceiptFile(join(input.root, directory, 'evidence.json'));
  if (bytes === undefined) {
    throw new ReleaseRefused([`no release-replay evidence for ${version}: ${directory}/evidence.json is missing`]);
  }
  const evidence = parseObject(bytes);
  if (evidence === undefined) {
    throw new ReleaseRefused([`${directory}/evidence.json is not a JSON object`]);
  }
  const problems: string[] = [];
  checkEvidenceFields(evidence, version, problems);
  if (problems.some((problem) => problem.startsWith('evidence.json is not'))) {
    throw new ReleaseRefused(problems);
  }
  const commit = input.commit ?? git(input.root, ['rev-parse', 'HEAD']);
  checkSource(input.root, commit, evidence, directory, problems);
  checkComparison(input.root, directory, evidence, problems);
  const tarball = isRecord(evidence['tarball']) ? evidence['tarball'] : {};
  if (sha256(input.tarball) !== tarball['sha256'] || npmIntegrity(input.tarball) !== tarball['integrity']) {
    problems.push('the tarball differs from the candidate tarball the evidence was recorded for');
  }
  if (input.run !== undefined) {
    checkRun(input.run, evidence, problems);
  }
  if (input.artifact !== undefined) {
    checkArtifact(input.root, input.artifact, version, directory, input.tarball, problems);
  }
  if (problems.length > 0) {
    throw new ReleaseRefused(problems);
  }
  const run = evidence['run'] as Record<string, unknown>;
  return {
    version,
    predecessor: String(evidence['predecessor']),
    sourceCommit: evidence['source_commit'] as string,
    tarballSha256: tarball['sha256'] as string,
    runId: run['id'] as number,
  };
}

async function main(argv: readonly string[]): Promise<number> {
  if (argv[0] === '--evidence') {
    const [, tagRef, tarballPath, runPath, artifact, ...rest] = argv;
    if (tagRef === undefined || tarballPath === undefined || rest.length > 0) {
      console.error('usage: node scripts/check-release.ts --evidence <tag-ref> <tarball> [<run.json> [<artifact-dir>]]');
      return 2;
    }
    const run = runPath === undefined ? undefined : JSON.parse(await readFile(runPath, 'utf8')) as Record<string, unknown>;
    const evidence = checkReleaseEvidence({
      root: process.cwd(),
      tagRef,
      tarball: await readFile(tarballPath),
      ...(run === undefined ? {} : { run }),
      ...(artifact === undefined ? {} : { artifact }),
    });
    console.log(`evidence=${candidateReceiptDirectory(evidence.version)}/evidence.json`);
    console.log(`predecessor=${evidence.predecessor}`);
    console.log(`candidate_commit=${evidence.sourceCommit}`);
    console.log(`candidate_run=${evidence.runId}`);
    console.log(`tarball_sha256=${evidence.tarballSha256}`);
    return 0;
  }
  const [tagRef, manifestPath, ...rest] = argv;
  if (tagRef === undefined || manifestPath === undefined || rest.length > 0) {
    console.error('usage: node scripts/check-release.ts <tag-ref> <package.json>');
    return 2;
  }
  const manifest = JSON.parse(await readFile(manifestPath, 'utf8')) as Record<string, unknown>;
  const identity = checkRelease(tagRef, manifest);
  console.log(`version=${identity.version}`);
  console.log(`dist_tag=${identity.distTag}`);
  return 0;
}

if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    process.exitCode = await main(process.argv.slice(2));
  } catch (error) {
    if (error instanceof ReleaseRefused) {
      console.error(error.message);
      process.exit(1);
    }
    throw error;
  }
}
