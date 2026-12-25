import assert from 'node:assert/strict';
import { execFile, execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { promisify } from 'node:util';

import {
  CANDIDATE_RECEIPT_FILES,
  CANDIDATE_WORKFLOW,
  candidateReceiptDirectory,
  checkRelease,
  checkReleaseEvidence,
  npmIntegrity,
  RELEASE_REPOSITORY,
  ReleaseRefused,
} from '../scripts/check-release.ts';
import { candidateEvidence } from '../scripts/release-candidate.ts';
import { DECODE_CASES, LIFECYCLE_CASES, lifecycleProblems, receiptVersions, releaseReceiptProblems, REPLAY_CASES } from '../scripts/receipts.ts';

const root = join(import.meta.dirname, '..');
const released = { name: '@durable-workflow/sdk', version: '1.2.3', private: false };

function refusal(tag: string, manifest: Record<string, unknown>): readonly string[] {
  try {
    checkRelease(tag, manifest);
  } catch (error) {
    assert.ok(error instanceof ReleaseRefused);
    return error.problems;
  }
  assert.fail(`${tag} was not refused`);
}

test('a v tag that matches a public manifest is releasable', () => {
  assert.deepEqual(checkRelease('refs/tags/v1.2.3', released), { version: '1.2.3', distTag: 'latest' });
  assert.deepEqual(checkRelease('v1.2.3', released), { version: '1.2.3', distTag: 'latest' });
  const { private: _private, ...withoutPrivate } = released;
  assert.equal(checkRelease('v1.2.3', withoutPrivate).version, '1.2.3');
});

test('a prerelease publishes under the next dist-tag', () => {
  assert.deepEqual(checkRelease('refs/tags/v2.0.0-rc.1', { ...released, version: '2.0.0-rc.1' }), {
    version: '2.0.0-rc.1',
    distTag: 'next',
  });
});

test('the release refuses a private package', () => {
  assert.match(refusal('v1.2.3', { ...released, private: true }).join('\n'), /"private": true/);
});

test('the release refuses a tag that differs from the package version', () => {
  assert.match(refusal('v1.2.4', released).join('\n'), /does not match tag/);
  assert.match(refusal('refs/tags/1.2.3', released).join('\n'), /does not start with v/);
  assert.match(refusal('refs/heads/v1.2.3', released).join('\n'), /not a tag ref/);
  assert.match(refusal('v1.2', { ...released, version: '1.2' }).join('\n'), /exact SemVer/);
});

test('the release refuses the placeholder version and another package name', () => {
  assert.match(refusal('v0.0.0', { ...released, version: '0.0.0' }).join('\n'), /placeholder/);
  assert.match(refusal('v1.2.3', { ...released, name: 'durable-workflow' }).join('\n'), /package name/);
});

test('the checked-in manifest is releasable only for its own tag', async () => {
  const manifest = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  assert.equal(checkRelease(`v${manifest.version}`, manifest).version, manifest.version);
  assert.match(refusal('v999.0.0', manifest).join('\n'), /does not match tag/);
});

test('the command prints the identity or exits 1 with every problem', async () => {
  const run = promisify(execFile);
  const script = join(root, 'scripts', 'check-release.ts');
  const manifest = join(root, 'package.json');
  const { version } = JSON.parse(await readFile(manifest, 'utf8')) as { version: string };
  const accepted = await run(process.execPath, [script, `refs/tags/v${version}`, manifest]);
  assert.match(accepted.stdout, new RegExp(`^version=${version.replaceAll('.', '\\.')}$`, 'm'));
  await assert.rejects(run(process.execPath, [script, 'refs/tags/v0.0.0', manifest]), (error: unknown) => {
    const failure = error as { code?: number; stderr?: string };
    assert.equal(failure.code, 1);
    assert.match(failure.stderr ?? '', /release refused/);
    assert.match(failure.stderr ?? '', /does not match tag/);
    return true;
  });
});

// ------------------------------------------------------------ release-replay evidence

const gitUser = ['-c', 'user.name=Release Test', '-c', 'user.email=release@example.invalid', '-c', 'commit.gpgsign=false'];

function git(root: string, ...args: string[]): string {
  return execFileSync('git', ['-C', root, ...gitUser, ...args], { encoding: 'utf8' }).trim();
}

interface Candidate {
  root: string;
  source: string;
  tarball: Buffer;
  receipt: Record<string, Buffer>;
  /** Commits the receipt on top of the candidate commit and returns the tagged commit. */
  approve(files?: Record<string, Buffer>): string;
  run(overrides?: Record<string, unknown>): Record<string, unknown>;
}

/** What a check that ran every case writes. */
const replays = { cases: REPLAY_CASES };
const directions = { cases: Object.fromEntries(REPLAY_CASES.map((name) => [name, {}])) };
const compared = { offline: { candidate_replays_retained: replays, predecessor_replays_candidate: replays }, live: { upgrade: directions, rollback: directions } };

interface CandidateOptions {
  version?: string;
  rehearsal?: boolean;
  /** Replaces the statuses of decode-recovery cases; `null` leaves the report out. */
  decode?: Record<string, string | null>;
  comparison?: Record<string, unknown>;
}

function candidate(options: CandidateOptions = {}): Candidate {
  const version = options.version ?? '1.2.3';
  const root = mkdtempSync(join(tmpdir(), 'release-evidence-'));
  git(root, 'init', '-q', '-b', 'main');
  writeFileSync(join(root, 'package.json'), JSON.stringify({ ...released, version }));
  git(root, 'add', '-A');
  git(root, 'commit', '-q', '-m', 'release change');
  const source = git(root, 'rev-parse', 'HEAD');
  const tarball = Buffer.from(`tarball of ${version}`);
  const output = mkdtempSync(join(tmpdir(), 'release-run-'));
  const identity = { version, source_revision: source, tarball_sha256: createHash('sha256').update(tarball).digest('hex'), installed_sha256: '0'.repeat(64) };
  const predecessor = { version: '1.2.2', source_revision: 'a'.repeat(40), tarball_sha256: 'b'.repeat(64), installed_sha256: 'c'.repeat(64), registry: 'npm', integrity: 'sha512-x' };
  writeFileSync(join(output, 'identity.json'), `${JSON.stringify(identity)}\n`);
  writeFileSync(join(output, 'predecessor-identity.json'), `${JSON.stringify(predecessor)}\n`);
  mkdirSync(join(output, 'compare'));
  writeFileSync(join(output, 'compare', 'report.json'), `${JSON.stringify({
    schema: 'durable-workflow.typescript-release-comparison.v1',
    candidate: { registry: null, package: '@durable-workflow/sdk', version, artifact_sha256: identity.tarball_sha256, source_revision: source },
    predecessor: { registry: 'npm', package: '@durable-workflow/sdk', version: '1.2.2', artifact_sha256: predecessor.tarball_sha256, source_revision: predecessor.source_revision },
    retained_predecessor_set: { path: 'sets/typescript/durable-workflow-sdk/1.2.2/sqlite', manifest_sha256: 'd'.repeat(64) },
    ...compared,
    result: 'pass',
    ...options.comparison,
  }, null, 2)}\n`);
  writeFileSync(join(output, 'run.json'), `${JSON.stringify({
    runtime: { kind: 'native', backend: 'sqlite', version: '3.68.0', image_index: `sha256:${'e'.repeat(64)}` },
    corpus: { repository: 'durable-workflow/.github', revision: 'f'.repeat(40) },
  })}\n`);
  const decodeOutput = join(output, 'decode');
  mkdirSync(decodeOutput);
  writeFileSync(join(decodeOutput, 'sdk.json'), JSON.stringify(identity));
  writeFileSync(join(decodeOutput, 'server-image.txt'), `server@sha256:${'e'.repeat(64)}\n`);
  for (const [name, status] of Object.entries({ ...DECODE_CASES, ...options.decode })) {
    if (status !== null) writeFileSync(join(decodeOutput, `${name}.json`), JSON.stringify({ case: name, status }));
  }
  const receipt = candidateEvidence({ output, decodeOutput, tarball, runId: 42, runAttempt: 1, rehearsal: options.rehearsal ?? false, root });
  rmSync(output, { recursive: true, force: true });
  return {
    root,
    source,
    tarball,
    receipt,
    approve(files = receipt) {
      const directory = join(root, candidateReceiptDirectory(version));
      mkdirSync(directory, { recursive: true });
      for (const [name, bytes] of Object.entries(files)) writeFileSync(join(directory, name), bytes);
      git(root, 'add', '-A');
      git(root, 'commit', '-q', '-m', 'approve the candidate');
      return git(root, 'rev-parse', 'HEAD');
    },
    run(overrides = {}) {
      return {
        id: 42, run_attempt: 1, path: CANDIDATE_WORKFLOW, event: 'workflow_dispatch', head_branch: 'main', head_sha: source,
        status: 'completed', conclusion: 'success',
        repository: { full_name: RELEASE_REPOSITORY }, head_repository: { full_name: RELEASE_REPOSITORY },
        ...overrides,
      };
    },
  };
}

function evidenceRefusal(input: Parameters<typeof checkReleaseEvidence>[0]): string {
  try {
    checkReleaseEvidence(input);
  } catch (error) {
    assert.ok(error instanceof ReleaseRefused);
    return error.problems.join('\n');
  }
  assert.fail('the release was not refused');
}

const candidates: string[] = [];
after(() => {
  for (const root of candidates) rmSync(root, { recursive: true, force: true });
});
function tracked(made: Candidate): Candidate {
  candidates.push(made.root);
  return made;
}

test('the release is accepted on a passing receipt for the exact commit, tarball and run', () => {
  const made = tracked(candidate());
  made.approve();
  const evidence = checkReleaseEvidence({ root: made.root, tagRef: 'refs/tags/v1.2.3', tarball: made.tarball, run: made.run() });
  assert.deepEqual(evidence, {
    version: '1.2.3', predecessor: '1.2.2', sourceCommit: made.source,
    tarballSha256: createHash('sha256').update(made.tarball).digest('hex'), runId: 42,
  });
});

test('the release is refused without a receipt', () => {
  const made = tracked(candidate());
  assert.match(evidenceRefusal({ root: made.root, tagRef: 'refs/tags/v1.2.3', tarball: made.tarball }),
    /^no release-replay evidence for 1\.2\.3: conformance\/receipts\/1\.2\.3\/release-replay\/candidate\/evidence\.json is missing$/);
});

test('the release is refused on a rehearsal receipt', () => {
  const made = tracked(candidate({ rehearsal: true }));
  made.approve();
  assert.match(evidenceRefusal({ root: made.root, tagRef: 'v1.2.3', tarball: made.tarball }), /the evidence is a rehearsal/);
});

test('the release is refused for another tarball', () => {
  const made = tracked(candidate());
  made.approve();
  assert.match(evidenceRefusal({ root: made.root, tagRef: 'v1.2.3', tarball: Buffer.from('rebuilt differently') }),
    /the tarball differs from the candidate tarball the evidence was recorded for/);
});

test('the tagged commit must add only the receipt to the candidate commit', () => {
  const made = tracked(candidate());
  made.approve();
  writeFileSync(join(made.root, 'package.json'), '{}');
  git(made.root, 'commit', '-q', '-am', 'a change after the candidate');
  assert.match(evidenceRefusal({ root: made.root, tagRef: 'v1.2.3', tarball: made.tarball }),
    /the tagged commit differs from the candidate commit by more than the candidate receipt/);
  const partial = tracked(candidate());
  const { 'identity.json': _identity, ...withoutIdentity } = partial.receipt;
  partial.approve(withoutIdentity);
  assert.match(evidenceRefusal({ root: partial.root, tagRef: 'v1.2.3', tarball: partial.tarball }), /by more than the candidate receipt/);
});

test('the release is refused when the receipt names the tagged commit itself or an unrelated commit', () => {
  const made = tracked(candidate());
  const tagged = made.approve();
  assert.match(evidenceRefusal({ root: made.root, tagRef: 'v1.2.3', tarball: made.tarball, commit: made.source }),
    /the tagged commit is the candidate commit; tag the commit that adds the candidate receipt/);
  const evidence = JSON.parse(made.receipt['evidence.json']!.toString('utf8')) as Record<string, unknown>;
  const elsewhere = tracked(candidate());
  elsewhere.approve({ ...made.receipt, 'evidence.json': Buffer.from(JSON.stringify({ ...evidence, source_commit: tagged })) });
  assert.match(evidenceRefusal({ root: elsewhere.root, tagRef: 'v1.2.3', tarball: made.tarball }),
    /is not an ancestor of the tagged commit|the tagged commit is the candidate commit/);
});

test('the release is refused on a changed comparison, a failed comparison or another version', () => {
  const made = tracked(candidate());
  made.approve({ ...made.receipt, 'comparison.json': Buffer.from('{"result":"pass"}\n') });
  const refusal = evidenceRefusal({ root: made.root, tagRef: 'v1.2.3', tarball: made.tarball });
  assert.match(refusal, /comparison\.json differs from the digest in evidence\.json/);
  assert.match(refusal, /comparison\.json is not a passing comparison of this candidate with its predecessor/);
  const failed = tracked(candidate());
  const evidence = JSON.parse(failed.receipt['evidence.json']!.toString('utf8')) as Record<string, unknown>;
  failed.approve({ ...failed.receipt, 'evidence.json': Buffer.from(JSON.stringify({ ...evidence, result: 'fail', version: '1.2.4' })) });
  const failure = evidenceRefusal({ root: failed.root, tagRef: 'v1.2.3', tarball: failed.tarball });
  assert.match(failure, /the release-replay comparison did not pass/);
  assert.match(failure, /evidence\.json is for "1\.2\.4", not 1\.2\.3/);
  const malformed = tracked(candidate());
  malformed.approve({ ...malformed.receipt, 'evidence.json': Buffer.from('{"schema":"something else"}') });
  assert.match(evidenceRefusal({ root: malformed.root, tagRef: 'v1.2.3', tarball: malformed.tarball }),
    /^evidence\.json is not a durable-workflow\.typescript-release-candidate\.v2 document$/);
});

test('the release is refused unless the candidate run is a successful dispatch on main at the candidate commit', () => {
  const made = tracked(candidate());
  made.approve();
  for (const overrides of [
    { conclusion: 'failure' }, { head_branch: 'release-prep' }, { head_sha: 'a'.repeat(40) }, { event: 'push' },
    { id: 43 }, { run_attempt: 2 }, { path: '.github/workflows/ci.yml' }, { head_repository: { full_name: 'someone/sdk-typescript' } },
  ]) {
    assert.match(evidenceRefusal({ root: made.root, tagRef: 'v1.2.3', tarball: made.tarball, run: made.run(overrides) }),
      /the candidate run is not a successful Release candidate dispatch on main at the candidate commit/, JSON.stringify(overrides));
  }
});

test('the receipt is written only for a passing comparison of the packed tarball', () => {
  const made = tracked(candidate());
  const evidence = JSON.parse(made.receipt['evidence.json']!.toString('utf8')) as Record<string, unknown>;
  assert.deepEqual(Object.keys(made.receipt).sort(), [...CANDIDATE_RECEIPT_FILES].sort());
  assert.equal(evidence['source_tree'], git(made.root, 'rev-parse', `${made.source}^{tree}`));
  assert.equal(evidence['comparison_sha256'], createHash('sha256').update(made.receipt['comparison.json']!).digest('hex'));
  assert.equal((evidence['tarball'] as Record<string, unknown>)['integrity'], npmIntegrity(made.tarball));
});

test('a check that did not run every case approves nothing', () => {
  assert.throws(() => candidate({ decode: { child_result_unsafe_long: null } }), /payload decode recovery: child_result_unsafe_long did not run/);
  assert.throws(() => candidate({ decode: { update_input: 'fail' } }), /payload decode recovery: update_input is fail/);
  assert.throws(() => candidate({ comparison: { live: { upgrade: directions } } }), /release replay: live, rollback: single-activity, .* did not run/);
  const onlyForward = { offline: { candidate_replays_retained: replays }, live: { upgrade: directions } };
  const servers = (before: string, after: string) => ({ servers: { predecessor: { image_index: `sha256:${before.repeat(64)}` }, candidate: { image_index: `sha256:${after.repeat(64)}` } } });
  tracked(candidate({ comparison: { ...onlyForward, ...servers('1', '2') } }));
  assert.throws(() => candidate({ comparison: { ...onlyForward, ...servers('1', '1') } }), /live, rollback/);
  assert.throws(() => candidate({ comparison: { ...onlyForward, ...servers('1', '2'), live: {} } }), /live, upgrade/);
  const made = tracked(candidate());
  const evidence = JSON.parse(made.receipt['evidence.json']!.toString('utf8')) as { decode_recovery: { cases: Record<string, string> } };
  delete evidence.decode_recovery.cases['external_payload'];
  made.approve({ ...made.receipt, 'evidence.json': Buffer.from(JSON.stringify(evidence)) });
  assert.equal(evidenceRefusal({ root: made.root, tagRef: 'v1.2.3', tarball: made.tarball }), 'payload decode recovery: external_payload did not run');
});

test('the last release has complete receipts, and no older one has any', () => {
  const current = (JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')) as { version: string }).version;
  // The receipts of this version come after it is published.
  const earlier = receiptVersions(root).filter((version) => version !== current);
  assert.ok(earlier.length <= 1, `receipts of ${earlier.join(', ')}`);
  const problems = earlier.flatMap((version) => releaseReceiptProblems(join(root, 'conformance', 'receipts', version), version).map((problem) => `${version}: ${problem}`));
  assert.deepEqual(problems, []);
});

test('a lifecycle receipt has every case of the worker that confirms its activities, or of the one that does not', () => {
  const receipt = (names: readonly string[]) => ({ cases: Object.fromEntries(names.map((name) => [name, {}])) });
  const confirming = LIFECYCLE_CASES.map((name) => name.replace('shutdown_deregistration', 'shutdown_provisional_delivery').replace('shutdown_expiry', 'shutdown_provisional_expiry'));
  assert.deepEqual(lifecycleProblems(receipt(LIFECYCLE_CASES)), []);
  assert.deepEqual(lifecycleProblems(receipt(confirming)), []);
  assert.deepEqual(lifecycleProblems(receipt(confirming.filter((name) => name !== 'shutdown_provisional_expiry'))), ['worker lifecycle: shutdown_provisional_expiry did not run']);
  assert.equal(lifecycleProblems(undefined).length, LIFECYCLE_CASES.length);
});

test('the evidence command exits 1 and names the missing receipt', async () => {
  const made = tracked(candidate());
  const outside = mkdtempSync(join(tmpdir(), 'release-tarball-'));
  candidates.push(outside);
  const tarball = join(outside, 'candidate.tgz');
  writeFileSync(tarball, made.tarball);
  const run = promisify(execFile);
  const script = join(root, 'scripts', 'check-release.ts');
  await assert.rejects(run(process.execPath, [script, '--evidence', 'refs/tags/v1.2.3', tarball], { cwd: made.root }), (error: unknown) => {
    const failure = error as { code?: number; stderr?: string };
    assert.equal(failure.code, 1);
    assert.match(failure.stderr ?? '', /release refused/);
    assert.match(failure.stderr ?? '', /no release-replay evidence for 1\.2\.3/);
    return true;
  });
  made.approve();
  const accepted = await run(process.execPath, [script, '--evidence', 'refs/tags/v1.2.3', tarball], { cwd: made.root });
  assert.match(accepted.stdout, /^evidence=conformance\/receipts\/1\.2\.3\/release-replay\/candidate\/evidence\.json$/m);
  assert.match(accepted.stdout, new RegExp(`^candidate_commit=${made.source}$`, 'm'));
});

test('the receipt and tarball must be the ones the candidate run uploaded', () => {
  const made = tracked(candidate());
  made.approve();
  const artifact = mkdtempSync(join(tmpdir(), 'release-artifact-'));
  candidates.push(artifact);
  const directory = join(artifact, candidateReceiptDirectory('1.2.3'));
  mkdirSync(directory, { recursive: true });
  for (const [name, bytes] of Object.entries(made.receipt)) writeFileSync(join(directory, name), bytes);
  writeFileSync(join(artifact, 'durable-workflow-sdk-1.2.3.tgz'), made.tarball);
  const input = { root: made.root, tagRef: 'v1.2.3', tarball: made.tarball, run: made.run(), artifact };
  assert.equal(checkReleaseEvidence(input).runId, 42);
  writeFileSync(join(directory, 'evidence.json'), made.receipt['evidence.json']!.toString('utf8').replace('"rehearsal": false', '"rehearsal": true'));
  assert.match(evidenceRefusal(input), /^the candidate receipt differs from the one the candidate run uploaded$/);
  writeFileSync(join(directory, 'evidence.json'), made.receipt['evidence.json']!);
  writeFileSync(join(artifact, 'durable-workflow-sdk-1.2.3.tgz'), 'another tarball');
  assert.match(evidenceRefusal(input), /^the tarball differs from the one the candidate run uploaded$/);
  const empty = mkdtempSync(join(tmpdir(), 'release-artifact-'));
  candidates.push(empty);
  assert.match(evidenceRefusal({ ...input, artifact: empty }),
    /^the candidate run's artifact is missing or expired; run the Release candidate workflow again$/);
});
