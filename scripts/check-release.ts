// Checks that a package manifest may be published for a release tag.
//
//   node scripts/check-release.ts <tag-ref> <package.json>
//
// <tag-ref> is the pushed ref, such as refs/tags/v1.2.3 (or just v1.2.3).
// <package.json> is the repository manifest, or the one unpacked from the
// tarball that is about to be published. On success it prints the version
// and the npm dist-tag to publish under; otherwise it lists every problem
// and exits 1.
//
// The release workflow runs this before building and again on the tarball
// it publishes. The package stays "private": true until a release flips it,
// so a tag pushed while it is still private is refused here.

import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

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
    problems.push('package.json has "private": true; flip it to false in the release change before tagging');
  }
  if (problems.length > 0) {
    throw new ReleaseRefused(problems);
  }
  return { version: tagVersion, distTag: tagVersion.includes('-') ? 'next' : 'latest' };
}

if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [tagRef, manifestPath] = process.argv.slice(2);
  if (tagRef === undefined || manifestPath === undefined) {
    console.error('usage: node scripts/check-release.ts <tag-ref> <package.json>');
    process.exit(2);
  }
  const manifest = JSON.parse(await readFile(manifestPath, 'utf8')) as Record<string, unknown>;
  try {
    const identity = checkRelease(tagRef, manifest);
    console.log(`version=${identity.version}`);
    console.log(`dist_tag=${identity.distTag}`);
  } catch (error) {
    if (error instanceof ReleaseRefused) {
      console.error(error.message);
      process.exit(1);
    }
    throw error;
  }
}
