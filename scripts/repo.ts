// Shared by the repository's command-line scripts: the repository root, the
// confinement of paths given on the command line to it, and the code-unit
// order the scripts sort file names in.

import { dirname, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

/** The repository root, one directory above `scripts/`. */
export const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');

/**
 * `path` resolved against the working directory, refused when it leaves
 * the repository, so a command-line argument cannot point a script elsewhere.
 */
export function confineToRepo(path: string): string {
  const resolved = resolve(path);
  if (resolved !== REPO_ROOT && !resolved.startsWith(REPO_ROOT + sep)) {
    throw new Error(`${path}: outside the repository at ${REPO_ROOT}`);
  }
  return resolved;
}

/**
 * Orders strings by UTF-16 code unit, as `Array.prototype.sort` does by
 * default, so output is the same under every locale.
 */
export function compareCodeUnits(a: string, b: string): number {
  if (a < b) {
    return -1;
  }
  return a > b ? 1 : 0;
}
