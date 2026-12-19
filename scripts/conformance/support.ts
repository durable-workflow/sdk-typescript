// Shared helpers for the live conformance adapters and drivers. Nothing here
// imports the SDK, so the unit tests can load it without an installed
// tarball.

import { createHash } from 'node:crypto';
import { closeSync, existsSync, fstatSync, lstatSync, openSync, readdirSync, readFileSync, readSync } from 'node:fs';
import { dirname, join, relative, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

/** Where install.sh puts the SDK. */
export const INSTALLED_PACKAGE = join(dirname(fileURLToPath(import.meta.url)), 'node_modules', '@durable-workflow', 'sdk');

const MAX_TOKEN_LENGTH = 4096;

/** System directories, writable only by root, that the conformance scripts run tools from. */
const SYSTEM_BIN_DIRECTORIES = ['/usr/bin', '/bin', '/usr/local/bin', '/opt/homebrew/bin'];

/**
 * The absolute path of a system tool such as `tar` or `docker`, from a fixed
 * list of system directories rather than `PATH`, so a writable directory
 * early in `PATH` cannot stand in for it.
 */
export function systemCommand(name: string): string {
  for (const directory of SYSTEM_BIN_DIRECTORIES) {
    const candidate = join(directory, name);
    if (existsSync(candidate)) {
      return candidate;
    }
  }
  throw new Error(`${name} is not installed in ${SYSTEM_BIN_DIRECTORIES.join(', ')}`);
}

/**
 * Reads a bearer token from a private regular file (no group or other
 * permission bits), as the Go adapters do. The token is never printed.
 */
export function readTokenFile(path: string | undefined): string {
  if (path === undefined || path === '') {
    throw new Error('DW_REPLAY_TOKEN_FILE must name a private token file');
  }
  const descriptor = openSync(path, 'r');
  try {
    const info = fstatSync(descriptor);
    if (!info.isFile() || (info.mode & 0o077) !== 0) {
      throw new Error('DW_REPLAY_TOKEN_FILE must be a private regular file');
    }
    const buffer = Buffer.alloc(MAX_TOKEN_LENGTH + 1);
    const length = readSync(descriptor, buffer, 0, buffer.length, 0);
    if (length > MAX_TOKEN_LENGTH) {
      throw new Error('DW_REPLAY_TOKEN_FILE is too long');
    }
    const token = buffer.subarray(0, length).toString('utf8').trim();
    if (token === '') {
      throw new Error('DW_REPLAY_TOKEN_FILE is empty');
    }
    return token;
  } finally {
    closeSync(descriptor);
  }
}

/** The SHA-256 of a file, in lowercase hex. */
export function fileSha256(path: string): string {
  return createHash('sha256').update(readFileSync(path)).digest('hex');
}

/**
 * A digest of a file tree: the SHA-256 of `path\0sha256\n` lines for every
 * regular file, sorted by `/`-separated relative path. The .github pairwise
 * runner computes the same digest over a tarball's `package/` entries, so
 * an installed package can be compared to the tarball it came from.
 */
export function treeDigest(root: string): string {
  const files = new Map<string, string>();
  const walk = (directory: string): void => {
    for (const name of readdirSync(directory)) {
      const path = join(directory, name);
      const info = lstatSync(path);
      if (info.isDirectory()) {
        walk(path);
      } else if (info.isFile()) {
        files.set(relative(root, path).split(sep).join('/'), fileSha256(path));
      } else {
        throw new Error(`${relative(root, path)} is not a regular file`);
      }
    }
  };
  walk(root);
  return manifestDigest(files);
}

/** The digest of `path\0sha256\n` lines, sorted by path. */
export function manifestDigest(files: ReadonlyMap<string, string>): string {
  const lines = [...files].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([path, digest]) => `${path}\0${digest}\n`);
  return createHash('sha256').update(lines.join('')).digest('hex');
}

/** The installed SDK's version and file digest. */
export function installedIdentity(root = INSTALLED_PACKAGE): { version: string; installed_sha256: string } {
  const manifest = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')) as { name?: unknown; version?: unknown };
  if (manifest.name !== '@durable-workflow/sdk' || typeof manifest.version !== 'string') {
    throw new Error('the installed package is not @durable-workflow/sdk');
  }
  return { version: manifest.version, installed_sha256: treeDigest(root) };
}

/** Elapsed integer milliseconds from one monotonic origin. */
export function monotonicClock(): () => number {
  const origin = performance.now();
  return () => Math.round(performance.now() - origin);
}
