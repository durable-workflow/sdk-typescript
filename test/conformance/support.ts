// Loads the shared conformance fixtures vendored from durable-workflow/.github
// (see fixtures/manifest.json and scripts/refresh-fixtures.ts).

import { readFileSync } from 'node:fs';
import { join } from 'node:path';

const root = join(import.meta.dirname, '..', '..');

/** A vendored fixture, by its path under `fixtures/`, for example `failures/failure-envelope-v1.json`. */
export function conformanceFixture<T>(path: string): T {
  return JSON.parse(readFileSync(join(root, 'fixtures', path), 'utf8')) as T;
}

interface GoldenCase {
  name: string;
  kind: string;
  wire_base64: string;
}

const golden = conformanceFixture<{ cases: GoldenCase[] }>('codec/avro-value-v1-golden.json');

/** A case of the shared Avro golden vectors (fixtures/codec/avro-value-v1-golden.json) by name. */
export function goldenCase(name: string): GoldenCase {
  const found = golden.cases.find((candidate) => candidate.name === name);
  if (found === undefined) {
    throw new Error(`no golden case ${name}`);
  }
  return found;
}
