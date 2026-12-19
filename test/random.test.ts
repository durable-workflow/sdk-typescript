// Random identifiers come from the Web Crypto API, never Math.random().

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { randomUUID } from '../src/random.ts';

const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

describe('randomUUID', () => {
  test('uses the runtime crypto.randomUUID', () => {
    assert.match(randomUUID(), UUID_V4);
    assert.notEqual(randomUUID(), randomUUID());
  });

  test('builds a version 4 UUID from getRandomValues where randomUUID is missing', () => {
    const source = { getRandomValues: <T extends Uint8Array>(array: T): T => globalThis.crypto.getRandomValues(array) };
    const ids = new Set(Array.from({ length: 64 }, () => randomUUID(source)));
    assert.equal(ids.size, 64);
    for (const id of ids) {
      assert.match(id, UUID_V4);
    }
    const fixed = { getRandomValues: <T extends Uint8Array>(array: T): T => array.fill(0xff) };
    assert.equal(randomUUID(fixed), 'ffffffff-ffff-4fff-bfff-ffffffffffff');
  });

  test('refuses to fall back to a predictable source', () => {
    assert.throws(() => randomUUID({}), /Web Crypto API/);
  });
});
