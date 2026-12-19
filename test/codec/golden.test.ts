// The shared golden vectors (durable-workflow/workflow
// resources/protocol/avro-value-v1-golden.json), byte for byte in both
// directions.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  avroDouble,
  decodePayload,
  decodeValue,
  encodePayload,
  encodeValue,
  VALUE_SCHEMA_FINGERPRINT,
} from '../../src/index.ts';
import { fixture, fromBase64, hex, throwsCode } from './helpers.ts';
import type { CodecErrorCode } from '../../src/index.ts';

interface GoldenCase {
  name: string;
  kind: string;
  value?: unknown;
  value_base64?: string;
  wire_base64: string;
}

interface Golden {
  fingerprint: string;
  magic_hex: string;
  cases: GoldenCase[];
  alternate_map_orders: { name: string; wire_base64: string[] }[];
  malformed_frames: { name: string; error: CodecErrorCode; wire_base64: string }[];
}

const golden = fixture<Golden>('avro-value-v1-golden.json');

const bytes00ff = Uint8Array.of(0x00, 0xff);

/**
 * For each case: the JavaScript value the encoder takes, the value decoding
 * yields in the default number mode (or the refusal code), and in bigint mode.
 */
const expectations: Record<string, { input: unknown; number: unknown; bigint: unknown }> = {
  null: { input: null, number: null, bigint: null },
  boolean_false: { input: false, number: false, bigint: false },
  boolean_true: { input: true, number: true, bigint: true },
  long_min: { input: -(2n ** 63n), number: 'unsafe_integer', bigint: -(2n ** 63n) },
  long_max: { input: 2n ** 63n - 1n, number: 'unsafe_integer', bigint: 2n ** 63n - 1n },
  long_7: { input: 7, number: 7, bigint: 7n },
  double_7: { input: avroDouble(7), number: 7, bigint: 7 },
  negative_zero: { input: -0, number: -0, bigint: -0 },
  bytes_00ff: { input: bytes00ff, number: bytes00ff, bigint: bytes00ff },
  string_utf8: { input: 'héllo', number: 'héllo', bigint: 'héllo' },
  array: {
    input: [null, true, 7, avroDouble(7), bytes00ff, 'text'],
    number: [null, true, 7, 7, bytes00ff, 'text'],
    bigint: [null, true, 7n, 7, bytes00ff, 'text'],
  },
  map: { input: { b: [false], a: 1 }, number: { a: 1, b: [false] }, bigint: { a: 1n, b: [false] } },
  map_empty: { input: {}, number: {}, bigint: {} },
  map_key_0: { input: { 0: 'zero' }, number: { 0: 'zero' }, bigint: { 0: 'zero' } },
  map_keys_0_1: {
    input: new Map([['1', 'one'], ['0', 'zero']]),
    number: { 0: 'zero', 1: 'one' },
    bigint: { 0: 'zero', 1: 'one' },
  },
  nested: {
    input: { items: [{ enabled: true }, new TextEncoder().encode('bytes'), -2.5] },
    number: { items: [{ enabled: true }, new TextEncoder().encode('bytes'), -2.5] },
    bigint: { items: [{ enabled: true }, new TextEncoder().encode('bytes'), -2.5] },
  },
};

test('the golden file names the fingerprint the codec writes', () => {
  assert.equal(golden.fingerprint, VALUE_SCHEMA_FINGERPRINT);
  assert.equal(golden.magic_hex, 'c301');
  assert.deepEqual(Object.keys(expectations).sort(), golden.cases.map((c) => c.name).sort());
});

describe('golden cases', () => {
  for (const c of golden.cases) {
    const expected = expectations[c.name]!;
    test(`${c.name} encodes to the golden wire bytes`, () => {
      assert.equal(encodePayload(expected.input), c.wire_base64);
      assert.equal(hex(encodeValue(expected.input)), hex(fromBase64(c.wire_base64)));
    });

    test(`${c.name} decodes from the golden wire bytes`, () => {
      if (expected.number === 'unsafe_integer') {
        throwsCode(() => decodePayload(c.wire_base64), 'unsafe_integer');
      } else {
        assert.deepEqual(decodePayload(c.wire_base64), expected.number);
        assert.deepEqual(decodeValue(fromBase64(c.wire_base64)), expected.number);
      }
      assert.deepEqual(decodePayload(c.wire_base64, { longs: 'bigint' }), expected.bigint);
    });

    test(`${c.name} agrees with the case's recorded value`, () => {
      const decoded = decodePayload(c.wire_base64, { longs: 'bigint' });
      switch (c.kind) {
        case 'boolean':
        case 'string':
          assert.equal(decoded, c.value);
          break;
        case 'long':
          assert.equal(decoded, BigInt(c.value as string));
          break;
        case 'double':
          assert.ok(Object.is(decoded, c.value === '-0.0' ? -0 : c.value));
          break;
        case 'bytes':
          assert.deepEqual(decoded, fromBase64(c.value_base64!));
          break;
        case 'null':
          assert.equal(decoded, null);
          break;
        case 'array':
          assert.ok(Array.isArray(decoded));
          break;
        case 'map':
          assert.equal(Object.getPrototypeOf(decoded), Object.prototype);
          break;
        default:
          assert.fail(`unknown kind ${c.kind}`);
      }
    });
  }

  test('negative zero keeps its sign through decode and re-encode', () => {
    const wire = golden.cases.find((c) => c.name === 'negative_zero')!.wire_base64;
    const decoded = decodePayload(wire);
    assert.ok(Object.is(decoded, -0));
    assert.equal(encodePayload(decoded), wire);
  });

  test('a double with an integral value decodes to a number that re-encodes as LongValue', () => {
    const double7 = golden.cases.find((c) => c.name === 'double_7')!.wire_base64;
    const long7 = golden.cases.find((c) => c.name === 'long_7')!.wire_base64;
    assert.equal(encodePayload(decodePayload(double7)), long7);
  });
});

describe('alternate map orders', () => {
  for (const order of golden.alternate_map_orders) {
    test(`${order.name}: every wire order decodes to one value and the encoder writes UTF-8 key order`, () => {
      const values = order.wire_base64.map((wire) => decodePayload(wire));
      for (const value of values) {
        assert.deepEqual(value, values[0]);
      }
      // The first order is the sorted one.
      assert.equal(encodePayload(values[0]), order.wire_base64[0]);
      for (const wire of order.wire_base64) {
        assert.equal(encodePayload(decodePayload(wire)), order.wire_base64[0]);
      }
    });
  }
});

describe('malformed frames', () => {
  for (const malformed of golden.malformed_frames) {
    test(`${malformed.name} is refused with ${malformed.error}`, () => {
      throwsCode(() => decodePayload(malformed.wire_base64), malformed.error);
      throwsCode(() => decodePayload(malformed.wire_base64, { longs: 'bigint' }), malformed.error);
      throwsCode(() => decodeValue(fromBase64(malformed.wire_base64)), malformed.error);
    });
  }
});
