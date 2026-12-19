// The shared binary decode limits ("Decode limits" in
// docs/architecture/polyglot-codec-roundtrip.md), with the cases Go's
// avro/limits_test.go checks.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { decodePayload, decodeValue, DEFAULT_MAX_VALUES, encodeValue, MAX_DEPTH } from '../../src/index.ts';
import { base64, frame, nestedArrayFrame, nestedMapFrame, nullArrayFrame, throwsCode } from './helpers.ts';

test('the defaults are the ones every SDK shares', () => {
  assert.equal(DEFAULT_MAX_VALUES, 1_048_576);
  assert.equal(MAX_DEPTH, 1024);
});

test('limits must be positive integers', () => {
  for (const bad of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => decodeValue(frame(0x00), { maxValues: bad }), RangeError);
    assert.throws(() => decodeValue(frame(0x00), { maxDepth: bad }), RangeError);
    assert.throws(() => decodePayload('wwHioz3/VYAiNwA=', { maxDepth: bad }), RangeError);
  }
});

describe('value limit', () => {
  // Each value counts once, whatever its kind, and so does each map key.
  const cases: [string, unknown, number][] = [
    ['scalar', 7, 1],
    ['empty array', [], 1],
    ['array', [null, true, 's'], 4],
    ['map', { a: null, b: 1 }, 5],
    ['nested', [{ k: [null] }, new Uint8Array(0)], 6],
    ['empty map', {}, 1],
    ['map of arrays', { a: [], b: [1, 2] }, 7],
  ];
  for (const [name, value, count] of cases) {
    test(`${name} holds ${count} values: decodes at the limit, refused one below`, () => {
      const data = encodeValue(value);
      assert.deepEqual(decodeValue(data, { maxValues: count }), value);
      if (count > 1) {
        throwsCode(() => decodeValue(data, { maxValues: count - 1 }), 'avro_value_limit_exceeded');
      }
    });
  }

  test('a repeated map key still counts each decoded key and value', () => {
    const data = frame(0x0e, 0x04, 0x02, 'k', 0x04, 0x02, 0x02, 'k', 0x04, 0x04, 0x00);
    assert.deepEqual(decodeValue(data, { maxValues: 5 }), { k: 2 });
    throwsCode(() => decodeValue(data, { maxValues: 4 }), 'avro_value_limit_exceeded');
  });

  test('arrays up to the default limit decode; one more value is refused', () => {
    // The array itself is one value, so it may hold one item fewer.
    const largest = decodeValue(nullArrayFrame(DEFAULT_MAX_VALUES - 1)) as unknown[];
    assert.equal(largest.length, DEFAULT_MAX_VALUES - 1);
    const over = nullArrayFrame(DEFAULT_MAX_VALUES);
    throwsCode(() => decodeValue(over), 'avro_value_limit_exceeded');
    throwsCode(() => decodePayload(base64(over)), 'avro_value_limit_exceeded');
    // The value limit can be raised.
    assert.equal((decodeValue(over, { maxValues: DEFAULT_MAX_VALUES + 1 }) as unknown[]).length, DEFAULT_MAX_VALUES);
  });

  test('many honest blocks of one item add up past the limit', () => {
    const datum: number[] = [0x0c];
    for (let i = 0; i < 64; i++) {
      datum.push(0x02, 0x00);
    }
    datum.push(0x00);
    const data = frame(...datum);
    throwsCode(() => decodeValue(data, { maxValues: 64 }), 'avro_value_limit_exceeded');
    assert.equal((decodeValue(data, { maxValues: 65 }) as unknown[]).length, 64);
  });

  test('the value count belongs to one decode call', () => {
    const data = nullArrayFrame(3);
    for (let i = 0; i < 3; i++) {
      assert.equal((decodeValue(data, { maxValues: 4 }) as unknown[]).length, 3);
    }
  });

  test('the value limit holds for values that nest instead of growing one array', () => {
    throwsCode(() => decodeValue(nestedArrayFrame(100), { maxValues: 100 }), 'avro_value_limit_exceeded');
    decodeValue(nestedArrayFrame(100), { maxValues: 101 });
  });
});

describe('block counts', () => {
  test('a count larger than the remaining input is refused before any item is read', () => {
    const cases: Record<string, Uint8Array> = {
      'one million nulls declared, one present': frame(0x0c, 0x80, 0x89, 0x7a, 0x00, 0x00),
      'array count past end': frame(0x0c, 0xfe, 0xff, 0xff, 0xff, 0x0f),
      'array count one past end': frame(0x0c, 0x06, 0x00, 0x00),
      'map count past end': frame(0x0e, 0x80, 0x89, 0x7a, 0x00, 0x00, 0x00),
      'max int64 array count': frame(0x0c, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
      'negative count past declared bytes': frame(0x0c, 0xff, 0xff, 0xff, 0xff, 0x0f, 0x00, 0x00),
      'second block count past end': frame(0x0c, 0x02, 0x00, 0x80, 0x89, 0x7a, 0x00),
      'nested count past end': frame(0x0c, 0x02, 0x0c, 0x80, 0x89, 0x7a, 0x00, 0x00),
      'negative max int64 with size in end': frame(0x0c, 0xfd, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x02, 0x00, 0x00),
    };
    for (const [name, data] of Object.entries(cases)) {
      throwsCode(() => decodeValue(data), 'avro_block_count_exceeds_input', name);
    }
  });

  test('a count exactly the remaining input passes the count check', () => {
    // Three nulls and the end marker: the count 3 is within the 4 bytes left.
    assert.deepEqual(decodeValue(frame(0x0c, 0x06, 0x00, 0x00, 0x00, 0x00)), [null, null, null]);
  });

  test('headers that cannot be read as a block count are framing errors', () => {
    const cases: Record<string, Uint8Array> = {
      'min int64 array count': frame(0x0c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
      'min int64 map count': frame(0x0e, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
      'count over 64 bits': frame(0x0c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02),
      'count over 10 bytes': frame(0x0c, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00),
      'block size over 64 bits': frame(0x0c, 0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02),
      'max int64 block size': frame(0x0c, 0x01, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x00, 0x00),
      'negative block size': frame(0x0c, 0x01, 0x01, 0x00, 0x00),
      'truncated count': frame(0x0c, 0x80),
      'block size past remaining': frame(0x0c, 0x01, 0x14, 0x00, 0x00),
      'declared size disagrees with the items': frame(0x0c, 0x03, 0x02, 0x00, 0x00, 0x00),
      'negative length': frame(0x0a, 0x01),
      'length past remaining': frame(0x08, 0x04, 0x00),
    };
    for (const [name, data] of Object.entries(cases)) {
      throwsCode(() => decodeValue(data), 'invalid_payload_framing', name);
    }
  });

  test('negative block counts carry a byte size, as the Avro specification allows', () => {
    // A map in two blocks: one sized block (count -1, 4 bytes) and one plain block.
    const sized = frame(0x0e, 0x01, 0x08, 0x02, 'b', 0x04, 0x02, 0x02, 0x02, 'a', 0x04, 0x04, 0x00);
    assert.deepEqual(decodeValue(sized), { a: 2, b: 1 });
    // An array block of two nulls declared as 2 bytes.
    assert.deepEqual(decodeValue(frame(0x0c, 0x03, 0x04, 0x00, 0x00, 0x00)), [null, null]);
  });
});

describe('depth limit', () => {
  test('the default limit admits 1,024 levels and refuses 1,025', () => {
    const deepest = decodeValue(nestedArrayFrame(MAX_DEPTH));
    let level: unknown = deepest;
    let depth = 0;
    while (Array.isArray(level)) {
      level = level[0];
      depth++;
    }
    assert.equal(depth, MAX_DEPTH);
    assert.equal(level, null);
    throwsCode(() => decodeValue(nestedArrayFrame(MAX_DEPTH + 1)), 'invalid_payload_framing');
    decodeValue(nestedMapFrame(MAX_DEPTH));
    throwsCode(() => decodeValue(nestedMapFrame(MAX_DEPTH + 1)), 'invalid_payload_framing');
  });

  test('a limit of 1 allows [1] but not [[1]]', () => {
    assert.deepEqual(decodeValue(encodeValue([1]), { maxDepth: 1 }), [1]);
    assert.equal(decodeValue(encodeValue(1), { maxDepth: 1 }), 1);
    throwsCode(() => decodeValue(encodeValue([[1]]), { maxDepth: 1 }), 'invalid_payload_framing');
    throwsCode(() => decodeValue(encodeValue({ a: {} }), { maxDepth: 1 }), 'invalid_payload_framing');
  });

  test('the Server bound of 64 admits 64 levels and refuses 65', () => {
    decodeValue(nestedArrayFrame(64), { maxDepth: 64 });
    throwsCode(() => decodeValue(nestedArrayFrame(65), { maxDepth: 64 }), 'invalid_payload_framing');
    decodeValue(nestedMapFrame(2), { maxDepth: 2 });
    throwsCode(() => decodeValue(nestedMapFrame(2), { maxDepth: 1 }), 'invalid_payload_framing');
  });

  test('the limit cannot be raised past 1,024', () => {
    throwsCode(() => decodeValue(nestedArrayFrame(MAX_DEPTH + 1), { maxDepth: 2 * MAX_DEPTH }), 'invalid_payload_framing');
  });

  test('decoding and encoding use the same stack at 1,024 levels as at one', () => {
    // Find how deep the call stack can already be while a one-level payload
    // still decodes, then decode the 1,024-level payload there. A codec that
    // recursed once per level would need a thousand more frames.
    const shallow = [nestedArrayFrame(1), nestedMapFrame(1)] as const;
    const deep = [nestedArrayFrame(MAX_DEPTH), nestedMapFrame(MAX_DEPTH)] as const;
    const shallowValue = decodeValue(shallow[0]);
    const deepValue = decodeValue(deep[0]);
    const work = (frames: readonly [Uint8Array, Uint8Array], value: unknown) => () => {
      decodeValue(frames[0]);
      decodeValue(frames[1]);
      encodeValue(value);
    };
    const atDepth = (n: number, action: () => void): boolean => {
      const descend = (left: number): void => {
        if (left > 0) {
          descend(left - 1);
        } else {
          action();
        }
      };
      try {
        descend(n);
        return true;
      } catch (error) {
        if (error instanceof RangeError) {
          return false;
        }
        throw error;
      }
    };
    // Warm both paths up so they run at the same tier as below.
    for (let i = 0; i < 200; i++) {
      work(shallow, shallowValue)();
      work(deep, deepValue)();
    }
    let low = 0;
    let high = 1;
    while (atDepth(high, work(shallow, shallowValue))) {
      low = high;
      high *= 2;
    }
    while (high - low > 1) {
      const middle = Math.floor((low + high) / 2);
      if (atDepth(middle, work(shallow, shallowValue))) {
        low = middle;
      } else {
        high = middle;
      }
    }
    assert.ok(low > 1000, `the stack holds only ${low} frames`);
    // The margin absorbs JIT tiering noise in the probe's own frames, which
    // was more than 64 frames on a loaded CI runner. 512 probe frames are
    // still half the 1,024 decoder frames a recursive decoder would need, and
    // each of those is larger than a probe frame.
    const margin = 512;
    assert.ok(atDepth(low - margin, work(deep, deepValue)), `the 1,024-level payload overflowed at depth ${low - margin}`);
  });

  test('the encoder writes 1,024 levels and refuses 1,025', () => {
    let value: unknown = null;
    for (let i = 0; i < MAX_DEPTH; i++) {
      value = [value];
    }
    const encoded = encodeValue(value);
    assert.deepEqual(encoded, nestedArrayFrame(MAX_DEPTH));
    throwsCode(() => encodeValue([value]), 'unsupported_value_type');
    throwsCode(() => encodeValue({ k: value }), 'unsupported_value_type');
  });
});
