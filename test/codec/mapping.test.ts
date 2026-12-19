// Every TypeScript row of the mapping table and every refusal code in
// docs/architecture/polyglot-codec-roundtrip.md (durable-workflow/workflow).

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  AvroDouble,
  avroDouble,
  CodecError,
  decodePayload,
  decodeValue,
  encodePayload,
  encodeValue,
} from '../../src/index.ts';
import { frame, hex, throwsCode } from './helpers.ts';

/** The datum bytes of `value`'s frame, as hex. */
function datum(value: unknown): string {
  return hex(encodeValue(value).subarray(10));
}

function roundTrip(value: unknown): unknown {
  return decodeValue(encodeValue(value));
}

const branch = (value: unknown): number => encodeValue(value)[10]!;
const LONG = 0x04;
const DOUBLE = 0x06;

describe('null', () => {
  test('null and a top-level undefined encode as the null branch', () => {
    assert.equal(datum(null), '00');
    assert.equal(datum(undefined), '00');
  });

  test('decoding yields null, never undefined', () => {
    assert.equal(decodeValue(frame(0x00)), null);
    assert.equal(roundTrip(undefined), null);
  });
});

describe('boolean', () => {
  test('primitive booleans select BooleanValue', () => {
    assert.equal(datum(true), '0201');
    assert.equal(datum(false), '0200');
    assert.equal(roundTrip(true), true);
  });

  test('an invalid boolean byte is malformed', () => {
    throwsCode(() => decodeValue(frame(0x02, 0x02)), 'invalid_payload_framing');
  });
});

describe('integer and double numbers', () => {
  test('safe integers select LongValue and round-trip as numbers', () => {
    for (const n of [0, 1, -1, 63, -64, 64, 2 ** 31, -(2 ** 31), 2 ** 40, Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER]) {
      assert.equal(branch(n), LONG, `${n}`);
      assert.equal(roundTrip(n), n);
    }
    assert.equal(datum(7), '040e');
    assert.equal(datum(-1), '0401');
  });

  test('-0 selects DoubleValue and keeps its sign', () => {
    assert.equal(datum(-0), '060000000000000080');
    assert.ok(Object.is(roundTrip(-0), -0));
    assert.ok(Object.is(roundTrip(0), 0));
    assert.equal(branch(0), LONG);
  });

  test('integral numbers outside ±(2^53−1) select DoubleValue', () => {
    for (const n of [2 ** 53, -(2 ** 53), 2 ** 60, 1e21, Number.MAX_VALUE]) {
      assert.equal(branch(n), DOUBLE, `${n}`);
      assert.equal(roundTrip(n), n);
    }
    assert.equal(datum(2 ** 60), '06000000000000b043');
  });

  test('fractional numbers select DoubleValue', () => {
    for (const n of [1.5, -2.25, Number.MIN_VALUE, 0.1]) {
      assert.equal(branch(n), DOUBLE);
      assert.equal(roundTrip(n), n);
    }
  });

  test('NaN and either infinity are refused with non_finite_float', () => {
    for (const n of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      throwsCode(() => encodeValue(n), 'non_finite_float');
      throwsCode(() => encodeValue({ nested: [n] }), 'non_finite_float');
    }
  });

  test('avroDouble selects DoubleValue for an integral number', () => {
    assert.equal(datum(avroDouble(7)), '060000000000001c40');
    assert.equal(datum([avroDouble(2 ** 31)]), '0c0206000000000000e04100');
    assert.equal(roundTrip(avroDouble(7)), 7);
    assert.ok(Object.is(roundTrip(avroDouble(-0)), -0));
    assert.equal(avroDouble(7).value, 7);
    assert.ok(avroDouble(7) instanceof AvroDouble);
    assert.ok(Object.isFrozen(avroDouble(7)));
  });

  test('avroDouble refuses non-finite and non-number input', () => {
    throwsCode(() => avroDouble(Number.NaN), 'non_finite_float');
    throwsCode(() => avroDouble(Number.POSITIVE_INFINITY), 'non_finite_float');
    throwsCode(() => avroDouble('7' as unknown as number), 'unsupported_value_type');
  });

  test('only avroDouble() values select DoubleValue for integral numbers', () => {
    const fake = Object.create(AvroDouble.prototype) as object;
    throwsCode(() => encodeValue(fake), 'unsupported_value_type');
    assert.equal(branch({ value: 7 }), 0x0e);
  });
});

describe('bigint', () => {
  test('bigints in the signed 64-bit range select LongValue', () => {
    assert.equal(datum(0n), '0400');
    assert.equal(datum(7n), '040e');
    assert.equal(datum(-(2n ** 63n)), '04ffffffffffffffffff01');
    assert.equal(datum(2n ** 63n - 1n), '04feffffffffffffffff01');
    assert.equal(datum(BigInt(Number.MAX_SAFE_INTEGER) + 2n), '048280808080808020');
  });

  test('bigints within ±(2^53−1) decode as numbers by default', () => {
    assert.equal(roundTrip(7n), 7);
    assert.equal(roundTrip(BigInt(Number.MAX_SAFE_INTEGER)), Number.MAX_SAFE_INTEGER);
    assert.equal(roundTrip(BigInt(Number.MIN_SAFE_INTEGER)), Number.MIN_SAFE_INTEGER);
  });

  test('larger bigints are refused with unsafe_integer by default and exact in bigint mode', () => {
    for (const n of [2n ** 53n, -(2n ** 53n), 2n ** 53n + 1n, 2n ** 63n - 1n, -(2n ** 63n)]) {
      throwsCode(() => roundTrip(n), 'unsafe_integer');
      assert.equal(decodeValue(encodeValue(n), { longs: 'bigint' }), n);
    }
  });

  test('bigints outside the signed 64-bit range are refused with integer_overflow', () => {
    throwsCode(() => encodeValue(2n ** 63n), 'integer_overflow');
    throwsCode(() => encodeValue(-(2n ** 63n) - 1n), 'integer_overflow');
    throwsCode(() => encodeValue({ id: 2n ** 64n }), 'integer_overflow');
  });

  test('bigint mode makes every LongValue a bigint and leaves doubles as numbers', () => {
    const decoded = decodeValue(encodeValue({ zero: 0, seven: 7, list: [1, 2.5, -0], big: 2n ** 62n }), { longs: 'bigint' });
    assert.deepEqual(decoded, { big: 2n ** 62n, list: [1n, 2.5, -0], seven: 7n, zero: 0n });
  });

  test('number mode never yields a bigint and never rounds', () => {
    const decoded = decodeValue(encodeValue([Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER, 0]));
    assert.deepEqual(decoded, [Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER, 0]);
    throwsCode(() => decodeValue(encodeValue([1, 2n ** 53n])), 'unsafe_integer');
  });

  test('the long mode must be number or bigint', () => {
    assert.throws(() => decodeValue(frame(0x00), { longs: 'string' as 'number' }), RangeError);
  });
});

describe('string', () => {
  test('well-formed strings select StringValue', () => {
    for (const s of ['', 'a', 'héllo', '世界', '😀', '\u0000', '﻿bom', 'x'.repeat(100), 'é'.repeat(100)]) {
      assert.equal(branch(s), 0x0a);
      assert.equal(roundTrip(s), s);
    }
    assert.equal(datum('héllo'), '0a0c68c3a96c6c6f');
  });

  test('a leading byte order mark is kept, not stripped', () => {
    assert.equal(datum('﻿'), '0a06efbbbf');
    assert.equal(decodeValue(frame(0x0a, 0x06, 0xef, 0xbb, 0xbf)), '﻿');
  });

  test('lone surrogates are refused with invalid_utf8_string', () => {
    for (const s of ['\uD800', '\uDC00', 'a\uD83D', '\uDE00b', '\uDE00\uD83D']) {
      throwsCode(() => encodeValue(s), 'invalid_utf8_string');
      throwsCode(() => encodeValue([s]), 'invalid_utf8_string');
    }
  });

  test('decoding invalid UTF-8 fails instead of substituting U+FFFD', () => {
    for (const bad of [[0xff], [0xc3], [0xed, 0xa0, 0x80], [0xc0, 0x80], [0xf4, 0x90, 0x80, 0x80]]) {
      throwsCode(() => decodeValue(frame(0x0a, bad.length * 2, ...bad)), 'invalid_payload_framing');
    }
    const long = new Array(100).fill(0x61);
    long[99] = 0xff;
    throwsCode(() => decodeValue(frame(0x0a, 0xc8, 0x01, ...long)), 'invalid_payload_framing');
  });
});

describe('bytes', () => {
  test('a Uint8Array selects BytesValue and decodes to a plain Uint8Array', () => {
    assert.equal(datum(Uint8Array.of(0, 0xff)), '080400ff');
    assert.equal(datum(new Uint8Array(0)), '0800');
    const decoded = roundTrip(Uint8Array.of(1, 2, 3));
    assert.equal(Object.getPrototypeOf(decoded), Uint8Array.prototype);
    assert.deepEqual(decoded, Uint8Array.of(1, 2, 3));
  });

  test('a Node.js Buffer encodes as bytes and decodes to a Uint8Array, never a Buffer', () => {
    const buffer = Buffer.from([9, 8, 7]);
    assert.equal(datum(buffer), '0806090807');
    const decoded = roundTrip(buffer);
    assert.ok(!Buffer.isBuffer(decoded));
    assert.equal(Object.getPrototypeOf(decoded), Uint8Array.prototype);
    assert.deepEqual(decoded, Uint8Array.of(9, 8, 7));
  });

  test('a frame given as a Buffer still decodes bytes to a plain Uint8Array', () => {
    const decoded = decodeValue(Buffer.from(encodeValue(Uint8Array.of(5))));
    assert.ok(!Buffer.isBuffer(decoded));
    assert.equal(Object.getPrototypeOf(decoded), Uint8Array.prototype);
  });

  test('a view encodes only its own bytes, and the decoded bytes do not alias the frame', () => {
    const backing = Uint8Array.of(1, 2, 3, 4, 5);
    assert.equal(datum(backing.subarray(1, 3)), '08040203');
    const encoded = encodeValue(Uint8Array.of(7, 7));
    const decoded = decodeValue(encoded) as Uint8Array;
    encoded.fill(0);
    assert.deepEqual(decoded, Uint8Array.of(7, 7));
  });

  test('other binary views and buffers are refused', () => {
    for (const value of [
      new Uint8ClampedArray(1),
      new Int8Array(1),
      new Uint16Array(1),
      new Float64Array(1),
      new BigInt64Array(1),
      new DataView(new ArrayBuffer(1)),
      new ArrayBuffer(1),
      new SharedArrayBuffer(1),
    ]) {
      throwsCode(() => encodeValue(value), 'unsupported_value_type', Object.prototype.toString.call(value));
    }
  });
});

describe('arrays', () => {
  test('dense arrays select ArrayValue', () => {
    assert.equal(datum([]), '0c00');
    assert.equal(datum([null, 1]), '0c0400040200');
    assert.deepEqual(roundTrip([1, 'a', [true, []], {}]), [1, 'a', [true, []], {}]);
  });

  test('arrays with holes are refused with sparse_array', () => {
    // eslint-disable-next-line no-sparse-arrays
    throwsCode(() => encodeValue([1, , 3]), 'sparse_array');
    throwsCode(() => encodeValue(new Array(3)), 'sparse_array');
    const trailing = [1, 2];
    trailing.length = 3;
    throwsCode(() => encodeValue(trailing), 'sparse_array');
    const deleted = [1, 2, 3];
    delete deleted[0];
    throwsCode(() => encodeValue({ list: deleted }), 'sparse_array');
  });

  test('arrays with an own property that is not an index are refused with sparse_array', () => {
    const named = Object.assign([1, 2], { extra: 3 });
    throwsCode(() => encodeValue(named), 'sparse_array');
    const symbolic = Object.assign([1], { [Symbol('s')]: 1 });
    throwsCode(() => encodeValue(symbolic), 'sparse_array');
    // eslint-disable-next-line no-sparse-arrays
    const holeAndExtra = Object.assign([1, , 3], { x: 1 });
    throwsCode(() => encodeValue(holeAndExtra), 'sparse_array');
  });

  test('an undefined array item is refused, not turned into null', () => {
    throwsCode(() => encodeValue([1, undefined]), 'unsupported_value_type');
  });

  test('an accessor array item is refused and not invoked', () => {
    const array = [1, 2];
    let called = false;
    Object.defineProperty(array, 1, {
      get() {
        called = true;
        return 2;
      },
      enumerable: true,
    });
    throwsCode(() => encodeValue(array), 'unsupported_value_type');
    assert.equal(called, false);
  });

  test('array subclasses are refused', () => {
    class List extends Array<number> {}
    throwsCode(() => encodeValue(List.from([1])), 'unsupported_value_type');
  });
});

describe('maps', () => {
  test('plain objects select MapValue and decode to plain objects', () => {
    assert.equal(datum({}), '0e00');
    assert.equal(datum({ a: null }), '0e0202610000');
    const decoded = roundTrip({ a: 1, b: { c: [null] } });
    assert.deepEqual(decoded, { a: 1, b: { c: [null] } });
    assert.equal(Object.getPrototypeOf(decoded), Object.prototype);
  });

  test('null-prototype objects are plain objects', () => {
    const value = Object.assign(Object.create(null) as object, { b: 2, a: 1 });
    assert.equal(datum(value), datum({ a: 1, b: 2 }));
  });

  test('Map<string, V> selects MapValue and decodes to a plain object, never a Map', () => {
    const map = new Map<string, unknown>([['z', 1], ['a', new Map([['k', 'v']])]]);
    assert.equal(datum(map), datum({ a: { k: 'v' }, z: 1 }));
    const decoded = roundTrip(map);
    assert.ok(!(decoded instanceof Map));
    assert.deepEqual(decoded, { a: { k: 'v' }, z: 1 });
    assert.equal(datum(new Map()), '0e00');
  });

  test('a Map with a key that is not a string is refused with invalid_map_key', () => {
    for (const key of [1, Symbol('k'), {}, null, true, 1n]) {
      throwsCode(() => encodeValue(new Map<unknown, unknown>([[key, 1]])), 'invalid_map_key');
    }
  });

  test('an object with a symbol-keyed own property is refused with invalid_map_key', () => {
    throwsCode(() => encodeValue({ a: 1, [Symbol('s')]: 2 }), 'invalid_map_key');
    const hidden = { a: 1 };
    Object.defineProperty(hidden, Symbol('hidden'), { value: 1, enumerable: false });
    throwsCode(() => encodeValue(hidden), 'invalid_map_key');
  });

  test('entries are written in UTF-8 key order, whatever the own key order', () => {
    // JavaScript lists integer-like keys first; UTF-8 order puts "10" before "9".
    assert.deepEqual(Object.keys({ b: 1, 10: 1, 9: 1, a: 1 }), ['9', '10', 'b', 'a']);
    assert.equal(datum({ b: 1, 10: 1, 9: 1, a: 1 }), '0e08' + '0431300402' + '02390402' + '02610402' + '02620402' + '00');
    // U+FFFF sorts before U+1F600 in UTF-8, after it in UTF-16 code units.
    assert.equal(datum({ '😀': 1, '￿': 2 }), datum(new Map([['￿', 2], ['😀', 1]])));
    assert.ok(datum({ '😀': 1, '￿': 2 }).startsWith('0e0406efbfbf'));
  });

  test('integer-like keys stay strings', () => {
    const decoded = decodeValue(encodeValue({ 0: 'zero', 1: 'one' })) as Record<string, unknown>;
    assert.deepEqual(Object.keys(decoded), ['0', '1']);
    assert.equal(decoded['0'], 'zero');
  });

  test('a __proto__ key encodes as a key and decodes as an own property', () => {
    const value = JSON.parse('{"__proto__":{"polluted":true},"a":1}') as Record<string, unknown>;
    assert.ok(Object.hasOwn(value, '__proto__'));
    const encoded = encodeValue(value);
    const decoded = decodeValue(encoded) as Record<string, unknown>;
    assert.equal(Object.getPrototypeOf(decoded), Object.prototype);
    assert.ok(Object.hasOwn(decoded, '__proto__'));
    assert.deepEqual(Object.getOwnPropertyDescriptor(decoded, '__proto__')!.value, { polluted: true });
    assert.equal((decoded as { polluted?: unknown }).polluted, undefined);
    assert.equal(({} as { polluted?: unknown }).polluted, undefined);
    assert.deepEqual(Object.keys(decoded), ['__proto__', 'a']);
  });

  test('a key repeated in one frame keeps its last value, as in Go and Rust', () => {
    const repeated = frame(0x0e, 0x04, 0x02, 'k', 0x04, 0x02, 0x02, 'k', 0x04, 0x04, 0x00);
    assert.deepEqual(decodeValue(repeated), { k: 2 });
  });

  test('map keys with lone surrogates are refused with invalid_utf8_string', () => {
    throwsCode(() => encodeValue({ '\uD800': 1 }), 'invalid_utf8_string');
    throwsCode(() => encodeValue(new Map([['\uDC00', 1]])), 'invalid_utf8_string');
    throwsCode(() => decodeValue(frame(0x0e, 0x02, 0x02, 0xff, 0x00, 0x00)), 'invalid_payload_framing');
  });

  test('an undefined property value is refused rather than dropped', () => {
    throwsCode(() => encodeValue({ a: undefined }), 'unsupported_value_type');
    throwsCode(() => encodeValue(new Map([['a', undefined]])), 'unsupported_value_type');
  });

  test('an accessor property is refused, not invoked', () => {
    let called = false;
    const value = {
      get secret() {
        called = true;
        return 1;
      },
    };
    throwsCode(() => encodeValue(value), 'unsupported_value_type');
    const setterOnly = {};
    Object.defineProperty(setterOnly, 'x', { set() {}, enumerable: true });
    throwsCode(() => encodeValue(setterOnly), 'unsupported_value_type');
    assert.equal(called, false);
  });

  test('a non-enumerable own property is refused', () => {
    const value = {};
    Object.defineProperty(value, 'hidden', { value: 1, enumerable: false });
    throwsCode(() => encodeValue(value), 'unsupported_value_type');
  });
});

describe('unsupported values', () => {
  test('class instances are refused, and toJSON and valueOf are never called', () => {
    let calls = 0;
    class Money {
      amount = 5;
      toJSON() {
        calls++;
        return this.amount;
      }
      valueOf() {
        calls++;
        return this.amount;
      }
    }
    throwsCode(() => encodeValue(new Money()), 'unsupported_value_type');
    throwsCode(() => encodeValue({ price: new Money() }), 'unsupported_value_type');
    assert.equal(calls, 0);
  });

  test('a Date is refused and its toJSON is not called', (t) => {
    const date = new Date(0);
    const toJSON = t.mock.method(date, 'toJSON');
    const toISOString = t.mock.method(date, 'toISOString');
    const valueOf = t.mock.method(date, 'valueOf');
    const error = throwsCode(() => encodeValue(date), 'unsupported_value_type');
    assert.match(error.message, /Date/);
    assert.equal(toJSON.mock.callCount(), 0);
    assert.equal(toISOString.mock.callCount(), 0);
    assert.equal(valueOf.mock.callCount(), 0);
  });

  test('own toJSON and valueOf data properties are functions, so refused, and not called', () => {
    let called = false;
    const value = {
      toJSON: () => {
        called = true;
        return 1;
      },
    };
    throwsCode(() => encodeValue(value), 'unsupported_value_type');
    assert.equal(called, false);
  });

  test('functions and symbols are refused', () => {
    throwsCode(() => encodeValue(() => 1), 'unsupported_value_type');
    throwsCode(() => encodeValue(function named() {}), 'unsupported_value_type');
    throwsCode(() => encodeValue(class {}), 'unsupported_value_type');
    throwsCode(() => encodeValue(Symbol('s')), 'unsupported_value_type');
    throwsCode(() => encodeValue({ s: Symbol.iterator }), 'unsupported_value_type');
    throwsCode(() => encodeValue([Symbol('s')]), 'unsupported_value_type');
  });

  test('other built-ins are refused', () => {
    for (const value of [
      new Set([1]),
      new WeakMap(),
      new WeakSet(),
      Promise.resolve(1),
      new Error('x'),
      /x/,
      // eslint-disable-next-line no-new-wrappers
      new String('x'),
      // eslint-disable-next-line no-new-wrappers
      new Number(1),
      // eslint-disable-next-line no-new-wrappers
      new Boolean(true),
      Object(1n),
      Object(Symbol('s')),
      new URL('https://example.com/'),
      new Date(0),
      new (class extends Map {})(),
      Object.create({}),
      globalThis,
    ]) {
      throwsCode(() => encodeValue(value), 'unsupported_value_type', Object.prototype.toString.call(value));
    }
  });

  test('a Proxy runs none of the traps that read values or call code', () => {
    const calls: string[] = [];
    const handler: ProxyHandler<object> = {};
    for (const trap of ['get', 'set', 'has', 'apply', 'construct', 'defineProperty', 'deleteProperty'] as const) {
      handler[trap] = () => {
        calls.push(trap);
        throw new Error(`${trap} trap invoked`);
      };
    }
    const proxy = new Proxy({ a: 1, b: [2] }, handler);
    assert.equal(datum(proxy), datum({ a: 1, b: [2] }));
    const arrayProxy = new Proxy([1, 2], handler);
    assert.equal(datum(arrayProxy), datum([1, 2]));
    assert.deepEqual(calls, []);
  });

  test('a Proxy that reports a class prototype is refused without its get trap running', () => {
    let gets = 0;
    const proxy = new Proxy(new Date(0), {
      get() {
        gets++;
        return undefined;
      },
    });
    throwsCode(() => encodeValue(proxy), 'unsupported_value_type');
    assert.equal(gets, 0);
  });

  test('a Proxy that reports an accessor is refused, not invoked', () => {
    let called = false;
    const proxy = new Proxy(
      {},
      {
        ownKeys: () => ['x'],
        getOwnPropertyDescriptor: () => ({
          get() {
            called = true;
            return 1;
          },
          enumerable: true,
          configurable: true,
        }),
      },
    );
    throwsCode(() => encodeValue(proxy), 'unsupported_value_type');
    assert.equal(called, false);
  });

  test('a getter on Object.prototype is never reached', () => {
    let called = false;
    Object.defineProperty(Object.prototype, 'inherited', {
      get() {
        called = true;
        return 1;
      },
      configurable: true,
    });
    try {
      assert.equal(datum({ a: 1 }), datum(new Map([['a', 1]])));
    } finally {
      delete (Object.prototype as { inherited?: unknown }).inherited;
    }
    assert.equal(called, false);
  });
});

describe('cycles and shared references', () => {
  test('a value that contains itself is refused with cyclic_value', () => {
    const object: Record<string, unknown> = { a: 1 };
    object.self = object;
    throwsCode(() => encodeValue(object), 'cyclic_value');
    const array: unknown[] = [1];
    array.push([array]);
    throwsCode(() => encodeValue(array), 'cyclic_value');
    const map = new Map<string, unknown>();
    map.set('me', { inner: map });
    throwsCode(() => encodeValue(map), 'cyclic_value');
  });

  test('an acyclic object reached twice is encoded twice and decodes to two objects', () => {
    const shared = { n: 1 };
    const value = { left: shared, right: shared, list: [shared, shared] };
    assert.equal(datum(value), datum({ left: { n: 1 }, list: [{ n: 1 }, { n: 1 }], right: { n: 1 } }));
    const decoded = roundTrip(value) as { left: object; right: object; list: object[] };
    assert.deepEqual(decoded.left, decoded.right);
    assert.notEqual(decoded.left, decoded.right);
    assert.notEqual(decoded.list[0], decoded.list[1]);
  });

  test('shared Uint8Array and avroDouble values are encoded at each use', () => {
    const bytes = Uint8Array.of(1);
    const double = avroDouble(1);
    assert.deepEqual(roundTrip([bytes, bytes, double, double]), [Uint8Array.of(1), Uint8Array.of(1), 1, 1]);
  });
});

describe('errors', () => {
  test('a CodecError names the code and the path of the failing element', () => {
    const error = throwsCode(() => encodeValue({ a: [1, { b: Number.NaN }] }), 'non_finite_float');
    assert.equal(error.path, '.a[1].b');
    assert.ok(error instanceof Error);
    assert.equal(error.name, 'CodecError');
    assert.match(error.message, /^non_finite_float: \.a\[1\]\.b: /);
    assert.equal(throwsCode(() => encodeValue({ m: new Map([['k', [undefined]]]) }), 'unsupported_value_type').path, '.m.k[0]');
    assert.equal(throwsCode(() => encodeValue(Number.NaN), 'non_finite_float').path, '');
  });

  test('decode errors are CodecErrors too', () => {
    const error = throwsCode(() => decodeValue(new Uint8Array(0)), 'invalid_payload_framing');
    assert.ok(error instanceof CodecError);
    assert.throws(() => decodeValue('wwE=' as unknown as Uint8Array), TypeError);
  });

  test('a protected Value frame is refused with payload_envelope_unsupported', () => {
    const protectedFrame = Uint8Array.of(0xc3, 0x01, 0x0b, 0xa7, 0x0c, 0x3f, 0xd6, 0xc3, 0x11, 0xca, 0x00);
    throwsCode(() => decodeValue(protectedFrame), 'payload_envelope_unsupported');
  });
});

describe('payload helpers', () => {
  test('encodePayload and decodePayload carry the frame as strict base64', () => {
    const value = { id: 'order-1', lines: [{ qty: 2, price: 9.5 }], digest: Uint8Array.of(0xab) };
    const blob = encodePayload(value);
    assert.equal(blob, Buffer.from(encodeValue(value)).toString('base64'));
    assert.deepEqual(decodePayload(blob), { digest: Uint8Array.of(0xab), id: 'order-1', lines: [{ price: 9.5, qty: 2 }] });
  });

  test('decodePayload refuses text that is not strict base64', () => {
    const blob = encodePayload(null);
    for (const bad of ['', ' ' + blob, blob + '\n', blob.slice(0, -1), blob.replace('/', '_'), 'wwHioz3_VYAiNwA=']) {
      throwsCode(() => decodePayload(bad), 'invalid_payload_framing', JSON.stringify(bad));
    }
  });
});

describe('values that cannot be inspected', () => {
  test('a revoked Proxy and a throwing trap are refused with unsupported_value_type', () => {
    const { proxy, revoke } = Proxy.revocable({}, {});
    revoke();
    throwsCode(() => encodeValue({ p: proxy }), 'unsupported_value_type');
    const failure = new Error('trap failed');
    const throwing = new Proxy(
      {},
      {
        ownKeys() {
          throw failure;
        },
      },
    );
    const error = throwsCode(() => encodeValue([throwing]), 'unsupported_value_type');
    assert.equal(error.cause, failure);
    assert.equal(error.path, '[0]');
  });
});
