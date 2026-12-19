// Avro JSON against the Server's shared vectors
// (durable-workflow/server tests/Fixtures/Codec/avro-json-value-v2.json), with
// the cases Go's internal/avrojson/codec_test.go checks.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  AVRO_JSON_MAX_DEPTH,
  AVRO_JSON_MAX_VALUES,
  avroDouble,
  avroJsonToFrame,
  avroJsonToPayload,
  decodeAvroJson,
  decodePayload,
  encodePayload,
  payloadToAvroJson,
} from '../../src/index.ts';
import type { AvroJsonErrorCode, CodecErrorCode } from '../../src/index.ts';
import { base64, fixture, frame, fromBase64, throwsCode } from './helpers.ts';

interface Vectors {
  fixture_schema: string;
  protocol: { codec: string; fingerprint: string };
  valid: { id: string; avro_json: string; wire_base64: string }[];
  invalid: { id: string; avro_json: string; error: AvroJsonErrorCode }[];
}

const vectors = fixture<Vectors>('avro-json-value-v2.json');

/** Valid vectors whose map members are not in UTF-8 key order, and the vector with the same Value in key order. */
const memberOrder: Record<string, string> = {
  'nested-map-reversed': 'nested-map-alternate-spelling',
  'map-member-order-kept': 'map-sorted-members',
};

const wireOf = (id: string): string => vectors.valid.find((v) => v.id === id)!.wire_base64;

function nested(levels: number): unknown {
  let value: unknown = null;
  for (let i = 0; i < levels; i++) {
    value = [value];
  }
  return value;
}

test('the vectors are the v2 Server parity set', () => {
  assert.equal(vectors.fixture_schema, 'durable-workflow.server-parity-avro-json-value/v2');
  assert.deepEqual(vectors.protocol, { codec: 'avro', fingerprint: 'e2a33dff55802237' });
  assert.equal(vectors.invalid.length, 40);
});

describe('valid vectors', () => {
  for (const vector of vectors.valid) {
    test(`${vector.id} converts both ways byte for byte`, () => {
      // Avro JSON text -> the exact wire bytes, as the Server reads it.
      assert.equal(avroJsonToPayload(vector.avro_json), vector.wire_base64);
      assert.equal(avroJsonToPayload(new TextEncoder().encode(vector.avro_json)), vector.wire_base64);
      assert.deepEqual(avroJsonToFrame(vector.avro_json), fromBase64(vector.wire_base64));
      // Wire bytes -> an ASCII datum in the frame's member order, which reads back to the same bytes.
      const datum = payloadToAvroJson(vector.wire_base64);
      assert.match(datum, /^[\x20-\x7e]*$/);
      assert.equal(avroJsonToPayload(datum), vector.wire_base64);
      assert.deepEqual(decodeAvroJson(datum, { longs: 'bigint' }), decodeAvroJson(vector.avro_json, { longs: 'bigint' }));
    });

    test(`${vector.id} decodes to the same value as its wire bytes`, () => {
      const value = decodePayload(vector.wire_base64, { longs: 'bigint' });
      assert.deepEqual(decodeAvroJson(vector.avro_json, { longs: 'bigint' }), value);
      // The binary encoder writes UTF-8 key order, which is the vector's bytes
      // unless the vector pins another member order.
      const sorted = memberOrder[vector.id];
      const want = sorted === undefined ? vector.wire_base64 : wireOf(sorted);
      if (sorted !== undefined) {
        assert.notEqual(want, vector.wire_base64);
      }
      const reencoded = encodePayload(value);
      if (vector.id.startsWith('double-')) {
        // An integral double decodes to a number that encodes as LongValue
        // unless it goes through avroDouble.
        assert.equal(encodePayload(avroDouble(value as number)), want);
      } else {
        assert.equal(reencoded, want);
      }
    });
  }

  test('decodeAvroJson applies the binary long mode', () => {
    assert.equal(decodeAvroJson(vectors.valid.find((v) => v.id === 'long-seven')!.avro_json), 7);
    assert.equal(decodeAvroJson(vectors.valid.find((v) => v.id === 'long-seven')!.avro_json, { longs: 'bigint' }), 7n);
    throwsCode(() => decodeAvroJson(vectors.valid.find((v) => v.id === 'long-at-2-to-53')!.avro_json), 'unsafe_integer');
    assert.equal(decodeAvroJson(vectors.valid.find((v) => v.id === 'long-below-2-to-53')!.avro_json), Number.MAX_SAFE_INTEGER);
  });
});

describe('invalid vectors', () => {
  for (const vector of vectors.invalid) {
    test(`${vector.id} is refused with ${vector.error}`, () => {
      throwsCode(() => avroJsonToPayload(vector.avro_json), vector.error);
      throwsCode(() => avroJsonToFrame(new TextEncoder().encode(vector.avro_json)), vector.error);
      throwsCode(() => decodeAvroJson(vector.avro_json), vector.error);
    });
  }
});

describe('the Server bounds', () => {
  test('64 levels convert both ways; 65 are refused with depth_limit', () => {
    assert.equal(AVRO_JSON_MAX_DEPTH, 64);
    const deepest = payloadToAvroJson(encodePayload(nested(AVRO_JSON_MAX_DEPTH)));
    assert.equal(avroJsonToPayload(deepest), encodePayload(nested(AVRO_JSON_MAX_DEPTH)));
    throwsCode(() => payloadToAvroJson(encodePayload(nested(AVRO_JSON_MAX_DEPTH + 1))), 'depth_limit');
    const deeper = `{"value":{"durable_workflow.protocol.ArrayValue":{"items":[${deepest}]}}}`;
    throwsCode(() => avroJsonToPayload(deeper), 'depth_limit');
  });

  test('a datum nested far past the bound is refused without deep recursion', () => {
    const open = '{"value":{"durable_workflow.protocol.ArrayValue":{"items":['.repeat(100_000);
    throwsCode(() => avroJsonToPayload(open), 'depth_limit');
  });

  test('16,384 values convert; 16,385 are refused with value_limit', () => {
    assert.equal(AVRO_JSON_MAX_VALUES, 16_384);
    const nulls = (n: number) => new Array<null>(n).fill(null);
    payloadToAvroJson(encodePayload(nulls(AVRO_JSON_MAX_VALUES - 1)));
    throwsCode(() => payloadToAvroJson(encodePayload(nulls(AVRO_JSON_MAX_VALUES))), 'value_limit');
    const item = '{"value":null}';
    const text = (n: number) => `{"value":{"durable_workflow.protocol.ArrayValue":{"items":[${new Array(n).fill(item).join(',')}]}}}`;
    assert.equal(avroJsonToPayload(text(AVRO_JSON_MAX_VALUES - 1)), encodePayload(nulls(AVRO_JSON_MAX_VALUES - 1)));
    throwsCode(() => avroJsonToPayload(text(AVRO_JSON_MAX_VALUES)), 'value_limit');
  });

  test('maxPayloadBytes bounds the datum text and the base64 frame', () => {
    throwsCode(() => avroJsonToPayload('{"value":null}', { maxPayloadBytes: 8 }), 'input_size');
    // The 14-byte datum's base64 frame is 16 bytes.
    throwsCode(() => avroJsonToPayload('{"value":null}', { maxPayloadBytes: 14 }), 'output_size');
    assert.equal(avroJsonToPayload('{"value":null}', { maxPayloadBytes: 16 }), 'wwHioz3/VYAiNwA=');
    // The limit counts UTF-8 bytes, not UTF-16 code units.
    const text = '{"value":{"durable_workflow.protocol.StringValue":{"string":"é"}}}';
    throwsCode(() => avroJsonToFrame(text, { maxPayloadBytes: text.length }), 'input_size');
    avroJsonToFrame(text, { maxPayloadBytes: text.length + 1 });
  });
});

describe('member order', () => {
  test('maps keep their member order both ways, at every depth', () => {
    const reordered =
      '{"value":{"durable_workflow.protocol.MapValue":{"entries":{' +
      '"😀":{"value":{"durable_workflow.protocol.StringValue":{"string":"<&>"}}},' +
      '"é":{"value":{"durable_workflow.protocol.LongValue":{"long":1}}},' +
      '"b":{"value":{"durable_workflow.protocol.ArrayValue":{"items":[{"value":null},{"value":{"durable_workflow.protocol.MapValue":{"entries":{' +
      '"z":{"value":null},"y":{"value":null}}}}}]}}},' +
      '"a":{"value":{"durable_workflow.protocol.BytesValue":{"bytes":"\\u0000ÿ"}}},' +
      '"01":{"value":{"durable_workflow.protocol.DoubleValue":{"double":25e-1}}}}}}}';
    const blob = avroJsonToPayload(reordered);
    const text = new TextDecoder().decode(fromBase64(blob));
    let at = 0;
    for (const key of ['😀', 'é', 'b', 'z', 'y', 'a', '01']) {
      const next = text.indexOf(key, at);
      assert.ok(next >= 0, `the frame lacks ${key} after offset ${at}`);
      at = next + key.length;
    }
    const value = { 'é': 1, b: [null, { z: null, y: null }], '01': avroDouble(2.5), a: Uint8Array.of(0, 0xff), '😀': '<&>' };
    assert.deepEqual(decodePayload(blob), decodePayload(encodePayload(value)));
    assert.notEqual(blob, encodePayload(value));
    const datum = payloadToAvroJson(blob);
    assert.equal(avroJsonToPayload(datum), blob);
  });

  test('a sorted binary frame writes a datum in UTF-8 key order', () => {
    const value = { 'é': 1, b: [null, {}], '01': 2.5, a: Uint8Array.of(0, 0xff), '😀': '<&>' };
    assert.equal(
      payloadToAvroJson(encodePayload(value)),
      '{"value":{"durable_workflow.protocol.MapValue":{"entries":{' +
        '"01":{"value":{"durable_workflow.protocol.DoubleValue":{"double":2.5}}},' +
        '"a":{"value":{"durable_workflow.protocol.BytesValue":{"bytes":"\\u0000\\u00ff"}}},' +
        '"b":{"value":{"durable_workflow.protocol.ArrayValue":{"items":[{"value":null},{"value":{"durable_workflow.protocol.MapValue":{"entries":{}}}}]}}},' +
        '"\\u00e9":{"value":{"durable_workflow.protocol.LongValue":{"long":1}}},' +
        '"\\ud83d\\ude00":{"value":{"durable_workflow.protocol.StringValue":{"string":"<&>"}}}}}}}',
    );
  });

  test('a frame that repeats a map key stays binary', () => {
    const repeated = base64(frame(0x0e, 0x04, 0x02, 'a', 0x00, 0x02, 'a', 0x00, 0x00));
    assert.deepEqual(decodePayload(repeated), { a: null });
    throwsCode(() => payloadToAvroJson(repeated), 'duplicate_map_key');
  });

  test('frames with sized blocks convert', () => {
    const sized = base64(frame(0x0e, 0x01, 0x08, 0x02, 'b', 0x04, 0x02, 0x02, 0x02, 'a', 0x04, 0x04, 0x00));
    const want = vectors.valid.find((v) => v.id === 'map-member-order-kept')!;
    assert.equal(payloadToAvroJson(sized), want.avro_json);
    assert.equal(avroJsonToPayload(payloadToAvroJson(sized)), want.wire_base64);
  });
});

describe('values', () => {
  test('doubles keep their bits', () => {
    for (const f of [0, -0, 7, -1.25, 1e21, 1e-7, Number.MAX_VALUE, Number.MIN_VALUE, 1234567, 0.1, 2 ** 60]) {
      const blob = encodePayload(avroDouble(f));
      const datum = payloadToAvroJson(blob);
      assert.equal(avroJsonToPayload(datum), blob, `${f}: ${datum}`);
    }
    assert.match(payloadToAvroJson(encodePayload(avroDouble(7))), /"double":7\.0\}/);
    assert.match(payloadToAvroJson(encodePayload(-0)), /"double":-0\.0\}/);
  });

  test('an underflow reads as a signed zero, as the Server does', () => {
    const blob = avroJsonToPayload('{"value":{"durable_workflow.protocol.DoubleValue":{"double":-1e-400}}}');
    assert.equal(blob, encodePayload(-0));
  });

  test('longs stay exact past 2^53', () => {
    const datum = payloadToAvroJson(encodePayload(2n ** 63n - 1n));
    assert.equal(datum, '{"value":{"durable_workflow.protocol.LongValue":{"long":9223372036854775807}}}');
  });

  test('string escapes', () => {
    const text = '"\\"\\\\\\/\\b\\f\\n\\r\\t\\u0041\\u00e9\\uD83D\\uDE00"';
    const datum = `{"value":{"durable_workflow.protocol.StringValue":{"string":${text}}}}`;
    assert.equal(avroJsonToPayload(datum), encodePayload('"\\/\b\f\n\r\tAé😀'));
    for (const bad of ['"\\x"', '"\\u12"', '"\\ud800A"', '"\\ud800x"', '"\\ud800\\u0041"', '"\\udc00"', '"open', '"\\']) {
      throwsCode(() => avroJsonToPayload(`{"value":{"durable_workflow.protocol.StringValue":{"string":${bad}}}}`), 'invalid_datum', bad);
    }
  });

  test('control characters and non-ASCII text are escaped when written', () => {
    const datum = payloadToAvroJson(encodePayload('\u0000\u0008\u007f\u0080 "\\'));
    assert.equal(datum, '{"value":{"durable_workflow.protocol.StringValue":{"string":"\\u0000\\u0008\\u007f\\u0080 \\"\\\\"}}}');
  });

  test('text that is not well-formed is refused with invalid_datum', () => {
    const wrap = (s: string) => `{"value":{"durable_workflow.protocol.StringValue":{"string":"${s}"}}}`;
    // A raw lone surrogate in a JavaScript string, which TextEncoder would replace.
    throwsCode(() => avroJsonToPayload(wrap('\uD800')), 'invalid_datum');
    // Invalid UTF-8 bytes inside a string.
    const bytes = new TextEncoder().encode(wrap('_'));
    bytes[bytes.indexOf(0x5f)] = 0xff;
    throwsCode(() => avroJsonToPayload(bytes), 'invalid_datum');
    // A byte order mark is not JSON whitespace.
    throwsCode(() => avroJsonToPayload('﻿{"value":null}'), 'invalid_datum');
    throwsCode(() => avroJsonToPayload(Uint8Array.of(0xef, 0xbb, 0xbf, ...new TextEncoder().encode('{"value":null}'))), 'invalid_datum');
  });

  test('a datum must be a string or bytes', () => {
    assert.throws(() => avroJsonToPayload({} as unknown as string), TypeError);
  });
});

describe('frames that are not one plain Value', () => {
  test('binary refusals pass through with the binary codes', () => {
    const cases: [string, CodecErrorCode][] = [
      ['', 'invalid_payload_framing'],
      ['not base64', 'invalid_payload_framing'],
      [encodePayload(1.5).slice(0, -4), 'invalid_payload_framing'],
      [base64(frame(0x06, 0, 0, 0, 0, 0, 0, 0xf8, 0x7f)), 'invalid_payload_framing'],
      [base64(Uint8Array.of(0xc3, 0x01, 0x0b, 0xa7, 0x0c, 0x3f, 0xd6, 0xc3, 0x11, 0xca, 0x00)), 'payload_envelope_unsupported'],
      ['wwEdoz3/VYAiNwA=', 'unsupported_payload_schema'],
    ];
    for (const [blob, code] of cases) {
      throwsCode(() => payloadToAvroJson(blob), code, blob);
    }
  });
});
