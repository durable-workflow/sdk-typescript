// The shared payload fixtures that are checked at the codec boundary
// (durable-workflow/.github conformance/payloads/): the Go to PHP map echo,
// the PHP and Rust empty collections, and the version 1 Avro JSON Value
// vectors. The decode-recovery fixtures need a live Server and are run
// elsewhere.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  avroJsonToPayload,
  CodecError,
  decodeArguments,
  decodePayload,
  encodeArguments,
  encodePayload,
  payloadToAvroJson,
} from '../../src/index.ts';
import { conformanceFixture, goldenCase } from './support.ts';

const HEADER_LENGTH = 10;

function datum(blob: string): Buffer {
  return Buffer.from(blob, 'base64').subarray(HEADER_LENGTH);
}

describe('go-php-map-echo-v1', () => {
  const fixture = conformanceFixture<{
    fixture_schema: string;
    id: string;
    input: { entries: Array<[string, string]> };
    expected: { avro_golden_case: string; go_result_kind: string };
  }>('payloads/go-php-map-echo-v1.json');
  const golden = goldenCase(fixture.expected.avro_golden_case);
  // TypeScript has no map[string]string; the equivalent is a string-keyed object.
  const map = Object.fromEntries(new Map(fixture.input.entries));

  test('the string-keyed object of the entries encodes to the golden map frame', () => {
    assert.equal(fixture.fixture_schema, 'durable-workflow.go-php-map-echo/v1');
    assert.equal(golden.kind, 'map');
    assert.equal(encodePayload(map), golden.wire_base64);
  });

  test('as the one activity argument, the map is the single item of the argument array', () => {
    const args = encodeArguments([map]);
    // ArrayValue (branch 6), one block of one item, the map's datum, the end block.
    assert.deepEqual(datum(args.blob), Buffer.concat([Buffer.from([0x0c, 0x02]), datum(golden.wire_base64), Buffer.from([0x00])]));
    assert.deepEqual(decodeArguments(args), [map]);
  });

  test('the echoed golden frame reads back as a map with the original string keys, not a list', () => {
    const echoed = decodePayload(golden.wire_base64);
    assert.equal(fixture.expected.go_result_kind, 'map');
    assert.ok(echoed !== null && typeof echoed === 'object' && !Array.isArray(echoed));
    assert.deepEqual(Object.entries(echoed as Record<string, unknown>).sort(), [...fixture.input.entries].sort());
  });
});

describe('php-rust-empty-collections-v1', () => {
  const fixture = conformanceFixture<{
    schema: string;
    arguments: unknown[];
    wire_base64: string;
    expected: { untyped_kinds: string[] };
    nonempty_list_as_map: { value: unknown; wire_base64: string };
  }>('payloads/php-rust-empty-collections-v1.json');

  function kind(value: unknown): string {
    return value === null ? 'null' : Array.isArray(value) ? 'list' : typeof value === 'object' ? 'map' : typeof value;
  }

  test('the positional arguments encode to the golden frame', () => {
    assert.equal(fixture.schema, 'durable-workflow.php-rust-empty-collections.v1');
    assert.equal(encodeArguments(fixture.arguments).blob, fixture.wire_base64);
  });

  test('the frame decodes untyped to the same arguments and kinds: an empty list stays a list and an empty map a map', () => {
    const decoded = decodeArguments({ codec: 'avro', blob: fixture.wire_base64 });
    assert.deepEqual(decoded, fixture.arguments);
    assert.deepEqual(decoded.map(kind), fixture.expected.untyped_kinds);
    // The keys "042" and "42" stay distinct strings.
    assert.deepEqual(Object.keys(decoded[3] as object).sort(), ['042', '42']);
  });

  test('interchanging the empty list, the empty map and null changes the frame', () => {
    const [list, map, none, ...rest] = fixture.arguments;
    for (const swapped of [
      [map, list, none, ...rest],
      [none, map, list, ...rest],
      [list, none, map, ...rest],
    ]) {
      assert.notEqual(encodeArguments(swapped).blob, fixture.wire_base64);
    }
  });

  test('a nonempty list is a list on the wire and reads back as a list', () => {
    // Rust refuses it where it binds a map; TypeScript has no typed map binding and reads the list.
    assert.equal(encodePayload(fixture.nonempty_list_as_map.value), fixture.nonempty_list_as_map.wire_base64);
    assert.deepEqual(decodePayload(fixture.nonempty_list_as_map.wire_base64), fixture.nonempty_list_as_map.value);
  });
});

describe('avro-json-value-v1', () => {
  interface Vectors {
    fixture_schema: string;
    protocol: { codec: string; fingerprint: string };
    valid: Array<{ id: string; avro_json: string; wire_base64: string }>;
    invalid: Array<{ id: string; avro_json: string; error: string }>;
  }
  const v1 = conformanceFixture<Vectors>('payloads/avro-json-value-v1.json');
  const v2 = conformanceFixture<Vectors>('codec/avro-json-value-v2.json');
  // Version 2 (Native 3.57.0, Server #1794) keeps an Avro JSON map's member
  // order in the binary frame; version 1 sorted it. This one case's bytes
  // differ, and every SDK compares it by decoded value.
  const SORTED_IN_V1 = 'nested-map-reversed';

  test('version 1 is the 26 valid and 40 invalid Server parity cases', () => {
    assert.equal(v1.fixture_schema, 'durable-workflow.server-parity-avro-json-value/v1');
    assert.deepEqual(v1.protocol, { codec: 'avro', fingerprint: 'e2a33dff55802237' });
    assert.equal(v1.valid.length, 26);
    assert.equal(v1.invalid.length, 40);
  });

  for (const vector of v1.valid) {
    test(`${vector.id} converts both ways`, () => {
      const converted = avroJsonToPayload(vector.avro_json);
      if (vector.id === SORTED_IN_V1) {
        assert.notEqual(converted, vector.wire_base64);
        assert.equal(converted, v2.valid.find((candidate) => candidate.id === vector.id)?.wire_base64);
      } else {
        assert.equal(converted, vector.wire_base64);
      }
      assert.deepEqual(decodePayload(converted, { longs: 'bigint' }), decodePayload(vector.wire_base64, { longs: 'bigint' }));
      // The frame renders to Avro JSON that gives the same frame back.
      assert.equal(avroJsonToPayload(payloadToAvroJson(vector.wire_base64)), vector.wire_base64);
    });
  }

  for (const vector of v1.invalid) {
    test(`${vector.id} is refused`, () => {
      assert.throws(
        () => avroJsonToPayload(vector.avro_json),
        (error: unknown) => error instanceof CodecError && error.code === vector.error,
      );
    });
  }

  test('every version 1 case is in version 2, and the valid ones decode equal', () => {
    for (const vector of v1.valid) {
      const next = v2.valid.find((candidate) => candidate.id === vector.id);
      assert.ok(next !== undefined, vector.id);
      assert.deepEqual(decodePayload(next.wire_base64, { longs: 'bigint' }), decodePayload(vector.wire_base64, { longs: 'bigint' }), vector.id);
    }
    assert.deepEqual(v1.invalid, v2.invalid);
  });
});
