// The shared payload protection contract
// (durable-workflow/.github conformance/payload-protection/vectors-v1.json).
// This SDK sends no protected frames and has no protection reader
// (docs/design/payloads.md), so protection is refused by design: a frame
// with the ProtectedValue fingerprint is refused with a typed codec error,
// never decoded as a plain value, at every place a payload is read.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  CodecError,
  decodeArguments,
  decodePayload,
  decodeValue,
  encodePayload,
  fromEnvelope,
  payloadToAvroJson,
} from '../../src/index.ts';
import { conformanceFixture } from './support.ts';

interface Vectors {
  contract: string;
  protected_value_schema_fingerprint_hex: string;
  plain_value_schema_fingerprint_hex: string;
  vectors: Array<{ name: string; value_json: unknown; inner_plain_value_hex: string; outer_single_object_base64: string }>;
  required_negative_cases: Array<{ name: string; result: string }>;
}

const fixture = conformanceFixture<Vectors>('payload-protection/vectors-v1.json');

function refusedAsUnsupported(read: () => unknown): void {
  assert.throws(read, (error: unknown) => error instanceof CodecError && error.code === 'payload_envelope_unsupported');
}

test('the vendored contract is version 1 with the ProtectedValue fingerprint', () => {
  assert.equal(fixture.contract, 'durable-workflow.payload-protection/v1');
  assert.equal(fixture.protected_value_schema_fingerprint_hex, '0ba70c3fd6c311ca');
  assert.equal(fixture.plain_value_schema_fingerprint_hex, 'e2a33dff55802237');
  assert.ok(fixture.vectors.length > 0);
});

describe('protected-envelope-seen-without-enabled-reader', () => {
  const negative = fixture.required_negative_cases.find((candidate) => candidate.name === 'protected-envelope-seen-without-enabled-reader');

  for (const vector of fixture.vectors) {
    const frame = new Uint8Array(Buffer.from(vector.outer_single_object_base64, 'base64'));

    test(`${vector.name}: the protected frame is refused with payload_envelope_unsupported`, () => {
      assert.equal(negative?.result, 'payload_envelope_unsupported');
      assert.equal(Buffer.from(frame.subarray(2, 10)).toString('hex'), fixture.protected_value_schema_fingerprint_hex);
      refusedAsUnsupported(() => decodeValue(frame));
      refusedAsUnsupported(() => decodePayload(vector.outer_single_object_base64));
      refusedAsUnsupported(() => fromEnvelope({ codec: 'avro', blob: vector.outer_single_object_base64 }));
      refusedAsUnsupported(() => decodeArguments({ codec: 'avro', blob: vector.outer_single_object_base64 }));
      refusedAsUnsupported(() => payloadToAvroJson(vector.outer_single_object_base64));
    });

    test(`${vector.name}: the plain Value inside it is an ordinary plain value`, () => {
      // The AEAD plaintext is a complete plain Value frame; this SDK reads it
      // like any other, which shows the refusal above is the fingerprint's.
      const inner = Buffer.from(vector.inner_plain_value_hex, 'hex').toString('base64');
      assert.deepEqual(decodePayload(inner, { longs: 'bigint' }), {
        ...(vector.value_json as Record<string, unknown>),
        i: -(2n ** 63n),
      });
    });
  }
});

test('ordinary-map-with-protection-like-keys: a user map with the envelope field names stays a plain value', () => {
  const negative = fixture.required_negative_cases.find((candidate) => candidate.name === 'ordinary-map-with-protection-like-keys');
  assert.equal(negative?.result, 'plain_value');
  const lookalike = { dw_protected: 1, alg: 'xchacha20poly1305-ietf', key_id: 'vector-key-1', nonce: 'AAEC', ciphertext: 'AAEC' };
  const blob = encodePayload(lookalike);
  assert.equal(Buffer.from(blob, 'base64').subarray(2, 10).toString('hex'), fixture.plain_value_schema_fingerprint_hex);
  assert.deepEqual(decodePayload(blob), lookalike);
});

test('the other negative cases need a protection reader, which this SDK does not have', () => {
  // Every case below presumes a reader with keys (structural checks, key
  // lookup, authentication, strict boundaries). Without one, every
  // protected frame stops at the fingerprint, as checked above.
  const needReader = fixture.required_negative_cases
    .map((candidate) => candidate.name)
    .filter((name) => name !== 'ordinary-map-with-protection-like-keys' && name !== 'protected-envelope-seen-without-enabled-reader');
  assert.deepEqual(needReader, [
    'protected-version-not-one',
    'protected-algorithm-not-exact',
    'key-id-outside-closed-grammar',
    'nonce-length-not-24',
    'ciphertext-shorter-than-tag',
    'unknown-key-id',
    'namespace-substitution',
    'boundary-kind-substitution',
    'ciphertext-bit-flip',
    'authenticated-inner-value-with-wrong-fingerprint',
    'plain-value-at-strict-enabled-boundary',
  ]);
});
