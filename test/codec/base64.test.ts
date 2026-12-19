import assert from 'node:assert/strict';
import { test } from 'node:test';

import { decodeBase64, encodeBase64 } from '../../src/index.ts';
import { throwsCode } from './helpers.ts';

test('base64 agrees with Node.js for every length and byte value', () => {
  for (let length = 0; length < 300; length++) {
    const bytes = new Uint8Array(length);
    for (let i = 0; i < length; i++) {
      bytes[i] = (i * 151 + length * 7) & 0xff;
    }
    const text = Buffer.from(bytes).toString('base64');
    assert.equal(encodeBase64(bytes), text);
    assert.deepEqual(decodeBase64(text), bytes);
  }
  const all = Uint8Array.from({ length: 256 }, (_, i) => i);
  assert.equal(encodeBase64(all), Buffer.from(all).toString('base64'));
});

test('base64 handles text longer than one String.fromCharCode slice', () => {
  const bytes = new Uint8Array(100_000).map((_, i) => i * 31);
  const text = encodeBase64(bytes);
  assert.equal(text, Buffer.from(bytes).toString('base64'));
  assert.deepEqual(decodeBase64(text), bytes);
});

test('decoding is strict', () => {
  for (const bad of [
    'QQ', // missing padding
    'QQ=', // short padding
    'QR==', // non-zero padding bits
    'QUI=', // valid
    'QUJ=', // non-zero padding bits
    'Q===', // too much padding
    '=QQQ', // padding first
    'QQ==QQ==', // padding in the middle
    'QUJD\n', // whitespace
    ' QUJD',
    'QU JD',
    'QUJ-', // URL-safe alphabet
    'QUJ_',
    'QUJé',
    'QUJ\u0000',
  ]) {
    if (bad === 'QUI=') {
      assert.deepEqual(decodeBase64(bad), Uint8Array.of(0x41, 0x42));
      continue;
    }
    throwsCode(() => decodeBase64(bad), 'invalid_payload_framing', JSON.stringify(bad));
  }
  assert.deepEqual(decodeBase64(''), new Uint8Array(0));
  throwsCode(() => decodeBase64(7 as unknown as string), 'invalid_payload_framing');
});
