// Strict standard base64 (RFC 4648 section 4) with padding, written out so
// the codec needs neither Node.js `Buffer` nor `atob`/`btoa`.

import { framingError } from './errors.ts';

const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
const encodeTable = new Uint8Array(64);
const decodeTable = new Int8Array(128).fill(-1);
for (let i = 0; i < 64; i++) {
  const code = alphabet.charCodeAt(i);
  encodeTable[i] = code;
  decodeTable[code] = i;
}

// String.fromCharCode takes its arguments on the stack, so long output is
// built in slices of this many characters.
const chunk = 0x2000;

/** Encodes bytes as standard base64 with `=` padding. */
export function encodeBase64(bytes: Uint8Array): string {
  const length = bytes.length;
  const out = new Uint8Array(Math.ceil(length / 3) * 4);
  let o = 0;
  let i = 0;
  for (; i + 2 < length; i += 3) {
    const n = (bytes[i]! << 16) | (bytes[i + 1]! << 8) | bytes[i + 2]!;
    out[o++] = encodeTable[n >>> 18]!;
    out[o++] = encodeTable[(n >>> 12) & 63]!;
    out[o++] = encodeTable[(n >>> 6) & 63]!;
    out[o++] = encodeTable[n & 63]!;
  }
  if (i < length) {
    const rest = length - i;
    const n = (bytes[i]! << 16) | (rest === 2 ? bytes[i + 1]! << 8 : 0);
    out[o++] = encodeTable[n >>> 18]!;
    out[o++] = encodeTable[(n >>> 12) & 63]!;
    out[o++] = rest === 2 ? encodeTable[(n >>> 6) & 63]! : 61;
    out[o++] = 61;
  }
  let text = '';
  for (let start = 0; start < out.length; start += chunk) {
    text += String.fromCharCode(...out.subarray(start, start + chunk));
  }
  return text;
}

/**
 * Decodes strict standard base64: the length is a multiple of four, `=`
 * padding appears only at the end, the unused bits of the last group are
 * zero, and nothing else (no whitespace, no URL-safe alphabet) is accepted.
 * Refusals throw a `CodecError` with code `invalid_payload_framing`.
 */
export function decodeBase64(text: string): Uint8Array {
  if (typeof text !== 'string') {
    throw framingError('base64 text must be a string');
  }
  const length = text.length;
  if (length % 4 !== 0) {
    throw framingError('base64 text length is not a multiple of 4');
  }
  if (length === 0) {
    return new Uint8Array(0);
  }
  let padding = 0;
  if (text.charCodeAt(length - 1) === 61) {
    padding = text.charCodeAt(length - 2) === 61 ? 2 : 1;
  }
  const out = new Uint8Array((length / 4) * 3 - padding);
  const symbols = length - padding;
  let o = 0;
  let bits = 0;
  let count = 0;
  for (let i = 0; i < symbols; i++) {
    const code = text.charCodeAt(i);
    const digit = code < 128 ? decodeTable[code]! : -1;
    if (digit < 0) {
      throw framingError(`invalid base64 character at offset ${i}`);
    }
    bits = (bits << 6) | digit;
    count++;
    if (count === 4) {
      out[o++] = bits >>> 16;
      out[o++] = (bits >>> 8) & 0xff;
      out[o++] = bits & 0xff;
      bits = 0;
      count = 0;
    }
  }
  writePaddedGroup(out, o, bits, padding);
  return out;
}

/** Writes the bytes of a padded last group at `o`, refusing non-zero unused bits. */
function writePaddedGroup(out: Uint8Array, o: number, bits: number, padding: number): void {
  if (padding === 2) {
    if ((bits & 0x0f) !== 0) {
      throw framingError('base64 text has non-zero padding bits');
    }
    out[o] = bits >>> 4;
  } else if (padding === 1) {
    if ((bits & 0x03) !== 0) {
      throw framingError('base64 text has non-zero padding bits');
    }
    out[o] = bits >>> 10;
    out[o + 1] = (bits >>> 2) & 0xff;
  }
}
