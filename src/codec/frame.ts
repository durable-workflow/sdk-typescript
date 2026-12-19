// The fixed single-object frame of durable_workflow.protocol.Value and the
// byte-level helpers the encoder, the decoder and the Avro JSON converter
// share.

/** The Value schema's CRC-64-AVRO fingerprint, as the bytes written to frames. */
export const VALUE_SCHEMA_FINGERPRINT = 'e2a33dff55802237';

/** The fixed Value schema, byte for byte as published in `durable_workflow.protocol.Value.v1.avsc`. */
export const VALUE_SCHEMA_JSON =
  '{"type":"record","name":"Value","namespace":"durable_workflow.protocol",' +
  '"fields":[{"name":"value","type":["null",' +
  '{"type":"record","name":"BooleanValue","fields":[{"name":"boolean","type":"boolean"}]},' +
  '{"type":"record","name":"LongValue","fields":[{"name":"long","type":"long"}]},' +
  '{"type":"record","name":"DoubleValue","fields":[{"name":"double","type":"double"}]},' +
  '{"type":"record","name":"BytesValue","fields":[{"name":"bytes","type":"bytes"}]},' +
  '{"type":"record","name":"StringValue","fields":[{"name":"string","type":"string"}]},' +
  '{"type":"record","name":"ArrayValue","fields":[{"name":"items",' +
  '"type":{"type":"array","items":"Value"}}]},' +
  '{"type":"record","name":"MapValue","fields":[{"name":"entries",' +
  '"type":{"type":"map","values":"Value"}}]}]}]}';

/** Magic plus fingerprint: every Value frame starts with these ten bytes. */
export const FRAME_HEADER = Uint8Array.of(0xc3, 0x01, 0xe2, 0xa3, 0x3d, 0xff, 0x55, 0x80, 0x22, 0x37);

/** The protected (encrypted) Value schema's fingerprint, refused rather than misreported. */
export const PROTECTED_FINGERPRINT = Uint8Array.of(0x0b, 0xa7, 0x0c, 0x3f, 0xd6, 0xc3, 0x11, 0xca);

export const FRAME_HEADER_LENGTH = 10;

// Union branch indexes of the Value schema, in schema order.
export const BRANCH_NULL = 0;
export const BRANCH_BOOLEAN = 1;
export const BRANCH_LONG = 2;
export const BRANCH_DOUBLE = 3;
export const BRANCH_BYTES = 4;
export const BRANCH_STRING = 5;
export const BRANCH_ARRAY = 6;
export const BRANCH_MAP = 7;

export const INT64_MIN = -(2n ** 63n);
export const INT64_MAX = 2n ** 63n - 1n;

const utf8Encoder = new TextEncoder();

// In a `u` regular expression a surrogate pair is one code point, so the
// class matches only lone surrogates.
const loneSurrogate = /[\uD800-\uDFFF]/u;

/** Whether `text` has no lone surrogate, as `String.prototype.isWellFormed` reports. */
export function isWellFormed(text: string): boolean {
  return !loneSurrogate.test(text);
}

/** A growable byte buffer that writes Avro binary primitives. */
export class ByteWriter {
  bytes: Uint8Array;
  length = 0;

  constructor(capacity = 64) {
    this.bytes = new Uint8Array(capacity);
  }

  reserve(extra: number): void {
    const needed = this.length + extra;
    if (needed <= this.bytes.length) {
      return;
    }
    let capacity = this.bytes.length * 2;
    while (capacity < needed) {
      capacity *= 2;
    }
    const grown = new Uint8Array(capacity);
    grown.set(this.bytes.subarray(0, this.length));
    this.bytes = grown;
  }

  byte(value: number): void {
    this.reserve(1);
    this.bytes[this.length++] = value;
  }

  raw(bytes: Uint8Array): void {
    this.reserve(bytes.length);
    this.bytes.set(bytes, this.length);
    this.length += bytes.length;
  }

  /** Writes the zig-zag varint of a signed 64-bit integer given as a safe integer or a bigint. */
  long(value: number | bigint): void {
    if (typeof value === 'number' && value >= -0x40000000 && value < 0x40000000) {
      let zigzag = ((value << 1) ^ (value >> 31)) >>> 0;
      this.reserve(5);
      while (zigzag >= 0x80) {
        this.bytes[this.length++] = (zigzag & 0x7f) | 0x80;
        zigzag >>>= 7;
      }
      this.bytes[this.length++] = zigzag;
      return;
    }
    const big = BigInt(value);
    let zigzag = BigInt.asUintN(64, (big << 1n) ^ (big >> 63n));
    this.reserve(10);
    while (zigzag >= 0x80n) {
      this.bytes[this.length++] = Number(zigzag & 0x7fn) | 0x80;
      zigzag >>= 7n;
    }
    this.bytes[this.length++] = Number(zigzag);
  }

  double(value: number): void {
    this.reserve(8);
    new DataView(this.bytes.buffer, this.bytes.byteOffset + this.length, 8).setFloat64(0, value, true);
    this.length += 8;
  }

  /** Writes a length-prefixed UTF-8 string. The caller has checked it is well formed. */
  text(value: string): void {
    const length = value.length;
    if (length < 64) {
      let ascii = true;
      for (let i = 0; i < length; i++) {
        if (value.charCodeAt(i) >= 0x80) {
          ascii = false;
          break;
        }
      }
      if (ascii) {
        this.reserve(1 + length);
        this.bytes[this.length++] = length << 1;
        for (let i = 0; i < length; i++) {
          this.bytes[this.length++] = value.charCodeAt(i);
        }
        return;
      }
    }
    const bytes = utf8Encoder.encode(value);
    this.long(bytes.length);
    this.raw(bytes);
  }

  /** Writes a length-prefixed byte string. */
  lengthPrefixed(bytes: Uint8Array): void {
    this.long(bytes.length);
    this.raw(bytes);
  }

  finish(): Uint8Array {
    return this.bytes.slice(0, this.length);
  }
}

export function utf8Bytes(text: string): Uint8Array {
  return utf8Encoder.encode(text);
}

/** Orders byte strings as unsigned bytes, which for UTF-8 is code point order. */
export function compareBytes(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.length, right.length);
  for (let i = 0; i < length; i++) {
    const difference = left[i]! - right[i]!;
    if (difference !== 0) {
      return difference;
    }
  }
  return left.length - right.length;
}

/** Maps each byte to the code point of the same number (U+0000 to U+00FF). */
export function latin1(bytes: Uint8Array): string {
  let text = '';
  // String.fromCharCode takes its arguments on the stack, so long input is
  // converted in slices.
  for (let start = 0; start < bytes.length; start += 0x2000) {
    text += String.fromCharCode.apply(null, bytes.subarray(start, start + 0x2000) as unknown as number[]);
  }
  return text;
}
