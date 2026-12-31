// Avro Value single-object frame -> JavaScript value, within decode limits.
//
// The decoder keeps an explicit stack of open arrays and maps and never
// recurses per nesting level, so the deepest allowed payload decodes on any
// engine's default stack. It follows the wire order, so the first fault in a
// frame decides the error, as in the Go and Rust decoders.

import { decodeBase64 } from './base64.ts';
import { CodecError, framingError } from './errors.ts';
import {
  BRANCH_ARRAY,
  BRANCH_BOOLEAN,
  BRANCH_BYTES,
  BRANCH_DOUBLE,
  BRANCH_LONG,
  BRANCH_MAP,
  BRANCH_NULL,
  BRANCH_STRING,
  FRAME_HEADER,
  FRAME_HEADER_LENGTH,
  PROTECTED_FINGERPRINT,
} from './frame.ts';
import { DEFAULT_MAX_VALUES, MAX_DEPTH } from './limits.ts';
import type { BigIntPayloadValue, PayloadValue } from './value.ts';

/** Limits and long mode for one binary decode. */
export interface DecodeOptions {
  /**
   * The most values the payload may hold, default 1,048,576. The top-level
   * value, each array item, each map key and each map value count once. A
   * payload over the limit is refused with `avro_value_limit_exceeded`.
   */
  readonly maxValues?: number;
  /**
   * The deepest nesting of arrays and maps, default and ceiling 1,024. A
   * limit of `n` admits `n` nested containers, so 1 allows `[1]` but not
   * `[[1]]`. Numbers above 1,024 select 1,024. A deeper payload is refused
   * with `invalid_payload_framing`.
   */
  readonly maxDepth?: number;
  /**
   * How `LongValue` decodes. `'number'` (the default) yields a `number` and
   * refuses a value outside ±(2^53−1) with `unsafe_integer`; `'bigint'`
   * yields a `bigint` for every `LongValue`, small ones included.
   */
  readonly longs?: 'number' | 'bigint';
}

export interface BigIntDecodeOptions extends DecodeOptions {
  readonly longs: 'bigint';
}

export interface NumberDecodeOptions extends DecodeOptions {
  readonly longs?: 'number';
}

const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE = -MAX_SAFE;

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

const truncated = 'truncated Avro Value datum';

type Decoded = PayloadValue | BigIntPayloadValue;

/** An array or map whose items are being read. */
interface Container {
  readonly map: boolean;
  readonly items: Decoded[];
  readonly entries: [string, Decoded][];
  key: string;
  /** Items left in the current block. */
  left: number;
  /** Where the current block's items start. */
  start: number;
  /** The current block's declared byte size, or -1 when its header has none. */
  size: number;
}

function limitsOf(options: DecodeOptions | undefined): { maxValues: number; maxDepth: number; bigint: boolean } {
  const maxValues = options?.maxValues ?? DEFAULT_MAX_VALUES;
  const maxDepth = options?.maxDepth ?? MAX_DEPTH;
  if (!Number.isSafeInteger(maxValues) || maxValues < 1) {
    throw new RangeError('maxValues must be a positive integer');
  }
  if (!Number.isSafeInteger(maxDepth) || maxDepth < 1) {
    throw new RangeError('maxDepth must be a positive integer');
  }
  const longs = options?.longs ?? 'number';
  if (longs !== 'number' && longs !== 'bigint') {
    throw new RangeError("longs must be 'number' or 'bigint'");
  }
  return { maxValues, maxDepth: Math.min(maxDepth, MAX_DEPTH), bigint: longs === 'bigint' };
}

export class Reader {
  readonly data: Uint8Array;
  readonly view: DataView;
  pos: number;
  values = 0;
  readonly maxValues: number;

  constructor(data: Uint8Array, pos: number, maxValues: number) {
    this.data = data;
    this.view = new DataView(data.buffer, data.byteOffset, data.byteLength);
    this.pos = pos;
    this.maxValues = maxValues;
  }

  remaining(): number {
    return this.data.length - this.pos;
  }

  /** Records one more value and refuses it past the limit. */
  count(): void {
    if (++this.values > this.maxValues) {
      throw new CodecError('avro_value_limit_exceeded', `Avro Value datum holds more than ${this.maxValues} values`);
    }
  }

  /**
   * Reads a zig-zag varint long: a `number` when it is a safe integer, a
   * `bigint` otherwise. Like Go and Rust, it accepts at most ten bytes and
   * refuses a tenth byte above 1.
   */
  long(): number | bigint {
    const data = this.data;
    const end = data.length;
    let pos = this.pos;
    let unsigned = 0;
    let scale = 1;
    // Seven bytes carry 49 bits, which a number holds exactly.
    for (let i = 0; i < 7; i++) {
      if (pos >= end) {
        throw framingError(truncated);
      }
      const byte = data[pos++]!;
      unsigned += (byte & 0x7f) * scale;
      if (byte < 0x80) {
        this.pos = pos;
        return unsigned % 2 === 0 ? unsigned / 2 : -(unsigned + 1) / 2;
      }
      scale *= 128;
    }
    return this.bigLong(pos, unsigned);
  }

  /** The rest of a long whose first seven bytes (at `pos`) gave `unsigned` and continue. */
  bigLong(pos: number, unsigned: number): number | bigint {
    const data = this.data;
    const end = data.length;
    let big = BigInt(unsigned);
    for (let shift = 49n; shift < 70n; shift += 7n) {
      if (pos >= end) {
        throw framingError(truncated);
      }
      const byte = data[pos++]!;
      if (shift === 63n && byte > 1) {
        throw framingError('Avro long exceeds 64 bits');
      }
      big |= BigInt(byte & 0x7f) << shift;
      if (byte < 0x80) {
        this.pos = pos;
        const value = (big >> 1n) ^ -(big & 1n);
        return value >= MIN_SAFE && value <= MAX_SAFE ? Number(value) : value;
      }
    }
    throw framingError('Avro long exceeds 64 bits');
  }

  /** Reads a BooleanValue's byte, 0 or 1. */
  boolean(): boolean {
    if (this.remaining() < 1) {
      throw framingError(truncated);
    }
    const byte = this.data[this.pos++]!;
    if (byte > 1) {
      throw framingError(`invalid Avro boolean byte 0x${byte.toString(16).padStart(2, '0')}`);
    }
    return byte === 1;
  }

  /** Reads a DoubleValue's eight little-endian bytes, which must be finite. */
  double(): number {
    if (this.remaining() < 8) {
      throw framingError(truncated);
    }
    const double = this.view.getFloat64(this.pos, true);
    this.pos += 8;
    if (!Number.isFinite(double)) {
      throw framingError('Avro Value doubles must be finite');
    }
    return double;
  }

  /** Reads a BytesValue into a copy of its bytes. */
  bytes(): Uint8Array {
    const length = this.length();
    const bytes = this.data.slice(this.pos, this.pos + length);
    this.pos += length;
    return bytes;
  }

  /** Reads a bytes or string length and checks it against the input. */
  length(): number {
    const length = this.long();
    if (length < 0) {
      throw framingError(`negative Avro length ${length}`);
    }
    if (typeof length === 'bigint' || length > this.remaining()) {
      throw framingError(truncated);
    }
    return length;
  }

  text(): string {
    const length = this.length();
    const start = this.pos;
    const end = start + length;
    this.pos = end;
    const data = this.data;
    if (length <= 64) {
      let ascii = true;
      for (let i = start; i < end; i++) {
        if (data[i]! >= 0x80) {
          ascii = false;
          break;
        }
      }
      if (ascii) {
        return String.fromCharCode.apply(null, data.subarray(start, end) as unknown as number[]);
      }
    }
    try {
      return utf8Decoder.decode(data.subarray(start, end));
    } catch {
      throw framingError('Avro Value string is not valid UTF-8');
    }
  }

  /**
   * Reads an array or map block header. A negative count is followed by the
   * block's byte size, as the Avro specification allows; `size` is that
   * size, or -1 when the header has none.
   *
   * Every item of the Value schema takes at least one byte, its union
   * branch, so a count beyond the bytes left cannot be honest and is refused
   * before any item is read.
   */
  block(): { count: number; size: number } {
    let count = this.long();
    let size = -1;
    if (count < 0) {
      if (count === -(2n ** 63n)) {
        throw framingError('invalid Avro block count');
      }
      count = -count;
      const declared = this.long();
      if (declared < 0) {
        throw framingError(`negative Avro block size ${declared}`);
      }
      if (typeof declared === 'bigint' || declared > this.remaining()) {
        throw framingError(`Avro block size ${declared} exceeds the ${this.remaining()} remaining bytes`);
      }
      size = declared;
    }
    if (typeof count === 'bigint' || count > this.remaining()) {
      throw new CodecError(
        'avro_block_count_exceeds_input',
        `Avro block count ${count} exceeds the ${this.remaining()} remaining bytes`,
      );
    }
    return { count, size };
  }
}

/**
 * Decodes one Avro single-object frame. The frame must start with the magic
 * and the Value schema fingerprint, hold exactly one well-formed datum within
 * the limits, and end there.
 *
 * Doubles must be finite and strings valid UTF-8 (never replaced with
 * U+FFFD). Bytes decode to a plain `Uint8Array`, never a `Buffer`. Maps
 * decode to plain objects whose entries are own data properties, so a
 * `__proto__` key never changes the prototype; a key repeated in one map
 * keeps its last value, as in the Go and Rust decoders.
 */
export function decodeValue(frame: Uint8Array, options: BigIntDecodeOptions): BigIntPayloadValue;
export function decodeValue(frame: Uint8Array, options?: NumberDecodeOptions): PayloadValue;
export function decodeValue(frame: Uint8Array, options?: DecodeOptions): PayloadValue | BigIntPayloadValue;
export function decodeValue(frame: Uint8Array, options?: DecodeOptions): PayloadValue | BigIntPayloadValue {
  const { maxValues, maxDepth, bigint } = limitsOf(options);
  if (!(frame instanceof Uint8Array)) {
    throw new TypeError('decodeValue() takes the frame as a Uint8Array');
  }
  // A plain view, so slices of a Buffer are plain Uint8Arrays too.
  const data = new Uint8Array(frame.buffer, frame.byteOffset, frame.byteLength);
  checkFrameHeader(data);
  const decoder = new ValueDecoder(new Reader(data, FRAME_HEADER_LENGTH, maxValues), maxDepth, bigint);
  do {
    decoder.step();
  } while (decoder.next());
  return decoder.result;
}

/** Refuses a frame without the single-object magic and the Value schema fingerprint. */
function checkFrameHeader(data: Uint8Array): void {
  if (data.length < FRAME_HEADER_LENGTH || data[0] !== FRAME_HEADER[0] || data[1] !== FRAME_HEADER[1]) {
    throw framingError('expected Avro single-object magic c301');
  }
  if (!sameBytes(data, 2, FRAME_HEADER, 2, 8)) {
    if (sameBytes(data, 2, PROTECTED_FINGERPRINT, 0, 8)) {
      throw new CodecError('payload_envelope_unsupported', "the value is encrypted, and the TypeScript SDK doesn't support encrypted payloads");
    }
    throw new CodecError('unsupported_payload_schema', `unknown CRC-64-AVRO fingerprint ${hex(data.subarray(2, FRAME_HEADER_LENGTH))}`);
  }
}

/** The state of one datum's decode: the reader, the open containers and the result. */
class ValueDecoder {
  readonly reader: Reader;
  readonly maxDepth: number;
  readonly bigint: boolean;
  readonly stack: Container[] = [];
  result: Decoded = null;

  constructor(reader: Reader, maxDepth: number, bigint: boolean) {
    this.reader = reader;
    this.maxDepth = maxDepth;
    this.bigint = bigint;
  }

  /** Hands a finished value to the innermost open container, or makes it the result. */
  emit(value: Decoded): void {
    const parent = this.stack[this.stack.length - 1];
    if (parent === undefined) {
      this.result = value;
    } else if (parent.map) {
      parent.entries.push([parent.key, value]);
    } else {
      parent.items.push(value);
    }
  }

  /** Reads one value: a scalar is emitted, an array or map is opened. */
  step(): void {
    const reader = this.reader;
    reader.count();
    const branch = reader.long();
    switch (branch) {
      case BRANCH_NULL:
        this.emit(null);
        break;
      case BRANCH_BOOLEAN:
        this.emit(reader.boolean());
        break;
      case BRANCH_LONG:
        this.emit(this.longValue(reader.long()));
        break;
      case BRANCH_DOUBLE:
        this.emit(reader.double());
        break;
      case BRANCH_BYTES:
        this.emit(reader.bytes());
        break;
      case BRANCH_STRING:
        this.emit(reader.text());
        break;
      case BRANCH_ARRAY:
      case BRANCH_MAP:
        if (this.stack.length >= this.maxDepth) {
          throw framingError(`Avro Value nesting exceeds ${this.maxDepth} levels`);
        }
        this.stack.push({ map: branch === BRANCH_MAP, items: [], entries: [], key: '', left: 0, start: 0, size: -1 });
        break;
      default:
        throw framingError(`invalid Value union branch ${branch}`);
    }
  }

  /** A LongValue in the decode's long mode. */
  longValue(long: number | bigint): number | bigint {
    if (this.bigint) {
      return BigInt(long);
    }
    if (typeof long === 'bigint') {
      throw new CodecError(
        'unsafe_integer',
        `LongValue ${long} is outside ±(2^53−1); decode with { longs: 'bigint' } or a field adapter`,
      );
    }
    return long;
  }

  /**
   * Finds the next value to read: the next item of the innermost open
   * container, after closing every container that has ended. False once the
   * datum has ended, with nothing after it.
   */
  next(): boolean {
    for (;;) {
      const top = this.stack[this.stack.length - 1];
      if (top === undefined) {
        if (this.reader.remaining() !== 0) {
          throw framingError(`${this.reader.remaining()} trailing bytes after Avro Value datum`);
        }
        return false;
      }
      if (top.left === 0 && !this.nextBlock(top)) {
        continue;
      }
      top.left--;
      if (top.map) {
        this.reader.count();
        top.key = this.reader.text();
      }
      return true;
    }
  }

  /** Reads the container's next block header; false when it closed the container. */
  nextBlock(top: Container): boolean {
    const reader = this.reader;
    if (top.size >= 0 && reader.pos - top.start !== top.size) {
      throw framingError(`Avro block declared ${top.size} bytes but its items used ${reader.pos - top.start}`);
    }
    const { count, size } = reader.block();
    if (count === 0) {
      this.stack.pop();
      this.emit(top.map ? Object.fromEntries(top.entries) : top.items);
      return false;
    }
    top.left = count;
    top.start = reader.pos;
    top.size = size;
    return true;
  }
}

/** Decodes the strict base64 text of a frame, as carried in a payload envelope's blob. */
export function decodePayload(blob: string, options: BigIntDecodeOptions): BigIntPayloadValue;
export function decodePayload(blob: string, options?: NumberDecodeOptions): PayloadValue;
export function decodePayload(blob: string, options?: DecodeOptions): PayloadValue | BigIntPayloadValue;
export function decodePayload(blob: string, options?: DecodeOptions): PayloadValue | BigIntPayloadValue {
  limitsOf(options);
  if (blob === '') {
    throw framingError('Avro payload is empty');
  }
  return decodeValue(decodeBase64(blob), options);
}

function sameBytes(left: Uint8Array, leftStart: number, right: Uint8Array, rightStart: number, length: number): boolean {
  for (let i = 0; i < length; i++) {
    if (left[leftStart + i] !== right[rightStart + i]) {
      return false;
    }
  }
  return true;
}

function hex(bytes: Uint8Array): string {
  let text = '';
  for (const byte of bytes) {
    text += byte.toString(16).padStart(2, '0');
  }
  return text;
}
