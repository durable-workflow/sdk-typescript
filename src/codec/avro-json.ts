// Avro JSON form of the fixed Value schema, read and written the way the
// Server does (server#1598, server#1794), within the Server's bounds: 64
// nesting levels and 16,384 values. It mirrors Go's internal/avrojson and is
// checked against the Server's shared vectors.
//
// Both directions keep each map's entries in the order they arrive, so a
// frame converted to Avro JSON and back is the same bytes. Values keep an
// exact signed 64-bit long, a finite double that keeps -0.0, and bytes as code
// points U+0000 to U+00FF.
//
// Reading and writing recurse once per nesting level, which the 64-level
// bound keeps to a few hundred frames: a datum is refused at the 65th level
// before anything deeper is read.

import { decodeBase64, encodeBase64 } from './base64.ts';
import { CodecError } from './errors.ts';
import type { AvroJsonErrorCode } from './errors.ts';
import {
  BRANCH_ARRAY,
  BRANCH_BOOLEAN,
  BRANCH_BYTES,
  BRANCH_DOUBLE,
  BRANCH_LONG,
  BRANCH_MAP,
  BRANCH_NULL,
  BRANCH_STRING,
  ByteWriter,
  FRAME_HEADER,
  FRAME_HEADER_LENGTH,
  INT64_MAX,
  INT64_MIN,
  isWellFormed,
  latin1,
} from './frame.ts';
import { decodeValue, Reader } from './decode.ts';
import type { BigIntDecodeOptions, DecodeOptions, NumberDecodeOptions } from './decode.ts';
import { AVRO_JSON_MAX_DEPTH, AVRO_JSON_MAX_VALUES } from './limits.ts';
import type { BigIntPayloadValue, PayloadValue } from './value.ts';

const namespace = 'durable_workflow.protocol.';

const branchFields: ReadonlyMap<string, string> = new Map([
  [`${namespace}BooleanValue`, 'boolean'],
  [`${namespace}LongValue`, 'long'],
  [`${namespace}DoubleValue`, 'double'],
  [`${namespace}BytesValue`, 'bytes'],
  [`${namespace}StringValue`, 'string'],
  [`${namespace}ArrayValue`, 'items'],
  [`${namespace}MapValue`, 'entries'],
]);

const jsonNumber = /^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/;
const jsonLong = /^-?(?:0|[1-9][0-9]*)$/;

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const utf8Encoder = new TextEncoder();

function refuse(code: AvroJsonErrorCode, message?: string): CodecError {
  return new CodecError(code, message ?? 'the Avro JSON datum is not one valid Value');
}

/** Options for reading an Avro JSON datum. */
export interface AvroJsonOptions {
  /**
   * When positive, the most bytes the datum text (as UTF-8) and the base64
   * frame may each have; larger ones are refused with `input_size` or
   * `output_size`.
   */
  readonly maxPayloadBytes?: number;
}

/** One Value read from Avro JSON, before it is written as binary. */
type Node =
  | { readonly branch: typeof BRANCH_NULL }
  | { readonly branch: typeof BRANCH_BOOLEAN; readonly value: boolean }
  | { readonly branch: typeof BRANCH_LONG; readonly value: bigint }
  | { readonly branch: typeof BRANCH_DOUBLE; readonly value: number }
  | { readonly branch: typeof BRANCH_BYTES | typeof BRANCH_STRING; readonly value: Uint8Array }
  | { readonly branch: typeof BRANCH_ARRAY; readonly items: Node[] }
  | { readonly branch: typeof BRANCH_MAP; readonly entries: [Uint8Array, Node][] };

/** The text of a JSON string's UTF-8 bytes, refusing invalid UTF-8. */
function decodedString(bytes: Uint8Array): { text: string; bytes: Uint8Array } {
  let decoded: string;
  try {
    decoded = utf8Decoder.decode(bytes);
  } catch {
    throw refuse('invalid_datum', 'a JSON string is not valid UTF-8');
  }
  return { text: decoded, bytes };
}

/** The byte a one-character JSON escape stands for, by the character after the backslash. */
const SIMPLE_ESCAPES: ReadonlyMap<number, number> = new Map([
  [0x22, 0x22],
  [0x5c, 0x5c],
  [0x2f, 0x2f],
  [0x62, 0x08],
  [0x66, 0x0c],
  [0x6e, 0x0a],
  [0x72, 0x0d],
  [0x74, 0x09],
]);

/**
 * Writes the escape at `pos` (a backslash) to `out` as UTF-8 and returns the
 * position after it.
 */
function readEscape(text: Uint8Array, pos: number, out: ByteWriter): number {
  if (pos + 1 >= text.length) {
    throw refuse('invalid_datum', 'unterminated JSON string');
  }
  const escape = text[pos + 1]!;
  if (escape === 0x75) {
    return readUnicodeEscape(text, pos + 2, out);
  }
  const byte = SIMPLE_ESCAPES.get(escape);
  if (byte === undefined) {
    throw refuse('invalid_datum', 'invalid JSON string escape');
  }
  out.byte(byte);
  return pos + 2;
}

/**
 * Writes the `\u` escape whose four hex digits start at `pos`, joined with
 * the low surrogate escape after a high one, and returns the position after it.
 */
function readUnicodeEscape(text: Uint8Array, pos: number, out: ByteWriter): number {
  let code = hex4(text, pos);
  pos += 4;
  if (code >= 0xd800 && code < 0xdc00) {
    if (pos + 1 >= text.length || text[pos] !== 0x5c || text[pos + 1] !== 0x75) {
      throw refuse('invalid_datum', 'unpaired surrogate escape');
    }
    const low = hex4(text, pos + 2);
    pos += 6;
    if (low < 0xdc00 || low > 0xdfff) {
      throw refuse('invalid_datum', 'unpaired surrogate escape');
    }
    code = 0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
  } else if (code >= 0xdc00 && code <= 0xdfff) {
    throw refuse('invalid_datum', 'unpaired surrogate escape');
  }
  appendUtf8(out, code);
  return pos;
}

/** A fixed-shape cursor over Avro JSON text, as the Server reads it. */
class JsonReader {
  readonly text: Uint8Array;
  pos = 0;
  left = AVRO_JSON_MAX_VALUES;

  constructor(text: Uint8Array) {
    this.text = text;
  }

  value(depth: number): Node {
    if (depth > AVRO_JSON_MAX_DEPTH) {
      throw refuse('depth_limit', `Avro JSON nesting exceeds ${AVRO_JSON_MAX_DEPTH} levels`);
    }
    if (this.left === 0) {
      throw refuse('value_limit', `Avro JSON datum holds more than ${AVRO_JSON_MAX_VALUES} values`);
    }
    this.left--;
    this.expect(0x7b);
    this.field('value');
    let node: Node;
    if (this.literal('null')) {
      node = { branch: BRANCH_NULL };
    } else {
      node = this.branch(depth);
      this.expect(0x7d);
    }
    this.expect(0x7d);
    return node;
  }

  branch(depth: number): Node {
    this.expect(0x7b);
    const field = branchFields.get(this.string().text);
    if (field === undefined) {
      throw refuse('invalid_datum', 'unknown Value union branch');
    }
    this.expect(0x3a);
    this.expect(0x7b);
    this.field(field);
    let node: Node;
    switch (field) {
      case 'boolean':
        node = this.booleanValue();
        break;
      case 'long':
        node = this.longValue();
        break;
      case 'double':
        node = this.doubleValue();
        break;
      case 'bytes':
        node = this.bytesValue();
        break;
      case 'string':
        node = { branch: BRANCH_STRING, value: this.string().bytes };
        break;
      case 'items':
        node = this.array(depth + 1);
        break;
      default:
        node = this.map(depth + 1);
    }
    this.expect(0x7d);
    return node;
  }

  /** The body of a BooleanValue: `true` or `false`. */
  booleanValue(): Node {
    if (this.literal('true')) {
      return { branch: BRANCH_BOOLEAN, value: true };
    }
    if (this.literal('false')) {
      return { branch: BRANCH_BOOLEAN, value: false };
    }
    throw refuse('invalid_datum', 'BooleanValue needs true or false');
  }

  /** The body of a LongValue: a JSON integer in the signed 64-bit range. */
  longValue(): Node {
    const token = this.number();
    if (!jsonLong.test(token)) {
      throw refuse('invalid_long', 'LongValue needs a JSON integer');
    }
    const big = BigInt(token);
    if (big < INT64_MIN || big > INT64_MAX) {
      throw refuse('invalid_long', 'LongValue is outside the signed 64-bit range');
    }
    return { branch: BRANCH_LONG, value: big };
  }

  /** The body of a DoubleValue: a finite JSON number. */
  doubleValue(): Node {
    const token = this.number();
    if (!jsonNumber.test(token)) {
      throw refuse('invalid_double', 'DoubleValue needs a JSON number');
    }
    // An underflow reads as a signed zero, as the Server's reader does.
    const value = Number(token);
    if (!Number.isFinite(value)) {
      throw refuse('invalid_double', 'DoubleValue must be finite');
    }
    return { branch: BRANCH_DOUBLE, value };
  }

  /** The body of a BytesValue: a JSON string of code points U+0000 to U+00FF, one per byte. */
  bytesValue(): Node {
    const { text } = this.string();
    const octets = new Uint8Array(text.length);
    let length = 0;
    for (const character of text) {
      const code = character.codePointAt(0)!;
      if (code > 0xff) {
        throw refuse('invalid_bytes', 'BytesValue code points must be U+0000 to U+00FF');
      }
      octets[length++] = code;
    }
    return { branch: BRANCH_BYTES, value: octets.subarray(0, length) };
  }

  array(depth: number): Node {
    this.expect(0x5b);
    const items: Node[] = [];
    if (!this.take(0x5d)) {
      for (;;) {
        items.push(this.value(depth));
        if (this.take(0x5d)) {
          break;
        }
        this.expect(0x2c);
      }
    }
    return { branch: BRANCH_ARRAY, items };
  }

  map(depth: number): Node {
    this.expect(0x7b);
    const entries: [Uint8Array, Node][] = [];
    const keys = new Set<string>();
    if (!this.take(0x7d)) {
      for (;;) {
        const key = this.string();
        if (keys.has(key.text)) {
          throw refuse('duplicate_map_key', 'the map repeats a key');
        }
        keys.add(key.text);
        this.expect(0x3a);
        entries.push([key.bytes, this.value(depth)]);
        if (this.take(0x7d)) {
          break;
        }
        this.expect(0x2c);
      }
    }
    return { branch: BRANCH_MAP, entries };
  }

  field(expected: string): void {
    if (this.string().text !== expected) {
      throw refuse('invalid_datum', `expected the field "${expected}"`);
    }
    this.expect(0x3a);
  }

  /**
   * Reads one JSON string. Raw control characters, invalid UTF-8 and
   * unpaired surrogate escapes are refused.
   */
  string(): { text: string; bytes: Uint8Array } {
    if (this.peek() !== 0x22) {
      throw refuse('invalid_datum', 'expected a JSON string');
    }
    const text = this.text;
    let pos = this.pos + 1;
    const out = new ByteWriter(16);
    for (;;) {
      // Copy the run of plain bytes up to the next quote, backslash or control character.
      const runStart = pos;
      while (pos < text.length) {
        const c = text[pos]!;
        if (c === 0x22 || c === 0x5c || c < 0x20) {
          break;
        }
        pos++;
      }
      if (pos > runStart) {
        out.raw(text.subarray(runStart, pos));
      }
      if (pos >= text.length) {
        throw refuse('invalid_datum', 'unterminated JSON string');
      }
      const c = text[pos]!;
      if (c === 0x22) {
        this.pos = pos + 1;
        return decodedString(out.finish());
      }
      if (c < 0x20) {
        throw refuse('invalid_datum', 'a JSON string holds a raw control character');
      }
      pos = readEscape(text, pos, out);
    }
  }

  number(): string {
    this.skipWhitespace();
    const text = this.text;
    const start = this.pos;
    let pos = start;
    while (pos < text.length) {
      const c = text[pos]!;
      if ((c >= 0x30 && c <= 0x39) || c === 0x2b || c === 0x2d || c === 0x2e || c === 0x65 || c === 0x45) {
        pos++;
        continue;
      }
      break;
    }
    this.pos = pos;
    return latin1(text.subarray(start, pos));
  }

  skipWhitespace(): void {
    const text = this.text;
    let pos = this.pos;
    while (pos < text.length) {
      const c = text[pos]!;
      if (c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0d) {
        pos++;
        continue;
      }
      break;
    }
    this.pos = pos;
  }

  /** The next non-whitespace byte, or -1 at the end. */
  peek(): number {
    this.skipWhitespace();
    return this.pos < this.text.length ? this.text[this.pos]! : -1;
  }

  literal(word: string): boolean {
    this.skipWhitespace();
    if (this.text.length - this.pos < word.length) {
      return false;
    }
    for (let i = 0; i < word.length; i++) {
      if (this.text[this.pos + i] !== word.charCodeAt(i)) {
        return false;
      }
    }
    this.pos += word.length;
    return true;
  }

  take(c: number): boolean {
    if (this.peek() === c) {
      this.pos++;
      return true;
    }
    return false;
  }

  expect(c: number): void {
    if (!this.take(c)) {
      throw refuse('invalid_datum', `expected "${String.fromCharCode(c)}"`);
    }
  }
}

function hex4(text: Uint8Array, pos: number): number {
  if (pos + 4 > text.length) {
    throw refuse('invalid_datum', 'short \\u escape');
  }
  let unit = 0;
  for (let i = pos; i < pos + 4; i++) {
    const c = text[i]!;
    let digit: number;
    if (c >= 0x30 && c <= 0x39) {
      digit = c - 0x30;
    } else if (c >= 0x61 && c <= 0x66) {
      digit = c - 0x61 + 10;
    } else if (c >= 0x41 && c <= 0x46) {
      digit = c - 0x41 + 10;
    } else {
      throw refuse('invalid_datum', 'invalid \\u escape');
    }
    unit = (unit << 4) | digit;
  }
  return unit;
}

function appendUtf8(out: ByteWriter, code: number): void {
  if (code < 0x80) {
    out.byte(code);
  } else if (code < 0x800) {
    out.byte(0xc0 | (code >> 6));
    out.byte(0x80 | (code & 0x3f));
  } else if (code < 0x10000) {
    out.byte(0xe0 | (code >> 12));
    out.byte(0x80 | ((code >> 6) & 0x3f));
    out.byte(0x80 | (code & 0x3f));
  } else {
    out.byte(0xf0 | (code >> 18));
    out.byte(0x80 | ((code >> 12) & 0x3f));
    out.byte(0x80 | ((code >> 6) & 0x3f));
    out.byte(0x80 | (code & 0x3f));
  }
}

function writeNode(out: ByteWriter, node: Node): void {
  out.long(node.branch);
  switch (node.branch) {
    case BRANCH_NULL:
      return;
    case BRANCH_BOOLEAN:
      out.byte(node.value ? 1 : 0);
      return;
    case BRANCH_LONG:
      out.long(node.value);
      return;
    case BRANCH_DOUBLE:
      out.double(node.value);
      return;
    case BRANCH_BYTES:
    case BRANCH_STRING:
      out.lengthPrefixed(node.value);
      return;
    case BRANCH_ARRAY:
      if (node.items.length > 0) {
        out.long(node.items.length);
        for (const item of node.items) {
          writeNode(out, item);
        }
      }
      out.byte(0);
      return;
    case BRANCH_MAP:
      if (node.entries.length > 0) {
        out.long(node.entries.length);
        for (const [key, item] of node.entries) {
          out.lengthPrefixed(key);
          writeNode(out, item);
        }
      }
      out.byte(0);
  }
}

function textBytes(text: string | Uint8Array): Uint8Array {
  if (typeof text === 'string') {
    // TextEncoder would turn a lone surrogate into U+FFFD and accept it.
    if (!isWellFormed(text)) {
      throw refuse('invalid_datum', 'the datum text holds a lone surrogate');
    }
    return utf8Encoder.encode(text);
  }
  if (text instanceof Uint8Array) {
    return text;
  }
  throw new TypeError('an Avro JSON datum is a string or UTF-8 bytes');
}

function payloadLimit(options: AvroJsonOptions | undefined): number {
  const limit = options?.maxPayloadBytes ?? 0;
  if (!Number.isSafeInteger(limit) || limit < 0) {
    throw new RangeError('maxPayloadBytes must be a non-negative integer');
  }
  return limit;
}

/**
 * Reads one Avro JSON Value datum the way the Server does and returns its
 * binary single-object frame: one fixed-shape datum, JSON whitespace only,
 * duplicate names refused, an exact decimal long, a finite double and bytes
 * code points up to U+00FF. Map entries are written in member order.
 *
 * Refusals throw a {@link CodecError} with the Server's vector codes:
 * `invalid_datum`, `duplicate_map_key`, `invalid_long`, `invalid_double`,
 * `invalid_bytes`, `depth_limit`, `value_limit` or `input_size`.
 */
export function avroJsonToFrame(text: string | Uint8Array, options?: AvroJsonOptions): Uint8Array {
  const limit = payloadLimit(options);
  const bytes = textBytes(text);
  if (limit > 0 && bytes.length > limit) {
    throw refuse('input_size', `the Avro JSON datum is larger than ${limit} bytes`);
  }
  const reader = new JsonReader(bytes);
  const node = reader.value(0);
  if (reader.peek() !== -1) {
    throw refuse('invalid_datum', 'text follows the Avro JSON datum');
  }
  const out = new ByteWriter(FRAME_HEADER_LENGTH + (bytes.length >> 2));
  out.raw(FRAME_HEADER);
  writeNode(out, node);
  const frame = out.finish();
  // The binary codec reads the frame back, as every reader will.
  try {
    decodeValue(frame, { longs: 'bigint' });
  } catch {
    throw refuse('invalid_datum');
  }
  return frame;
}

/**
 * Reads one Avro JSON Value datum as {@link avroJsonToFrame} does and
 * returns the base64 text of its frame, as carried in a payload envelope's
 * blob. With `maxPayloadBytes`, a longer blob is refused with `output_size`.
 */
export function avroJsonToPayload(text: string | Uint8Array, options?: AvroJsonOptions): string {
  const limit = payloadLimit(options);
  const blob = encodeBase64(avroJsonToFrame(text, options));
  if (limit > 0 && blob.length > limit) {
    throw refuse('output_size', `the payload blob is larger than ${limit} bytes`);
  }
  return blob;
}

/**
 * Reads one Avro JSON Value datum and decodes it to a JavaScript value, with
 * the Server's Avro JSON bounds and then the binary decode `options`.
 */
export function decodeAvroJson(text: string | Uint8Array, options: BigIntDecodeOptions & AvroJsonOptions): BigIntPayloadValue;
export function decodeAvroJson(text: string | Uint8Array, options?: NumberDecodeOptions & AvroJsonOptions): PayloadValue;
export function decodeAvroJson(text: string | Uint8Array, options?: DecodeOptions & AvroJsonOptions): PayloadValue | BigIntPayloadValue;
export function decodeAvroJson(text: string | Uint8Array, options?: DecodeOptions & AvroJsonOptions): PayloadValue | BigIntPayloadValue {
  return decodeValue(avroJsonToFrame(text, options), options);
}

/**
 * Returns the Avro JSON datum of one base64 binary Value frame, with map
 * members in the frame's entry order and every non-ASCII character escaped,
 * so {@link avroJsonToPayload} of the datum gives back the same blob.
 *
 * The frame is first checked by the binary codec (its `CodecError` codes,
 * such as `invalid_payload_framing`, pass through). A map that repeats a key
 * is refused with `duplicate_map_key`, since JSON cannot hold it, and a Value
 * over the Server's bounds with `depth_limit` or `value_limit`.
 */
export function payloadToAvroJson(blob: string): string {
  if (blob === '') {
    throw new CodecError('invalid_payload_framing', 'Avro payload is empty');
  }
  const frame = decodeBase64(blob);
  decodeValue(frame, { longs: 'bigint' });
  const writer = new DatumWriter(new Reader(frame, FRAME_HEADER_LENGTH, Number.MAX_SAFE_INTEGER));
  writer.value(0);
  return writer.out;
}

/** Reads a checked binary datum and writes its Avro JSON form in the datum's own order. */
class DatumWriter {
  readonly reader: Reader;
  out = '';
  left = AVRO_JSON_MAX_VALUES;

  constructor(reader: Reader) {
    this.reader = reader;
  }

  value(depth: number): void {
    if (depth > AVRO_JSON_MAX_DEPTH) {
      throw refuse('depth_limit', `Avro JSON nesting exceeds ${AVRO_JSON_MAX_DEPTH} levels`);
    }
    if (--this.left < 0) {
      throw refuse('value_limit', `Avro JSON datum holds more than ${AVRO_JSON_MAX_VALUES} values`);
    }
    const reader = this.reader;
    const branch = reader.long();
    switch (branch) {
      case BRANCH_NULL:
        this.out += '{"value":null}';
        return;
      case BRANCH_BOOLEAN:
        this.open('BooleanValue', 'boolean');
        this.out += reader.data[reader.pos++] === 1 ? 'true' : 'false';
        break;
      case BRANCH_LONG:
        this.open('LongValue', 'long');
        this.out += String(reader.long());
        break;
      case BRANCH_DOUBLE: {
        this.open('DoubleValue', 'double');
        this.out += formatDouble(reader.view.getFloat64(reader.pos, true));
        reader.pos += 8;
        break;
      }
      case BRANCH_BYTES: {
        const length = reader.length();
        this.open('BytesValue', 'bytes');
        this.out += quote(latin1(reader.data.subarray(reader.pos, reader.pos + length)));
        reader.pos += length;
        break;
      }
      case BRANCH_STRING:
        this.open('StringValue', 'string');
        this.out += quote(reader.text());
        break;
      case BRANCH_ARRAY: {
        this.open('ArrayValue', 'items');
        this.out += '[';
        let first = true;
        this.blocks(() => {
          if (!first) {
            this.out += ',';
          }
          first = false;
          this.value(depth + 1);
        });
        this.out += ']';
        break;
      }
      default: {
        this.open('MapValue', 'entries');
        this.out += '{';
        const seen = new Set<string>();
        this.blocks(() => {
          const key = reader.text();
          if (seen.has(key)) {
            // The binary codec keeps the last value; JSON cannot hold the
            // repeated member, so the frame stays binary.
            throw refuse('duplicate_map_key', 'the frame repeats a map key');
          }
          if (seen.size > 0) {
            this.out += ',';
          }
          seen.add(key);
          this.out += `${quote(key)}:`;
          this.value(depth + 1);
        });
        this.out += '}';
      }
    }
    this.out += '}}}';
  }

  /** Calls `item` once for each item of an array or map, across every block. */
  blocks(item: () => void): void {
    for (;;) {
      const { count } = this.reader.block();
      if (count === 0) {
        return;
      }
      for (let i = 0; i < count; i++) {
        item();
      }
    }
  }

  open(branch: string, field: string): void {
    this.out += `{"value":{"${namespace}${branch}":{"${field}":`;
  }
}

/** The shortest decimal that reads back to `value`, keeping the sign of -0.0. */
function formatDouble(value: number): string {
  if (Object.is(value, -0)) {
    return '-0.0';
  }
  const text = String(value);
  return text.includes('.') || text.includes('e') ? text : `${text}.0`;
}

/** Writes `text` as a JSON string with ASCII escapes only. */
function quote(text: string): string {
  let out = '"';
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i);
    if (c === 0x22) {
      out += '\\"';
    } else if (c === 0x5c) {
      out += '\\\\';
    } else if (c === 0x0a) {
      out += '\\n';
    } else if (c === 0x0d) {
      out += '\\r';
    } else if (c === 0x09) {
      out += '\\t';
    } else if (c >= 0x20 && c < 0x7f) {
      out += text[i];
    } else {
      out += `\\u${c.toString(16).padStart(4, '0')}`;
    }
  }
  return `${out}"`;
}
