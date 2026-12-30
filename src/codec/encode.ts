// JavaScript value -> Avro Value single-object frame.
//
// The encoder keeps an explicit stack, so nesting never grows the JavaScript
// call stack. It inspects values only with typeof, Array.isArray,
// ArrayBuffer.isView, private-name checks, Object.getPrototypeOf,
// Reflect.ownKeys and Object.getOwnPropertyDescriptor. It never reads a
// property with [[Get]], so it never calls toJSON, valueOf, a getter, or a
// Proxy's get trap on the author's behalf.

import { encodeBase64 } from './base64.ts';
import { CodecError } from './errors.ts';
import { promiseHints } from './hints.ts';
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
  compareBytes,
  FRAME_HEADER,
  INT64_MAX,
  INT64_MIN,
  isWellFormed,
  utf8Bytes,
} from './frame.ts';
import { DEFAULT_MAX_VALUES, MAX_DEPTH } from './limits.ts';
import { doubleOf } from './value.ts';

const objectPrototype = Object.prototype;
const arrayPrototype = Array.prototype;
const mapPrototype = Map.prototype;
const mapForEach = Map.prototype.forEach;
const typedArrayPrototype: object = Object.getPrototypeOf(Uint8Array.prototype);
const typedArrayTag = Object.getOwnPropertyDescriptor(typedArrayPrototype, Symbol.toStringTag)!.get!;
const typedArrayLength = Object.getOwnPropertyDescriptor(typedArrayPrototype, 'length')!.get!;

/** An array or map whose items are being written. */
interface Container {
  readonly object: object;
  readonly items: unknown[];
  /** The UTF-8 keys of a map, in the order written; null for an array. */
  readonly keys: Uint8Array[] | null;
  readonly names: string[] | null;
  index: number;
}

function pathOf(stack: readonly Container[]): string {
  let path = '';
  for (const container of stack) {
    const at = container.index - 1;
    path += container.names === null ? `[${at}]` : `.${container.names[at]!}`;
  }
  return path;
}

function describe(prototype: object): string {
  try {
    const constructor = Object.getOwnPropertyDescriptor(prototype, 'constructor');
    if (constructor !== undefined && typeof constructor.value === 'function') {
      const name = Object.getOwnPropertyDescriptor(constructor.value, 'name');
      if (name !== undefined && typeof name.value === 'string' && name.value !== '') {
        return `a ${name.value} instance`;
      }
    }
  } catch {
    // A prototype that refuses inspection is described generically.
  }
  return 'a class instance';
}

/**
 * Returns the Avro single-object frame of `value`: the magic `c3 01`, the
 * Value schema fingerprint, then the datum.
 *
 * - `null`, and a top-level `undefined`, select the null branch.
 * - A `boolean` selects `BooleanValue`.
 * - A safe-integer `number` other than `-0`, or a signed 64-bit `bigint`,
 *   selects `LongValue`; every other finite `number` selects `DoubleValue`,
 *   as does {@link avroDouble}.
 * - A well-formed `string` selects `StringValue`; a `Uint8Array` (a Node.js
 *   `Buffer` included) selects `BytesValue`.
 * - A dense array selects `ArrayValue`. A plain object (prototype
 *   `Object.prototype` or `null`) of enumerable string-keyed data properties,
 *   or a `Map` with string keys, selects `MapValue`, written in UTF-8 key
 *   order.
 *
 * Every other value is refused with a {@link CodecError} whose `code` names
 * the reason. So is one that a worker couldn't read back: with more than
 * 1,048,576 values and map keys, or nested more than 1,024 levels deep.
 */
export function encodeValue(value: unknown): Uint8Array {
  const writer = new ByteWriter();
  writer.raw(FRAME_HEADER);
  const stack: Container[] = [];
  const open = new Set<object>();
  let current: unknown = value === undefined ? null : value;
  // Counted as the decoder does: every value and every map key.
  let values = 1;
  for (;;) {
    const container = writeValue(writer, current, stack, open);
    if (container !== null) {
      values += container.items.length * (container.keys === null ? 1 : 2);
      if (values > DEFAULT_MAX_VALUES) {
        throw new CodecError('avro_value_limit_exceeded', `a payload holds at most ${DEFAULT_MAX_VALUES} values and map keys`, pathOf(stack));
      }
      stack.push(container);
      open.add(container.object);
    }
    const top = closeFinished(writer, stack, open);
    if (top === undefined) {
      return writer.finish();
    }
    if (top.keys !== null) {
      writer.lengthPrefixed(top.keys[top.index]!);
    }
    current = top.items[top.index++];
  }
}

/**
 * Closes each innermost container whose items are all written and returns
 * the innermost one with items left, or `undefined` when none is open.
 */
function closeFinished(writer: ByteWriter, stack: Container[], open: Set<object>): Container | undefined {
  for (;;) {
    const top = stack[stack.length - 1];
    if (top === undefined || top.index < top.items.length) {
      return top;
    }
    writer.byte(0);
    stack.pop();
    open.delete(top.object);
  }
}

/** Returns the base64 text of `value`'s frame, as carried in a payload envelope's blob. */
export function encodePayload(value: unknown): string {
  return encodeBase64(encodeValue(value));
}

/**
 * Writes one value. A non-empty array or map writes its branch and block
 * count and returns the container whose items follow.
 */
function writeValue(writer: ByteWriter, value: unknown, stack: Container[], open: Set<object>): Container | null {
  if (typeof value === 'object' && value !== null) {
    return writeObject(writer, value, stack, open);
  }
  writeScalar(writer, value, stack);
  return null;
}

/** Writes `null` or a primitive, refusing the primitives that are not payload values. */
function writeScalar(writer: ByteWriter, value: unknown, stack: Container[]): void {
  switch (typeof value) {
    case 'boolean':
      writer.long(BRANCH_BOOLEAN);
      writer.byte(value ? 1 : 0);
      return;
    case 'number':
      writeNumber(writer, value, stack);
      return;
    case 'bigint':
      if (value < INT64_MIN || value > INT64_MAX) {
        throw new CodecError('integer_overflow', 'a bigint must fit the signed 64-bit range', pathOf(stack));
      }
      writer.long(BRANCH_LONG);
      writer.long(value);
      return;
    case 'string':
      if (!isWellFormed(value)) {
        throw new CodecError('invalid_utf8_string', 'strings must not contain lone surrogates; use Uint8Array for binary data', pathOf(stack));
      }
      writer.long(BRANCH_STRING);
      writer.text(value);
      return;
    case 'undefined':
      throw new CodecError('unsupported_value_type', 'undefined is only accepted as the whole payload; use null', pathOf(stack));
    case 'symbol':
      throw new CodecError('unsupported_value_type', 'a symbol is not a payload value', pathOf(stack));
    case 'function':
      throw new CodecError('unsupported_value_type', 'a function is not a payload value', pathOf(stack));
    default:
      // Only null is left: every other object is written by writeObject.
      writer.long(BRANCH_NULL);
  }
}

/** Writes a safe integer (not `-0`) as a LongValue and any other finite number as a DoubleValue. */
function writeNumber(writer: ByteWriter, value: number, stack: Container[]): void {
  if (Number.isSafeInteger(value) && !Object.is(value, -0)) {
    writer.long(BRANCH_LONG);
    writer.long(value);
  } else if (Number.isFinite(value)) {
    writer.long(BRANCH_DOUBLE);
    writer.double(value);
  } else {
    throw new CodecError('non_finite_float', 'Avro Value doubles must be finite', pathOf(stack));
  }
}

/** Writes a binary view, refusing every view but a Uint8Array. */
function writeBytes(writer: ByteWriter, view: ArrayBufferView, stack: Container[]): void {
  if (typedArrayTag.call(view) !== 'Uint8Array') {
    throw new CodecError('unsupported_value_type', 'of the binary views only Uint8Array is a payload value', pathOf(stack));
  }
  const length = typedArrayLength.call(view) as number;
  writer.long(BRANCH_BYTES);
  writer.long(length);
  if (length > 0) {
    writer.reserve(length);
    writer.bytes.set(view as Uint8Array, writer.length);
    writer.length += length;
  }
}

/**
 * Writes a non-null object: bytes, an `avroDouble`, or an array or map,
 * whose branch and block count are written and whose container is returned
 * when it has items.
 */
function writeObject(writer: ByteWriter, object: object, stack: Container[], open: Set<object>): Container | null {
  if (ArrayBuffer.isView(object)) {
    writeBytes(writer, object, stack);
    return null;
  }
  const double = doubleOf(object);
  if (double !== undefined) {
    writer.long(BRANCH_DOUBLE);
    writer.double(double);
    return null;
  }
  if (open.has(object)) {
    throw new CodecError('cyclic_value', 'the value contains itself', pathOf(stack));
  }
  if (stack.length >= MAX_DEPTH) {
    throw new CodecError('unsupported_value_type', `nesting exceeds ${MAX_DEPTH} levels`, pathOf(stack));
  }
  let isArray: boolean;
  let container: Container;
  try {
    isArray = Array.isArray(object);
    container = inspect(object, isArray, stack);
  } catch (error) {
    if (error instanceof CodecError) {
      throw error;
    }
    // A revoked Proxy, or a trap that throws.
    throw new CodecError('unsupported_value_type', 'the value could not be inspected', pathOf(stack), error);
  }
  writer.long(isArray ? BRANCH_ARRAY : BRANCH_MAP);
  if (container.items.length === 0) {
    writer.byte(0);
    return null;
  }
  writer.long(container.items.length);
  return container;
}

function inspect(object: object, isArray: boolean, stack: Container[]): Container {
  const prototype: unknown = Object.getPrototypeOf(object);
  if (isArray) {
    if (prototype !== arrayPrototype) {
      throw new CodecError('unsupported_value_type', `${describe(prototype as object)} is not a payload value`, pathOf(stack));
    }
    return arrayItems(object as unknown[], stack);
  }
  if (prototype === objectPrototype || prototype === null) {
    return objectEntries(object, stack);
  }
  if (prototype === mapPrototype) {
    return mapEntries(object as Map<unknown, unknown>, stack);
  }
  throw new CodecError(
    'unsupported_value_type',
    promiseHints.get(object)?.() ?? `${describe(prototype as object)} is not a payload value; ${object instanceof Promise ? 'add the missing `await`' : 'convert it to a plain object, array or primitive first'}`,
    pathOf(stack),
  );
}

function arrayItems(array: unknown[], stack: Container[]): Container {
  const keys = Reflect.ownKeys(array);
  const length = keys.length - 1;
  const items: unknown[] = new Array(length);
  for (let i = 0; i < length; i++) {
    const descriptor = Object.getOwnPropertyDescriptor(array, i);
    if (descriptor === undefined) {
      throw new CodecError('sparse_array', `the array has a hole at index ${i} or an own property that is not an index`, pathOf(stack));
    }
    const item = dataValue(descriptor, stack, `[${i}]`);
    items[i] = item;
  }
  // ownKeys lists every index first; anything past them besides `length` is
  // an extra own property, and a hole left an index out.
  const lengthDescriptor = Object.getOwnPropertyDescriptor(array, 'length');
  if (lengthDescriptor === undefined || lengthDescriptor.value !== length || keys[length] !== 'length') {
    throw new CodecError('sparse_array', 'the array has a hole or an own property that is not an index', pathOf(stack));
  }
  return { object: array, items, keys: null, names: null, index: 0 };
}

function objectEntries(object: object, stack: Container[]): Container {
  const entries: [Uint8Array, unknown, string][] = [];
  for (const key of Reflect.ownKeys(object)) {
    if (typeof key === 'symbol') {
      throw new CodecError('invalid_map_key', 'an object with a symbol-keyed property is not a payload value', pathOf(stack));
    }
    const descriptor = Object.getOwnPropertyDescriptor(object, key);
    if (descriptor === undefined) {
      continue;
    }
    entries.push(entry(key, dataValue(descriptor, stack, `.${key}`), stack));
  }
  return mapContainer(object, entries);
}

function mapEntries(map: Map<unknown, unknown>, stack: Container[]): Container {
  const entries: [Uint8Array, unknown, string][] = [];
  try {
    mapForEach.call(map, (item: unknown, key: unknown) => {
      if (typeof key !== 'string') {
        throw new CodecError('invalid_map_key', 'a Map payload must have only string keys', pathOf(stack));
      }
      if (item === undefined) {
        throw new CodecError('unsupported_value_type', 'undefined is only accepted as the whole payload; use null', pathOf(stack) + `.${key}`);
      }
      entries.push(entry(key, item, stack));
    });
  } catch (error) {
    if (error instanceof CodecError) {
      throw error;
    }
    throw new CodecError('unsupported_value_type', 'the Map could not be read', pathOf(stack), error);
  }
  return mapContainer(map, entries);
}

function entry(key: string, item: unknown, stack: Container[]): [Uint8Array, unknown, string] {
  if (!isWellFormed(key)) {
    throw new CodecError('invalid_utf8_string', 'map keys must not contain lone surrogates', pathOf(stack));
  }
  return [utf8Bytes(key), item, key];
}

function mapContainer(object: object, entries: [Uint8Array, unknown, string][]): Container {
  entries.sort((left, right) => compareBytes(left[0], right[0]));
  return {
    object,
    items: entries.map((e) => e[1]),
    keys: entries.map((e) => e[0]),
    names: entries.map((e) => e[2]),
    index: 0,
  };
}

function dataValue(descriptor: PropertyDescriptor, stack: Container[], at: string): unknown {
  if (descriptor.get !== undefined || descriptor.set !== undefined || !('value' in descriptor)) {
    throw new CodecError('unsupported_value_type', 'an accessor property is refused, not invoked', pathOf(stack) + at);
  }
  if (descriptor.enumerable !== true) {
    throw new CodecError('unsupported_value_type', 'a non-enumerable own property is not payload data', pathOf(stack) + at);
  }
  if (descriptor.value === undefined) {
    throw new CodecError('unsupported_value_type', 'undefined is only accepted as the whole payload; use null', pathOf(stack) + at);
  }
  return descriptor.value;
}
