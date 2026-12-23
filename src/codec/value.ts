// The JavaScript shapes of an Avro Value, and the explicit double adapter.

import { CodecError } from './errors.ts';

/** A decoded Value in the default `number` long mode. */
export type PayloadValue =
  | null
  | boolean
  | number
  | string
  | Uint8Array
  | PayloadValue[]
  | { [key: string]: PayloadValue };

/** A decoded Value in `bigint` long mode: every `LongValue` is a `bigint`, every `DoubleValue` a `number`. */
export type BigIntPayloadValue =
  | null
  | boolean
  | bigint
  | number
  | string
  | Uint8Array
  | BigIntPayloadValue[]
  | { [key: string]: BigIntPayloadValue };

/**
 * A value the encoder accepts. The encoder takes `unknown` and checks every
 * value at run time, because payloads come from workflow code; this type
 * documents the accepted shapes. A top-level `undefined` also encodes as
 * `null`.
 *
 * | Value | Encodes as |
 * | --- | --- |
 * | a safe integer, or a `bigint` of 64 bits | long |
 * | another finite number, or {@link avroDouble} | double |
 * | `Uint8Array` | bytes |
 * | `null`, a boolean, a string, an array, a plain object | the same |
 *
 * A `Date` or another class instance, a function, a symbol, `undefined` inside a
 * value, a cycle, a sparse array, `NaN` and an infinity are refused with a
 * {@link CodecError}. Send a date as an ISO 8601 string.
 */
export type EncodableValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | AvroDouble
  | readonly EncodableValue[]
  | ReadonlyMap<string, EncodableValue>
  | { readonly [key: string]: EncodableValue };

let unwrapDouble: (value: object) => number | undefined;

/**
 * A `number` that encodes as `DoubleValue` even when it is integral. Create
 * one with {@link avroDouble}.
 */
export class AvroDouble {
  readonly #value: number;

  private constructor(value: number) {
    this.#value = value;
    Object.freeze(this);
  }

  /** The wrapped number. */
  get value(): number {
    return this.#value;
  }

  static {
    // A private-name check reads no property and runs no Proxy trap.
    unwrapDouble = (value: object) => (#value in value ? value.#value : undefined);
  }

  /** @internal Use {@link avroDouble}. */
  static of(value: number): AvroDouble {
    if (typeof value !== 'number') {
      throw new CodecError('unsupported_value_type', 'avroDouble() takes a number');
    }
    if (!Number.isFinite(value)) {
      throw new CodecError('non_finite_float', 'Avro Value doubles must be finite');
    }
    return new AvroDouble(value);
  }
}

/**
 * Selects `DoubleValue` for `value`. JavaScript cannot tell `7` from `7.0`,
 * so an integral `number` otherwise encodes as `LongValue`:
 *
 * ```ts
 * encodePayload({ ratio: avroDouble(7) }); // DoubleValue 7.0
 * ```
 */
export function avroDouble(value: number): AvroDouble {
  return AvroDouble.of(value);
}

/** The number inside an {@link AvroDouble}, or `undefined` for any other object. */
export function doubleOf(value: object): number | undefined {
  return unwrapDouble(value);
}
