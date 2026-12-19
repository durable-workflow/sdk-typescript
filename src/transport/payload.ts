// Payload envelopes at the wire boundary. Every payload the SDK sends or
// reads is `{"codec": "avro", "blob": "<base64 Avro single-object frame>"}`.
// Workflow and activity code only ever see decoded values.

import { decodePayload, type DecodeOptions } from '../codec/decode.ts';
import { encodePayload } from '../codec/encode.ts';
import { CodecError } from '../codec/errors.ts';

/** A payload on the wire: an inline Avro envelope. */
export interface PayloadEnvelope {
  /** Always `avro`. */
  codec: 'avro';
  /** The base64-encoded Avro single-object frame. */
  blob: string;
}

/** How `LongValue`s decode: `number` (refusing unsafe integers) or `bigint`. */
export type LongDecoding = 'number' | 'bigint';

/** Options for decoding envelopes. */
export interface PayloadOptions {
  /** How `LongValue`s decode (default `number`). */
  longs?: LongDecoding;
}

/** Encodes one value as an Avro envelope. Throws a `CodecError` for a value the codec refuses. */
export function toEnvelope(value: unknown): PayloadEnvelope {
  return { codec: 'avro', blob: encodePayload(value) };
}

/** Whether a wire value has the envelope shape. */
export function isEnvelope(value: unknown): value is PayloadEnvelope {
  return (
    value !== null &&
    typeof value === 'object' &&
    (value as Record<string, unknown>)['codec'] === 'avro' &&
    typeof (value as Record<string, unknown>)['blob'] === 'string'
  );
}

/**
 * Decodes an Avro envelope. A missing payload (`null` or absent) decodes as
 * `null`. Any other shape, such as a bare JSON value or an external payload
 * reference, is refused with `CodecError` `payload_envelope_unsupported`.
 */
export function fromEnvelope(value: unknown, options: PayloadOptions = {}): unknown {
  if (value === null || value === undefined) {
    return null;
  }
  if (!isEnvelope(value)) {
    const codec = value !== null && typeof value === 'object' ? (value as Record<string, unknown>)['codec'] : undefined;
    throw new CodecError(
      'payload_envelope_unsupported',
      typeof codec === 'string'
        ? `the payload uses codec ${JSON.stringify(codec)}; this SDK reads only inline avro envelopes`
        : 'the payload is not an avro envelope',
    );
  }
  const decodeOptions: DecodeOptions = options.longs === 'bigint' ? { longs: 'bigint' } : {};
  return decodePayload(value.blob, decodeOptions);
}

/** Encodes an argument list (`input`, `arguments`). */
export function encodeArguments(args: readonly unknown[]): PayloadEnvelope {
  return toEnvelope([...args]);
}

/** Decodes an argument list. A missing payload is an empty list; a non-list value is one argument. */
export function decodeArguments(value: unknown, options: PayloadOptions = {}): unknown[] {
  const decoded = fromEnvelope(value, options);
  if (decoded === null) {
    return [];
  }
  return Array.isArray(decoded) ? decoded : [decoded];
}
