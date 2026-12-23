// Payload envelopes at the wire boundary. An inline payload is
// `{"codec": "avro", "blob": "<base64 Avro single-object frame>"}`; an
// external one carries `external_payload` in place of `blob`, and the client
// and worker resolve it to the inline form (external-payload.ts) before it
// reaches these functions. Workflow and activity code only ever see decoded
// values.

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

/**
 * How `LongValue`s decode: `number` (refusing unsafe integers) or `bigint`.
 *
 * With `number`, an integer beyond ±(2^53−1) is refused with `unsafe_integer`.
 */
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
 * Decodes an inline Avro envelope. A missing payload (`null` or absent)
 * decodes as `null`. Any other shape, such as a bare JSON value, is refused
 * with `CodecError` `payload_envelope_unsupported`. So is an external
 * payload envelope, which needs a fetch first: the client and the worker
 * resolve those before decoding, and `Client.resolveExternalPayloads` does it
 * for values read some other way.
 */
export function fromEnvelope(value: unknown, options: PayloadOptions = {}): unknown {
  if (value === null || value === undefined) {
    return null;
  }
  if (!isEnvelope(value)) {
    const codec = value !== null && typeof value === 'object' ? (value as Record<string, unknown>)['codec'] : undefined;
    if (value !== null && typeof value === 'object' && Object.hasOwn(value, 'external_payload')) {
      throw new CodecError('payload_envelope_unsupported', 'the payload is an external payload reference; resolve it before decoding');
    }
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
