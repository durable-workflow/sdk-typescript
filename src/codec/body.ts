// Reads an HTTP response body as a stream and stops at a byte limit, so an
// oversized answer is refused before any of it is decoded.

import { ResponseTooLargeError } from './errors.ts';
import { DEFAULT_MAX_RESPONSE_BYTES } from './limits.ts';

/** Anything with a WHATWG body stream, such as a fetch `Response`. */
export interface BodySource {
  /** The body stream, or `null` for a response with no body. */
  readonly body: ReadableStream<Uint8Array> | null;
}

/** Options for {@link readBodyWithLimit}. */
export interface ReadBodyOptions {
  /** The most bytes the body may have, default 32 MiB (33,554,432). */
  readonly maxBytes?: number;
}

/**
 * Reads a whole response body into one `Uint8Array`. As soon as more than
 * `maxBytes` have arrived, the stream is cancelled and a
 * {@link ResponseTooLargeError} (code `response_too_large`) is thrown; a body
 * of exactly `maxBytes` is accepted. A `Response` with no body reads as empty.
 */
export async function readBodyWithLimit(
  source: ReadableStream<Uint8Array> | BodySource,
  options?: ReadBodyOptions,
): Promise<Uint8Array> {
  const maxBytes = options?.maxBytes ?? DEFAULT_MAX_RESPONSE_BYTES;
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) {
    throw new RangeError('maxBytes must be a non-negative integer');
  }
  const stream = isStream(source) ? source : source.body;
  if (stream === null) {
    return new Uint8Array(0);
  }
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      if (!(value instanceof Uint8Array)) {
        throw new TypeError('a response body stream must yield Uint8Array chunks');
      }
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new ResponseTooLargeError(maxBytes);
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  if (chunks.length === 1) {
    const only = chunks[0]!;
    return new Uint8Array(only.buffer, only.byteOffset, only.byteLength);
  }
  const body = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

function isStream(source: ReadableStream<Uint8Array> | BodySource): source is ReadableStream<Uint8Array> {
  return typeof (source as ReadableStream<Uint8Array>).getReader === 'function';
}
