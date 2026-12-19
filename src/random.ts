// Random identifiers from the Web Crypto API, which Node.js, Bun, Deno,
// Cloudflare Workers and browsers all provide as `globalThis.crypto`.
//
// Request ids are idempotency keys, worker ids name a worker to the Server
// and wire nonces must not be guessable, so none of them may come from
// `Math.random()`.

/** The part of the Web Crypto API this module uses. */
export interface RandomSource {
  randomUUID?: () => string;
  getRandomValues?: <T extends Uint8Array>(array: T) => T;
}

function hex(bytes: Uint8Array, from: number, to: number): string {
  let text = '';
  for (let index = from; index < to; index++) {
    text += (bytes[index] as number).toString(16).padStart(2, '0');
  }
  return text;
}

/**
 * A random (version 4) UUID from `crypto.randomUUID()`, or built from
 * `crypto.getRandomValues()` where `randomUUID` is missing (a browser page
 * outside a secure context). Throws when the runtime has neither.
 */
export function randomUUID(source: RandomSource | undefined = (globalThis as { crypto?: RandomSource }).crypto): string {
  if (typeof source?.randomUUID === 'function') {
    return source.randomUUID();
  }
  if (typeof source?.getRandomValues === 'function') {
    const bytes = source.getRandomValues(new Uint8Array(16));
    bytes[6] = ((bytes[6] as number) & 0x0f) | 0x40;
    bytes[8] = ((bytes[8] as number) & 0x3f) | 0x80;
    return `${hex(bytes, 0, 4)}-${hex(bytes, 4, 6)}-${hex(bytes, 6, 8)}-${hex(bytes, 8, 10)}-${hex(bytes, 10, 16)}`;
  }
  throw new Error('a random identifier needs the Web Crypto API (globalThis.crypto)');
}
