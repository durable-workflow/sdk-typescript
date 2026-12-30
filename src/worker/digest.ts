/** The SHA-256 of a string in hex, or undefined where the runtime has no Web Crypto digest. */
export async function sha256Hex(source: string): Promise<string | undefined> {
  const subtle = (globalThis as { crypto?: { subtle?: { digest?: (algorithm: string, data: Uint8Array) => Promise<ArrayBuffer> } } }).crypto?.subtle;
  if (typeof subtle?.digest !== 'function') {
    return undefined;
  }
  const digest = new Uint8Array(await subtle.digest('SHA-256', new TextEncoder().encode(source)));
  return [...digest].map((byte) => byte.toString(16).padStart(2, '0')).join('');
}
