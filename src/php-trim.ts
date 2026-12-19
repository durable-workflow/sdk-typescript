// PHP's `trim`, which Native applies to a local activity's message and
// failure type before it records them.

/** The characters PHP's `trim` strips by default: space, tab, LF, CR, NUL and vertical tab. */
const PHP_TRIM_CODES: ReadonlySet<number> = new Set([0x20, 0x09, 0x0a, 0x0d, 0x00, 0x0b]);

/** `value` without the leading and trailing characters PHP's `trim` strips. */
export function phpTrim(value: string): string {
  let start = 0;
  let end = value.length;
  while (start < end && PHP_TRIM_CODES.has(value.charCodeAt(start))) {
    start++;
  }
  while (end > start && PHP_TRIM_CODES.has(value.charCodeAt(end - 1))) {
    end--;
  }
  return value.slice(start, end);
}
