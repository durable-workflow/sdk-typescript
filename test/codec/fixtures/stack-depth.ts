// Measures how deep the call stack can already be while the codec still
// decodes and encodes a payload, for a one-level and a 1,024-level payload,
// and for a recursive walk of the 1,024-level value as a negative control.
// test/codec/limits.test.ts runs this in a child process with the optimizing
// tiers off, so every frame has one size and the numbers are exact.
//
// Prints one JSON line: { shallow, deep, recursive } in probe frames.

import { decodeValue, encodeValue, MAX_DEPTH } from '../../../src/index.ts';
import { nestedArrayFrame, nestedMapFrame } from '../helpers.ts';

const shallow = [nestedArrayFrame(1), nestedMapFrame(1)] as const;
const deep = [nestedArrayFrame(MAX_DEPTH), nestedMapFrame(MAX_DEPTH)] as const;
const shallowValue = decodeValue(shallow[0]);
const deepValue = decodeValue(deep[0]);

const codec = (frames: readonly [Uint8Array, Uint8Array], value: unknown) => (): void => {
  decodeValue(frames[0]);
  decodeValue(frames[1]);
  encodeValue(value);
};

// What a decoder that recursed once per level would do.
const walk = (value: unknown): unknown => (Array.isArray(value) ? value.map(walk) : value);

function fits(depth: number, action: () => void): boolean {
  const descend = (left: number): void => {
    if (left > 0) {
      descend(left - 1);
    } else {
      action();
    }
  };
  try {
    descend(depth);
    return true;
  } catch (error) {
    if (error instanceof RangeError && /call stack/i.test(error.message)) {
      return false;
    }
    throw error;
  }
}

/** The largest probe depth at which `action` still completes. */
function headroom(action: () => void): number {
  let low = 0;
  let high = 1;
  while (fits(high, action)) {
    low = high;
    high *= 2;
  }
  while (high - low > 1) {
    const middle = Math.floor((low + high) / 2);
    if (fits(middle, action)) {
      low = middle;
    } else {
      high = middle;
    }
  }
  return low;
}

console.log(
  JSON.stringify({
    shallow: headroom(codec(shallow, shallowValue)),
    deep: headroom(codec(deep, deepValue)),
    recursive: headroom(() => {
      walk(deepValue);
    }),
  }),
);
