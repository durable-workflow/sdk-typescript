import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { CodecError } from '../../src/index.ts';
import type { CodecErrorCode } from '../../src/index.ts';

const root = join(import.meta.dirname, '..', '..');

export function fixture<T>(name: string): T {
  return JSON.parse(readFileSync(join(root, 'fixtures', 'codec', name), 'utf8')) as T;
}

export const HEADER = [0xc3, 0x01, 0xe2, 0xa3, 0x3d, 0xff, 0x55, 0x80, 0x22, 0x37];

/** A Value frame: the header followed by `datum`. */
export function frame(...datum: (number | string)[]): Uint8Array {
  const bytes: number[] = [...HEADER];
  for (const part of datum) {
    if (typeof part === 'string') {
      for (const c of part) {
        bytes.push(c.charCodeAt(0));
      }
    } else {
      bytes.push(part);
    }
  }
  return Uint8Array.from(bytes);
}

export function base64(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString('base64');
}

export function fromBase64(text: string): Uint8Array {
  return new Uint8Array(Buffer.from(text, 'base64'));
}

export function hex(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString('hex');
}

/** Asserts that `fn` throws a CodecError with `code`, and returns it. */
export function throwsCode(fn: () => unknown, code: CodecErrorCode, message?: string): CodecError {
  let caught: unknown;
  try {
    fn();
  } catch (error) {
    caught = error;
  }
  assert.ok(caught instanceof CodecError, `${message ?? 'expected a CodecError'}: got ${String(caught)}`);
  assert.equal(caught.code, code, `${message ?? ''} ${caught.message}`);
  return caught;
}

/** The frame of `levels` arrays, each holding the next, around a null. */
export function nestedArrayFrame(levels: number): Uint8Array {
  const datum: number[] = [];
  for (let i = 0; i < levels; i++) {
    datum.push(0x0c, 0x02);
  }
  datum.push(0x00);
  for (let i = 0; i < levels; i++) {
    datum.push(0x00);
  }
  return frame(...datum);
}

/** The frame of `levels` maps, each holding the next under key "k", around a null. */
export function nestedMapFrame(levels: number): Uint8Array {
  const datum: (number | string)[] = [];
  for (let i = 0; i < levels; i++) {
    datum.push(0x0e, 0x02, 0x02, 'k');
  }
  datum.push(0x00);
  for (let i = 0; i < levels; i++) {
    datum.push(0x00);
  }
  return frame(...datum);
}

/** The frame of one array block of `n` nulls. */
export function nullArrayFrame(n: number): Uint8Array {
  const count: number[] = [];
  let zigzag = n * 2;
  while (zigzag >= 0x80) {
    count.push((zigzag & 0x7f) | 0x80);
    zigzag = Math.floor(zigzag / 128);
  }
  count.push(zigzag);
  const bytes = new Uint8Array(HEADER.length + 1 + count.length + n + 1);
  bytes.set(HEADER);
  bytes[HEADER.length] = 0x0c;
  bytes.set(count, HEADER.length + 1);
  return bytes;
}
