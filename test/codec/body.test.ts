import assert from 'node:assert/strict';
import { test } from 'node:test';

import { CodecError, DEFAULT_MAX_RESPONSE_BYTES, readBodyWithLimit, ResponseTooLargeError } from '../../src/index.ts';

/** A pull stream of `count` chunks of `size` bytes that records how many it handed out. */
function chunked(count: number, size: number): { stream: ReadableStream<Uint8Array>; pulled: () => number; cancelled: () => boolean } {
  let pulled = 0;
  let cancelled = false;
  const chunk = new Uint8Array(size).fill(0x61);
  const stream = new ReadableStream<Uint8Array>(
    {
      pull(controller) {
        if (pulled === count) {
          controller.close();
          return;
        }
        pulled++;
        controller.enqueue(chunk.slice());
      },
      cancel() {
        cancelled = true;
      },
    },
    { highWaterMark: 0 },
  );
  return { stream, pulled: () => pulled, cancelled: () => cancelled };
}

async function rejectsTooLarge(promise: Promise<unknown>, limit: number): Promise<void> {
  await assert.rejects(promise, (error: unknown) => {
    assert.ok(error instanceof ResponseTooLargeError);
    assert.ok(error instanceof CodecError);
    assert.equal(error.code, 'response_too_large');
    assert.equal(error.limitBytes, limit);
    return true;
  });
}

test('the default limit is 32 MiB', () => {
  assert.equal(DEFAULT_MAX_RESPONSE_BYTES, 33_554_432);
});

test('a body of exactly the limit is read whole', async () => {
  const body = await readBodyWithLimit(new Response(new Uint8Array(1000).fill(7)), { maxBytes: 1000 });
  assert.equal(body.length, 1000);
  assert.equal(body[999], 7);
  const { stream } = chunked(10, 100);
  const joined = await readBodyWithLimit(stream, { maxBytes: 1000 });
  assert.equal(joined.length, 1000);
  assert.ok(joined.every((b) => b === 0x61));
});

test('one byte over the limit is refused', async () => {
  await rejectsTooLarge(readBodyWithLimit(new Response(new Uint8Array(1001)), { maxBytes: 1000 }), 1000);
  const { stream, cancelled } = chunked(11, 91);
  await rejectsTooLarge(readBodyWithLimit(stream, { maxBytes: 1000 }), 1000);
  assert.equal(cancelled(), true);
});

test('reading stops at the chunk that crosses the limit and cancels the stream', async () => {
  const { stream, pulled, cancelled } = chunked(1_000_000, 1024);
  await rejectsTooLarge(readBodyWithLimit(stream, { maxBytes: 10 * 1024 }), 10 * 1024);
  assert.equal(pulled(), 11);
  assert.equal(cancelled(), true);
});

test('the default limit admits 32 MiB and refuses one byte more', async () => {
  const mib = 1024 * 1024;
  const exact = chunked(32, mib);
  assert.equal((await readBodyWithLimit(exact.stream)).length, DEFAULT_MAX_RESPONSE_BYTES);
  const over = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new Uint8Array(DEFAULT_MAX_RESPONSE_BYTES));
      controller.enqueue(new Uint8Array(1));
      controller.close();
    },
  });
  await rejectsTooLarge(readBodyWithLimit(over), DEFAULT_MAX_RESPONSE_BYTES);
});

test('a Response without a body reads as empty, and a zero limit admits only that', async () => {
  assert.equal((await readBodyWithLimit(new Response(null))).length, 0);
  assert.equal((await readBodyWithLimit({ body: null }, { maxBytes: 0 })).length, 0);
  await rejectsTooLarge(readBodyWithLimit(new Response('x'), { maxBytes: 0 }), 0);
});

test('a read body releases its lock and the result is a plain Uint8Array', async () => {
  const { stream } = chunked(1, 4);
  const body = await readBodyWithLimit(stream);
  assert.equal(stream.locked, false);
  assert.equal(Object.getPrototypeOf(body), Uint8Array.prototype);
});

test('invalid limits and chunks are refused', async () => {
  for (const bad of [-1, 1.5, Number.NaN]) {
    await assert.rejects(readBodyWithLimit(new Response('x'), { maxBytes: bad }), RangeError);
  }
  const strings = new ReadableStream({
    start(controller) {
      controller.enqueue('text');
      controller.close();
    },
  });
  await assert.rejects(readBodyWithLimit(strings as ReadableStream<Uint8Array>), TypeError);
});
