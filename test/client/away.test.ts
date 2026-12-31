import assert from 'node:assert/strict';
import { describe, type TestContext, test } from 'node:test';

import { Client, type ClientOptions, ResultTimeoutError, ServerError, toEnvelope, TransportError } from '../../src/index.ts';

const running = { workflow_id: 'w', run_id: 'r', status: 'running', is_terminal: false };
const completed = { ...running, status: 'completed', closed_reason: 'completed', is_terminal: true, output_envelope: toEnvelope('done') };
const lost = (): never => {
  throw new TypeError('fetch failed');
};
const answer = (status: number, body: unknown = {}) => (): Response => new Response(JSON.stringify(body), { status });

/** A client whose Server takes the steps in turn and repeats the last one. Pauses pass at once and count on the clock. */
function client(t: TestContext, steps: (() => Response)[], options: Partial<ClientOptions> = {}) {
  let ahead = 0;
  const now = performance.now.bind(performance);
  t.mock.method(performance, 'now', () => now() + ahead);
  const timeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', ((callback: () => void, ms: number) => {
    // The waits for the answer and for the caller's timeout stay as they are.
    if (ms > 4_000) {
      return timeout(callback, ms);
    }
    return timeout(() => {
      ahead += ms;
      callback();
    }, 0);
  }) as typeof setTimeout);
  const lines: string[] = [];
  let reads = 0;
  const fetching = async (input: string): Promise<Response> => {
    if (input.includes('/task-queues/')) {
      return answer(404)();
    }
    if (input.endsWith('/cluster/info')) {
      return new Response('{}');
    }
    return (steps[Math.min(reads++, steps.length - 1)] as () => Response)();
  };
  const log = (message: string): void => void lines.push(message);
  return { lines, reads: () => reads, client: new Client({ endpoint: 'http://server', fetch: fetching, logger: { warn: log, info: log }, ...options }) };
}

describe('waiting for a result while the Server is away', () => {
  test('goes on until the Server answers, with one line at each end of the fault', async (t) => {
    const { client: subject, lines, reads } = client(t, [answer(200, running), lost, answer(502), answer(503, { reason: 'any' }), answer(504), answer(429), answer(200, running), answer(200, completed)]);
    assert.equal(await subject.handle('w', 'r').result(), 'done');
    assert.equal(reads(), 8);
    assert.deepEqual(lines, ['the Server gives no answer; waiting for workflow "w" goes on', 'the Server answers again; waiting for workflow "w" goes on']);
  });

  test('ends after 5 minutes without a timeout, and says how long the Server was away', async (t) => {
    const { client: subject, reads } = client(t, [answer(200, running), lost]);
    await assert.rejects(subject.handle('w', 'r').result(), (error) => {
      assert.ok(error instanceof TransportError);
      assert.match(error.message, /no answer from http:\/\/server.*; the Server has given no answer for (29\d|300) seconds$/);
      return true;
    });
    assert.ok(reads() > 70, String(reads()));
  });

  for (const status of [400, 401, 403, 404, 500]) {
    test(`a ${status} ends it at once`, async (t) => {
      const { client: subject, reads } = client(t, [answer(200, running), answer(status)]);
      await assert.rejects(subject.handle('w', 'r').result(), (error) => error instanceof ServerError && error.status === status);
      assert.equal(reads(), 2);
    });
  }

  test("goes on until the caller's timeout, whose error says that the Server is away", async () => {
    const subject = new Client({ endpoint: 'http://server', fetch: async () => lost(), logger: {} });
    await assert.rejects(subject.handle('w', 'r').result({ timeoutMs: 700 }), (error) => {
      assert.ok(error instanceof ResultTimeoutError);
      assert.match(error.message, /still open after 0.7 seconds: the Server has given no answer for 1 second$/);
      return true;
    });
  });

  test("the caller's signal ends it during a pause", async () => {
    const stop = new AbortController();
    const subject = new Client({ endpoint: 'http://server', fetch: async () => lost(), logger: {} });
    setTimeout(() => stop.abort(new Error('enough')), 50);
    await assert.rejects(subject.handle('w', 'r').result({ signal: stop.signal }), /enough/);
  });
});

test('waiting for an accepted update goes on while the Server is away, and a refused read ends it', async (t) => {
  const open = { workflow_id: 'w', update_id: 'u', status: 'accepted', update_status: 'accepted' };
  const settled = { ...open, status: 'completed', update_status: 'completed', result_envelope: toEnvelope(3) };
  const raised = client(t, [answer(202, open), lost, answer(503), answer(200, open), answer(502), answer(200, settled)]);
  assert.equal(await raised.client.handle('w', 'r').update('raise', [1]), 3);
  assert.equal(raised.reads(), 6);
  assert.equal(raised.lines.length, 4);
});

for (const [name, steps, count] of [
  ['a request that gets no answer', [lost], 1],
  ['a refused read', [answer(202, { workflow_id: 'w', update_id: 'u', status: 'accepted' }), answer(401)], 2],
] as const) {
  test(`${name} ends an update at once`, async (t) => {
    const { client: subject, reads } = client(t, [...steps]);
    await assert.rejects(subject.handle('w', 'r').update('raise', [1]));
    assert.equal(reads(), count);
  });
}
