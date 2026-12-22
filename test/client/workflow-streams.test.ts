import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Client, fromEnvelope, toEnvelope, TransportError, WorkflowFailedError, WorkflowStreamFailedError } from '../../src/index.ts';

const open = { stream_name: 'log', status: 'open', last_offset: 1, total_items: 2, pending_items: 1, opened_at: '2026-12-22T10:00:00Z', closed_at: null, error_reason: null, retention_seconds: null };
const item = (offset: number, payload: unknown) => ({ offset, payload: toEnvelope(payload), payload_codec: 'avro', origin: 'external' });

/** A client whose Server answers each request with the next of `answers`. */
function answering(...answers: unknown[]) {
  const calls: { url: URL; body: Record<string, unknown> | null }[] = [];
  const fetching = async (input: string, init: RequestInit): Promise<Response> => {
    calls.push({ url: new URL(input), body: typeof init.body === 'string' ? (JSON.parse(init.body) as Record<string, unknown>) : null });
    const answer = answers.shift();
    return answer instanceof Response ? answer : new Response(JSON.stringify(answer), { status: 200 });
  };
  return { calls, client: new Client({ endpoint: 'http://server', fetch: fetching }) };
}

describe('workflow streams in the client', () => {
  test('a handle without a run takes the current run once', async () => {
    const { calls, client } = answering({ workflow_id: 'a b', run_id: 'r1' }, { stream: open }, { stream: open, items: [item(0, 'x')], next_offset: 1, terminal: false });
    const stream = client.handle('a b').workflowStream('log');
    const described = await stream.describe();
    assert.deepEqual([described.name, described.status, described.isTerminal, described.lastOffset, described.closedAt], ['log', 'open', false, 1, null]);
    const page = await stream.read({ from: 0, maxItems: 1, waitSeconds: 5 });
    assert.deepEqual([page.items[0]?.payload, page.nextOffset, page.isLast], ['x', 1, false]);
    assert.deepEqual(calls.map((call) => call.url.pathname + call.url.search), [
      '/api/workflows/a%20b',
      '/api/workflows/a%20b/runs/r1/streams/log',
      '/api/workflows/a%20b/runs/r1/streams/log/items?from=0&max_items=1&wait_seconds=5',
    ]);
  });

  test('items() reads on from the next offset until the end', async () => {
    const { calls, client } = answering(
      { stream: open, items: [item(3, 'a')], next_offset: 4, terminal: false },
      { stream: open, items: [], next_offset: 4, terminal: false },
      { is_terminal: false },
      { stream: { ...open, status: 'closed' }, items: [item(4, 'b')], next_offset: 5, terminal: true },
    );
    const seen: unknown[] = [];
    for await (const { offset, payload } of client.handle('w', 'r').workflowStream('log').items({ from: 3 })) {
      seen.push([offset, payload]);
    }
    assert.deepEqual(seen, [[3, 'a'], [4, 'b']]);
    assert.deepEqual(calls.map((call) => call.url.searchParams.get('from')), ['3', '4', null, '4']);
  });

  const completed = { run_id: 'r', is_terminal: true, status: 'completed', closed_reason: 'completed' };
  const missing = new Response(JSON.stringify({ reason: 'stream_not_found' }), { status: 404 });
  const values = async (...answers: unknown[]): Promise<unknown[]> => {
    const seen: unknown[] = [];
    for await (const { payload } of answering(...answers).client.handle('w', 'r').workflowStream('log').items()) {
      seen.push(payload);
    }
    return seen;
  };

  test('items() waits for the stream to begin', async () => {
    assert.deepEqual(await values(missing.clone(), { is_terminal: false }, missing.clone(), { is_terminal: false }, { stream: { ...open, status: 'closed' }, items: [item(0, 'a')], next_offset: 1, terminal: true }), ['a']);
  });

  test('items() ends with a run that left its stream open, after what it wrote last', async () => {
    const page = (payloads: string[], next: number) => ({ stream: open, items: payloads.map((payload, index) => item(next - payloads.length + index, payload)), next_offset: next, terminal: false });
    assert.deepEqual(await values(page(['a'], 1), page([], 1), completed, page(['b'], 2), page([], 2)), ['a', 'b']);
  });

  test('items() of a stream that the closed run never began says so', async () => {
    await assert.rejects(values(missing.clone(), completed, missing.clone()), /stream_not_found/);
  });

  test('items() throws the reason of a stream that failed, after its last item', async () => {
    const seen: unknown[] = [];
    const { client } = answering({ stream: { ...open, status: 'errored', error_reason: 'model overloaded' }, items: [item(0, 'a')], next_offset: 1, terminal: true });
    await assert.rejects(
      async () => {
        for await (const { payload } of client.handle('w', 'r').workflowStream('log').items()) {
          seen.push(payload);
        }
      },
      (error: unknown) => error instanceof WorkflowStreamFailedError && error.reason === 'model overloaded' && error.streamName === 'log' && error.runId === 'r',
    );
    assert.deepEqual(seen, ['a']);
  });

  test('items() throws what result() throws when the run failed with its stream open, or without one', async () => {
    const failed = { run_id: 'r', is_terminal: true, status: 'failed', closed_reason: 'failed', failure: { message: 'boom' } };
    const nothing = { stream: open, items: [], next_offset: 0, terminal: false };
    await assert.rejects(values(nothing, failed, nothing), (error: unknown) => error instanceof WorkflowFailedError && error.message === 'boom');
    await assert.rejects(values(missing.clone(), failed, missing.clone()), WorkflowFailedError);
  });

  test('items() goes on in the run that a run continued as, unless told not to', async () => {
    const page = (payloads: string[]) => ({ stream: open, items: payloads.map((payload, index) => item(index, payload)), next_offset: payloads.length, terminal: false });
    const continued = { run_id: 'r', is_terminal: true, status: 'completed', closed_reason: 'continued', run_number: 1 };
    // Two more runs exist by the time the first one was read.
    const runs = [{ runs: [{ run_id: 'r3', run_number: 3 }], next_page_token: 't=' }, { runs: [{ run_id: 'r2', run_number: 2 }, { run_id: 'r', run_number: 1 }], next_page_token: null }];
    const answers = [page(['a']), page([]), continued, ...runs, page([]), missing.clone(), { run_id: 'r2', is_terminal: false }, { stream: { ...open, status: 'closed' }, items: [item(0, 'b')], next_offset: 1, terminal: true }];
    const { client, calls } = answering(...answers);
    const seen: unknown[] = [];
    const stream = client.handle('w', 'r').workflowStream('log');
    for await (const { runId, offset, payload } of stream.items()) {
      seen.push([runId, offset, payload]);
    }
    assert.deepEqual(seen, [['r', 0, 'a'], ['r2', 0, 'b']]);
    assert.match(calls.at(-1)?.url.pathname ?? '', /runs\/r2\/streams/);
    assert.deepEqual(calls.filter((call) => call.url.pathname.endsWith('/runs')).map((call) => call.url.searchParams.get('next_page_token')), [null, 't=']);
    const only: unknown[] = [];
    for await (const { payload } of answering(page(['a']), page([]), continued, page([])).client.handle('w', 'r').workflowStream('log').items({ followContinueAsNew: false })) {
      only.push(payload);
    }
    assert.deepEqual(only, ['a']);
  });

  test('an item stored by reference names it and has no payload', async () => {
    const byField = { offset: 0, payload: null, payload_reference: 's3://bucket/a' };
    const inEnvelope = { offset: 1, payload: { codec: 'avro', external_storage: { uri: 's3://bucket/b' } }, payload_reference: null };
    const { client } = answering({ stream: open, items: [byField, inEnvelope, item(2, 'x')], next_offset: 3, terminal: false });
    const { items } = await client.handle('w', 'r').workflowStream('log').read();
    assert.deepEqual(items.map(({ payload, payloadReference }) => [payload, payloadReference]), [[null, 's3://bucket/a'], [null, 's3://bucket/b'], ['x', null]]);
  });

  test('append sends keys and the limit, and an end sends its reason', async () => {
    const { calls, client } = answering({ stream: open, accepted_offsets: [0, 1], accepted: 1, deduped: 1 }, { stream: { ...open, status: 'errored', error_reason: 'gone' } });
    const stream = client.handle('w', 'r').workflowStream('log');
    const result = await stream.append([{ payload: 1, idempotencyKey: 'k' }, { payload: undefined, contentType: 'text/plain' }], { maxPendingItems: 9 });
    assert.deepEqual([result.offsets, result.accepted, result.deduped], [[0, 1], 1, 1]);
    const sent = calls[0]?.body as { items: Record<string, unknown>[]; max_pending_items: number };
    assert.equal(sent.max_pending_items, 9);
    assert.deepEqual(sent.items.map((each) => [fromEnvelope(each['payload']), each['idempotency_key'], each['content_type'], each['origin']]), [[1, 'k', undefined, 'external'], [null, undefined, 'text/plain', 'external']]);
    assert.equal((await stream.fail('gone', { retentionSeconds: 5 })).errorReason, 'gone');
    assert.deepEqual(calls[1]?.body, { retention_seconds: 5, error_reason: 'gone' });
  });

  test('wrong options and answers are refused', async () => {
    const { client } = answering({ streams: [open] }, { stream: { status: 'odd' } }, { stream: open, items: null }, { streams: null });
    const handle = client.handle('w', 'r');
    assert.equal((await handle.workflowStreams()).length, 1);
    const stream = handle.workflowStream('log');
    await assert.rejects(stream.describe(), TransportError);
    await assert.rejects(stream.read(), TransportError);
    await assert.rejects(handle.workflowStreams(), TransportError);
    for (const options of [{ from: -1 }, { maxItems: 501 }, { waitSeconds: 61 }, { waitSeconds: 0.5 }]) {
      await assert.rejects(stream.read(options), TypeError);
    }
    assert.throws(() => handle.workflowStream('no spaces'), TypeError);
  });
});
