import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  Client,
  decodeArguments,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  ServerError,
  TimeoutCleanupNotSupportedError,
  toEnvelope,
  WorkflowClosedError,
  WorkflowContinuedAsNewError,
  WorkflowFailedError,
  TransportError,
  WorkflowQueryFailedError,
  WorkflowUpdateFailedError,
  ResultTimeoutError,
} from '../../src/index.ts';

type Route = (body: Record<string, unknown>, url: URL) => { status?: number; body: unknown };

function server(routes: Record<string, Route | Route[]>) {
  const calls: Array<{ method: string; path: string; body: Record<string, unknown>; url: URL; headers: Record<string, string> }> = [];
  const fetch = async (input: string, init: RequestInit): Promise<Response> => {
    const url = new URL(input);
    const path = url.pathname.replace(/^\/api/, '');
    if (path === '/cluster/info') {
      return new Response('{}'); // no external storage
    }
    const body = typeof init.body === 'string' ? (JSON.parse(init.body) as Record<string, unknown>) : {};
    calls.push({ method: String(init.method), path, body, url, headers: init.headers as Record<string, string> });
    const key = `${String(init.method)} ${path}`;
    const route = routes[key];
    const handler = Array.isArray(route) ? (route.length > 1 ? route.shift() : route[0]) : route;
    if (handler === undefined) {
      return new Response(JSON.stringify({ reason: 'not_found' }), { status: 404 });
    }
    const answer = handler(body, url);
    return new Response(JSON.stringify(answer.body), { status: answer.status ?? 200 });
  };
  return { calls, client: new Client({ endpoint: 'http://server', token: 'op', namespace: 'orders', fetch }) };
}

const order = defineWorkflow('orders.process', async (_ctx, id: string, rush: boolean) => ({ id, rush }));

describe('Client', () => {
  test('start encodes the input and binds the handle to the run', async () => {
    const { calls, client } = server({
      'POST /workflows': (body) => ({ status: 201, body: { workflow_id: body['workflow_id'], run_id: 'run-1', outcome: 'started_new' } }),
    });
    const handle = await client.start(order, {
      workflowId: 'order-42',
      taskQueue: 'orders',
      args: ['order-42', true],
      executionTimeoutSeconds: 3600,
      duplicatePolicy: 'fail',
    });
    assert.equal(handle.workflowId, 'order-42');
    assert.equal(handle.runId, 'run-1');
    assert.equal(handle.startOutcome, 'started_new');
    const [start] = calls;
    assert.equal(start?.headers['X-Durable-Workflow-Control-Plane-Version'], '2');
    assert.equal(start?.headers['X-Namespace'], 'orders');
    assert.equal(start?.body['workflow_type'], 'orders.process');
    assert.equal(start?.body['task_queue'], 'orders');
    assert.equal(start?.body['execution_timeout_seconds'], 3600);
    assert.equal(start?.body['duplicate_policy'], 'fail');
    assert.deepEqual(decodeArguments(start?.body['input']), ['order-42', true]);
  });

  test('result reads the run soon, then less often', async (t) => {
    const reads: number[] = [];
    const open = { body: { workflow_id: 'w', run_id: 'r', status: 'running', is_terminal: false } };
    const { client } = server({ 'GET /workflows/w': () => { reads.push(Date.now()); return open; } });
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const stop = new AbortController();
    const waiting = client.handle('w').result({ signal: stop.signal });
    for (let ms = 0; ms < 3_000; ms += 5) {
      await new Promise((resolve) => setImmediate(resolve));
      t.mock.timers.tick(5);
    }
    const pauses = reads.slice(1).map((at, index) => at - (reads[index] as number));
    assert.deepEqual([pauses[0], pauses[1], pauses[2]].map((ms) => Math.round((ms as number) / 10) * 10), [50, 80, 120]);
    assert.equal(Math.max(...pauses), 500);
    stop.abort(new Error('enough'));
    await assert.rejects(waiting, /enough/);
  });

  test('result stops at timeoutMs, and an abort of the caller stays what it is', async () => {
    const open = { body: { workflow_id: 'w', run_id: 'r', status: 'running', is_terminal: false } };
    const { client } = server({ 'GET /workflows/w': () => open });
    await assert.rejects(client.handle('w').result({ timeoutMs: 60 }), (error: unknown) => {
      assert.ok(error instanceof ResultTimeoutError);
      assert.equal(error.message, 'workflow "w" was still open after 0.06 seconds');
      return error.workflowId === 'w' && error.timeoutMs === 60 && error.waitingFor === null;
    });
    await assert.rejects(client.handle('w').result({ timeoutMs: 5_000, signal: AbortSignal.timeout(30) }), { name: 'TimeoutError' });
    for (const timeoutMs of [0, -1, Number.NaN, 2 ** 31]) {
      await assert.rejects(client.handle('w').result({ timeoutMs }), TypeError);
    }
  });

  test('result polls the run until it closes and decodes the output', async () => {
    const { calls, client } = server({
      'GET /workflows/w/runs/r': [
        () => ({ body: { workflow_id: 'w', run_id: 'r', status: 'running', is_terminal: false } }),
        () => ({ body: { workflow_id: 'w', run_id: 'r', status: 'completed', is_terminal: true, closed_reason: 'completed', output_envelope: toEnvelope({ ok: 1 }) } }),
      ],
    });
    assert.deepEqual(await client.handle('w', 'r').result({ pollIntervalMs: 1 }), { ok: 1 });
    assert.equal(calls.length, 2);
  });

  test('result follows a continue-as-new chain, or reports it when asked not to', async () => {
    const routes = {
      'GET /workflows/w/runs/r1': () => ({ body: { workflow_id: 'w', run_id: 'r1', status: 'completed', is_terminal: true, closed_reason: 'continued' } }),
      'GET /workflows/w': () => ({ body: { workflow_id: 'w', run_id: 'r2', status: 'running', is_terminal: false } }),
      'GET /workflows/w/runs/r2': () => ({ body: { workflow_id: 'w', run_id: 'r2', status: 'completed', is_terminal: true, closed_reason: 'completed', output_envelope: toEnvelope('final') } }),
    };
    assert.equal(await server(routes).client.handle('w', 'r1').result({ pollIntervalMs: 1 }), 'final');
    await assert.rejects(server(routes).client.handle('w', 'r1').result({ followContinueAsNew: false }), WorkflowContinuedAsNewError);
  });

  test('a failed run throws WorkflowFailedError with the recorded type; cancelled throws WorkflowClosedError', async () => {
    const failed = server({
      'GET /workflows/w': () => ({
        body: {
          workflow_id: 'w',
          run_id: 'r',
          status: 'failed',
          is_terminal: true,
          failure: { message: 'card declined', exception_type: 'PaymentDeclined', non_retryable: true },
        },
      }),
    });
    await assert.rejects(failed.client.handle('w').result(), (error: unknown) => {
      assert.ok(error instanceof WorkflowFailedError);
      assert.equal(error.message, 'card declined');
      assert.equal(error.failureType, 'PaymentDeclined');
      assert.equal(error.nonRetryable, true);
      return true;
    });
    const cancelled = server({
      'GET /workflows/w': () => ({ body: { workflow_id: 'w', run_id: 'r', status: 'cancelled', is_terminal: true, closed_reason: 'cancelled' } }),
    });
    await assert.rejects(cancelled.client.handle('w').result(), (error: unknown) => error instanceof WorkflowClosedError && error.status === 'cancelled');
  });

  test('a timed-out run, which Native reports as failed with closed_reason timed_out, throws WorkflowClosedError with the timeout kind', async () => {
    const timedOut = server({
      'GET /workflows/w': () => ({
        body: {
          workflow_id: 'w',
          run_id: 'r',
          status: 'failed',
          closed_reason: 'timed_out',
          is_terminal: true,
          failure: { message: 'Workflow run deadline expired.', reason: 'run_timeout', failure_category: 'timeout', non_retryable: false },
        },
      }),
    });
    await assert.rejects(timedOut.client.handle('w').result(), (error: unknown) => {
      assert.ok(error instanceof WorkflowClosedError);
      assert.equal(error.status, 'failed');
      assert.equal(error.closedReason, 'timed_out');
      assert.equal(error.timeoutKind, 'run_timeout');
      assert.equal(error.message, 'workflow w timed out (run_timeout)');
      return true;
    });
  });

  test('signal, query and update use run-scoped routes and Avro arguments', async () => {
    const approve = defineSignal<[string]>('approve');
    const status = defineQuery<[], string>('status');
    const bump = defineUpdate<[number], number>('bump');
    const { calls, client } = server({
      'POST /workflows/w/runs/r/signal/approve': () => ({ status: 202, body: { command_id: 'c1', run_id: 'r' } }),
      'POST /workflows/w/runs/r/query/status': () => ({ body: { result_envelope: toEnvelope('waiting') } }),
      'POST /workflows/w/runs/r/update/bump': (body) => ({ body: { update_id: 'u1', update_status: 'completed', request_id: body['request_id'], result_envelope: toEnvelope(6) } }),
    });
    const handle = client.handle('w', 'r');
    const receipt = await handle.signal(approve, 'alice');
    assert.match(String(calls[0]?.body['request_id']), /^sdk-typescript-[0-9a-f-]{36}$/);
    assert.deepEqual(receipt, { commandId: 'c1', runId: 'r', requestId: calls[0]?.body['request_id'], retained: false, intentVerified: true });
    assert.equal(await handle.query(status), 'waiting');
    assert.equal(await handle.update(bump, [5], { requestId: 'req-1' }), 6);
    assert.deepEqual(decodeArguments(calls[0]?.body['input']), ['alice']);
    assert.deepEqual(decodeArguments(calls[1]?.body['input']), []);
    assert.equal(calls[2]?.body['request_id'], 'req-1');
    assert.equal(calls[2]?.body['wait_for'], 'completed');
    assert.deepEqual(decodeArguments(calls[2]?.body['input']), [5]);
  });

  test('a signal sent with its own request key reports a retained admission', async () => {
    const approve = defineSignal<[string]>('approve');
    const { calls, client } = server({
      'POST /workflows/w/signal/approve': [
        (body) => ({ status: 202, body: { command_id: 'c1', run_id: 'r1', request_id: body['request_id'], retained: false, intent_verified: true } }),
        (body) => ({ body: { command_id: 'c1', run_id: 'r1', request_id: body['request_id'], retained: true, intent_verified: true } }),
        (body) => ({ body: { command_id: 'c0', run_id: 'r0', request_id: body['request_id'], retained: true, intent_verified: false } }),
      ],
    });
    const handle = client.handle('w');
    const abort = new AbortController();
    const first = await handle.signalWithOptions(approve, ['alice'], { requestId: 'approve-order-42', signal: abort.signal });
    const retry = await handle.signalWithOptions(approve, ['alice'], { requestId: 'approve-order-42' });
    assert.deepEqual(first, { commandId: 'c1', runId: 'r1', requestId: 'approve-order-42', retained: false, intentVerified: true });
    assert.deepEqual(retry, { ...first, retained: true });
    assert.equal(calls[0]?.body['request_id'], 'approve-order-42');
    assert.deepEqual(decodeArguments(calls[1]?.body['input']), ['alice']);
    const legacy = await handle.signalWithOptions(approve, ['alice'], { requestId: 'old-key' });
    assert.equal(legacy.retained, true);
    assert.equal(legacy.intentVerified, false);
  });

  test('a request key the Server would refuse is refused before sending', async () => {
    const approve = defineSignal<[string]>('approve');
    const bump = defineUpdate<[number], number>('bump');
    const { calls, client } = server({});
    const handle = client.handle('w', 'r');
    for (const requestId of ['', '   ', 'x'.repeat(256), '\uD800', 'workflow-signal:abc', 'dw-bridge:abc', '  DW-Bridge:abc', 7]) {
      await assert.rejects(handle.signalWithOptions(approve, ['a'], { requestId: requestId as string }), TypeError, String(requestId));
      await assert.rejects(client.signalWithStart(order, approve, { workflowId: 'w', taskQueue: 'q', args: ['w', false], signalArgs: ['a'], requestId: requestId as string }), TypeError);
    }
    for (const requestId of ['', 'x'.repeat(256), 'dw-bridge:abc']) {
      await assert.rejects(handle.update(bump, [1], { requestId }), TypeError);
    }
    assert.equal(calls.length, 0);
    // 255 code points, some outside the BMP, are within the limit.
    const longest = '\u{1F600}'.repeat(255);
    const accepted = server({ 'POST /workflows/w/runs/r/signal/approve': (body) => ({ body: { command_id: 'c', run_id: 'r', request_id: body['request_id'] } }) });
    assert.equal((await accepted.client.handle('w', 'r').signalWithOptions(approve, ['a'], { requestId: longest })).requestId, longest);
  });

  test('an accepted update is read until it completes; failures and rejections throw', async () => {
    const accepted = server({
      'POST /workflows/w/update/bump': () => ({ status: 202, body: { update_id: 'u1', update_status: 'accepted', wait_timed_out: true } }),
      'GET /workflows/w/updates/u1': [
        () => ({ status: 202, body: { update_id: 'u1', update_status: 'accepted' } }),
        () => ({ body: { update_id: 'u1', update_status: 'completed', result_envelope: toEnvelope('ok') } }),
      ],
    });
    assert.equal(await accepted.client.handle('w').update('bump', []), 'ok');
    const read = accepted.calls.find((call) => call.path === '/workflows/w/updates/u1');
    assert.equal(read?.url.searchParams.get('wait_for'), 'completed');

    const failed = server({
      'POST /workflows/w/update/bump': () => ({ status: 422, body: { update_id: 'u2', update_status: 'failed', failure_id: 'f', failure_message: 'bad input', failure_type: 'BadInput' } }),
    });
    await assert.rejects(failed.client.handle('w').update('bump', []), (error: unknown) => error instanceof WorkflowUpdateFailedError && error.message === 'bad input' && error.failureType === 'BadInput');

    const rejected = server({
      'POST /workflows/w/update/bump': () => ({ status: 422, body: { update_id: 'u3', run_id: 'r9', update_status: 'rejected', reason: 'invalid_update_arguments' } }),
    });
    await assert.rejects(rejected.client.handle('w').update('bump', []), (error: unknown) => {
      assert.ok(error instanceof WorkflowUpdateFailedError && error.cause instanceof ServerError);
      assert.deepEqual([error.reason, error.failureType, error.runId, error.cause.status], ['invalid_update_arguments', null, 'r9', 422]);
      return true;
    });
  });

  test('cancelling says until when the run can clean up', async () => {
    const times = { requested_at: '2026-01-01T00:00:00Z', cleanup_deadline_at: '2026-01-01T00:10:00Z' };
    const { calls, client } = server({
      'POST /workflows/w/cancel': () => ({ status: 202, body: { duplicate: false, outcome: 'cancellation_requested', cancellation_request: { request_id: 'c1', ...times } } }),
      'POST /workflows/new/cancel': () => ({ body: { duplicate: false, outcome: 'cancelled', cancellation_request: null } }),
    });
    assert.deepEqual(await client.handle('w').cancel('stop', { cleanupTimeoutSeconds: 600 }), {
      requestId: 'c1', duplicate: false, closed: false, requestedAt: times.requested_at, cleanupDeadlineAt: times.cleanup_deadline_at,
    });
    assert.deepEqual(calls[0]?.body, { reason: 'stop', cleanup_timeout_seconds: 600 });
    // No worker had begun the run, so the Server closed it at once.
    assert.deepEqual(await client.handle('new').cancel(), { requestId: null, duplicate: false, closed: true, requestedAt: null, cleanupDeadlineAt: null });
    await assert.rejects(client.handle('w').cancel('stop', { cleanupTimeoutSeconds: 0.5 }), TypeError);
  });

  test('a run whose cleanup took too long is reported as cancelled', async () => {
    const { client } = server({ 'GET /workflows/w': () => ({ body: { workflow_id: 'w', run_id: 'r', workflow_type: 't', status: 'cancelled', closed_reason: 'cleanup_timed_out', is_terminal: true, run_number: 1 } }) });
    await assert.rejects(client.handle('w').result(), (error: unknown) => error instanceof WorkflowClosedError && error.status === 'cancelled' && error.closedReason === 'cleanup_timed_out');
  });

  test('the error for a cancelled run names what went wrong in its cleanup', async () => {
    const run = { workflow_id: 'w', run_id: 'r', workflow_type: 't', status: 'cancelled', is_terminal: true, run_number: 1 };
    const closed = async (more: Record<string, unknown>) => {
      const error = await server({ 'GET /workflows/w': () => ({ body: { ...run, ...more } }) }).client.handle('w').result().catch((thrown: unknown) => thrown);
      assert.ok(error instanceof WorkflowClosedError);
      return [error.message, error.closedReason, error.cleanupFailure];
    };
    assert.deepEqual(await closed({ closed_reason: 'cleanup_failed', stop_reason: 'sold out', cleanup_failure: { type: 'ActivityFailure', message: 'card declined', activity_type: 'refund', sequence: 2 } }), [
      'workflow w closed as cancelled (cleanup_failed): its cleanup failed: ActivityFailure: card declined',
      'cleanup_failed',
      { type: 'ActivityFailure', message: 'card declined' },
    ]);
    assert.deepEqual((await closed({ closed_reason: 'cleanup_failed', cleanup_failure: { type: null, message: 'no' } }))[0], 'workflow w closed as cancelled (cleanup_failed): its cleanup failed: no');
    assert.deepEqual(await closed({ closed_reason: 'invented', cleanup_failure: null }), ['workflow w closed as cancelled (invented)', 'invented', null]);
  });

  test('a refused query is a WorkflowQueryFailedError', async () => {
    const { client } = server({
      'POST /workflows/w/query/missing': () => ({ status: 404, body: { reason: 'rejected_unknown_query', message: 'no handler for missing' } }),
    });
    await assert.rejects(client.handle('w').query('missing'), (error: unknown) => {
      assert.ok(error instanceof WorkflowQueryFailedError);
      assert.equal(error.reason, 'rejected_unknown_query');
      assert.equal(error.message, 'no handler for missing');
      return true;
    });
  });

  test('cancel, terminate, describe and paged history', async () => {
    const { calls, client } = server({
      'POST /workflows/w/cancel': () => ({ body: { outcome: 'cancelled' } }),
      'POST /workflows/w/terminate': () => ({ body: { outcome: 'terminated' } }),
      'GET /workflows/w': () => ({ body: { workflow_id: 'w', run_id: 'r', workflow_type: 't', status: 'waiting', is_terminal: false, run_number: 1, started_at: '2026-12-22T00:00:00.000000Z' } }),
      'GET /workflows/w/runs/r/history': [
        () => ({ body: { events: [{ sequence: 1, event_type: 'StartAccepted', payload: {}, timestamp: '2026-12-22T00:00:00.000001Z' }], next_page_token: 'p2' } }),
        () => ({ body: { events: [{ sequence: 2, event_type: 'WorkflowStarted', payload: {} }], next_page_token: null } }),
      ],
    });
    const handle = client.handle('w');
    await handle.cancel('user asked');
    await handle.terminate();
    const description = await handle.describe();
    assert.equal(description.status, 'waiting');
    assert.equal(description.runNumber, 1);
    const events = await handle.history();
    assert.deepEqual(events.map((event) => event.event_type), ['StartAccepted', 'WorkflowStarted']);
    assert.deepEqual(events.map((event) => event.recorded_at), ['2026-12-22T00:00:00.000001Z', null]);
    assert.equal(description.startedAt, '2026-12-22T00:00:00.000000Z');
    assert.deepEqual(calls[0]?.body, { reason: 'user asked' });
    assert.equal(calls.at(-1)?.url.searchParams.get('next_page_token'), 'p2');
  });

  test('a history whose pages repeat ends with an error', async () => {
    const page = () => ({ body: { events: [{ sequence: 1, event_type: 'StartAccepted', payload: {} }], next_page_token: 'p2' } });
    const { client } = server({ 'GET /workflows/w/runs/r/history': page });
    await assert.rejects(client.handle('w', 'r').history(), /same page of the history twice/);
  });

  test('wire names are checked before anything is sent', async () => {
    const { calls, client } = server({});
    await assert.rejects(client.handle('w').signal(' padded'), TypeError);
    await assert.rejects(client.start('', { workflowId: 'w', taskQueue: 'q' }), TypeError);
    assert.equal(calls.length, 0);
  });
});

describe('Client signal-with-start, start options and schedules', () => {
  const add = defineSignal<[string]>('orders.add');

  test('start sends memo and search attributes, and refuses non-object values', async () => {
    const { calls, client } = server({
      'POST /workflows': (body) => ({ body: { workflow_id: body['workflow_id'], run_id: 'run-1' } }),
    });
    await client.start(order, { workflowId: 'o-1', taskQueue: 'orders', args: ['o-1', false], memo: { a: 1 }, searchAttributes: { Region: 'eu' } });
    assert.deepEqual(calls[0]?.body['memo'], { a: 1 });
    assert.deepEqual(calls[0]?.body['search_attributes'], { Region: 'eu' });
    await assert.rejects(client.start(order, { workflowId: 'o-2', args: ['o', true], taskQueue: 'orders', memo: [] as unknown as Record<string, unknown> }), TypeError);
  });

  test('signalWithStart posts the start and the signal to the workflow id path and reads the receipt', async () => {
    const { calls, client } = server({
      'POST /workflows/o-1/signal-with-start/orders.add': () => ({
        body: { workflow_id: 'o-1', run_id: 'run-9', start_outcome: 'returned_existing_active', command_id: 'c-1', request_id: 'r-1', retained: true },
      }),
    });
    const { handle, receipt } = await client.signalWithStart(order, add, {
      workflowId: 'o-1',
      taskQueue: 'orders',
      args: ['o-1', true],
      signalArgs: ['sku'],
      requestId: 'r-1',
      closedRunPolicy: 'start_new_run',
    });
    assert.equal(handle.runId, 'run-9');
    assert.deepEqual(receipt, { startOutcome: 'returned_existing_active', commandId: 'c-1', requestId: 'r-1', retained: true, closedRunId: null });
    const body = calls[0]?.body ?? {};
    assert.equal(body['workflow_id'], undefined);
    assert.equal(body['workflow_type'], 'orders.process');
    assert.deepEqual(decodeArguments(body['signal_input']), ['sku']);
    assert.equal(body['request_id'], 'r-1');
    assert.equal(body['closed_run_policy'], 'start_new_run');
  });

  test('createSchedule sends the spec, action and fields; the handle drives the schedule routes', async () => {
    const described = {
      schedule_id: 's-1',
      status: 'active',
      spec: { intervals: [{ every: 'PT60S', offset: 'PT5S' }], cron_expressions: ['0 * * * *'], timezone: 'UTC' },
      action: { workflow_type: 'orders.process', task_queue: 'orders' },
      overlap_policy: 'skip',
      fires_count: 3,
      memo: { a: 1 },
    };
    const { calls, client } = server({
      'POST /schedules': () => ({ status: 201, body: { schedule_id: 's-1' } }),
      'GET /schedules/s-1': () => ({ body: described }),
      'PUT /schedules/s-1': () => ({ body: {} }),
      'POST /schedules/s-1/pause': () => ({ body: {} }),
      'POST /schedules/s-1/trigger': () => ({ body: { outcome: 'triggered', workflow_id: 'w-1', run_id: 'r-1' } }),
      'POST /schedules/s-1/backfill': () => ({ body: { outcome: 'backfilled', fires_attempted: 2 } }),
      'DELETE /schedules/s-1': () => ({ body: {} }),
      'GET /schedules': () => ({ body: { schedules: [described], next_page_token: 'next' } }),
    });
    const handle = await client.createSchedule({
      scheduleId: 's-1',
      spec: { cronExpressions: ['0 * * * *'], intervals: [{ everySeconds: 60, offsetSeconds: 5 }], timezone: 'UTC' },
      action: { workflow: order, taskQueue: 'orders', args: ['o-1', false], runTimeoutSeconds: 30 },
      overlapPolicy: 'skip',
      jitterSeconds: 10,
      maxRuns: 4,
      memo: { a: 1 },
      paused: true,
    });
    const create = calls[0]?.body ?? {};
    assert.deepEqual(create['spec'], { cron_expressions: ['0 * * * *'], intervals: [{ every: 'PT60S', offset: 'PT5S' }], timezone: 'UTC' });
    const action = create['action'] as Record<string, unknown>;
    assert.equal(action['workflow_type'], 'orders.process');
    assert.deepEqual(decodeArguments(action['input']), ['o-1', false]);
    assert.equal(action['run_timeout_seconds'], 30);
    assert.equal(create['schedule_id'], 's-1');
    assert.equal(create['overlap_policy'], 'skip');
    assert.equal(create['jitter_seconds'], 10);
    assert.equal(create['max_runs'], 4);
    assert.equal(create['paused'], true);

    const description = await handle.describe();
    assert.equal(description.workflowType, 'orders.process');
    assert.deepEqual(description.intervals, [{ every: 'PT60S', offset: 'PT5S' }]);
    assert.equal(description.firesCount, 3);
    await handle.update({ note: 'n' });
    assert.deepEqual(calls.at(-1)?.body, { note: 'n' });
    await handle.pause('why');
    assert.deepEqual(calls.at(-1)?.body, { note: 'why' });
    assert.deepEqual(await handle.trigger('allow_all'), { outcome: 'triggered', workflowId: 'w-1', runId: 'r-1', reason: null });
    const backfill = await handle.backfill(new Date('2026-01-01T00:00:00Z'), new Date('2026-01-01T02:00:00Z'));
    assert.equal(backfill.firesAttempted, 2);
    await handle.delete();
    assert.equal(calls.at(-1)?.method, 'DELETE');
    const page = await client.listSchedules({ status: 'active', pageSize: 10 });
    assert.equal(page.nextPageToken, 'next');
    assert.equal(calls.at(-1)?.url.searchParams.get('page_size'), '10');
  });

  test('schedule.history reads every page of the audit history', async () => {
    const event = (sequence: number, event_type: string, extra: Record<string, unknown> = {}) => ({ sequence, event_type, recorded_at: '2026-01-01T00:00:00+00:00', payload: { n: sequence }, ...extra });
    const { calls, client } = server({
      'GET /schedules/s-1/history': [
        () => ({ body: { events: [event(1, 'ScheduleCreated'), event(2, 'SchedulePaused')], has_more: true, next_cursor: 2 } }),
        () => ({ body: { events: [event(3, 'ScheduleTriggered', { workflow_instance_id: 'w-1', workflow_run_id: 'r-1' })], has_more: false, next_cursor: null } }),
      ],
    });
    const handle = client.scheduleHandle('s-1');
    const events = [];
    for await (const entry of handle.history({ pageSize: 2 })) {
      events.push(entry);
    }
    assert.deepEqual(events.map((entry) => entry.eventType), ['ScheduleCreated', 'SchedulePaused', 'ScheduleTriggered']);
    assert.deepEqual(events[2], { sequence: 3, eventType: 'ScheduleTriggered', recordedAt: '2026-01-01T00:00:00+00:00', workflowId: 'w-1', runId: 'r-1', payload: { n: 3 } });
    assert.deepEqual(calls.map((call) => call.url.search), ['?limit=2', '?limit=2&after_sequence=2']);
    assert.equal((await handle.historyPage()).nextAfterSequence, null);
    await assert.rejects(handle.historyPage({ pageSize: 501 }), TypeError);
    await assert.rejects(handle.historyPage({ afterSequence: -1 }), TypeError);
  });

  test('schedule inputs are checked before sending', async () => {
    const { calls, client } = server({});
    await assert.rejects(client.createSchedule({ spec: {}, action: { workflow: order } }), /cron expression or an interval/);
    await assert.rejects(client.createSchedule({ spec: { intervals: [{ everySeconds: 0.5 }] }, action: { workflow: order } }), TypeError);
    assert.throws(() => client.scheduleHandle(' padded '), TypeError);
    assert.equal(calls.length, 0);
  });
});

describe('Client redrive and repair', () => {
  const redriven = (body: Record<string, unknown>, extra: Record<string, unknown> = {}) => ({
    status: 202,
    body: {
      workflow_run_id: 'run-2',
      continued_from_run_id: 'run-1',
      resume_step_sequence: 3,
      task_id: 'task-1',
      reason: null,
      run_id: 'run-2',
      command_status: 'accepted',
      outcome: 'redriven',
      workflow_id: 'order-42',
      request: body,
      ...extra,
    },
  });

  test('redrive posts to the failed run and returns a handle on the new run', async () => {
    const { calls, client } = server({ 'POST /workflows/order-42/runs/run-1/redrive': (body) => redriven(body) });
    const receipt = await client.handle<string>('order-42', 'run-1').redrive();
    assert.deepEqual(calls[0]?.body, {});
    assert.equal(receipt.workflowId, 'order-42');
    assert.equal(receipt.sourceRunId, 'run-1');
    assert.equal(receipt.runId, 'run-2');
    assert.equal(receipt.resumeStepSequence, 3);
    assert.equal(receipt.taskId, 'task-1');
    assert.equal(receipt.handle.workflowId, 'order-42');
    assert.equal(receipt.handle.runId, 'run-2');
    assert.ok(Object.isFrozen(receipt));
  });

  test('redrive sends a request id, and an already redriven run answers with its new run', async () => {
    const { calls, client } = server({
      'POST /workflows/order-42/runs/run-1/redrive': (body) => ({ ...redriven(body, { task_id: null }), status: 200 }),
    });
    const receipt = await client.handle('order-42', 'run-1').redrive({ requestId: 'retry-after-fix' });
    assert.deepEqual(calls[0]?.body, { request_id: 'retry-after-fix' });
    assert.equal(receipt.taskId, null);
    assert.equal(receipt.runId, 'run-2');
  });

  test('redrive checks the handle and the request id before anything is sent', async () => {
    const { calls, client } = server({});
    await assert.rejects(client.handle('order-42').redrive(), TypeError);
    for (const requestId of ['', '   ', 'x'.repeat(192), '\ud800', 7 as unknown as string]) {
      await assert.rejects(client.handle('order-42', 'run-1').redrive({ requestId }), TypeError, JSON.stringify(requestId));
    }
    assert.equal(calls.length, 0);
    const { client: accepting } = server({ 'POST /workflows/order-42/runs/run-1/redrive': (body) => redriven(body) });
    await accepting.handle('order-42', 'run-1').redrive({ requestId: '\u00e9'.repeat(191) });
  });

  test('a redrive refusal is a ServerError with the reason, and a malformed answer is refused', async () => {
    const refusal = {
      workflow_run_id: null,
      continued_from_run_id: 'run-1',
      resume_step_sequence: null,
      task_id: null,
      reason: 'workflow_definition_unavailable_or_changed',
      run_id: 'run-1',
      command_status: 'rejected',
      outcome: 'rejected',
      accepted: false,
      workflow_id: 'order-42',
    };
    const { client } = server({ 'POST /workflows/order-42/runs/run-1/redrive': () => ({ status: 409, body: refusal }) });
    await assert.rejects(client.handle('order-42', 'run-1').redrive(), (error: unknown) => {
      assert.ok(error instanceof ServerError);
      assert.equal(error.status, 409);
      assert.equal(error.reason, 'workflow_definition_unavailable_or_changed');
      assert.equal(error.body?.['continued_from_run_id'], 'run-1');
      return true;
    });
    for (const extra of [{ run_id: 'run-1' }, { run_id: null }, { resume_step_sequence: 0 }, { continued_from_run_id: 'run-9' }, { outcome: 'rejected' }, { workflow_id: 'other' }]) {
      const { client: odd } = server({ 'POST /workflows/order-42/runs/run-1/redrive': (body) => redriven(body, extra) });
      await assert.rejects(odd.handle('order-42', 'run-1').redrive(), (error: unknown) => {
        assert.ok(error instanceof TransportError, JSON.stringify(extra));
        assert.equal(error.code, 'invalid_response');
        return true;
      });
    }
  });

  const repaired = (extra: Record<string, unknown> = {}) => ({
    body: {
      workflow_id: 'order-42',
      run_id: 'run-1',
      workflow_type: 'orders.process',
      command_id: 'command-7',
      command_sequence: 2,
      command_status: 'accepted',
      command_source: 'control_plane',
      outcome: 'repair_dispatched',
      requested_run_id: null,
      resolved_run_id: 'run-1',
      target_scope: 'instance',
      reason: null,
      rejection_reason: null,
      validation_errors: [],
      definition_routing: { worker_pinned: true, recorded_fingerprint: 'revision:v1:r1', blocked: false },
      ...extra,
    },
  });

  test('repair targets the current run, or the handle\'s run, and returns the receipt', async () => {
    const { calls, client } = server({
      'POST /workflows/order-42/repair': () => repaired(),
      'POST /workflows/order-42/runs/run-1/repair': () => repaired({ outcome: 'repair_not_needed', definition_routing: undefined }),
    });
    const current = await client.handle('order-42').repair();
    assert.deepEqual(current, {
      workflowId: 'order-42',
      runId: 'run-1',
      commandId: 'command-7',
      commandSequence: 2,
      outcome: 'repair_dispatched',
      definitionRouting: { worker_pinned: true, recorded_fingerprint: 'revision:v1:r1', blocked: false },
    });
    assert.ok(Object.isFrozen(current) && Object.isFrozen(current.definitionRouting));
    const selected = await client.handle('order-42', 'run-1').repair();
    assert.equal(selected.outcome, 'repair_not_needed');
    assert.equal(selected.definitionRouting, null);
    assert.deepEqual(calls.map((call) => [call.path, call.body]), [
      ['/workflows/order-42/repair', {}],
      ['/workflows/order-42/runs/run-1/repair', {}],
    ]);
  });

  test('a repair refusal is a ServerError with the reason, and a malformed answer is refused', async () => {
    const { client } = server({
      'POST /workflows/order-42/repair': () => ({ status: 409, body: { ...repaired().body, accepted: false, command_status: 'rejected', outcome: 'rejected_not_active', reason: 'run_not_active' } }),
    });
    await assert.rejects(client.handle('order-42').repair(), (error: unknown) => {
      assert.ok(error instanceof ServerError);
      assert.equal(error.reason, 'run_not_active');
      assert.equal(error.body?.['command_id'], 'command-7');
      return true;
    });
    for (const extra of [{ outcome: 'repaired' }, { command_id: '' }, { command_status: 'rejected' }, { workflow_id: 'other' }, { run_id: 'run-9' }]) {
      const { client: odd } = server({ 'POST /workflows/order-42/runs/run-1/repair': () => repaired(extra) });
      await assert.rejects(odd.handle('order-42', 'run-1').repair(), TransportError, JSON.stringify(extra));
    }
  });
});

describe('Client timeout cleanup', () => {
  test('start and signal-with-start send the allowance', async () => {
    const { calls, client } = server({
      'POST /workflows': (body) => ({ status: 201, body: { workflow_id: body['workflow_id'], run_id: 'run-1', outcome: 'started_new' } }),
      'POST /workflows/order-7/signal-with-start/rush': () => ({ body: { workflow_id: 'order-7', run_id: 'run-2', start_outcome: 'started_new' } }),
    });
    await client.start(order, { workflowId: 'order-7', args: ['o', true], taskQueue: 'orders', executionTimeoutSeconds: 600, timeoutCleanupSeconds: 60 });
    await client.signalWithStart(order, 'rush', { workflowId: 'order-7', args: ['o', true], taskQueue: 'orders', runTimeoutSeconds: 120, timeoutCleanupSeconds: 30 });
    assert.equal(calls[0]?.body['timeout_cleanup_seconds'], 60);
    assert.equal(calls[1]?.body['timeout_cleanup_seconds'], 30);
    assert.equal(calls[1]?.body['run_timeout_seconds'], 120);
  });

  test('an allowance out of range, without a timeout, or not shorter than each timeout is refused before sending', async () => {
    const { calls, client } = server({});
    for (const [options, pattern] of [
      [{ executionTimeoutSeconds: 600, timeoutCleanupSeconds: 0 }, /from 1 to 86400/],
      [{ executionTimeoutSeconds: 600, timeoutCleanupSeconds: 1.5 }, /from 1 to 86400/],
      [{ executionTimeoutSeconds: 200_000, timeoutCleanupSeconds: 86_401 }, /from 1 to 86400/],
      [{ timeoutCleanupSeconds: 10 }, /needs executionTimeoutSeconds or runTimeoutSeconds/],
      [{ executionTimeoutSeconds: 600, runTimeoutSeconds: 10, timeoutCleanupSeconds: 10 }, /each longer/],
    ] as const) {
      await assert.rejects(client.start(order, { workflowId: 'order-8', args: ['o', true], taskQueue: 'orders', ...options }), pattern);
    }
    assert.equal(calls.length, 0);
  });

  test("Native's refusal when no worker on the queue advertises timeout cleanup is a TimeoutCleanupNotSupportedError", async () => {
    const refusal = { reason: 'timeout_cleanup_not_supported', task_queue: 'orders', message: 'No live worker on task queue [orders] advertises timeout cleanup.' };
    const { client } = server({
      'POST /workflows': () => ({ status: 422, body: refusal }),
      'POST /workflows/order-9/signal-with-start/rush': () => ({ status: 422, body: { reason: 'timeout_cleanup_not_supported' } }),
    });
    await assert.rejects(client.start(order, { workflowId: 'order-9', args: ['o', true], taskQueue: 'orders', executionTimeoutSeconds: 60, timeoutCleanupSeconds: 10 }), (error: unknown) => {
      assert.ok(error instanceof TimeoutCleanupNotSupportedError);
      assert.ok(error instanceof ServerError);
      assert.equal(error.name, 'TimeoutCleanupNotSupportedError');
      assert.equal(error.status, 422);
      assert.equal(error.reason, 'timeout_cleanup_not_supported');
      assert.equal(error.taskQueue, 'orders');
      assert.match(error.message, /No live worker on task queue \[orders\]/);
      return true;
    });
    await assert.rejects(
      client.signalWithStart(order, 'rush', { workflowId: 'order-9', args: ['o', true], taskQueue: 'fallback', executionTimeoutSeconds: 60, timeoutCleanupSeconds: 10 }),
      (error: unknown) => error instanceof TimeoutCleanupNotSupportedError && error.taskQueue === 'fallback',
    );
  });

  test('another refusal stays a ServerError', async () => {
    const { client } = server({ 'POST /workflows': () => ({ status: 409, body: { reason: 'timeout_cleanup_not_supported' } }) });
    await assert.rejects(client.start(order, { workflowId: 'order-10', args: ['o', true], taskQueue: 'orders' }), (error: unknown) => error instanceof ServerError && !(error instanceof TimeoutCleanupNotSupportedError));
  });
});

describe('Client message streams', () => {
  test('appendMessage posts the message id and encoded arguments to the stream, and returns the receipt', async () => {
    const { calls, client } = server({
      'POST /workflows/order-7/message-streams/orders/messages': (body) => ({
        status: 202,
        body: {
          accepted: true,
          duplicate: false,
          workflow_id: 'order-7',
          run_id: 'run-3',
          stream_name: 'orders',
          message_id: body['message_id'],
          position: 4,
          cursor_position: 2,
          outcome: 'accepted',
          reason: null,
        },
      }),
    });
    const receipt = await client.handle('order-7', 'run-1').appendMessage('orders', 'order-7:line-4', { sku: 'a' }, 2);
    assert.deepEqual(calls[0]?.body, { message_id: 'order-7:line-4', input: toEnvelope([{ sku: 'a' }, 2]) });
    assert.deepEqual(receipt, {
      accepted: true,
      duplicate: false,
      outcome: 'accepted',
      streamName: 'orders',
      messageId: 'order-7:line-4',
      position: 4,
      cursorPosition: 2,
      runId: 'run-3',
    });
    assert.ok(Object.isFrozen(receipt));
  });

  test('a duplicate keeps its position, and a conflicting payload is a ServerError', async () => {
    const { client } = server({
      'POST /workflows/order-7/message-streams/orders/messages': (body) =>
        body['message_id'] === 'same'
          ? { body: { accepted: true, duplicate: true, stream_name: 'orders', message_id: 'same', position: 1, cursor_position: 1, outcome: 'duplicate', reason: null } }
          : { status: 409, body: { accepted: false, duplicate: false, outcome: 'rejected', reason: 'message_identity_conflict', position: 1 } },
    });
    const duplicate = await client.handle('order-7').appendMessage('orders', 'same');
    assert.deepEqual([duplicate.duplicate, duplicate.position, duplicate.runId], [true, 1, null]);
    await assert.rejects(client.handle('order-7').appendMessage('orders', 'other'), (error: unknown) => {
      assert.ok(error instanceof ServerError);
      assert.equal(error.status, 409);
      assert.equal(error.reason, 'message_identity_conflict');
      return true;
    });
  });

  test('stream names and message ids are checked before sending', async () => {
    const { calls, client } = server({});
    const handle = client.handle('order-7');
    for (const [stream, id] of [
      ['', 'a'],
      ['a b', 'a'],
      ['x'.repeat(129), 'a'],
      ['orders', ''],
      ['orders', 'a/b'],
      ['orders', 'x'.repeat(192)],
    ] as const) {
      await assert.rejects(handle.appendMessage(stream, id), TypeError);
    }
    assert.equal(calls.length, 0);
  });
});

