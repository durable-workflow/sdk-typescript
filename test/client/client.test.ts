import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  Client,
  decodeArguments,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  toEnvelope,
  WorkflowClosedError,
  WorkflowContinuedAsNewError,
  WorkflowFailedError,
  WorkflowQueryFailedError,
  WorkflowUpdateFailedError,
} from '../../src/index.ts';

type Route = (body: Record<string, unknown>, url: URL) => { status?: number; body: unknown };

function server(routes: Record<string, Route | Route[]>) {
  const calls: Array<{ method: string; path: string; body: Record<string, unknown>; url: URL; headers: Record<string, string> }> = [];
  const fetch = async (input: string, init: RequestInit): Promise<Response> => {
    const url = new URL(input);
    const path = url.pathname.replace(/^\/api/, '');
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
      'POST /workflows/w/update/bump': () => ({ status: 422, body: { update_id: 'u2', update_status: 'failed', failure_id: 'f', failure_message: 'bad input' } }),
    });
    await assert.rejects(failed.client.handle('w').update('bump', []), (error: unknown) => error instanceof WorkflowUpdateFailedError && error.message === 'bad input');

    const rejected = server({
      'POST /workflows/w/update/bump': () => ({ status: 422, body: { update_id: 'u3', update_status: 'rejected', reason: 'invalid_update_arguments' } }),
    });
    await assert.rejects(rejected.client.handle('w').update('bump', []), (error: unknown) => error instanceof WorkflowUpdateFailedError && error.reason === 'invalid_update_arguments');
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
      'GET /workflows/w': () => ({ body: { workflow_id: 'w', run_id: 'r', workflow_type: 't', status: 'waiting', is_terminal: false, run_number: 1 } }),
      'GET /workflows/w/runs/r/history': [
        () => ({ body: { events: [{ sequence: 1, event_type: 'StartAccepted', payload: {} }], next_page_token: 'p2' } }),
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
    assert.deepEqual(calls[0]?.body, { reason: 'user asked' });
    assert.equal(calls.at(-1)?.url.searchParams.get('page_token'), 'p2');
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
    await assert.rejects(client.start(order, { workflowId: 'o-2', taskQueue: 'orders', memo: [] as unknown as Record<string, unknown> }), TypeError);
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

  test('schedule inputs are checked before sending', async () => {
    const { calls, client } = server({});
    await assert.rejects(client.createSchedule({ spec: {}, action: { workflow: order } }), /cron expression or an interval/);
    await assert.rejects(client.createSchedule({ spec: { intervals: [{ everySeconds: 0.5 }] }, action: { workflow: order } }), TypeError);
    assert.throws(() => client.scheduleHandle(' padded '), TypeError);
    assert.equal(calls.length, 0);
  });
});
