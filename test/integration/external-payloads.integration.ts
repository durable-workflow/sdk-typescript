// External payloads against a real Native Server. The test creates its own
// namespace with the Server's local storage driver and a 1 KiB threshold, so
// it changes nothing for other namespaces. A workflow input, a signal, an
// update, activity arguments and results, an update result and the workflow
// result each go over the threshold: the client and the worker store them by
// reference, and read them back through the client, through a cold worker
// replay and through an offline replay of the recorded history.

import assert from 'node:assert/strict';
import { before, describe, test } from 'node:test';

import {
  Client,
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  ExternalPayloadError,
  fromEnvelope,
  type HistoryEvent,
  HttpTransport,
  implementActivity,
  isExternalEnvelope,
  replay,
  ServerError,
  type WorkerOptions,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { eventually, failedTasks, serverToken, serverUrl, skip, unique, withWorker } from './support.ts';

const NAMESPACE = 'ts-it-external-payloads';
const big = (label: string, size = 4096): string => `${label}:${'x'.repeat(size)}`;

const echo = defineActivity<[string], string>('it.ext.echo');
const note = defineSignal<[string]>('it.ext.note');
const size = defineQuery<[string], number>('it.ext.size');
const append = defineUpdate<[string], string>('it.ext.append');

const carry = defineWorkflow(
  'it.ext.carry',
  async (ctx, text: string) => {
    let notes = '';
    let appended = '';
    ctx.setSignalHandler(note, (value) => {
      notes = value;
    });
    ctx.setQueryHandler(size, (extra) => text.length + extra.length);
    ctx.setUpdateHandler(append, (value) => {
      appended = value;
      return `${value}${value}`;
    });
    const echoed = await ctx.activity(echo, text);
    await ctx.condition('notes.and.update', () => notes !== '' && appended !== '', { timeout: 120 });
    return { echoed, notes, appended };
  },
  { signals: [note], queries: [size], updates: [append] },
);

const activities = [implementActivity(echo, async (_ctx, text) => `${text}|${text}`)];

let available: string | false = 'external payload storage was not set up';

function admin(): HttpTransport {
  return new HttpTransport({ endpoint: serverUrl as string, token: serverToken });
}

function namespaced(): Client {
  return new Client({ endpoint: serverUrl as string, token: serverToken, namespace: NAMESPACE });
}

/** Waits until a worker polls `taskQueue` in the test namespace. */
async function pollers(taskQueue: string): Promise<void> {
  const transport = new HttpTransport({ endpoint: serverUrl as string, token: serverToken, namespace: NAMESPACE });
  await eventually(async () => {
    const answer = await transport.request<Record<string, unknown>>('describe task queue', `/task-queues/${taskQueue}`, { plane: 'control' });
    return Array.isArray(answer['pollers']) && answer['pollers'].length > 0 ? true : undefined;
  });
}

function externalIn(value: unknown): number {
  if (isExternalEnvelope(value)) {
    return 1;
  }
  if (value !== null && typeof value === 'object') {
    return Object.values(value).reduce<number>((total, child) => total + externalIn(child), 0);
  }
  return 0;
}

describe('external payloads against a real Native Server', { skip }, () => {
  before(async () => {
    try {
      await admin().request('create namespace', '/namespaces', { plane: 'control', body: { name: NAMESPACE, retention_days: 1 } });
    } catch (error) {
      if (!(error instanceof ServerError && (error.status === 409 || error.status === 422))) {
        available = `the namespace could not be created: ${String(error)}`;
        return;
      }
    }
    try {
      await admin().request('set external storage', `/namespaces/${NAMESPACE}/external-storage`, {
        plane: 'control',
        method: 'PUT',
        body: { driver: 'local', enabled: true, threshold_bytes: 1024 },
      });
      available = false;
    } catch (error) {
      available = `the Server refused the local storage policy: ${String(error)}`;
    }
  });

  test('inputs, arguments and results over the threshold are stored by reference and read back by the client, the worker and replay', async (t) => {
    if (available !== false) {
      t.skip(available);
      return;
    }
    const taskQueue = unique('ts-it-ext');
    const workflowId = unique('ext-carry');
    const input = big('input');
    const client = namespaced();
    const { handle, result } = await withWorker(
      { taskQueue, namespace: NAMESPACE, workflows: [carry], activities, stickyCacheSize: 0 },
      async () => {
        await pollers(taskQueue);
        const started = await client.start(carry, { workflowId, taskQueue, args: [input] });
        const query = big('query', 2000);
        assert.equal(await eventually(async () => started.query(size, query).catch(() => undefined)), input.length + query.length);
        await started.signal(note, big('note'));
        assert.equal(await started.update(append, [big('update')]), `${big('update')}${big('update')}`);
        return { handle: started, result: (await started.result()) as { echoed: string; notes: string; appended: string } };
      },
    );
    assert.equal(result.echoed, `${input}|${input}`);
    assert.equal(result.notes, big('note'));
    assert.equal(result.appended, big('update'));

    // The Server recorded references, not inline bytes.
    const described = (await handle.describe()).raw;
    assert.ok(isExternalEnvelope(described['input_envelope']), 'the workflow input is stored by reference');
    assert.ok(isExternalEnvelope(described['output_envelope']), 'the workflow result is stored by reference');
    const events = (await handle.history()) as unknown as HistoryEvent[];
    for (const [type, what] of [
      ['ActivityScheduled', 'the activity arguments'],
      ['ActivityCompleted', 'the activity result'],
      ['SignalReceived', 'the signal arguments'],
      ['UpdateCompleted', 'the update result'],
      ['WorkflowCompleted', 'the workflow result'],
    ] as const) {
      const event = events.find((candidate) => candidate.event_type === type);
      assert.ok(externalIn(event?.payload) >= 1, `${what} (${type}) are stored by reference`);
    }

    // Offline replay of the recorded history, once its references are inlined.
    const resolved = await client.resolveExternalPayloads(events);
    assert.equal(externalIn(resolved), 0);
    const replayed = await replay(carry as unknown as WorkflowDefinition<readonly never[], unknown>, resolved, {
      input: [input],
      decodePayload: (payload) => fromEnvelope(payload),
    });
    assert.notEqual(replayed.outcome, 'nondeterminism', JSON.stringify(replayed));
    assert.notEqual(replayed.outcome, 'refused', JSON.stringify(replayed));
    assert.deepEqual(replayed.steps, [], 'replaying the recorded history sends nothing new');
  });

  test('a local activity with arguments and a result over the request limit runs once', async (t) => {
    if (available !== false) {
      t.skip(available);
      return;
    }
    const taskQueue = unique('ts-it-ext-local');
    let ran = 0;
    const twice = implementActivity(echo, async (_ctx, text) => {
      ran++;
      return `${text}${text}`;
    });
    const local = defineWorkflow('it.ext.local', async (ctx, length: number) => {
      const echoed = await ctx.localActivity(echo, 'x'.repeat(length));
      await ctx.sleep(1);
      return echoed.length;
    });
    await withWorker({ taskQueue, namespace: NAMESPACE, workflows: [local], activities: [twice], stickyCacheSize: 0 }, async () => {
      const handle = await namespaced().start(local, { workflowId: unique('ext-local'), taskQueue, args: [3 * 1024 * 1024] });
      assert.equal(await handle.result({ signal: AbortSignal.timeout(20_000) }), 6 * 1024 * 1024);
      const events = (await handle.history()) as unknown as HistoryEvent[];
      for (const type of ['ActivityScheduled', 'ActivityCompleted']) {
        assert.ok(externalIn(events.find((event) => event.event_type === type)?.payload) >= 1, type);
      }
    });
    assert.equal(ran, 1);
  });

  for (const stickyCacheSize of [0, 10]) {
    test(`a workflow passes 3 MB to a child, to another workflow and to its next run, with a cache of ${stickyCacheSize}`, async (t) => {
      if (available !== false) {
        t.skip(available);
        return;
      }
      const taskQueue = unique('ts-it-ext-pass');
      const large = 'x'.repeat(3_000_000);
      const child = defineWorkflow('it.ext.child', async (_ctx, text: string) => text.length);
      const waits = defineWorkflow('it.ext.waits', async (ctx) => {
        let length = 0;
        ctx.setSignalHandler(note, (text) => {
          length = text.length;
        });
        await ctx.condition('note', () => length > 0);
        return length;
      }, { signals: [note] });
      const sends = defineWorkflow('it.ext.sends', async (ctx, to: string, ofChild: number, text: string): Promise<number[]> => {
        if (text !== '') {
          return [ofChild, text.length];
        }
        const length = await ctx.child(child, { args: [large] });
        await ctx.signalExternalWorkflow(to, note, large);
        return ctx.continueAsNew([to, length, large]);
      });
      await withWorker({ taskQueue, namespace: NAMESPACE, workflows: [child, waits, sends], stickyCacheSize }, async () => {
        const waiting = await namespaced().start(waits, { workflowId: unique('ext-waits'), taskQueue });
        const sending = await namespaced().start(sends, { workflowId: unique('ext-sends'), taskQueue, args: [waiting.workflowId, 0, ''] });
        assert.deepEqual(await sending.result({ signal: AbortSignal.timeout(20_000) }), [large.length, large.length]);
        assert.equal(await waiting.result({ signal: AbortSignal.timeout(20_000) }), large.length);
      });
    });
  }

  test("a local activity's result goes by reference before a cancellation scope, and out of one", async (t) => {
    if (available !== false) {
      t.skip(available);
      return;
    }
    const taskQueue = unique('ts-it-ext-scope');
    let ran = 0;
    const make = implementActivity(echo, async (_ctx, text) => {
      ran++;
      return big(text, 3 * 1024 * 1024);
    });
    const scoped = defineWorkflow('it.ext.scoped', async (ctx) => {
      const before = await ctx.localActivity(echo, 'before');
      const inside = await ctx.cancellationScope(async (scope) => {
        await scope.sleep(1);
        return await ctx.localActivity(echo, 'inside');
      });
      await ctx.sleep(1);
      return [before.length, inside.length];
    });
    await withWorker({ taskQueue, namespace: NAMESPACE, workflows: [scoped], activities: [make], stickyCacheSize: 0 }, async () => {
      const handle = await namespaced().start(scoped, { workflowId: unique('ext-scope'), taskQueue });
      assert.deepEqual(await handle.result({ signal: AbortSignal.timeout(20_000) }), [3145735, 3145735]);
    });
    assert.equal(ran, 2);
  });

  test('while the storage is away, values over its threshold go inline, and a local activity runs once', async (t) => {
    if (available !== false) {
      t.skip(available);
      return;
    }
    const taskQueue = unique('ts-it-ext-away');
    let [ran, tried] = [0, 0];
    const make = implementActivity(echo, async (_ctx, text) => {
      ran++;
      return big(text);
    });
    const away = defineWorkflow('it.ext.away', async (ctx) => {
      const before = await ctx.sideEffect(() => big('before'));
      const local = await ctx.localActivity(echo, before);
      return [local, await ctx.activity(echo, local)].map((text) => text.length);
    });
    const fetch: typeof globalThis.fetch = async (url, init) => {
      if (init?.method === 'POST' && String(url).includes('/external-payloads/')) {
        tried++;
        throw new TypeError('the storage is away');
      }
      return globalThis.fetch(url, init);
    };
    const { failed, logger } = failedTasks();
    const handle = await namespaced().start(away, { workflowId: unique('ext-away'), taskQueue });
    await withWorker({ taskQueue, namespace: NAMESPACE, workflows: [away], activities: [make], stickyCacheSize: 0, fetch: fetch as NonNullable<WorkerOptions['fetch']>, logger }, async () => {
      assert.deepEqual(await handle.result({ signal: AbortSignal.timeout(20_000) }), [8200, 12297]);
    });
    assert.deepEqual(failed, []);
    assert.equal(ran, 2); // the local activity and the ordinary one
    assert.ok(tried > 0);
    assert.equal(externalIn((await handle.history()) as unknown), 0);
  });

  test('a local activity behind a value that waits for the storage runs once, also in a new worker', async (t) => {
    if (available !== false) {
      t.skip(available);
      return;
    }
    const taskQueue = unique('ts-it-ext-between');
    const ran: string[] = [];
    const work = implementActivity(echo, async (_ctx, text) => {
      ran.push(text.slice(0, 6));
      return 'done';
    });
    const between = defineWorkflow('it.ext.between', async (ctx) => {
      await ctx.localActivity(echo, 'first');
      await ctx.sideEffect(() => big('large', 3_000_000));
      await ctx.localActivity(echo, 'second');
      return await ctx.localActivity(echo, big('third-', 3_000_000));
    });
    let away = true;
    const fetch: typeof globalThis.fetch = async (url, init) =>
      away && init?.method === 'POST' && String(url).includes('/external-payloads/')
        ? new Response(JSON.stringify({ reason: 'external_payload_storage_disabled', retryable: false }), { status: 409, headers: { 'content-type': 'application/json' } })
        : globalThis.fetch(url, init);
    const { failed, logger } = failedTasks();
    const options = { taskQueue, namespace: NAMESPACE, workflows: [between], activities: [work], stickyCacheSize: 0, fetch: fetch as NonNullable<WorkerOptions['fetch']>, logger };
    const handle = await namespaced().start(between, { workflowId: unique('ext-between'), taskQueue });
    for (const _restart of [1, 2]) {
      failed.length = 0;
      await withWorker(options, () => eventually(async () => (failed.length > 0 ? true : undefined)));
      assert.deepEqual(ran, ['first']);
    }
    away = false;
    await withWorker(options, async () => {
      assert.equal(await handle.result({ signal: AbortSignal.timeout(30_000) }), 'done');
    });
    assert.deepEqual(ran, ['first', 'second', 'third-']);
  });

  test('activity arguments and results over the request limit need no option', async (t) => {
    if (available !== false) {
      t.skip(available);
      return;
    }
    const taskQueue = unique('ts-it-ext-large');
    const large = defineWorkflow('it.ext.large', async (ctx, length: number) => (await ctx.activity(echo, 'x'.repeat(length))).length);
    await withWorker({ taskQueue, namespace: NAMESPACE, workflows: [large], activities }, async () => {
      await pollers(taskQueue);
      const handle = await namespaced().start(large, { workflowId: unique('ext-large'), taskQueue, args: [3 * 1024 * 1024] });
      assert.equal(await handle.result({ signal: AbortSignal.timeout(20_000) }), 6 * 1024 * 1024 + 1);
    });
  });

  test("in a namespace without storage a large input goes inline, and one over the Server's request limit is refused", async (t) => {
    if (available !== false) {
      t.skip(available);
      return;
    }
    const plain = new Client({ endpoint: serverUrl as string, token: serverToken }); // a namespace without storage
    const taskQueue = unique('ts-it-ext-inline');
    const handle = await plain.start('it.ext.unused', { workflowId: unique('ext-inline'), taskQueue, args: [big('inline')] });
    assert.ok(!isExternalEnvelope((await handle.describe()).raw['input_envelope']));
    await handle.terminate('done');
    await assert.rejects(plain.start('it.ext.unused', { workflowId: unique('ext-huge'), taskQueue, args: [big('huge', 3 * 1024 * 1024)] }), (error) => error instanceof ExternalPayloadError && error.code === 'payload_too_large');
    const offloaded = await namespaced().start('it.ext.unused', { workflowId: unique('ext-huge'), taskQueue, args: [big('huge', 3 * 1024 * 1024)] });
    assert.ok(isExternalEnvelope((await offloaded.describe()).raw['input_envelope']));
    await offloaded.terminate('done');
  });
});
