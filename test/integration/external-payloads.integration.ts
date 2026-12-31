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
  type WorkflowDefinition,
} from '../../src/index.ts';
import { eventually, serverToken, serverUrl, skip, unique, withWorker } from './support.ts';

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
