// Avro JSON payloads against a real Native Server. Native admits them only
// behind startup switches that are off by default, so this suite runs when
// the Server at DW_AVRO_JSON_SERVER_URL (or DW_SERVER_URL) advertises the
// ingress members and the version 2 workflow-task responses descriptor, and
// skips otherwise. A client and a worker opted in to Avro JSON run a
// workflow; a fetch spy shows which requests and answers carried Avro JSON,
// and a binary client reads the result and the history, which replays
// offline unchanged.

import assert from 'node:assert/strict';
import { before, describe, test } from 'node:test';

import {
  Client,
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  HttpTransport,
  implementActivity,
  replay,
  Worker,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { eventually, serverToken, serverUrl, unique } from './support.ts';

const endpoint = process.env['DW_AVRO_JSON_SERVER_URL'] || serverUrl;
const skip = endpoint === undefined || endpoint === '' ? 'DW_SERVER_URL is not set' : false;

const REQUIRED_MEMBERS = ['avro_json_signal_with_start_input_v1', 'avro_json_update_input_v1', 'avro_json_activity_worker_input_v1', 'avro_json_workflow_worker_input_v1'];

const shape = defineActivity<[Record<string, unknown>], Record<string, unknown>>('it.aj.shape');
const go = defineSignal<[string]>('it.aj.go');
const add = defineUpdate<[Record<string, unknown>], number>('it.aj.add');
const peek = defineQuery<[], Record<string, unknown>>('it.aj.peek');

const flow = defineWorkflow(
  'it.aj.flow',
  async (ctx, seed: string) => {
    const items: Record<string, unknown>[] = [];
    let started = '';
    ctx.setSignalHandler(go, (who) => {
      started = who;
    });
    ctx.setUpdateHandler(add, (item) => {
      items.push(item);
      return items.length;
    });
    ctx.setQueryHandler(peek, () => ({ items, started }));
    const stamp = await ctx.sideEffect(() => ({ zeta: 1, alpha: 'é ✓', 10: [1.5, 'x'], nested: { b: true, a: null }, big: 2 ** 40 }));
    const shaped = await ctx.activity(shape, { seed, stamp });
    await ctx.condition('ready', () => started !== '' && items.length > 0, { timeout: 120 });
    return { shaped, items, started, stamp };
  },
  { signals: [go], updates: [add], queries: [peek] },
);

const activities = [implementActivity(shape, async (_ctx, value) => ({ received: value, keys: Object.keys(value), note: 'ünïcode' }))];

interface Exchange {
  path: string;
  body: string;
  answer: string;
}

/** A fetch that records each request body and answer text. */
function spy(exchanges: Exchange[]): (url: string, init: RequestInit) => Promise<Response> {
  return async (url, init) => {
    const response = await fetch(url, init);
    const answer = await response.clone().text();
    exchanges.push({ path: new URL(url).pathname.replace(/^\/api/, ''), body: typeof init.body === 'string' ? init.body : '', answer });
    return response;
  };
}

let unavailable: string | false = 'the Server was not probed';

describe('Avro JSON payloads against a real Native Server', { skip }, () => {
  before(async () => {
    const info = await new HttpTransport({ endpoint: endpoint as string, token: serverToken }).request<Record<string, unknown>>('discover', '/cluster/info', { plane: 'control' });
    const capabilities = (info['capabilities'] ?? {}) as Record<string, { supported?: unknown; version?: unknown }>;
    const worker = ((info['worker_protocol'] as Record<string, unknown> | undefined)?.['server_capabilities'] ?? {}) as Record<string, { supported?: unknown; version?: unknown }>;
    const missing = REQUIRED_MEMBERS.filter((member) => capabilities[member]?.supported !== true || capabilities[member]?.version !== 1);
    if (worker['avro_json_workflow_task_responses_v2']?.supported !== true) {
      missing.push('avro_json_workflow_task_responses_v2');
    }
    unavailable = missing.length === 0 ? false : `the Server does not advertise ${missing.join(', ')} (DW_AVRO_JSON_* switches)`;
  });

  test('a client and a worker opted in to Avro JSON run a workflow that a binary client reads and replays', async (t) => {
    if (unavailable !== false) {
      t.skip(unavailable);
      return;
    }
    const exchanges: Exchange[] = [];
    const taskQueue = unique('ts-it-aj');
    const workflowId = unique('aj-flow');
    const options = { endpoint: endpoint as string, token: serverToken, avroJson: true, fetch: spy(exchanges) };
    const client = new Client(options);
    const worker = new Worker({ ...options, taskQueue, workflows: [flow], activities, stickyCacheSize: 0, pollTimeoutSeconds: 5, activityShutdownGraceMs: 1000 });
    const controller = new AbortController();
    const running = worker.run({ signal: controller.signal });
    let result: Record<string, unknown>;
    try {
      const transport = new HttpTransport({ endpoint: endpoint as string, token: serverToken });
      await eventually(async () => {
        const answer = await transport.request<Record<string, unknown>>('describe task queue', `/task-queues/${taskQueue}`, { plane: 'control' });
        return Array.isArray(answer['pollers']) && answer['pollers'].length > 0 ? true : undefined;
      });
      const handle = await client.start(flow, { workflowId, taskQueue, args: ['seed-1'] });
      // The signal goes in once the condition wait is recorded: a message
      // applied in the activation that first opens a wait is
      // durable-workflow/sdk-typescript#22 and #23. Signal-with-start on the
      // running workflow sends the signal input.
      await eventually(async () => ((await handle.history()).some((event) => event.event_type === 'ConditionWaitOpened') ? true : undefined));
      await client.signalWithStart(flow, go, { workflowId, taskQueue, args: ['seed-1'], signalArgs: ['ada'] });
      await eventually(async () => ((await handle.query(peek).catch(() => undefined))?.['started'] === 'ada' ? true : undefined));
      assert.equal(await handle.update(add, [{ sku: 'b-2', qty: 2, 3: 'three' }]), 1);
      result = (await handle.result({ signal: AbortSignal.timeout(30_000) })) as Record<string, unknown>;
    } finally {
      controller.abort();
      await running;
    }
    const stamp = { zeta: 1, alpha: 'é ✓', 10: [1.5, 'x'], nested: { b: true, a: null }, big: 2 ** 40 };
    assert.deepEqual(result, {
      shaped: { received: { seed: 'seed-1', stamp }, keys: ['seed', 'stamp'], note: 'ünïcode' },
      items: [{ 3: 'three', sku: 'b-2', qty: 2 }],
      started: 'ada',
      stamp,
    });

    // Which requests and answers carried Avro JSON.
    const carried = (suffix: RegExp, side: 'body' | 'answer'): boolean =>
      exchanges.some((exchange) => suffix.test(exchange.path) && exchange[side].includes('"codec":"avro-json"'));
    assert.ok(carried(/\/signal-with-start\//, 'body'), 'the signal-with-start signal input');
    assert.ok(!exchanges.find((exchange) => /\/signal-with-start\//.test(exchange.path))!.body.includes('"input":{"codec":"avro-json"'), 'the start input stays binary');
    assert.ok(carried(/\/update\//, 'body'), 'the update input');
    assert.ok(carried(/^\/worker\/activity-tasks\/[^/]+\/complete$/, 'body'), 'the activity result');
    assert.ok(carried(/^\/worker\/workflow-tasks\/[^/]+\/complete$/, 'body'), 'the workflow commands');
    assert.ok(carried(/^\/worker\/query-tasks\/[^/]+\/complete$/, 'body'), 'the query result');
    assert.ok(carried(/^\/worker\/workflow-tasks\/poll$/, 'answer'), 'workflow-task responses');
    const registration = exchanges.find((exchange) => exchange.path === '/worker/register')!;
    assert.ok(registration.body.includes('"avro_json_workflow_task_responses_v2"'));

    // A binary client reads the same result, and the history replays offline.
    const binary = new Client({ endpoint: endpoint as string, token: serverToken });
    const handle = binary.handle(workflowId);
    assert.deepEqual(await handle.result(), result);
    const events = (await handle.history()) as unknown as HistoryEvent[];
    assert.ok(!JSON.stringify(events).includes('avro-json'), 'history is stored binary');
    const replayed = await replay(flow as unknown as WorkflowDefinition<readonly never[], unknown>, events, {
      input: ['seed-1'],
      decodePayload: (payload) => fromEnvelope(payload),
    });
    assert.notEqual(replayed.outcome, 'nondeterminism', JSON.stringify(replayed));
    assert.deepEqual(replayed.steps, [], 'replaying the recorded history sends nothing new');
  });
});
