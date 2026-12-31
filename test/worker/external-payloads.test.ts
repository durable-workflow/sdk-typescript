import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  defineActivity,
  defineQuery,
  defineSignal,
  defineWorkflow,
  encodeArguments,
  encodePayload,
  fromEnvelope,
  implementActivity,
  isExternalEnvelope,
  toEnvelope,
  Worker,
  type WorkerOptions,
  type WorkflowContext,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { ExternalStorage } from '../transport/external-storage.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

const big = 'y'.repeat(5000);
const echo = defineActivity<[string], string>('test.echo');
const status = defineQuery<[], string>('status');

const relay = defineWorkflow(
  'test.relay',
  async (ctx, text: string) => {
    let state = 'started';
    ctx.setQueryHandler(status, () => state);
    const echoed = await ctx.activity(echo, text);
    state = `echoed ${echoed.length}`;
    return { length: echoed.length, input: text.length };
  },
  { queries: [status] },
);

function setup(options: Partial<WorkerOptions> = {}): { server: FakeServer; storage: ExternalStorage; worker: Worker; queryTasks: Record<string, unknown>[] } {
  const server = new FakeServer();
  const storage = new ExternalStorage();
  const queryTasks: Record<string, unknown>[] = [];
  // The fake answers query polls itself: one queued task, otherwise a short wait.
  const fetch = async (url: string, init: RequestInit): Promise<Response> => {
    if (new URL(url).pathname === '/api/worker/query-tasks/poll') {
      const task = queryTasks.shift();
      if (task === undefined) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      return new Response(JSON.stringify({ task: task ?? null }), { status: 200 });
    }
    return server.fetch(url, init);
  };
  const worker = new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'q',
    workerId: 'worker-1',
    fetch: storage.wrap(fetch),
    workflows: [relay],
    activities: [implementActivity(echo, async (_ctx, text) => `${text}${text}`)],
    ...options,
  });
  return { server, storage, worker, queryTasks };
}

async function running(subject: Worker, body: () => Promise<void>): Promise<void> {
  const controller = new AbortController();
  const done = subject.run({ signal: controller.signal });
  try {
    await body();
  } finally {
    controller.abort();
    await done;
  }
}

describe('Worker external payloads', () => {
  test('activity arguments stored by reference are fetched and verified, and a large result is stored by reference', async () => {
    const { server, storage, worker } = setup();
    server.activityTasks.push(activityTask({ id: 'a1', type: 'test.echo', arguments: storage.store(encodeArguments([big]).blob) }));
    await running(worker, async () => {
      const [completion] = await server.until('/activity-tasks/at-a1/complete');
      const result = completion?.body['result'];
      assert.ok(isExternalEnvelope(result));
      assert.equal(storage.uploads.length, 1);
      assert.equal(storage.uploads[0]!.headers['X-Durable-Workflow-Payload-Completion'], undefined);
      const stored = storage.objects.get(result.external_payload.reference_id)!;
      assert.equal(fromEnvelope({ codec: 'avro', blob: new TextDecoder().decode(stored.bytes) }), `${big}${big}`);
      assert.equal(completion?.body['activity_attempt_id'], 'aa-a1');
    });
  });

  test('in a namespace without storage a large result stays inline', async () => {
    const { server, storage, worker } = setup();
    Object.assign(storage, { configured: false, status: 'unconfigured', threshold: null });
    server.activityTasks.push(activityTask({ id: 'a2', type: 'test.echo', arguments: storage.store(encodeArguments([big]).blob) }));
    await running(worker, async () => {
      const [completion] = await server.until('/activity-tasks/at-a2/complete');
      assert.equal(fromEnvelope(completion?.body['result']), `${big}${big}`);
      assert.equal(storage.uploads.length, 0);
    });
  });

  test('a result that the Server takes neither inline nor by reference fails the activity for good', async () => {
    for (const configured of [true, false]) {
      const { server, storage, worker } = setup();
      Object.assign(storage, configured ? { storageMaxBytes: 9000 } : { configured, status: 'unconfigured', threshold: null, maxPayloadBytes: 9000 });
      server.activityTasks.push(activityTask({ id: 'a4', type: 'test.echo', arguments: encodeArguments([big]) }));
      await running(worker, async () => {
        const [failure] = await server.until('/activity-tasks/at-a4/fail');
        const report = failure?.body['failure'] as Record<string, unknown>;
        assert.deepEqual([report['type'], report['non_retryable']], ['ActivityResultTooLarge', true]);
        assert.match(String(report['message']), /an encoded payload of 13\d{3} bytes is larger than the Server's limit of 9000/);
      });
    }
  });

  test("a local activity's large result is kept while the policy cannot be read, and stored once storage is set up", async (t) => {
    let ran = 0;
    let unreadable = false;
    let later = 0;
    const now = Date.now;
    t.mock.method(Date, 'now', () => now() + later);
    const local = defineWorkflow('test.local', async (ctx) => (await ctx.localActivity(echo, big)).length);
    const activity = implementActivity(echo, async (_ctx, text) => {
      ran++;
      later = 60_000; // The policy that the worker read when it started is outdated by now.
      unreadable = true;
      setTimeout(() => {
        Object.assign(storage, { configured: true, status: 'available' });
        unreadable = false;
      }, 300);
      return `${text}${text}`;
    });
    const { server, storage, worker } = setup({ workflows: [local], activities: [activity] });
    Object.assign(storage, { configured: false, status: 'unconfigured', threshold: null, maxPayloadBytes: 9000 });
    const info = storage.info.bind(storage);
    storage.info = () => {
      if (unreadable) {
        throw new TypeError('not reachable');
      }
      return info();
    };
    server.workflowTasks.push(workflowTask({ run: 'k', type: 'test.local', arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }));
    await running(worker, async () => {
      const [completion] = await server.until('/complete', 1, 70_000);
      const [record] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(record?.['outcome'], 'completed');
      assert.ok(isExternalEnvelope(record?.['result']));
      assert.equal(ran, 1);
    });
  });

  describe('a local activity waits until a value before it is stored', () => {
    const work = defineActivity<[string], string>('test.work');
    const refusal = { status: 409, body: { reason: 'external_payload_storage_disabled', retryable: false } };
    const large = big.repeat(2);
    const start = (flow: WorkflowDefinition, refused: number): { ran: string[]; server: FakeServer; storage: ExternalStorage; worker: Worker } => {
      const ran: string[] = [];
      const activity = implementActivity(work, async (_ctx, text) => {
        ran.push(text.slice(0, 6));
        return 'done';
      });
      const { server, storage, worker } = setup({ workflows: [flow], activities: [activity] });
      storage.maxPayloadBytes = 9000;
      storage.uploadRefusals = Array.from({ length: refused }, () => refusal);
      server.handlers.set('/cancellation-scopes/checkpoint', (body) => ({
        status: 200,
        body: { checkpointed: true, next_sequence: Number(body['start_sequence']) + (body['commands'] as unknown[]).length },
      }));
      server.workflowTasks.push(workflowTask({ run: 's', type: flow.name, arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }));
      return { ran, server, storage, worker };
    };
    const commands = (call: { body: Record<string, unknown> } | undefined): Array<Record<string, unknown>> => call?.body['commands'] as Array<Record<string, unknown>>;
    const between = defineWorkflow('test.between', async (ctx) => {
      await ctx.localActivity(work, 'first');
      await ctx.sideEffect(() => large);
      await ctx.localActivity(work, 'second');
    });
    const own = defineWorkflow('test.own', async (ctx) => {
      await ctx.localActivity(work, large);
    });

    test('in a step before it: both are recorded first', async () => {
      const { ran, server, worker } = start(between, 0);
      await running(worker, async () => {
        const [completion] = await server.until('/complete');
        const [checkpoint] = server.calls('/cancellation-scopes/checkpoint');
        assert.deepEqual(commands(checkpoint).map(({ type }) => type), ['record_local_activity', 'record_side_effect']);
        assert.ok(isExternalEnvelope(commands(checkpoint)[1]?.['result']));
        assert.deepEqual(commands(completion).map(({ type }) => type), ['record_local_activity', 'complete_workflow']);
        assert.deepEqual(ran, ['first', 'second']);
      });
    });

    test('in a step before it, while the storage is away: only what comes before the value is recorded', async () => {
      const { ran, server, worker } = start(between, 10);
      await running(worker, async () => {
        await server.until('/fail');
        assert.deepEqual(server.calls('/cancellation-scopes/checkpoint').map((call) => commands(call).map(({ type }) => type)), [['record_local_activity']]);
        assert.deepEqual(ran, ['first']);
      });
    });

    test('in its own arguments', async () => {
      const { ran, server, storage, worker } = start(own, 0);
      await running(worker, async () => {
        const [completion] = await server.until('/complete');
        assert.ok(isExternalEnvelope(commands(completion)[0]?.['arguments']));
        assert.equal(storage.uploads.length, 1);
        assert.equal(ran.length, 1);
      });
      const away = start(own, 10);
      await running(away.worker, async () => {
        await away.server.until('/fail');
        assert.deepEqual(away.ran, []);
      });
    });
  });

  test('an activity whose argument reference cannot be read fails with the typed outcome', async () => {
    const { server, worker } = setup();
    const missing = new ExternalStorage().store(encodeArguments(['gone']).blob);
    server.activityTasks.push(activityTask({ id: 'a3', type: 'test.echo', arguments: missing }));
    await running(worker, async () => {
      const [failure] = await server.until('/activity-tasks/at-a3/fail');
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'ExternalPayloadFailure');
      assert.equal(report['non_retryable'], true);
      assert.match(String(report['message']), /external_payload_not_found/);
    });
  });

  test('workflow arguments and history payloads stored by reference replay, cold and warm, and a large workflow result is stored', async () => {
    for (const stickyCacheSize of [0, 100]) {
      const { server, storage, worker } = setup({ activities: [], stickyCacheSize });
      server.workflowTasks.push(
        workflowTask({
          run: `r-${stickyCacheSize}`,
          type: 'test.relay',
          arguments: storage.store(encodeArguments([big]).blob),
          events: [
            ['WorkflowStarted', {}],
            ['ActivityScheduled', { sequence: 1, activity_type: 'test.echo' }],
            ['ActivityCompleted', { sequence: 1, result: storage.store(encodePayload(`${big}${big}`)) }],
          ],
        }),
      );
      await running(worker, async () => {
        const [completion] = await server.until('/complete');
        const [terminal] = completion?.body['commands'] as Array<Record<string, unknown>>;
        assert.equal(terminal?.['type'], 'complete_workflow');
        // {length, input} is small: it stays inline under the 1 KiB threshold.
        assert.deepEqual(fromEnvelope(terminal?.['result']), { length: 10000, input: 5000 });
        assert.equal(storage.fetches.length, 2);
        assert.equal(storage.uploads.length, 0);
      });
    }
  });

  test('a history payload whose stored bytes fail verification fails the task as payload_type_mismatch at its event', async () => {
    const { server, storage, worker } = setup({ activities: [] });
    const result = storage.store(encodePayload('the recorded result'));
    storage.tamper = (object) => (object.reference['reference_id'] === result.external_payload['reference_id'] ? { bytes: new TextEncoder().encode(encodePayload('the altered result')).subarray(0, object.bytes.byteLength) } : {});
    server.workflowTasks.push(
      workflowTask({
        run: 'r-tampered',
        type: 'test.relay',
        arguments: encodeArguments(['x']),
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.echo' }],
          ['ActivityStarted', { sequence: 1 }],
          ['ActivityCompleted', { sequence: 1, result }],
        ],
      }),
    );
    await running(worker, async () => {
      const [failure] = await server.until('/fail');
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'ExternalPayloadFailure');
      assert.equal(report['reason'], 'payload_type_mismatch');
      assert.equal(report['sequence'], 4);
      assert.match(String(report['message']), /external_payload_integrity_mismatch in ActivityCompleted at history sequence 4/);
    });
  });

  test('what a workflow passes to a child, to its next run and to another workflow goes by reference', async () => {
    const inner = defineWorkflow('test.inner', async (_ctx, text: string) => text.length);
    const said = defineSignal<[string]>('test.said');
    const passes = {
      start_child_workflow: (ctx: WorkflowContext, text: string) => ctx.child(inner, { args: [text] }),
      continue_as_new: (ctx: WorkflowContext, text: string) => ctx.continueAsNew([text]),
      signal_external_workflow: (ctx: WorkflowContext, text: string) => ctx.signalExternalWorkflow('other', said, text),
    };
    for (const [type, pass] of Object.entries(passes)) {
      const outer = defineWorkflow('test.outer', async (ctx, text: string) => {
        await pass(ctx, text);
      });
      const { server, storage, worker } = setup({ workflows: [outer, inner], activities: [] });
      server.workflowTasks.push(workflowTask({ run: 'r', type: 'test.outer', arguments: encodeArguments([big]), events: [['WorkflowStarted', {}]] }));
      await running(worker, async () => {
        const [completion] = await server.until('/complete');
        const [command] = completion?.body['commands'] as Array<Record<string, unknown>>;
        assert.equal(command?.['type'], type);
        assert.ok(isExternalEnvelope(command?.['arguments']));
        assert.equal(storage.uploads.length, 1);
      });
    }
  });

  test('an item of a stream stays inline, and a too large one fails the task', async () => {
    const writer = defineWorkflow('test.writer', async (ctx, text: string) => {
      ctx.appendWorkflowStream('output', [{ payload: 'small' }, { payload: text }]);
    });
    const { server, storage, worker } = setup({ workflows: [writer], activities: [] });
    storage.maxPayloadBytes = 9000;
    const large = big.repeat(2);
    for (const [run, text] of [['fits', big], ['large', large]] as const) {
      server.workflowTasks.push(workflowTask({ run, type: 'test.writer', arguments: storage.store(encodeArguments([text]).blob), events: [['WorkflowStarted', {}]] }));
    }
    await running(worker, async () => {
      const [completion] = await server.until('/complete');
      assert.match(JSON.stringify(completion?.body['commands']), new RegExp(toEnvelope(big).blob.replaceAll('+', '\\+')));
      const [failure] = await server.until('/fail');
      assert.match(JSON.stringify(failure?.body['failure']), /payload_encode_failed/);
      assert.match(JSON.stringify(failure?.body['failure']), /larger than the Server's limit of 9000, and external storage doesn't help here/);
      assert.equal(storage.uploads.length, 0);
    });
  });

  test('large command arguments and workflow results are stored by reference', async () => {
    const passthrough = defineWorkflow('test.passthrough', async (ctx, text: string) => {
      const echoed = await ctx.activity(echo, text);
      return echoed;
    });
    const { server, worker } = setup({ workflows: [passthrough], activities: [] });
    server.workflowTasks.push(workflowTask({ run: 'p', type: 'test.passthrough', arguments: encodeArguments([big]), events: [['WorkflowStarted', {}]] }));
    server.workflowTasks.push(
      workflowTask({
        run: 'q',
        type: 'test.passthrough',
        arguments: encodeArguments([big]),
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.echo' }],
          ['ActivityCompleted', { sequence: 1, result: toEnvelope(big) }],
        ],
      }),
    );
    await running(worker, async () => {
      const completions = await server.until('/complete', 2);
      const commands = completions.map((completion) => (completion.body['commands'] as Array<Record<string, unknown>>)[0]!);
      const schedule = commands.find((command) => command['type'] === 'schedule_activity')!;
      const complete = commands.find((command) => command['type'] === 'complete_workflow')!;
      assert.ok(isExternalEnvelope(schedule['arguments']));
      assert.ok(isExternalEnvelope(complete['result']));
    });
  });

  test('a query task reads its arguments and history by reference', async () => {
    const { server, storage, worker, queryTasks } = setup({ activities: [] });
    queryTasks.push({
      query_task_id: 'qt-1',
      query_task_attempt: 1,
      workflow_type: 'test.relay',
      query_name: 'status',
      query_arguments: storage.store(encodeArguments([]).blob),
      workflow_arguments: storage.store(encodeArguments([big]).blob),
      history_events: [
        { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
        { sequence: 2, event_type: 'ActivityScheduled', payload: { sequence: 1, activity_type: 'test.echo' } },
        { sequence: 3, event_type: 'ActivityCompleted', payload: { sequence: 1, result: storage.store(encodePayload(`${big}!`)) } },
      ],
    });
    await running(worker, async () => {
      const [completion] = await server.until('/query-tasks/qt-1/complete');
      assert.equal(fromEnvelope(completion?.body['result_envelope']), 'echoed 5001');
    });
  });

  test('a query whose answer is too large fails with the size and the limit', async () => {
    const wordy = defineWorkflow('test.wordy', async (ctx) => {
      ctx.setQueryHandler(status, () => 'y'.repeat(196_595));
      await ctx.sleep(600);
    }, { queries: [status] });
    const { server, worker, queryTasks } = setup({ workflows: [wordy], activities: [] });
    queryTasks.push({
      query_task_id: 'qt-1',
      query_task_attempt: 1,
      workflow_type: 'test.wordy',
      query_name: 'status',
      query_arguments: encodeArguments([]),
      workflow_arguments: encodeArguments([]),
      history_events: [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }],
    });
    await running(worker, async () => {
      const [failure] = await server.until('/query-tasks/qt-1/fail');
      assert.match(JSON.stringify(failure?.body['failure']), /encoded answer of 262148 bytes is larger than the Server's limit of 262144/);
    });
  });
});
