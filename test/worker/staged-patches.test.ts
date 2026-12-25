// The worker's side of staged patches: what it offers at registration, the
// protocol version of each request, the turns it reads with history, and the
// release of a run whose recorded patch it does not support.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, encodeArguments, type HistoryEvent, Worker, type WorkerOptions } from '../../src/index.ts';
import { FakeServer } from './fake-server.ts';

const TURNS = { supported: true, minimum_protocol_version: '1.24' };
const BOTH = { workflow_task_turns: TURNS, staged_workflow_patches: TURNS };

const step = defineActivity<[string], string>('staged.step');
const checkout = defineWorkflow('staged.checkout', async (ctx) => ctx.activity(step, (await ctx.patched('v2')) ? 'new' : 'old'));
const moving = defineWorkflow('staged.moving', async (ctx) => ctx.continueAsNew([], { targetBuild: 'promoted' }));

function serving(discovery: Record<string, unknown> = BOTH, answer: Record<string, unknown> = { protocol_version: '1.24' }, acknowledged: Record<string, unknown> = BOTH): FakeServer {
  const server = new FakeServer();
  server.handlers.set('/cluster/info', () => ({ status: 200, body: { capabilities: {}, worker_protocol: { server_capabilities: discovery } } }));
  server.registrationAnswer = answer;
  server.capabilities = acknowledged;
  return server;
}

async function running(server: FakeServer, options: Partial<WorkerOptions>, body: () => Promise<void>): Promise<void> {
  const controller = new AbortController();
  const worker = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', workerId: 'w-1', fetch: server.fetch, workflows: [checkout, moving], supportedPatchIds: ['v2'], ...options });
  const done = worker.run({ signal: controller.signal });
  try {
    await body();
  } finally {
    controller.abort();
    await done;
  }
}

const event = (sequence: number, event_type: string, payload: Record<string, unknown> = {}): HistoryEvent => ({ sequence, id: `ev-${sequence}`, event_type, payload });
const marker = (sequence: number, changeId: string, version: number): HistoryEvent =>
  event(sequence, 'VersionMarkerRecorded', { sequence: sequence - 1, change_id: changeId, version, min_supported: -1, max_supported: 1, staged_workflow_patch: true });

function task(fields: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    task_id: 'wt-1',
    workflow_task_attempt: 1,
    lease_owner: 'w-1',
    workflow_id: 'wf',
    run_id: 'run',
    workflow_type: 'staged.checkout',
    arguments: encodeArguments([]),
    history_events: [event(1, 'WorkflowStarted')],
    next_history_page_token: null,
    workflow_task_turn: { turn_sequence: 1, history_start_sequence: 1, history_end_sequence: null },
    workflow_task_turns: [{ turn_sequence: 1, history_start_sequence: 1, history_end_sequence: null }],
    staged_workflow_patch_state: { turn_sequence: 1, states: { v2: 'active' } },
    ...fields,
  };
}

const commandTypes = (body: Record<string, unknown> | undefined): unknown[] => ((body?.['commands'] ?? []) as Array<Record<string, unknown>>).map((command) => command['type']);

describe('staged patch negotiation', () => {
  test('offers the patches and runs workflow tasks at 1.24 once the Server confirms them', async () => {
    const server = serving();
    server.workflowTasks.push(task(), task({ task_id: 'wt-2', run_id: 'run-2', workflow_type: 'staged.moving', staged_workflow_patch_state: { turn_sequence: 1, states: {} } }));
    await running(server, {}, async () => {
      const [registration] = await server.until('/worker/register');
      const manifest = registration?.body['capability_manifest'] as Record<string, unknown>;
      assert.deepEqual(manifest['workflow_task_turns'], TURNS);
      assert.deepEqual(manifest['staged_workflow_patches'], TURNS);
      assert.deepEqual(registration?.body['supported_patch_ids'], ['v2']);
      assert.equal(registration?.protocol, '1.20');
      const [completion] = await server.until('/wt-1/complete');
      assert.deepEqual(commandTypes(completion?.body), ['record_version_marker', 'schedule_activity']);
      assert.equal(completion?.protocol, '1.24');
      // A target build needs 1.21; it does not lower the negotiated version.
      const [moved] = await server.until('/wt-2/complete');
      assert.equal(moved?.protocol, '1.24');
      assert.ok(server.calls('/workflow-tasks/poll').every((poll) => poll.protocol === '1.24'));
      assert.ok(server.calls('/worker/heartbeat').every((beat) => beat.protocol === '1.20'));
    });
  });

  test('an empty list opts in', async () => {
    const server = serving();
    await running(server, { supportedPatchIds: [] }, async () => {
      const [registration] = await server.until('/worker/register');
      assert.deepEqual(registration?.body['supported_patch_ids'], []);
      await server.until('/workflow-tasks/poll');
      assert.equal(server.calls('/workflow-tasks/poll')[0]?.protocol, '1.24');
    });
  });

  test('a worker that declares no list offers nothing', async () => {
    const server = serving();
    const controller = new AbortController();
    const worker = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', fetch: server.fetch, workflows: [checkout] });
    const done = worker.run({ signal: controller.signal });
    const [registration] = await server.until('/worker/register');
    const [poll] = await server.until('/workflow-tasks/poll');
    controller.abort();
    await done;
    const manifest = registration?.body['capability_manifest'] as Record<string, unknown>;
    assert.ok(!('workflow_task_turns' in manifest) && !('staged_workflow_patches' in manifest) && !('supported_patch_ids' in (registration?.body ?? {})));
    assert.equal(poll?.protocol, '1.20');
  });

  test('an answer without 1.24 keeps the base protocol, and the patch stays off', async () => {
    const server = serving(BOTH, { protocol_version: '1.20' });
    server.workflowTasks.push(task());
    await running(server, {}, async () => {
      const [completion] = await server.until('/wt-1/complete');
      assert.equal(completion?.protocol, '1.20');
      assert.deepEqual(commandTypes(completion?.body), ['schedule_activity']);
    });
  });

  test('supportedPatchIds must be distinct change ids', () => {
    for (const ids of [['a', 'a'], [''], [' a'], 'a' as unknown as string[]]) {
      assert.throws(() => new Worker({ endpoint: 'http://server', token: 't', taskQueue: 'q', workflows: [checkout], supportedPatchIds: ids }), TypeError);
    }
  });
});

describe('a staged patch that the worker does not declare', () => {
  const unready = () => ({ status: 409, body: { reason: 'staged_workflow_patch_unready', message: 'staged_workflow_patch_unready' } });
  const failure = async (server: FakeServer): Promise<Record<string, unknown>> => (await server.until('/fail'))[0]?.body['failure'] as Record<string, unknown>;

  test('fails the task before a completion is sent, and names the patch and the option', async () => {
    const server = serving();
    server.workflowTasks.push(task({ staged_workflow_patch_state: { turn_sequence: 1, states: { v2: 'unready' } } }));
    await running(server, { supportedPatchIds: [] }, async () => {
      const { type, message, reason } = await failure(server);
      assert.equal(type, 'WorkflowRefusal:staged_patch_undeclared');
      assert.match(message as string, /^patch "v2" is staged .*supportedPatchIds/);
      // Without a reason the Server judges by the message, which quotes the patch id.
      assert.equal(reason, 'staged_patch_undeclared');
      assert.equal(server.calls('/complete').length, 0);
    });
  });

  const both = defineWorkflow('staged.both', async (ctx) => [await ctx.patched('v1'), await ctx.patched('v2'), await ctx.activity(step, 'a')]);
  const scoped = defineWorkflow('staged.scoped', async (ctx) => {
    await ctx.patched('v2');
    return ctx.cancellationScope(async () => ctx.sleep(5));
  });
  for (const [name, type, path, says] of [
    ['one patch', 'staged.checkout', '/wt-1/complete', /^patch "v2" is staged/],
    ['two patches', 'staged.both', '/wt-1/complete', /^one of the patches "v1", "v2" is staged/],
    ['a patch before a cancellation scope', 'staged.scoped', '/cancellation-scopes/checkpoint', /^patch "v2" is staged/],
  ] as const) {
    test(`a worker without supportedPatchIds says the same after the Server's refusal: ${name}`, async () => {
      const server = serving();
      server.handlers.set(path, unready);
      const fields = task({ workflow_type: type });
      delete fields['staged_workflow_patch_state'];
      server.workflowTasks.push(fields);
      const controller = new AbortController();
      const worker = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', workerId: 'w-1', fetch: server.fetch, workflows: [checkout, both, scoped] });
      const done = worker.run({ signal: controller.signal });
      const { type: reported, message } = await failure(server);
      controller.abort();
      await done;
      assert.equal(reported, 'WorkflowRefusal:staged_patch_undeclared');
      assert.match(message as string, says);
      assert.match(message as string, /supportedPatchIds/);
    });
  }

  test('a declared patch that became unready keeps the reason of the Server', async () => {
    const server = serving();
    server.handlers.set('/wt-1/complete', unready);
    server.workflowTasks.push(task());
    await running(server, {}, async () => {
      assert.equal((await failure(server))['type'], 'WorkflowTaskCompletionRefused');
    });
  });
});

describe('staged patch claims', () => {
  test('pages the turns beside the history, including a page that holds only turns', async () => {
    const server = serving();
    const pages = [
      { history_events: [marker(2, 'v2', -1), event(3, 'ActivityScheduled', { sequence: 2, activity_type: 'staged.step', arguments: encodeArguments(['old']) })], workflow_task_turns: [], next_history_page_token: 'p2' },
      { history_events: [], workflow_task_turns: [{ turn_sequence: 2, history_start_sequence: 3, history_end_sequence: null }], next_history_page_token: null },
    ];
    server.handlers.set('/wt-1/history', () => ({ status: 200, body: pages.shift() }));
    server.workflowTasks.push(
      task({
        next_history_page_token: 'p1',
        workflow_task_turn: { turn_sequence: 2, history_start_sequence: 3, history_end_sequence: null },
        workflow_task_turns: [{ turn_sequence: 1, history_start_sequence: 1, history_end_sequence: 3 }],
        staged_workflow_patch_state: { turn_sequence: 2, states: { v2: 'active' } },
      }),
    );
    await running(server, {}, async () => {
      // The recorded branch replays; the run waits for its activity.
      const [report] = await server.until('/wt-1/fail');
      assert.equal((report?.body['failure'] as Record<string, unknown>)['type'], 'WorkflowTaskWaitingForHistory');
      assert.deepEqual(server.calls('/wt-1/history').map((call) => call.protocol), ['1.24', '1.24']);
    });
  });

  test('a run Native does not track records nothing and stays on the legacy branch', async () => {
    const server = serving();
    server.workflowTasks.push(task({ workflow_task_turn: undefined, workflow_task_turns: undefined, staged_workflow_patch_state: undefined }));
    await running(server, {}, async () => {
      const [completion] = await server.until('/wt-1/complete');
      assert.deepEqual(commandTypes(completion?.body), ['schedule_activity']);
    });
  });

  for (const [name, fields] of [
    ["turns that do not end with the claim's", { workflow_task_turn: { turn_sequence: 2, history_start_sequence: 1, history_end_sequence: null } }],
    ['no turns', { workflow_task_turns: [] }],
    ['no patch states', { staged_workflow_patch_state: null }],
    ["another turn's patch states", { staged_workflow_patch_state: { turn_sequence: 2, states: {} } }],
    ['an unknown patch state', { staged_workflow_patch_state: { turn_sequence: 1, states: { v2: 'paused' } } }],
    ['an undeclared patch reported ready', { staged_workflow_patch_state: { turn_sequence: 1, states: { other: 'active' } } }],
  ] as const) {
    test(`a claim with ${name} fails the task before any workflow code runs`, async () => {
      const server = serving();
      let ran = false;
      const spy = defineWorkflow('staged.checkout', async () => {
        ran = true;
      });
      server.workflowTasks.push(task(fields));
      await running(server, { workflows: [spy] }, async () => {
        const [failure] = await server.until('/wt-1/fail');
        assert.equal(failure?.protocol, '1.24');
        assert.notEqual((failure?.body['failure'] as Record<string, unknown>)['reason'], 'unsupported_workflow_patch');
      });
      assert.equal(ran, false);
    });
  }

  test('releases a run whose recorded patch it does not support, whatever the patch states say', async () => {
    const server = serving();
    server.workflowTasks.push(
      task({
        history_events: [event(1, 'WorkflowStarted'), marker(2, 'v3', -1)],
        workflow_task_turn: { turn_sequence: 2, history_start_sequence: 2, history_end_sequence: null },
        workflow_task_turns: [
          { turn_sequence: 1, history_start_sequence: 1, history_end_sequence: 2 },
          { turn_sequence: 2, history_start_sequence: 2, history_end_sequence: null },
        ],
        staged_workflow_patch_state: { turn_sequence: 2, states: { v3: 'active' } },
      }),
    );
    await running(server, {}, async () => {
      const [release] = await server.until('/wt-1/fail');
      assert.equal(release?.protocol, '1.24');
      assert.equal(release?.body['registration_token'], server.token);
      assert.deepEqual(release?.body['failure'], {
        type: 'worker_incompatibility',
        message: 'Worker lacks support for this patch.',
        reason: 'unsupported_workflow_patch',
        change_id: 'v3',
        recorded_version: -1,
      });
    });
  });
});
