import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ActivityStopped,
  Client,
  defineActivity,
  defineWorkflow,
  encodeArguments,
  implementActivity,
  NoWorkerSessionError,
  ServerError,
  withActivityOptions,
  Worker,
  WorkflowRun,
  type WorkerOptions,
} from '../../src/index.ts';
import { activityOptionFields } from '../../src/workflow/references.ts';
import { WorkerSessionManager } from '../../src/worker/sessions.ts';
import { activityTask, FakeServer } from './fake-server.ts';

const work = defineActivity<[string], string>('sess.work');
const sessionWork = withActivityOptions(work, {
  workerSession: {
    id: 'sess-alpha',
    requirements: ['gpu:l4', 'nvme', 'gpu:l4'],
    leaseSeconds: 60,
    ttlSeconds: 600,
    maxConcurrentActivities: 4,
    mustExist: false,
    noReacquire: true,
  },
});

function createWorker(server: FakeServer, options: Partial<WorkerOptions> = {}): Worker {
  return new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'sess-q',
    workerId: 'worker-sess-1',
    fetch: server.fetch,
    activities: [implementActivity(work, async (_ctx, v) => `ok:${v}`)],
    ...options,
  });
}

async function running(subject: Worker, body: (stop: () => Promise<void>) => Promise<void>): Promise<void> {
  const controller = new AbortController();
  const done = subject.run({ signal: controller.signal });
  try {
    await body(async () => {
      controller.abort();
      await done;
    });
  } finally {
    controller.abort();
    await done;
  }
}

function withSessionsClusterInfo(server: FakeServer, supported = true): void {
  server.handlers.set('/cluster/info', () => ({
    status: 200,
    body: {
      capabilities: {},
      worker_protocol: {
        server_capabilities: supported ? { worker_sessions: { supported: true, minimum_protocol_version: '1.8' } } : { worker_sessions: { supported: false } },
      },
    },
  }));
}

describe('WorkerSessionOptions validation and command fields', () => {
  test('emits defaults and explicit schedule_activity.worker_session fields', () => {
    const defaults = defineActivity<[string], string>('sess.default', {
      workerSession: { id: 'session-1' },
    });
    assert.deepEqual(activityOptionFields(defaults.options), {
      worker_session: {
        session_id: 'session-1',
        requirements: [],
        lease_seconds: 120,
        ttl_seconds: 1800,
        max_concurrent_activities: 1,
        create_if_missing: true,
        allow_reacquire_after_failure: true,
      },
    });

    const explicit = defineActivity<[string], string>('sess.explicit', {
      taskQueue: 'gpu-q',
      workerSession: {
        id: 'session-2',
        taskQueue: 'gpu-q',
        requirements: ['z-cap', 'a-cap', 'z-cap'],
        leaseSeconds: 30,
        ttlSeconds: 300,
        maxConcurrentActivities: 5,
        mustExist: true,
        noReacquire: true,
      },
    });
    assert.deepEqual(activityOptionFields(explicit.options), {
      queue: 'gpu-q',
      worker_session: {
        session_id: 'session-2',
        queue: 'gpu-q',
        requirements: ['a-cap', 'z-cap'],
        lease_seconds: 30,
        ttl_seconds: 300,
        max_concurrent_activities: 5,
        create_if_missing: false,
        allow_reacquire_after_failure: false,
      },
    });
  });

  test('rejects invalid workerSession activity options', () => {
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: '' } }), TypeError);
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: 'a'.repeat(256) } }), TypeError);
    assert.throws(
      () => defineActivity('sess.bad', { taskQueue: 'q-a', workerSession: { id: 's1', taskQueue: 'q-b' } }),
      /must match the activity taskQueue/,
    );
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: 's1', leaseSeconds: 0 } }), TypeError);
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: 's1', leaseSeconds: 86_401 } }), TypeError);
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: 's1', ttlSeconds: 0 } }), TypeError);
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: 's1', ttlSeconds: 2_592_001 } }), TypeError);
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: 's1', maxConcurrentActivities: 0 } }), TypeError);
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: 's1', maxConcurrentActivities: 1001 } }), TypeError);
    assert.throws(() => defineActivity('sess.bad', { workerSession: { id: 's1', requirements: [''] } }), TypeError);
    assert.throws(
      () => defineActivity('sess.bad', { workerSession: { id: 's1', requirements: Array.from({ length: 1001 }, (_, i) => `c${i}`) } }),
      TypeError,
    );
  });

  test('refuses workerSession on local activities and when worker_sessions is not negotiated', async () => {
    const localSessionFlow = defineWorkflow('sess.local-flow', async (ctx) => {
      return await ctx.localActivity(sessionWork, 'x');
    });
    const localRun = new WorkflowRun(localSessionFlow, {
      workflowId: 'wf-local-sess',
      runId: 'run-local-sess',
      capabilities: { local_activities: { supported: true }, worker_sessions: true },
    });
    try {
      const result = await localRun.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
      assert.equal(result.outcome, 'refused');
      assert.match(result.refusal.message, /worker session/);
    } finally {
      localRun.dispose();
    }

    const sessionFlow = defineWorkflow('sess.remote-flow', async (ctx) => {
      return await ctx.activity(sessionWork, 'x');
    });
    const noCapRun = new WorkflowRun(sessionFlow, {
      workflowId: 'wf-nocap',
      runId: 'run-nocap',
      capabilities: {},
    });
    try {
      const result = await noCapRun.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
      assert.equal(result.outcome, 'refused');
      assert.equal(result.refusal.kind, 'unsupported_capability');
      assert.equal(result.refusal.capability, 'worker_sessions');
    } finally {
      noCapRun.dispose();
    }

    // Replaying a recorded session activity still works even when worker_sessions is not enabled.
    const replayRun = new WorkflowRun(sessionFlow, {
      workflowId: 'wf-replay-sess',
      runId: 'run-replay-sess',
      capabilities: {},
    });
    try {
      const result = await replayRun.activate([
        { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
        { sequence: 2, event_type: 'ActivityScheduled', payload: { sequence: 1, activity_type: 'sess.work', activity_execution_id: 'ax-1' } },
        { sequence: 3, event_type: 'ActivityCompleted', payload: { sequence: 1, result: 'done' } },
      ]);
      assert.equal(result.outcome, 'completed');
      assert.equal(result.result, 'done');
    } finally {
      replayRun.dispose();
    }
  });
});

describe('Worker session registration, renewal, close and limits', () => {
  test('validates WorkerOptions.workerSessions capabilities and maxConcurrentSessions', () => {
    const server = new FakeServer();
    assert.throws(() => createWorker(server, { workerSessions: { maxConcurrentSessions: 0 } }), TypeError);
    assert.throws(() => createWorker(server, { workerSessions: { capabilities: ['worker_sessions'] } }), TypeError);
    assert.throws(() => createWorker(server, { workerSessions: { capabilities: ['sticky_execution'] } }), TypeError);
    assert.throws(() => createWorker(server, { workerSessions: { capabilities: ['workflow_custom'] } }), TypeError);
    assert.throws(() => createWorker(server, { workerSessions: { capabilities: ['activity_custom'] } }), TypeError);
    assert.throws(() => createWorker(server, { workerSessions: { capabilities: ['worker_session_x'] } }), TypeError);
  });

  test('registers worker_sessions manifest, flat capabilities and max_concurrent_worker_sessions', async () => {
    const server = new FakeServer();
    withSessionsClusterInfo(server, true);
    await running(
      createWorker(server, {
        workerSessions: { capabilities: ['gpu:l4', 'nvme', 'gpu:l4'], maxConcurrentSessions: 4 },
      }),
      async () => {
        const [reg] = await server.until('/worker/register');
        const caps = reg?.body['capabilities'] as string[];
        const manifest = reg?.body['capability_manifest'] as Record<string, unknown>;
        assert.ok(caps.includes('worker_sessions'));
        assert.ok(caps.includes('gpu:l4'));
        assert.ok(caps.includes('nvme'));
        assert.equal(caps.filter((c) => c === 'gpu:l4').length, 1);
        assert.deepEqual(manifest['worker_sessions'], { supported: true, minimum_protocol_version: '1.18' });
        assert.equal(reg?.body['max_concurrent_worker_sessions'], 4);
      },
    );
  });

  test('fails registration when workerSessions is enabled and the Server does not support it', async () => {
    const server = new FakeServer();
    withSessionsClusterInfo(server, false);
    const worker = createWorker(server, { workerSessions: true });
    await assert.rejects(
      () => worker.run(),
      (error: unknown) => error instanceof ServerError && error.reason === 'worker_sessions_unavailable',
    );
  });

  test('renews held sessions on cadence, reports available_worker_session_slots, and closes on shutdown', async () => {
    const server = new FakeServer();
    withSessionsClusterInfo(server, true);
    server.handlers.set('/worker/sessions/sess-hold/heartbeat', (body) => ({
      status: 200,
      body: {
        admitted: true,
        outcome: 'heartbeat_recorded',
        session: {
          session_id: 'sess-hold',
          status: 'active',
          lease_owner: body['worker_id'],
        },
      },
    }));
    server.handlers.set('/worker/sessions/sess-hold', () => ({
      status: 200,
      body: {
        admitted: true,
        outcome: 'closed',
        session: { session_id: 'sess-hold', status: 'closed', lease_owner: 'worker-sess-1' },
      },
    }));

    let seenSessionId: string | null = null;
    const activity = implementActivity(work, async (ctx, v) => {
      seenSessionId = ctx.info.workerSessionId;
      return `held:${v}`;
    });

    server.activityTasks.push({
      ...activityTask({ id: 'hold-1', type: 'sess.work', arguments: encodeArguments(['a']) }),
      lease_owner: 'worker-sess-1',
      worker_session: {
        session_id: 'sess-hold',
        status: 'active',
        lease_owner: 'worker-sess-1',
        lease_seconds: 2,
        ttl_expires_at: new Date(Date.now() + 60_000).toISOString(),
      },
    });

    await running(createWorker(server, { activities: [activity], workerSessions: { maxConcurrentSessions: 3 } }), async (stop) => {
      await server.until('/at-hold-1/complete');
      assert.equal(seenSessionId, 'sess-hold');

      // Lease is 2s -> renewal is due after 1s; renewal loop ticks every 1s.
      const [renewal] = await server.until('/worker/sessions/sess-hold/heartbeat', 1, 4000);
      assert.equal(renewal?.body['worker_id'], 'worker-sess-1');
      assert.equal(renewal?.body['lease_seconds'], 2);
      assert.equal(renewal?.body['registration_token'], server.token);

      // Fleet heartbeat reports 2 available slots (limit 3 - 1 held).
      const [fleetBeat] = await server.until('/worker/heartbeat', 1, 3000);
      assert.equal(fleetBeat?.body['available_worker_session_slots'], 2);

      await stop();
      const [closed] = server.calls('/worker/sessions/sess-hold');
      assert.equal(closed?.method, 'DELETE');
      assert.equal(closed?.body['worker_id'], 'worker-sess-1');
      assert.equal(closed?.body['reason'], 'worker_shutdown');
      assert.equal(closed?.body['registration_token'], server.token);
      // Close happens before deregister.
      const closeIndex = server.received.findIndex((c) => c.path === '/worker/sessions/sess-hold' && c.method === 'DELETE');
      const deregIndex = server.received.findIndex((c) => c.path.endsWith('/deregister'));
      assert.ok(closeIndex >= 0 && deregIndex > closeIndex, 'held sessions must close before deregister');
    });
  });

  function sessionTask(id: string, type: string): Record<string, unknown> {
    return {
      ...activityTask({ id, type, arguments: encodeArguments(['a']) }),
      lease_owner: 'worker-sess-1',
      worker_session: { session_id: `sess-${id}`, status: 'active', lease_owner: 'worker-sess-1', lease_seconds: 2, ttl_expires_at: null },
    };
  }

  test('renews a session while its activity still runs after shutdown began', async () => {
    const server = new FakeServer();
    withSessionsClusterInfo(server, true);
    server.handlers.set('/worker/sessions/sess-drain/heartbeat', () => ({
      status: 200,
      body: { admitted: true, outcome: 'heartbeat_recorded', session: { session_id: 'sess-drain', status: 'active', lease_owner: 'worker-sess-1' } },
    }));
    let finish: () => void = () => undefined;
    const finished = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let begun: () => void = () => undefined;
    const started = new Promise<void>((resolve) => {
      begun = resolve;
    });
    const activity = implementActivity(work, async (_ctx, _v: string) => {
      begun();
      await finished;
      return 'done';
    });
    server.activityTasks.push(sessionTask('drain', 'sess.work'));
    await running(createWorker(server, { activities: [activity], workerSessions: true, activityShutdownGraceMs: 10_000 }), async (stop) => {
      await started;
      const stopping = stop();
      const before = server.calls('/worker/sessions/sess-drain/heartbeat').length;
      await server.until('/worker/sessions/sess-drain/heartbeat', before + 1, 5000);
      finish();
      await stopping;
      const paths = server.received.map((call) => `${call.method} ${call.path}`);
      const completed = paths.indexOf('POST /worker/activity-tasks/at-drain/complete');
      const closed = paths.indexOf('DELETE /worker/sessions/sess-drain');
      assert.ok(completed >= 0 && closed > completed, 'the session closes after its activity reported');
    });
  });

  test('holds the session of an attempt that fails before its function runs', async () => {
    const server = new FakeServer();
    withSessionsClusterInfo(server, true);
    server.activityTasks.push(sessionTask('unknown', 'sess.not-registered'));
    await running(createWorker(server, { workerSessions: true }), async (stop) => {
      await server.until('/at-unknown/fail');
      await stop();
      assert.equal(server.calls('/worker/sessions/sess-unknown').filter((call) => call.method === 'DELETE').length, 1);
    });
  });

  test('closeWorkerSession closes the session before activity completion and throws outside a session', async () => {
    const server = new FakeServer();
    withSessionsClusterInfo(server, true);
    server.handlers.set('/worker/sessions/sess-close', () => ({
      status: 200,
      body: {
        admitted: true,
        outcome: 'closed',
        session: { session_id: 'sess-close', status: 'closed', lease_owner: 'worker-sess-1' },
      },
    }));

    let plainThrewNoSession = false;
    const activity = implementActivity(work, async (ctx, mode) => {
      if (mode === 'plain') {
        try {
          ctx.closeWorkerSession();
        } catch (error) {
          plainThrewNoSession = error instanceof NoWorkerSessionError;
        }
        return 'plain-ok';
      }
      ctx.closeWorkerSession('finished_work');
      return 'closed-ok';
    });

    server.activityTasks.push(
      {
        ...activityTask({ id: 'plain-1', type: 'sess.work', arguments: encodeArguments(['plain']) }),
        lease_owner: 'worker-sess-1',
      },
      {
        ...activityTask({ id: 'close-1', type: 'sess.work', arguments: encodeArguments(['close']) }),
        lease_owner: 'worker-sess-1',
        worker_session: {
          session_id: 'sess-close',
          status: 'active',
          lease_owner: 'worker-sess-1',
          lease_seconds: 120,
        },
      },
    );

    await running(createWorker(server, { activities: [activity], workerSessions: true }), async () => {
      await server.until('/at-plain-1/complete');
      await server.until('/at-close-1/complete');
      assert.equal(plainThrewNoSession, true);

      const closeIndex = server.received.findIndex((c) => c.path === '/worker/sessions/sess-close' && c.method === 'DELETE');
      const completeIndex = server.received.findIndex((c) => c.path === '/worker/activity-tasks/at-close-1/complete');
      assert.ok(closeIndex >= 0 && completeIndex > closeIndex, 'closeWorkerSession must DELETE before /complete');
      assert.equal(server.received[closeIndex]?.body['reason'], 'finished_work');
      assert.equal(server.received[closeIndex]?.body['registration_token'], server.token);
    });
  });

  test('stops a running activity with session_lost when heartbeat reports session ownership loss', async () => {
    const server = new FakeServer();
    withSessionsClusterInfo(server, true);
    server.handlers.set('/at-lost-1/heartbeat', () => ({
      status: 409,
      body: { reason: 'session_owner_mismatch', message: 'another worker owns this session' },
    }));

    let stopReason: string | null = null;
    const activity = implementActivity(work, async (ctx, _input) => {
      await ctx.heartbeat({ message: 'working' });
      const reason = ctx.signal.reason;
      if (reason instanceof ActivityStopped) {
        stopReason = reason.reason;
      }
      throw reason;
    });

    server.activityTasks.push({
      ...activityTask({ id: 'lost-1', type: 'sess.work', arguments: encodeArguments(['go']) }),
      lease_owner: 'worker-sess-1',
      worker_session: {
        session_id: 'sess-lost',
        status: 'active',
        lease_owner: 'worker-sess-1',
        lease_seconds: 120,
      },
    });

    await running(createWorker(server, { activities: [activity], workerSessions: true }), async () => {
      await server.until('/at-lost-1/heartbeat');
      await new Promise((resolve) => setTimeout(resolve, 40));
      assert.equal(stopReason, 'session_lost');
      assert.equal(server.calls('/at-lost-1/fail').length, 0, 'session_lost must not report an activity failure');
      assert.equal(server.calls('/worker/sessions/sess-lost').length, 0, 'dropped session must not be closed on shutdown');
    });
  });

  test('WorkerSessionManager enforces slot counting and TTL expiry', () => {
    const manager = new WorkerSessionManager(2);
    assert.equal(manager.availableSlots(), 2);
    const heldA = manager.begin(
      { sessionId: 'a', status: 'active', leaseOwner: 'w1', leaseSeconds: 10, ttlExpiresAtMs: 5_000 },
      'w1',
      1_000,
    );
    const heldB = manager.begin(
      { sessionId: 'b', status: 'active', leaseOwner: 'w1', leaseSeconds: 10, ttlExpiresAtMs: 100_000 },
      'w1',
      1_000,
    );
    assert.ok(heldA && heldB);
    assert.equal(manager.availableSlots(), 0);
    // At t=6000: a's TTL passed (dropped), b's lease (10s) is half spent (due).
    const due = manager.due(6_000);
    assert.deepEqual(
      due.map((h) => h.id),
      ['b'],
    );
    assert.equal(manager.availableSlots(), 1);
  });
});

describe('Client worker session diagnostics', () => {
  test('lists worker sessions and describes one session', async () => {
    const server = new FakeServer();
    const snapshot = {
      session_id: 'sess-diag-1',
      namespace: 'default',
      connection: null,
      queue: 'gpu-q',
      requirements: ['gpu:l4'],
      status: 'active',
      lease_owner: 'worker-1',
      holder: {
        worker_id: 'worker-1',
        task_queue: 'gpu-q',
        status: 'active',
        last_heartbeat_at: '2026-12-21T15:00:00Z',
        is_stale: false,
      },
      lease_expires_at: '2026-12-21T15:02:00Z',
      ttl_expires_at: '2026-12-21T15:30:00Z',
      closed_at: null,
      failure_reason: null,
      lease_seconds: 120,
      ttl_seconds: 1800,
      max_concurrent_activities: 2,
      create_if_missing: true,
      allow_reacquire_after_failure: true,
      active_activity_count: 1,
      last_heartbeat_at: '2026-12-21T15:00:00Z',
      created_at: '2026-12-21T15:00:00Z',
      updated_at: '2026-12-21T15:00:00Z',
    };
    server.handlers.set('/worker-sessions', () => ({
      status: 200,
      body: {
        namespace: 'default',
        metrics: { total: 1, active: 1, closed: 0, expired: 0, failed: 0, orphaned: 0 },
        sessions: [snapshot],
      },
    }));
    server.handlers.set('/worker-sessions/sess-diag-1', () => ({
      status: 200,
      body: { namespace: 'default', session: snapshot },
    }));

    const client = new Client({ endpoint: 'http://server', token: 'secret', fetch: server.fetch });
    const list = await client.workerSessions();
    assert.equal(list.namespace, 'default');
    assert.deepEqual(list.metrics, { total: 1, active: 1, closed: 0, expired: 0, failed: 0, orphaned: 0 });
    assert.equal(list.sessions.length, 1);
    assert.equal(list.sessions[0]?.sessionId, 'sess-diag-1');
    assert.equal(list.sessions[0]?.holder?.workerId, 'worker-1');
    assert.equal(list.sessions[0]?.holder?.isStale, false);

    const one = await client.workerSession('sess-diag-1');
    assert.equal(one.sessionId, 'sess-diag-1');
    assert.equal(one.queue, 'gpu-q');
    assert.deepEqual(one.requirements, ['gpu:l4']);
    assert.equal(one.maxConcurrentActivities, 2);
    assert.equal(one.activeActivityCount, 1);

    await assert.rejects(() => client.workerSession(''), TypeError);
  });
});
