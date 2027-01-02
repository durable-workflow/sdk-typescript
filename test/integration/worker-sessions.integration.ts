// Live worker sessions integration tests against a real Native Server.
// Verifies session affinity, exclusion of workers without worker_sessions,
// takeover after lease expiry, noReacquire refusal, explicit session close,
// and client workerSessions() / workerSession() diagnostics.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ActivityFailure,
  defineActivity,
  defineSignal,
  defineWorkflow,
  implementActivity,
  withActivityOptions,
  Worker,
  type WorkerOptions,
} from '../../src/index.ts';
import { client, eventually, serverToken, serverUrl, skip, unique } from './support.ts';

const step = defineActivity<[string], string>('it.session.step');
const closeStep = defineActivity<[string], string>('it.session.close-step');
const release = defineSignal<[]>('it.session.release');

const twoStepSession = defineWorkflow('it.session.two-step', async (ctx, sessionId: string) => {
  const pinned = withActivityOptions(step, {
    scheduleToStartTimeout: 10,
    workerSession: {
      id: sessionId,
      requirements: ['gpu:l4'],
      leaseSeconds: 10,
      ttlSeconds: 120,
    },
  });
  const first = await ctx.activity(pinned, 'one');
  const second = await ctx.activity(pinned, 'two');
  await ctx.waitForSignal(release);
  return { first, second };
}, { signals: [release] });

const takeoverWorkflow = defineWorkflow(
  'it.session.takeover',
  async (ctx, sessionId: string, noReacquire: boolean) => {
    const pinned = withActivityOptions(step, {
      scheduleToStartTimeout: 4,
      workerSession: {
        id: sessionId,
        leaseSeconds: 2,
        ttlSeconds: 120,
        noReacquire,
      },
    });
    const first = await ctx.activity(pinned, 'before');
    await ctx.waitForSignal(release);
    try {
      const second = await ctx.activity(pinned, 'after');
      return { first, second, timedOut: false };
    } catch (error) {
      if (error instanceof ActivityFailure) {
        return { first, second: null, timedOut: true, failureType: error.failureType };
      }
      throw error;
    }
  },
  { signals: [release] },
);

const closeThenCallWorkflow = defineWorkflow('it.session.close-then-call', async (ctx, sessionId: string) => {
  const closer = withActivityOptions(closeStep, {
    scheduleToStartTimeout: 10,
    workerSession: {
      id: sessionId,
      leaseSeconds: 30,
      ttlSeconds: 120,
    },
  });
  const follower = withActivityOptions(step, {
    scheduleToStartTimeout: 2,
    workerSession: {
      id: sessionId,
      leaseSeconds: 30,
      ttlSeconds: 120,
    },
  });
  const first = await ctx.activity(closer, 'close-now');
  try {
    await ctx.activity(follower, 'after-close');
    return { first, blocked: false };
  } catch (error) {
    if (error instanceof ActivityFailure) {
      return { first, blocked: true, failureType: error.failureType };
    }
    throw error;
  }
});

async function withWorker(
  options: Omit<WorkerOptions, 'endpoint' | 'token'>,
  body: (worker: Worker) => Promise<void>,
): Promise<void> {
  const worker = new Worker({
    endpoint: serverUrl as string,
    token: serverToken,
    ...options,
  });
  const controller = new AbortController();
  let runError: unknown;
  const done = worker.run({ signal: controller.signal }).catch((error: unknown) => {
    runError = error;
  });
  try {
    await eventually(() => {
      if (runError !== undefined) {
        return Promise.reject(runError);
      }
      return Promise.resolve(worker.registration ?? undefined);
    });
    await body(worker);
  } finally {
    controller.abort();
    await done;
  }
  if (runError !== undefined) {
    throw runError;
  }
}

function requestUrl(input: Parameters<typeof fetch>[0]): string {
  if (typeof input === 'string') {
    return input;
  }
  return input instanceof URL ? input.toString() : input.url;
}

/** A fetch wrapper that drops DELETE /api/worker/sessions/* and deregister to simulate a crashed holder. */
function crashyFetch(): typeof fetch {
  return (input, init) => {
    const url = requestUrl(input);
    const method = (init?.method ?? 'GET').toUpperCase();
    if ((method === 'DELETE' && url.includes('/api/worker/sessions/')) || url.includes('/deregister')) {
      return Promise.reject(new Error('simulated worker crash'));
    }
    return fetch(input, init);
  };
}

describe('worker sessions against a real Native Server', { skip }, () => {
  test('a worker for the workflow and another for the activity need no option', async () => {
    const queue = unique('ts-it-sess-default');
    const remote = defineWorkflow('it.session.remote', async (ctx, sessionId: string) =>
      await ctx.activity(withActivityOptions(step, { taskQueue: `${queue}-activities`, startToCloseTimeout: 30, workerSession: { id: sessionId } }), 'one'));
    await withWorker({ taskQueue: queue, workflows: [remote] }, async () => {
      await withWorker({ taskQueue: `${queue}-activities`, activities: [implementActivity(step, (ctx, label) => `${ctx.info.workerSessionId}:${label}`)] }, async () => {
        const handle = await client().start(remote, { workflowId: unique('wf-sess-default'), taskQueue: queue, args: ['sess'] });
        assert.equal(await handle.result({ signal: AbortSignal.timeout(15_000) }), 'sess:one');
      });
    });
  });

  test('two activities in one session run on the session holder while a non-session worker is never offered them', async () => {
    const taskQueue = unique('ts-it-sess-affinity');
    const sessionId = unique('sess-aff');
    const workflowId = unique('wf-sess-aff');
    const c = client();
    const nonSessionCalls: string[] = [];
    const holderCalls: string[] = [];

    const nonSessionActivity = implementActivity(step, (_ctx, label) => {
      nonSessionCalls.push(label);
      return `wrong:${label}`;
    });
    const holderActivity = implementActivity(step, (ctx, label) => {
      holderCalls.push(`${ctx.info.workerSessionId}:${label}`);
      return `holder:${label}`;
    });

    // A worker without the label runs first on the same queue.
    await withWorker(
      { taskQueue, workerId: `${taskQueue}-plain`, activities: [nonSessionActivity] },
      async () => {
        // The worker with the label gpu:l4.
        await withWorker(
          {
            taskQueue,
            workerId: `${taskQueue}-holder`,
            workflows: [twoStepSession],
            activities: [holderActivity],
            workerSessions: { capabilities: ['gpu:l4'], maxConcurrentSessions: 5 },
          },
          async () => {
            await c.start(twoStepSession, {
              workflowId,
              taskQueue,
              args: [sessionId],
            });
            await eventually(async () => (holderCalls.length === 2 ? true : undefined));
            assert.deepEqual(nonSessionCalls, [], 'a worker without the label must never be offered these activities');
            assert.deepEqual(holderCalls, [`${sessionId}:one`, `${sessionId}:two`]);

            // Diagnostics via client.workerSession() and client.workerSessions(), while the workflow that uses the session still runs.
            const described = await c.workerSession(sessionId);
            assert.equal(described.sessionId, sessionId);
            assert.equal(described.status, 'active');
            assert.equal(described.leaseOwner, `${taskQueue}-holder`);
            assert.deepEqual(described.requirements, ['gpu:l4']);

            const listed = await c.workerSessions();
            assert.ok(listed.sessions.some((s) => s.sessionId === sessionId));
            assert.ok(listed.metrics.total >= 1);
          },
        );
        // The holder has stopped, so the next worker can take the session over.
        const afterShutdown = await c.workerSession(sessionId);
        assert.equal(afterShutdown.status, 'orphaned');

        await withWorker({ taskQueue, workerId: `${taskQueue}-next`, workflows: [twoStepSession] }, async () => {
          await c.handle(workflowId).signal(release);
          assert.deepEqual(await c.handle(workflowId).result({ signal: AbortSignal.timeout(15_000) }), { first: 'holder:one', second: 'holder:two' });
        });
      },
    );
  });

  test('another worker takes over after lease expiry, and noReacquire refuses that takeover', async () => {
    const taskQueue = unique('ts-it-sess-takeover');
    const c = client();

    // Case 1: allow takeover (noReacquire: false).
    const sessionAllow = unique('sess-reacq-ok');
    let wfAllowId = unique('wf-reacq-ok');
    await withWorker(
      {
        taskQueue,
        workerId: `${taskQueue}-w1`,
        workflows: [takeoverWorkflow],
        activities: [implementActivity(step, (_ctx, label) => `w1:${label}`)],
        fetch: crashyFetch(),
      },
      async () => {
        const handle = await c.start(takeoverWorkflow, {
          workflowId: wfAllowId,
          taskQueue,
          args: [sessionAllow, false],
        });
        await eventually(async () => {
          const events = await handle.history();
          return events.some((e) => e.event_type === 'SignalWaitOpened') ? true : undefined;
        });
      },
    );

    // Wait for the 2s session lease to expire on the server.
    await new Promise((resolve) => setTimeout(resolve, 2_500));

    await withWorker(
      {
        taskQueue,
        workerId: `${taskQueue}-w2`,
        workflows: [takeoverWorkflow],
        activities: [implementActivity(step, (_ctx, label) => `w2:${label}`)],
      },
      async () => {
        const handle = c.handle<{ first: string; second: string | null; timedOut: boolean }>(wfAllowId);
        await handle.signal(release);
        const result = await handle.result({ signal: AbortSignal.timeout(15_000) });
        assert.deepEqual(result, { first: 'w1:before', second: 'w2:after', timedOut: false });
      },
    );

    // Case 2: refuse takeover (noReacquire: true).
    const sessionRefuse = unique('sess-reacq-no');
    const wfRefuseId = unique('wf-reacq-no');
    await withWorker(
      {
        taskQueue,
        workerId: `${taskQueue}-w3`,
        workflows: [takeoverWorkflow],
        activities: [implementActivity(step, (_ctx, label) => `w3:${label}`)],
        fetch: crashyFetch(),
      },
      async () => {
        const handle = await c.start(takeoverWorkflow, {
          workflowId: wfRefuseId,
          taskQueue,
          args: [sessionRefuse, true],
        });
        await eventually(async () => {
          const events = await handle.history();
          return events.some((e) => e.event_type === 'SignalWaitOpened') ? true : undefined;
        });
      },
    );

    await new Promise((resolve) => setTimeout(resolve, 2_500));

    await withWorker(
      {
        taskQueue,
        workerId: `${taskQueue}-w4`,
        workflows: [takeoverWorkflow],
        activities: [implementActivity(step, (_ctx, label) => `w4:${label}`)],
      },
      async () => {
        const handle = c.handle<{ first: string; second: string | null; timedOut: boolean }>(wfRefuseId);
        await handle.signal(release);
        const result = await handle.result({ signal: AbortSignal.timeout(15_000) });
        assert.equal(result.first, 'w3:before');
        assert.equal(result.timedOut, true);
        assert.equal(result.second, null);
      },
    );
  });

  test('a stopping worker keeps the session of an activity that outlives the lease', async () => {
    const taskQueue = unique('ts-it-sess-drain');
    const sessionId = unique('sess-drain');
    const c = client();
    const short = defineWorkflow('it.session.drain', async (ctx, id: string) =>
      ctx.activity(withActivityOptions(step, { startToCloseTimeout: 60, workerSession: { id, leaseSeconds: 10, ttlSeconds: 120 } }), 'slow'),
    );
    let begun: () => void = () => undefined;
    const started = new Promise<void>((resolve) => {
      begun = resolve;
    });
    let statusAtEnd: string | undefined;
    const slow = implementActivity(step, async (_ctx, label) => {
      const leased = Date.parse((await c.workerSession(sessionId)).leaseExpiresAt ?? '');
      begun();
      await new Promise((resolve) => setTimeout(resolve, leased - Date.now() + 1_000));
      const session = await c.workerSession(sessionId);
      statusAtEnd = `${session.status}:${Date.parse(session.leaseExpiresAt ?? '') > leased ? 'renewed' : 'not renewed'}`;
      return `done:${label}`;
    });
    await withWorker({ taskQueue, workflows: [short], activities: [slow], activityShutdownGraceMs: 30_000 }, async () => {
      await c.start(short, { workflowId: unique('wf-sess-drain'), taskQueue, args: [sessionId] });
      await started;
      // Leaving stops the worker, which waits for the running activity.
    });
    assert.equal(statusAtEnd, 'active:renewed');
    assert.equal((await c.workerSession(sessionId)).status, 'orphaned');
  });

  test('a closed session leaves later activities to their schedule-to-start timeout', async () => {
    const taskQueue = unique('ts-it-sess-closed');
    const sessionId = unique('sess-closed');
    const c = client();

    await withWorker(
      {
        taskQueue,
        workerId: `${taskQueue}-w1`,
        workflows: [closeThenCallWorkflow],
        activities: [
          implementActivity(closeStep, (ctx, label) => {
            ctx.closeWorkerSession('done_with_session');
            return `closed:${label}`;
          }),
          implementActivity(step, (_ctx, label) => `unexpected:${label}`),
        ],
      },
      async () => {
        const handle = await c.start(closeThenCallWorkflow, {
          workflowId: unique('wf-sess-closed'),
          taskQueue,
          args: [sessionId],
        });
        const result = await handle.result({ signal: AbortSignal.timeout(15_000) });
        assert.equal(result.first, 'closed:close-now');
        assert.equal(result.blocked, true);

        const described = await c.workerSession(sessionId);
        assert.equal(described.status, 'closed');
      },
    );
  });
});
