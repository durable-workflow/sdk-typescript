// The Server only reserves an activity for the worker that polls, and the
// worker confirms it before it runs it (sdk-typescript#236). A worker that
// stood still when its poll was answered loses no attempt that way.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, encodeArguments, implementActivity, Worker, type WorkerOptions } from '../../src/index.ts';
import { activityTask, FakeServer } from './fake-server.ts';

const charge = defineActivity<[], string>('test.charge');
const RESERVES = { activity_delivery_release_v1: { supported: true, version: 1, receipt_retention_seconds: 600 } };
const inMs = (ms: number): string => new Date(Date.now() + ms).toISOString();

type Answer = { status: number; body: unknown } | undefined;
const refused = (reason: string, status = 409): Answer => ({ status, body: { reason, message: reason } });

function reserving(capabilities: Record<string, unknown> = RESERVES): FakeServer {
  const server = new FakeServer();
  server.capabilities = capabilities;
  server.handlers.set('/cluster/info', () => ({ status: 200, body: { worker_protocol: { server_capabilities: capabilities } } }));
  return server;
}

const reserved = (extra: Record<string, unknown> = {}): Record<string, unknown> => ({
  ...activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }),
  admission_required: true,
  lease_expires_at: inMs(60_000),
  ...extra,
});

const granted = (body: Record<string, unknown>, extra: Record<string, unknown> = {}): Answer => ({
  status: 200,
  body: { outcome: 'admitted', activity_attempt_id: body['activity_attempt_id'], lease_owner: body['lease_owner'], attempt_number: 1, lease_expires_at: inMs(60_000), deadlines: {}, ...extra },
});

/** Runs a worker for `body`, and counts how often its activity started. */
async function during(server: FakeServer, body: (stop: () => void) => Promise<void>, options: Partial<WorkerOptions> = {}): Promise<{ starts: number; errors: string[] }> {
  let starts = 0;
  const errors: string[] = [];
  const subject = new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'q',
    workerId: 'worker-1',
    fetch: server.fetch,
    activities: [
      implementActivity(charge, async () => {
        starts++;
        return 'charged';
      }),
    ],
    logger: { error: (message) => void errors.push(message) },
    ...options,
  });
  const controller = new AbortController();
  const done = subject.run({ signal: controller.signal });
  try {
    await body(() => controller.abort());
  } finally {
    controller.abort();
    await done;
  }
  return { starts, errors };
}

const offers = (server: FakeServer): boolean => (server.calls('/worker/register')[0]?.body['capabilities'] as string[]).includes('activity_delivery_release_v1');
const settle = (ms = 100): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

describe('An activity that the Server only reserved', () => {
  test('is confirmed before it runs', async () => {
    const server = reserving();
    server.activityTasks.push(reserved());
    server.handlers.set('/admit', (body) => granted(body));
    const { starts } = await during(server, async () => void (await server.until('/complete')));
    assert.ok(offers(server));
    assert.equal(starts, 1);
    const [admit] = server.calls('/admit');
    assert.deepEqual(admit?.body, { activity_attempt_id: 'aa-x', lease_owner: 'worker-1', registration_token: server.token });
    const order = server.received.map(({ path }) => path).filter((path) => /admit$|complete$/.test(path));
    assert.deepEqual(order, ['/worker/activity-tasks/at-x/admit', '/worker/activity-tasks/at-x/complete']);
  });

  for (const reason of ['stale_activity_delivery', 'activity_delivery_cancelled', 'stale_worker_registration', 'activity_deadline_expired']) {
    test(`doesn't run after ${reason}, and the worker goes on`, async () => {
      const server = reserving();
      server.activityTasks.push(reserved());
      server.handlers.set('/admit', () => refused(reason));
      const { starts, errors } = await during(server, async () => {
        await server.until('/admit');
        const polls = server.calls('/activity-tasks/poll').length;
        await server.until('/activity-tasks/poll', polls + 2);
      });
      assert.deepEqual([starts, server.calls('/admit').length, server.calls('/complete').length, server.calls('/fail').length], [0, 1, 0, 0]);
      assert.deepEqual(errors, []);
    });
  }

  test('is confirmed with the same request again when the answer got lost', async () => {
    const server = reserving();
    server.activityTasks.push(reserved());
    let asked = 0;
    server.handlers.set('/admit', (body) => {
      asked++;
      if (asked === 1) {
        throw new TypeError('fetch failed');
      }
      return asked === 2 ? refused('unavailable', 503) : granted(body);
    });
    const { starts } = await during(server, async () => void (await server.until('/complete', 1, 9000)));
    assert.equal(starts, 1);
    const requests = server.calls('/admit').map(({ body }) => JSON.stringify(body));
    assert.equal(requests.length, 3);
    assert.equal(new Set(requests).size, 1);
  });

  test("doesn't run when the worker stood still until the confirmed lease had ended", async () => {
    const server = reserving();
    server.activityTasks.push(reserved());
    server.handlers.set('/admit', (body) => granted(body, { lease_expires_at: inMs(300) }));
    const fetch: typeof server.fetch = async (url, init) => {
      const answer = await server.fetch(url, init);
      if (url.endsWith('/admit')) {
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 500);
      }
      return answer;
    };
    const { starts } = await during(server, async () => {
      await server.until('/admit');
      await settle();
    }, { fetch });
    assert.equal(starts, 0);
  });

  test("isn't asked for again once the reservation has ended", async (t) => {
    // The pauses are random: 125, 250 and 500 ms now, so the third request would come after the end.
    t.mock.method(Math, 'random', () => 0.5);
    const server = reserving();
    server.activityTasks.push(reserved({ lease_expires_at: inMs(300) }));
    server.handlers.set('/admit', () => refused('unavailable', 503));
    const { starts } = await during(server, () => settle(1500));
    assert.equal(starts, 0);
    assert.ok([1, 2].includes(server.calls('/admit').length), `${server.calls('/admit').length}`);
  });

  test("doesn't run when the answer confirms something else", async () => {
    const server = reserving();
    server.activityTasks.push(reserved());
    server.handlers.set('/admit', (body) => granted(body, { activity_attempt_id: 'another' }));
    const { starts, errors } = await during(server, async () => {
      await server.until('/admit');
      await settle();
    });
    assert.equal(starts, 0);
    assert.deepEqual(errors, ['the Server did not confirm the start of an activity, so this worker does not run it']);
  });

  test('goes back at once when the worker is stopping', async () => {
    const server = reserving();
    let stop = (): void => undefined;
    // The worker stops in the moment in which its poll is answered.
    const fetch = async (url: string, init: RequestInit): Promise<Response> => {
      const response = await server.fetch(url, init);
      if (url.endsWith('/activity-tasks/poll') && ((await response.clone().json()) as { task: unknown }).task !== null) {
        stop();
      }
      return response;
    };
    server.activityTasks.push(reserved());
    const { starts } = await during(
      server,
      async (abort) => {
        stop = abort;
        await settle(300);
      },
      { fetch },
    );
    assert.equal(starts, 0);
    assert.deepEqual([server.calls('/admit').length, server.calls('/release').length], [0, 1]);
    assert.deepEqual(server.calls('/release')[0]?.body, { activity_attempt_id: 'aa-x', lease_owner: 'worker-1', registration_token: server.token });
  });
});

describe('A Server that reserves no activities', () => {
  for (const [name, capabilities] of Object.entries({
    'without the contract': {},
    'with another version of it': { ...RESERVES, activity_delivery_release_v1: { supported: true, version: 2 } },
  })) {
    test(`${name}: the worker doesn't ask for reservations, and runs what it gets`, async () => {
      const server = reserving(capabilities);
      server.activityTasks.push(activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }));
      const { starts } = await during(server, async () => void (await server.until('/complete')));
      assert.equal(offers(server), false);
      assert.deepEqual([starts, server.calls('/admit').length], [1, 0]);
    });
  }

  test('a worker without activities asks for none', async () => {
    const server = reserving();
    await during(server, () => settle(), { activities: [], workflows: [defineWorkflow('test.empty', async () => 'done')] });
    assert.equal(offers(server), false);
  });
});
