import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { describe, test } from 'node:test';

import {
  type ActivityContext,
  type ActivityImplementation,
  ActivityStopped,
  ApplicationFailure,
  decodeArguments,
  defineActivity,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  encodeArguments,
  fromEnvelope,
  implementActivity,
  SDK_VERSION,
  toEnvelope,
  Worker,
  WorkerIdInUseError,
  type WorkerOptions,
} from '../../src/index.ts';
import { ServerError } from '../../src/transport/http.ts';
import { MINIMUM_SERVER_VERSION } from '../../src/transport/version.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

const greet = defineActivity<[string], string>('test.greet');

const greeter = defineWorkflow('test.workflow', async (ctx, name: string) => {
  const greeting = await ctx.activity(greet, name);
  return { greeting };
});

function worker(server: FakeServer, options: Partial<WorkerOptions> = {}): Worker {
  return new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'q',
    workerId: 'worker-1',
    fetch: server.fetch,
    workflows: [greeter],
    activities: [implementActivity(greet, async (_ctx, name) => `hello ${name}`)],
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

describe('Worker registration and lifecycle', () => {
  test('an event this SDK does not know is logged once per type, and the run goes on', async () => {
    const server = new FakeServer();
    for (const run of ['one', 'two']) {
      server.workflowTasks.push(
        workflowTask({
          run,
          type: 'test.workflow',
          arguments: encodeArguments(['ada']),
          events: [
            ['WorkflowStarted', {}],
            ['SomethingNew', { note: 'from outside' }],
          ],
        }),
      );
    }
    const warnings: Array<[string, unknown]> = [];
    await running(worker(server, { logger: { warn: (message, fields) => void warnings.push([message, fields]) } }), async (stop) => {
      const until = Date.now() + 10_000;
      while (server.received.filter((request) => request.path.endsWith('/complete')).length < 2) {
        assert.ok(Date.now() < until, JSON.stringify(warnings));
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      await stop();
    });
    assert.deepEqual(warnings, [
      ['replay passed over a history event that this SDK does not know; it names no step of the workflow', { eventType: 'SomethingNew', sdkVersion: SDK_VERSION }],
    ]);
  });

  test('a poll the Server refuses for good stops every loop after running tasks finish', async () => {
    const server = new FakeServer();
    let finish: () => void = () => undefined;
    const finished = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let refuse = false;
    server.handlers.set('/worker/workflow-tasks/poll', () => (refuse ? { status: 401, body: { reason: 'unauthenticated', message: 'no' } } : undefined));
    server.activityTasks.push({ ...activityTask({ id: 'last', type: 'test.greet', arguments: encodeArguments(['ada']) }) });
    const subject = worker(server, {
      refusedTokenTimeout: 0,
      activities: [
        implementActivity(greet, async (_ctx, _name: string) => {
          refuse = true;
          await finished;
          return 'hello';
        }),
      ],
    });
    const outcome = subject.run().then(
      () => 'resolved',
      (error: unknown) => error,
    );
    const deadline = Date.now() + 3000;
    while (!refuse && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
    const polls = server.calls('/activity-tasks/poll').length;
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal(server.calls('/activity-tasks/poll').length, polls, 'no loop polls once one was refused for good');
    assert.equal(server.calls('/deregister').length, 0, 'the worker drains before it deregisters');
    finish();
    const error = await outcome;
    assert.ok(error instanceof Error && 'status' in error && error.status === 401);
    assert.equal(server.calls('/at-last/complete').length, 1);
    assert.equal(server.calls('/deregister').length, 1);
  });

  test('registers with the capability manifest, heartbeats with its token and deregisters on abort', async () => {
    const server = new FakeServer();
    await running(worker(server), async (stop) => {
      const [registration] = await server.until('/worker/register');
      assert.equal(registration?.body['runtime'], 'typescript');
      assert.equal(registration?.body['sdk_version'], `durable-workflow-typescript/${SDK_VERSION}`);
      assert.deepEqual(registration?.body['supported_workflow_types'], ['test.workflow']);
      assert.deepEqual(registration?.body['supported_activity_types'], ['test.greet']);
      assert.deepEqual((registration?.body['capability_manifest'] as Record<string, unknown>)['parallel_group_policies'], {
        supported: true,
        version: 1,
        policies: ['propagate', 'cancel_remaining', 'settle'],
      });
      const [heartbeat] = await server.until('/worker/heartbeat', 1, 3000);
      assert.equal(heartbeat?.body['registration_token'], server.token);
      const polls = server.calls('/poll');
      assert.ok(polls.every((poll) => poll.body['registration_token'] === server.token && poll.body['task_queue'] === 'q'));
      await stop();
      const [deregister] = server.calls('/worker/registrations/worker-1/deregister');
      assert.equal(deregister?.body['registration_token'], server.token);
    });
  });

  test('registers the revision of each workflow defined with one as its definition fingerprint', async () => {
    const revised = defineWorkflow('test.revised', async () => 'ok', { revision: 'orders-2026.12' });
    const server = new FakeServer();
    await running(worker(server, { workflows: [greeter, revised] }), async () => {
      const [registration] = await server.until('/worker/register');
      assert.deepEqual(registration?.body['workflow_definition_fingerprints'], { 'test.revised': 'revision:v1:orders-2026.12' });
      assert.ok((registration?.body['capabilities'] as string[]).includes('workflow_entry_arguments_validation'));
    });
  });

  test('registers no fingerprints, and no entry validation, when no workflow has a revision', async () => {
    const server = new FakeServer();
    await running(worker(server), async () => {
      const [registration] = await server.until('/worker/register');
      assert.equal('workflow_definition_fingerprints' in (registration?.body ?? {}), false);
      assert.ok(!(registration?.body['capabilities'] as string[]).includes('workflow_entry_arguments_validation'));
    });
  });

  test('names its process in the registration and in every heartbeat', async () => {
    const server = new FakeServer();
    await running(worker(server), async () => {
      const [registration] = await server.until('/worker/register');
      const [first, second] = await server.until('/worker/heartbeat', 2, 5000);
      const identity = registration?.body['process_metrics'] as Record<string, unknown>;
      assert.equal(identity['process_id'], process.pid);
      const startedAt = identity['process_started_at'] as string;
      assert.equal(new Date(startedAt).toISOString(), startedAt);
      assert.ok(Math.abs(Date.parse(startedAt) - performance.timeOrigin) < 1);
      assert.deepEqual(first?.body['process_metrics'], identity);
      assert.deepEqual(second?.body['process_metrics'], identity);
    });
  });

  /** Answers `count` activity polls as stale. */
  function stalePolls(server: FakeServer, count: number): void {
    let left = count;
    server.handlers.set('/worker/activity-tasks/poll', () =>
      left-- > 0 ? { status: 200, body: { task: null, poll_status: 'stale_worker_registration' } } : undefined,
    );
  }

  test('keeps its registration when the Server accepts a heartbeat after a stale poll', async () => {
    const server = new FakeServer();
    stalePolls(server, 1);
    await running(worker(server, { workflows: [] }), async () => {
      await server.until('/worker/activity-tasks/poll', 3);
      const [heartbeat] = server.calls('/worker/heartbeat');
      assert.equal(heartbeat?.body['registration_token'], server.token);
    });
    assert.equal(server.calls('/worker/register').length, 1);
  });

  for (const [status, reason] of [
    [409, 'worker_registration_superseded'],
    [404, 'worker_not_registered'],
  ] as const) {
    test(`registers again when the heartbeat after a stale poll is refused as ${reason}`, async () => {
      const server = new FakeServer();
      stalePolls(server, 1);
      let refused = false;
      server.handlers.set('/worker/heartbeat', () => {
        if (refused) {
          return undefined;
        }
        refused = true;
        return { status, body: { reason } };
      });
      await running(worker(server, { workflows: [] }), async () => {
        await server.until('/worker/register', 2);
        await server.until('/worker/activity-tasks/poll', 3);
      });
      assert.equal(server.calls('/worker/register').length, 2);
    });
  }

  test('keeps its registration while the heartbeat after a stale poll cannot reach the Server', async () => {
    const server = new FakeServer();
    stalePolls(server, 2);
    let failures = 0;
    server.handlers.set('/worker/heartbeat', () => (failures++ === 0 ? { status: 503, body: { reason: 'unavailable' } } : undefined));
    await running(worker(server, { workflows: [] }), async () => {
      await server.until('/worker/activity-tasks/poll', 4);
    });
    assert.ok(failures >= 2);
    assert.equal(server.calls('/worker/register').length, 1);
  });

  test('registers again when polls stay stale although every heartbeat is accepted', async () => {
    const server = new FakeServer();
    stalePolls(server, 11);
    await running(worker(server, { workflows: [] }), async () => {
      await server.until('/worker/register', 2);
      await server.until('/worker/activity-tasks/poll', 13);
    });
    assert.equal(server.calls('/worker/register').length, 2);
  });

  /** A Server that loses every registration before the `last` one at once; `accepts` says which of their heartbeats it takes anyway. */
  function losingRegistrations(accepts: (registration: number) => boolean, last = Infinity): { server: FakeServer; registeredAt: number[] } {
    const server = new FakeServer();
    const registeredAt: number[] = [];
    server.handlers.set('/worker/register', () => {
      registeredAt.push(Date.now());
      server.token = String(registeredAt.length).repeat(32);
      return undefined;
    });
    server.handlers.set('/worker/heartbeat', () =>
      registeredAt.length >= last || accepts(registeredAt.length) ? undefined : { status: 409, body: { reason: 'worker_registration_superseded' } },
    );
    server.handlers.set('/worker/activity-tasks/poll', () =>
      registeredAt.length >= last ? undefined : { status: 200, body: { task: null, poll_status: 'stale_worker_registration' } },
    );
    return { server, registeredAt };
  }

  for (const lasting of [true, false]) {
    test(`replaces a lost registration at once, then after growing waits, ${lasting ? 'and starts over once a heartbeat was accepted a full interval later' : 'also when a heartbeat was accepted sooner'}`, async (t) => {
      const now = performance.now.bind(performance);
      let ahead = 0;
      t.mock.method(performance, 'now', () => now() + ahead);
      let accepted = false;
      const { server, registeredAt } = losingRegistrations((registration) => {
        if (registration !== 3 || accepted) {
          return false;
        }
        accepted = true;
        ahead = lasting ? 10_000 : 0;
        return true;
      }, 4);
      const warnings: Array<{ message: string; fields: Record<string, unknown> }> = [];
      const logger = { warn: (message: string, fields: Record<string, unknown> = {}) => void warnings.push({ message, fields }) };
      await running(worker(server, { workflows: [], logger }), async () => {
        await server.until('/worker/register', 4, 6000);
        await new Promise((resolve) => setTimeout(resolve, 50));
      });
      const lost = warnings.filter(({ message }) => message.includes('registration was lost'));
      assert.deepEqual(
        lost.map(({ fields }) => fields['attempt']),
        lasting ? [1, 2, 1] : [1, 2, 3],
      );
      const [first, second, third] = lost.map(({ fields }) => fields['delayMs'] as number) as [number, number, number];
      assert.equal(first, 0);
      assert.ok(second >= 800 && second <= 1000, `second ${second}`);
      assert.ok(lasting ? third === 0 : third >= 1600 && third <= 2000, `third ${third}`);
      assert.ok((registeredAt[2] as number) - (registeredAt[1] as number) >= second - 5);

      const [replaced] = warnings.filter(({ message }) => message === 'worker replaced its lost registration');
      const label = (token: string): string => createHash('sha256').update(token).digest('hex').slice(0, 12);
      assert.equal(replaced?.fields['previousRegistration'], label('1'.repeat(32)));
      assert.equal(replaced?.fields['registration'], label('2'.repeat(32)));
      assert.doesNotMatch(JSON.stringify(warnings), /1{32}|2{32}|3{32}|4{32}/, 'no log names a token');
    });
  }

  test('a worker told to stop while it waits to register again does not register', async () => {
    const { server } = losingRegistrations(() => false);
    await running(worker(server, { workflows: [] }), async (stop) => {
      await server.until('/worker/register', 2);
      await new Promise((resolve) => setTimeout(resolve, 100));
      const before = Date.now();
      await stop();
      assert.ok(Date.now() - before < 300);
    });
    assert.equal(server.calls('/worker/register').length, 2);
  });

  /** Refuses the current registration's heartbeats and answers its polls as stale, until the worker registers again. */
  function loseRegistration(server: FakeServer, status: number, body: Record<string, unknown>): void {
    const lost = server.token;
    const isLost = (request: Record<string, unknown>): boolean => request['registration_token'] === lost;
    server.token = 'b'.repeat(32);
    server.handlers.set('/worker/heartbeat', (request) => (isLost(request) ? { status, body } : undefined));
    server.handlers.set('/worker/activity-tasks/poll', (request) =>
      isLost(request) ? { status: 200, body: { task: null, poll_status: 'stale_worker_registration' } } : undefined,
    );
  }

  /** An activity that calls `begin`, then runs until `finish()`. */
  function heldActivity(begin: () => void): { activity: ActivityImplementation<[string], string>; finish: () => void; context: () => ActivityContext } {
    let finish = (): void => undefined;
    let context: ActivityContext | undefined;
    const done = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const activity = implementActivity(greet, async (ctx, name: string) => {
      if (name !== 'held') {
        return 'hello';
      }
      context = ctx;
      begin();
      await done;
      return ctx.signal.aborted ? 'aborted' : 'finished';
    });
    return { activity, finish, context: () => context as ActivityContext };
  }

  const held = (): Record<string, unknown> => activityTask({ id: 'held', type: 'test.greet', arguments: encodeArguments(['held']) });
  const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 150));

  for (const [status, body] of [
    [409, { reason: 'worker_registration_superseded' }],
    [404, { reason: 'worker_not_registered' }],
    [404, { message: 'no such page' }],
  ] as const) {
    test(`a running activity finishes under the old registration before the worker registers again (${status} ${JSON.stringify(body)})`, async () => {
      const server = new FakeServer();
      const old = server.token;
      const { activity, finish, context } = heldActivity(() => {
        loseRegistration(server, status, body);
      });
      server.activityTasks.push(held());
      await running(worker(server, { activities: [activity] }), async () => {
        await server.until('/worker/heartbeat', 1, 5000);
        await settle();
        const polls = server.calls('/poll').length;
        server.activityTasks.push(activityTask({ id: 'new', type: 'test.greet', arguments: encodeArguments(['ada']) }));
        server.wake();
        await context().heartbeat({ message: 'still here' });
        await settle();
        assert.equal(server.calls('/worker/register').length, 1, 'it does not register while the activity runs');
        assert.equal(server.calls('/poll').length, polls, 'it takes no new work');
        finish();
        await server.until('/at-new/complete', 1, 5000);
      });
      const [heartbeat] = server.calls('/at-held/heartbeat');
      const [complete] = server.calls('/at-held/complete');
      assert.equal(heartbeat?.body['registration_token'], old);
      assert.equal(complete?.body['registration_token'], old);
      assert.equal(fromEnvelope(complete?.body['result']), 'finished');
      const paths = server.received.map(({ path }) => path);
      assert.ok(paths.lastIndexOf('/worker/register') > paths.findIndex((path) => path.endsWith('/at-held/complete')));
      assert.equal(server.calls('/worker/register').length, 2);
      assert.equal(server.calls('/at-new/complete')[0]?.body['registration_token'], 'b'.repeat(32));
    });
  }

  for (const stopping of [false, true]) {
    test(`says so when the Server refuses the result of an activity whose registration was replaced${stopping ? ', also while it shuts down' : ''}`, async () => {
      const server = new FakeServer();
      const { activity, finish } = heldActivity(() => {
        loseRegistration(server, 409, { reason: 'worker_registration_superseded' });
      });
      server.handlers.set('/at-held/complete', () => ({ status: 409, body: { reason: 'stale_attempt' } }));
      server.activityTasks.push(held());
      const warnings: Array<{ message: string; fields: Record<string, unknown> }> = [];
      const logger = { warn: (message: string, fields: Record<string, unknown> = {}) => void warnings.push({ message, fields }) };
      await running(worker(server, { workflows: [], activities: [activity], logger }), async (stop) => {
        await server.until('/worker/heartbeat', 1, 5000);
        await settle();
        const stopped = stopping ? stop() : undefined;
        finish();
        await (stopped ?? server.until('/worker/register', 2, 5000));
      });
      const refused = warnings.find(({ message }) => message.startsWith('activity complete was refused'));
      assert.match(refused?.message ?? '', /registration was replaced.*outcome is lost.*may run the activity again/);
      assert.deepEqual(refused?.fields, { taskId: 'at-held', activityType: 'test.greet', reason: 'stale_attempt' });
    });
  }

  test('does not wait for an activity whose lease the Server already took away', async () => {
    const server = new FakeServer();
    const { activity, finish, context } = heldActivity(() => {
      loseRegistration(server, 409, { reason: 'worker_registration_superseded' });
    });
    server.handlers.set('/at-held/heartbeat', () => ({ status: 409, body: { reason: 'lease_credential_mismatch' } }));
    server.activityTasks.push(held());
    await running(worker(server, { workflows: [], activities: [activity] }), async () => {
      await server.until('/worker/heartbeat', 1, 5000);
      await settle();
      assert.equal(server.calls('/worker/register').length, 1);
      await context().heartbeat();
      await server.until('/worker/register', 2, 5000);
      finish();
    });
    const reason: unknown = context().signal.reason;
    assert.ok(reason instanceof ActivityStopped && reason.reason === 'lease_lost');
  });

  test('stops when another process registers its worker id, and reports the activities that finish', async () => {
    const server = new FakeServer();
    const old = server.token;
    const { activity, finish, context } = heldActivity(() => {
      loseRegistration(server, 409, { reason: 'lease_credential_mismatch' });
    });
    server.activityTasks.push(held());
    const errors: string[] = [];
    const message = 'another process has registered the worker ID "orders-1", so this worker stops: give each worker process a workerId of its own';
    const subject = worker(server, { activities: [activity], workerId: 'orders-1', logger: { error: (text: string) => void errors.push(text) } });
    const ended = assert.rejects(subject.run(), (error: unknown) => error instanceof WorkerIdInUseError && error.workerId === 'orders-1' && error.message === message);
    await server.until('/worker/heartbeat', 1, 5000);
    await settle();
    const polls = server.calls('/poll').length;
    server.activityTasks.push(activityTask({ id: 'new', type: 'test.greet', arguments: encodeArguments(['ada']) }));
    server.wake();
    await settle();
    assert.equal(server.calls('/poll').length, polls, 'it takes no new work');
    assert.equal(context().signal.aborted, false);
    finish();
    await ended;
    assert.deepEqual(errors, [message]);
    const [complete] = server.calls('/at-held/complete');
    assert.equal(fromEnvelope(complete?.body['result']), 'finished');
    assert.equal(complete?.body['registration_token'], old);
    // The registration belongs to the other process.
    assert.deepEqual([server.calls('/worker/register').length, server.calls('/deregister').length], [1, 0]);
  });

  test('goes on when its own new registration has replaced the one that a heartbeat names', async () => {
    const server = new FakeServer();
    const old = server.token;
    const deadline = Date.now() + 3_000;
    let refused = 0;
    server.handlers.set('/worker/heartbeat', (body) => {
      if (server.token === old || body['registration_token'] === server.token) {
        return undefined;
      }
      refused++;
      return { status: 409, body: { reason: 'lease_credential_mismatch' } };
    });
    // The first poll finds the registration gone. The Server takes the new one,
    // and its answer needs longer than the next heartbeat of the old one.
    let lost = false;
    server.handlers.set('/activity-tasks/poll', () => {
      if (lost) {
        return undefined;
      }
      lost = true;
      return { status: 409, body: { reason: 'worker_not_registered' } };
    });
    const fetch = async (url: string, init: RequestInit): Promise<Response> => {
      const again = url.endsWith('/worker/register') && server.calls('/worker/register').length === 1;
      if (again) {
        server.token = 'b'.repeat(32);
      }
      const answer = await server.fetch(url, init);
      if (again) {
        while (refused === 0 && Date.now() < deadline) {
          await settle();
        }
      }
      return answer;
    };
    const { activity, finish } = heldActivity(() => undefined);
    finish();
    const errors: string[] = [];
    const subject = worker(server, { activities: [activity], workerId: 'orders-1', fetch, logger: { error: (text: string) => void errors.push(text) } });
    await running(subject, async () => {
      await server.until('/worker/register', 2, 5000);
      while (refused === 0 && Date.now() < deadline) {
        await settle();
      }
      await settle();
      assert.equal(refused, 1, 'the Server refused a heartbeat of the old registration');
      const polls = server.calls('/activity-tasks/poll').length;
      await server.until('/activity-tasks/poll', polls + 2, 2000);
    });
    assert.deepEqual(errors, []);
  });

  test('stops an activity at the end of the grace period after that', async () => {
    const server = new FakeServer();
    const { activity, finish, context } = heldActivity(() => {
      loseRegistration(server, 409, { reason: 'lease_credential_mismatch' });
    });
    server.activityTasks.push(held());
    const ended = assert.rejects(worker(server, { activities: [activity], workerId: 'orders-1', activityShutdownGraceMs: 200 }).run(), WorkerIdInUseError);
    await server.until('/worker/heartbeat', 1, 5000);
    while (!context().signal.aborted) {
      await settle();
    }
    finish();
    await ended;
    const reason: unknown = context().signal.reason;
    assert.ok(reason instanceof ActivityStopped && reason.reason === 'worker_shutdown');
  });

  test('registers again when its random id is refused so: only a late registration of its own can have replaced it', async () => {
    const server = new FakeServer();
    stalePolls(server, 1);
    let refused = false;
    server.handlers.set('/worker/heartbeat', () => {
      if (refused) {
        return undefined;
      }
      refused = true;
      return { status: 409, body: { reason: 'lease_credential_mismatch' } };
    });
    const subject = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', fetch: server.fetch, activities: [implementActivity(greet, async () => 'hello')] });
    await running(subject, async () => {
      await server.until('/worker/register', 2);
    });
    assert.equal(server.calls('/worker/register').length, 2);
  });

  test('a shutdown while an activity finishes under the old registration does not register again', async () => {
    const server = new FakeServer();
    const { activity, finish } = heldActivity(() => {
      loseRegistration(server, 409, { reason: 'worker_registration_superseded' });
    });
    server.activityTasks.push(held());
    await running(worker(server, { workflows: [], activities: [activity] }), async (stop) => {
      await server.until('/worker/heartbeat', 1, 5000);
      await settle();
      const stopped = stop();
      await settle();
      finish();
      await stopped;
    });
    assert.equal(server.calls('/at-held/complete').length, 1);
    assert.equal(server.calls('/worker/register').length, 1);
  });

  /** Puts an empty Server in place of this one: it knows neither the worker nor its activities. */
  function emptyDatabase(server: FakeServer, queryAnswer: { status: number; body: unknown }): void {
    const lost = server.token;
    const isLost = (request: Record<string, unknown>): boolean => request['registration_token'] === lost;
    server.token = 'c'.repeat(32);
    const unknown = { status: 409, body: { reason: 'worker_not_registered' } };
    for (const kind of ['workflow', 'activity']) {
      server.handlers.set(`/worker/${kind}-tasks/poll`, (request) => (isLost(request) ? unknown : undefined));
    }
    server.handlers.set('/worker/query-tasks/poll', (request) => (isLost(request) ? queryAnswer : undefined));
    server.handlers.set('/worker/heartbeat', (request) => (isLost(request) ? { ...unknown, status: 404 } : undefined));
    for (const route of ['status', 'complete']) {
      server.handlers.set(`/at-held/${route}`, () => ({ status: 404, body: { reason: 'task_not_found' } }));
    }
  }

  for (const [name, queryAnswer] of [
    ['as Servers up to 3.75.1 answer', { status: 200, body: { task: null, poll_status: 'stale_worker_registration' } }],
    ['when every poll names it', { status: 409, body: { reason: 'worker_not_registered' } }],
  ] as const) {
    test(`a worker that an empty Server does not know registers again at once, although an activity runs (${name})`, async () => {
      const server = new FakeServer();
      const { activity, finish, context } = heldActivity(() => {
        emptyDatabase(server, queryAnswer);
      });
      server.activityTasks.push(held());
      const lines: string[] = [];
      const log = (message: string): void => void lines.push(message);
      await running(worker(server, { activities: [activity], logger: { warn: log, error: log } }), async () => {
        await server.until('/at-held/status', 1, 5000);
        server.activityTasks.push(activityTask({ id: 'new', type: 'test.greet', arguments: encodeArguments(['ada']) }));
        server.wake();
        await server.until('/worker/register', 2, 5000);
        assert.equal(context().signal.aborted, true, 'nothing takes the outcome of the old activity');
        finish();
        await server.until('/at-new/complete', 1, 5000);
      });
      assert.equal(server.calls('/worker/register').length, 2);
      assert.equal(lines.filter((line) => line.includes('registration was lost')).length, 1);
      assert.equal(lines.filter((line) => line.includes('the Server has no record of')).length, 1);
      assert.equal(lines.filter((line) => line.includes('failed')).length, 0, lines.join('\n'));
    });
  }

  test('waits longer before each new registration while polls stay refused, also when heartbeats are accepted', async () => {
    const server = new FakeServer();
    for (const kind of ['workflow', 'query']) {
      server.handlers.set(`/worker/${kind}-tasks/poll`, () => ({ status: 409, body: { reason: 'worker_not_registered' } }));
    }
    const delays: unknown[] = [];
    const logger = { warn: (message: string, fields: Record<string, unknown> = {}) => void (message.includes('was lost') && delays.push(fields['attempt'])) };
    await running(worker(server, { activities: [], logger }), async () => {
      await server.until('/worker/register', 5, 20_000);
    });
    assert.deepEqual(delays.slice(0, 4), [1, 2, 3, 4]);
    assert.ok(server.calls('/worker/heartbeat').length > 0, 'a heartbeat was accepted meanwhile');
  });

  test('ends with the error when the Server refuses the new registration, but not for the answer of a proxy', async () => {
    for (const [body, ends] of [[{ reason: 'invalid_registration', message: 'no' }, true], [{ message: 'no such page' }, false]] as const) {
      const server = new FakeServer();
      const lost = server.token;
      server.handlers.set('/worker/workflow-tasks/poll', (request) => {
        if (request['registration_token'] !== lost) {
          return undefined;
        }
        server.handlers.set('/worker/register', () => ({ status: ends ? 422 : 404, body }));
        return { status: 409, body: { reason: 'worker_not_registered' } };
      });
      const stop = new AbortController();
      const run = worker(server, { logger: {} }).run({ signal: stop.signal }).then(() => 'stopped', (error: unknown) => String(error));
      await server.until('/worker/register', ends ? 2 : 3, 10_000);
      if (!ends) {
        stop.abort();
      }
      assert.match(await run, ends ? /invalid_registration/ : /^stopped$/);
    }
  });

  test("a 404 that is not the Server's leaves the registration alone; an unknown worker registers again", async () => {
    const server = new FakeServer();
    const answers: Array<{ status: number; body: unknown }> = [
      { status: 404, body: { message: 'no such host' } },
      { status: 404, body: { reason: 'worker_not_registered' } },
    ];
    let registrationsAfterProxy = 0;
    server.handlers.set('/worker/heartbeat', () => {
      if (answers.length === 1) {
        registrationsAfterProxy = server.calls('/worker/register').length;
      }
      return answers.shift();
    });
    await running(worker(server), async () => {
      await server.until('/worker/register', 2, 5000);
    });
    assert.equal(registrationsAfterProxy, 1);
    assert.equal(server.calls('/worker/register').length, 2);
  });

  test('rejects a worker with nothing to run, and duplicate names', () => {
    assert.throws(() => new Worker({ endpoint: 'http://server', taskQueue: 'q' }), /at least one workflow or activity/);
    assert.throws(
      () => new Worker({ endpoint: 'http://server', taskQueue: 'q', workflows: [greeter, greeter] }),
      /registered twice/,
    );
  });
});

describe('Workflow tasks', () => {
  test('replays the Native history and completes with Avro-encoded commands', async () => {
    const server = new FakeServer();
    server.workflowTasks.push(
      workflowTask({
        run: 'r1',
        type: 'test.workflow',
        arguments: encodeArguments(['ada']),
        events: [
          ['StartAccepted', { outcome: 'started_new' }],
          ['WorkflowStarted', {}],
        ],
      }),
    );
    await running(worker(server, { activities: [] }), async () => {
      const [completion] = await server.until('/complete');
      assert.equal(completion?.path, '/worker/workflow-tasks/wt-r1-2/complete');
      assert.equal(completion?.body['lease_owner'], 'worker-1');
      assert.equal(completion?.body['workflow_task_attempt'], 1);
      assert.equal(completion?.body['registration_token'], server.token);
      const [command] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(command?.['type'], 'schedule_activity');
      assert.equal(command?.['activity_type'], 'test.greet');
      assert.deepEqual(fromEnvelope(command?.['arguments']), ['ada']);

      server.workflowTasks.push(
        workflowTask({
          run: 'r1',
          type: 'test.workflow',
          arguments: encodeArguments(['ada']),
          events: [
            ['StartAccepted', { outcome: 'started_new' }],
            ['WorkflowStarted', {}],
            ['ActivityScheduled', { sequence: 1, activity_type: 'test.greet', activity_execution_id: 'ax-1' }],
            ['ActivityStarted', { sequence: 1 }],
            ['ActivityCompleted', { sequence: 1, result: toEnvelope('hello ada') }],
          ],
        }),
      );
      server.wake();
      const completions = await server.until('/complete', 2);
      const [terminal] = completions[1]?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(terminal?.['type'], 'complete_workflow');
      assert.deepEqual(fromEnvelope(terminal?.['result']), { greeting: 'hello ada' });
    });
  });

  test('a cold worker (sticky cache 0) sends the same commands', async () => {
    const server = new FakeServer();
    server.workflowTasks.push(
      workflowTask({
        run: 'r2',
        type: 'test.workflow',
        arguments: encodeArguments(['bo']),
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.greet' }],
          ['ActivityCompleted', { sequence: 1, result: toEnvelope('hi bo') }],
        ],
      }),
    );
    await running(worker(server, { activities: [], stickyCacheSize: 0 }), async () => {
      const [completion] = await server.until('/complete');
      const [terminal] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.deepEqual(fromEnvelope(terminal?.['result']), { greeting: 'hi bo' });
    });
  });

  test("workflow code logs through the worker's logger with the task's identity, once per record", async () => {
    const chatty = defineWorkflow('test.chatty', async (ctx, name: string) => {
      ctx.logger.info('greeting', { name });
      const greeting = await ctx.activity(greet, name);
      ctx.logger.info('greeted', { greeting });
      return { greeting, workflowId: ctx.workflowId, runId: ctx.runId };
    });
    const records: Array<[string, Record<string, unknown> | undefined]> = [];
    const logger = {
      info: (message: string, fields?: Record<string, unknown>) => {
        if (fields?.['workflowType'] === 'test.chatty') {
          records.push([message, fields]);
        }
      },
    };
    const server = new FakeServer();
    const first: Array<[string, Record<string, unknown>]> = [['WorkflowStarted', {}]];
    server.workflowTasks.push(workflowTask({ run: 'r9', type: 'test.chatty', arguments: encodeArguments(['cy']), events: first }));
    await running(worker(server, { workflows: [chatty], activities: [], stickyCacheSize: 0, logger }), async () => {
      await server.until('/complete');
      server.workflowTasks.push(
        workflowTask({
          run: 'r9',
          type: 'test.chatty',
          arguments: encodeArguments(['cy']),
          events: [
            ...first,
            ['ActivityScheduled', { sequence: 1, activity_type: 'test.greet', activity_execution_id: 'ax-1' }],
            ['ActivityCompleted', { sequence: 1, result: toEnvelope('hi cy') }],
          ],
        }),
      );
      server.wake();
      const completions = await server.until('/complete', 2);
      const [terminal] = completions[1]?.body['commands'] as Array<Record<string, unknown>>;
      assert.deepEqual(fromEnvelope(terminal?.['result']), { greeting: 'hi cy', workflowId: 'wf-r9', runId: 'r9' });
    });
    assert.deepEqual(records, [
      ['greeting', { name: 'cy', workflowId: 'wf-r9', runId: 'r9', workflowType: 'test.chatty' }],
      ['greeted', { greeting: 'hi cy', workflowId: 'wf-r9', runId: 'r9', workflowType: 'test.chatty' }],
    ]);
  });

  test('a signal to another workflow is sent with Avro arguments when the Server advertises the command', async () => {
    const ping = defineSignal<[string, number]>('test.ping');
    const sender = defineWorkflow('test.sender', async (ctx) => {
      const sent = await ctx.signalExternalWorkflow({ workflowId: 'order-1', runId: 'run-a' }, ping, 'hi', 2);
      return sent.outcome;
    });
    const server = new FakeServer();
    server.capabilities = { ...server.capabilities, signal_external_workflow: true, supported_workflow_task_commands: ['schedule_activity', 'signal_external_workflow'] };
    server.workflowTasks.push(workflowTask({ run: 'r10', type: 'test.sender', arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }));
    await running(worker(server, { workflows: [sender], activities: [] }), async () => {
      const [completion] = await server.until('/complete');
      const [command] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.deepEqual({ ...command, arguments: decodeArguments(command?.['arguments']) }, {
        type: 'signal_external_workflow',
        workflow_id: 'order-1',
        run_id: 'run-a',
        signal_name: 'test.ping',
        arguments: ['hi', 2],
      });
    });
  });

  test('an ApplicationFailure fails the workflow with a structured exception', async () => {
    const failing = defineWorkflow('test.failing', async () => {
      throw ApplicationFailure.nonRetryable('card declined', 'PaymentDeclined', { code: 51 });
    });
    const server = new FakeServer();
    server.workflowTasks.push(workflowTask({ run: 'r3', type: 'test.failing', events: [['WorkflowStarted', {}]] }));
    await running(worker(server, { workflows: [failing], activities: [] }), async () => {
      const [completion] = await server.until('/complete');
      const [command] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(command?.['type'], 'fail_workflow');
      assert.equal(command?.['message'], 'card declined');
      assert.equal(command?.['non_retryable'], true);
      assert.equal(command?.['exception_type'], 'PaymentDeclined');
      const exception = command?.['exception'] as Record<string, unknown>;
      assert.equal(exception['type'], 'PaymentDeclined');
      assert.equal(exception['non_retryable'], true);
      assert.deepEqual(fromEnvelope(exception['details']), { code: 51 });
    });
  });

  test('an activity failure the workflow lets escape names its step and execution on fail_workflow', async () => {
    const charging = defineWorkflow('test.charging', async (ctx) => {
      try {
        return await ctx.activity(greet, 'card');
      } catch (error) {
        throw new Error('checkout failed', { cause: error });
      }
    });
    const server = new FakeServer();
    server.workflowTasks.push(
      workflowTask({
        run: 'r12',
        type: 'test.charging',
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.greet', activity_execution_id: 'ax-7' }],
          ['ActivityStarted', { sequence: 1, activity_type: 'test.greet', activity_execution_id: 'ax-7' }],
          ['ActivityFailed', { sequence: 1, activity_type: 'test.greet', activity_execution_id: 'ax-7', message: 'declined', exception_type: 'Declined', non_retryable: true }],
        ],
      }),
    );
    await running(worker(server, { workflows: [charging], activities: [] }), async () => {
      const [completion] = await server.until('/complete');
      const [command] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(command?.['type'], 'fail_workflow');
      assert.equal(command?.['message'], 'checkout failed');
      assert.equal(command?.['failed_step_sequence'], 1);
      assert.equal(command?.['failed_activity_execution_id'], 'ax-7');
    });
  });

  test('a refused shape fails the task, not the run, and names the refusal', async () => {
    const refused = defineWorkflow('test.refused', async (ctx) => {
      await Promise.all([ctx.condition('ready', () => false), ctx.activity(greet, 'b')]);
    });
    const server = new FakeServer();
    server.workflowTasks.push(workflowTask({ run: 'r4', type: 'test.refused', events: [['WorkflowStarted', {}]] }));
    await running(worker(server, { workflows: [refused], activities: [] }), async () => {
      const [failure] = await server.until('/fail');
      assert.equal(failure?.path, '/worker/workflow-tasks/wt-r4-1/fail');
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'WorkflowRefusal:ungrouped_concurrent_await');
      assert.equal(report['reason'], 'ungrouped_concurrent_await');
      assert.equal(server.calls('/complete').length, 0);
    });
  });

  test('a history that diverges is a nondeterminism task failure', async () => {
    const server = new FakeServer();
    server.workflowTasks.push(
      workflowTask({
        run: 'r5',
        type: 'test.workflow',
        arguments: encodeArguments(['x']),
        events: [
          ['WorkflowStarted', {}],
          ['TimerScheduled', { sequence: 1, delay_seconds: 5 }],
        ],
      }),
    );
    await running(worker(server, { activities: [] }), async () => {
      const [failure] = await server.until('/fail');
      assert.equal((failure?.body['failure'] as Record<string, unknown>)['type'], 'NondeterminismError');
      assert.match(String((failure?.body['failure'] as Record<string, unknown>)['message']), /[^.]\. The workflow code no longer .*ctx\.patched\(\).*the run then goes on by itself$/);
      assert.equal((failure?.body['failure'] as Record<string, unknown>)['reason'], 'workflow_nondeterministic');
    });
  });

  describe('changedArguments, when an activity gets other arguments than the recorded ones', () => {
    const changed = (attempt = 1) =>
      workflowTask({
        run: 'r9',
        type: 'test.workflow',
        attempt,
        arguments: encodeArguments(['secret-now']),
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.greet', activity_execution_id: 'ax-1', activity: { arguments: encodeArguments(['secret-then']) } }],
          ['ActivityCompleted', { sequence: 1, activity_execution_id: 'ax-1', result: toEnvelope('hello') }],
        ],
      });

    test('off, the default, and warn go on with the recorded result; warn says so once', async () => {
      for (const changedArguments of [undefined, 'warn'] as const) {
        const server = new FakeServer();
        const warnings: unknown[] = [];
        server.workflowTasks.push(changed(), changed(2));
        const logger = { warn: (message: string, fields?: Record<string, unknown>) => warnings.push([message, fields]) };
        await running(worker(server, { ...(changedArguments && { changedArguments }), stickyCacheSize: 0, logger }), async () => {
          await server.until('/complete', 2);
        });
        const expected = [
          'the arguments of activity "test.greet" (step 1) differ from the recorded ones; the run goes on with the recorded result',
          { workflowId: 'wf-r9', runId: 'r9', workflowType: 'test.workflow', differs: '[0]' },
        ];
        assert.deepEqual(warnings, changedArguments === 'warn' ? [expected] : []);
      }
    });

    test('block fails the task so that the Server holds the run, and names no value', async () => {
      const server = new FakeServer();
      server.workflowTasks.push(changed());
      await running(worker(server, { changedArguments: 'block' }), async () => {
        const failure = (await server.until('/fail'))[0]?.body['failure'] as Record<string, unknown>;
        assert.equal(failure['reason'], 'activity_identity_mismatch');
        assert.match(String(failure['message']), /^the arguments of activity "test\.greet" \(step 1\) differ from the recorded ones at \[0\]\. Deploy .*the run then goes on by itself$/);
        assert.doesNotMatch(JSON.stringify(failure), /secret/);
      });
    });

    test('refuses another value', () => {
      assert.throws(() => worker(new FakeServer(), { changedArguments: 'on' as never }), /changedArguments must be 'off', 'warn' or 'block'/);
    });
  });

  test('an undecodable payload fails the task', async () => {
    const server = new FakeServer();
    server.workflowTasks.push(
      workflowTask({
        run: 'r6',
        type: 'test.workflow',
        arguments: { value: ['bare json'] },
        events: [['WorkflowStarted', {}]],
      }),
    );
    await running(worker(server, { activities: [] }), async () => {
      const [failure] = await server.until('/fail');
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'PayloadDecodeFailure');
      assert.equal(report['reason'], 'payload_type_mismatch');
      assert.equal(report['sequence'], undefined);
    });
  });

  test('a history payload this worker cannot decode fails the task as payload_type_mismatch at its event, without the value', async () => {
    const longMax = 2n ** 63n - 1n;
    const events: Array<[string, Record<string, unknown>]> = [
      ['StartAccepted', { outcome: 'started_new' }],
      ['WorkflowStarted', {}],
      ['ActivityScheduled', { sequence: 1, activity_type: 'test.greet' }],
      ['ActivityStarted', { sequence: 1 }],
      ['ActivityCompleted', { sequence: 1, result: toEnvelope(longMax) }],
    ];
    const server = new FakeServer();
    server.workflowTasks.push(workflowTask({ run: 'r6b', type: 'test.workflow', arguments: encodeArguments(['x']), events }));
    await running(worker(server, { activities: [] }), async () => {
      const [failure] = await server.until('/fail');
      assert.equal(failure?.body['lease_owner'], 'worker-1');
      assert.equal(failure?.body['workflow_task_attempt'], 1);
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'PayloadDecodeFailure');
      assert.equal(report['reason'], 'payload_type_mismatch');
      assert.equal(report['sequence'], 5);
      assert.match(String(report['message']), /unsafe_integer in ActivityCompleted at history sequence 5/);
      assert.doesNotMatch(String(report['message']), /9223372036854775807/);
    });
    // A worker that decodes longs as bigints binds the same value.
    const compatible = new FakeServer();
    compatible.workflowTasks.push(workflowTask({ run: 'r6c', type: 'test.workflow', arguments: encodeArguments(['x']), events }));
    await running(worker(compatible, { activities: [], longs: 'bigint' }), async () => {
      const [completion] = await compatible.until('/complete');
      const [terminal] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.deepEqual(fromEnvelope(terminal?.['result'], { longs: 'bigint' }), { greeting: longMax });
    });
  });

  test('details recorded with an activity failure reach workflow code decoded', async () => {
    const observer = defineWorkflow('test.observer', async (ctx) => {
      try {
        await ctx.activity(greet, 'x');
        return null;
      } catch (error) {
        const failure = error as { failureType: string; nonRetryable: boolean; details: unknown };
        return { type: failure.failureType, nonRetryable: failure.nonRetryable, details: failure.details };
      }
    });
    const server = new FakeServer();
    server.workflowTasks.push(
      workflowTask({
        run: 'r6d',
        type: 'test.observer',
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.greet' }],
          [
            'ActivityFailed',
            {
              sequence: 1,
              message: 'The ledger period is closed',
              exception_type: 'ledger.period_closed',
              non_retryable: true,
              exception: { type: 'ledger.period_closed', message: 'The ledger period is closed', details: { codec: 'avro', blob: 'wwHioz3/VYAiNwQO' } },
            },
          ],
        ],
      }),
    );
    await running(worker(server, { workflows: [observer], activities: [] }), async () => {
      const [completion] = await server.until('/complete');
      const [terminal] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.deepEqual(fromEnvelope(terminal?.['result']), { type: 'ledger.period_closed', nonRetryable: true, details: 7 });
    });
  });

  test('a task with nothing new to send reports that it waits for history', async () => {
    const server = new FakeServer();
    server.workflowTasks.push(
      workflowTask({
        run: 'r7',
        type: 'test.workflow',
        arguments: encodeArguments(['x']),
        events: [
          ['WorkflowStarted', {}],
          ['ActivityScheduled', { sequence: 1, activity_type: 'test.greet' }],
          ['ActivityStarted', { sequence: 1 }],
        ],
      }),
    );
    await running(worker(server, { activities: [] }), async () => {
      const [failure] = await server.until('/fail');
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'WorkflowTaskWaitingForHistory');
      assert.ok(!('reason' in report));
    });
  });

  test('an unregistered workflow type fails the task', async () => {
    const server = new FakeServer();
    server.workflowTasks.push(workflowTask({ run: 'r8', type: 'test.unknown', events: [['WorkflowStarted', {}]] }));
    await running(worker(server, { activities: [] }), async () => {
      const [failure] = await server.until('/fail');
      const report = failure?.body['failure'] as Record<string, unknown>;
      assert.equal(report['type'], 'WorkflowNotRegistered');
      assert.equal(report['reason'], 'workflow_not_registered');
    });
  });
});

describe('Versioning and time control', () => {
  const continuing = defineWorkflow('test.continuing', async (ctx) => ctx.continueAsNew([], { targetBuild: 'promoted' }));
  const budgeted = defineWorkflow('test.budgeted', async (ctx) => ctx.historyBudget());
  const child = defineWorkflow('test.cleanup-child', async () => 'child');
  const parent = defineWorkflow('test.cleanup-parent', async (ctx) => ctx.child(child, { executionTimeoutSeconds: 60, timeoutCleanupSeconds: 5 }));

  test('a worker that runs workflows declares timeout cleanup and continue-as-new target builds; an activity worker does not', async () => {
    const server = new FakeServer();
    await running(worker(server), async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok((registration?.body['capabilities'] as string[]).includes('timeout_cleanup'));
      const manifest = registration?.body['capability_manifest'] as Record<string, unknown>;
      assert.deepEqual(manifest['timeout_cleanup'], { supported: true, minimum_protocol_version: '1.20', version: 1 });
      assert.deepEqual(manifest['continue_as_new_target_build'], { supported: true, minimum_protocol_version: '1.21' });
      assert.equal(registration?.protocol, '1.20');
    });
    const activities = new FakeServer();
    await running(worker(activities, { workflows: [] }), async () => {
      const [registration] = await activities.until('/worker/register');
      assert.ok(!(registration?.body['capabilities'] as string[]).includes('timeout_cleanup'));
      const manifest = registration?.body['capability_manifest'] as Record<string, unknown>;
      assert.equal(manifest['timeout_cleanup'], undefined);
      assert.equal(manifest['continue_as_new_target_build'], undefined);
    });
  });

  test('a negotiated target build completes at protocol 1.21; a missing promoted build fails the task with its reason', async () => {
    const server = new FakeServer();
    server.registrationAnswer = { protocol_version: '1.21' };
    server.handlers.set('/complete', () => ({ status: 409, body: { reason: 'promoted_build_unavailable', retryable: true, message: 'no promoted build' } }));
    server.workflowTasks.push(workflowTask({ run: 'r-target', type: 'test.continuing', events: [['WorkflowStarted', {}]] }));
    await running(worker(server, { workflows: [continuing], activities: [] }), async () => {
      const [completion] = await server.until('/complete');
      assert.equal(completion?.protocol, '1.21');
      assert.deepEqual((completion?.body['commands'] as Array<Record<string, unknown>>)[0], { type: 'continue_as_new', arguments: toEnvelope([]), target_build: 'promoted' });
      const [failure] = await server.until('/fail');
      assert.equal(failure?.protocol, '1.21');
      assert.deepEqual(failure?.body['failure'], {
        type: 'PromotedBuildUnavailable',
        message: 'The promoted build is unavailable for the successor workflow.',
        reason: 'promoted_build_unavailable',
      });
      // Polls keep the worker's own protocol version.
      assert.ok(server.calls('/poll').every((poll) => poll.protocol === '1.20'));
    });
  });

  test("the history budget reads the task's figures", async () => {
    const server = new FakeServer();
    server.workflowTasks.push(
      workflowTask({
        run: 'r-budget',
        type: 'test.budgeted',
        events: [['WorkflowStarted', {}]],
        extra: {
          total_history_events: 120,
          history_size_bytes: 4096,
          history_fan_out: 3,
          continue_as_new_recommended: false,
          history_budget_pressure: 'approaching',
          history_budget_pressure_dimensions: ['event_count'],
        },
      }),
    );
    await running(worker(server, { workflows: [budgeted], activities: [] }), async () => {
      const [completion] = await server.until('/complete');
      const [recorded] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(recorded?.['type'], 'record_side_effect');
      assert.deepEqual(fromEnvelope(recorded?.['result']), {
        type: 'durable-workflow.history-budget',
        event_count: 120,
        size_bytes: 4096,
        fan_out: 3,
        continue_as_new_recommended: false,
        pressure: 'approaching',
        pressure_dimensions: ['event_count'],
      });
    });
  });

  test("a child's cleanup allowance is sent", async () => {
    const server = new FakeServer();
    server.workflowTasks.push(workflowTask({ run: 'r-child', type: 'test.cleanup-parent', events: [['WorkflowStarted', {}]] }));
    await running(worker(server, { workflows: [parent, child], activities: [] }), async () => {
      const [completion] = await server.until('/complete');
      const [command] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(command?.['type'], 'start_child_workflow');
      assert.equal(command?.['timeout_cleanup_seconds'], 5);
    });
  });
});

describe('Capabilities digest', () => {
  test('each request names what the last answer named, so that answers leave the capabilities out', async () => {
    const server = new FakeServer();
    const first = `sha256:${'1'.repeat(64)}`;
    const second = `sha256:${'2'.repeat(64)}`;
    server.digest = first;
    await running(worker(server), async () => {
      const polls = await server.until('/poll', 3);
      assert.equal(server.calls('/worker/register')[0]?.digest, 'none');
      assert.ok(polls.every((call) => call.digest === first));
      server.digest = second;
      const count = server.calls('/worker/workflow-tasks/poll').length;
      assert.equal((await server.until('/worker/workflow-tasks/poll', count + 3)).at(-1)?.digest, second);
    });
  });
});

describe('Server version', () => {
  const refused = (found: string) => new Error(`This SDK needs Durable Workflow Server ${MINIMUM_SERVER_VERSION} or later. The Server at http://server ${found}.`);

  for (const version of [MINIMUM_SERVER_VERSION, '3.77.1', '3.80.0-rc.1', '4.0.0', '0.0.0', '0.0.0-dev']) {
    test(`a worker starts with a Server that is ${version}`, async () => {
      const server = new FakeServer();
      server.version = version;
      await running(worker(server), async () => {
        await server.until('/worker/register');
      });
    });
  }

  for (const sends of [true, false]) {
    test(`Promise.all over steps ${sends ? 'runs on a Server that cancels all of them' : 'is refused on an older Server'}`, async () => {
      const server = new FakeServer();
      server.capabilities = sends ? { cancellation_awaited_steps: true } : {};
      const plain = defineWorkflow('test.plain', async (ctx) => {
        await Promise.all([ctx.activity(greet, 'a'), ctx.activity(greet, 'b')]);
      });
      server.workflowTasks.push(workflowTask({ run: 'r6', type: 'test.plain', events: [['WorkflowStarted', {}]] }));
      await running(worker(server, { workflows: [plain], activities: [] }), async () => {
        const [answer] = await server.until(sends ? '/complete' : '/fail');
        if (sends) {
          assert.deepEqual((answer?.body['commands'] as Array<Record<string, unknown>>).map(({ type }) => type), ['schedule_activity', 'schedule_activity']);
        } else {
          const { type, message } = answer?.body['failure'] as Record<string, string>;
          assert.equal(type, 'WorkflowRefusal:unsupported_capability');
          assert.match(String(message), /needs Server 3\.79\.0 or later/);
        }
      });
    });
  }

  for (const [version, found] of [
    ['3.76.9', 'is 3.76.9'],
    ['3.77.0-rc.1', 'is 3.77.0-rc.1'],
    ['2.99.0', 'is 2.99.0'],
    ['latest', 'is latest'],
    ['', "didn't say which version it is"],
    [377, "didn't say which version it is"],
    [undefined, "didn't say which version it is"],
  ] as const) {
    test(`a worker ends its start when the Server's version is ${JSON.stringify(version)}`, async () => {
      const server = new FakeServer();
      server.version = version;
      await assert.rejects(worker(server).run({ signal: AbortSignal.timeout(3000) }), refused(found));
      assert.deepEqual(server.received.map((call) => call.path), ['/cluster/info']);
    });
  }

  test('a refused read counts as no version, and names the refusal as its cause', async () => {
    const server = new FakeServer();
    server.handlers.set('/cluster/info', () => ({ status: 404, body: { reason: 'not_found' } }));
    await assert.rejects(worker(server).run({ signal: AbortSignal.timeout(3000) }), (error: Error) => {
      assert.equal(error.message, refused("didn't say which version it is").message);
      assert.equal((error.cause as ServerError).status, 404);
      return true;
    });
  });

  test('a Server that is not there yet is waited for', async () => {
    const server = new FakeServer();
    let calls = 0;
    server.handlers.set('/cluster/info', () => (++calls < 3 ? { status: 503, body: { reason: 'starting' } } : undefined));
    await running(worker(server), async () => {
      await server.until('/worker/register', 1, 10_000);
      assert.equal(calls, 3);
    });
  });

  test('the version is checked once: a worker that registers again keeps running', async () => {
    const server = new FakeServer();
    await running(worker(server), async () => {
      await server.until('/worker/workflow-tasks/poll');
      server.version = '3.76.0';
      server.handlers.set('/worker/heartbeat', () => ({ status: 404, body: { reason: 'worker_not_found' } }));
      server.handlers.set('/worker/workflow-tasks/poll', () => (server.calls('/worker/register').length === 1 ? { status: 200, body: { task: null, poll_status: 'stale_worker_registration' } } : undefined));
      await server.until('/worker/register', 2, 10_000);
    });
  });
});

describe('Activity tasks', () => {
  test('decodes arguments, runs the implementation and completes with an Avro result', async () => {
    const server = new FakeServer();
    server.activityTasks.push(activityTask({ id: '1', type: 'test.greet', arguments: encodeArguments(['cy']) }));
    await running(worker(server, { workflows: [] }), async () => {
      const [completion] = await server.until('/activity-tasks/at-1/complete');
      assert.equal(completion?.body['activity_attempt_id'], 'aa-1');
      assert.equal(completion?.body['lease_owner'], 'worker-1');
      assert.equal(completion?.body['registration_token'], server.token);
      assert.equal(fromEnvelope(completion?.body['result']), 'hello cy');
    });
  });

  test('reports failures in the portable failure shape', async () => {
    const plain = defineActivity<[], never>('test.plain');
    const typed = defineActivity<[], never>('test.typed');
    const server = new FakeServer();
    server.activityTasks.push(activityTask({ id: 'p', type: 'test.plain' }), activityTask({ id: 't', type: 'test.typed' }));
    const subject = worker(server, {
      workflows: [],
      activities: [
        implementActivity(plain, () => {
          throw new RangeError('out of range');
        }),
        implementActivity(typed, () => {
          throw new ApplicationFailure('quota', { type: 'QuotaExceeded', nonRetryable: true, details: ['tenant-9'] });
        }),
      ],
    });
    await running(subject, async () => {
      const [plainFailure] = await server.until('/activity-tasks/at-p/fail');
      assert.deepEqual(plainFailure?.body['failure'], { type: 'RangeError', message: 'out of range', non_retryable: false });
      const [typedFailure] = await server.until('/activity-tasks/at-t/fail');
      const failure = typedFailure?.body['failure'] as Record<string, unknown>;
      assert.equal(failure['type'], 'QuotaExceeded');
      assert.equal(failure['non_retryable'], true);
      assert.deepEqual(fromEnvelope(failure['details']), ['tenant-9']);
    });
  });

  test('undecodable arguments and unencodable results are non-retryable codec failures', async () => {
    const dated = defineActivity<[], Date>('test.dated');
    const server = new FakeServer();
    server.activityTasks.push(
      activityTask({ id: 'in', type: 'test.greet', arguments: { not: 'an envelope' } }),
      activityTask({ id: 'out', type: 'test.dated' }),
    );
    const subject = worker(server, {
      workflows: [],
      activities: [implementActivity(greet, async (_ctx, name) => name), implementActivity(dated, () => new Date(0))],
    });
    await running(subject, async () => {
      const [input] = await server.until('/activity-tasks/at-in/fail');
      assert.equal((input?.body['failure'] as Record<string, unknown>)['kind'], 'decode_failure');
      const [output] = await server.until('/activity-tasks/at-out/fail');
      const failure = output?.body['failure'] as Record<string, unknown>;
      assert.equal(failure['kind'], 'malformed_output');
      assert.equal(failure['non_retryable'], true);
    });
  });

  test('a heartbeat answer with cancel_requested aborts the activity signal, and the stop is acknowledged instead of failed', async () => {
    const slow = defineActivity<[], string>('test.slow');
    const server = new FakeServer();
    server.handlers.set('/activity-tasks/at-c/heartbeat', () => ({ status: 200, body: { can_continue: false, cancel_requested: true, heartbeat_recorded: false } }));
    server.handlers.set('/activity-tasks/at-c/status', () => ({
      status: 200,
      body: { cancel_requested: true, cancellation_acknowledgement: { request_id: 'req-1', callback_state: 'unknown' } },
    }));
    server.handlers.set('/activity-tasks/at-c/acknowledge-cancellation', () => ({ status: 200, body: { acknowledged: true } }));
    server.activityTasks.push(activityTask({ id: 'c', type: 'test.slow' }));
    let reason: unknown;
    const subject = worker(server, {
      workflows: [],
      activities: [
        implementActivity(slow, async (ctx) => {
          await ctx.heartbeat({ message: 'working', current: 1, total: 2 });
          reason = ctx.signal.reason;
          throw ctx.signal.reason;
        }),
      ],
    });
    await running(subject, async () => {
      const [heartbeat] = await server.until('/activity-tasks/at-c/heartbeat');
      assert.equal(heartbeat?.body['message'], 'working');
      assert.equal(heartbeat?.body['current'], 1);
      const [acknowledgement] = await server.until('/activity-tasks/at-c/acknowledge-cancellation');
      assert.equal(acknowledgement?.body['request_id'], 'req-1');
      assert.ok(reason instanceof ActivityStopped);
      assert.equal(reason.reason, 'cancelled');
      // Native closed the cancelled attempt; it takes no failure.
      assert.equal(server.calls('/activity-tasks/at-c/fail').length, 0);
    });
  });

  test('shutdown gives running activities their grace period, then aborts and reports worker_lost', async () => {
    const forever = defineActivity<[], string>('test.forever');
    const quick = defineActivity<[], string>('test.quick');
    const server = new FakeServer();
    server.activityTasks.push(activityTask({ id: 'f', type: 'test.forever' }), activityTask({ id: 'q', type: 'test.quick' }));
    let started = 0;
    const subject = worker(server, {
      workflows: [],
      activityShutdownGraceMs: 100,
      activities: [
        implementActivity(forever, (ctx) => {
          started++;
          return new Promise<string>((_resolve, reject) => {
            ctx.signal.addEventListener('abort', () => reject(ctx.signal.reason));
          });
        }),
        implementActivity(quick, async () => {
          started++;
          await new Promise((resolve) => setTimeout(resolve, 30));
          return 'done';
        }),
      ],
    });
    await running(subject, async (stop) => {
      while (started < 2) {
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      const began = Date.now();
      await stop();
      assert.ok(Date.now() - began >= 90, 'the grace period elapsed before the abort');
      const [lost] = server.calls('/activity-tasks/at-f/fail');
      assert.equal((lost?.body['failure'] as Record<string, unknown>)['type'], 'worker_lost');
      assert.equal(server.calls('/activity-tasks/at-q/complete').length, 1);
      assert.equal(server.calls('/deregister').length, 1);
    });
  });
});

describe('Worker update validation tasks', () => {
  const deposit = defineSignal<[number]>('test.deposit');
  const spend = defineUpdate<[number], number>('test.spend');
  const wallet = defineWorkflow(
    'test.wallet',
    async (ctx) => {
      let balance = 0;
      ctx.setSignalHandler(deposit, (amount) => {
        balance += amount;
      });
      ctx.setUpdateHandler(spend, (amount) => (balance -= amount), {
        validator: (amount) => {
          if (amount > balance) {
            throw new ApplicationFailure(`only ${balance} left`, { type: 'InsufficientFunds' });
          }
        },
      });
      await ctx.waitForSignal(deposit);
      return balance;
    },
    { signals: [deposit], updates: [spend], updateValidators: [spend] },
  );

  function validationTask(id: string, amount: number): Record<string, unknown> {
    return {
      task_kind: 'update_validation',
      update_validation_task_id: id,
      update_id: id,
      update_validation_attempt: 1,
      workflow_type: 'test.wallet',
      update_name: 'test.spend',
      update_arguments: encodeArguments([amount]),
      workflow_arguments: encodeArguments([]),
      lease_owner: 'worker-1',
      history_events: [
        { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
        { sequence: 2, event_type: 'SignalReceived', payload: { signal_id: 's1', signal_name: 'test.deposit', signal_wait_id: 'signal-command:s1', arguments: encodeArguments([5]) } },
        { sequence: 3, event_type: 'SignalApplied', payload: { signal_id: 's1', signal_name: 'test.deposit', value: 5 } },
      ],
    };
  }

  test('declares the validator, advertises the capability, and approves or rejects against the replayed state', async () => {
    const server = new FakeServer();
    server.validationTasks.push(validationTask('v-ok', 5), validationTask('v-no', 6));
    await running(worker(server, { workflows: [wallet], activities: [] }), async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok((registration?.body['capabilities'] as string[]).includes('update_validation_tasks'));
      const contracts = registration?.body['workflow_command_contracts'] as Record<string, Record<string, unknown>>;
      assert.deepEqual(contracts['test.wallet']?.['update_validators'], ['test.spend']);
      const [approve] = await server.until('/worker/update-validation-tasks/v-ok/approve');
      assert.deepEqual(approve?.body, { lease_owner: 'worker-1', update_validation_attempt: 1, registration_token: server.token });
      const [reject] = await server.until('/worker/update-validation-tasks/v-no/reject');
      assert.deepEqual(reject?.body['failure'], { message: 'only 5 left', type: 'InsufficientFunds' });
    });
  });

  test('a rejection that wraps an ApplicationFailure reports the innermost failure type and message', async () => {
    const guarded = defineWorkflow(
      'test.wallet',
      async (ctx) => {
        ctx.setUpdateHandler(spend, (amount) => amount, {
          validator: (amount) => {
            const inner = new ApplicationFailure(`cannot spend ${amount}`, { type: 'InsufficientFunds' });
            throw new Error('validation failed', { cause: inner });
          },
        });
        await ctx.waitForSignal(deposit);
        return 0;
      },
      { signals: [deposit], updates: [spend], updateValidators: [spend] },
    );
    const server = new FakeServer();
    server.validationTasks.push(validationTask('v-wrapped', 6));
    await running(worker(server, { workflows: [guarded], activities: [] }), async () => {
      const [reject] = await server.until('/worker/update-validation-tasks/v-wrapped/reject');
      assert.deepEqual(reject?.body['failure'], { message: 'cannot spend 6', type: 'InsufficientFunds' });
    });
  });

  test('a worker without validators neither advertises nor polls for validation tasks', async () => {
    const server = new FakeServer();
    await running(worker(server), async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok(!(registration?.body['capabilities'] as string[]).includes('update_validation_tasks'));
      await server.until('/worker/workflow-tasks/poll');
      assert.equal(server.calls('/worker/update-validation-tasks/poll').length, 0);
    });
  });

  test('a task for an update without a validator is reported as a worker failure', async () => {
    const server = new FakeServer();
    server.validationTasks.push({ ...validationTask('v-x', 1), update_name: 'test.unknown' });
    await running(worker(server, { workflows: [wallet], activities: [] }), async () => {
      const [reject] = await server.until('/worker/update-validation-tasks/v-x/reject');
      assert.equal((reject?.body['failure'] as Record<string, unknown>)['reason'], 'update_validation_worker_failed');
    });
  });
});

describe('Message streams', () => {
  const consumer = defineWorkflow('test.streams', async (ctx) => (await ctx.messageStream('orders').receive(5)).map((message) => message.messageId));

  test('a worker that runs workflows declares message streams', async () => {
    const server = new FakeServer();
    await running(worker(server), async () => {
      const [registration] = await server.until('/worker/register');
      assert.ok((registration?.body['capabilities'] as string[]).includes('message_streams'));
    });
    const activities = new FakeServer();
    await running(worker(activities, { workflows: [] }), async () => {
      const [registration] = await activities.until('/worker/register');
      assert.ok(!(registration?.body['capabilities'] as string[]).includes('message_streams'));
    });
  });

  test('a completion reports the stream wait, and the cursor a checkpoint carried', async () => {
    const server = new FakeServer();
    const checkpoint = { schema: 'durable-workflow.v2.message-stream.cursor', stream_name: 'orders', through_position: 2 };
    server.workflowTasks.push(workflowTask({ run: 'r-fresh', type: 'test.streams', events: [['WorkflowStarted', {}]] }));
    server.workflowTasks.push(
      workflowTask({
        run: 'r-continued',
        type: 'test.streams',
        events: [
          ['WorkflowStarted', {}],
          ['SignalReceived', { signal_id: 's-1', signal_name: '__durable_workflow_message_stream', arguments: toEnvelope([checkpoint]) }],
        ],
      }),
    );
    await running(worker(server, { workflows: [consumer], activities: [] }), async () => {
      const [fresh, continued] = await server.until('/complete', 2);
      assert.equal(fresh?.body['message_stream_cursors'], undefined);
      assert.deepEqual(fresh?.body['message_stream_waits'], [{ stream_name: 'orders', after_position: 0 }]);
      assert.deepEqual(continued?.body['message_stream_cursors'], [{ stream_name: 'orders', through_position: 2 }]);
      assert.deepEqual(continued?.body['message_stream_waits'], [{ stream_name: 'orders', after_position: 2 }]);
    });
  });
});

