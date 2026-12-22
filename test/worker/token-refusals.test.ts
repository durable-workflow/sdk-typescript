/** What a worker does when the Server refuses its token: the rule of durable-workflow/.github issue 911. */
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, encodeArguments, implementActivity, ServerError, Worker, type WorkerOptions } from '../../src/index.ts';
import { activityTask, FakeServer } from './fake-server.ts';

const charge = defineActivity<[], string>('test.charge');
const refusedAnswer = (status = 401) => ({ status, body: { reason: status === 401 ? 'unauthorized' : 'forbidden', message: 'no' } });

interface Run {
  server: FakeServer;
  errors: string[];
  warnings: string[];
  stop: AbortController;
  outcome: Promise<unknown>;
  started: number;
}

function start(server: FakeServer, options: Partial<WorkerOptions> = {}): Run {
  const errors: string[] = [];
  const warnings: string[] = [];
  const worker = new Worker({
    endpoint: 'http://server',
    token: 'secret-token',
    taskQueue: 'q',
    fetch: server.fetch,
    activities: [implementActivity(charge, async () => 'charged')],
    logger: {
      warn: (message, fields) => void warnings.push(`${message} ${JSON.stringify(fields)}`),
      error: (message, fields) => void errors.push(`${message} ${JSON.stringify(fields)}`),
    },
    ...options,
  });
  const stop = new AbortController();
  const outcome = worker.run({ signal: stop.signal }).then(
    () => null,
    (error: unknown) => error,
  );
  return { server, errors, warnings, stop, outcome, started: performance.now() };
}

const pause = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

describe('A refused token', () => {
  test('stops a worker at once when it starts', async () => {
    const server = new FakeServer();
    server.handlers.set('/worker/register', () => refusedAnswer());
    const error = await start(server).outcome;
    assert.ok(error instanceof ServerError && error.status === 401);
    assert.equal(server.calls('/worker/register').length, 1);
  });

  for (const status of [401, 403]) {
    test(`with ${status} lets a running worker try again, and it goes on when the token works`, async () => {
      const server = new FakeServer();
      let left = 2;
      server.handlers.set('/worker/activity-tasks/poll', () => (left-- > 0 ? refusedAnswer(status) : undefined));
      server.activityTasks.push(activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }));
      const run = start(server);
      await server.until('/at-x/complete');
      run.stop.abort();
      assert.equal(await run.outcome, null);
      assert.equal(run.errors.length, 1);
      assert.match(run.errors[0] ?? '', new RegExp(`poll activity tasks: HTTP ${status} .*"stopsAfterSeconds":300`));
      assert.doesNotMatch([...run.errors, ...run.warnings].join('\n'), /secret-token/);
    });
  }

  test('stops the worker after the limit, though other requests succeed', async () => {
    const server = new FakeServer();
    server.handlers.set('/worker/activity-tasks/poll', () => refusedAnswer(403));
    const run = start(server, { refusedTokenTimeout: 0.5 });
    const error = await run.outcome;
    assert.ok(performance.now() - run.started >= 500);
    assert.ok(error instanceof ServerError && error.status === 403);
    assert.equal(error.operation, 'poll activity tasks');
    assert.match(error.message, /^poll activity tasks: HTTP 403 \(forbidden\): .* for 0\.5 seconds, so the worker stops/);
    assert.ok(server.calls('/worker/activity-tasks/poll').length > 1);
    assert.equal(server.calls('/deregister').length, 1);
  });

  test('starts its time again when the Server accepts a request of the same kind', async () => {
    const server = new FakeServer();
    let polls = 0;
    // Refused for longer than the limit in all, but accepted in between.
    server.handlers.set('/worker/activity-tasks/poll', () => {
      polls++;
      if (polls > 8) {
        return undefined; // waits, as a poll does
      }
      return polls % 2 === 0 ? { status: 200, body: { task: null } } : refusedAnswer();
    });
    const run = start(server, { refusedTokenTimeout: 0.4 });
    await server.until('/worker/activity-tasks/poll', 9);
    run.stop.abort();
    assert.equal(await run.outcome, null);
  });

  test('keeps an activity result until the token works', async () => {
    const server = new FakeServer();
    let left = 2;
    server.handlers.set('/at-x/complete', () => (left-- > 0 ? refusedAnswer() : undefined));
    server.activityTasks.push(activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }));
    const run = start(server);
    await server.until('/at-x/complete', 3);
    await pause(50);
    run.stop.abort();
    assert.equal(await run.outcome, null);
    assert.equal(server.calls('/at-x/fail').length, 0);
  });

  test('takes a limit in seconds', () => {
    for (const refusedTokenTimeout of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
      assert.throws(() => new Worker({ endpoint: 'http://server', taskQueue: 'q', fetch: new FakeServer().fetch, refusedTokenTimeout }), /refusedTokenTimeout/);
    }
  });
});
