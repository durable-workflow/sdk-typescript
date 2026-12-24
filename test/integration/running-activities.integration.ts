// A worker must never start an activity again that it is still running, so each
// case counts the starts. The Server asks for a heartbeat
// every 10 seconds and calls a worker stale after 30.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ActivityFailure, ActivityStopped, defineActivity, defineWorkflow, implementActivity, Worker, WorkerIdInUseError, type WorkerOptions } from '../../src/index.ts';
import { client, closed, registered, serverToken, serverUrl, skip, stagedPatches, start, unique, withWorker } from './support.ts';

const work = defineActivity<[number, number], number>('running.work');
const sequence = defineWorkflow('running.sequence', async (ctx, count: number, seconds: number): Promise<number> => {
  for (let index = 0; index < count; index++) {
    await ctx.activity(work, index, seconds);
  }
  return count;
});

/** Runs `count` activities of `seconds` seconds one after the other; each must start once and none of their reports be refused. */
async function eachRunsOnce(count: number, seconds: number, options: Partial<WorkerOptions> = {}, onStart?: () => void): Promise<void> {
  const queue = unique('running');
  const starts = new Array<number>(count).fill(0);
  const refused: string[] = [];
  const activity = implementActivity(work, async (_context, index, duration) => {
    starts[index] = (starts[index] as number) + 1;
    await new Promise((resolve) => setTimeout(resolve, duration * 1000));
    return index;
  });
  const logger = {
    warn: (message: string, fields?: Record<string, unknown>): void => {
      if (message.includes('was refused')) {
        refused.push(`${message} ${JSON.stringify(fields)}`);
      }
    },
  };
  // The default poll timeout: a short poll would rarely be held at a heartbeat.
  await withWorker({ taskQueue: queue, workflows: [sequence], activities: [activity], pollTimeoutSeconds: 30, logger, ...options }, async () => {
    await registered(queue);
    await start(queue, sequence.name, queue, [count, seconds]);
    while (starts[0] === 0) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    onStart?.();
    const description = await closed(queue, (count * seconds + 30) * 1000);
    assert.equal(description['status'], 'completed');
    assert.equal(await client().handle(queue).result(), count);
  });
  assert.deepEqual(starts, new Array<number>(count).fill(1));
  assert.deepEqual(refused, []);
}

/**
 * Starts a 6-second activity on one worker, then a second worker with the same
 * id. The older one stops by itself, once its activity has ended.
 */
async function sharedWorkerId(): Promise<void> {
  const queue = unique('shared');
  let registrations = 0;
  const logger = { info: (message: string): void => void (registrations += message === 'worker registered' ? 1 : 0) };
  let starts = 0;
  let running = (): void => undefined;
  const started = new Promise<void>((resolve) => {
    running = resolve;
  });
  const activity = implementActivity(work, async (_context, index, duration) => {
    starts++;
    running();
    await new Promise((resolve) => setTimeout(resolve, duration * 1000));
    return index;
  });
  const options = { taskQueue: queue, workerId: queue, workflows: [sequence], activities: [activity], pollTimeoutSeconds: 30, logger };
  const older = new Worker({ endpoint: serverUrl as string, token: serverToken, ...(stagedPatches ? { supportedPatchIds: [] } : {}), ...options });
  const ended = older.run().then(
    () => null,
    (error: unknown) => error,
  );
  await registered(queue);
  await start(queue, sequence.name, queue, [1, 6]);
  await started;
  await withWorker(options, async () => {
    const error = await ended;
    assert.ok(error instanceof WorkerIdInUseError, String(error));
    assert.equal(error.workerId, queue);
    assert.equal((await closed(queue, 30_000))['status'], 'completed');
    assert.equal(await client().handle(queue).result(), 1);
    // The newer worker kept its registration.
    await start(`${queue}-next`, sequence.name, queue, [1, 0]);
    assert.equal((await closed(`${queue}-next`, 10_000))['status'], 'completed');
  });
  assert.deepEqual([starts, registrations], [2, 2]);
}

/**
 * Cuts a worker off for 45 seconds while it runs an activity and holds a
 * workflow task, with a second worker on the queue. That worker recovers the
 * workflow task, which supersedes the first one's registration.
 */
async function supersededDuringOutage(seconds: number): Promise<void> {
  const queue = unique('superseded');
  const quick = defineWorkflow('running.quick', async () => 'ok');
  let cut: AbortSignal | null = null;
  let holdQuick = false;
  let started = (): void => undefined;
  const running = new Promise<void>((resolve) => {
    started = resolve;
  });
  let starts = 0;
  const registrations = { first: 0, second: 0 };
  const refusals: string[] = [];
  let heartbeats = 0;
  const fetchThroughOutage: NonNullable<WorkerOptions['fetch']> = async (url, init) => {
    if (holdQuick && cut === null && /\/workflow-tasks\/[^/]+\/complete$/.test(String(url))) {
      cut = AbortSignal.timeout(45_000);
    }
    if (cut !== null && !cut.aborted) {
      throw new TypeError('fetch failed');
    }
    const answer = await fetch(url, init);
    if (String(url).endsWith('/worker/heartbeat') && (await answer.clone().text()).includes('worker_registration_superseded')) {
      refusals.push('worker_registration_superseded');
    }
    return answer;
  };
  const activity = implementActivity(work, async (context, index, duration) => {
    starts++;
    started();
    for (const end = Date.now() + duration * 1000; Date.now() < end; ) {
      await new Promise((resolve) => setTimeout(resolve, 5_000));
      await context.heartbeat().then(
        () => heartbeats++,
        () => undefined,
      );
    }
    assert.equal(context.signal.aborted, false);
    return index;
  });
  const options = { taskQueue: queue, workflows: [sequence, quick], activities: [activity], pollTimeoutSeconds: 5 };
  const counting = (worker: 'first' | 'second'): NonNullable<WorkerOptions['logger']> => ({ info: (message) => void (registrations[worker] += message === 'worker registered' ? 1 : 0) });
  await withWorker({ ...options, fetch: fetchThroughOutage, logger: counting('first') }, async () => {
    await registered(queue);
    await start(queue, sequence.name, queue, [1, seconds]);
    await running;
    holdQuick = true;
    await start(`${queue}-quick`, quick.name, queue, []);
    while (cut === null) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    await withWorker({ ...options, logger: counting('second') }, async () => {
      assert.equal((await closed(queue, (seconds + 60) * 1000))['status'], 'completed');
      assert.equal((await closed(`${queue}-quick`, 10_000))['status'], 'completed');
      for (const deadline = Date.now() + 20_000; registrations.first < 2 && Date.now() < deadline; ) {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    });
  });
  assert.ok(refusals.length > 0, 'the Server superseded the registration');
  assert.ok(heartbeats > 2, 'the activity heartbeats under the superseded registration');
  assert.equal(starts, 1);
  assert.deepEqual(registrations, { first: 2, second: 1 });
}

const cancelled = defineWorkflow('running.cancelled', async (ctx, seconds: number): Promise<void> => {
  try {
    await ctx.activity(work, 0, 300);
  } finally {
    await ctx.cancellationShield(() => ctx.activity(work, 1, seconds));
  }
});

/**
 * Cancels a run while its activity runs, which sends no heartbeats and
 * must notice anyway. The cleanup takes much longer than the 10 seconds for
 * which the Server first leases it.
 */
async function cleansUpOnce(seconds: number): Promise<void> {
  const queue = unique('cleanup');
  const starts = [0, 0];
  let stopped: unknown;
  let running = (): void => undefined;
  const started = new Promise<void>((resolve) => {
    running = resolve;
  });
  const activity = implementActivity(work, async (context, index, duration) => {
    starts[index] = (starts[index] as number) + 1;
    running();
    for (const end = Date.now() + duration * 1000; Date.now() < end && !context.signal.aborted; ) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    stopped ??= context.signal.reason;
    return index;
  });
  await withWorker({ taskQueue: queue, workflows: [cancelled], activities: [activity] }, async () => {
    await registered(queue);
    await start(queue, cancelled.name, queue, [seconds]);
    await started;
    await client().handle(queue).cancel('no longer wanted');
    const description = await closed(queue, (seconds + 60) * 1000);
    assert.deepEqual([description['status'], description['closed_reason']], ['cancelled', 'cancelled']);
  });
  assert.deepEqual(starts, [1, 1]);
  assert.ok(stopped instanceof ActivityStopped && stopped.reason === 'cancelled', String(stopped));
}

/** An activity that has to send heartbeats and sends none: the worker's own renewals don't count. */
async function timesOutWithoutHeartbeats(): Promise<void> {
  const queue = unique('silent');
  const silent = defineActivity<[], void>('running.silent', { heartbeatTimeout: 5, retryPolicy: { maxAttempts: 1 } });
  const waits = defineWorkflow('running.waits', async (ctx) => {
    try {
      await ctx.activity(silent);
      return 'done';
    } catch (error) {
      return error instanceof ActivityFailure ? error.timeoutKind : String(error);
    }
  });
  const activity = implementActivity(silent, async (context) => {
    for (const end = Date.now() + 60_000; Date.now() < end && !context.signal.aborted; ) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  });
  await withWorker({ taskQueue: queue, workflows: [waits], activities: [activity] }, async () => {
    await registered(queue);
    await start(queue, waits.name, queue, []);
    assert.equal((await closed(queue, 50_000))['status'], 'completed');
    assert.equal(await client().handle(queue).result(), 'heartbeat');
  });
}

describe('Running activities', { skip, concurrency: true }, () => {
  test('an activity that spans several worker heartbeats runs once', async () => {
    await eachRunsOnce(1, 35);
  });

  test('short activities running at a worker heartbeat run once', async () => {
    await eachRunsOnce(10, 2.5);
  });

  test('an activity runs once while the worker cannot reach the Server for longer than the staleness window', async () => {
    let cut: AbortSignal | null = null;
    const fetchThroughOutage: NonNullable<WorkerOptions['fetch']> = async (url, init) => {
      if (cut !== null && !cut.aborted) {
        throw new TypeError('fetch failed');
      }
      return fetch(url, init);
    };
    await eachRunsOnce(1, 60, { fetch: fetchThroughOutage, pollTimeoutSeconds: 1 }, () => {
      cut = AbortSignal.timeout(40_000);
    });
  });

  test('an activity runs once when another worker supersedes its worker during an outage', async () => {
    await supersededDuringOutage(75);
  });

  test('a cleanup that takes longer than its first lease runs once', async () => {
    await cleansUpOnce(35);
  });

  test('an activity that sends no heartbeats still exceeds its heartbeat timeout', async () => {
    await timesOutWithoutHeartbeats();
  });

  test('a worker whose id another one takes finishes its activity and stops', async () => {
    await sharedWorkerId();
  });
});
