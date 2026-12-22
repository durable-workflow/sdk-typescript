// A worker must never start an activity again that it is still running. On a
// real Server a registration puts the worker's running activities back in the
// queue, so each case counts the starts. The Server asks for a heartbeat
// every 10 seconds and calls a worker stale after 30.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity, type WorkerOptions } from '../../src/index.ts';
import { client, closed, registered, skip, start, unique, withWorker } from './support.ts';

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
 * Starts a 6-second activity on one worker, then a second worker with the
 * same id. The older worker stops `overlapMs` later.
 */
async function sharedWorkerId(overlapMs: number): Promise<void> {
  const queue = unique('shared');
  let registrations = 0;
  const warnings: string[] = [];
  const logger = {
    info: (message: string): void => void (registrations += message === 'worker registered' ? 1 : 0),
    warn: (message: string): void => void warnings.push(message),
  };
  let starts = 0;
  const activity = implementActivity(work, async (_context, index, duration) => {
    starts++;
    await new Promise((resolve) => setTimeout(resolve, duration * 1000));
    return index;
  });
  let running = (): void => undefined;
  const started = new Promise<void>((resolve) => {
    running = resolve;
  });
  const first = implementActivity(work, (context, index, duration) => {
    running();
    return activity.run(context, index, duration);
  });
  const options = { taskQueue: queue, workerId: queue, workflows: [sequence], activities: [activity], pollTimeoutSeconds: 30, logger };
  await withWorker({ ...options, activities: [first] }, async (older) => {
    await registered(queue);
    await start(queue, sequence.name, queue, [1, 6]);
    await started;
    await withWorker(options, async () => {
      await new Promise((resolve) => setTimeout(resolve, overlapMs));
      older.shutdown();
      const description = await closed(queue, 90_000);
      assert.equal(description['status'], 'completed');
      assert.equal(await client().handle(queue).result(), 1);
    });
  });
  assert.ok(registrations <= 14, `${registrations} registrations`);
  // Server 3.75.0 and later take the replaced worker's result. Before, the
  // Server refused it, the worker says so, and the activity starts again.
  const refused = warnings.some((message) => message.startsWith("activity complete was refused: this worker's registration was replaced"));
  assert.ok(refused ? starts > 1 : starts === 1, `${starts} starts, ${warnings.join('; ')}`);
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

  test('two live workers on one worker id wait longer each time they replace each other', async () => {
    await sharedWorkerId(40_000);
  });

  test('a run completes when a new worker takes the id of one that stops a little later', async () => {
    await sharedWorkerId(5_000);
  });
});
