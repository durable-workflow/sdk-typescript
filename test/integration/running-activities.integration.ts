// A worker must never start an activity again that it is still running. On a
// real Server a registration puts the worker's running activities back in the
// queue, so each case counts the starts. The Server asks for a heartbeat
// every 10 seconds and calls a worker stale after 30.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivityStopped, defineActivity, defineWorkflow, implementActivity, type WorkerOptions } from '../../src/index.ts';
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
  const stops: unknown[] = [];
  const reported: string[] = [];
  const logger = {
    info: (message: string): void => void (registrations += message === 'worker registered' ? 1 : 0),
    warn: (message: string): void => void reported.push(message),
  };
  const activity = implementActivity(work, async (context, index, duration) => {
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, duration * 1000);
      context.signal.addEventListener('abort', () => {
        clearTimeout(timer);
        stops.push((context.signal.reason as ActivityStopped).reason);
        resolve();
      });
    });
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
  assert.equal(stops[0], 'lease_lost', 'the replaced worker stops its activity');
  assert.ok(reported.some((message) => message.startsWith('activity outcome dropped')));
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

  test('two live workers on one worker id wait longer each time they replace each other', async () => {
    await sharedWorkerId(40_000);
  });

  test('a run completes when a new worker takes the id of one that stops a little later', async () => {
    await sharedWorkerId(5_000);
  });
});
