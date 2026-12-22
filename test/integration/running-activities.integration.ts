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

/** Runs a 6-second activity while two workers share an id; the older one stops after `overlapMs`. Counts registrations. */
async function sharedWorkerId(overlapMs: number): Promise<{ registrations: number; status: unknown }> {
  const queue = unique('shared');
  let registrations = 0;
  const logger = { info: (message: string): void => void (registrations += message === 'worker registered' ? 1 : 0) };
  const activity = implementActivity(work, async (_context, index, duration) => {
    await new Promise((resolve) => setTimeout(resolve, duration * 1000));
    return index;
  });
  const options = { taskQueue: queue, workerId: queue, workflows: [sequence], activities: [activity], pollTimeoutSeconds: 30, logger };
  let status: unknown;
  await withWorker(options, async (older) => {
    await registered(queue);
    await withWorker(options, async () => {
      await start(queue, sequence.name, queue, [1, 6]);
      await new Promise((resolve) => setTimeout(resolve, overlapMs));
      older.shutdown();
      status = (await closed(queue, 60_000))['status'];
    });
  });
  return { registrations, status };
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

  test('two live workers on one worker id take turns instead of replacing each other in a loop', async () => {
    const { registrations, status } = await sharedWorkerId(30_000);
    assert.equal(status, 'completed');
    assert.ok(registrations <= 14, `${registrations} registrations`);
  });

  test('a run completes when a new worker takes the id of one that stops a little later', async () => {
    const { registrations, status } = await sharedWorkerId(5_000);
    assert.equal(status, 'completed');
    assert.ok(registrations <= 10, `${registrations} registrations`);
  });
});
