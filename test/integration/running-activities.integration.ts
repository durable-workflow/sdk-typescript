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
});
