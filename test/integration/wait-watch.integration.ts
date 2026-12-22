// A mistyped workflow type, activity type or task queue: the client says that
// no worker can take the run's next task.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Client, defineActivity, defineWorkflow, implementActivity, ResultTimeoutError } from '../../src/index.ts';
import { serverToken, serverUrl, skip, unique, withWorker } from './support.ts';

const greet = defineActivity<[], string>('it.watch.greet');
const mistyped = defineActivity<[], string>('it.watch.gret');
const greeter = defineWorkflow('it.watch.greeter', async (ctx, right: boolean) => await ctx.activity(right ? greet : mistyped));
const worker = { workflows: [greeter], activities: [implementActivity(greet, async () => 'hi')] };

function watching(fetching: typeof fetch = fetch) {
  const lines: string[] = [];
  const client = new Client({ endpoint: serverUrl as string, token: serverToken, fetch: fetching, logger: { warn: (message) => lines.push(message) } });
  return { client, lines };
}

describe('a client that waits for a run without a worker', { skip }, () => {
  const wrong = [
    ['workflow type', 'it.watch.greter', '', true, 'runs the workflow type "it.watch.greter" yet; its workers run "it.watch.greeter"'],
    ['activity type', 'it.watch.greeter', '', false, 'runs the activity type "it.watch.gret" yet; its workers run "it.watch.greet"'],
    ['task queue', 'it.watch.greeter', '-x', true, null],
  ] as const;
  for (const [what, type, suffix, right, text] of wrong) {
    test(`names a wrong ${what} after 5 seconds and in the timeout error`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('watch');
      await withWorker({ ...worker, taskQueue }, async () => {
        const { client, lines } = watching();
        const handle = await client.start(type, { workflowId: taskQueue, taskQueue: taskQueue + suffix, args: [right] });
        const seen = text === null ? `no worker polls the task queue "${taskQueue}${suffix}" yet` : `no worker on the task queue "${taskQueue}" ${text}`;
        await assert.rejects(handle.result({ timeoutMs: 7_000 }), (error: unknown) => error instanceof ResultTimeoutError && error.waitingFor === seen && error.message.endsWith(`: ${seen}`));
        assert.deepEqual(lines, [`workflow "${taskQueue}" waits: ${seen}`]);
        await handle.terminate('done');
      });
    });
  }

  test('warns once when the worker starts after 10 seconds, and then returns the result', { timeout: 60_000 }, async () => {
    const taskQueue = unique('watch');
    const { client, lines } = watching();
    const handle = await client.start(greeter, { workflowId: taskQueue, taskQueue, args: [true] });
    const result = handle.result();
    await new Promise((resolve) => setTimeout(resolve, 10_000));
    await withWorker({ ...worker, taskQueue }, async () => assert.equal(await result, 'hi'));
    assert.deepEqual(lines, [`workflow "${taskQueue}" waits: no worker polls the task queue "${taskQueue}" yet`]);
  });

  test('says nothing when the Server refuses to describe the queue', { timeout: 60_000 }, async () => {
    const taskQueue = unique('watch');
    let refused = 0;
    const { client, lines } = watching(async (input, init) => {
      if (String(input).includes('/task-queues/')) {
        refused += 1;
        return new Response('{"reason":"forbidden"}', { status: 403 });
      }
      return fetch(input, init);
    });
    const handle = await client.start(greeter, { workflowId: taskQueue, taskQueue, args: [true] });
    await assert.rejects(handle.result({ timeoutMs: 7_000 }), (error: unknown) => error instanceof ResultTimeoutError && error.waitingFor === null);
    assert.equal(refused, 2);
    assert.deepEqual(lines, []);
    await handle.terminate('done');
  });
});
