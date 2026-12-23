// The TypeScript side of the shared command-keys control
// (durable-workflow/.github conformance/command-keys): the Server answers a
// command and the answer is lost. Sent again under the same key, the command
// counts once and returns the first outcome.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Client, defineSignal, defineUpdate, defineWorkflow, ServerError, TransportError } from '../../src/index.ts';
import { history, registered, serverToken, serverUrl, skip, unique, withWorker } from './support.ts';

const add = defineSignal<[amount: number]>('add');
const raise = defineUpdate<[amount: number], number>('raise');
const finish = defineSignal<[]>('finish');
const counter = defineWorkflow(
  'keys.counter',
  async (ctx) => {
    let total = 0;
    ctx.setSignalHandler(add, (amount) => {
      total += amount;
    });
    ctx.setUpdateHandler(raise, (amount) => {
      total += amount;
      return total;
    });
    await ctx.waitForSignal(finish);
    return total;
  },
  { signals: [add, finish], updates: [raise] },
);

/** A client that loses the complete answer to the next request whose path ends with `lose`. */
function losing(): { subject: Client; lose: (suffix: string) => void; lost: number[] } {
  let armed: string | null = null;
  const lost: number[] = [];
  const subject = new Client({
    endpoint: serverUrl as string,
    token: serverToken,
    fetch: async (url, init) => {
      const answer = await fetch(url, init);
      if (armed === null || init?.method !== 'POST' || !new URL(String(url)).pathname.endsWith(armed)) {
        return answer;
      }
      armed = null;
      await answer.arrayBuffer();
      lost.push(answer.status);
      throw new TypeError('fetch failed');
    },
  });
  return { subject, lose: (suffix) => void (armed = suffix), lost };
}

describe('a command whose answer was lost', { skip }, () => {
  test('counts once when it is sent again under its key', async () => {
    const taskQueue = unique('ts-it-keys');
    await withWorker({ taskQueue, workflows: [counter] }, async () => {
      await registered(taskQueue);
      const { subject, lose, lost } = losing();
      const workflowId = unique('keys');
      const start = { workflowId, taskQueue, args: [] as [], signalArgs: [1] as [number], requestId: 'start-1' };

      lose(`/signal-with-start/${add.name}`);
      await assert.rejects(subject.signalWithStart(counter, add, start), TransportError);
      const { handle, receipt } = await subject.signalWithStart(counter, add, start);
      assert.equal(receipt.requestId, 'start-1');

      lose(`/signal/${add.name}`);
      await assert.rejects(handle.signalWithOptions(add, [10], { requestId: 'signal-1' }), TransportError);
      const signalled = await handle.signalWithOptions(add, [10], { requestId: 'signal-1' });
      assert.equal(signalled.requestId, 'signal-1');

      lose(`/update/${raise.name}`);
      await assert.rejects(handle.update(raise, [100], { requestId: 'update-1' }), TransportError);
      assert.equal(await handle.update(raise, [100], { requestId: 'update-1' }), 111);

      // The same key for something else is refused.
      await assert.rejects(handle.signalWithOptions(add, [11], { requestId: 'signal-1' }), (error: unknown) => error instanceof ServerError && error.status === 409 && error.reason === 'request_id_conflict');

      assert.ok(lost.length === 3 && lost.every((status) => status >= 200 && status < 300), String(lost));
      await handle.signal(finish);
      assert.equal(await handle.result({ timeoutMs: 30_000 }), 111);
      const events = await history(workflowId, handle.runId as string);
      assert.equal(events.filter((event) => event.event_type === 'SignalReceived' && event.payload['signal_name'] === add.name).length, 2);
      assert.equal(events.filter((event) => event.event_type === 'UpdateAccepted').length, 1);
    });
  });

  test('a start sent again finds the run it started, by its workflow id', async () => {
    const taskQueue = unique('ts-it-keys');
    const { subject, lose, lost } = losing();
    const options = { workflowId: unique('keys'), taskQueue, args: [] as [] };
    lose('/workflows');
    await assert.rejects(subject.start(counter, options), TransportError);
    assert.deepEqual(lost.map((status) => status < 300), [true]);
    await assert.rejects(subject.start(counter, options), (error: unknown) => error instanceof ServerError && error.status === 409);
    const again = await subject.start(counter, { ...options, duplicatePolicy: 'use-existing' });
    const { runNumber, runId } = await subject.handle(options.workflowId).describe();
    assert.equal(again.runId, runId);
    assert.equal(runNumber, 1);
    await again.terminate();
  });
});
