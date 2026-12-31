// What a heartbeat reports comes back to the next attempt as it was, or
// heartbeat() refuses it before it is sent.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ActivityFailure, defineActivity, defineWorkflow, implementActivity, type HeartbeatOptions } from '../../src/index.ts';
import { client, history, skip, unique, withWorker } from './support.ts';

const itself: Record<string, unknown> = {};
itself['me'] = itself;

const refused: Record<string, unknown> = {
  'a function': () => 1,
  NaN: Number.NaN,
  'a bigint': 1n,
  'a Date': new Date(0),
  'a Map': new Map([['a', 1]]),
  bytes: new Uint8Array([1]),
  'an object that contains itself': itself,
  '1,100 levels': Array.from({ length: 1_100 }).reduce((inner) => [inner], null),
};

const beat = defineActivity<[], string>('it.heartbeat-values.beat');

const run = async (work: Parameters<typeof implementActivity<[], string>>[1], local = false): Promise<{ result: unknown; events: string[] }> => {
  const id = unique('heartbeat-values');
  const flow = defineWorkflow('it.heartbeat-values', async (ctx) => {
    try {
      return await (local ? ctx.localActivity(beat) : ctx.activity(beat));
    } catch (error) {
      return error instanceof ActivityFailure ? { type: error.failureType, message: error.message } : String(error);
    }
  });
  return withWorker({ taskQueue: id, workflows: [flow], activities: [implementActivity(beat, work)] }, async () => {
    const handle = await client().start(flow, { workflowId: id, taskQueue: id });
    const result = await handle.result({ timeoutMs: 20_000 });
    return { result, events: (await history(id, handle.runId as string)).map((event) => event.event_type) };
  });
};

describe('the values of a heartbeat', { skip }, () => {
  for (const local of [false, true]) {
    const kind = local ? 'a local activity' : 'an activity';
    for (const [name, value] of Object.entries(refused)) {
      test(`${name} fails ${kind} for good, and its code runs once`, { timeout: 40_000 }, async () => {
        let ran = 0;
        const { result, events } = await run(async (ctx) => {
          ran += 1;
          await ctx.heartbeat({ details: { value } });
          return 'sent';
        }, local);
        assert.equal((result as { type: string }).type, 'ActivityCodecError', JSON.stringify(result));
        assert.equal(ran, 1);
        assert.ok(!events.includes('ActivityHeartbeatRecorded') && !events.includes('ActivityRetryScheduled'), events.join(' '));
      });
    }

    test(`${kind} that catches the error goes on`, { timeout: 40_000 }, async () => {
      const { result, events } = await run(async (ctx) => {
        await ctx.heartbeat({ details: { row: 1 } });
        await assert.rejects(ctx.heartbeat({ details: { row: Number.NaN } }));
        return 'done';
      }, local);
      assert.equal(result, 'done');
      assert.equal(events.filter((type) => type === 'ActivityHeartbeatRecorded').length, 1);
    });
  }

  const lists: HeartbeatOptions['details'][] = [{ 'row 1/2': 1.5, 7: 'x'.repeat(400), deep: [[{ a: null, b: [true, '€'] }]], none: {}, big: 2 ** 60 }, [1, { a: [] }, 'x']];
  for (const details of lists) {
    test(`the next attempt gets ${Array.isArray(details) ? 'an array' : 'an object'} back as it was, also after a refused heartbeat`, { timeout: 40_000 }, async () => {
      let seen: unknown;
      const { result } = await run(async (ctx) => {
        if (ctx.info.attemptNumber > 1) {
          seen = ctx.lastHeartbeatCheckpoint()?.details();
          return 'done';
        }
        await ctx.heartbeat({ details: details as Record<string, unknown> });
        await assert.rejects(ctx.heartbeat({ details: { row: Number.NaN } }));
        throw new Error('try again');
      });
      assert.equal(result, 'done');
      assert.deepEqual(seen, details);
    });
  }
});
