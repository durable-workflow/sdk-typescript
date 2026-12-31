// The run is cancelled while a local activity runs. An activity that ends by
// itself keeps its outcome, and the workflow's next call is cancelled. One that
// stops for the cancellation has no outcome, and its own call is cancelled.
// After a short one the worker may not know of the cancellation yet: what it
// still starts runs once, and the workflow's next wait is cancelled.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineWorkflow, fromEnvelope, type HistoryEvent, implementActivity, replay, type WorkflowContext } from '../../src/index.ts';
import { client, history, skip, unique, withWorker } from './support.ts';

const work = defineActivity<[string], string>('it.local-cancel.work');
const failing = defineActivity<[], string>('it.local-cancel.failing', { retryPolicy: { maxAttempts: 5, backoffSeconds: [60] } });
const clean = defineActivity<[string], string>('it.local-cancel.clean');
const child = defineWorkflow('it.local-cancel.child', async (ctx) => ctx.sleep(600));

const next: Record<string, (ctx: WorkflowContext) => PromiseLike<unknown>> = {
  'a timer': (ctx) => ctx.sleep(600),
  'a condition': (ctx) => ctx.condition('never', () => false),
  'an activity': (ctx) => ctx.activity(work, 'next'),
  'a child workflow': (ctx) => ctx.child(child),
  'another local activity': (ctx) => ctx.localActivity(work, 'next'),
  'a side effect and a local activity': async (ctx) => {
    await ctx.sideEffect(() => 1);
    await ctx.localActivity(work, 'next');
  },
  'another local activity and a timer': async (ctx) => {
    await ctx.localActivity(work, 'next');
    await ctx.sleep(600);
  },
  'a race': (ctx) => ctx.race({ never: ctx.condition('never', () => false), late: ctx.sleep(600) }),
  'a cancellation scope': (ctx) => ctx.cancellationScope((scope) => scope.sleep(600)),
};

const flow = defineWorkflow('it.local-cancel.flow', async (ctx, first: string, then: string) => {
  let at = 'the activity';
  try {
    const call = () => (first === 'failing' ? ctx.localActivity(failing) : ctx.localActivity(work, first));
    await (first === 'shielded' ? ctx.cancellationShield(call) : call());
    at = 'the next call';
    await (next[then] as (typeof next)[string])(ctx);
  } catch (error) {
    if (error instanceof CancelledError) {
      await ctx.cancellationShield(() => ctx.activity(clean, at));
    }
    throw error;
  }
});

/** Cancels the run once its first local activity has begun. Returns what ran, in order, and the local activities in history. */
async function cancelledDuring(first: string, then: string, cache: boolean): Promise<{ ran: string[]; recorded: string[] }> {
  const taskQueue = unique('local-cancel');
  const ran: string[] = [];
  let begun!: () => void;
  const running = new Promise<void>((resolve) => {
    begun = resolve;
  });
  let requested!: () => void;
  const cancelled = new Promise<void>((resolve) => {
    requested = resolve;
  });
  const activities = [
    implementActivity(work, async (ctx, name) => {
      ran.push(name);
      begun();
      if (name === 'shielded') {
        await new Promise((resolve) => setTimeout(resolve, 2500));
        assert.equal(ctx.signal.aborted, false);
      } else if (name === 'short') {
        await cancelled;
      } else if (name !== 'next') {
        await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve));
      }
      if (name === 'stops') {
        throw ctx.signal.reason;
      }
      return name;
    }),
    implementActivity(failing, async () => {
      ran.push('failing');
      begun();
      throw new Error('busy');
    }),
    implementActivity(clean, async (_ctx, at) => {
      ran.push(`clean after ${at}`);
      return 'clean';
    }),
  ];
  return withWorker({ taskQueue, workflows: [flow, child], activities, ...(cache ? {} : { stickyCacheSize: 0 }) }, async () => {
    const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [first, then] });
    await running;
    const from = performance.now();
    await handle.cancel('stop', { cleanupTimeoutSeconds: 40 });
    requested();
    await assert.rejects(handle.result());
    assert.ok(performance.now() - from < 15_000, 'the cancellation had to wait for a deadline');
    const events = await history(taskQueue, String(handle.runId));
    assert.equal(events.at(-1)?.event_type, 'WorkflowCancelled');
    const replayed = await replay(flow, (await handle.history()) as unknown as HistoryEvent[], { decodePayload: (payload) => fromEnvelope(payload) });
    assert.equal(replayed.outcome, 'failed', JSON.stringify(replayed));
    const recorded = events.filter((event) => event.event_type === 'ActivityScheduled' && event.payload['execution_mode'] === 'local').map((event) => String(event.payload['activity_type']));
    return { ran, recorded };
  });
}

describe('a run cancelled while a local activity runs', { skip }, () => {
  for (const cache of [true, false]) {
    const how = cache ? '' : ', replayed in every task';
    for (const then of Object.keys(next)) {
      test(`it ends by itself, then ${then}${how}`, { timeout: 60_000 }, async () => {
        assert.deepEqual(await cancelledDuring('ends', then, cache), { ran: ['ends', 'clean after the next call'], recorded: ['it.local-cancel.work'] });
      });
    }
    for (const then of ['a timer', 'a condition', 'an activity', 'a child workflow', 'another local activity and a timer', 'a race', 'a cancellation scope']) {
      test(`it is short, then ${then}${how}`, { timeout: 60_000 }, async () => {
        const { ran, recorded } = await cancelledDuring('short', then, cache);
        // On a slow machine the next renewal is due before the other activity, which then doesn't start.
        const more = then.startsWith('another') && ran.includes('next') ? ['next'] : [];
        assert.deepEqual({ ran, recorded }, { ran: ['short', ...more, 'clean after the next call'], recorded: ['short', ...more].map(() => 'it.local-cancel.work') });
      });
    }
    test(`it stops for the cancellation${how}`, { timeout: 60_000 }, async () => {
      assert.deepEqual(await cancelledDuring('stops', 'a timer', cache), { ran: ['stops', 'clean after the activity'], recorded: [] });
    });
    test(`it runs in a shield${how}`, { timeout: 60_000 }, async () => {
      assert.deepEqual(await cancelledDuring('shielded', 'a timer', cache), { ran: ['shielded', 'clean after the next call'], recorded: ['it.local-cancel.work'] });
    });
    test(`it waits for its next attempt${how}`, { timeout: 60_000 }, async () => {
      assert.deepEqual(await cancelledDuring('failing', 'a timer', cache), { ran: ['failing', 'clean after the activity'], recorded: [] });
    });
  }
});
