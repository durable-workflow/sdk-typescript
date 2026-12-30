// Local activities that the workflow doesn't await at once, against a real
// Native Server: a signal arrives or the run is cancelled while one runs, or
// before. Each run ends, with its cleanup, and a replay of its history goes
// the same way.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { setTimeout as pause } from 'node:timers/promises';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, implementActivity, replay, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { client, registered, skip, unique, withWorker } from './support.ts';

const near = defineActivity<[], string>('it.order.near');
const work = defineActivity<[string], string>('it.order.work');
const poke = defineSignal<[]>('it.order.poke');
const kid = defineWorkflow('it.order.kid', async () => 'kid');

interface Shape {
  readonly run: (ctx: WorkflowContext, did: (what: string) => void) => Promise<unknown>;
  /** What happens while the local activity runs, or before it. */
  readonly happens: 'signal' | 'cancel' | 'cancel before';
  /** The activities that run, in order. */
  readonly ran: string[];
  readonly recorded?: string;
}

const ready = (ctx: WorkflowContext) => ctx.condition('ready', () => true);

const shapes: Record<string, Shape> = {
  'a true condition behind it in Promise.all, and a signal': {
    happens: 'signal',
    ran: ['near', 'near first'],
    run: async (ctx, did) => {
      let first = '';
      await Promise.all([ctx.localActivity(near).then(() => (first ||= 'near')), ready(ctx).then(() => (first ||= 'ready'))]);
      did(await ctx.activity(work, `${first} first`));
    },
  },
  'a true condition behind it in Promise.all, and a cancellation': {
    happens: 'cancel',
    ran: ['near', 'cleanup'],
    run: async (ctx) => {
      await Promise.all([ctx.localActivity(near), ready(ctx)]);
      await ctx.sleep(600);
    },
  },
  'a true condition that is awaited before it, and a cancellation': {
    happens: 'cancel',
    ran: ['near', 'cleanup'],
    run: async (ctx) => {
      const started = ctx.localActivity(near);
      await ready(ctx);
      await started;
      await ctx.sleep(600);
    },
  },
  'a child behind it and the end of the workflow, and a cancellation': {
    happens: 'cancel',
    ran: ['near'],
    recorded: 'ChildWorkflowScheduled',
    run: async (ctx) => {
      ctx.localActivity(near).ignore();
      ctx.child(kid, { parentClosePolicy: 'abandon' }).ignore();
    },
  },
  'a step that a shield started before it, in a cancelled run': {
    happens: 'cancel before',
    ran: ['near', 'cleanup'],
    run: async (ctx) => {
      const started = await ctx.cancellationShield(async () => {
        await ctx.sleep(3);
        const timer = ctx.sleep(600);
        timer.ignore();
        await ctx.localActivity(near);
        return { timer };
      });
      await started.timer;
    },
  },
  'a true condition beside it, in a cancelled run': {
    happens: 'cancel before',
    ran: ['cleanup'],
    run: async (ctx) => {
      await ctx.cancellationShield(() => ctx.sleep(3));
      await Promise.all([ctx.localActivity(near), ready(ctx)]);
    },
  },
};

const flow = defineWorkflow(
  'it.order.flow',
  async (ctx, name: string) => {
    const did: string[] = [];
    try {
      await (shapes[name] as Shape).run(ctx, (what) => did.push(what));
    } catch (error) {
      if (error instanceof CancelledError) {
        await ctx.activity(work, 'cleanup');
      }
      throw error;
    }
    return did;
  },
  { signals: [poke] },
);

describe('local activities beside other steps against a real Native Server', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    for (const [name, shape] of Object.entries(shapes)) {
      test(`${name} (${stickyCacheSize === 0 ? 'every task cold' : 'warm'})`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('ts-it-order');
        const ran: string[] = [];
        let runs: () => void;
        const running = new Promise<void>((resolve) => {
          runs = resolve;
        });
        const activities = [
          implementActivity(near, async () => {
            ran.push('near');
            runs();
            await pause(1500);
            return 'near';
          }),
          implementActivity(work, async (_ctx, what) => {
            ran.push(what);
            return what;
          }),
        ];
        await withWorker({ taskQueue, workflows: [flow, kid], activities, stickyCacheSize }, async () => {
          await registered(taskQueue);
          const handle = await client().start(flow, { workflowId: unique('order'), taskQueue, args: [name] });
          await (shape.happens === 'cancel before' ? pause(1000) : running);
          await (shape.happens === 'signal' ? handle.signal(poke) : handle.cancel('stop'));
          await handle.result({ signal: AbortSignal.timeout(40_000) }).catch(() => undefined);
          const { status } = await handle.describe();
          assert.ok(status === 'completed' || (shape.happens !== 'signal' && status === 'cancelled'), `the run is ${String(status)}`);
          assert.deepEqual(ran, shape.ran);
          const events = (await handle.history()) as unknown as HistoryEvent[];
          assert.ok(shape.recorded === undefined || events.some(({ event_type }) => event_type === shape.recorded), `history has no ${String(shape.recorded)}`);
          const again = await replay(flow as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { input: [name], decodePayload: (payload) => fromEnvelope(payload) });
          assert.ok(again.outcome === 'completed' || again.outcome === 'failed', JSON.stringify(again));
        });
      });
    }
  }
});
