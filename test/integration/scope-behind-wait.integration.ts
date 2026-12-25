// A workflow starts a wait and opens a scope, or runs a local activity, while
// the wait is open (sdk-typescript#224, sdk-rust#728).

import assert from 'node:assert/strict';
import { before, describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, fromEnvelope, implementActivity, replay, type WorkflowContext } from '../../src/index.ts';
import { client, control, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

const prepare = defineActivity<[], string>('behind.prepare');
const slow = defineActivity<[], string>('behind.slow');
const approve = defineSignal<[]>('behind.approve');
const deny = defineSignal<[]>('behind.deny');
const ready = defineSignal<[]>('behind.ready');

let supported = false;
before(async () => {
  if (skip === false) {
    supported = /"checkpoint_waits":true/.test(JSON.stringify(await control().request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' })));
  }
});

const waits: Record<string, (ctx: WorkflowContext, state: { ready: boolean }) => PromiseLike<unknown>> = {
  signal: (ctx) => ctx.waitForSignal(approve),
  'signal with a time limit': (ctx) => ctx.waitForSignal(approve, { timeout: 60 }),
  race: (ctx) => ctx.race({ yes: ctx.waitForSignal(approve), no: ctx.waitForSignal(deny) }),
  condition: (ctx, state) => ctx.condition('ready', () => state.ready),
};

const flow = defineWorkflow(
  'behind.flow',
  async (ctx, wait: string, then: string): Promise<string> => {
    const state = { ready: false };
    ctx.setSignalHandler(ready, () => {
      state.ready = true;
    });
    const waiting = (waits[wait] as (typeof waits)[string])(ctx, state);
    const step =
      then === 'local activity'
        ? await ctx.localActivity(prepare)
        : await ctx.cancellationScope(async (scope) => {
            const first = await scope.activity(prepare);
            return `${first}, ${await scope.activity(slow)}`;
          });
    await waiting;
    return step;
  },
  { signals: [approve, deny, ready] },
);

const activities = [
  implementActivity(prepare, async () => 'prepared'),
  implementActivity(slow, async () => {
    await new Promise((resolve) => setTimeout(resolve, 500));
    return 'done';
  }),
];

describe('a scope or a local activity behind an open wait', { skip, concurrency: 8 }, () => {
  for (const wait of Object.keys(waits)) {
    for (const then of ['scope', 'local activity']) {
      for (const when of ['early', 'late', 'cancelled'] as const) {
        for (const stickyCacheSize of [100, 0]) {
          test(`${wait}, ${then}, ${when}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async (t) => {
            if (!supported) {
              t.skip('the Server opens no wait in a checkpoint');
              return;
            }
            const taskQueue = unique('behind');
            await withWorker({ taskQueue, workflows: [flow], activities, stickyCacheSize }, async () => {
              const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [wait, then] });
              const events = () => history(taskQueue, String(handle.runId));
              const opened = wait === 'condition' ? 'ConditionWaitOpened' : 'SignalWaitOpened';
              await eventually(async () => eventTypes(await events()).includes(opened) || undefined);
              if (when !== 'early') {
                await eventually(async () => eventTypes(await events()).filter((type) => type === 'ActivityCompleted').length >= (then === 'scope' ? 2 : 1) || undefined);
                await new Promise((resolve) => setTimeout(resolve, 300));
              }
              if (when === 'cancelled') {
                await handle.cancel('stop');
              } else {
                await handle.signal(wait === 'condition' ? ready : approve);
              }
              const closed = await eventually(async () => {
                const described = await handle.describe();
                return described.isTerminal ? described : undefined;
              }).catch(async () => assert.fail(`the run is still open: ${eventTypes(await events()).join()}`));
              assert.equal(closed.status, when === 'cancelled' ? 'cancelled' : 'completed');
              const recorded = await events();
              const types = eventTypes(recorded);
              if (then === 'scope') {
                assert.ok(types.indexOf(opened) < types.indexOf('CancellationScopeOpened'), types.join());
              }
              const again = await replay(flow, recorded as never, { decodePayload: (payload) => fromEnvelope(payload) });
              assert.notEqual(again.outcome, 'open', JSON.stringify(again));
            });
          });
        }
      }
    }
  }
});
