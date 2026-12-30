// A scope is cancelled while its steps run and the workflow waits somewhere
// else, or in nothing at all. The steps stop, and the workflow goes on.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineUpdate, defineWorkflow, implementActivity, type ScopeContext } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { client, eventually, eventTypes, failedTasks, history, registered, skip, unique, withWorker } from './support.ts';

const slow = defineActivity<[string], string>('left.slow', { heartbeatTimeout: 30, retryPolicy: { maxAttempts: 1 } });
const quick = defineActivity<[], string>('left.quick');
const stop = defineSignal<[]>('left.stop');
const cut = defineUpdate<[], string>('left.cut');

/** Takes three seconds to stop. */
const child = defineWorkflow('left.child', async (ctx) => {
  try {
    await ctx.sleep(600);
  } finally {
    await ctx.cancellationShield(() => ctx.sleep(3));
  }
});

const steps: Record<string, (scope: ScopeContext) => { ignore(): unknown }[]> = {
  activity: (scope) => [scope.activity(slow, 'a')],
  child: (scope) => [scope.child(child, { cancellationPolicy: 'wait_cancellation_completed' })],
  group: (scope) => [scope.all([scope.activity(slow, 'a'), scope.activity(slow, 'b')])],
  race: (scope) => [scope.race({ work: scope.activity(slow, 'a'), limit: scope.sleep(600) })],
  several: (scope) => [scope.sleep(600), scope.activity(slow, 'a'), scope.child(child)],
};

const flow = defineWorkflow(
  'left.flow',
  async (ctx, kind: string, by: string): Promise<string> => {
    let scope: ScopeContext | undefined;
    ctx.setSignalHandler(stop, () => scope?.cancel('by a signal'));
    ctx.setUpdateHandler(cut, () => {
      scope?.cancel('by an update');
      return 'ok';
    });
    await ctx.cancellationScope(async (inner) => {
      scope = inner;
      for (const step of (steps[kind] as (typeof steps)[string])(inner)) {
        void step.ignore();
      }
      await ctx.sleep(1);
      if (by === 'itself') {
        inner.cancel('by itself');
      }
    });
    await ctx.sleep(6);
    return await ctx.activity(quick);
  },
  { signals: [stop], updates: [cut] },
);

/** Uses up the task that the Server offers for the delivery, makes a step, and then waits for the step that runs. */
const shielded = defineWorkflow('left.shielded', async (ctx, kind: string, next: string): Promise<unknown[]> => {
  let open: PromiseLike<unknown> | undefined;
  const scope = await ctx.cancellationScope(async (inner) => {
    open = kind === 'child' ? inner.child(child) : inner.activity(slow, 'a');
    return inner;
  });
  await ctx.sleep(1);
  scope.cancel('enough');
  await ctx.cancellationShield(() => ctx.sleep(1));
  const made = next === 'local activity' ? await ctx.localActivity(quick) : await ctx.sideEffect(() => 'noted');
  const seen = await Promise.resolve(open).catch((error: unknown) => (error as Error).name);
  return [made, seen, await ctx.activity(quick)];
});

/** The outer scope is cancelled while the inner one still waits for its child to stop. */
const nested = defineWorkflow(
  'left.nested',
  async (ctx, waits: boolean): Promise<string[]> => {
    const seen: string[] = [];
    await ctx
      .cancellationScope(async (outer) => {
        await outer.cancellationScope(async (inner) => {
          void inner.child(child, { cancellationPolicy: 'wait_cancellation_completed' }).ignore();
          await ctx.sleep(1);
          inner.cancel('the inner one');
        });
        seen.push(await outer.activity(quick));
        void outer.activity(slow, 'a').ignore();
        await ctx.sleep(1);
        outer.cancel('the outer one');
        if (waits) {
          await outer.sleep(600);
        }
      })
      .catch((error: unknown) => seen.push((error as Error).name));
    await ctx.sleep(4);
    return [...seen, await ctx.activity(quick)];
  },
);

describe('the steps of a cancelled scope that the workflow does not wait for', { skip, concurrency: 8 }, () => {
  for (const kind of Object.keys(steps)) {
    for (const by of ['itself', 'signal', 'update']) {
      for (const stickyCacheSize of [100, 0]) {
        test(`${kind}, cancelled by ${by}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
          const taskQueue = unique('left');
          const ended: string[] = [];
          const activities = [
            implementActivity(quick, async () => 'went on'),
            implementActivity(slow, async (ctx, name) => {
              for (let beat = 0; beat < 100 && !ctx.signal.aborted; beat++) {
                await ctx.heartbeat().catch(() => undefined);
                await new Promise((resolve) => setTimeout(resolve, 200));
              }
              ended.push(ctx.signal.aborted ? `${name} stopped` : `${name} ran to its end`);
              ctx.signal.throwIfAborted();
              return name;
            }),
          ];
          const { failed, logger } = failedTasks();
          await withWorker({ taskQueue, workflows: [flow, child], activities, stickyCacheSize, logger }, async () => {
            await registered(taskQueue);
            const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind, by] });
            const events = async (): ReturnType<typeof history> => history(taskQueue, (await handle.describe()).runId as string);
            if (by !== 'itself') {
              await eventually(async () => (eventTypes(await events()).filter((type) => type === 'TimerFired').length > 0 ? true : undefined));
              await (by === 'signal' ? handle.signal(stop) : handle.update(cut, []));
            }
            assert.equal(await handle.result({ timeoutMs: 45_000 }), 'went on');
            const recorded = await events();
            const types = eventTypes(recorded);
            assert.equal(types.filter((type) => type === 'CancellationScopeDeliveryPrepared').length, 1, types.join(' '));
            assert.ok(types.includes('CancellationScopeDelivered'), types.join(' '));
            assert.equal(types.filter((type) => type === 'ActivityCompleted').length, 1, types.join(' '));
            assert.deepEqual(failed, []);
            assert.ok(ended.every((end) => end.endsWith('stopped')), ended.join(', '));
            const replayed = await replay(flow, recorded.map((event) => ({ ...event, recorded_at: event.timestamp })) as never);
            assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
          });
        });
      }
    }
  }

  for (const kind of ['child', 'activity']) {
    for (const next of ['local activity', 'side effect']) {
      for (const stickyCacheSize of [100, 0]) {
        test(`${kind}, awaited after a shield and a ${next}, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
          const taskQueue = unique('left');
          let ran = 0;
          const { failed, logger } = failedTasks();
          const activities = [
            implementActivity(quick, async () => {
              ran++;
              return 'went on';
            }),
            implementActivity(slow, async (ctx) => {
              while (!ctx.signal.aborted) {
                await ctx.heartbeat().catch(() => undefined);
                await new Promise((resolve) => setTimeout(resolve, 200));
              }
              throw ctx.signal.reason;
            }),
          ];
          await withWorker({ taskQueue, workflows: [shielded, child], activities, stickyCacheSize, logger }, async () => {
            await registered(taskQueue);
            const handle = await client().start(shielded, { workflowId: taskQueue, taskQueue, args: [kind, next] });
            const made = next === 'local activity' ? 'went on' : 'noted';
            assert.deepEqual(await handle.result({ timeoutMs: 20_000 }), [made, 'CancelledError', 'went on']);
            assert.equal(ran, next === 'local activity' ? 2 : 1);
            assert.deepEqual(failed, []);
            const recorded = await history(taskQueue, (await handle.describe()).runId as string);
            const replayed = await replay(shielded, recorded.map((event) => ({ ...event, recorded_at: event.timestamp })) as never);
            assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
          });
        });
      }
    }
  }

  for (const waits of [true, false]) {
    for (const stickyCacheSize of [100, 0]) {
      test(`two scopes, one in the other, ${waits ? 'with' : 'without'} a wait, sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('left');
        const { failed, logger } = failedTasks();
        const activities = [
          implementActivity(quick, async () => 'went on'),
          implementActivity(slow, async (ctx) => {
            while (!ctx.signal.aborted) {
              await ctx.heartbeat().catch(() => undefined);
              await new Promise((resolve) => setTimeout(resolve, 200));
            }
            throw ctx.signal.reason;
          }),
        ];
        await withWorker({ taskQueue, workflows: [nested, child], activities, stickyCacheSize, logger }, async () => {
          await registered(taskQueue);
          const handle = await client().start(nested, { workflowId: taskQueue, taskQueue, args: [waits] });
          assert.deepEqual(await handle.result({ timeoutMs: 45_000 }), ['went on', ...(waits ? ['CancelledError'] : []), 'went on']);
          const recorded = await history(taskQueue, (await handle.describe()).runId as string);
          const types = eventTypes(recorded);
          assert.equal(types.filter((type) => type === 'CancellationScopeDelivered').length, 2, types.join(' '));
          assert.deepEqual(failed, []);
          const replayed = await replay(nested, recorded.map((event) => ({ ...event, recorded_at: event.timestamp })) as never);
          assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
        });
      });
    }
  }
});
