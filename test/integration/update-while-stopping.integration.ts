// A scope is cancelled and waits for its child to stop. Meanwhile an update
// cancels the scope around it, and another one cancels nothing.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineUpdate, defineWorkflow, fromEnvelope, type HistoryEvent, replay, type ScopeContext, type WorkflowDefinition } from '../../src/index.ts';
import { client, eventually, failedTasks, history, registered, skip, unique, withWorker } from './support.ts';

const cancelOuter = defineUpdate<[], string>('cancel_outer');
const cancelInner = defineUpdate<[], string>('cancel_inner');
const note = defineUpdate<[string], string>('note');

const cancelled = (error: unknown): void => {
  if (!(error instanceof CancelledError)) {
    throw error;
  }
};

/** Takes three seconds to stop, in tasks of the same worker. */
const child = defineWorkflow('it.stopping.child', async (ctx) => {
  await ctx.sleep(600).catch(cancelled);
  await ctx.cancellationShield(() => ctx.sleep(3));
});

const flow = defineWorkflow(
  'it.stopping.flow',
  async (ctx) => {
    const seen: string[] = [];
    ctx.setUpdateHandler(note, (text) => text);
    await ctx
      .cancellationScope(async (outer) => {
        const scopes: Record<string, ScopeContext> = { outer };
        ctx.setUpdateHandler(cancelOuter, () => {
          scopes['outer']?.cancel('outer');
          return 'asked outer';
        });
        await outer
          .cancellationScope(async (inner) => {
            ctx.setUpdateHandler(cancelInner, () => {
              inner.cancel('inner');
              return 'asked inner';
            });
            await inner.child(child, { cancellationPolicy: 'wait_cancellation_completed' });
          })
          .catch((error: unknown) => {
            cancelled(error);
            seen.push('inner');
          });
        await outer.sleep(600);
      })
      .catch((error: unknown) => {
        cancelled(error);
        seen.push('outer');
      });
    return seen.join(' ');
  },
  { updates: [cancelOuter, cancelInner, note] },
);

const leaves = defineWorkflow(
  'it.stopping.leaves',
  async (ctx) => {
    const { scope } = await ctx.cancellationScope(async (at) => {
      at.child(child, { cancellationPolicy: 'wait_cancellation_completed' }).ignore();
      return { scope: at };
    });
    await ctx.sleep(1);
    scope.cancel('left');
    let seen = '';
    await ctx
      .cancellationScope(async (other) => {
        ctx.setUpdateHandler(cancelOuter, () => {
          other.cancel('other');
          return 'asked other';
        });
        await other.sleep(600);
      })
      .catch((error: unknown) => {
        cancelled(error);
        seen = 'other';
      });
    return seen;
  },
  { updates: [cancelOuter] },
);

describe('updates while a cancelled scope waits for its child to stop', { skip, concurrency: 3 }, () => {
  for (const [name, updates] of Object.entries({
    'one that cancels the scope around it': ['outer'],
    'one that cancels nothing': ['note'],
    'both, in one task or in two': ['outer', 'note'],
    'both, the other way round': ['note', 'outer'],
  })) {
    test(name, { timeout: 60_000 }, async () => {
      const taskQueue = unique('stopping');
      const { failed, logger } = failedTasks();
      await withWorker({ taskQueue, workflows: [flow, child], maxConcurrentWorkflowTasks: 1, logger }, async () => {
        await registered(taskQueue);
        const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
        const events = (): ReturnType<typeof history> => history(taskQueue, String(handle.runId));
        const has = (type: string): Promise<true> => eventually(async () => ((await events()).some(({ event_type }) => event_type === type) ? true : undefined));
        await has('ChildRunStarted');
        assert.equal(await handle.update(cancelInner, []), 'asked inner');
        await has('CancellationScopeDeliveryPrepared');
        const answers = await Promise.all(updates.map((which) => (which === 'outer' ? handle.update(cancelOuter, []) : handle.update(note, ['noted']))));
        assert.deepEqual(answers, updates.map((which) => (which === 'outer' ? 'asked outer' : 'noted')));
        if (!updates.includes('outer')) {
          assert.equal(await handle.update(cancelOuter, []), 'asked outer');
        }
        assert.equal(await handle.result({ timeoutMs: 30_000 }), 'inner outer');
        assert.deepEqual(failed, []);
        const recorded = (await events()) as unknown as HistoryEvent[];
        const types = recorded.map(({ event_type }) => event_type);
        if (updates.includes('note')) {
          // The answer that cancels nothing doesn't wait for the child.
          const answered = recorded.findIndex(({ event_type, payload }) => event_type === 'UpdateCompleted' && payload['update_name'] === 'note');
          assert.ok(answered >= 0 && answered < types.indexOf('CancellationScopeDelivered'), JSON.stringify(recorded.map(({ event_type, payload }) => [event_type, payload['update_name']])));
        }
        const replayed = await replay(flow as unknown as WorkflowDefinition<readonly unknown[], unknown>, recorded, { decodePayload: (payload) => fromEnvelope(payload) });
        assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      });
    });
  }

  test('one that cancels another scope, when the workflow has left the first', { timeout: 60_000 }, async () => {
    const taskQueue = unique('stopping-left');
    const { failed, logger } = failedTasks();
    await withWorker({ taskQueue, workflows: [leaves, child], maxConcurrentWorkflowTasks: 1, logger }, async () => {
      await registered(taskQueue);
      const handle = await client().start(leaves, { workflowId: taskQueue, taskQueue });
      const events = (): ReturnType<typeof history> => history(taskQueue, String(handle.runId));
      await eventually(async () => ((await events()).some(({ event_type }) => event_type === 'CancellationScopeDeliveryPrepared') ? true : undefined));
      assert.equal(await handle.update(cancelOuter, []), 'asked other');
      assert.equal(await handle.result({ timeoutMs: 30_000 }), 'other');
      const recorded = (await events()) as unknown as HistoryEvent[];
      assert.deepEqual(failed, [], recorded.map(({ event_type }) => event_type).join(' '));
      const replayed = await replay(leaves as unknown as WorkflowDefinition<readonly unknown[], unknown>, recorded, { decodePayload: (payload) => fromEnvelope(payload) });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
    });
  });
});
