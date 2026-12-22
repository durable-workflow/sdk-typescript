// A step in a scope finishes after the scope's cancellation is recorded and
// before a worker takes the task that delivers it. The Server offers one task
// for both when a child, a failed activity or a selection's winner wakes the
// run, so the workflow has to see the cancellation in that task.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { ApplicationFailure, CancelledError, defineActivity, defineSignal, defineWorkflow, implementActivity, type ScopeContext, withActivityOptions } from '../../src/index.ts';
import { client, eventually, eventTypes, history, registered, skip, unique, withWorker } from './support.ts';

const held = defineActivity<[string], string>('it.late.held');
const after = defineActivity<[], string>('it.late.after', { heartbeatTimeout: 30 });
const stop = defineSignal<[]>('it.late.stop');
const finish = defineSignal<[]>('it.late.finish');
const child = defineWorkflow(
  'it.late.child',
  async (ctx) => {
    await ctx.waitForSignal(finish);
    return 'child';
  },
  { signals: [finish] },
);

const on = (taskQueue: string) => withActivityOptions(held, { taskQueue, retryPolicy: { maxAttempts: 1 } });
const steps: Record<string, { run: (scope: ScopeContext, queue: string, name: string) => PromiseLike<unknown>; recorded: string }> = {
  child: { run: (scope, taskQueue, name) => scope.child(child, { taskQueue, workflowId: `${name}-child` }), recorded: 'ChildRunCompleted' },
  'failed group': {
    run: (scope, queue, name) =>
      scope.all([scope.activity(on(queue), name), scope.sleep(600)]).catch((error: unknown) => {
        if (error instanceof CancelledError) {
          throw error;
        }
      }),
    recorded: 'ActivityFailed',
  },
  selection: { run: (scope, queue, name) => scope.race({ work: scope.activity(on(queue), name), timeout: scope.sleep(600) }), recorded: 'SelectionResolved' },
};

const flow = defineWorkflow(
  'it.late.flow',
  async (ctx, kind: string, queue: string, name: string) => {
    try {
      return await ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('stop'));
        await (steps[kind] as (typeof steps)[string]).run(scope, queue, name);
        await scope.activity(withActivityOptions(after, { taskQueue: queue }));
        return 'finished';
      });
    } catch (error) {
      return error instanceof CancelledError ? 'cancelled' : String(error);
    }
  },
  { signals: [stop] },
);

describe('a scope whose step finishes before its cancellation is delivered', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    for (const [kind, { recorded }] of Object.entries(steps)) {
      test(`${kind}: the workflow sees the cancellation (${stickyCacheSize === 0 ? 'cold' : 'warm'})`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('late');
        const side = `${taskQueue}-side`;
        let release = (): void => undefined;
        const released = new Promise<void>((resolve) => {
          release = resolve;
        });
        let resumePolls = (): void => undefined;
        let polls: Promise<void> = Promise.resolve();
        // Once the worker reports the request, it takes no task until the step has finished.
        const fetching: typeof fetch = async (input, init) => {
          const url = String(input);
          if (/\/workflow-tasks\/[^/]+\/complete$/.test(url) && String(init?.body).includes('request_scope_cancellation')) {
            polls = new Promise((resolve) => {
              resumePolls = resolve;
            });
          } else if (url.endsWith('/workflow-tasks/poll')) {
            await polls;
          }
          return fetch(input, init);
        };
        const activities = [
          implementActivity(held, async (_context, name) => {
            await released;
            if (name.includes('failed')) {
              throw ApplicationFailure.nonRetryable('it fails', 'Late');
            }
            return 'held';
          }),
          implementActivity(after, async (context) => {
            for (let i = 0; i < 400 && !context.signal.aborted; i++) {
              await context.heartbeat();
              await new Promise((resolve) => setTimeout(resolve, 100));
            }
            return 'after';
          }),
        ];
        await withWorker({ taskQueue: side, workflows: [child], activities }, () =>
          withWorker({ taskQueue, workflows: [flow], stickyCacheSize, maxConcurrentWorkflowTasks: 1, fetch: fetching }, async () => {
            await registered(side);
            const workflowId = `${taskQueue}-${kind.replace(' ', '-')}`;
            const handle = await client().start(flow, { workflowId, taskQueue, args: [kind, side, workflowId] });
            const types = async (): Promise<string[]> => eventTypes(await history(workflowId, String(handle.runId)));
            const has = (type: string): Promise<true> => eventually(async () => ((await types()).includes(type) ? true : undefined));
            await has(kind === 'child' ? 'ChildRunStarted' : 'ActivityStarted');
            try {
              await handle.signal(stop);
              await has('CancellationScopeRequested');
              if (kind === 'child') {
                await client().handle(`${workflowId}-child`).signal(finish);
              }
              release();
              await has(recorded);
              assert.ok(!(await types()).includes('CancellationScopeDeliveryPrepared'));
            } finally {
              release();
              resumePolls();
            }
            assert.equal(await handle.result(), 'cancelled');
            const events = await types();
            assert.ok(events.indexOf('CancellationScopeRequested') < events.indexOf(recorded));
            assert.ok(events.indexOf(recorded) < events.indexOf('CancellationScopeDelivered'));
            assert.equal(events.filter((type) => type === 'ActivityScheduled').length, kind === 'child' ? 0 : 1);
          }),
        );
      });
    }
  }
});
