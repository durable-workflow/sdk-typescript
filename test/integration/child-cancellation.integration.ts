// A parent waits for child workflows, alone or with other work, when the run,
// a scope or a member's failure cancels them
// (https://github.com/durable-workflow/.github/issues/1002). A child has
// `try_cancel` unless the program says otherwise.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ApplicationFailure,
  type ChildWorkflowOptions,
  fromEnvelope,
  defineActivity,
  defineSignal,
  defineWorkflow,
  implementActivity,
  replay,
  type WorkflowContext,
} from '../../src/index.ts';
import { client, eventTypes, eventually, history, skip, unique, withWorker } from './support.ts';

const echo = defineActivity<[string], string>('kids.echo');
const stop = defineSignal<[]>('kids.stop');
const child = defineWorkflow('kids.child', async (ctx, seconds: number): Promise<string> => {
  if (seconds < 0) {
    await ctx.sleep(1);
    throw new ApplicationFailure('sold out', { type: 'sold.out', nonRetryable: true });
  }
  if (seconds > 0) {
    await ctx.sleep(seconds);
  }
  return 'done';
});

type Policy = NonNullable<ChildWorkflowOptions['cancellationPolicy']>;
type Kid = (ctx: Pick<WorkflowContext, 'child'>, seconds: number) => ReturnType<WorkflowContext['child']>;
interface Shape {
  run: (ctx: WorkflowContext, kid: Kid) => PromiseLike<unknown>;
  /** The children that are open when the cancellation comes. */
  open: number;
  /** What the parent's history has by then, and how often. */
  after: Record<string, number>;
  /** What brings the cancellation: the run's, unless named. */
  by?: 'signal' | 'failure';
  /** Whether the children run on whatever their policy. */
  runOn?: boolean;
  /** A shape that the Server doesn't take with `wait_cancellation_completed`. */
  noWait?: boolean;
}

const shapes: Record<string, Shape> = {
  'one child': { run: (ctx, kid) => kid(ctx, 60), open: 1, after: { ChildRunStarted: 1 } },
  'a group of children': { run: (ctx, kid) => ctx.all([kid(ctx, 60), kid(ctx, 60)]), open: 2, after: { ChildRunStarted: 2 } },
  'a child, a timer and an activity that has ended': {
    run: (ctx, kid) => ctx.all([ctx.activity(echo, 'first'), kid(ctx, 60), ctx.sleep(60)]),
    open: 1,
    after: { ChildRunStarted: 1, ActivityCompleted: 1 },
  },
  'a group with a child that has ended': { run: (ctx, kid) => ctx.all([kid(ctx, 0), kid(ctx, 60)]), open: 1, after: { ChildRunStarted: 2, ChildRunCompleted: 1 } },
  'cancel_remaining': {
    run: (ctx, kid) => ctx.all([kid(ctx, -1), kid(ctx, 60), kid(ctx, 60)], { onFailure: 'cancel_remaining' }),
    open: 2,
    after: { ChildRunFailed: 1 },
    by: 'failure',
    noWait: true,
  },
  'an open race': { run: (ctx, kid) => ctx.race({ kid: kid(ctx, 60), late: ctx.sleep(60) }), open: 1, after: { ChildRunStarted: 1 } },
  'a child that lost a race': {
    run: async (ctx, kid) => {
      await ctx.race({ kid: kid(ctx, 60), late: ctx.sleep(1) });
      await ctx.sleep(60);
    },
    open: 1,
    after: { ChildRunStarted: 1, TimerFired: 1 },
    runOn: true,
  },
  'a child in a scope that the workflow cancels': {
    run: (ctx, kid) =>
      ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('stop'));
        await kid(scope, 60);
      }),
    open: 1,
    after: { ChildRunStarted: 1 },
    by: 'signal',
  },
  'a child in a scope of a cancelled run': { run: (ctx, kid) => ctx.cancellationScope(async (scope) => void (await kid(scope, 60))), open: 1, after: { ChildRunStarted: 1 } },
  'a child that nobody waits for': {
    run: async (ctx, kid) => {
      kid(ctx, 60).ignore();
      await ctx.sleep(60);
    },
    open: 1,
    after: { ChildRunStarted: 1 },
    runOn: true,
  },
  'a child in a scope that nobody waits for': {
    run: (ctx, kid) =>
      ctx.cancellationScope(async (scope) => {
        kid(scope, 60).ignore();
        await scope.sleep(60);
      }),
    open: 1,
    after: { ChildRunStarted: 1 },
  },
};

const parent = defineWorkflow(
  'kids.parent',
  async (ctx, name: string, policy: Policy | null): Promise<string> => {
    const kid: Kid = (from, seconds) => from.child(child, { args: [seconds], ...(policy === null ? {} : { cancellationPolicy: policy }) });
    let ended = 'finished';
    try {
      await (shapes[name] as Shape).run(ctx, kid);
    } catch (error) {
      ended = (error as Error).name;
      // The cleanup, or the next step.
      await ctx.cancellationShield(() => ctx.activity(echo, 'after'));
      if (shapes[name]?.by === undefined) {
        throw error;
      }
    }
    return ended;
  },
  { signals: [stop] },
);

describe('a cancellation reaches child workflows by their policy', { skip, concurrency: 8 }, () => {
  for (const [name, shape] of Object.entries(shapes)) {
    for (const policy of [undefined, 'try_cancel', 'abandon', 'wait_cancellation_completed'] as const) {
      if (policy === 'wait_cancellation_completed' && shape.noWait === true) {
        continue;
      }
      for (const stickyCacheSize of [100, 0]) {
        test(`${name}, ${policy ?? 'no policy'}, sticky cache ${stickyCacheSize}`, { timeout: 90_000 }, async () => {
          const taskQueue = unique('kids');
          const activities = [implementActivity(echo, async (_context, text) => text)];
          await withWorker({ taskQueue, workflows: [parent, child], activities, stickyCacheSize }, async () => {
            const handle = await client().start(parent, { workflowId: taskQueue, taskQueue, args: [name, policy ?? null] });
            const events = () => history(taskQueue, String(handle.runId));
            await eventually(async () => {
              const types = eventTypes(await events());
              return Object.entries(shape.after).every(([type, count]) => types.filter((found) => found === type).length >= count) || undefined;
            });
            if (shape.by === undefined) {
              await new Promise((resolve) => setTimeout(resolve, 300));
              await handle.cancel('stop');
            } else if (shape.by === 'signal') {
              await handle.signal(stop);
            }
            const closed = await eventually(async () => {
              const described = await handle.describe();
              return described.isTerminal ? described : undefined;
            });
            assert.equal(closed.status, shape.by === undefined ? 'cancelled' : 'completed');
            const recorded = await events();
            const children = recorded.filter((event) => event.event_type === 'ChildRunStarted').map((event) => String(event.payload['child_workflow_instance_id']));
            const expected = shape.runOn === true || policy === 'abandon' ? 'open' : 'cancelled';
            const statuses = async (): Promise<string[]> =>
              Promise.all(
                children.map(async (id) => {
                  const described = await client().handle(id).describe();
                  return described.isTerminal ? described.status : 'open';
                }),
              );
            await new Promise((resolve) => setTimeout(resolve, expected === 'open' ? 2_000 : 0));
            const found = await eventually(async () => {
              const now = await statuses();
              return now.filter((status) => status === expected).length === shape.open ? now : undefined;
            }, 15_000).catch(async () => assert.fail(`${shape.open} children should be ${expected}: ${(await statuses()).join()}`));
            assert.equal(found.length, children.length);
            const again = await replay(parent, recorded as never, { decodePayload: (payload) => fromEnvelope(payload) });
            assert.notEqual(again.outcome, 'open', JSON.stringify(again));
            await Promise.all(children.map((id) => client().handle(id).terminate('done').catch(() => undefined)));
          });
        });
      }
    }
  }
});
