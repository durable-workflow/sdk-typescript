// Cancellation scopes and cooperative run cancellation against a real Native
// Server: scope opening after a checkpointed prefix, delivery at an activity,
// a parallel group, a selection handle and a signal wait, scoped abandon, an
// activity that holds the delivery until it acknowledges its stop, a scoped
// child, and the run's own cooperative cancellation. Each recorded history is
// then replayed offline, cold, with the Server's capabilities.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  CancelledError,
  defineActivity,
  defineSignal,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  implementActivity,
  replay,
  type ScopeContext,
  type WorkflowDefinition,
  withActivityOptions,
} from '../../src/index.ts';
import { client, control, eventually, registered, skip, unique, withWorker } from './support.ts';

const quick = defineActivity<[string], string>('it.scopes.quick');
const slow = defineActivity<[string], string>('it.scopes.slow', { heartbeatTimeout: 30 });
const stop = defineSignal<[]>('it.scopes.stop');
const never = defineSignal<[]>('it.scopes.never');

/** Heartbeats until it is cancelled, or finishes after `ms` if it is not. */
function slowImplementation(ms: number) {
  return implementActivity(slow, async (context, label) => {
    const deadline = Date.now() + ms;
    while (Date.now() < deadline) {
      await context.heartbeat();
      if (context.signal.aborted) {
        throw context.signal.reason;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    return `${label}:finished`;
  });
}

const activities = [implementActivity(quick, async (_context, label) => `${label}:done`), slowImplementation(20_000)];

function outcome(error: unknown): string {
  return error instanceof CancelledError ? `cancelled:${String(error.reason)}` : `other:${String(error)}`;
}

/** A root timer authored before the scope (so the scope opens after a checkpoint), then delivery at an activity. */
const atActivity = defineWorkflow('it.scopes.activity', async (ctx) => {
  const tick = ctx.sleep(1);
  const inScope = await ctx.cancellationScope(async (scope) => {
    const work = scope.activity(slow, 'work');
    await tick;
    scope.cancel('tick fired');
    return work.then(() => 'finished', outcome);
  });
  const cleanup = await ctx.activity(quick, 'cleanup');
  return { inScope, cleanup };
});

/** A scope cancelled from a signal handler while the workflow awaits a group, a race or a signal wait. */
function cancelledBySignal(name: string, body: (scope: ScopeContext) => PromiseLike<unknown>) {
  return defineWorkflow(
    name,
    async (ctx) => {
      let current: ScopeContext | null = null;
      ctx.setSignalHandler(stop, () => current?.cancel('stop signal'));
      const inScope = await ctx.cancellationScope(async (scope) => {
        current = scope;
        return body(scope);
      });
      const cleanup = await ctx.activity(quick, 'cleanup');
      return { inScope, cleanup };
    },
    { signals: [stop, never] },
  );
}

const atGroup = cancelledBySignal('it.scopes.group', (scope) =>
  scope.all([scope.activity(slow, 'a'), scope.sleep(600)]).then(() => 'finished', outcome),
);

const atSelection = cancelledBySignal('it.scopes.selection', (scope) =>
  scope.race({ work: scope.activity(slow, 'raced'), timeout: scope.sleep(600) }).then(() => 'finished', outcome),
);

const atSignalWait = cancelledBySignal('it.scopes.signal-wait', (scope) => scope.waitForSignal(never).then(() => 'signalled', outcome));

/** An abandoned activity keeps running after its scope's delivery; the workflow does not wait for it. */
const abandoned = withActivityOptions(slow, { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 60 });
const atAbandon = cancelledBySignal('it.scopes.abandon', (scope) => scope.activity(abandoned, 'abandoned').then(() => 'finished', outcome));

/** The delivery waits until the activity acknowledges that it stopped. */
const waited = withActivityOptions(slow, { cancellationPolicy: 'wait_cancellation_completed' });
const atWaitedActivity = cancelledBySignal('it.scopes.wait-stop', (scope) => scope.activity(waited, 'waited').then(() => 'finished', outcome));

/** A child that handles its own cooperative cancellation. */
const childWorkflow = defineWorkflow('it.scopes.child', async (ctx) => {
  try {
    await ctx.sleep(600);
    return 'slept';
  } catch (error) {
    return `child-${outcome(error)}`;
  }
});

const atChild = cancelledBySignal('it.scopes.child-parent', (scope) =>
  scope.child(childWorkflow, { cancellationPolicy: 'try_cancel' }).then(() => 'finished', outcome),
);

/** The run's cooperative cancellation reaches a root timer; cleanup runs, then the run closes as cancelled. */
const runCancellation = defineWorkflow('it.scopes.run', async (ctx) => {
  let aborted = false;
  ctx.signal.addEventListener('abort', () => {
    aborted = true;
  });
  try {
    await ctx.sleep(600);
    return 'slept';
  } catch (error) {
    const request = error instanceof CancelledError ? error.request : null;
    const minutes = request === null ? 0 : (request.cleanupDeadlineAt.getTime() - request.requestedAt.getTime()) / 60_000;
    const cleanup = await ctx.activity(quick, `cleanup-${String(aborted)}-${request?.reason}-${request?.source}-${minutes}`);
    return { caught: outcome(error), cleanup };
  }
});

async function replayRecorded(definition: WorkflowDefinition<readonly unknown[], unknown>, events: readonly HistoryEvent[]): Promise<string> {
  const result = await replay(definition, events, { decodePayload: (payload) => fromEnvelope(payload) });
  assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
  assert.notEqual(result.outcome, 'refused', JSON.stringify(result));
  assert.deepEqual(result.steps, [], 'replaying the recorded history sends nothing new');
  return result.outcome;
}

async function eventTypes(workflowId: string): Promise<string[]> {
  return ((await client().handle(workflowId).history()) as unknown as HistoryEvent[]).map((event) => event.event_type);
}

/** Starts `definition`, waits for `ready` in its history, signals stop, and returns the result and history. */
async function runScoped(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  ready: string,
  extra: WorkflowDefinition<readonly unknown[], unknown>[] = [],
): Promise<{ result: unknown; events: HistoryEvent[] }> {
  const taskQueue = unique('ts-it-scopes');
  return withWorker({ taskQueue, workflows: [definition, ...extra], activities }, async () => {
    await registered(taskQueue);
    const workflowId = unique('scoped');
    const handle = await client().start(definition, { workflowId, taskQueue });
    await eventually(async () => ((await eventTypes(workflowId)).includes(ready) ? true : undefined));
    await handle.signal(stop);
    const result = await handle.result({ signal: AbortSignal.timeout(60_000) });
    const events = (await handle.history()) as unknown as HistoryEvent[];
    return { result, events };
  });
}

describe('cancellation scopes against a real Native Server', { skip }, () => {
  test('a scope opened after a checkpointed prefix, cancelled at an activity await', async () => {
    const taskQueue = unique('ts-it-scopes');
    await withWorker({ taskQueue, workflows: [atActivity], activities }, async () => {
      const handle = await client().start(atActivity, { workflowId: unique('scoped'), taskQueue });
      assert.deepEqual(await handle.result(), { inScope: 'cancelled:tick fired', cleanup: 'cleanup:done' });
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      // The timer was checkpointed before the scope opened at sequence 2.
      assert.equal(events.find((event) => event.event_type === 'TimerScheduled')?.payload['sequence'], 1);
      assert.equal(events.find((event) => event.event_type === 'CancellationScopeOpened')?.payload['sequence'], 2);
      for (const type of ['ScopeCancellationRequested', 'CancellationScopeDeliveryPrepared', 'ActivityCancelled', 'CancellationScopeDelivered']) {
        assert.ok(types.includes(type), `history records ${type}`);
      }
      assert.equal(await replayRecorded(atActivity as never, events), 'completed');
    });
  });

  test('a scope opens right after a local activity, whether it succeeds or fails', async () => {
    const taskQueue = unique('ts-it-scopes');
    const local = defineActivity<[string], string>('it.scopes.local');
    const afterLocal = defineWorkflow('it.scopes.after-local', async (ctx) => {
      const first = await ctx.localActivity(local, 'a');
      const second = await ctx.cancellationScope((scope) => scope.sleep(1).then(() => 'slept'));
      const third = await ctx.localActivity(local, 'no').catch((error: unknown) => (error as Error).message);
      const fourth = await ctx.cancellationScope((scope) => scope.sleep(1).then(() => 'slept'));
      return [first, second, third, fourth];
    });
    let calls = 0;
    const run = (_ctx: unknown, value: string): string => {
      calls++;
      if (value === 'no') {
        throw new Error('refused');
      }
      return value;
    };
    await withWorker({ taskQueue, workflows: [afterLocal], activities: [implementActivity(local, run)] }, async () => {
      const handle = await client().start(afterLocal, { workflowId: unique('after-local'), taskQueue });
      assert.deepEqual(await handle.result({ timeoutMs: 60_000 }), ['a', 'slept', 'refused', 'slept']);
      assert.equal(calls, 2);
      assert.equal(await replayRecorded(afterLocal as never, (await handle.history()) as unknown as HistoryEvent[]), 'completed');
    });
  });

  test('delivery at a parallel group await', async () => {
    const { result, events } = await runScoped(atGroup as never, 'TimerScheduled');
    assert.deepEqual(result, { inScope: 'cancelled:stop signal', cleanup: 'cleanup:done' });
    const prepared = events.find((event) => event.event_type === 'CancellationScopeDeliveryPrepared');
    assert.equal(prepared?.payload['call_kind'], 'parallel');
    assert.equal(prepared?.payload['sequence_span'], 2);
    assert.equal(await replayRecorded(atGroup as never, events), 'completed');
  });

  test('delivery at a selection handle await takes the next sequence', async () => {
    const { result, events } = await runScoped(atSelection as never, 'TimerScheduled');
    assert.deepEqual(result, { inScope: 'cancelled:stop signal', cleanup: 'cleanup:done' });
    const prepared = events.find((event) => event.event_type === 'CancellationScopeDeliveryPrepared');
    assert.equal(prepared?.payload['call_kind'], 'selection_handle');
    assert.equal(prepared?.payload['operation_sequence'], 2);
    assert.equal(prepared?.payload['operation_sequence_span'], 2);
    // The request took sequence 4 and the handle 5, so cleanup is 6.
    assert.equal(prepared?.payload['sequence'], 5);
    const cleanup = events.find((event) => event.event_type === 'ActivityScheduled' && event.payload['activity_type'] === 'it.scopes.quick');
    assert.equal(cleanup?.payload['sequence'], 6);
    assert.equal(await replayRecorded(atSelection as never, events), 'completed');
  });

  test('delivery at a scoped signal wait', async () => {
    const { result, events } = await runScoped(atSignalWait as never, 'SignalWaitOpened');
    assert.deepEqual(result, { inScope: 'cancelled:stop signal', cleanup: 'cleanup:done' });
    const types = events.map((event) => event.event_type);
    assert.ok(types.includes('SignalWaitCancelled'));
    assert.equal(events.find((event) => event.event_type === 'CancellationScopeDeliveryPrepared')?.payload['call_kind'], 'signal');
    assert.equal(await replayRecorded(atSignalWait as never, events), 'completed');
  });

  test('a scoped abandon activity keeps running after the delivery', async () => {
    const { result, events } = await runScoped(atAbandon as never, 'ActivityStarted');
    assert.deepEqual(result, { inScope: 'cancelled:stop signal', cleanup: 'cleanup:done' });
    const abandonedEvents = events.filter((event) => event.payload['activity_type'] === 'it.scopes.slow');
    assert.ok(!abandonedEvents.some((event) => event.event_type === 'ActivityCancelled' && event.payload['cancellation_scope'] !== undefined), 'delivery does not fence an abandoned activity');
    assert.equal(await replayRecorded(atAbandon as never, events), 'completed');
  });

  test('a wait_cancellation_completed activity holds the delivery until it acknowledges its stop', async () => {
    const { result, events } = await runScoped(atWaitedActivity as never, 'ActivityStarted');
    assert.deepEqual(result, { inScope: 'cancelled:stop signal', cleanup: 'cleanup:done' });
    const types = events.map((event) => event.event_type);
    assert.ok(types.includes('ActivityCancellationAcknowledged'));
    assert.ok(types.indexOf('ActivityCancellationAcknowledged') < types.indexOf('CancellationScopeDelivered'));
    assert.equal(await replayRecorded(atWaitedActivity as never, events), 'completed');
  });

  test('runs that wait for an activity to stop leave the worker its workflow task slots', { timeout: 120_000 }, async () => {
    // One more than a worker with default settings has.
    const held = 5;
    const taskQueue = unique('ts-it-scopes');
    let release = false;
    const stubborn = implementActivity(slow, async (context, label) => {
      while (!release) {
        await context.heartbeat();
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      if (context.signal.aborted) {
        throw context.signal.reason;
      }
      return `${label}:finished`;
    });
    const other = defineWorkflow('it.scopes.other', async (ctx) => ctx.activity(quick, 'other'));
    await withWorker({ taskQueue, workflows: [atWaitedActivity, other], activities: [activities[0] as (typeof activities)[number], stubborn] }, async () => {
      await registered(taskQueue);
      const ids = Array.from({ length: held }, () => unique('held'));
      const runs = await Promise.all(ids.map((workflowId) => client().start(atWaitedActivity, { workflowId, taskQueue })));
      const having = async (type: string): Promise<number> => (await Promise.all(ids.map(eventTypes))).filter((types) => types.includes(type)).length;
      await eventually(async () => ((await having('ActivityStarted')) === held ? true : undefined));
      await Promise.all(runs.map((run) => run.signal(stop)));
      await eventually(async () => ((await having('CancellationScopeDeliveryPrepared')) >= held - 1 ? true : undefined));
      const free = await client().start(other, { workflowId: unique('other'), taskQueue });
      // The Server waits 30 seconds for the activities.
      try {
        assert.equal(await free.result({ signal: AbortSignal.timeout(10_000) }), 'other:done');
        assert.equal(await having('CancellationScopeDelivered'), 0);
      } finally {
        release = true;
      }
      for (const run of runs) {
        assert.deepEqual(await run.result({ signal: AbortSignal.timeout(60_000) }), { inScope: 'cancelled:stop signal', cleanup: 'cleanup:done' });
      }
    });
  });

  test('a scoped try_cancel child receives a cooperative cancellation', async () => {
    const { result, events } = await runScoped(atChild as never, 'ChildRunStarted', [childWorkflow as never]);
    assert.deepEqual(result, { inScope: 'cancelled:stop signal', cleanup: 'cleanup:done' });
    const types = events.map((event) => event.event_type);
    assert.ok(types.includes('ChildCancellationRequested'));
    assert.equal(await replayRecorded(atChild as never, events), 'completed');
  });

  test("the run's cooperative cancellation is delivered at a root await, and cleanup runs", async () => {
    const taskQueue = unique('ts-it-scopes');
    await withWorker({ taskQueue, workflows: [runCancellation], activities }, async () => {
      const workflowId = unique('run-cancel');
      const handle = await client().start(runCancellation, { workflowId, taskQueue });
      await eventually(async () => ((await eventTypes(workflowId)).includes('TimerScheduled') ? true : undefined));
      const request = await handle.cancel('operator asked');
      assert.ok(request.requestId !== null);
      const description = await eventually(async () => {
        const current = await handle.describe();
        return current.isTerminal ? current : undefined;
      });
      assert.equal(description.status, 'cancelled');
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      for (const type of ['CooperativeCancellationRequested', 'TimerCancelled', 'CooperativeCancellationDelivered', 'ActivityCompleted', 'WorkflowCancelled']) {
        assert.ok(types.includes(type), `history records ${type}`);
      }
      const cleanup = events.find((event) => event.event_type === 'ActivityCompleted');
      assert.equal(fromEnvelope(cleanup?.payload['result']), 'cleanup-true-operator asked-control_plane-10:done');
      assert.equal(await replayRecorded(runCancellation as never, events), 'completed');
    });
  });
});
