// A workflow whose run or scope is cancelled cleans up with every kind of step
// (server#2073): alone, across a change of the worker, and with a cleanup
// that never ends.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, ChildWorkflowFailure, DEFAULT_VERSION, defineActivity, defineQuery, defineServiceOperation, defineSignal, defineUpdate, defineWorkflow, fromEnvelope, type HistoryEvent, implementActivity, replay, ServiceOperationFailure, WorkflowClosedError, type WorkflowContext, type WorkflowHandle } from '../../src/index.ts';
import { client, eventually, history, type RecordedEvent, skip, unique, withWorker } from './support.ts';

const quick = defineActivity<[string], string>('it.cleanup.quick');
const slow = defineActivity<[string], string>('it.cleanup.slow');
const go = defineSignal<[string]>('it.cleanup.go');
const stop = defineSignal<[]>('it.cleanup.stop');
const ask = defineUpdate<[string], string>('it.cleanup.ask');
const absent = defineServiceOperation<[], string>('it-cleanup', 'nobody', 'missing');
const child = defineWorkflow('it.cleanup.child', async (ctx, label: string) => {
  await ctx.sleep(1);
  return label;
});
const state = defineQuery<[], string>('it.cleanup.state');
const longChild = defineWorkflow('it.cleanup.long-child', async (ctx) => ctx.sleep(600));
const receiver = defineWorkflow('it.cleanup.receiver', async (ctx) => (await ctx.waitForSignal(go))[0], { signals: [go] });

/** What the workflow's handlers have received. */
interface Seen {
  said: string[];
}

/** Every step that ends by itself, or with the message that the test sends, and its result. */
const steps: Record<string, { run: (ctx: WorkflowContext, seen: Seen) => PromiseLike<unknown>; gives: unknown; needs?: 'signal' | 'update' }> = {
  activity: { run: (ctx) => ctx.activity(quick, 'a'), gives: 'a' },
  timer: { run: (ctx) => ctx.sleep(1).then(() => 'fired'), gives: 'fired' },
  'local activity': { run: (ctx) => ctx.localActivity(quick, 'l'), gives: 'l' },
  'side effect': { run: (ctx) => ctx.sideEffect(() => 7), gives: 7 },
  memo: { run: async (ctx) => ctx.upsertMemo({ cleanup: 'memo' }), gives: null },
  'search attribute': { run: async (ctx) => ctx.upsertSearchAttributes({ ItCleanup: 'yes' }, { ItCleanup: 'keyword' }), gives: null },
  version: { run: (ctx) => ctx.getVersion('it-cleanup', DEFAULT_VERSION, 1), gives: 1 },
  'group of activities': { run: (ctx) => ctx.all([ctx.activity(quick, 'a'), ctx.activity(quick, 'b')]), gives: ['a', 'b'] },
  'group of one': { run: (ctx) => ctx.all([ctx.activity(quick, 'a')]), gives: ['a'] },
  'group of a child and a timer': { run: (ctx) => ctx.all([ctx.child(child, { args: ['kid'] }), ctx.sleep(1)]), gives: ['kid', null] },
  'group of a condition and an activity': { run: (ctx, seen) => ctx.all([ctx.condition('said', () => seen.said.length > 0), ctx.activity(quick, 'a')]), gives: [true, 'a'], needs: 'signal' },
  'activity with a timeout': { run: async (ctx) => (await ctx.race({ work: ctx.activity(quick, 'a'), late: ctx.sleep(600) })).key, gives: 'work' },
  'race of a child and a timer': { run: async (ctx) => (await ctx.race({ work: ctx.child(longChild), late: ctx.sleep(1) })).key, gives: 'late' },
  'race of a condition and a timer': { run: async (ctx, seen) => (await ctx.race({ said: ctx.condition('said', () => seen.said.length > 0), late: ctx.sleep(600) })).key, gives: 'said', needs: 'signal' },
  'race of a signal and a child': { run: async (ctx) => (await ctx.race({ said: ctx.waitForSignal(go), work: ctx.child(longChild) })).key, gives: 'said', needs: 'signal' },
  'loser that is cancelled': {
    run: async (ctx) => {
      const winner = await ctx.race({ work: ctx.activity(quick, 'a'), late: ctx.sleep(600) });
      winner.cancelLosers();
      return [winner.key, await ctx.activity(quick, 'b')];
    },
    gives: ['work', 'b'],
  },
  child: { run: (ctx) => ctx.child(child, { args: ['kid'] }), gives: 'kid' },
  'signal to another workflow': { run: async (ctx) => (await ctx.signalExternalWorkflow('it-cleanup-nobody', go, 'hello')).delivered, gives: false },
  'service operation': { run: (ctx) => ctx.serviceOperation(absent).catch((error: unknown) => (error instanceof ServiceOperationFailure ? 'no service' : String(error))), gives: 'no service' },
  'workflow stream': { run: async (ctx) => ctx.appendWorkflowStream('cleanup', [{ payload: 'a' }]), gives: null },
  'true condition': { run: (ctx) => ctx.condition('true', () => true), gives: true },
  condition: { run: (ctx, seen) => ctx.condition('said', () => seen.said.length > 0), gives: true, needs: 'signal' },
  'condition that an update meets': { run: (ctx, seen) => ctx.condition('said', () => seen.said.length > 0), gives: true, needs: 'update' },
  'condition with a time limit': { run: (ctx) => ctx.condition('never', () => false, { timeout: 1 }), gives: false },
  'signal wait with a time limit': { run: (ctx) => ctx.waitForSignal(go, { timeout: 1 }), gives: null },
  scope: { run: (ctx) => ctx.cancellationScope((scope) => scope.activity(quick, 'a')), gives: 'a' },
  shield: { run: (ctx) => ctx.cancellationShield(() => ctx.activity(quick, 'a')), gives: 'a' },
  'scope with a group': { run: (ctx) => ctx.cancellationScope((scope) => scope.all([scope.activity(quick, 'a'), scope.sleep(1)])), gives: ['a', null] },
  'scope that the workflow gives up': {
    run: (ctx) =>
      ctx
        .cancellationScope(async (scope) => {
          await scope.activity(quick, 'a');
          scope.cancel('too slow');
          await scope.sleep(600);
        })
        .catch((error: unknown) => (error instanceof CancelledError ? 'given up' : String(error))),
    gives: 'given up',
  },
};

const flow = defineWorkflow(
  'it.cleanup.flow',
  async (ctx, kind: string, by: string) => {
    const seen: Seen = { said: [] };
    ctx.setUpdateHandler(ask, (value) => {
      seen.said.push(value);
      return value;
    });
    if (kind.includes('condition')) {
      ctx.setSignalHandler(go, (value) => {
        seen.said.push(value);
      });
    }
    const { run } = steps[kind] as (typeof steps)[string];
    const cleanUp = async (error: unknown): Promise<void> => {
      if (!(error instanceof CancelledError)) {
        throw error;
      }
      await ctx.activity(quick, `result ${JSON.stringify((await run(ctx, seen)) ?? null)}`);
      if (by === 'run') {
        throw error;
      }
    };
    await (by === 'run'
      ? ctx.sleep(600)
      : ctx.cancellationScope((scope) => {
          ctx.setSignalHandler(stop, () => scope.cancel('stop'));
          return scope.sleep(600);
        })
    ).catch(cleanUp);
  },
  { signals: [go, stop], updates: [ask] },
);

const opened = (events: readonly RecordedEvent[], type: string, count = 1): boolean => events.filter(({ event_type }) => event_type === type).length >= count;
const delivery = /^(CooperativeCancellationDelivered|CancellationScopeDelivered)$/;

async function replays(definition: unknown, handle: WorkflowHandle, outcome: string): Promise<void> {
  const events = (await handle.history()) as unknown as HistoryEvent[];
  const replayed = await replay(definition as typeof flow, events, { decodePayload: (payload) => fromEnvelope(payload) });
  assert.equal(replayed.outcome, outcome, JSON.stringify(replayed));
}

describe('a cleanup uses every step', { skip }, () => {
  for (const by of ['run', 'scope']) {
    for (const cache of [true, false]) {
      for (const [kind, { gives, needs }] of Object.entries(steps)) {
        if (needs === 'update' && by === 'run') {
          continue; // the Server doesn't hand out an update to a run that is being cancelled
        }
        test(`${kind}, the ${by} is cancelled${cache ? '' : ', replayed in every task'}`, { timeout: 60_000 }, async () => {
          const taskQueue = unique('cleanup');
          const ran: string[] = [];
          const activities = [
            implementActivity(quick, async (_ctx, label) => {
              ran.push(label);
              return label;
            }),
          ];
          await withWorker({ taskQueue, workflows: [flow, child, longChild], activities, ...(cache ? {} : { stickyCacheSize: 0 }) }, async () => {
            const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind, by] });
            const events = () => history(taskQueue, String(handle.runId));
            await eventually(async () => (opened(await events(), 'TimerScheduled') ? true : undefined));
            await (by === 'run' ? handle.cancel('stop', { cleanupTimeoutSeconds: 40 }) : handle.signal(stop));
            if (needs !== undefined) {
              await eventually(async () => ((await events()).some(({ event_type }) => /^(Condition|Signal)WaitOpened$/.test(event_type)) ? true : undefined));
              await (needs === 'signal' ? handle.signal(go, 'yes') : handle.update(ask, ['yes']));
            }
            await (by === 'run' ? assert.rejects(handle.result()) : handle.result());
            const recorded = await events();
            assert.equal(recorded.at(-1)?.event_type, by === 'run' ? 'WorkflowCancelled' : 'WorkflowCompleted');
            assert.equal(recorded.filter(({ event_type }) => delivery.test(event_type)).length, kind === 'scope that the workflow gives up' ? 2 : 1);
            assert.deepEqual(ran.filter((label) => label.startsWith('result')), [`result ${JSON.stringify(gives)}`]);
            await replays(flow, handle, by === 'run' ? 'failed' : 'completed');
          });
        });
      }
    }
  }
});

/** Steps that stay open, and the events that show it. */
const open: Record<string, { run: (ctx: WorkflowContext) => PromiseLike<unknown>; shows: Array<[string, number]> }> = {
  'group of activities': { run: (ctx) => ctx.all([ctx.activity(quick, 'a'), ctx.activity(slow, 'b')]), shows: [['ActivityScheduled', 2], ['ActivityCompleted', 1]] },
  'group with a condition and a child': { run: (ctx) => ctx.all([ctx.condition('never', () => false), ctx.child(longChild)]), shows: [['ConditionWaitOpened', 1], ['ChildRunStarted', 1]] },
  race: { run: (ctx) => ctx.race({ work: ctx.activity(slow, 'b'), late: ctx.sleep(600) }), shows: [['ActivityStarted', 1], ['TimerScheduled', 2]] },
  child: { run: (ctx) => ctx.child(longChild), shows: [['ChildRunStarted', 1]] },
  condition: { run: (ctx) => ctx.condition('never', () => false), shows: [['ConditionWaitOpened', 1]] },
  timer: { run: (ctx) => ctx.sleep(3600), shows: [['TimerScheduled', 2]] },
  'signal wait': { run: (ctx) => ctx.waitForSignal(go), shows: [['SignalWaitOpened', 1]] },
  scope: { run: (ctx) => ctx.cancellationScope((scope) => scope.all([scope.activity(quick, 'a'), scope.activity(slow, 'b')])), shows: [['CancellationScopeOpened', 1], ['ActivityScheduled', 2]] },
};
const openFlow = defineWorkflow('it.cleanup.open', async (ctx, kind: string) => {
  let now = 'running';
  ctx.setQueryHandler(state, () => now);
  try {
    await ctx.sleep(600);
  } catch (error) {
    now = 'cleaning';
    await (open[kind] as (typeof open)[string]).run(ctx);
    await ctx.activity(quick, 'after');
    throw error;
  }
}, { signals: [go], queries: [state] });

/** Where a run waits that nobody cleans up. */
const waits: Record<string, { run: (ctx: WorkflowContext) => PromiseLike<unknown>; shows: string }> = {
  'a timer': { run: (ctx) => ctx.sleep(600), shows: 'TimerScheduled' },
  'a timer in a scope': { run: (ctx) => ctx.cancellationScope((scope) => scope.sleep(600)), shows: 'TimerScheduled' },
  'a group': { run: (ctx) => ctx.all([ctx.sleep(600), ctx.child(longChild)]), shows: 'ChildRunStarted' },
  'a race': { run: (ctx) => ctx.race({ late: ctx.sleep(600), never: ctx.condition('never', () => false) }), shows: 'ConditionWaitOpened' },
  'a signal': { run: (ctx) => ctx.waitForSignal(go), shows: 'SignalWaitOpened' },
};
const waitingFlow = defineWorkflow('it.cleanup.waiting', async (ctx, kind: string) => {
  let now = 'running';
  ctx.setQueryHandler(state, () => now);
  try {
    await (waits[kind] as (typeof waits)[string]).run(ctx);
  } finally {
    now = 'over';
  }
}, { signals: [go], queries: [state] });

describe('a run that no worker cleans up', { skip }, () => {
  for (const [kind, { shows }] of Object.entries(waits)) {
    test(`${kind}: its queries and its replay work after the Server closed it`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('cleanup-nobody');
      const options = { taskQueue, workflows: [waitingFlow, longChild] };
      const handle = await client().start(waitingFlow, { workflowId: taskQueue, taskQueue, args: [kind] });
      const events = () => history(taskQueue, String(handle.runId));
      await withWorker(options, () => eventually(async () => (opened(await events(), shows) ? true : undefined)));
      await handle.cancel('stop', { cleanupTimeoutSeconds: 2 });
      await eventually(async () => ((await handle.describe()).isTerminal ? true : undefined), 30_000);
      assert.equal((await handle.describe()).raw['closed_reason'], 'cleanup_timed_out');
      const replayed = await replay(waitingFlow, (await events()) as unknown as HistoryEvent[], { decodePayload: (payload) => fromEnvelope(payload) });
      assert.deepEqual([replayed.outcome, replayed.steps], ['open', []], JSON.stringify(replayed));
      await withWorker(options, async () => {
        assert.equal(await handle.query(state), 'running');
      });
    });
  }
});

describe('a cleanup that is still going on', { skip }, () => {
  /** Cancels a run and calls `then` once the cleanup's step is open. */
  async function during(kind: string, seconds: number, then: (handle: WorkflowHandle, events: () => Promise<RecordedEvent[]>) => Promise<void>): Promise<void> {
    const taskQueue = unique('cleanup-open');
    const activities = [implementActivity(quick, async (_ctx, label) => label), implementActivity(slow, async (ctx, label) => {
      await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve));
      return label;
    })];
    await withWorker({ taskQueue, workflows: [openFlow, longChild], activities }, async () => {
      const handle = await client().start(openFlow, { workflowId: taskQueue, taskQueue, args: [kind] });
      const events = () => history(taskQueue, String(handle.runId));
      await eventually(async () => (opened(await events(), 'TimerScheduled') ? true : undefined));
      await handle.cancel('stop', { cleanupTimeoutSeconds: seconds });
      await eventually(async () => {
        const recorded = await events();
        return (open[kind] as (typeof open)[string]).shows.every(([type, count]) => opened(recorded, type, count)) ? true : undefined;
      });
      await then(handle, events);
    });
  }

  for (const kind of Object.keys(open)) {
    test(`${kind}: its time is over`, { timeout: 60_000 }, async () => {
      await during(kind, 5, async (handle, events) => {
        await assert.rejects(handle.result());
        const recorded = await events();
        // The activity stops when the run ends, and its confirmation can come after the last event.
        assert.equal(recorded.findLast(({ event_type }) => event_type !== 'ActivityCancellationAcknowledged')?.event_type, 'WorkflowCancelled');
        assert.equal(recorded.some(({ event_type, payload }) => event_type === 'ActivityScheduled' && payload['activity_type'] === 'it.cleanup.quick' && Number(payload['sequence']) > 3), false);
        assert.equal((await handle.describe()).raw['closed_reason'], 'cleanup_timed_out');
        await replays(openFlow, handle, 'open');
        assert.equal(await handle.query(state), 'cleaning');
      });
    });
    test(`${kind}: the run is terminated`, { timeout: 60_000 }, async () => {
      await during(kind, 600, async (handle, events) => {
        await handle.terminate('now');
        await eventually(async () => ((await handle.describe()).isTerminal ? true : undefined), 5000);
        assert.equal((await events()).at(-1)?.event_type, 'WorkflowTerminated');
        assert.equal(await handle.query(state), 'cleaning');
      });
    });
  }

  for (const cache of [true, false]) {
    test(`a cleanup after a scope opens a scope and cancels it${cache ? '' : ', replayed in every task'}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('cleanup-inherits');
      const ran: string[] = [];
      const definition = defineWorkflow('it.cleanup.inherits', async (ctx) => {
        const givenUp = (error: unknown): void => assert.ok(error instanceof CancelledError);
        await ctx.cancellationScope((scope) => scope.sleep(600)).catch(givenUp);
        await ctx
          .cancellationScope(async (scope) => {
            await scope.condition('true', () => true);
            scope.cancel('not needed');
            await scope.sleep(600);
          })
          .catch(givenUp);
        await ctx.activity(quick, 'cleanup');
      });
      const activities = [
        implementActivity(quick, async (_ctx, label) => {
          ran.push(label);
          return label;
        }),
      ];
      await withWorker({ taskQueue, workflows: [definition], activities, ...(cache ? {} : { stickyCacheSize: 0 }) }, async () => {
        const handle = await client().start(definition, { workflowId: taskQueue, taskQueue });
        await eventually(async () => (opened(await history(taskQueue, String(handle.runId)), 'TimerScheduled') ? true : undefined));
        await handle.cancel('stop', { cleanupTimeoutSeconds: 40 });
        await assert.rejects(handle.result());
        assert.deepEqual(ran, ['cleanup']);
        assert.equal((await history(taskQueue, String(handle.runId))).at(-1)?.event_type, 'WorkflowCancelled');
        await replays(definition as unknown as typeof flow, handle, 'completed');
      });
    });
  }

  const first: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
    'a scope after a small step': async (ctx) => {
      await ctx.sideEffect(() => 1);
      return ctx.cancellationScope((scope) => scope.activity(quick, 'cleanup'));
    },
    'a local activity': (ctx) => ctx.localActivity(quick, 'cleanup'),
    'a local activity after a small step': async (ctx) => {
      await ctx.sideEffect(() => 1);
      return ctx.localActivity(quick, 'cleanup');
    },
  };
  for (const [kind, cleanUp] of Object.entries(first)) {
    test(`${kind}, when the cancellation came before a group had started`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('cleanup-unsent');
      const ran: string[] = [];
      const definition = defineWorkflow('it.cleanup.unsent', async (ctx) => {
        await ctx.cancellationShield(() => ctx.sleep(3));
        try {
          await ctx.all([ctx.activity(quick, 'a'), ctx.activity(quick, 'b'), ctx.activity(quick, 'c')]);
        } catch (error) {
          await cleanUp(ctx);
          throw error;
        }
      });
      const activities = [
        implementActivity(quick, async (_ctx, label) => {
          ran.push(label);
          return label;
        }),
      ];
      await withWorker({ taskQueue, workflows: [definition], activities }, async () => {
        const handle = await client().start(definition, { workflowId: taskQueue, taskQueue });
        await eventually(async () => (opened(await history(taskQueue, String(handle.runId)), 'TimerScheduled') ? true : undefined));
        await handle.cancel('stop', { cleanupTimeoutSeconds: 20 });
        await assert.rejects(handle.result());
        assert.deepEqual(ran, ['cleanup']);
        assert.notEqual((await handle.describe()).raw['closed_reason'], 'cleanup_timed_out');
        await replays(definition as unknown as typeof flow, handle, 'failed');
      });
    });
  }

  test('continueAsNew() ends the run as cancelled and starts no other', { timeout: 60_000 }, async () => {
    const taskQueue = unique('cleanup-continue');
    const again = defineWorkflow('it.cleanup.again', async (ctx, round: number) => {
      try {
        await ctx.sleep(600);
      } catch {
        await ctx.activity(quick, `round ${round}`);
        await ctx.continueAsNew([round + 1]);
      }
    });
    await withWorker({ taskQueue, workflows: [again], activities: [implementActivity(quick, async (_ctx, label) => label)] }, async () => {
      const handle = await client().start(again, { workflowId: taskQueue, taskQueue, args: [1] });
      await eventually(async () => (opened(await history(taskQueue, String(handle.runId)), 'TimerScheduled') ? true : undefined));
      await handle.cancel('stop', { cleanupTimeoutSeconds: 40 });
      const description = await eventually(async () => {
        const now = await client().handle(taskQueue).describe();
        return now.isTerminal ? now : undefined;
      });
      assert.deepEqual([description.status, description.runId], ['cancelled', handle.runId]);
      await replays(again as unknown as typeof flow, handle, 'continued');
    });
  });
});

describe('a worker is replaced in the middle of a cleanup', { skip }, () => {
  const members: Record<string, { run: (ctx: WorkflowContext) => PromiseLike<unknown>; half: Array<[string, number]>; gives: unknown }> = {
    'group of activities': { run: (ctx) => ctx.all([ctx.activity(quick, 'a'), ctx.activity(slow, 'b')]), half: [['ActivityCompleted', 1], ['ActivityScheduled', 2]], gives: ['a', 'b'] },
    'group with a child': { run: (ctx) => ctx.all([ctx.activity(quick, 'a'), ctx.child(receiver)]), half: [['ActivityCompleted', 1], ['ChildRunStarted', 1]], gives: ['a', 'told'] },
    'group in a scope': { run: (ctx) => ctx.cancellationScope((scope) => scope.all([scope.activity(quick, 'a'), scope.activity(slow, 'b')])), half: [['ActivityCompleted', 1], ['ActivityScheduled', 2]], gives: ['a', 'b'] },
    'race, then a group': {
      run: async (ctx) => {
        const { key } = await ctx.race({ work: ctx.activity(quick, 'a'), late: ctx.sleep(600) });
        return [key, ...(await ctx.all([ctx.activity(quick, 'c'), ctx.activity(slow, 'b')]))];
      },
      half: [['ActivityCompleted', 2], ['ActivityScheduled', 3]],
      gives: ['work', 'c', 'b'],
    },
  };
  const replaced = defineWorkflow('it.cleanup.replaced', async (ctx, kind: string) => {
    try {
      await ctx.sleep(600);
    } catch (error) {
      await ctx.activity(quick, `result ${JSON.stringify(await (members[kind] as (typeof members)[string]).run(ctx))}`);
      throw error;
    }
  });

  for (const [kind, { half, gives }] of Object.entries(members)) {
    test(kind, { timeout: 90_000 }, async () => {
      const taskQueue = unique('cleanup-replaced');
      const ran: string[] = [];
      let second = false;
      const activities = [
        implementActivity(quick, async (_ctx, label) => {
          ran.push(label);
          return label;
        }),
        implementActivity(slow, async (ctx, label) => {
          if (!second) {
            // The first worker stops in the middle of it.
            await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve));
            throw new Error('the worker stops');
          }
          ran.push(label);
          return label;
        }),
      ];
      const worker = { taskQueue, workflows: [replaced, receiver], activities };
      const handle = await client().start(replaced, { workflowId: taskQueue, taskQueue, args: [kind] });
      const events = () => history(taskQueue, String(handle.runId));
      await withWorker(worker, async () => {
        await eventually(async () => (opened(await events(), 'TimerScheduled') ? true : undefined));
        await handle.cancel('stop', { cleanupTimeoutSeconds: 80 });
        await eventually(async () => {
          const recorded = await events();
          return half.every(([type, count]) => opened(recorded, type, count)) ? true : undefined;
        });
      });
      second = true;
      await withWorker(worker, async () => {
        const started = (await events()).find(({ event_type }) => event_type === 'ChildWorkflowScheduled');
        if (started !== undefined) {
          await client().handle(String(started.payload['child_workflow_instance_id'])).signal(go, 'told');
        }
        await assert.rejects(handle.result());
        assert.equal((await events()).at(-1)?.event_type, 'WorkflowCancelled');
        assert.deepEqual(ran.filter((label) => label.startsWith('result')), [`result ${JSON.stringify(gives)}`]);
        // A member that had ended doesn't run again.
        assert.equal(ran.filter((label) => label === 'a').length, 1);
        await replays(replaced, handle, 'failed');
      });
    });
  }
});

describe('how a cancelled run closed', { skip }, () => {
  const refuse = defineActivity<[], void>('it.cleanup.refuse', { retryPolicy: { maxAttempts: 1 } });
  const stopped = defineActivity<[], void>('it.cleanup.stopped');
  const broken = defineWorkflow('it.cleanup.broken', async () => {
    throw new Error('no refund');
  });
  const wait = (ctx: WorkflowContext) => ctx.sleep(600);
  const then = (cleanUp: (ctx: WorkflowContext, cancelled: unknown) => Promise<unknown>) => async (ctx: WorkflowContext) => {
    try {
      return await wait(ctx);
    } catch (error) {
      await cleanUp(ctx, error);
      throw error;
    }
  };
  const saga = (undo: (ctx: WorkflowContext) => PromiseLike<unknown>) => async (ctx: WorkflowContext) =>
    ctx.saga().run(async (steps) => {
      steps.addCompensation('refund', () => undo(ctx));
      await wait(ctx);
    });
  /** Each workflow, and the error of its cleanup, if it has one. */
  const flows: Record<string, { run: (ctx: WorkflowContext) => Promise<unknown>; failure?: { type: string; message: RegExp } }> = {
    'nothing catches it': { run: async (ctx) => wait(ctx) },
    'caught and thrown again': { run: then((ctx) => ctx.activity(quick, 'refund') as Promise<unknown>) },
    'caught, and the workflow returns': { run: async (ctx) => wait(ctx).catch(() => 'done') },
    'in a group': { run: async (ctx) => ctx.all([wait(ctx), ctx.activity(quick, 'a')]) },
    'in a race': { run: async (ctx) => ctx.race({ never: ctx.condition('never', () => false), late: wait(ctx) }) },
    'in a scope': { run: async (ctx) => ctx.cancellationScope(async (scope) => scope.sleep(600)) },
    'in a scope inside a scope': { run: async (ctx) => ctx.cancellationScope(async (outer) => outer.cancellationScope(async (inner) => inner.sleep(600))) },
    'an error after a scope': {
      run: async (ctx) =>
        ctx.cancellationScope(async (scope) => scope.sleep(600)).catch(() => {
          throw new TypeError('no order');
        }),
      failure: { type: 'TypeError', message: /^no order$/ },
    },
    'in a local activity': { run: async (ctx) => ctx.localActivity(stopped) },
    'a saga compensates': { run: saga((ctx) => ctx.activity(quick, 'refund')) },
    'an activity of the cleanup fails': { run: then((ctx) => ctx.activity(refuse) as Promise<unknown>), failure: { type: 'ActivityFailure', message: /^card declined$/ } },
    'a child of the cleanup fails': { run: then((ctx) => ctx.child(broken) as Promise<unknown>), failure: { type: 'ChildWorkflowFailure', message: /no refund/ } },
    'a compensation fails': { run: saga((ctx) => ctx.activity(refuse)), failure: { type: 'SagaCompensationFailed', message: /card declined/ } },
    'the workflow throws another error': {
      run: then(async (_ctx, cause) => {
        throw new TypeError('no order', { cause });
      }),
      failure: { type: 'TypeError', message: /^no order$/ },
    },
  };
  const activities = [
    implementActivity(quick, async (_ctx, label) => label),
    implementActivity(refuse, async () => {
      throw new Error('card declined');
    }),
    implementActivity(stopped, async (ctx) => {
      await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve));
      throw ctx.signal.reason;
    }),
  ];
  const defined = Object.entries(flows).map(([name, { run, failure }], index) => ({
    name,
    failure,
    flow: defineWorkflow(
      `it.cleanup.closed-${index}`,
      async (ctx) => {
        let now = 'running';
        ctx.setQueryHandler(state, () => now);
        try {
          return await run(ctx);
        } finally {
          now = 'over';
        }
      },
      { queries: [state] },
    ),
  }));
  const parent = defineWorkflow('it.cleanup.parent', async (ctx, type: string, workflowId: string) => {
    try {
      return await ctx.child(type, { workflowId, args: [] });
    } catch (error) {
      return error instanceof ChildWorkflowFailure ? error.closedReason : String(error);
    }
  });

  for (const cache of [true, false]) {
    for (const reason of ['sold out', undefined]) {
      for (const { name, flow, failure } of defined) {
        test(`${name}, ${reason === undefined ? 'without a reason' : 'with a reason'}${cache ? '' : ', replayed in every task'}`, { timeout: 60_000 }, async () => {
          const taskQueue = unique('cleanup-closed');
          await withWorker({ taskQueue, workflows: [...defined.map((entry) => entry.flow), parent, broken], activities, ...(cache ? {} : { stickyCacheSize: 0 }) }, async () => {
            const over = await client().start(parent, { workflowId: `${taskQueue}-parent`, taskQueue, args: [flow.name, taskQueue] });
            const handle = client().handle(taskQueue);
            const events = async () => history(taskQueue, String((await handle.describe()).runId));
            const started = name === 'in a local activity' ? 'WorkflowStarted' : 'TimerScheduled';
            await eventually(async () => (await events().catch(() => [])).some(({ event_type }) => event_type === started) || undefined);
            await new Promise((resolve) => setTimeout(resolve, 500));
            await handle.cancel(reason);
            const error = await handle.result().catch((thrown: unknown) => thrown);
            assert.ok(error instanceof WorkflowClosedError, String(error));
            const close = (await events()).at(-1);
            const seen = JSON.stringify([error.message, close?.payload]);
            assert.equal(error.closedReason, failure === undefined ? 'cancelled' : 'cleanup_failed', seen);
            assert.equal(error.cleanupFailure?.type, failure?.type, seen);
            assert.match(error.cleanupFailure?.message ?? '', failure?.message ?? /^$/, seen);
            assert.equal((await handle.describe()).raw['stop_reason'] ?? undefined, reason, seen);
            assert.equal(await over.result(), error.closedReason);
            assert.equal(await handle.query(state), 'over');
            const replayed = await replay(flow, (await events()) as unknown as HistoryEvent[], { decodePayload: (payload) => fromEnvelope(payload) });
            assert.deepEqual([replayed.outcome === 'nondeterminism' || replayed.outcome === 'refused', replayed.steps], [false, []], JSON.stringify(replayed));
          });
        });
      }
    }
  }
});
