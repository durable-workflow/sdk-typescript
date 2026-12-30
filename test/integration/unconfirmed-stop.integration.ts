// A run or a scope is cancelled while the workflow waits for work with the
// policy `wait_cancellation_completed`, and nobody confirms that it stopped.
// The Server ends the wait, and the workflow has its cleanup in time.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, implementActivity, replay, withActivityOptions, type WorkerOptions, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { client, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const clean = defineActivity<[], string>('it.unconfirmed.clean');
const stop = defineSignal<[]>('it.unconfirmed.stop');
const policy = { cancellationPolicy: 'wait_cancellation_completed', retryPolicy: { maxAttempts: 1 } } as const;
const beating = defineActivity<[], string>('it.unconfirmed.work', { ...policy, heartbeatTimeout: 4 });
const quiet = defineActivity<[], string>('it.unconfirmed.work', policy);
/** Its cleanup is longer than the parent waits for it. */
const child = defineWorkflow('it.unconfirmed.child', async (ctx) => ctx.sleep(600).catch(() => ctx.sleep(120)));

type Steps = Pick<WorkflowContext, 'activity' | 'child' | 'sleep'> & { all: WorkflowContext['all'] };
const waits: Record<string, (ctx: Steps, elsewhere: string) => PromiseLike<unknown>> = {
  'an activity with heartbeats': (ctx, taskQueue) => ctx.activity(withActivityOptions(beating, { taskQueue })),
  'an activity without heartbeats': (ctx, taskQueue) => ctx.activity(withActivityOptions(quiet, { taskQueue })),
  'a child': (ctx) => ctx.child(child, { cancellationPolicy: 'wait_cancellation_completed' }),
  'an activity and a timer': (ctx, taskQueue) => ctx.all([ctx.activity(withActivityOptions(beating, { taskQueue })), ctx.sleep(600)]),
};

const flow = defineWorkflow(
  'it.unconfirmed.flow',
  async (ctx, kind: string, elsewhere: string, scoped: boolean) => {
    const wait = waits[kind] as (typeof waits)[string];
    try {
      await (scoped
        ? ctx.cancellationScope((scope) => {
            ctx.setSignalHandler(stop, () => scope.cancel('stop', { cleanupTimeoutSeconds: 45 }));
            return wait(scope as unknown as Steps, elsewhere);
          })
        : wait(ctx, elsewhere));
      return 'went on';
    } catch (error) {
      assert.ok(error instanceof CancelledError);
      const cleaned = await ctx.activity(clean);
      if (ctx.signal.aborted) {
        throw error;
      }
      return cleaned;
    }
  },
  { signals: [stop] },
);

describe('work whose stop nobody confirms', { skip, concurrency: 21 }, () => {
  for (const kind of Object.keys(waits)) {
    for (const worker of kind === 'a child' ? ['busy'] : ['lost', 'silent']) {
      for (const by of ['the run', 'the run, in a scope', 'the scope']) {
        for (const stickyCacheSize of [100, 0]) {
          test(`${kind}, its worker is ${worker}, ${by} is cancelled, ${stickyCacheSize === 0 ? 'cold' : 'warm'}`, { timeout: 120_000 }, async () => {
            const taskQueue = unique('unconfirmed');
            const elsewhere = `${taskQueue}-work`;
            const logged: string[] = [];
            const keep = (message: string, fields?: unknown): void => {
              logged.push(`${message} ${JSON.stringify(fields)}`);
            };
            const logger: NonNullable<WorkerOptions['logger']> = { debug() {}, info() {}, warn: keep, error: keep };
            let started = false;
            let lost = false;
            let finish: () => void = () => undefined;
            const finished = new Promise<void>((resolve) => {
              finish = resolve;
            });
            let cleanups = 0;
            const work = implementActivity(quiet, async () => {
              started = true;
              await finished; // takes no notice of its cancellation
              return 'late';
            });
            const cut: typeof fetch = (input, init) =>
              lost ? new Promise((_resolve, reject) => init?.signal?.addEventListener('abort', () => reject(init.signal?.reason), { once: true })) : fetch(input, init);
            const cleaning = implementActivity(clean, async () => {
              cleanups += 1;
              return 'clean';
            });
            await withWorker({ taskQueue, workflows: [flow, child], activities: [cleaning], stickyCacheSize, logger }, () =>
              withWorker({ taskQueue: elsewhere, workflows: [], activities: [work], fetch: cut, logger }, async () => {
                await registered(taskQueue);
                await registered(elsewhere);
                const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [kind, elsewhere, by !== 'the run'] });
                const events = async () => (await history(taskQueue, String(handle.runId))) as unknown as HistoryEvent[];
                await eventually(async () => (started || (await events()).some(({ event_type }) => event_type === 'ChildRunStarted') ? true : undefined));
                lost = worker === 'lost';
                await (by === 'the scope' ? handle.signal(stop) : handle.cancel('stop', { cleanupTimeoutSeconds: 45 }));
                const result = handle.result({ timeoutMs: 80_000 });
                await (by === 'the scope' ? result.then((value) => assert.equal(value, 'clean')) : assert.rejects(result, /cancel/i));
                const recorded = await events();
                const types = recorded.map(({ event_type }) => event_type).join(' ');
                assert.equal(cleanups, 1, types);
                assert.equal(recorded.filter(({ event_type }) => event_type === 'CooperativeCancellationDelivered').length, by === 'the scope' ? 0 : 1, types);
                const replayed = await replay(flow as unknown as WorkflowDefinition<readonly unknown[], unknown>, recorded, { decodePayload: (payload) => fromEnvelope(payload) });
                assert.equal(replayed.outcome, by === 'the scope' ? 'completed' : 'failed', JSON.stringify(replayed));
                // What the worker says now comes too late. It must not take that for a fault.
                lost = false;
                finish();
                await new Promise((resolve) => setTimeout(resolve, 3_000));
                const seen = recorded.filter(({ event_type }) => event_type === 'ActivityCancellationAcknowledged').map(({ payload }) => payload['evidence_source']);
                assert.deepEqual(seen, kind === 'a child' ? [] : [kind === 'an activity without heartbeats' ? 'wait_limit' : 'heartbeat_timeout']);
                assert.deepEqual(logged.filter((line) => /workflow task failed|ondeterminis/.test(line)), []);
              }),
            );
          });
        }
      }
    }
  }
});
