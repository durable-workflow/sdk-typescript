// The cancellation of a scope reaches the workflow after the scope's cleanup
// time is over: no worker was there, or the Server couldn't be reached. The
// workflow sees it all the same, and its cleanup may take longer than the
// cleanup time (durable-workflow/server#2054).

import assert from 'node:assert/strict';
import { before, describe, type TestContext, test } from 'node:test';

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
  withActivityOptions,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { client, control, eventually, eventTypes, history, registered, skip, unique, withWorker } from './support.ts';

const CLEANUP_SECONDS = 2;
const AWAY_MS = 4_000;

const work = defineActivity<[], string>('it.late-delivery.work', { heartbeatTimeout: 30, retryPolicy: { maxAttempts: 1 } });
const undo = defineActivity<[string], string>('it.late-delivery.undo');
const stop = defineSignal<[]>('it.late-delivery.stop');
const never = defineSignal<[]>('it.late-delivery.never');
const quick = defineWorkflow('it.late-delivery.quick', async (ctx) => ctx.activity(undo, 'child'));
const slow = defineWorkflow('it.late-delivery.slow', async (ctx) => ctx.sleep(600));

const waits: Record<string, (scope: ScopeContext) => PromiseLike<unknown>> = {
  timer: (scope) => scope.sleep(600),
  activity: (scope) => scope.activity(work),
  'activity that confirms its stop': (scope) => scope.activity(withActivityOptions(work, { cancellationPolicy: 'wait_cancellation_completed' })),
  child: (scope) => scope.child(slow),
  condition: (scope) => scope.condition('never', () => false),
  signal: (scope) => scope.waitForSignal(never),
  group: (scope) => scope.all([scope.activity(work), scope.sleep(600)]),
  race: (scope) => scope.race({ work: scope.activity(work), late: scope.sleep(600) }),
  'nested scope': (scope) => scope.cancellationScope(async (inner) => inner.sleep(600)),
};

const flow = defineWorkflow(
  'it.late-delivery.flow',
  async (ctx, wait: string) => {
    try {
      await ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('stop', { cleanupTimeoutSeconds: CLEANUP_SECONDS }));
        await (waits[wait] as (typeof waits)[string])(scope);
      });
      return ['not cancelled'];
    } catch (error) {
      if (!(error instanceof CancelledError)) {
        throw error;
      }
      const undone = [await ctx.activity(undo, 'first')];
      await ctx.sleep(CLEANUP_SECONDS + 1);
      undone.push(await ctx.localActivity(undo, 'local'), await ctx.child(quick));
      undone.push(await ctx.cancellationScope(async (scope) => scope.activity(undo, 'scope')));
      return [...undone, error.request === null ? 'no request' : 'request'];
    }
  },
  { signals: [stop, never] },
);
const cleaned = ['first', 'local', 'child', 'scope', 'no request'];

/** What keeps the cancellation from the workflow for longer than the cleanup time. */
const delays = {
  'no worker polls': /\/workflow-tasks\/poll$/,
  'prepare fails': /\/cancellation-scopes\/prepare$/,
  'deliver fails': /\/cancellation-scopes\/deliver$/,
} as const;

let late = false;

before(async () => {
  if (skip === false) {
    const info = await control().request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
    late = /"late_delivery":true/.test(JSON.stringify(info));
  }
});

describe('the cancellation of a scope that arrives after the cleanup time', { skip, concurrency: 6 }, () => {
  async function delivered(t: TestContext, wait: string, delay: keyof typeof delays, stickyCacheSize: number): Promise<void> {
    if (!late) {
      t.skip('the Server takes no scope delivery after the cleanup time');
      return;
    }
    const taskQueue = unique('ts-it-late-delivery');
    let back = Number.POSITIVE_INFINITY;
    let held = 0;
    const fetching: typeof fetch = async (input, init) => {
      const url = String(input);
      if (/\/workflow-tasks\/[^/]+\/complete$/.test(url) && String(init?.body).includes('request_scope_cancellation')) {
        back = Date.now() + AWAY_MS;
      } else if (back !== Number.POSITIVE_INFINITY && Date.now() < back && delays[delay].test(url)) {
        held++;
        if (delay !== 'no worker polls') {
          return new Response('{"reason":"unavailable"}', { status: 503, headers: { 'content-type': 'application/json' } });
        }
        await new Promise((resolve) => setTimeout(resolve, back - Date.now()));
      }
      return fetch(input, init);
    };
    const activities = [
      implementActivity(undo, async (_context, what) => what),
      implementActivity(work, async (context) => {
        while (!context.signal.aborted) {
          await context.heartbeat();
          await new Promise((resolve) => setTimeout(resolve, 100));
        }
        throw new Error('stopped');
      }),
    ];
    await withWorker({ taskQueue, workflows: [flow, quick, slow], activities, stickyCacheSize, maxConcurrentWorkflowTasks: 1, fetch: fetching }, async () => {
      await registered(taskQueue);
      const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [wait] });
      const recorded = () => history(handle.workflowId, handle.runId as string);
      const opened = { condition: 'ConditionWaitOpened', signal: 'SignalWaitOpened', child: 'ChildRunStarted' }[wait] ?? (/activity|group|race/.test(wait) ? 'ActivityStarted' : 'TimerScheduled');
      await eventually(async () => (eventTypes(await recorded()).includes(opened) ? true : undefined));
      await handle.signal(stop);
      assert.deepEqual(await handle.result({ signal: AbortSignal.timeout(50_000) }), cleaned);
      assert.ok(held > 0, 'nothing kept the cancellation back');
      const events = (await recorded()) as unknown as HistoryEvent[];
      const at = (event: HistoryEvent | undefined): number => Date.parse(String((event as unknown as Record<string, unknown>)?.['timestamp']));
      const find = (type: string): HistoryEvent => events.find(({ event_type }) => event_type === type) as HistoryEvent;
      const delivery = find('CancellationScopeDelivered');
      const ends = Date.parse(String(delivery.payload['cleanup_ends_at']));
      const seconds = (from: number, to: number): number => (to - from) / 1000;
      assert.ok(seconds(at(find('CancellationScopeRequested')), at(delivery)) > CLEANUP_SECONDS, 'the delivery came in time');
      assert.ok(Math.abs(seconds(at(find('CancellationScopeDeliveryPrepared')), ends) - CLEANUP_SECONDS) < 1, `the cleanup time ends at ${String(delivery.payload['cleanup_ends_at'])}`);
      const undone = events.filter(({ event_type, payload }) => event_type === 'ActivityCompleted' && payload['activity_type'] === undo.name);
      // The cleanup time counts from `prepare`, so a late `deliver` leaves none of it.
      assert.deepEqual(undone.map((event) => at(event) > ends), [delay === 'deliver fails', true, true]);
      const replayed = await replay(flow as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
      assert.deepEqual(replayed.outcome === 'completed' ? replayed.result : replayed, cleaned);
    });
  }

  for (const stickyCacheSize of [100, 0]) {
    const mode = stickyCacheSize === 0 ? 'cold' : 'warm';
    for (const wait of Object.keys(waits)) {
      test(`${wait}: the cleanup runs, although no worker was there (${mode})`, { timeout: 90_000 }, (t) => delivered(t, wait, 'no worker polls', stickyCacheSize));
    }
    for (const delay of ['prepare fails', 'deliver fails'] as const) {
      test(`the cleanup runs, although ${delay.replace(' fails', '')} failed for a while (${mode})`, { timeout: 90_000 }, (t) => delivered(t, 'timer', delay, stickyCacheSize));
    }
  }
});
