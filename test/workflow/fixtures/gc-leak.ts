// Run with --expose-gc. Leaves workflows suspended on unresolved awaits at task
// completion, drops them, forces collection, and reports which workflow
// closures, contexts and AbortSignal listeners are still alive.
//
// Every case allocates a marker object and a 64 KiB ArrayBuffer that only the
// workflow's closures reach, and registers the marker, the workflow context,
// the run and an abort listener with a FinalizationRegistry. A leak keeps the
// registrations alive and the ArrayBuffers counted in memoryUsage().

import { getEventListeners } from 'node:events';

import {
  defineActivity,
  defineWorkflow,
  type HistoryEvent,
  RunCache,
  type WorkflowContext,
  WorkflowRun,
  type WorkflowRunOptions,
} from '../../../src/index.ts';
import { stubRoutes } from '../../corpus/harness.ts';

declare const gc: (() => void) | undefined;

if (typeof gc !== 'function') {
  throw new Error('run with --expose-gc');
}

const RUNS = Number(process.argv[2] ?? 200);
const PAYLOAD_BYTES = 64 * 1024;
const started: HistoryEvent[] = [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }];
const redriven: HistoryEvent[] = [
  { sequence: 1, event_type: 'WorkflowStarted', payload: { recovery_kind: 'redrive', continued_from_run_id: 'gc-source', workflow_run_id: 'gc-run' } },
  {
    sequence: 2,
    event_type: 'ActivityCompleted',
    payload: { sequence: 1, activity_type: 'gc.work', activity_execution_id: 'ax-1', result: 'done', reused_from_run_id: 'gc-source', reused_recorded_at: '2026-12-20T00:00:00+00:00' },
  },
  { sequence: 3, event_type: 'ActivityScheduled', payload: { sequence: 2, activity_type: 'gc.other', activity_execution_id: 'ax-2' } },
  { sequence: 4, event_type: 'ActivityFailed', payload: { sequence: 2, activity_type: 'gc.other', activity_execution_id: 'ax-2', message: 'failed' } },
];
const work = defineActivity<[], string>('gc.work');
const other = defineActivity<[], string>('gc.other');

const finalized = new Map<string, number>();
const registry = new FinalizationRegistry<string>((label) => {
  finalized.set(label, (finalized.get(label) ?? 0) + 1);
});
const registered = new Map<string, number>();

function track(label: string, value: object): void {
  registered.set(label, (registered.get(label) ?? 0) + 1);
  registry.register(value, label);
}

/** A long-lived worker signal, as a shutdown signal would be. */
const workerSignal = new AbortController().signal;

type Body = (ctx: WorkflowContext, hold: () => void) => Promise<unknown>;

const cases: Record<string, Body> = {
  // A plain await on an activity that never completes.
  activity: async (ctx, hold) => {
    await ctx.activity(work);
    hold();
  },
  // A race whose members never settle, with a listener on the root signal.
  race: async (ctx, hold) => {
    ctx.signal.addEventListener('abort', hold);
    const winner = await ctx.race({ work: ctx.activity(work), tick: ctx.sleep(60) });
    hold();
    return winner.key;
  },
  // A group with member branches that awaited helpers first.
  group: async (ctx, hold) => {
    const values = await ctx.all([
      async (m) => {
        await Promise.resolve();
        const value = await m.activity(work);
        hold();
        return value;
      },
      ctx.activity(other),
    ]);
    hold();
    return values;
  },
  // A cancellation scope whose body waits on a timer, with a scope signal listener.
  scope: async (ctx, hold) => {
    await ctx.cancellationScope(async (scope) => {
      scope.signal.addEventListener('abort', hold);
      await scope.sleep(3600);
      hold();
    });
  },
  // A signal to another workflow, suspended until the next task records its outcome.
  'external-signal': async (ctx, hold) => {
    const sent = await ctx.signalExternalWorkflow('gc-target', 'gc.ping', 1);
    hold();
    return sent.delivered;
  },
  // A saga suspended on a compensation, with the run's cancellation shielded.
  saga: async (ctx, hold) => {
    const saga = ctx.saga();
    saga.addCompensation(work);
    saga.addCompensation('release', async (root) => {
      await root.activity(other);
      hold();
    });
    await saga.compensate(new Error('the forward step failed'));
    hold();
  },
  // A redriven run: a reused activity result, then a caught activity
  // failure the engine keeps as a fail_workflow boundary, then a new await.
  redriven: async (ctx, hold) => {
    await ctx.activity(work);
    let failure: unknown = null;
    try {
      await ctx.activity(other);
    } catch (error) {
      failure = error;
    }
    await ctx.activity(work);
    hold();
    return failure;
  },
  // A non-durable promise that never resolves.
  'native-never': async (_ctx, hold) => {
    await new Promise(() => {});
    hold();
  },
  // Steps awaited at once without a combinator of the SDK.
  'plain-steps': async (ctx, hold) => {
    await Promise.all([ctx.activity(work), ctx.activity(other)]);
    hold();
  },
  // A workflow the SDK refused (a condition awaited beside another step).
  refused: async (ctx, hold) => {
    await Promise.all([ctx.condition('ready', () => false), ctx.activity(other)]);
    hold();
  },
};

interface Variant {
  name: string;
  /** dispose the run after the task, or just drop it */
  dispose: boolean;
  /** pass the long-lived worker signal to the run */
  signal: boolean;
  /** keep the run in a sticky cache, then evict it */
  sticky: boolean;
}

const variants: Variant[] = [
  { name: 'disposed', dispose: true, signal: false, sticky: false },
  { name: 'dropped', dispose: false, signal: false, sticky: false },
  { name: 'disposed-with-worker-signal', dispose: true, signal: true, sticky: false },
  { name: 'dropped-with-worker-signal', dispose: false, signal: true, sticky: false },
  { name: 'sticky-evicted', dispose: false, signal: true, sticky: true },
];

const retained: unknown[] = [];

async function suspend(caseName: string, body: Body, variant: Variant, cache: RunCache, index: number, retain: boolean) {
  const label = `${caseName}/${variant.name}`;
  const marker = { label, payload: new ArrayBuffer(PAYLOAD_BYTES) };
  track(`${label}#closure`, marker);
  const hold = () => {
    // The workflow's closures reach the marker and its payload.
    if (marker.payload.byteLength === 0) {
      throw new Error('unreachable');
    }
  };
  track(`${label}#listener`, hold);
  const definition = defineWorkflow(`gc.${caseName}`, async (ctx: WorkflowContext) => {
    track(`${label}#context`, ctx);
    return body(ctx, hold);
  });
  const options: WorkflowRunOptions = { routes: stubRoutes() };
  if (variant.signal) {
    options.signal = workerSignal;
  }
  const run = new WorkflowRun(definition as never, options);
  track(`${label}#run`, run);
  const result = await run.activate(caseName === 'redriven' ? redriven : started);
  if (caseName === 'refused' ? result.outcome !== 'refused' : result.outcome !== 'open') {
    throw new Error(`${label}: unexpected outcome ${result.outcome}`);
  }
  if (retain) {
    retained.push(run);
  } else if (variant.sticky) {
    cache.set(`${label}-${index}`, run);
  } else if (variant.dispose) {
    run.dispose();
  }
}

async function collect(): Promise<void> {
  for (let round = 0; round < 12; round++) {
    (gc as () => void)();
    await new Promise((resolve) => setImmediate(resolve));
  }
}

await collect();
const baseline = process.memoryUsage();
const cache = new RunCache(4);
for (const [caseName, body] of Object.entries(cases)) {
  for (const variant of variants) {
    for (let index = 0; index < RUNS; index++) {
      // Negative control: the very first run of the activity case is kept.
      const retain = caseName === 'activity' && variant.name === 'disposed' && index === 0;
      await suspend(caseName, body, variant, cache, index, retain);
    }
  }
}
const cachedBeforeClear = cache.size;
cache.clear();
await collect();
const after = process.memoryUsage();

const report: Record<string, { registered: number; finalized: number }> = {};
for (const [label, count] of registered) {
  report[label] = { registered: count, finalized: finalized.get(label) ?? 0 };
}
console.log(
  JSON.stringify({
    node: process.version,
    runs_per_case: RUNS,
    payload_bytes: PAYLOAD_BYTES,
    retained_runs: retained.length,
    cached_before_clear: cachedBeforeClear,
    worker_signal_abort_listeners: getEventListeners(workerSignal, 'abort').length,
    array_buffers_baseline: baseline.arrayBuffers,
    array_buffers_after: after.arrayBuffers,
    heap_used_baseline: baseline.heapUsed,
    heap_used_after: after.heapUsed,
    report,
  }),
);
