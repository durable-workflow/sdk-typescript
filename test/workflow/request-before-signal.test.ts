// The run's cancellation and, behind it, a signal whose handler cancels a
// scope, in one workflow task. The worker that got them applies the request
// first, so the handler's `cancel()` is no step. A replay applies the messages
// of tasks without a step together, and SDK 0.7.0 made it one there.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { options } from './support.ts';

const stop = defineSignal('stop');
const other = defineSignal('other');
const slow = defineActivity('one.slow', { cancellationPolicy: 'wait_cancellation_completed', startToCloseTimeout: 120, retryPolicy: { maxAttempts: 1 } });
const clean = defineActivity('one.clean');
const flow = defineWorkflow(
  'one.flow',
  async (ctx) => {
    try {
      return await ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('stop'));
        return await scope.activity(slow);
      });
    } catch (error) {
      await ctx.cancellationShield(async () => {
        await ctx.activity(clean);
        await ctx.sleep(2);
        await ctx.activity(clean);
      });
      throw error;
    }
  },
  { signals: [stop, other] },
);

interface Recording {
  readonly server: string;
  readonly sdk: string;
  readonly runs: ReadonlyArray<{ readonly name: string; readonly worker_changed_after: number; readonly history: HistoryEvent[] }>;
}
const recording = JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'recorded', 'request-before-signal.json'), 'utf8')) as Recording;

type Result = Awaited<ReturnType<WorkflowRun['activate']>>;

async function replay(history: HistoryEvent[]): Promise<Result> {
  const run = new WorkflowRun(flow, { ...options({ routes: stubRoutes() }), decodePayload: (payload) => fromEnvelope(payload) });
  try {
    return await run.activate(structuredClone(history));
  } finally {
    run.dispose();
  }
}

const steps = ({ steps: all }: Result): string[] => all.map((step) => (step.kind === 'route' ? step.route : step.kind === 'command' ? step.command.type : 'other'));

describe(`A cancellation and then a signal in one task, recorded with SDK ${recording.sdk} on Server ${recording.server}`, () => {
  for (const { name, history: recorded } of recording.runs) {
    // Up to the delivery to the scope. After it, SDK 0.7.0 delivered the run's cancellation at a later step.
    const history = recorded.slice(0, recorded.findIndex((event) => event.event_type === 'CancellationScopeDelivered') + 1);
    const index = (type: string): number => history.findIndex((event) => event.event_type === type);

    test(`${name}: every point of the run replays`, async () => {
      for (let length = index('WorkflowStarted') + 1; length <= history.length; length++) {
        const result = await replay(history.slice(0, length));
        assert.ok(['open', 'failed'].includes(result.outcome), `after ${String(length)} events: ${JSON.stringify(result)}`);
      }
    });

    test(`${name}: the cleanup follows the delivery`, async () => {
      const result = await replay(history);
      assert.deepEqual([result.outcome, steps(result)], ['open', ['deliver-cancellation', 'schedule_activity']]);
    });
  }

  test('a task that gets both at once sends no request of its own', async () => {
    const { history } = recording.runs[0] as Recording['runs'][number];
    const applied = history.findLastIndex(({ event_type: type }) => type === 'MessageCursorAdvanced');
    assert.ok(!steps(await replay(history.slice(0, applied + 1))).includes('request_scope_cancellation'));
  });
});
