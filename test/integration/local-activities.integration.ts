// Local activities against a real Native Server: completions, retries with
// backoff, a non-retryable failure, a start-to-close timeout and heartbeats,
// on a warm worker and on one that replays every task cold. Each run's
// recorded history is then replayed offline, where nothing runs again.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ActivityFailure,
  ApplicationFailure,
  defineActivity,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  implementActivity,
  replay,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { client, registered, skip, unique, withWorker } from './support.ts';

const lookup = defineActivity<[string], string>('it.local.lookup');
const flaky = defineActivity<[string], string>('it.local.flaky', { retryPolicy: { maxAttempts: 3, backoffSeconds: [1] } });
const declined = defineActivity<[string], string>('it.local.declined', { retryPolicy: { maxAttempts: 3 } });
const slow = defineActivity<[string], string>('it.local.slow', { startToCloseTimeout: 1 });
const remote = defineActivity<[string], string>('it.local.remote');

const checkout = defineWorkflow('it.local.checkout', async (ctx, name: string) => {
  const looked = await ctx.localActivity(lookup, name);
  const retried = await ctx.localActivity(flaky, looked);
  let failure: unknown = null;
  try {
    await ctx.localActivity(declined, retried);
  } catch (error) {
    failure = error instanceof ActivityFailure ? { type: error.failureType, message: error.message, nonRetryable: error.nonRetryable } : String(error);
  }
  let timeout: unknown = null;
  try {
    await ctx.localActivity(slow, retried);
  } catch (error) {
    timeout = error instanceof ActivityFailure ? error.timeoutKind : String(error);
  }
  const shipped = await ctx.activity(remote, retried);
  const confirmed = await ctx.localActivity(lookup, shipped);
  return { looked, retried, failure, timeout, shipped, confirmed };
});

/** Implementations that count their calls per run, so a replayed local activity would show. */
function implementations(calls: Map<string, number>) {
  const count = (key: string): number => {
    const next = (calls.get(key) ?? 0) + 1;
    calls.set(key, next);
    return next;
  };
  return [
    implementActivity(lookup, async (ctx, name) => {
      count(`${String(ctx.info.runId)}:lookup:${name}`);
      await ctx.heartbeat({ message: 'looking up', current: 1, total: 1 });
      return `found ${name}`;
    }),
    implementActivity(flaky, async (ctx, value) => {
      if (count(`${String(ctx.info.runId)}:flaky`) === 1) {
        throw new ApplicationFailure('try again', { type: 'Transient' });
      }
      return `${value} after ${ctx.info.attemptNumber} attempts`;
    }),
    implementActivity(declined, async (ctx, _value) => {
      count(`${String(ctx.info.runId)}:declined`);
      throw ApplicationFailure.nonRetryable('card declined', 'Declined', { code: 51 });
    }),
    implementActivity(slow, (ctx, _value) => {
      count(`${String(ctx.info.runId)}:slow`);
      return new Promise<string>((_resolve, reject) => {
        ctx.signal.addEventListener('abort', () => {
          reject(new Error('stopped'));
        });
      });
    }),
    implementActivity(remote, async (_ctx, value) => `shipped ${value}`),
  ];
}

async function replayRecorded(events: readonly HistoryEvent[], input: unknown[]): Promise<unknown> {
  const result = await replay(checkout as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { input, decodePayload: (payload) => fromEnvelope(payload) });
  assert.equal(result.outcome, 'completed', JSON.stringify(result));
  assert.deepEqual(result.steps, [], 'replaying the recorded history sends nothing new');
  return result.outcome === 'completed' ? result.result : undefined;
}

const expected = {
  looked: 'found ada',
  retried: 'found ada after 2 attempts',
  failure: { type: 'Declined', message: 'card declined', nonRetryable: true },
  timeout: 'start_to_close',
  shipped: 'shipped found ada after 2 attempts',
  confirmed: 'found shipped found ada after 2 attempts',
};

describe('local activities against a real Native Server', { skip }, () => {
  for (const stickyCacheSize of [100, 0]) {
    test(`run in the workflow task and replay from history (${stickyCacheSize === 0 ? 'every task cold' : 'warm'})`, async () => {
      const taskQueue = unique('ts-it-local');
      const calls = new Map<string, number>();
      await withWorker({ taskQueue, workflows: [checkout], activities: implementations(calls), stickyCacheSize }, async (worker) => {
        await registered(taskQueue);
        const registration = worker.registration?.serverCapabilities['local_activities'] as Record<string, unknown> | undefined;
        assert.equal(registration?.['supported'], true);
        const handle = await client().start(checkout, { workflowId: unique('local'), taskQueue, args: ['ada'] });
        assert.deepEqual(await handle.result({ signal: AbortSignal.timeout(60_000) }), expected);
        const runId = handle.runId as string;
        assert.equal(calls.get(`${runId}:lookup:ada`), 1, 'a recorded local activity never runs again, warm or cold');
        assert.equal(calls.get(`${runId}:flaky`), 2);
        assert.equal(calls.get(`${runId}:declined`), 1, 'a non-retryable failure is not retried');
        assert.equal(calls.get(`${runId}:slow`), 1);

        const events = (await handle.history()) as unknown as HistoryEvent[];
        const scheduled = events.filter((event) => event.event_type === 'ActivityScheduled');
        assert.deepEqual(
          scheduled.map((event) => [event.payload['activity_type'], event.payload['execution_mode'] ?? 'remote']),
          [
            ['it.local.lookup', 'local'],
            ['it.local.flaky', 'local'],
            ['it.local.declined', 'local'],
            ['it.local.slow', 'local'],
            ['it.local.remote', 'remote'],
            ['it.local.lookup', 'local'],
          ],
        );
        const types = events.map((event) => event.event_type);
        for (const type of ['ActivityHeartbeatRecorded', 'ActivityRetryScheduled', 'ActivityFailed', 'ActivityTimedOut']) {
          assert.ok(types.includes(type), `history records ${type}`);
        }
        const retry = events.find((event) => event.event_type === 'ActivityRetryScheduled');
        assert.equal(retry?.payload['retry_backoff_seconds'], 1);
        assert.deepEqual(await replayRecorded(events, ['ada']), expected);
      });
    });
  }
});
