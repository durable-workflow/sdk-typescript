// Patch deprecation, schedule origin, history budget, continue-as-new target
// builds and timeout cleanup against a real Native Server. With
// DW_REPLAY_FIXTURE_DIR set, the recorded histories are written there as the
// replay fixtures test/workflow/fixtures/replay/versioning-scheduled.json and
// timeout-cleanup.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import {
  defineWorkflow,
  fromEnvelope,
  implementActivity,
  type HistoryEvent,
  replay,
  segment,
  TimeoutCleanupNotSupportedError,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { cleanupStep, echo, scheduledBudget, timeoutCleanup } from '../workflow/fixtures/replay/workflows.ts';
import { client, control, eventTypes, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const echoActivity = implementActivity(echo, async (_ctx, value) => value);

async function writeFixture(file: string, fixture: Record<string, unknown>): Promise<void> {
  const directory = process.env['DW_REPLAY_FIXTURE_DIR'];
  if (directory === undefined || directory === '') {
    return;
  }
  const cluster = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
  const description = `${String(fixture['description'])} Recorded on Native ${String(cluster['version'])}.`;
  writeFileSync(join(directory, file), `${JSON.stringify({ ...fixture, description }, null, 2)}\n`);
}

const patchedFirst = defineWorkflow('it.versioning.deprecate', async (ctx) => {
  const patched = await ctx.patched('it-versioning-change');
  await ctx.activity(echo, patched ? 2 : 1);
  return patched ? 'new' : 'old';
});

const deprecatedLater = defineWorkflow('it.versioning.deprecate', async (ctx) => {
  await ctx.deprecatePatch('it-versioning-change');
  await ctx.activity(echo, 2);
  return 'new';
});

describe('versioning and time control against a real Native Server', { skip }, () => {
  test('a history recorded with patched() replays with deprecatePatch(), and a new run records the same marker', async () => {
    const taskQueue = unique('ts-it-deprecate');
    await withWorker({ taskQueue, workflows: [patchedFirst], activities: [echoActivity] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(patchedFirst, { workflowId: unique('deprecate'), taskQueue });
      assert.equal(await handle.result({ signal: AbortSignal.timeout(60_000) }), 'new');
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const marker = events.find((event) => event.event_type === 'VersionMarkerRecorded');
      assert.ok(marker !== undefined, eventTypes(events as never).join(','));
      assert.equal(marker.payload['change_id'], 'it-versioning-change');
      assert.equal(marker.payload['version'], 1);
      const replayed = await replay(deprecatedLater as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    });
    const later = unique('ts-it-deprecate');
    await withWorker({ taskQueue: later, workflows: [deprecatedLater], activities: [echoActivity] }, async () => {
      await registered(later);
      const handle = await client().start(deprecatedLater, { workflowId: unique('deprecate'), taskQueue: later });
      assert.equal(await handle.result({ signal: AbortSignal.timeout(60_000) }), 'new');
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const marker = events.find((event) => event.event_type === 'VersionMarkerRecorded');
      assert.deepEqual([marker?.payload['change_id'], marker?.payload['version']], ['it-versioning-change', 1]);
      const replayed = await replay(patchedFirst as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
    });
  });

  test('a scheduled run reads its schedule origin and records the history budget', async () => {
    const taskQueue = unique('ts-it-scheduled');
    await withWorker({ taskQueue, workflows: [scheduledBudget], activities: [echoActivity], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const scheduleId = unique('origin');
      const schedule = await client().createSchedule({
        scheduleId,
        spec: { intervals: [{ everySeconds: 3600 }] },
        action: { workflow: scheduledBudget, taskQueue },
        overlapPolicy: 'allow_all',
      });
      try {
        const triggered = await schedule.trigger();
        assert.ok(triggered.workflowId !== null && triggered.runId !== null, JSON.stringify(triggered));
        const handle = client().handle(triggered.workflowId);
        const result = (await handle.result({ signal: AbortSignal.timeout(60_000) })) as {
          origin: { scheduleId: string; occurrenceTime: string | null; triggerNumber: number | null };
          before: { eventCount: number; continueAsNewRecommended: boolean; pressure: string | null };
          after: { eventCount: number };
        };
        const events = (await history(triggered.workflowId, triggered.runId)) as unknown as HistoryEvent[];
        const fire = events.find((event) => event.event_type === 'ScheduleTriggered');
        assert.ok(fire !== undefined, eventTypes(events as never).join(','));
        assert.equal(result.origin.scheduleId, scheduleId);
        assert.equal(result.origin.occurrenceTime, fire.payload['occurrence_time'] ?? null);
        assert.equal(result.origin.triggerNumber, fire.payload['trigger_number'] ?? null);
        assert.ok(result.before.eventCount > 0, JSON.stringify(result));
        assert.ok(result.after.eventCount > result.before.eventCount, JSON.stringify(result));
        assert.equal(result.before.continueAsNewRecommended, false);
        const budgets = events.filter((event) => event.event_type === 'SideEffectRecorded');
        assert.equal(budgets.length, 2, eventTypes(events as never).join(','));

        const replayed = await replay(scheduledBudget as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
        assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
        assert.deepEqual(replayed.steps, []);
        assert.deepEqual((replayed as { result: unknown }).result, result);
        await writeFixture('versioning-scheduled.json', {
          description: `${scheduledBudget.name}, started by a schedule trigger: a deprecated patch, two history budget readings around an activity, and the schedule origin.`,
          workflow_type: scheduledBudget.name,
          workflow_id: triggered.workflowId,
          runs: [{ run_id: triggered.runId, input: [], outcome: 'completed', history: events }],
          result,
        });
      } finally {
        await schedule.delete();
      }
    });
  });

  test('continue-as-new keeps the inherited build, and a promoted build the queue lacks fails the task for a retry', async () => {
    const taskQueue = unique('ts-it-target');
    const inherited = defineWorkflow('it.versioning.inherited', async (ctx, round: number) => {
      if (round === 0) {
        await ctx.continueAsNew([1], { targetBuild: 'inherited' });
      }
      return round;
    });
    const promoted = defineWorkflow('it.versioning.promoted', async (ctx) => {
      await ctx.continueAsNew([], { targetBuild: 'promoted' });
    });
    await withWorker({ taskQueue, workflows: [inherited, promoted] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(inherited, { workflowId: unique('inherited'), taskQueue, args: [0] });
      assert.equal(await handle.result({ signal: AbortSignal.timeout(60_000) }), 1);

      const first = await history(handle.workflowId, handle.runId as string);
      const continued = first.find((event) => event.event_type === 'WorkflowContinuedAsNew');
      assert.equal((continued?.payload['build_transition'] as Record<string, unknown> | undefined)?.['resolution'], 'inherited', JSON.stringify(continued?.payload));

      // Native records the refusal on the task, which the run's observation
      // reports, and keeps the run open for a later attempt.
      const stuck = await client().start(promoted, { workflowId: unique('promoted'), taskQueue });
      const refusal = await eventually(async () => {
        const raw = await control().request<Record<string, unknown>>('observe run', `/workflows/${segment(stuck.workflowId)}/runs/${segment(stuck.runId as string)}/observation`, { plane: 'control' });
        const recorded = raw['continue_as_new_refusal'];
        return recorded !== null && typeof recorded === 'object' ? (recorded as Record<string, unknown>) : undefined;
      });
      assert.equal(refusal['reason'], 'promoted_build_unavailable', JSON.stringify(refusal));
      assert.equal((await stuck.describe()).isTerminal, false);
      await stuck.terminate('test done');
    });
  });

  test('a child reserves its own cleanup time; cleanup that fails closes the child timed out with failed cleanup', async () => {
    const taskQueue = unique('ts-it-child-cleanup');
    const child = defineWorkflow('it.timeout.child', async (ctx) => {
      try {
        await ctx.sleep(3600);
      } catch (error) {
        if (error instanceof Error && 'cancellationCause' in error && error.cancellationCause === 'timeout') {
          throw new Error('cleanup could not release the hold');
        }
        throw error;
      }
      return 'not interrupted';
    });
    const parent = defineWorkflow('it.timeout.parent', async (ctx) => {
      try {
        return await ctx.child(child, { workflowId: `${ctx.workflowId}-child`, executionTimeoutSeconds: 6, timeoutCleanupSeconds: 3 });
      } catch (error) {
        return `child: ${error instanceof Error ? error.message : String(error)}`;
      }
    });
    await withWorker({ taskQueue, workflows: [parent, child] }, async () => {
      await registered(taskQueue);
      const workflowId = unique('child-cleanup');
      const handle = await client().start(parent, { workflowId, taskQueue });
      const result = await handle.result({ signal: AbortSignal.timeout(60_000) });
      assert.match(String(result), /^child: /);
      const childHandle = client().handle(`${workflowId}-child`);
      const description = await childHandle.describe();
      const events = await history(`${workflowId}-child`, description.runId);
      const types = eventTypes(events);
      assert.ok(types.includes('WorkflowTimeoutCleanupStarted'), types.join(','));
      const closed = events.find((event) => event.event_type === 'WorkflowTimedOut');
      assert.equal((closed?.payload['timeout_cleanup'] as Record<string, unknown> | undefined)?.['outcome'], 'failed', JSON.stringify(closed?.payload));
      const replayed = await replay(child as unknown as WorkflowDefinition<readonly unknown[], unknown>, events as unknown as HistoryEvent[], { decodePayload: (payload) => fromEnvelope(payload) });
      assert.equal(replayed.outcome, 'failed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    });
  });

  test('a start that reserves timeout cleanup with no capable worker is refused', async () => {
    const taskQueue = unique('ts-it-nocleanup');
    await assert.rejects(
      client().start(timeoutCleanup, { workflowId: unique('nocleanup'), taskQueue, executionTimeoutSeconds: 30, timeoutCleanupSeconds: 10 }),
      (error: unknown) => error instanceof TimeoutCleanupNotSupportedError && error.taskQueue === taskQueue && error.status === 422,
    );
  });

  test('the work deadline interrupts the workflow, which cleans up and closes timed out with completed cleanup', async () => {
    const taskQueue = unique('ts-it-cleanup');
    const released: string[] = [];
    await withWorker(
      {
        taskQueue,
        workflows: [timeoutCleanup],
        activities: [
          implementActivity(cleanupStep, async (_ctx, what) => {
            released.push(what);
            return what;
          }),
        ],
        stickyCacheSize: 0,
      },
      async () => {
        await registered(taskQueue);
        const workflowId = unique('cleanup');
        const handle = await client().start(timeoutCleanup, { workflowId, taskQueue, executionTimeoutSeconds: 8, timeoutCleanupSeconds: 5 });
        const events = await eventually(
          async () => {
            const recorded = (await history(workflowId, handle.runId as string)) as unknown as HistoryEvent[];
            return recorded.some((event) => event.event_type === 'WorkflowTimedOut') ? recorded : undefined;
          },
          60_000,
          500,
        );
        const types = events.map((event) => event.event_type);
        assert.ok(types.includes('WorkflowTimeoutCleanupStarted'), types.join(','));
        const closed = events.find((event) => event.event_type === 'WorkflowTimedOut') as HistoryEvent;
        assert.deepEqual((closed.payload['timeout_cleanup'] as Record<string, unknown>)['outcome'], 'completed', JSON.stringify(closed.payload));
        assert.deepEqual(released, ['released']);

        const replayed = await replay(timeoutCleanup as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
        assert.equal(replayed.outcome, 'failed', JSON.stringify(replayed));
        assert.deepEqual(replayed.steps, []);
        assert.equal((replayed as { failure: { type: string } }).failure.type, 'CancelledError');
        await writeFixture('timeout-cleanup.json', {
          description: `${timeoutCleanup.name}: the work deadline interrupts a timer, the workflow runs a cleanup activity and lets the interruption escape, and the run closes timed out with completed cleanup.`,
          workflow_type: timeoutCleanup.name,
          workflow_id: workflowId,
          runs: [{ run_id: handle.runId, input: [], outcome: 'failed', history: events }],
          result: null,
        });
      },
    );
  });
});
