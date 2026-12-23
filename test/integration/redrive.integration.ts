// Redrive and repair against a real Native Server. A workflow defined with a
// revision registers its definition fingerprint, so Native records it at
// start and can redrive a run whose activity failed; the redriven run reuses
// the failed run's completed steps. Repair redispatches a run held after a
// worker's nondeterminism report. Workers replay cold (sticky cache 0).
// With DW_REPLAY_FIXTURE_DIR set, the redrive chain's histories are written
// there as the replay fixture test/workflow/fixtures/replay/redrive.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';

import {
  ApplicationFailure,
  defineActivity,
  defineSignal,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  implementActivity,
  replay,
  segment,
  ServerError,
  type WorkflowDefinition,
  WorkflowFailedError,
  type WorkerOptions,
} from '../../src/index.ts';
import { chargeOrder, prepareOrder, redriveOrder } from '../workflow/fixtures/replay/workflows.ts';
import { client, control, eventTypes, eventually, history, registered, skip, unique, withWorker } from './support.ts';

type AnyDefinition = WorkflowDefinition<readonly unknown[], unknown>;

/** Rejects with a ServerError of `status` and `reason`. */
async function refused(promise: Promise<unknown>, status: number, reason: string): Promise<ServerError> {
  let caught: ServerError | undefined;
  await assert.rejects(promise, (error: unknown) => {
    assert.ok(error instanceof ServerError, String(error));
    assert.equal(error.status, status, error.message);
    assert.equal(error.reason, reason, error.message);
    caught = error;
    return true;
  });
  return caught as ServerError;
}

async function failed(promise: Promise<unknown>): Promise<void> {
  await assert.rejects(promise, WorkflowFailedError);
}

function lastEvent(events: readonly { event_type: string; payload: Record<string, unknown> }[], type: string): Record<string, unknown> {
  const found = events.findLast((event) => event.event_type === type);
  assert.ok(found !== undefined, `no ${type} in ${eventTypes(events as never).join(',')}`);
  return found.payload;
}

describe('redrive against a real Native Server', { skip }, () => {
  test('a run whose activity failed is redriven, fails again, and its redrive completes on a fixed worker', async () => {
    const taskQueue = unique('ts-it-redrive');
    let fixed = false;
    let prepared = 0;
    let charged = 0;
    const activities = [
      implementActivity(prepareOrder, async (_ctx, id) => {
        prepared++;
        return `prepared ${id}`;
      }),
      implementActivity(chargeOrder, async (_ctx, order) => {
        charged++;
        if (!fixed) {
          throw ApplicationFailure.nonRetryable('card declined', 'PaymentDeclined');
        }
        return `charged ${order}`;
      }),
    ];
    await withWorker({ taskQueue, workflows: [redriveOrder], activities, stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const workflowId = unique('redrive-order');
      const source = await client().start(redriveOrder, { workflowId, taskQueue, args: ['o-1'] });
      await failed(source.result({ signal: AbortSignal.timeout(60_000) }));

      // Native recorded the revision at start and the failed charge as the boundary.
      const sourceEvents = await history(workflowId, source.runId as string);
      assert.equal(lastEvent(sourceEvents, 'WorkflowStarted')['workflow_definition_fingerprint'], 'revision:v1:r1');
      assert.equal(lastEvent(sourceEvents, 'WorkflowStarted')['workflow_definition_fingerprint_source'], 'worker');
      const failure = lastEvent(sourceEvents, 'WorkflowFailed');
      assert.equal(failure['failed_step_kind'], 'activity');
      assert.equal(failure['failed_step_sequence'], 5);

      // The first redrive fails again at the charge.
      const first = await source.redrive({ requestId: 'redrive-after-review' });
      assert.equal(first.workflowId, workflowId);
      assert.equal(first.sourceRunId, source.runId);
      assert.notEqual(first.runId, source.runId);
      assert.equal(first.resumeStepSequence, 5);
      assert.equal(typeof first.taskId, 'string');
      assert.equal(first.handle.runId, first.runId);
      await failed(first.handle.result({ signal: AbortSignal.timeout(60_000) }));

      // Redriving the source again returns the same new run.
      const again = await source.redrive();
      assert.equal(again.runId, first.runId);
      assert.equal(again.taskId, null);
      // The source is no longer the current run, so it cannot be repaired.
      await refused(source.repair(), 409, 'historical_run_command_rejected');

      const firstEvents = await history(workflowId, first.runId);
      const started = lastEvent(firstEvents, 'WorkflowStarted');
      assert.equal(started['recovery_kind'], 'redrive');
      assert.equal(started['continued_from_run_id'], source.runId);
      const reused = firstEvents.filter((event) => event.payload['reused_from_run_id'] === source.runId).map((event) => event.event_type);
      // With logical turns on, Native also copies the events that opened each step.
      const outcomes = reused.filter((type) => !['ActivityScheduled', 'ActivityStarted', 'TimerScheduled'].includes(type));
      assert.deepEqual(outcomes, ['ActivityCompleted', 'SideEffectRecorded', 'VersionMarkerRecorded', 'TimerFired']);
      assert.equal(lastEvent(firstEvents, 'WorkflowFailed')['failed_step_sequence'], 5);

      // A request id an earlier redrive of the workflow used is refused.
      await refused(first.handle.redrive({ requestId: 'redrive-after-review' }), 409, 'request_id_already_used');

      fixed = true;
      const second = await first.handle.redrive({ requestId: 'redrive-after-fix' });
      assert.equal(second.sourceRunId, first.runId);
      const result = await second.handle.result({ signal: AbortSignal.timeout(60_000) });
      const expected = { prepared: 'prepared o-1', token: 'token-o-1', pricing: 2, charged: 'charged prepared o-1' };
      assert.deepEqual(result, expected);
      // The prepared result was reused by both redrives; only the charge ran again.
      assert.equal(prepared, 1);
      assert.equal(charged, 3);
      await refused(client().handle(workflowId, second.runId).redrive(), 409, 'run_not_failed');

      const runs = [
        { run_id: source.runId as string, outcome: 'failed' as const },
        { run_id: first.runId, outcome: 'failed' as const },
        { run_id: second.runId, outcome: 'completed' as const },
      ];
      const recorded = [];
      for (const run of runs) {
        const events = (await client().handle(workflowId, run.run_id).history()) as unknown as HistoryEvent[];
        const records: string[] = [];
        const replayed = await replay(redriveOrder as unknown as AnyDefinition, events, {
          input: ['o-1'],
          decodePayload: (payload) => fromEnvelope(payload),
          logger: { info: (message) => records.push(message) },
        });
        assert.equal(replayed.outcome, run.outcome, JSON.stringify(replayed));
        assert.deepEqual(replayed.steps, []);
        assert.deepEqual(records, []);
        recorded.push({ ...run, input: ['o-1'], history: events });
      }

      const directory = process.env['DW_REPLAY_FIXTURE_DIR'];
      if (directory !== undefined && directory !== '') {
        const cluster = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
        writeFileSync(
          join(directory, 'redrive.json'),
          `${JSON.stringify(
            {
              description: `${redriveOrder.name} recorded on Native ${String(cluster['version'])}: a failed run, its redrive that failed again, and the redrive of that run that completed.`,
              workflow_type: redriveOrder.name,
              workflow_id: workflowId,
              runs: recorded,
              result,
            },
            null,
            2,
          )}\n`,
        );
      }
    });
  });

  test('a run whose activity timed out is redriven and completes', async () => {
    const taskQueue = unique('ts-it-redrive-timeout');
    const slow = defineActivity<[], string>('it.redrive.slow', { startToCloseTimeout: 1, retryPolicy: { maxAttempts: 1 } });
    const waits = defineWorkflow('it.redrive.waits', async (ctx) => ctx.activity(slow), { revision: 'r1' });
    let calls = 0;
    const run = async (): Promise<string> => {
      calls++;
      if (calls === 1) {
        await sleep(3_000);
      }
      return 'done';
    };
    await withWorker({ taskQueue, workflows: [waits], activities: [implementActivity(slow, run)] }, async () => {
      await registered(taskQueue);
      const workflowId = unique('redrive-timeout');
      const source = await client().start(waits, { workflowId, taskQueue });
      await failed(source.result({ signal: AbortSignal.timeout(60_000) }));
      assert.equal(lastEvent(await history(workflowId, source.runId as string), 'WorkflowFailed')['failed_step_sequence'], 1);
      const redriven = await source.redrive();
      assert.equal(await redriven.handle.result({ signal: AbortSignal.timeout(60_000) }), 'done');
      assert.equal(calls, 2);
    });
  });

  test('a redrive is refused while the workers register another revision, and accepted once the revision is back', async () => {
    const taskQueue = unique('ts-it-revision');
    const step = defineActivity<[], string>('it.revision.step', { retryPolicy: { maxAttempts: 1 } });
    let fixed = false;
    const activities = [
      implementActivity(step, async () => {
        if (!fixed) {
          throw ApplicationFailure.nonRetryable('not yet', 'NotYet');
        }
        return 'stepped';
      }),
    ];
    const revised = (revision: string) => defineWorkflow('it.revision.flow', async (ctx) => ctx.activity(step), { revision });
    const options = (revision: string): Omit<WorkerOptions, 'endpoint' | 'token'> => ({ taskQueue, workflows: [revised(revision)], activities, stickyCacheSize: 0 });
    const workflowId = unique('revision-flow');
    const source = await withWorker(options('r1'), async () => {
      await registered(taskQueue);
      const handle = await client().start('it.revision.flow', { workflowId, taskQueue });
      await failed(handle.result({ signal: AbortSignal.timeout(60_000) }));
      return handle;
    });
    await withWorker(options('r2'), async () => {
      await registered(taskQueue);
      await refused(source.redrive(), 409, 'workflow_definition_unavailable_or_changed');
    });
    fixed = true;
    await withWorker(options('r1'), async () => {
      await registered(taskQueue);
      const receipt = await source.redrive();
      assert.equal(receipt.resumeStepSequence, 1);
      assert.equal(await receipt.handle.result({ signal: AbortSignal.timeout(60_000) }), 'stepped');
    });
  });

  test('runs without a revision, failures in workflow code and completed runs are refused', async () => {
    const taskQueue = unique('ts-it-redrive-refusals');
    const step = defineActivity<[], string>('it.refusal.step', { retryPolicy: { maxAttempts: 1 } });
    const activities = [
      implementActivity(step, async () => {
        throw ApplicationFailure.nonRetryable('always', 'Always');
      }),
    ];
    const unrevised = defineWorkflow('it.refusal.unrevised', async (ctx) => ctx.activity(step));
    const throwing = defineWorkflow(
      'it.refusal.throwing',
      async () => {
        throw new Error('workflow code failed');
      },
      { revision: 'r1' },
    );
    const finishing = defineWorkflow('it.refusal.finishing', async () => 'done', { revision: 'r1' });
    await withWorker({ taskQueue, workflows: [unrevised, throwing, finishing], activities, stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const plain = await client().start(unrevised, { workflowId: unique('refusal-unrevised'), taskQueue });
      await failed(plain.result({ signal: AbortSignal.timeout(60_000) }));
      await refused(plain.redrive(), 409, 'workflow_definition_unavailable_or_changed');

      const thrown = await client().start(throwing, { workflowId: unique('refusal-throwing'), taskQueue });
      await failed(thrown.result({ signal: AbortSignal.timeout(60_000) }));
      await refused(thrown.redrive(), 409, 'unrecorded_failure_boundary');

      const done = await client().start(finishing, { workflowId: unique('refusal-finishing'), taskQueue });
      assert.equal(await done.result({ signal: AbortSignal.timeout(60_000) }), 'done');
      await refused(done.redrive(), 409, 'run_not_failed');
      await refused(client().handle(done.workflowId, 'no-such-run').redrive(), 404, 'run_not_found');
    });
  });
});

describe('repair against a real Native Server', { skip }, () => {
  const go = defineSignal<[]>('it.repair.go');
  const step = defineActivity<[string], string>('it.repair.step');

  test('a healthy run needs no repair, and replays with the RepairRequested record', async () => {
    const taskQueue = unique('ts-it-repair-healthy');
    const waiting = defineWorkflow(
      'it.repair.waiting',
      async (ctx) => {
        await ctx.waitForSignal(go);
        return 'released';
      },
      { signals: [go] },
    );
    await withWorker({ taskQueue, workflows: [waiting], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const handle = await client().start(waiting, { workflowId: unique('repair-healthy'), taskQueue });
      await eventually(async () => (eventTypes(await history(handle.workflowId, handle.runId as string)).includes('SignalWaitOpened') ? true : undefined));
      const receipt = await handle.repair();
      assert.equal(receipt.workflowId, handle.workflowId);
      assert.equal(receipt.runId, handle.runId);
      assert.equal(receipt.outcome, 'repair_not_needed');
      assert.equal(typeof receipt.commandId, 'string');
      assert.equal(typeof receipt.commandSequence, 'number');
      assert.equal(receipt.definitionRouting?.['blocked'], false);
      await handle.signal(go);
      assert.equal(await handle.result({ signal: AbortSignal.timeout(30_000) }), 'released');
      assert.ok(eventTypes(await history(handle.workflowId, handle.runId as string)).includes('RepairRequested'));
      await refused(handle.repair(), 409, 'run_not_active');
      await refused(client().handle(unique('repair-missing')).repair(), 404, 'instance_not_found');
    });
  });

  test('a run held after a nondeterminism report is redispatched by repair and completes on a fixed worker', async () => {
    const taskQueue = unique('ts-it-repair-blocked');
    let drift = false;
    const drifting = defineWorkflow(
      'it.repair.drifting',
      async (ctx) => {
        if (drift) {
          await ctx.sleep(1);
        } else {
          await ctx.activity(step, 'first');
        }
        await ctx.waitForSignal(go);
        return 'repaired';
      },
      { signals: [go] },
    );
    await withWorker({ taskQueue, workflows: [drifting], activities: [implementActivity(step, async (_ctx, value) => value)], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const handle = await client().start(drifting, { workflowId: unique('repair-blocked'), taskQueue });
      await eventually(async () => (eventTypes(await history(handle.workflowId, handle.runId as string)).includes('SignalWaitOpened') ? true : undefined));
      // The code changes under the run: the next task replays it, reports
      // nondeterminism, and Native holds the run instead of retrying.
      drift = true;
      await handle.signal(go);
      await eventually(async () => {
        const debug = await control().request<Record<string, unknown>>('debug workflow', `/workflows/${segment(handle.workflowId)}/debug`, { plane: 'control' });
        const latest = debug['latest_workflow_task_failure'] as Record<string, unknown> | null | undefined;
        return latest?.['replay_blocked'] === true && latest['reason'] === 'workflow_nondeterministic' ? true : undefined;
      });
      drift = false;
      const receipt = await handle.repair();
      assert.equal(receipt.outcome, 'repair_dispatched');
      assert.equal(await handle.result({ signal: AbortSignal.timeout(30_000) }), 'repaired');
      const types = eventTypes(await history(handle.workflowId, handle.runId as string));
      assert.ok(types.includes('RepairRequested'), types.join(','));
    });
  });
});
