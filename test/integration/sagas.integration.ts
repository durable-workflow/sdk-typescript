// The saga helper against a real Native Server. A cold worker (sticky
// cache 0) replays each workflow on every task. With DW_REPLAY_FIXTURE_DIR
// set, the trip histories are written there as the replay fixtures
// test/workflow/fixtures/replay/saga-compensated.json and
// saga-compensation-failed.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { ApplicationFailure, CancelledError, defineActivity, defineWorkflow, fromEnvelope, type HistoryEvent, implementActivity, replay, type WorkflowDefinition } from '../../src/index.ts';
import { sagaStep, sagaTrip, sagaUndo } from '../workflow/fixtures/replay/workflows.ts';
import { client, eventually, registered, skip, unique, withWorker } from './support.ts';

const step = implementActivity(sagaStep, (_ctx, name, fail) => {
  if (fail) {
    throw ApplicationFailure.nonRetryable(`${name} declined`, 'Declined');
  }
  return `done:${name}`;
});
const undo = implementActivity(sagaUndo, (_ctx, target, fail) => {
  if (fail) {
    throw ApplicationFailure.nonRetryable(`could not undo ${target}`, 'UndoFailed');
  }
  return `undone:${target}`;
});

/** The activities a history scheduled, in order, each as `type=result` or `type!failure message`. */
function scheduled(events: readonly HistoryEvent[]): string[] {
  return events
    .filter((event) => event.event_type === 'ActivityScheduled')
    .map((event) => {
      const type = String(event.payload['activity_type']).replace('it.saga.', '');
      const outcome = events.find((candidate) => candidate.payload['sequence'] === event.payload['sequence'] && ['ActivityCompleted', 'ActivityFailed'].includes(candidate.event_type));
      if (outcome?.event_type === 'ActivityCompleted') {
        return `${type}=${String(fromEnvelope(outcome.payload['result']))}`;
      }
      return `${type}!${String(outcome?.payload['message'] ?? 'open')}`;
    });
}

let releaseGate: () => void = () => undefined;
let gateStarted: () => void = () => undefined;
const gate = defineActivity<[string], string>('it.saga.gate');
const gateImplementation = implementActivity(gate, async (_ctx, target) => {
  gateStarted();
  await new Promise<void>((resolve) => {
    releaseGate = resolve;
  });
  return `undone:${target}`;
});

/** Registers a compensation, then waits on a long timer that the run's cancellation interrupts. */
const cancelForward = defineWorkflow('it.saga.cancel-forward', async (ctx) => {
  return ctx.saga().run(async (saga) => {
    const flight = await ctx.activity(sagaStep, 'flight', false);
    saga.addCompensation(sagaUndo, flight, false);
    await ctx.sleep(300);
    return 'booked';
  });
});

/**
 * The charge fails and the saga compensates; the hotel's compensation waits
 * on a gate while the run's cancellation is requested. The shield keeps the
 * cancellation from the compensations, and it reaches the timer after them.
 */
const cancelCompensation = defineWorkflow('it.saga.cancel-compensation', async (ctx) => {
  let compensated: string;
  try {
    await ctx.saga().run(async (saga) => {
      const flight = await ctx.activity(sagaStep, 'flight', false);
      saga.addCompensation(sagaUndo, flight, false);
      const hotel = await ctx.activity(sagaStep, 'hotel', false);
      saga.addCompensation(gate, hotel);
      await ctx.activity(sagaStep, 'charge', true);
    });
    compensated = 'not compensated';
  } catch (error) {
    compensated = error instanceof Error ? error.message : String(error);
  }
  try {
    await ctx.sleep(300);
  } catch (error) {
    if (error instanceof CancelledError) {
      return { compensated, cancelledAfter: true };
    }
    throw error;
  }
  return { compensated, cancelledAfter: false };
});

async function writeFixture(name: string, description: string, workflowId: string, runId: string, input: unknown[], events: HistoryEvent[], result: unknown): Promise<void> {
  const directory = process.env['DW_REPLAY_FIXTURE_DIR'];
  if (directory === undefined || directory === '') {
    return;
  }
  const cluster = await client().transport.request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
  writeFileSync(
    join(directory, name),
    `${JSON.stringify(
      {
        description: `${sagaTrip.name} recorded on Native ${String(cluster['version'])}: ${description}`,
        workflow_type: sagaTrip.name,
        workflow_id: workflowId,
        runs: [{ run_id: runId, input, outcome: 'completed', history: events }],
        result,
      },
      null,
      2,
    )}\n`,
  );
}

async function replayRecorded(definition: unknown, events: HistoryEvent[], input: unknown[]): Promise<{ outcome: string; steps: unknown[]; result?: unknown }> {
  return replay(definition as WorkflowDefinition<readonly unknown[], unknown>, events, { input, decodePayload: (payload) => fromEnvelope(payload) }) as Promise<{
    outcome: string;
    steps: unknown[];
    result?: unknown;
  }>;
}

describe('the saga helper against a real Native Server', { skip }, () => {
  test('a failed charge undoes the car, the hotel and the flight in reverse order', async () => {
    const taskQueue = unique('ts-it-saga');
    await withWorker({ taskQueue, workflows: [sagaTrip], activities: [step, undo], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const workflowId = unique('saga-trip');
      const handle = await client().start(sagaTrip, { workflowId, taskQueue, args: [false] });
      const result = await handle.result({ signal: AbortSignal.timeout(60_000) });
      assert.deepEqual(result, { outcome: 'compensated', initiating: 'charge declined', failureType: 'Declined' });
      const events = (await handle.history()) as unknown as HistoryEvent[];
      assert.deepEqual(scheduled(events), ['step=done:flight', 'step=done:hotel', 'step=done:car', 'step!charge declined', 'undo=undone:done:car', 'undo=undone:done:hotel', 'undo=undone:done:flight']);
      const replayed = await replayRecorded(sagaTrip, events, [false]);
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
      assert.deepEqual(replayed.result, result);
      await writeFixture('saga-compensated.json', 'a failed charge compensated in reverse order.', workflowId, handle.runId as string, [false], events, result);
    });
  });

  test('a failed compensation stops the saga with SagaCompensationFailed, keeping both failures', async () => {
    const taskQueue = unique('ts-it-saga-failed');
    await withWorker({ taskQueue, workflows: [sagaTrip], activities: [step, undo], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const workflowId = unique('saga-trip-failed');
      const handle = await client().start(sagaTrip, { workflowId, taskQueue, args: [true] });
      const result = await handle.result({ signal: AbortSignal.timeout(60_000) });
      assert.deepEqual(result, {
        outcome: 'compensation_failed',
        compensationName: sagaUndo.name,
        compensationActivityType: sagaUndo.name,
        compensationRegistrationOrder: 2,
        initiating: 'charge declined',
        compensation: 'could not undo done:hotel',
        message: `saga compensation ${sagaUndo.name} (registration 2) failed: could not undo done:hotel; initiating failure: charge declined`,
      });
      const events = (await handle.history()) as unknown as HistoryEvent[];
      // The flight's compensation, registered before the failed one, never runs.
      assert.deepEqual(scheduled(events), ['step=done:flight', 'step=done:hotel', 'step=done:car', 'step!charge declined', 'undo=undone:done:car', 'undo!could not undo done:hotel']);
      const replayed = await replayRecorded(sagaTrip, events, [true]);
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
      assert.deepEqual(replayed.result, result);
      await writeFixture('saga-compensation-failed.json', "the hotel's compensation fails, so the flight's never runs.", workflowId, handle.runId as string, [true], events, result);
    });
  });

  test('a run cancelled at a forward step still compensates, and closes as cancelled', async () => {
    const taskQueue = unique('ts-it-saga-cancel');
    await withWorker({ taskQueue, workflows: [cancelForward], activities: [step, undo], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const handle = await client().start(cancelForward, { workflowId: unique('saga-cancel'), taskQueue });
      await eventually(async () => ((await handle.history()).some((event) => event.event_type === 'TimerScheduled') ? true : undefined));
      await handle.requestCancellation('trip abandoned');
      const description = await eventually(async () => {
        const current = await handle.describe();
        return current.isTerminal ? current : undefined;
      }, 60_000);
      assert.equal(description.status, 'cancelled');
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      assert.deepEqual(scheduled(events), ['step=done:flight', 'undo=undone:done:flight']);
      for (const type of ['CooperativeCancellationRequested', 'CooperativeCancellationDelivered', 'ActivityCompleted', 'WorkflowCancelled']) {
        assert.ok(types.includes(type), `history records ${type}: ${types.join(',')}`);
      }
      const replayed = await replayRecorded(cancelForward, events, []);
      assert.equal(replayed.outcome, 'failed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    });
  });

  test("a cancellation requested while the saga compensates is held back until the compensations finish", async () => {
    const taskQueue = unique('ts-it-saga-shield');
    const started = new Promise<void>((resolve) => {
      gateStarted = resolve;
    });
    await withWorker({ taskQueue, workflows: [cancelCompensation], activities: [step, undo, gateImplementation], stickyCacheSize: 0 }, async () => {
      await registered(taskQueue);
      const handle = await client().start(cancelCompensation, { workflowId: unique('saga-shield'), taskQueue });
      await started;
      await handle.requestCancellation('while compensating');
      await eventually(async () => ((await handle.history()).some((event) => event.event_type === 'CooperativeCancellationRequested') ? true : undefined));
      // Let the run take the request's workflow task before the gate opens.
      await new Promise((resolve) => setTimeout(resolve, 1500));
      releaseGate();
      const description = await eventually(async () => {
        const current = await handle.describe();
        return current.isTerminal ? current : undefined;
      }, 60_000);
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      assert.deepEqual(scheduled(events), ['step=done:flight', 'step=done:hotel', 'step!charge declined', 'gate=undone:done:hotel', 'undo=undone:done:flight']);
      const delivered = events.find((event) => event.event_type === 'CooperativeCancellationDelivered');
      assert.equal(delivered?.payload['call_kind'], 'timer', 'the cancellation reaches the timer after the compensations');
      assert.equal(description.status, 'cancelled');
      const replayed = await replayRecorded(cancelCompensation, events, []);
      assert.deepEqual(replayed.steps, []);
    });
  });
});
