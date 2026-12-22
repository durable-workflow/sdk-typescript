// Every event type that the Server can record is one this SDK has decided about.
// A new one in the Server's schema fails here first, and not in a user's run.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay, type WorkflowDefinition } from '../../src/index.ts';
import { CLOSE_EVENTS, CLOSING_EVENTS, FOREIGN_EVENTS, INFORMATION_EVENTS, RECORD_EVENTS, START_PREFIX_EVENTS, WAKE_EVENTS } from '../../src/workflow/protocol.ts';
import { options } from './support.ts';

const fixture = (name: string): unknown => JSON.parse(readFileSync(join(import.meta.dirname, '..', '..', 'fixtures', 'history', name), 'utf8'));

/** Recorded in a schedule's own history, never in a run's. */
const SCHEDULE_EVENTS = ['ScheduleCreated', 'SchedulePaused', 'ScheduleResumed', 'ScheduleUpdated', 'ScheduleDeleted', 'ScheduleTriggerSkipped'];
/** Starts the run. */
const FIRST_EVENTS = ['WorkflowStarted'];
/** Recorded only after a run closed. Replay ends at the close. */
const AFTER_CLOSE_EVENTS = ['ArchiveRequested', 'WorkflowArchived'];

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const release = defineSignal<[]>('fixture.dev-server-start-options.release');
const waiting = defineWorkflow(
  'fixture.dev-server-start-options',
  async (ctx) => {
    await ctx.waitForSignal(release);
    return 'released';
  },
  { signals: [release] },
) as Definition;

const recorded = fixture('duplicate-start-refusals.json') as { history: Array<{ sequence: number; type: string; payload: Record<string, unknown> }>; expected: { result: string } };
const history: HistoryEvent[] = recorded.history.map(({ sequence, type, payload }) => ({ sequence, event_type: type, payload }));

describe('history event types', () => {
  test('the SDK knows every type in the schema of the Server', () => {
    const schema = fixture('event-payloads.schema.json') as { $defs: { historyEventType: { enum: string[] } } };
    const known = new Set([
      ...[CLOSE_EVENTS, CLOSING_EVENTS, FOREIGN_EVENTS, INFORMATION_EVENTS, RECORD_EVENTS, START_PREFIX_EVENTS, WAKE_EVENTS].flatMap((types) => [...types]),
      ...SCHEDULE_EVENTS,
      ...FIRST_EVENTS,
      ...AFTER_CLOSE_EVENTS,
    ]);
    const types = schema.$defs.historyEventType.enum;
    assert.ok(types.length >= 78);
    assert.deepEqual(types.filter((type) => !known.has(type)), [], 'decide in src/workflow/protocol.ts what replay does with these');
    assert.deepEqual([...known].filter((type) => !types.includes(type)), [], 'the Server does not record these');
  });

  test("a refused start with the run's workflow id doesn't stop the run", async () => {
    const closed = history.findIndex((event) => event.event_type === 'WorkflowCompleted');
    assert.equal(history.filter((event) => event.event_type === 'StartRejected').length, 3);
    const decode = { decodePayload: (payload: unknown) => fromEnvelope(payload as never) };
    const complete = await replay(waiting, history, { ...options(), ...decode });
    assert.equal(complete.outcome, 'completed', JSON.stringify(complete));
    assert.deepEqual(complete.steps, []);
    const open = await replay(waiting, history.slice(0, closed), { ...options(), ...decode });
    assert.equal(open.outcome, 'completed', JSON.stringify(open));
    assert.equal(open.steps.length, 1);
  });

  test('an unknown event is passed over, unless it names a step', async () => {
    const add = (payload: Record<string, unknown>, after = 4): HistoryEvent[] => [
      ...history.slice(0, after),
      { sequence: after + 1, event_type: 'SomethingNew', payload },
      ...history.slice(after).map((event) => ({ ...event, sequence: event.sequence + 1 })),
    ];
    const decode = { decodePayload: (payload: unknown) => fromEnvelope(payload as never) };
    const passed = await replay(waiting, add({ note: 'from outside' }), { ...options(), ...decode });
    assert.equal(passed.outcome, 'completed', JSON.stringify(passed));
    for (const payload of [{ sequence: 1 }, { workflow_sequence: 1 }, { scope_id: 'scope-1' }]) {
      const refused = await replay(waiting, add(payload), { ...options(), ...decode });
      assert.equal(refused.outcome, 'nondeterminism');
      assert.equal(refused.outcome === 'nondeterminism' && refused.nondeterminism.cause?.kind, 'unsupported_history_event', JSON.stringify(refused));
      assert.match(JSON.stringify(refused), /SomethingNew is not supported by this SDK \(\d+\.\d+\.\d+\); a newer version may support it/);
    }
  });
});
