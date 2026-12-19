// Recorded payloads a run cannot decode. A payload history records fails the
// task with a HistoryPayloadError at the event that carries it, never the
// workflow; a live or recorded-failed update whose arguments cannot be
// decoded fails as update_argument_decode_failed instead.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  CodecError,
  type CommandStep,
  defineActivity,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  HistoryPayloadError,
  type WorkflowDefinition,
  WorkflowRun,
} from '../../src/index.ts';
import { drive, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const UNDECODABLE = 'undecodable';

/** Passes values through, and refuses any value that contains the marker, as a codec refuses a value its binding cannot hold. */
function refusing(value: unknown): unknown {
  if (JSON.stringify(value)?.includes(UNDECODABLE)) {
    throw new CodecError('unsafe_integer', 'LongValue 9223372036854775807 is outside the safe range');
  }
  return value;
}

function commands(result: ActivationResult | undefined): CommandStep['command'][] {
  return (result?.steps ?? []).filter((step): step is CommandStep => step.kind === 'command').map((step) => step.command);
}

const set = defineUpdate<[unknown], string>('decode.set');
const value = defineSignal<[unknown]>('decode.value');
const produce = defineActivity<[], unknown>('decode.produce');

const updated = defineWorkflow(
  'test.decode-update',
  async (ctx) => {
    let current: unknown = null;
    ctx.setUpdateHandler(set, (next) => {
      current = next;
      return 'set';
    });
    await ctx.sleep(10);
    return current;
  },
  { updates: [set] },
) as Definition;

async function rejected(definition: Definition, events: Parameters<WorkflowRun['activate']>[0]): Promise<HistoryPayloadError> {
  const run = new WorkflowRun(definition, options({ decodePayload: refusing }));
  try {
    await run.activate(events);
  } catch (error) {
    assert.ok(error instanceof HistoryPayloadError, String(error));
    assert.ok(error instanceof CodecError);
    return error;
  } finally {
    run.dispose();
  }
  assert.fail('the activation decoded the payload');
}

describe('recorded payloads the run cannot decode', () => {
  test('an activity result fails the task at its ActivityCompleted, without the value in the message', async () => {
    const definition = defineWorkflow('test.decode-activity', async (ctx) => ctx.activity(produce)) as Definition;
    const { history } = await drive(definition, [(h) => h.complete(1, [UNDECODABLE])]);
    const completed = history.events.find((event) => event.event_type === 'ActivityCompleted');
    const error = await rejected(definition, history.events);
    assert.equal(error.code, 'unsafe_integer');
    assert.equal(error.eventType, 'ActivityCompleted');
    assert.equal(error.sequence, completed?.sequence);
    assert.doesNotMatch(error.message, /9223372036854775807/);
  });

  test('a signal fails the task at its SignalReceived', async () => {
    const definition = defineWorkflow(
      'test.decode-signal',
      async (ctx) => {
        const [received] = await ctx.waitForSignal(value);
        return received;
      },
      { signals: [value] },
    ) as Definition;
    const { history } = await drive(definition, [(h) => h.signal('decode.value', [UNDECODABLE])]);
    const received = history.events.find((event) => event.event_type === 'SignalReceived');
    const error = await rejected(definition, history.events);
    assert.equal(error.eventType, 'SignalReceived');
    assert.equal(error.sequence, received?.sequence);
  });

  test('replaying an update recorded as applied fails the task at its UpdateAccepted, not as nondeterminism', async () => {
    const { results, history } = await drive(updated, [(h) => h.update('decode.set', [UNDECODABLE])]);
    assert.equal(commands(results[1])[0]?.type, 'complete_update');
    const accepted = history.events.find((event) => event.event_type === 'UpdateAccepted');
    const error = await rejected(updated, history.events);
    assert.equal(error.eventType, 'UpdateAccepted');
    assert.equal(error.sequence, accepted?.sequence);
  });

  test('a live update whose arguments cannot be decoded fails as update_argument_decode_failed, and replays the same way', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(updated, [(h) => h.update('decode.set', [UNDECODABLE]), (h) => h.fire(1)], options({ decodePayload: refusing }), mode);
      const [reply] = commands(results[1]);
      assert.equal(reply?.type, 'fail_update');
      assert.equal(reply?.['exception_type'], 'update_argument_decode_failed');
      assert.doesNotMatch(String(reply?.['message']), /9223372036854775807/);
      assert.equal(results[1]?.outcome, 'open');
      assert.equal(results[2]?.outcome, 'completed');
      assert.deepEqual(results[2]?.outcome === 'completed' ? results[2].result : undefined, null);
      const run = new WorkflowRun(updated, options({ decodePayload: refusing }));
      try {
        const replayed = await run.activate(history.events);
        assert.equal(replayed.outcome, 'completed', mode);
      } finally {
        run.dispose();
      }
    }
  });
});
