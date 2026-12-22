// Workflow streams in workflow code: recorded as side effects in order,
// matched on replay, checked before anything is sent.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, defineWorkflow, fromEnvelope, replay, type Step, toWireCommand, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { capabilities } from '../corpus/harness.ts';
import { drive } from './support.ts';

type Directive = { operation: string; stream_name: string; command_ordinal: number; items?: Record<string, unknown>[] };

function commands(result: ActivationResult | undefined): Extract<Step, { kind: 'command' }>['command'][] {
  return (result?.steps ?? []).filter((step): step is Extract<Step, { kind: 'command' }> => step.kind === 'command').map((step) => step.command);
}

const directive = (command: Record<string, unknown> | undefined): Directive => command?.['workflow_stream'] as Directive;
const granted = { ...capabilities(), workflow_stream_directives: true };

const reporting = defineWorkflow('test.reporting', async (ctx) => {
  const step = { done: 1 };
  ctx.appendWorkflowStream('progress', [{ payload: step, itemType: 'step' }, { payload: 'two' }], { maxPendingItems: 50 });
  step.done = 2;
  await ctx.sleep(5);
  ctx.closeWorkflowStream('progress', { retentionSeconds: 60 });
  ctx.failWorkflowStream('log', 'disk full');
  return 'done';
});

describe('workflow streams in workflow code', () => {
  test('are recorded in order, numbered through the run, and replay cleanly', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(reporting, [(h) => h.fire(2)], { capabilities: granted }, mode);
      const [append, timer] = commands(results[0]);
      assert.equal(timer?.type, 'start_timer');
      assert.deepEqual([append?.type, append?.['result']], ['record_side_effect', null]);
      const { items, ...rest } = directive(append);
      assert.deepEqual(rest, { operation: 'append', stream_name: 'progress', max_pending_items: 50, command_ordinal: 0 });
      assert.deepEqual(items?.map((item) => [fromEnvelope(item['payload']), item['payload_codec'], item['item_type']]), [[{ done: 1 }, 'avro', 'step'], ['two', 'avro', undefined]]);
      assert.deepEqual(commands(results[1]).map(directive).slice(0, 2), [
        { operation: 'close', stream_name: 'progress', retention_seconds: 60, command_ordinal: 1 },
        { operation: 'error', stream_name: 'log', error_reason: 'disk full', command_ordinal: 2 },
      ]);
      const replayed = await replay(reporting, history.events, { capabilities: capabilities() });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    }
  });

  test('an append of any length fits: none sends nothing, many go in several commands', async () => {
    const flow = defineWorkflow('test.lengths', async (ctx) => {
      ctx.appendWorkflowStream('progress', []);
      ctx.appendWorkflowStream('progress', Array.from({ length: 250 }, (_, index) => ({ payload: index })));
    });
    const { results, history } = await drive(flow, [], { capabilities: granted });
    const appended = commands(results[0]).map(directive).filter((each) => each !== undefined);
    assert.deepEqual(appended.map((each) => [each.command_ordinal, each.items?.length]), [[0, 100], [1, 100], [2, 50]]);
    assert.equal(fromEnvelope(appended[2]?.items?.[49]?.['payload']), 249);
    assert.equal((await replay(flow, history.events)).outcome, 'completed');
  });

  test('are sent at once, also when the code then waits for nothing new', async () => {
    const flow = defineWorkflow('test.progress', async (ctx) => {
      const long = ctx.sleep(600);
      await ctx.sleep(5);
      ctx.appendWorkflowStream('progress', [{ payload: 'halfway' }]);
      await long;
    });
    const { results } = await drive(flow, [(h) => h.fire(2)], { capabilities: granted });
    assert.deepEqual(commands(results[1]).map((command) => directive(command)?.operation), ['append']);
  });

  test('get keys from the task, so that a repeated completion has the same ones', async () => {
    const { results } = await drive(reporting, [], { capabilities: granted });
    const wire = toWireCommand(commands(results[0])[0] as never, 'task-7');
    const sent = wire['workflow_stream'] as Directive & { command_identity: string };
    assert.equal(sent.command_identity, 'task-7');
    assert.deepEqual(sent.items?.map((item) => item['idempotency_key']), ['dw-stream:task-7:0:0', 'dw-stream:task-7:0:1']);
  });

  test('code that drops an append on replay is nondeterministic', async () => {
    const { history } = await drive(reporting, [(h) => h.fire(2)], { capabilities: granted });
    const changed = defineWorkflow('test.reporting', async (ctx) => {
      await ctx.sleep(5);
      return 'done';
    });
    assert.equal((await replay(changed, history.events, { capabilities: granted })).outcome, 'nondeterminism');
  });

  test('are refused on a Server that would drop them', async () => {
    const run = new WorkflowRun(reporting, { capabilities: {} });
    const result = await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
    assert.equal(result.outcome === 'refused' ? result.refusal.capability : result.outcome, 'workflow_stream_directives');
    run.dispose();
  });

  test('are checked before anything is recorded', async () => {
    const wrong: ((ctx: WorkflowContext) => void)[] = [
      (ctx) => ctx.appendWorkflowStream('-x', [{ payload: 1 }]),
      (ctx) => ctx.appendWorkflowStream('x', { payload: 1 } as never),
      (ctx) => ctx.appendWorkflowStream('x', [{} as never]),
      (ctx) => ctx.appendWorkflowStream('x', [{ payload: 1, itemType: 'é'.repeat(33) }]),
      (ctx) => ctx.appendWorkflowStream('x', [{ payload: 1 }], { maxPendingItems: 10_001 }),
      (ctx) => ctx.closeWorkflowStream('x', { retentionSeconds: 0 }),
      (ctx) => ctx.failWorkflowStream('x', ''),
    ];
    const checked = defineWorkflow('test.checked', async (ctx) => {
      for (const call of wrong) {
        assert.throws(() => call(ctx), TypeError);
      }
      return 'checked';
    });
    const { results } = await drive(checked, [], { capabilities: granted });
    assert.deepEqual(commands(results[0]), [{ type: 'complete_workflow', result: 'checked' }]);
  });
});
